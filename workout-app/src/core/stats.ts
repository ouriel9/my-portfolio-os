/**
 * Aggregations over logged sets: per-session series for charts, personal
 * records, session summaries and weekly hard sets per muscle.
 * Spec: docs/research/training-science.md §6–§8.
 */
import { epley, estimate1RM, E1RM_HEADLINE_MAX_REPS, rpeToRir } from './lifting'
import { GROUP_MAIN_MUSCLE, type ExerciseDef, type MuscleGroup, type MuscleId, type Session, type WorkoutSet } from './types'

/** kg tolerance for comparing loads (lb↔kg round-trips). */
export const LOAD_EPS = 0.05

/** A logged, non-warm-up set with reps (or, for timed exercises, a duration). */
export const isWorkingSet = (s: WorkoutSet) =>
  s.done && s.kind !== 'warmup' && ((s.reps ?? 0) > 0 || (s.durationSec ?? 0) > 0)

/** Exercise traits that change the maths. */
export interface LoadTraits {
  /** Bodyweight exercise: logged weight is ADDED load (negative = assistance). */
  bodyweight?: boolean
  /** Two dumbbells at once: volume ×2 (e1RM/PRs stay per dumbbell). */
  perHand?: boolean
}

export const traitsOf = (ex: Pick<ExerciseDef, 'logType' | 'perHand'> | undefined): LoadTraits => ({
  bodyweight: ex?.logType === 'bodyweight_reps',
  perHand: !!ex?.perHand,
})

/** Load used for e1RM: bodyweight + added for BW exercises, else the logged load. */
export function effectiveLoad(s: WorkoutSet, traits: LoadTraits = {}, bodyweightKg: number | null = null) {
  const w = s.weightKg ?? 0
  if (!traits.bodyweight) return w
  return bodyweightKg ? Math.max(0, bodyweightKg + w) : 0
}

export function setVolume(s: WorkoutSet, traits: LoadTraits = {}, bodyweightKg: number | null = null) {
  if (!isWorkingSet(s)) return 0
  const load = effectiveLoad(s, traits, bodyweightKg) * (traits.perHand ? 2 : 1)
  return load * (s.reps ?? 0)
}

/** e1RM for charts (RIR-adjusted, ≤ 12 reps). */
export function setE1RM(s: WorkoutSet, traits: LoadTraits = {}, bodyweightKg: number | null = null) {
  if (!isWorkingSet(s)) return null
  return estimate1RM(effectiveLoad(s, traits, bodyweightKg), s.reps ?? 0, rpeToRir(s.rpe))
}

/* ───────────────────────── Best set ───────────────────────── */

/**
 * Ranking key of a working set for "the best set" of a session (the trained-exercise list,
 * the workout summary and the library's "best set last time" agree on it):
 *  - bodyweight exercises: added load first (assistance is negative, so −10 beats −20),
 *    then reps. No e1RM: it needs a logged bodyweight and stops at 12 reps, so it would
 *    rank 12 reps above 15;
 *  - loaded exercises: estimated strength from the reps performed (no RPE adjustment: a
 *    self-rating never ranks fewer reps at the same load above more). Up to the e1RM cap
 *    this is the e1RM; above it the same Epley curve continues, so more reps at a load always
 *    rank higher (the cap never makes a lower-rep set win). Ties: heavier, then more reps.
 */
export function bestSetKey(s: WorkoutSet, traits: LoadTraits = {}): [number, number, number] {
  const w = s.weightKg ?? 0
  const r = s.reps ?? 0
  if (traits.bodyweight) return [w, r, 0]
  const strength = w > 0 && r > 0 ? (estimate1RM(w, r) ?? epley(w, r)) : 0
  return [strength, w, r]
}

/** True when `a` ranks above `b` as the best set (see bestSetKey). */
export function isBetterSet(a: WorkoutSet, b: WorkoutSet, traits: LoadTraits = {}): boolean {
  const ka = bestSetKey(a, traits)
  const kb = bestSetKey(b, traits)
  for (let i = 0; i < ka.length; i++) {
    if (Math.abs(ka[i] - kb[i]) > 1e-9) return ka[i] > kb[i]
  }
  return false
}

/** The best working set of a list (warm-ups and unticked sets excluded), or null. */
export function bestSetOf(sets: WorkoutSet[], traits: LoadTraits = {}): WorkoutSet | null {
  let best: WorkoutSet | null = null
  for (const s of sets) {
    if (!isWorkingSet(s)) continue
    if (!best || isBetterSet(s, best, traits)) best = s
  }
  return best
}

/* ───────────────────────── Per-exercise series ───────────────────────── */

export interface SeriesPoint {
  sessionId: string
  at: number
  /**
   * Chart e1RM of the session: the best estimate from sets of ≤ 12 reps (null if none, or
   * no bodyweight for a bodyweight exercise). An 11–12-rep set counts when it estimates
   * higher than every ≤ 10-rep set, so reps gained at the top of an 8–12 range still move
   * the line.
   */
  e1rm: number | null
  /** True when the e1RM comes from an 11–12-rep set (draw as low confidence, never a PR). */
  e1rmLowConfidence: boolean
  /**
   * A set of this session earned an e1RM PR by the PR rule, judged set by set as the live
   * banner and the PR feed judge it (performed reps ≤ 10, no RPE adjustment, no drop sets, no
   * bodyweight exercises; never in the first session; only against an earlier such set, which
   * may be earlier in the same session). Chart e1RM PR flags follow it, so they agree.
   */
  e1rmPR: boolean
  /** Heaviest working load (logged value: added load for BW exercises). */
  maxKg: number
  /** Σ load × reps of working sets (×2 for per-hand dumbbells). */
  volume: number
  /** Best single-set volume. */
  bestSetVolume: number
  /** Most reps in a single working set. */
  maxReps: number
  /** Total working reps. */
  totalReps: number
  /** Number of working sets. */
  sets: number
  /** The best set (bestSetKey: added load then reps for bodyweight, else strength). */
  best: { weightKg: number; reps: number } | null
}

/** Group an exercise's sets into one point per session, oldest → newest. */
export function exerciseSeries(
  sets: WorkoutSet[],
  traits: LoadTraits = {},
  bodyweightAt?: (t: number) => number | null,
): SeriesPoint[] {
  const bySession = new Map<string, WorkoutSet[]>()
  for (const s of sets) {
    if (!isWorkingSet(s)) continue
    const arr = bySession.get(s.sessionId) ?? []
    arr.push(s)
    bySession.set(s.sessionId, arr)
  }
  // e1RM PRs set by set, in the PR feed's order (prFeed.exercisePRs: time, then set index).
  const e1rmPRs = new Set<string>()
  const timeline = sets.filter(isWorkingSet).sort((a, b) => a.completedAt - b.completedAt || a.index - b.index)
  let bestE: number | null = null
  for (const s of timeline) {
    const e = prE1RM(s, traits)
    if (e == null) continue
    if (s.sessionId !== timeline[0].sessionId && bestE != null && e > bestE + LOAD_EPS) e1rmPRs.add(s.sessionId)
    if (bestE == null || e > bestE) bestE = e
  }
  const out: SeriesPoint[] = []
  for (const [sessionId, arr] of bySession) {
    const at = Math.min(...arr.map((s) => s.completedAt || s.createdAt))
    const bw = traits.bodyweight ? (bodyweightAt?.(at) ?? null) : null
    // Best estimate from ≤ 10 reps (confident) and from any set up to the chart cap.
    let e1rmConfident: number | null = null
    let e1rmAny: number | null = null
    let maxKg = -Infinity
    let volume = 0
    let bestSetVolume = 0
    let maxReps = 0
    let totalReps = 0
    let bestSet: WorkoutSet | null = null
    for (const s of arr) {
      const reps = s.reps ?? 0
      const e = setE1RM(s, traits, bw)
      if (e != null) {
        if (reps <= E1RM_HEADLINE_MAX_REPS && (e1rmConfident == null || e > e1rmConfident)) e1rmConfident = e
        if (e1rmAny == null || e > e1rmAny) e1rmAny = e
      }
      maxKg = Math.max(maxKg, s.weightKg ?? 0)
      const v = setVolume(s, traits, bw)
      volume += v
      bestSetVolume = Math.max(bestSetVolume, v)
      maxReps = Math.max(maxReps, reps)
      totalReps += reps
      if (!bestSet || isBetterSet(s, bestSet, traits)) bestSet = s
    }
    const lowConfidence = e1rmAny != null && (e1rmConfident == null || e1rmAny > e1rmConfident + 1e-9)
    out.push({
      sessionId,
      at,
      e1rm: lowConfidence ? e1rmAny : e1rmConfident,
      e1rmLowConfidence: lowConfidence,
      e1rmPR: e1rmPRs.has(sessionId),
      maxKg: Number.isFinite(maxKg) ? maxKg : 0,
      volume,
      bestSetVolume,
      maxReps,
      totalReps,
      sets: arr.length,
      best: bestSet ? { weightKg: bestSet.weightKg ?? 0, reps: bestSet.reps ?? 0 } : null,
    })
  }
  return out.sort((a, b) => a.at - b.at)
}

/* ───────────────────────── Personal records ───────────────────────── */

export type PRKind = 'e1rm' | 'weight' | 'reps' | 'volume' | 'assist'

export interface PR {
  kind: PRKind
  value: number
  at: number
  sessionId: string
  setId?: string
  /** For 'reps' PRs: the load at which the rep record was set. */
  atWeightKg?: number
}

export interface PRBook {
  /** Best e1RM from performed reps ≤ 10, no RPE adjustment. Not used for BW exercises. */
  e1rm: PR | null
  /** Heaviest load (BW exercises: heaviest ADDED load > 0). */
  weight: PR | null
  /**
   * Least assistance (BW exercises with negative load); value is the (negative) load. Null
   * once a strict or weighted set (≥ 0 kg) follows it: the assistance is behind the lifter.
   */
  assist: PR | null
  /** Best single-session volume. */
  volume: PR | null
  /** Most reps at each load (rounded to 0.05 kg). */
  repsAt: Map<number, PR>
  /** Best load for each rep count 1–12 ("rep-max table"). */
  repMax: Map<number, PR>
}

const loadKey = (kg: number) => Math.round(kg / LOAD_EPS) * LOAD_EPS

function prE1RM(s: WorkoutSet, traits: LoadTraits) {
  if (!isWorkingSet(s) || traits.bodyweight || s.kind === 'drop') return null
  return estimate1RM(s.weightKg ?? 0, s.reps ?? 0, 0, { forPR: true })
}

export function buildPRBook(sets: WorkoutSet[], traits: LoadTraits = {}, bodyweightAt?: (t: number) => number | null): PRBook {
  const book: PRBook = { e1rm: null, weight: null, assist: null, volume: null, repsAt: new Map(), repMax: new Map() }
  const sorted = sets.filter(isWorkingSet).sort((a, b) => a.completedAt - b.completedAt)
  const sessionVol = new Map<string, { v: number; at: number }>()
  // A strict or weighted set logged after the least-assistance record.
  let unassistedSince = false
  for (const s of sorted) {
    const w = s.weightKg ?? 0
    const r = s.reps ?? 0
    const e = prE1RM(s, traits)
    if (e != null && (!book.e1rm || e > book.e1rm.value + LOAD_EPS))
      book.e1rm = { kind: 'e1rm', value: e, at: s.completedAt, sessionId: s.sessionId, setId: s.id }
    if (!traits.bodyweight || w > 0) {
      if (!book.weight || w > book.weight.value + LOAD_EPS)
        book.weight = { kind: 'weight', value: w, at: s.completedAt, sessionId: s.sessionId, setId: s.id }
    }
    if (traits.bodyweight && w < 0 && (!book.assist || w > book.assist.value + LOAD_EPS)) {
      book.assist = { kind: 'assist', value: w, at: s.completedAt, sessionId: s.sessionId, setId: s.id }
      unassistedSince = false
    } else if (traits.bodyweight && w > -LOAD_EPS && book.assist) unassistedSince = true
    const k = loadKey(w)
    const prevR = book.repsAt.get(k)
    if (!prevR || r > prevR.value)
      book.repsAt.set(k, { kind: 'reps', value: r, at: s.completedAt, sessionId: s.sessionId, setId: s.id, atWeightKg: w })
    if (r >= 1 && r <= 12 && (!traits.bodyweight || w > 0)) {
      const rm = book.repMax.get(r)
      if (!rm || w > rm.value + LOAD_EPS)
        book.repMax.set(r, { kind: 'weight', value: w, at: s.completedAt, sessionId: s.sessionId, setId: s.id })
    }
    const sv = sessionVol.get(s.sessionId) ?? { v: 0, at: s.completedAt }
    sv.v += setVolume(s, traits, traits.bodyweight ? (bodyweightAt?.(s.completedAt) ?? null) : null)
    sessionVol.set(s.sessionId, sv)
  }
  for (const [sessionId, { v, at }] of sessionVol) {
    if (v > 0 && (!book.volume || v > book.volume.value + LOAD_EPS)) book.volume = { kind: 'volume', value: v, at, sessionId }
  }
  if (unassistedSince) book.assist = null
  return book
}

/**
 * Which PRs does `candidate` set compared with `history` (which must NOT
 * include the candidate)? Drives the live PR banner. Rules:
 *  - first-ever session for the exercise → no PRs;
 *  - e1RM PRs only from ≤ 10 performed reps, never RPE-adjusted, never for
 *    bodyweight exercises or drop sets, and only against an earlier such set: the
 *    first one (after a history of 11+ rep sets) sets the baseline, as a first session does;
 *  - assisted sets (negative load) only earn "less assistance" or rep PRs; the first
 *    strict set (0 kg) after assisted ones is "less assistance" too (the 0 kg milestone);
 *  - a rep PR needs a load used before (±0.05 kg).
 */
export function prsForSet(candidate: WorkoutSet, history: WorkoutSet[], traits: LoadTraits = {}): PRKind[] {
  if (!isWorkingSet(candidate)) return []
  const working = history.filter(isWorkingSet)
  if (!working.length) return []
  const out: PRKind[] = []
  const w = candidate.weightKg ?? 0
  const e = prE1RM(candidate, traits)
  if (e != null) {
    const prior = working.map((s) => prE1RM(s, traits)).filter((x): x is number => x != null)
    if (prior.length && e > Math.max(...prior) + LOAD_EPS) out.push('e1rm')
  }
  if (!traits.bodyweight || w > 0) {
    const pool = traits.bodyweight ? working.filter((s) => (s.weightKg ?? 0) > 0) : working
    const bestW = pool.length ? Math.max(...pool.map((s) => s.weightKg ?? 0)) : traits.bodyweight ? 0 : -Infinity
    if (w > bestW + LOAD_EPS) out.push('weight')
  }
  if (traits.bodyweight && w < 0) {
    const assisted = working.filter((s) => (s.weightKg ?? 0) < 0)
    if (assisted.length && w > Math.max(...assisted.map((s) => s.weightKg ?? 0)) + LOAD_EPS) out.push('assist')
  } else if (
    traits.bodyweight &&
    Math.abs(w) < LOAD_EPS &&
    working.some((s) => (s.weightKg ?? 0) < 0) &&
    !working.some((s) => (s.weightKg ?? 0) > -LOAD_EPS)
  ) {
    out.push('assist')
  }
  if (!out.length) {
    const sameLoad = working.filter((s) => Math.abs((s.weightKg ?? 0) - w) < LOAD_EPS)
    if (sameLoad.length && (candidate.reps ?? 0) > Math.max(...sameLoad.map((s) => s.reps ?? 0))) out.push('reps')
  }
  return out
}

/* ───────────────────────── Session summary ───────────────────────── */

export interface SessionSummary {
  durationMs: number
  volumeKg: number
  workingSets: number
  totalReps: number
  exercises: number
}

export function summarizeSession(
  session: Session,
  sets: WorkoutSet[],
  traitsFor: (exerciseId: string) => LoadTraits = () => ({}),
): SessionSummary {
  const done = sets.filter((s) => s.sessionId === session.id && isWorkingSet(s))
  const bw = session.bodyweightKg ?? null
  return {
    durationMs: Math.max(0, (session.endedAt ?? Date.now()) - session.startedAt),
    volumeKg: done.reduce((a, s) => a + setVolume(s, traitsFor(s.exerciseId), bw), 0),
    workingSets: done.length,
    totalReps: done.reduce((a, s) => a + (s.reps ?? 0), 0),
    exercises: new Set(done.map((s) => s.exerciseId)).size,
  }
}

/* ───────────────────────── Weekly hard sets per muscle ───────────────────────── */

/** A hard set: done, not warm-up, reps > 0, and RPE ≥ 6 or unrated. */
export const isHardSet = (s: WorkoutSet) => isWorkingSet(s) && (s.rpe == null || s.rpe >= 6)

/**
 * Fractional hard sets per muscle: 1.0 for each primary muscle, 0.5 for each
 * secondary (max, not sum, when a muscle is in both lists).
 * v3: only strength exercises count (`kind` missing or 'strength'); a stretch, mobility or drill
 * item never adds volume, and a group without a main muscle (phase 4's 'mobility') adds nothing,
 * never an `undefined` key (V3-SPEC §4.5).
 */
export function setsPerMuscle(
  sets: WorkoutSet[],
  lookup: (exerciseId: string) => (Pick<ExerciseDef, 'primary' | 'secondary' | 'missing' | 'kind'> & { group?: MuscleGroup }) | undefined,
): Partial<Record<MuscleId, number>> {
  const out: Partial<Record<MuscleId, number>> = {}
  for (const s of sets) {
    if (!isHardSet(s)) continue
    const ex = lookup(s.exerciseId)
    if (!ex || ex.missing || (ex.kind != null && ex.kind !== 'strength')) continue
    const credit = new Map<MuscleId, number>()
    for (const m of ex.secondary) credit.set(m, 0.5)
    // A custom exercise saved with a group but no primary muscle still counts toward that group.
    const main = ex.group ? (GROUP_MAIN_MUSCLE as Partial<Record<string, MuscleId | null>>)[ex.group] : null
    const primary = ex.primary.length ? ex.primary : main ? [main] : []
    for (const m of primary) credit.set(m, 1)
    for (const [m, c] of credit) out[m] = (out[m] ?? 0) + c
  }
  return out
}

export type VolumeBand = 'maintenance' | 'some' | 'productive' | 'high' | 'very-high'

/** Weekly fractional-set bands (RP landmarks, simplified). */
export function volumeBand(sets: number): VolumeBand {
  if (sets < 4) return 'maintenance'
  if (sets < 10) return 'some'
  if (sets <= 20) return 'productive'
  if (sets <= 25) return 'high'
  return 'very-high'
}
