/**
 * Aggregations over logged sets: per-session series for charts, personal
 * records, session summaries and weekly hard sets per muscle.
 * Spec: docs/research/training-science.md §6–§8.
 */
import { estimate1RM, rpeToRir } from './lifting'
import type { ExerciseDef, MuscleId, Session, WorkoutSet } from './types'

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

/* ───────────────────────── Per-exercise series ───────────────────────── */

export interface SeriesPoint {
  sessionId: string
  at: number
  /** Best estimated 1RM in the session (null if no set ≤ 12 reps / no bodyweight). */
  e1rm: number | null
  /** True when the e1RM comes only from 11–12-rep sets (draw as low confidence). */
  e1rmLowConfidence: boolean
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
  /** The best set (by e1RM, else load·reps). */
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
  const out: SeriesPoint[] = []
  for (const [sessionId, arr] of bySession) {
    const at = Math.min(...arr.map((s) => s.completedAt || s.createdAt))
    const bw = traits.bodyweight ? (bodyweightAt?.(at) ?? null) : null
    let e1rm: number | null = null
    let e1rmHi: number | null = null
    let maxKg = -Infinity
    let volume = 0
    let bestSetVolume = 0
    let maxReps = 0
    let totalReps = 0
    let best: SeriesPoint['best'] = null
    let bestScore = -Infinity
    for (const s of arr) {
      const reps = s.reps ?? 0
      const e = setE1RM(s, traits, bw)
      if (e != null) {
        if (reps <= 10 && (e1rm == null || e > e1rm)) e1rm = e
        if (e1rmHi == null || e > e1rmHi) e1rmHi = e
      }
      maxKg = Math.max(maxKg, s.weightKg ?? 0)
      const v = setVolume(s, traits, bw)
      volume += v
      bestSetVolume = Math.max(bestSetVolume, v)
      maxReps = Math.max(maxReps, reps)
      totalReps += reps
      const score = e ?? (s.weightKg ?? 0) * (1 + reps / 30)
      if (score > bestScore) {
        bestScore = score
        best = { weightKg: s.weightKg ?? 0, reps }
      }
    }
    out.push({
      sessionId,
      at,
      e1rm: e1rm ?? e1rmHi,
      e1rmLowConfidence: e1rm == null && e1rmHi != null,
      maxKg: Number.isFinite(maxKg) ? maxKg : 0,
      volume,
      bestSetVolume,
      maxReps,
      totalReps,
      sets: arr.length,
      best,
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
  /** Least assistance (BW exercises with negative load); value is the (negative) load. */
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
    if (traits.bodyweight && w < 0 && (!book.assist || w > book.assist.value + LOAD_EPS))
      book.assist = { kind: 'assist', value: w, at: s.completedAt, sessionId: s.sessionId, setId: s.id }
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
  return book
}

/**
 * Which PRs does `candidate` set compared with `history` (which must NOT
 * include the candidate)? Drives the live PR banner. Rules:
 *  - first-ever session for the exercise → no PRs;
 *  - e1RM PRs only from ≤ 10 performed reps, never RPE-adjusted, never for
 *    bodyweight exercises or drop sets;
 *  - assisted sets (negative load) only earn "less assistance" or rep PRs;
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
    const bestE = Math.max(0, ...working.map((s) => prE1RM(s, traits) ?? 0))
    if (e > bestE + LOAD_EPS) out.push('e1rm')
  }
  if (!traits.bodyweight || w > 0) {
    const pool = traits.bodyweight ? working.filter((s) => (s.weightKg ?? 0) > 0) : working
    const bestW = pool.length ? Math.max(...pool.map((s) => s.weightKg ?? 0)) : traits.bodyweight ? 0 : -Infinity
    if (w > bestW + LOAD_EPS) out.push('weight')
  }
  if (traits.bodyweight && w < 0) {
    const assisted = working.filter((s) => (s.weightKg ?? 0) < 0)
    if (assisted.length && w > Math.max(...assisted.map((s) => s.weightKg ?? 0)) + LOAD_EPS) out.push('assist')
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
 */
export function setsPerMuscle(
  sets: WorkoutSet[],
  lookup: (exerciseId: string) => Pick<ExerciseDef, 'primary' | 'secondary'> | undefined,
): Partial<Record<MuscleId, number>> {
  const out: Partial<Record<MuscleId, number>> = {}
  for (const s of sets) {
    if (!isHardSet(s)) continue
    const ex = lookup(s.exerciseId)
    if (!ex) continue
    const credit = new Map<MuscleId, number>()
    for (const m of ex.secondary) credit.set(m, 0.5)
    for (const m of ex.primary) credit.set(m, 1)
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
