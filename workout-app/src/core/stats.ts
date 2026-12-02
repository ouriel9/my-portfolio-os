/**
 * Aggregations over logged sets: per-session series for charts, personal
 * records, session summaries and weekly volume by muscle group.
 */
import { estimate1RM, rpeToRir } from './lifting'
import type { ExerciseDef, MuscleGroup, Session, WorkoutSet } from './types'

export const isWorkingSet = (s: WorkoutSet) =>
  s.done && s.kind !== 'warmup' && (s.reps ?? 0) > 0

/** Load used for volume/e1RM. For bodyweight exercises pass the bodyweight. */
export function effectiveLoad(s: WorkoutSet, bodyweightKg = 0, bodyweightExercise = false) {
  const w = s.weightKg ?? 0
  return bodyweightExercise ? Math.max(0, bodyweightKg + w) : w
}

export function setVolume(s: WorkoutSet, bw = 0, bwEx = false) {
  return isWorkingSet(s) ? effectiveLoad(s, bw, bwEx) * (s.reps ?? 0) : 0
}

export function setE1RM(s: WorkoutSet, bw = 0, bwEx = false) {
  if (!isWorkingSet(s)) return null
  return estimate1RM(effectiveLoad(s, bw, bwEx), s.reps ?? 0, rpeToRir(s.rpe))
}

/* ───────────────────────── Per-exercise series ───────────────────────── */

export interface SeriesPoint {
  sessionId: string
  at: number
  /** Best estimated 1RM in the session (null if no set ≤ 12 reps). */
  e1rm: number | null
  /** Heaviest working load. */
  maxKg: number
  /** Σ load × reps of working sets. */
  volume: number
  /** Most reps in a single working set. */
  maxReps: number
  /** Total working reps. */
  totalReps: number
  /** Number of working sets. */
  sets: number
  /** The set with the best e1RM (or most reps) — shown as "best set". */
  best: { weightKg: number; reps: number } | null
}

/**
 * Group an exercise's sets into one point per session, oldest → newest.
 * `bodyweightAt` resolves the user's bodyweight for bodyweight exercises.
 */
export function exerciseSeries(
  sets: WorkoutSet[],
  opts: { bodyweightExercise?: boolean; bodyweightAt?: (t: number) => number } = {},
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
    const bw = opts.bodyweightExercise ? (opts.bodyweightAt?.(at) ?? 0) : 0
    let e1rm: number | null = null
    let maxKg = 0
    let volume = 0
    let maxReps = 0
    let totalReps = 0
    let best: SeriesPoint['best'] = null
    let bestScore = -Infinity
    for (const s of arr) {
      const load = effectiveLoad(s, bw, opts.bodyweightExercise)
      const reps = s.reps ?? 0
      const e = estimate1RM(load, reps, rpeToRir(s.rpe))
      if (e != null && (e1rm == null || e > e1rm)) e1rm = e
      maxKg = Math.max(maxKg, s.weightKg ?? 0)
      volume += load * reps
      maxReps = Math.max(maxReps, reps)
      totalReps += reps
      const score = e ?? load * (1 + reps / 30)
      if (score > bestScore) {
        bestScore = score
        best = { weightKg: s.weightKg ?? 0, reps }
      }
    }
    out.push({ sessionId, at, e1rm, maxKg, volume, maxReps, totalReps, sets: arr.length, best })
  }
  return out.sort((a, b) => a.at - b.at)
}

/* ───────────────────────── Personal records ───────────────────────── */

export type PRKind = 'e1rm' | 'weight' | 'reps' | 'volume'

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
  e1rm: PR | null
  weight: PR | null
  /** Best single-session volume. */
  volume: PR | null
  /** Most reps at each load (kg → PR). */
  repsAt: Map<number, PR>
}

export function buildPRBook(sets: WorkoutSet[], bodyweightExercise = false, bw = 0): PRBook {
  const book: PRBook = { e1rm: null, weight: null, volume: null, repsAt: new Map() }
  const sorted = sets.filter(isWorkingSet).sort((a, b) => a.completedAt - b.completedAt)
  const sessionVol = new Map<string, { v: number; at: number }>()
  for (const s of sorted) {
    const e = setE1RM(s, bw, bodyweightExercise)
    if (e != null && (!book.e1rm || e > book.e1rm.value + 1e-9))
      book.e1rm = { kind: 'e1rm', value: e, at: s.completedAt, sessionId: s.sessionId, setId: s.id }
    const w = s.weightKg ?? 0
    if (!bodyweightExercise || w > 0) {
      if (!book.weight || w > book.weight.value + 1e-9)
        book.weight = { kind: 'weight', value: w, at: s.completedAt, sessionId: s.sessionId, setId: s.id }
    }
    const r = s.reps ?? 0
    const prevR = book.repsAt.get(w)
    if (!prevR || r > prevR.value)
      book.repsAt.set(w, { kind: 'reps', value: r, at: s.completedAt, sessionId: s.sessionId, setId: s.id, atWeightKg: w })
    const sv = sessionVol.get(s.sessionId) ?? { v: 0, at: s.completedAt }
    sv.v += setVolume(s, bw, bodyweightExercise)
    sessionVol.set(s.sessionId, sv)
  }
  for (const [sessionId, { v, at }] of sessionVol) {
    if (!book.volume || v > book.volume.value + 1e-9) book.volume = { kind: 'volume', value: v, at, sessionId }
  }
  return book
}

/**
 * Which PRs does `candidate` set, compared with all `history` sets
 * (history must NOT include the candidate)? Used for the live PR badge.
 */
export function prsForSet(
  candidate: WorkoutSet,
  history: WorkoutSet[],
  bodyweightExercise = false,
  bw = 0,
): PRKind[] {
  if (!isWorkingSet(candidate)) return []
  const working = history.filter(isWorkingSet)
  if (!working.length) return [] // first ever session: everything is a "PR", celebrate nothing
  const out: PRKind[] = []
  const e = setE1RM(candidate, bw, bodyweightExercise)
  const bestE = Math.max(0, ...working.map((s) => setE1RM(s, bw, bodyweightExercise) ?? 0))
  if (e != null && e > bestE + 1e-9) out.push('e1rm')
  const w = candidate.weightKg ?? 0
  const bestW = Math.max(-Infinity, ...working.map((s) => s.weightKg ?? 0))
  if ((!bodyweightExercise || w > 0) && w > bestW + 1e-9) out.push('weight')
  const sameLoad = working.filter((s) => (s.weightKg ?? 0) === w)
  if (sameLoad.length && (candidate.reps ?? 0) > Math.max(...sameLoad.map((s) => s.reps ?? 0)) && !out.length)
    out.push('reps')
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

export function summarizeSession(session: Session, sets: WorkoutSet[], bwExercises: Set<string> = new Set()): SessionSummary {
  const done = sets.filter((s) => s.sessionId === session.id && isWorkingSet(s))
  const bw = session.bodyweightKg ?? 0
  return {
    durationMs: Math.max(0, (session.endedAt ?? Date.now()) - session.startedAt),
    volumeKg: done.reduce((a, s) => a + setVolume(s, bw, bwExercises.has(s.exerciseId)), 0),
    workingSets: done.length,
    totalReps: done.reduce((a, s) => a + (s.reps ?? 0), 0),
    exercises: new Set(done.map((s) => s.exerciseId)).size,
  }
}

/* ───────────────────────── Weekly muscle volume ───────────────────────── */

/**
 * Hard sets per muscle group: a working set counts 1 for the exercise's group
 * and 0.5 for each other group its secondary muscles belong to.
 */
export function setsPerGroup(
  sets: WorkoutSet[],
  lookup: (exerciseId: string) => ExerciseDef | undefined,
  groupOfMuscle: (m: string) => MuscleGroup,
): Record<MuscleGroup, number> {
  const out: Record<MuscleGroup, number> = { chest: 0, back: 0, shoulders: 0, arms: 0, legs: 0, core: 0 }
  for (const s of sets) {
    if (!isWorkingSet(s)) continue
    const ex = lookup(s.exerciseId)
    if (!ex) continue
    out[ex.group] += 1
    const secondaryGroups = new Set(ex.secondary.map(groupOfMuscle))
    secondaryGroups.delete(ex.group)
    for (const g of secondaryGroups) out[g] += 0.5
  }
  return out
}
