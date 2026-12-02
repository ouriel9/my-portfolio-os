/**
 * Read helpers for the exercises module. Every query is index-bounded so the
 * library and the picker stay fast with years of history:
 *  - recent exercises walk the `completedAt` index newest-first and stop as soon
 *    as enough distinct exercises are found (with a hard scan cap);
 *  - "best set last time" reads at most a few dozen rows per exercise from the
 *    `[exerciseId+completedAt]` index.
 * Writes still go through core/repo.
 */
import { db, type FormaDB } from '@/core/db'
import type { ExerciseDef, LogType, Program, WorkoutSet } from '@/core/types'
import { uid } from '@/core/id'

/* ───────────────────────── recent exercises ───────────────────────── */

/**
 * Distinct exercise ids of the most recently completed sets, newest first.
 * Stops after `limit` ids or after scanning `scanCap` set rows.
 */
export async function getRecentExerciseIds(limit = 8, d: FormaDB = db, scanCap = 3000): Promise<string[]> {
  const order: string[] = []
  const seen = new Set<string>()
  let scanned = 0
  await d.sets
    .where('completedAt')
    .above(0)
    .reverse()
    .until(() => seen.size >= limit || scanned >= scanCap)
    .each((s) => {
      scanned++
      if (!s.done || seen.has(s.exerciseId)) return
      seen.add(s.exerciseId)
      order.push(s.exerciseId)
    })
  return order
}

/* ───────────────────────── best set last time ───────────────────────── */

export interface BestSet {
  weightKg: number | null
  reps: number | null
  durationSec: number | null
  completedAt: number
}

/** True when `a` is a better set than `b` for this log type. */
function better(a: WorkoutSet, b: WorkoutSet, logType: LogType): boolean {
  if (logType === 'duration') {
    const da = a.durationSec ?? 0
    const dbb = b.durationSec ?? 0
    if (da !== dbb) return da > dbb
  }
  const wa = a.weightKg ?? 0
  const wb = b.weightKg ?? 0
  if (wa !== wb) return wa > wb
  return (a.reps ?? 0) > (b.reps ?? 0)
}

/** The best working set (warm-ups excluded) of a list, or null. */
export function pickBestSet(sets: WorkoutSet[], logType: LogType = 'weight_reps'): WorkoutSet | null {
  let best: WorkoutSet | null = null
  for (const s of sets) {
    if (!s.done || s.kind === 'warmup') continue
    if (logType === 'duration' ? !(s.durationSec || s.reps) : !s.reps) continue
    if (!best || better(s, best, logType)) best = s
  }
  return best
}

/** Best set of the most recent session that has working sets, per exercise. */
export async function getLastBests(
  exercises: Array<Pick<ExerciseDef, 'id' | 'logType'>>,
  d: FormaDB = db,
): Promise<Record<string, BestSet>> {
  const out: Record<string, BestSet> = {}
  await Promise.all(
    exercises.map(async ({ id, logType }) => {
      const rows = await d.sets
        .where('[exerciseId+completedAt]')
        .between([id, 1], [id, Infinity])
        .reverse()
        .limit(40)
        .toArray()
      const working = rows.filter((s) => s.done && s.kind !== 'warmup')
      if (!working.length) return
      const sessionId = working[0].sessionId
      const best = pickBestSet(
        working.filter((s) => s.sessionId === sessionId),
        logType,
      )
      if (best)
        out[id] = {
          weightKg: best.weightKg,
          reps: best.reps,
          durationSec: best.durationSec ?? null,
          completedAt: best.completedAt,
        }
    }),
  )
  return out
}

/** Number of logged (done) sets of an exercise. */
export function countExerciseSets(exerciseId: string, d: FormaDB = db): Promise<number> {
  return d.sets.where('[exerciseId+completedAt]').between([exerciseId, 1], [exerciseId, Infinity]).count()
}

/* ───────────────────────── program order ───────────────────────── */

export interface ProgramEntry {
  exerciseId: string
  workoutIndex: number
  workoutName: string
}

/** Unique exercise ids of a program, in workout order (first occurrence wins). */
export function programExerciseOrder(program: Program | null | undefined): ProgramEntry[] {
  if (!program) return []
  const seen = new Set<string>()
  const out: ProgramEntry[] = []
  program.workouts.forEach((w, workoutIndex) => {
    for (const slot of w.exercises) {
      if (seen.has(slot.exerciseId)) continue
      seen.add(slot.exerciseId)
      out.push({ exerciseId: slot.exerciseId, workoutIndex, workoutName: w.name })
    }
  })
  return out
}

/* ───────────────────────── custom exercises ───────────────────────── */

export const newCustomId = () => `custom-${uid()}`

/** Compound when the exercise trains several muscles across joints (used by warm-up / progression hints). */
export function deriveCategory(primary: string[], secondary: string[]): ExerciseDef['category'] {
  return primary.length + secondary.length >= 3 ? 'compound' : 'isolation'
}
