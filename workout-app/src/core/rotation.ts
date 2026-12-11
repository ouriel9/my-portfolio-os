import { isLifting } from './kinds'
import type { Program, ProgramWorkout, Session } from './types'

/**
 * Next workout in the program's rotation (A → B → A …, or A → B → C → A).
 * Based on the most recent FINISHED LIFTING session of this program; falls back to
 * the first workout. Sessions must be sorted newest first. Activities never reach it, and a
 * stretch session never moves the rotation (V3-SPEC X10, §4.5), even one that carries a workout id.
 */
export function nextWorkout(program: Program, sessionsNewestFirst: Session[]): ProgramWorkout | null {
  if (!program.workouts.length) return null
  const last = sessionsNewestFirst.find(
    (s) => s.endedAt != null && isLifting(s) && s.programId === program.id && program.workouts.some((w) => w.id === s.workoutId),
  )
  if (!last) return program.workouts[0]
  const idx = program.workouts.findIndex((w) => w.id === last.workoutId)
  return program.workouts[(idx + 1) % program.workouts.length]
}
