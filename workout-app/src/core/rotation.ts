import type { Program, ProgramWorkout, Session } from './types'

/**
 * Next workout in the program's rotation (A → B → A …, or A → B → C → A).
 * Based on the most recent FINISHED session of this program; falls back to
 * the first workout. Sessions must be sorted newest first.
 */
export function nextWorkout(program: Program, sessionsNewestFirst: Session[]): ProgramWorkout | null {
  if (!program.workouts.length) return null
  const last = sessionsNewestFirst.find(
    (s) => s.endedAt != null && s.programId === program.id && program.workouts.some((w) => w.id === s.workoutId),
  )
  if (!last) return program.workouts[0]
  const idx = program.workouts.findIndex((w) => w.id === last.workoutId)
  return program.workouts[(idx + 1) % program.workouts.length]
}
