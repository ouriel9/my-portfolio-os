/**
 * Shared live-data hooks (Dexie live queries). Feature code should prefer these
 * over ad-hoc queries so caching/ordering stays consistent.
 */
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { getRecentSessionsForExercise, getExerciseSets } from '@/core/repo'
import { nextWorkout } from '@/core/rotation'
import type { BodyweightEntry, ExercisePrefs, Program, ProgramWorkout, Session, WorkoutSet } from '@/core/types'
import { useSettings } from './settings'

export function usePrograms(): Program[] | undefined {
  return useLiveQuery(() => db.programs.orderBy('updatedAt').reverse().filter((p) => !p.archived).toArray(), [])
}

export function useProgram(id: string | null | undefined): Program | undefined | null {
  return useLiveQuery(async () => (id ? ((await db.programs.get(id)) ?? null) : null), [id])
}

export function useActiveProgram(): Program | undefined | null {
  const { activeProgramId } = useSettings()
  return useProgram(activeProgramId)
}

/** The in-progress session (endedAt == null), or null. `undefined` while loading. */
export function useActiveSession(): Session | null | undefined {
  return useLiveQuery(
    async () => (await db.sessions.orderBy('startedAt').reverse().filter((s) => s.endedAt == null).first()) ?? null,
    [],
  )
}

export function useSession(id: string | undefined): Session | null | undefined {
  return useLiveQuery(async () => (id ? ((await db.sessions.get(id)) ?? null) : null), [id])
}

export function useSessionSets(sessionId: string | undefined): WorkoutSet[] | undefined {
  return useLiveQuery(
    async () =>
      sessionId ? (await db.sets.where('sessionId').equals(sessionId).toArray()).sort((a, b) => a.index - b.index) : [],
    [sessionId],
  )
}

/** Finished sessions, newest first. */
export function useFinishedSessions(): Session[] | undefined {
  return useLiveQuery(async () => {
    const all = await db.sessions.orderBy('startedAt').reverse().toArray()
    return all.filter((s) => s.endedAt != null)
  }, [])
}

/** Next workout in the active program's rotation. */
export function useNextWorkout(): { program: Program; workout: ProgramWorkout; lastDoneAt: number | null } | null | undefined {
  const program = useActiveProgram()
  const sessions = useFinishedSessions()
  if (program === undefined || sessions === undefined) return undefined
  if (!program) return null
  const w = nextWorkout(program, sessions)
  if (!w) return null
  const last = sessions.find((s) => s.workoutId === w.id)
  return { program, workout: w, lastDoneAt: last?.endedAt ?? null }
}

/** All done sets for an exercise, oldest → newest. */
export function useExerciseSets(exerciseId: string | undefined): WorkoutSet[] | undefined {
  return useLiveQuery(async () => (exerciseId ? getExerciseSets(exerciseId) : []), [exerciseId])
}

/** Recent finished sessions for an exercise (newest first), excluding `excludeSessionId`. */
export function useRecentExerciseSessions(exerciseId: string | undefined, excludeSessionId: string | null, limit = 3) {
  return useLiveQuery(
    async () => (exerciseId ? getRecentSessionsForExercise(exerciseId, excludeSessionId, limit) : []),
    [exerciseId, excludeSessionId, limit],
  )
}

export function useBodyweights(): BodyweightEntry[] | undefined {
  return useLiveQuery(() => db.bodyweights.orderBy('day').toArray(), [])
}

export function useLatestBodyweight(): number | null | undefined {
  return useLiveQuery(async () => (await db.bodyweights.orderBy('day').last())?.kg ?? null, [])
}

export function useExercisePrefs(exerciseId: string | undefined): ExercisePrefs | null | undefined {
  return useLiveQuery(async () => (exerciseId ? ((await db.exercisePrefs.get(exerciseId)) ?? null) : null), [exerciseId])
}
