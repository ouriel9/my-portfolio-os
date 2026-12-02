/**
 * Writes for editing FINISHED sessions that core/repo does not cover yet. Each one is a
 * single Dexie transaction and keeps repo's invariants (contiguous set indices, done sets
 * carry completedAt). Simple edits use repo directly (updateSet, removeSet, updateSession,
 * deleteSession).
 */
import { db, type FormaDB } from '@/core/db'
import { uid } from '@/core/id'
import type { Session, WorkoutSet } from '@/core/types'

/**
 * Append a logged (done) set to an exercise of a finished session, copying the previous
 * set's numbers. Its completedAt sits just after the exercise's last set.
 */
export async function addPastSet(sessionId: string, sessionExerciseId: string, d: FormaDB = db): Promise<WorkoutSet | null> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(sessionId)
    const se = session?.exercises.find((e) => e.id === sessionExerciseId)
    if (!session || !se) return null
    const siblings = (await d.sets.where('sessionExerciseId').equals(sessionExerciseId).toArray()).sort((a, b) => a.index - b.index)
    const last = siblings[siblings.length - 1]
    const at = (last?.completedAt || session.endedAt || session.startedAt) + 1000
    const set: WorkoutSet = {
      id: uid(),
      sessionId,
      sessionExerciseId,
      exerciseId: se.exerciseId,
      index: siblings.length,
      kind: 'normal',
      weightKg: last?.weightKg ?? null,
      reps: last?.reps ?? null,
      rpe: null,
      done: true,
      completedAt: at,
      createdAt: Date.now(),
    }
    await d.sets.put(set)
    return set
  })
}

/** Undo for repo.removeSet: put the set back at its old position, shifting later sets. */
export async function restoreSet(snapshot: WorkoutSet, d: FormaDB = db) {
  await d.transaction('rw', d.sets, async () => {
    const siblings = (await d.sets.where('sessionExerciseId').equals(snapshot.sessionExerciseId).toArray()).sort((a, b) => a.index - b.index)
    const at = Math.min(snapshot.index, siblings.length)
    const ordered = [...siblings.filter((x) => x.id !== snapshot.id)]
    ordered.splice(at, 0, snapshot)
    await d.sets.bulkPut(ordered.map((x, i) => ({ ...x, index: i })))
  })
}

/**
 * Move a session to a new start time (date and/or time), keeping its duration.
 * Every set moves by the same offset so per-exercise history stays in order.
 */
export async function moveSession(sessionId: string, startedAt: number, d: FormaDB = db) {
  await d.transaction('rw', d.sessions, d.sets, async () => {
    const s = await d.sessions.get(sessionId)
    if (!s) return
    const delta = startedAt - s.startedAt
    if (!delta) return
    await d.sessions.update(sessionId, { startedAt, endedAt: s.endedAt == null ? null : s.endedAt + delta })
    const sets = await d.sets.where('sessionId').equals(sessionId).toArray()
    await d.sets.bulkPut(sets.map((x) => (x.completedAt > 0 ? { ...x, completedAt: x.completedAt + delta } : x)))
  })
}

/** Set a finished session's duration (minutes) by moving its end time. */
export async function setSessionDuration(sessionId: string, minutes: number, d: FormaDB = db) {
  const s = await d.sessions.get(sessionId)
  if (!s || s.endedAt == null) return
  await d.sessions.update(sessionId, { endedAt: s.startedAt + Math.round(minutes * 60_000) })
}

/** Undo for repo.deleteSession: put the session and its sets back exactly as they were. */
export async function restoreSession(session: Session, sets: WorkoutSet[], d: FormaDB = db) {
  await d.transaction('rw', d.sessions, d.sets, async () => {
    await d.sessions.put(session)
    await d.sets.bulkPut(sets)
  })
}

/** Snapshot taken before deleting a session (for undo). */
export async function snapshotSession(sessionId: string, d: FormaDB = db) {
  const [session, sets] = await Promise.all([d.sessions.get(sessionId), d.sets.where('sessionId').equals(sessionId).toArray()])
  return session ? { session, sets } : null
}
