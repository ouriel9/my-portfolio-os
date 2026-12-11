/**
 * Writes for editing FINISHED sessions that core/repo does not cover yet. Each one is a
 * single Dexie transaction and keeps repo's invariants (contiguous set indices, done sets
 * carry completedAt). Simple edits use repo directly (updateSet, removeSet, updateSession,
 * deleteSession).
 */
import { deleteActivity, linkActivity, moveSessionActivities, restoreActivity, unlinkSessionActivities, type ActivitySnapshot } from '@/core/activities'
import { db, type FormaDB } from '@/core/db'
import { uid } from '@/core/id'
import { focusStateKey } from '@/core/repo'
import type { ExerciseDef, HeartRateSeries, ID, Session, SessionExercise, SetKind, WorkoutSet } from '@/core/types'

/** The numbers of a set being logged after the fact. */
export interface PastSetValues {
  kind: SetKind
  weightKg: number | null
  reps: number | null
  durationSec?: number | null
}

/**
 * Append a logged (done) set with the given numbers to an exercise of a finished session.
 * Called only when the user saves the editor, so dismissing it writes nothing.
 * Its completedAt sits just after the exercise's last set.
 */
export async function addPastSet(
  sessionId: string,
  sessionExerciseId: string,
  values: PastSetValues,
  d: FormaDB = db,
): Promise<WorkoutSet | null> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(sessionId)
    const se = session?.exercises.find((e) => e.id === sessionExerciseId)
    if (!session || !se) return null
    const siblings = (await d.sets.where('sessionExerciseId').equals(sessionExerciseId).toArray()).sort((a, b) => a.index - b.index)
    const last = siblings[siblings.length - 1]
    const at = (last?.completedAt || session.endedAt || session.startedAt) + 1000
    const set = pastSet(session, se, siblings.length, at, values)
    await d.sets.put(set)
    return set
  })
}

function pastSet(session: Session, se: SessionExercise, index: number, at: number, v: PastSetValues): WorkoutSet {
  return {
    id: uid(),
    sessionId: session.id,
    sessionExerciseId: se.id,
    exerciseId: se.exerciseId,
    index,
    kind: v.kind,
    weightKg: v.weightKg,
    reps: v.reps,
    durationSec: v.durationSec ?? null,
    rpe: null,
    done: true,
    completedAt: at,
    createdAt: Date.now(),
  }
}

/**
 * Add a forgotten exercise to a finished session, with its first logged set, in one
 * transaction (the exercise never exists without a set). It goes at the end of the
 * workout, and its set is timed just after the session's last logged set.
 */
export async function addPastExercise(
  sessionId: string,
  ex: Pick<ExerciseDef, 'id' | 'repRange' | 'restSec'>,
  first: PastSetValues,
  d: FormaDB = db,
): Promise<{ sessionExercise: SessionExercise; set: WorkoutSet } | null> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(sessionId)
    if (!session || session.endedAt == null) return null
    const se: SessionExercise = { id: uid(), exerciseId: ex.id, slotId: null, repMin: ex.repRange[0], repMax: ex.repRange[1], restSec: ex.restSec }
    const sets = await d.sets.where('sessionId').equals(sessionId).toArray()
    const lastAt = sets.reduce((m, x) => Math.max(m, x.completedAt), 0)
    const at = Math.min(Math.max(lastAt, session.startedAt) + 1000, Math.max(session.endedAt, session.startedAt + 1000))
    await d.sessions.update(sessionId, { exercises: [...session.exercises, se] })
    const set = pastSet(session, se, 0, at, first)
    await d.sets.put(set)
    return { sessionExercise: se, set }
  })
}

/** What removePastExercise took out, for undo. */
export interface RemovedExercise {
  sessionId: string
  sessionExercise: SessionExercise
  /** Its position in session.exercises. */
  position: number
  sets: WorkoutSet[]
  /**
   * Set when it was the workout's last exercise: the workout itself was deleted too (an
   * empty workout would still drive the rotation and "last done"), as finishing a live
   * workout with nothing logged does. Undo puts it back.
   */
  deletedSession?: Session
}

/**
 * Remove a whole exercise (and its sets) from a session. Removing the last exercise deletes
 * the workout. Returns what undo needs.
 */
export async function removePastExercise(sessionId: string, sessionExerciseId: string, d: FormaDB = db): Promise<RemovedExercise | null> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(sessionId)
    const position = session?.exercises.findIndex((e) => e.id === sessionExerciseId) ?? -1
    if (!session || position < 0) return null
    const sets = await d.sets.where('sessionExerciseId').equals(sessionExerciseId).toArray()
    const rest = session.exercises.filter((e) => e.id !== sessionExerciseId)
    const removed: RemovedExercise = { sessionId, sessionExercise: session.exercises[position], position, sets }
    if (!rest.length) {
      // Any stray sets of the workout go with it (and come back with the undo).
      const all = await d.sets.where('sessionId').equals(sessionId).toArray()
      await d.sets.bulkDelete(all.map((x) => x.id))
      await d.sessions.delete(sessionId)
      return { ...removed, sets: all, deletedSession: session }
    }
    await d.sessions.update(sessionId, { exercises: rest })
    await d.sets.bulkDelete(sets.map((x) => x.id))
    return removed
  })
}

/** Undo for removePastExercise: the exercise returns to its old position with its sets. */
export async function restorePastExercise(r: RemovedExercise, d: FormaDB = db) {
  await d.transaction('rw', d.sessions, d.sets, async () => {
    if (r.deletedSession) {
      await d.sessions.put(r.deletedSession)
      await d.sets.bulkPut(r.sets)
      return
    }
    const session = await d.sessions.get(r.sessionId)
    if (!session) return
    const list = session.exercises.filter((e) => e.id !== r.sessionExercise.id)
    list.splice(Math.min(r.position, list.length), 0, r.sessionExercise)
    await d.sessions.update(r.sessionId, { exercises: list })
    await d.sets.bulkPut(r.sets)
  })
}

/** Undo for repo.removeSet: put the set back at its old position, shifting later sets. */
/** Undo a set delete. Refuses (returns false) when its workout or exercise no longer exists. */
export async function restoreSet(snapshot: WorkoutSet, d: FormaDB = db): Promise<boolean> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(snapshot.sessionId)
    if (!session || !session.exercises.some((e) => e.id === snapshot.sessionExerciseId)) return false
    const siblings = (await d.sets.where('sessionExerciseId').equals(snapshot.sessionExerciseId).toArray()).sort((a, b) => a.index - b.index)
    const at = Math.min(snapshot.index, siblings.length)
    const ordered = [...siblings.filter((x) => x.id !== snapshot.id)]
    ordered.splice(at, 0, snapshot)
    await d.sets.bulkPut(ordered.map((x, i) => ({ ...x, index: i })))
    return true
  })
}

/**
 * Move a session to a new start time (date and/or time), keeping its duration.
 * Every set moves by the same offset so per-exercise history stays in order.
 * v3 ([act §11] 14): its linked warm-up activities move by the same offset, in the same transaction.
 */
export async function moveSession(sessionId: string, startedAt: number, d: FormaDB = db) {
  await d.transaction('rw', [d.sessions, d.sets, d.activities, d.heartRate], async () => {
    const s = await d.sessions.get(sessionId)
    if (!s) return
    const delta = startedAt - s.startedAt
    if (!delta) return
    await d.sessions.update(sessionId, { startedAt, endedAt: s.endedAt == null ? null : s.endedAt + delta })
    const sets = await d.sets.where('sessionId').equals(sessionId).toArray()
    // v3: a set's start moves too (its heart-rate window, V3-SPEC §7.4).
    await d.sets.bulkPut(
      sets.map((x) => (x.completedAt > 0 ? { ...x, completedAt: x.completedAt + delta, ...(x.startedAt ? { startedAt: x.startedAt + delta } : {}) } : x)),
    )
    await moveSessionActivities(sessionId, delta, d)
    // v3 (Garmin 2b): the session's heart rate keeps its place under the sets.
    const hr = await d.heartRate.where('ownerId').equals(sessionId).toArray()
    if (hr.length) await d.heartRate.bulkPut(hr.map((r) => ({ ...r, t0: r.t0 + delta })))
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

/* ───────────────────────── v3: deleting a session with linked activities ───────────────────────── */

/** What `deleteSessionWithActivities` took out, for undo. */
export interface DeletedSession {
  session: Session
  sets: WorkoutSet[]
  /** Linked activities kept and unlinked ("Keep", the default). */
  unlinked: ID[]
  /** Linked activities deleted with the session ("Delete"). */
  activities: ActivitySnapshot[]
  /** v3 (Garmin 2b): the session's heart-rate series. */
  heartRate?: HeartRateSeries[]
}

/**
 * Deletes a session with its sets (as repo.deleteSession) and decides for its linked warm-ups
 * (§6.5, [act §11] 12): 'keep' (the default) unlinks them, 'delete' deletes them too. One
 * transaction. Null when the session does not exist.
 */
export async function deleteSessionWithActivities(sessionId: ID, linked: 'keep' | 'delete' = 'keep', d: FormaDB = db, now = Date.now()): Promise<DeletedSession | null> {
  return d.transaction('rw', [d.sessions, d.sets, d.meta, d.activities, d.heartRate], async () => {
    const session = await d.sessions.get(sessionId)
    if (!session) return null
    const sets = await d.sets.where('sessionId').equals(sessionId).toArray()
    const out: DeletedSession = { session, sets, unlinked: [], activities: [] }
    if (linked === 'delete') {
      const ids = (await d.activities.where('sessionId').equals(sessionId).toArray()).map((a) => a.id)
      for (const id of ids) {
        const snap = await deleteActivity(id, d)
        if (snap) out.activities.push(snap)
      }
    } else {
      out.unlinked = await unlinkSessionActivities(sessionId, d, now)
    }
    await d.sets.where('sessionId').equals(sessionId).delete()
    out.heartRate = await d.heartRate.where('ownerId').equals(sessionId).toArray()
    await d.heartRate.where('ownerId').equals(sessionId).delete()
    await d.sessions.delete(sessionId)
    await d.meta.delete(focusStateKey(sessionId))
    return out
  })
}

/**
 * Undo for `deleteSessionWithActivities`: the session, its sets and its warm-ups (linked again)
 * come back. Deleted warm-ups are restored after the session's own transaction, so one that cannot
 * come back (an import took its key meanwhile) never blocks the session's undo.
 */
export async function restoreDeletedSession(r: DeletedSession, d: FormaDB = db, now = Date.now()): Promise<void> {
  await d.transaction('rw', [d.sessions, d.sets, d.activities, d.heartRate], async () => {
    await d.sessions.put(r.session)
    await d.sets.bulkPut(r.sets)
    if (r.heartRate?.length) await d.heartRate.bulkPut(r.heartRate)
    for (const id of r.unlinked) await linkActivity(id, r.session.id, d, now)
  })
  for (const snap of r.activities) await restoreActivity(snap, d)
}
