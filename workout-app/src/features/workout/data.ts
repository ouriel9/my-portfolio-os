/**
 * Workout-module writes that core/repo.ts doesn't cover yet (undo restores,
 * warm-up insertion, per-session exercise patches, supersets, program targets).
 * Same conventions as repo: one Dexie transaction per action, contiguous set
 * indices, kg storage. Tested in data.test.ts.
 */
import { db, type FormaDB } from '@/core/db'
import { uid } from '@/core/id'
import { reorderSessionExercises } from '@/core/repo'
import type { Session, SessionExercise, WorkoutSet } from '@/core/types'

const byIndex = (a: WorkoutSet, b: WorkoutSet) => a.index - b.index

async function siblingsOf(seId: string, d: FormaDB) {
  return (await d.sets.where('sessionExerciseId').equals(seId).toArray()).sort(byIndex)
}

/** Undo of a set delete: put the set back at its old position. */
export async function restoreSet(set: WorkoutSet, d: FormaDB = db) {
  await d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(set.sessionId)
    if (!session?.exercises.some((e) => e.id === set.sessionExerciseId)) return
    const rest = (await siblingsOf(set.sessionExerciseId, d)).filter((s) => s.id !== set.id)
    const at = Math.max(0, Math.min(set.index, rest.length))
    const ordered = [...rest.slice(0, at), set, ...rest.slice(at)]
    await d.sets.bulkPut(ordered.map((s, i) => ({ ...s, index: i })))
  })
}

/** Undo of "remove from workout": the exercise goes back to `position` with its sets. */
export async function restoreSessionExercise(
  sessionId: string,
  se: SessionExercise,
  position: number,
  sets: WorkoutSet[],
  d: FormaDB = db,
) {
  await d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(sessionId)
    if (!session || session.exercises.some((e) => e.id === se.id)) return
    const list = [...session.exercises]
    list.splice(Math.max(0, Math.min(position, list.length)), 0, se)
    await d.sessions.update(sessionId, { exercises: list })
    await d.sets.bulkPut(sets)
  })
}

/**
 * Undo of a discarded workout (or of an empty finish). Refuses when another
 * workout is already in progress (only one active session may exist).
 */
export async function restoreSession(session: Session, sets: WorkoutSet[], d: FormaDB = db): Promise<boolean> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    if (session.endedAt == null) {
      const active = await d.sessions.filter((s) => s.endedAt == null && s.id !== session.id).first()
      if (active) return false
    }
    await d.sessions.put(session)
    await d.sets.bulkPut(sets)
    return true
  })
}

/** Insert warm-up sets (pre-filled, not done) before the existing sets of a session exercise. */
export async function insertWarmupSets(
  sessionId: string,
  sessionExerciseId: string,
  warmups: Array<{ kg: number; reps: number }>,
  d: FormaDB = db,
): Promise<number> {
  if (!warmups.length) return 0
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(sessionId)
    const se = session?.exercises.find((e) => e.id === sessionExerciseId)
    if (!se) return 0
    const existing = await siblingsOf(sessionExerciseId, d)
    const now = Date.now()
    const fresh: WorkoutSet[] = warmups.map((w, i) => ({
      id: uid(),
      sessionId,
      sessionExerciseId,
      exerciseId: se.exerciseId,
      index: i,
      kind: 'warmup',
      weightKg: w.kg,
      reps: w.reps,
      rpe: null,
      done: false,
      completedAt: 0,
      createdAt: now,
    }))
    await d.sets.bulkPut([...fresh, ...existing.map((s, i) => ({ ...s, index: warmups.length + i }))])
    return fresh.length
  })
}

/** Change one exercise of the session (rest, rep range, superset group…). */
export async function patchSessionExercise(
  sessionId: string,
  sessionExerciseId: string,
  patch: Partial<Omit<SessionExercise, 'id'>>,
  d: FormaDB = db,
) {
  await d.transaction('rw', d.sessions, async () => {
    const session = await d.sessions.get(sessionId)
    if (!session) return
    await d.sessions.update(sessionId, {
      exercises: session.exercises.map((e) => (e.id === sessionExerciseId ? { ...e, ...patch } : e)),
    })
  })
}

/** Superset this exercise with the one below it (joins an existing group). */
export async function supersetWithNext(sessionId: string, sessionExerciseId: string, d: FormaDB = db) {
  await d.transaction('rw', d.sessions, async () => {
    const session = await d.sessions.get(sessionId)
    if (!session) return
    const i = session.exercises.findIndex((e) => e.id === sessionExerciseId)
    const a = session.exercises[i]
    const b = session.exercises[i + 1]
    if (!a || !b) return
    const group = a.supersetGroup || b.supersetGroup || uid()
    const old = new Set([a.supersetGroup, b.supersetGroup].filter(Boolean))
    await d.sessions.update(sessionId, {
      exercises: session.exercises.map((e) =>
        e.id === a.id || e.id === b.id || (e.supersetGroup && old.has(e.supersetGroup)) ? { ...e, supersetGroup: group } : e,
      ),
    })
  })
}

/** Take one exercise out of its superset; a group left with one member dissolves. */
export async function leaveSuperset(sessionId: string, sessionExerciseId: string, d: FormaDB = db) {
  await d.transaction('rw', d.sessions, async () => {
    const session = await d.sessions.get(sessionId)
    const me = session?.exercises.find((e) => e.id === sessionExerciseId)
    if (!session || !me?.supersetGroup) return
    const group = me.supersetGroup
    const left = session.exercises.filter((e) => e.supersetGroup === group && e.id !== me.id)
    await d.sessions.update(sessionId, {
      exercises: session.exercises.map((e) =>
        e.id === me.id || (left.length < 2 && e.supersetGroup === group) ? { ...e, supersetGroup: null } : e,
      ),
    })
  })
}

/** Move an exercise one place up (-1) or down (+1). */
export async function moveSessionExercise(sessionId: string, sessionExerciseId: string, dir: -1 | 1, d: FormaDB = db) {
  const session = await d.sessions.get(sessionId)
  if (!session) return
  const ids = session.exercises.map((e) => e.id)
  const i = ids.indexOf(sessionExerciseId)
  const j = i + dir
  if (i < 0 || j < 0 || j >= ids.length) return
  ;[ids[i], ids[j]] = [ids[j], ids[i]]
  await reorderSessionExercises(sessionId, ids, d)
}

/**
 * Write working weights to a program workout's slots (`targetKg`). Returns the
 * previous values so the change can be reverted with the same call.
 */
export async function setProgramTargets(
  programId: string,
  workoutId: string,
  targets: Record<string, number | null>,
  d: FormaDB = db,
): Promise<Record<string, number | null>> {
  return d.transaction('rw', d.programs, async () => {
    const p = await d.programs.get(programId)
    const previous: Record<string, number | null> = {}
    if (!p) return previous
    const workouts = p.workouts.map((w) =>
      w.id !== workoutId
        ? w
        : {
            ...w,
            exercises: w.exercises.map((slot) => {
              if (!(slot.id in targets)) return slot
              previous[slot.id] = slot.targetKg ?? null
              return { ...slot, targetKg: targets[slot.id] }
            }),
          },
    )
    await d.programs.put({ ...p, workouts, updatedAt: Date.now() })
    return previous
  })
}
