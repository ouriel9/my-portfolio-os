/**
 * Workout-module writes that core/repo.ts doesn't cover yet (undo restores,
 * warm-up insertion, per-session exercise patches, supersets and moves, program targets).
 * Same conventions as repo: one Dexie transaction per action, contiguous set
 * indices, kg storage. Tested in data.test.ts.
 */
import { db, type FormaDB } from '@/core/db'
import { uid } from '@/core/id'
import type { Session, SessionExercise, WorkoutSet } from '@/core/types'

const byIndex = (a: WorkoutSet, b: WorkoutSet) => a.index - b.index

async function siblingsOf(seId: string, d: FormaDB) {
  return (await d.sets.where('sessionExerciseId').equals(seId).toArray()).sort(byIndex)
}

export type RestoreResult = 'restored' | 'ended' | 'exercise-gone'

/**
 * Undo of a set delete: put the set back at its old position, under the exercise its session
 * exercise holds NOW ("Replace exercise" may have re-pointed it meanwhile: the set then comes
 * back as an open set of the new exercise, its old numbers cleared, so nothing is logged into
 * the old exercise's history). Refused when the workout is gone or already finished (finishing
 * drops unticked sets, so an undo after Finish must not slip one back in: 'ended'), or its
 * session exercise was removed meanwhile ('exercise-gone').
 */
export async function restoreSet(set: WorkoutSet, d: FormaDB = db): Promise<RestoreResult> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(set.sessionId)
    if (!session || session.endedAt != null) return 'ended'
    const se = session.exercises.find((e) => e.id === set.sessionExerciseId)
    if (!se) return 'exercise-gone'
    const back: WorkoutSet =
      se.exerciseId === set.exerciseId
        ? set
        : {
            ...set,
            exerciseId: se.exerciseId,
            weightKg: null,
            reps: null,
            durationSec: null,
            rpe: null,
            done: false,
            completedAt: 0,
          }
    const rest = (await siblingsOf(set.sessionExerciseId, d)).filter((s) => s.id !== set.id)
    const at = Math.max(0, Math.min(set.index, rest.length))
    const ordered = [...rest.slice(0, at), back, ...rest.slice(at)]
    await d.sets.bulkPut(ordered.map((s, i) => ({ ...s, index: i })))
    return 'restored'
  })
}

/**
 * Undo of "remove from workout": the exercise goes back to `position` with its sets.
 * Refused (false) when the workout is gone or finished meanwhile.
 */
export async function restoreSessionExercise(
  sessionId: string,
  se: SessionExercise,
  position: number,
  sets: WorkoutSet[],
  d: FormaDB = db,
): Promise<boolean> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(sessionId)
    if (!session || session.endedAt != null || session.exercises.some((e) => e.id === se.id)) return false
    const list = [...session.exercises]
    list.splice(Math.max(0, Math.min(position, list.length)), 0, se)
    await d.sessions.update(sessionId, { exercises: normalizeSupersets(list) })
    await d.sets.bulkPut(sets)
    return true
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

/**
 * Supersets are runs of ADJACENT exercises sharing a group id (what groupBlocks shows).
 * After a move, a removal or a leave, a run can be left with one member or split in two:
 * single members lose their group and a later run reusing an id gets a fresh one, so a
 * stale id can never pull a distant exercise into a new superset.
 */
export function normalizeSupersets(list: readonly SessionExercise[]): SessionExercise[] {
  const out = list.map((e) => ({ ...e }))
  const seen = new Set<string>()
  let i = 0
  while (i < out.length) {
    const g = out[i].supersetGroup
    if (!g) {
      out[i].supersetGroup = null
      i++
      continue
    }
    let j = i
    while (j + 1 < out.length && out[j + 1].supersetGroup === g) j++
    if (j === i) out[i].supersetGroup = null
    else {
      const id = seen.has(g) ? uid() : g
      seen.add(g)
      for (let k = i; k <= j; k++) out[k].supersetGroup = id
    }
    i = j + 1
  }
  return out
}

/** Indices [from, to] of the adjacent run around `i` sharing its group (just [i, i] when ungrouped). */
function runAround(list: readonly SessionExercise[], i: number): [number, number] {
  const g = list[i]?.supersetGroup
  if (!g) return [i, i]
  let a = i
  let b = i
  while (a > 0 && list[a - 1].supersetGroup === g) a--
  while (b + 1 < list.length && list[b + 1].supersetGroup === g) b++
  return [a, b]
}

/** Superset this exercise with the one below it (joining the adjacent runs of both, if any). */
export async function supersetWithNext(sessionId: string, sessionExerciseId: string, d: FormaDB = db) {
  await d.transaction('rw', d.sessions, async () => {
    const session = await d.sessions.get(sessionId)
    if (!session) return
    const list = normalizeSupersets(session.exercises)
    const i = list.findIndex((e) => e.id === sessionExerciseId)
    if (i < 0 || i + 1 >= list.length) return
    const [from] = runAround(list, i)
    const [, to] = runAround(list, i + 1)
    const group = list[i].supersetGroup || list[i + 1].supersetGroup || uid()
    for (let k = from; k <= to; k++) list[k].supersetGroup = group
    await d.sessions.update(sessionId, { exercises: normalizeSupersets(list) })
  })
}

/** Take one exercise out of its superset; a run left with one member dissolves, a split run becomes two. */
export async function leaveSuperset(sessionId: string, sessionExerciseId: string, d: FormaDB = db) {
  await d.transaction('rw', d.sessions, async () => {
    const session = await d.sessions.get(sessionId)
    if (!session?.exercises.some((e) => e.id === sessionExerciseId && e.supersetGroup)) return
    const list = session.exercises.map((e) => (e.id === sessionExerciseId ? { ...e, supersetGroup: null } : e))
    await d.sessions.update(sessionId, { exercises: normalizeSupersets(list) })
  })
}

/**
 * The exercise order after moving `id` one step up (-1) or down (+1), or null when it can't move.
 * Supersets move as blocks: inside a superset a member swaps with its neighbour member; a member
 * at the edge of its superset takes the whole superset past the neighbouring block, and a single
 * exercise jumps over a neighbouring superset as a whole, so a move never breaks a superset up
 * (leaving one is "Remove from superset").
 */
export function movedExercises(list: readonly SessionExercise[], id: string, dir: -1 | 1): SessionExercise[] | null {
  const cur = normalizeSupersets(list)
  const i = cur.findIndex((e) => e.id === id)
  if (i < 0) return null
  const [a, b] = runAround(cur, i)
  const j = i + dir
  if (a !== b && j >= a && j <= b) {
    ;[cur[i], cur[j]] = [cur[j], cur[i]]
    return cur
  }
  const edge = dir < 0 ? a - 1 : b + 1
  if (edge < 0 || edge >= cur.length) return null
  const [na, nb] = runAround(cur, edge)
  const block = cur.slice(a, b + 1)
  const neighbour = cur.slice(na, nb + 1)
  return normalizeSupersets(
    dir < 0
      ? [...cur.slice(0, na), ...block, ...neighbour, ...cur.slice(b + 1)]
      : [...cur.slice(0, a), ...neighbour, ...block, ...cur.slice(nb + 1)],
  )
}

/** Move an exercise one step up (-1) or down (+1); see `movedExercises`. */
export async function moveSessionExercise(sessionId: string, sessionExerciseId: string, dir: -1 | 1, d: FormaDB = db) {
  await d.transaction('rw', d.sessions, async () => {
    const session = await d.sessions.get(sessionId)
    if (!session) return
    const exercises = movedExercises(session.exercises, sessionExerciseId, dir)
    if (exercises) await d.sessions.update(sessionId, { exercises })
  })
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
