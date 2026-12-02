import { beforeEach, describe, expect, it } from 'vitest'
import { FormaDB } from '@/core/db'
import * as repo from '@/core/repo'
import type { Program } from '@/core/types'
import {
  insertWarmupSets,
  leaveSuperset,
  moveSessionExercise,
  patchSessionExercise,
  restoreSession,
  restoreSessionExercise,
  restoreSet,
  setProgramTargets,
  supersetWithNext,
} from './data'

let d: FormaDB
let n = 0
beforeEach(async () => {
  d = new FormaDB(`workout-data-${n++}`)
  await d.open()
})

const program = (): Program => ({
  id: 'p',
  name: 'AB',
  createdAt: 0,
  updatedAt: 0,
  workouts: [
    {
      id: 'A',
      name: 'A',
      exercises: [
        { id: 'slot1', exerciseId: 'barbell-bench-press', sets: 3, repMin: 6, repMax: 10, restSec: 150 },
        { id: 'slot2', exerciseId: 'pec-deck', sets: 2, repMin: 10, repMax: 15, restSec: 90 },
        { id: 'slot3', exerciseId: 'face-pull', sets: 2, repMin: 12, repMax: 20, restSec: 60 },
      ],
    },
  ],
})

async function start() {
  const p = program()
  await d.programs.put(p)
  const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
  return { p, s }
}

const setsOf = async (seId: string) => (await d.sets.where('sessionExerciseId').equals(seId).toArray()).sort((a, b) => a.index - b.index)

describe('workout data module', () => {
  it('restores a deleted set at its old position', async () => {
    const { s } = await start()
    const bench = s.exercises[0].id
    const before = await setsOf(bench)
    await repo.updateSet(before[1].id, { weightKg: 80, reps: 8 }, d)
    const victim = { ...(await d.sets.get(before[1].id))! }
    await repo.removeSet(victim.id, d)
    expect((await setsOf(bench)).map((x) => x.index)).toEqual([0, 1])
    await restoreSet(victim, d)
    const after = await setsOf(bench)
    expect(after.map((x) => x.id)).toEqual(before.map((x) => x.id))
    expect(after.map((x) => x.index)).toEqual([0, 1, 2])
    expect(after[1]).toMatchObject({ weightKg: 80, reps: 8 })
  })

  it('inserts warm-ups before the working sets', async () => {
    const { s } = await start()
    const bench = s.exercises[0].id
    const added = await insertWarmupSets(s.id, bench, [{ kg: 20, reps: 10 }, { kg: 40, reps: 5 }], d)
    expect(added).toBe(2)
    const all = await setsOf(bench)
    expect(all.map((x) => [x.index, x.kind, x.weightKg])).toEqual([
      [0, 'warmup', 20],
      [1, 'warmup', 40],
      [2, 'normal', null],
      [3, 'normal', null],
      [4, 'normal', null],
    ])
  })

  it('removes and restores an exercise with its sets', async () => {
    const { s } = await start()
    const se = s.exercises[1]
    const sets = await setsOf(se.id)
    await repo.removeSessionExercise(s.id, se.id, d)
    await restoreSessionExercise(s.id, se, 1, sets, d)
    const after = await d.sessions.get(s.id)
    expect(after!.exercises.map((e) => e.id)).toEqual(s.exercises.map((e) => e.id))
    expect(await setsOf(se.id)).toHaveLength(2)
  })

  it('restores a discarded session, but never next to another active one', async () => {
    const { p, s } = await start()
    const sets = await d.sets.where('sessionId').equals(s.id).toArray()
    await repo.discardSession(s.id, d)
    expect(await restoreSession(s, sets, d)).toBe(true)
    expect((await repo.getActiveSession(d))?.id).toBe(s.id)
    await repo.discardSession(s.id, d)
    await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    expect(await restoreSession(s, sets, d)).toBe(false)
  })

  it('patches, reorders and supersets session exercises', async () => {
    const { s } = await start()
    const [a, b, c] = s.exercises
    await patchSessionExercise(s.id, a.id, { restSec: 45 }, d)
    await moveSessionExercise(s.id, c.id, -1, d)
    let cur = (await d.sessions.get(s.id))!
    expect(cur.exercises.map((e) => e.id)).toEqual([a.id, c.id, b.id])
    expect(cur.exercises[0].restSec).toBe(45)

    await supersetWithNext(s.id, c.id, d)
    cur = (await d.sessions.get(s.id))!
    const g = cur.exercises[1].supersetGroup
    expect(g).toBeTruthy()
    expect(cur.exercises[2].supersetGroup).toBe(g)
    expect(cur.exercises[0].supersetGroup ?? null).toBeNull()

    await leaveSuperset(s.id, b.id, d)
    cur = (await d.sessions.get(s.id))!
    expect(cur.exercises.every((e) => !e.supersetGroup)).toBe(true)
  })

  it('an undo after Finish (or after the workout is gone) restores nothing', async () => {
    const { s } = await start()
    const bench = s.exercises[0].id
    const [first, second] = await setsOf(bench)
    await repo.toggleSetDone(first.id, { weightKg: 60, reps: 8 }, d)
    const victim = { ...(await d.sets.get(second.id))! }
    await repo.removeSet(victim.id, d)
    await repo.finishSession(s.id, d)
    expect(await restoreSet(victim, d)).toBe(false)
    expect((await setsOf(bench)).map((x) => [x.index, x.done])).toEqual([[0, true]])

    const other = await start()
    const se = other.s.exercises[1]
    const snap = await setsOf(se.id)
    await repo.removeSessionExercise(other.s.id, se.id, d)
    await repo.discardSession(other.s.id, d)
    expect(await restoreSessionExercise(other.s.id, se, 1, snap, d)).toBe(false)
    expect(await d.sets.where('sessionExerciseId').equals(se.id).count()).toBe(0)
  })

  it('moving an exercise out of a superset leaves no stale group behind', async () => {
    const { s } = await start()
    const [a, b, c] = s.exercises
    await supersetWithNext(s.id, a.id, d) // A+B, C single
    await moveSessionExercise(s.id, b.id, 1, d) // A, C, B
    let cur = (await d.sessions.get(s.id))!
    expect(cur.exercises.map((e) => e.id)).toEqual([a.id, c.id, b.id])
    expect(cur.exercises.every((e) => !e.supersetGroup)).toBe(true)
    await supersetWithNext(s.id, a.id, d) // intends A+C only
    cur = (await d.sessions.get(s.id))!
    const [x, y, z] = cur.exercises
    expect(x.supersetGroup).toBeTruthy()
    expect(y.supersetGroup).toBe(x.supersetGroup)
    expect(z.supersetGroup ?? null).toBeNull()
  })

  it('leaving the middle of a three-exercise superset dissolves the singles around it', async () => {
    const { s } = await start()
    const [a, b] = s.exercises
    await supersetWithNext(s.id, a.id, d)
    await supersetWithNext(s.id, b.id, d) // A+B+C
    let cur = (await d.sessions.get(s.id))!
    expect(new Set(cur.exercises.map((e) => e.supersetGroup)).size).toBe(1)
    await leaveSuperset(s.id, b.id, d)
    cur = (await d.sessions.get(s.id))!
    expect(cur.exercises.map((e) => e.supersetGroup ?? null)).toEqual([null, null, null])
  })

  it('writes program targets and returns the previous values', async () => {
    const { p } = await start()
    const prev = await setProgramTargets(p.id, 'A', { slot1: 82.5, slot2: 50 }, d)
    expect(prev).toEqual({ slot1: null, slot2: null })
    let saved = (await d.programs.get(p.id))!
    expect(saved.workouts[0].exercises.map((x) => x.targetKg ?? null)).toEqual([82.5, 50, null])
    await setProgramTargets(p.id, 'A', prev, d)
    saved = (await d.programs.get(p.id))!
    expect(saved.workouts[0].exercises.map((x) => x.targetKg ?? null)).toEqual([null, null, null])
  })
})
