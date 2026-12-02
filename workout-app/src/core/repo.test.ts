import { beforeEach, describe, expect, it } from 'vitest'
import { FormaDB } from './db'
import * as repo from './repo'
import type { Program } from './types'

let d: FormaDB
let i = 0
beforeEach(async () => {
  d = new FormaDB(`test-${i++}`)
  await d.open()
})

const program = (): Program => ({
  id: 'p', name: 'AB', createdAt: 0, updatedAt: 0,
  workouts: [{ id: 'A', name: 'A', exercises: [
    { id: 'slot1', exerciseId: 'barbell-bench-press', sets: 4, repMin: 6, repMax: 10, restSec: 150 },
    { id: 'slot2', exerciseId: 'pec-deck', sets: 3, repMin: 10, repMax: 15, restSec: 90 },
  ] }],
})

describe('session lifecycle', () => {
  it('creates planned sets, ticks with fallback, finishes and prunes', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    let sets = await repo.getSessionSets(s.id, d)
    expect(sets).toHaveLength(7)
    expect(await repo.getActiveSession(d)).toMatchObject({ id: s.id })
    // starting again returns the same active session
    expect((await repo.startSession({ program: p, workout: p.workouts[0] }, d)).id).toBe(s.id)

    const bench = sets.filter((x) => x.exerciseId === 'barbell-bench-press')
    await repo.toggleSetDone(bench[0].id, { weightKg: 80, reps: 8 }, d)
    await repo.updateSet(bench[1].id, { weightKg: 82.5, reps: 6 }, d)
    await repo.toggleSetDone(bench[1].id, { weightKg: 80, reps: 8 }, d)
    sets = await repo.getSessionSets(s.id, d)
    const b1 = sets.find((x) => x.id === bench[1].id)!
    expect(b1).toMatchObject({ done: true, weightKg: 82.5, reps: 6 })

    const finished = await repo.finishSession(s.id, d)
    expect(finished!.endedAt).not.toBeNull()
    expect(finished!.exercises).toHaveLength(1) // pec deck had nothing logged
    const after = await repo.getSessionSets(s.id, d)
    expect(after.map((x) => x.index)).toEqual([0, 1])
    expect(await repo.getActiveSession(d)).toBeUndefined()

    const hist = await repo.getRecentSessionsForExercise('barbell-bench-press', null, 3, d)
    expect(hist).toHaveLength(1)
    expect(hist[0].sets.map((x) => x.weightKg)).toEqual([80, 82.5])
  })

  it('finishing an empty session deletes it', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    expect(await repo.finishSession(s.id, d)).toBeNull()
    expect(await d.sessions.count()).toBe(0)
    expect(await d.sets.count()).toBe(0)
  })

  it('add/remove sets keeps indices contiguous', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    const se = s.exercises[1]
    const added = await repo.addSet(s.id, se.id, 'normal', d)
    expect(added!.index).toBe(3)
    const sets = (await repo.getSessionSets(s.id, d)).filter((x) => x.sessionExerciseId === se.id)
    await repo.removeSet(sets[0].id, d)
    const left = (await repo.getSessionSets(s.id, d)).filter((x) => x.sessionExerciseId === se.id)
    expect(left.map((x) => x.index)).toEqual([0, 1, 2])
  })
})

describe('backup', () => {
  it('round-trips and rejects garbage', async () => {
    const p = program()
    await repo.saveProgram(p, d)
    await repo.logBodyweight(80.5, '2026-12-01', d)
    const b = await repo.exportBackup(d)
    const d2 = new FormaDB(`test-${i++}`)
    await repo.importBackup(JSON.parse(JSON.stringify(b)), d2)
    expect(await d2.programs.count()).toBe(1)
    expect((await d2.bodyweights.toArray())[0].kg).toBe(80.5)
    await expect(repo.importBackup({ foo: 1 }, d2)).rejects.toThrow()
    expect(await d2.programs.count()).toBe(1) // untouched after failed import
  })
  it('bodyweight upserts per day', async () => {
    await repo.logBodyweight(80, '2026-12-01', d)
    await repo.logBodyweight(81, '2026-12-01', d)
    expect(await d.bodyweights.count()).toBe(1)
    expect(await repo.bodyweightAt(new Date(2026, 11, 5).getTime(), d)).toBe(81)
  })
})
