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

const ex = (id: string): import('./types').ExerciseDef => ({
  id, name: { he: id, en: id, fr: id }, equipment: 'dumbbell', category: 'compound', group: 'chest',
  primary: ['chest'], secondary: [], logType: 'weight_reps', repRange: [8, 12], restSec: 90, incrementKg: 2, animation: null,
})

describe('replaceSessionExercise', () => {
  it('nothing ticked → re-points the session exercise in place and clears drafts', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    const seId = s.exercises[0].id
    const first = (await repo.getSessionSets(s.id, d)).find((x) => x.sessionExerciseId === seId)!
    await repo.updateSet(first.id, { weightKg: 100 }, d)
    const se = await repo.replaceSessionExercise(s.id, seId, ex('dumbbell-bench-press'), d)
    expect(se).toMatchObject({ id: seId, exerciseId: 'dumbbell-bench-press', slotId: null })
    const after = await d.sessions.get(s.id)
    expect(after!.exercises.map((e) => e.exerciseId)).toEqual(['dumbbell-bench-press', 'pec-deck'])
    const sets = (await repo.getSessionSets(s.id, d)).filter((x) => x.sessionExerciseId === seId)
    expect(sets).toHaveLength(4)
    expect(sets.every((x) => x.exerciseId === 'dumbbell-bench-press' && x.weightKg == null)).toBe(true)
  })

  it('never re-labels ticked sets: they stay with the original, the rest move to a new exercise after it', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    const orig = s.exercises[0]
    const bench = (await repo.getSessionSets(s.id, d)).filter((x) => x.sessionExerciseId === orig.id)
    await repo.toggleSetDone(bench[0].id, { weightKg: 100, reps: 5 }, d)
    await repo.updateSet(bench[1].id, { weightKg: 100, reps: 5 }, d) // typed, not ticked
    const se = await repo.replaceSessionExercise(s.id, orig.id, ex('dumbbell-bench-press'), d)

    const session = (await d.sessions.get(s.id))!
    expect(session.exercises.map((e) => [e.exerciseId, e.slotId ?? null])).toEqual([
      ['barbell-bench-press', 'slot1'],
      ['dumbbell-bench-press', null],
      ['pec-deck', 'slot2'],
    ])
    expect(session.exercises[0].id).toBe(orig.id)
    expect(se!.id).toBe(session.exercises[1].id)
    expect(se).toMatchObject({ repMin: orig.repMin, repMax: orig.repMax, restSec: orig.restSec })

    const sets = await repo.getSessionSets(s.id, d)
    const kept = sets.filter((x) => x.sessionExerciseId === orig.id)
    const moved = sets.filter((x) => x.sessionExerciseId === se!.id).sort((a, b) => a.index - b.index)
    expect(kept).toHaveLength(1)
    expect(kept[0]).toMatchObject({ exerciseId: 'barbell-bench-press', weightKg: 100, reps: 5, done: true, index: 0 })
    expect(moved.map((x) => x.index)).toEqual([0, 1, 2])
    expect(moved.every((x) => x.exerciseId === 'dumbbell-bench-press' && !x.done && x.weightKg == null && x.reps == null)).toBe(true)

    // History and records stay with the exercise that was actually lifted.
    await repo.toggleSetDone(moved[0].id, { weightKg: 30, reps: 10 }, d)
    await repo.finishSession(s.id, d)
    expect((await repo.getExerciseSets('barbell-bench-press', d)).map((x) => [x.weightKg, x.reps])).toEqual([[100, 5]])
    expect((await repo.getExerciseSets('dumbbell-bench-press', d)).map((x) => [x.weightKg, x.reps])).toEqual([[30, 10]])
  })

  it('keeps ticked sets contiguous when ticked and open sets interleave', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    const orig = s.exercises[0]
    const bench = (await repo.getSessionSets(s.id, d)).filter((x) => x.sessionExerciseId === orig.id)
    await repo.toggleSetDone(bench[0].id, { weightKg: 80, reps: 8 }, d)
    await repo.toggleSetDone(bench[2].id, { weightKg: 80, reps: 7 }, d)
    const se = await repo.replaceSessionExercise(s.id, orig.id, ex('machine-chest-press'), d)
    const sets = await repo.getSessionSets(s.id, d)
    expect(sets.filter((x) => x.sessionExerciseId === orig.id).map((x) => [x.index, x.reps])).toEqual([[0, 8], [1, 7]])
    expect(sets.filter((x) => x.sessionExerciseId === se!.id).map((x) => x.index)).toEqual([0, 1])
  })

  it('every set ticked → the new exercise starts with one empty set', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    const orig = s.exercises[1]
    for (const x of (await repo.getSessionSets(s.id, d)).filter((x) => x.sessionExerciseId === orig.id))
      await repo.toggleSetDone(x.id, { weightKg: 40, reps: 12 }, d)
    const se = await repo.replaceSessionExercise(s.id, orig.id, ex('cable-crossover'), d)
    const sets = await repo.getSessionSets(s.id, d)
    expect(sets.filter((x) => x.sessionExerciseId === orig.id && x.exerciseId === 'pec-deck')).toHaveLength(3)
    expect(sets.filter((x) => x.sessionExerciseId === se!.id).map((x) => [x.exerciseId, x.done])).toEqual([['cable-crossover', false]])
  })
})

describe('finishSession on a session left open', () => {
  const MIN = 60_000
  it('ends 2 min after the last ticked set when finishing > 30 min later', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    const sets = await repo.getSessionSets(s.id, d)
    const last = s.startedAt + 50 * MIN
    await repo.updateSet(sets[0].id, { done: true, completedAt: s.startedAt + 5 * MIN, weightKg: 80, reps: 8 }, d)
    await repo.updateSet(sets[1].id, { done: true, completedAt: last, weightKg: 80, reps: 8 }, d)
    const now = last + 2 * 24 * 60 * MIN // two days later
    expect(repo.finishTimeFor(await repo.getSessionSets(s.id, d), s.startedAt, now)).toEqual({
      endedAt: last + 2 * MIN, adjusted: true, lastSetAt: last,
    })
    const res = await repo.finishSession(s.id, d, now)
    expect(res).toMatchObject({ endedAt: last + 2 * MIN, endedAtAdjusted: true })
    expect((await d.sessions.get(s.id))!.endedAt).toBe(last + 2 * MIN)
    expect((await d.sessions.get(s.id)) as object).not.toHaveProperty('endedAtAdjusted')
  })

  it('uses the finish time when the last set is recent', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    const sets = await repo.getSessionSets(s.id, d)
    const last = s.startedAt + 40 * MIN
    await repo.updateSet(sets[0].id, { done: true, completedAt: last, weightKg: 80, reps: 8 }, d)
    const now = last + 30 * MIN // exactly at the threshold: not stale
    const res = await repo.finishSession(s.id, d, now)
    expect(res).toMatchObject({ endedAt: now, endedAtAdjusted: false })
  })

  it('finishTimeFor never ends before the start or after now', () => {
    expect(repo.finishTimeFor([], 1000, 5000)).toEqual({ endedAt: 5000, adjusted: false, lastSetAt: null })
    expect(repo.finishTimeFor([{ done: false, completedAt: 0 }], 1000, 5000)).toMatchObject({ endedAt: 5000, adjusted: false })
    const start = 10 * MIN
    expect(repo.finishTimeFor([{ done: true, completedAt: start - MIN }], start, start + 60 * MIN).endedAt).toBe(start + MIN)
  })
})

describe('archived custom exercises', () => {
  it('archive / restore keeps the exercise for lookups', async () => {
    await repo.saveCustomExercise(ex('my-press'), d)
    expect(await repo.isExerciseInUse('my-press', d)).toBe(false)
    await repo.archiveCustomExercise('my-press', d)
    expect(await d.customExercises.get('my-press')).toMatchObject({ archived: true, custom: true })
    await repo.restoreCustomExercise('my-press', d)
    expect((await d.customExercises.get('my-press'))!.archived).toBe(false)
  })
  it('isExerciseInUse sees sets and program slots', async () => {
    const p = program()
    await repo.saveProgram(p, d)
    expect(await repo.isExerciseInUse('pec-deck', d)).toBe(true)
    const s = await repo.startSession({ title: 'free' }, d)
    await repo.addExerciseToSession(s.id, ex('my-row'), { sets: 1 }, d)
    expect(await repo.isExerciseInUse('my-row', d)).toBe(true)
    expect(await repo.isExerciseInUse('nothing', d)).toBe(false)
  })
})

describe('addExerciseToSession rest', () => {
  it('uses the exercise prefs rest, then the exercise rest, then Settings › default rest', async () => {
    const s = await repo.startSession({ title: 'free' }, d)
    await repo.updateSettings({ defaultRestSec: 150 }, d)
    const own = await repo.addExerciseToSession(s.id, ex('a'), { sets: 1 }, d)
    expect(own!.restSec).toBe(90)
    await repo.saveExercisePrefs('b', { restSec: 45 }, d)
    expect((await repo.addExerciseToSession(s.id, ex('b'), { sets: 1 }, d))!.restSec).toBe(45)
    const none = { ...ex('c'), restSec: 0 }
    expect((await repo.addExerciseToSession(s.id, none, { sets: 1 }, d))!.restSec).toBe(150)
  })
})

describe('validateBackup field checks', () => {
  it('rejects records the screens cannot read', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    const good = JSON.parse(JSON.stringify(await repo.exportBackup(d)))
    expect(() => repo.validateBackup(good)).not.toThrow()
    const noKind = structuredClone(good)
    delete noKind.data.sets[0].kind
    expect(() => repo.validateBackup(noKind)).toThrow(repo.BackupError)
    const twoActive = structuredClone(good)
    twoActive.data.sessions.push({ ...twoActive.data.sessions[0], id: 'other' })
    expect(() => repo.validateBackup(twoActive)).toThrow(repo.BackupError)
    expect(s.endedAt).toBeNull()
  })
})

describe('backup referential integrity', () => {
  it('drops sets whose workout is not in the file, and counts them', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    const good = JSON.parse(JSON.stringify(await repo.exportBackup(d)))
    const total = good.data.sets.length
    expect(repo.checkBackup(good).droppedSets).toBe(0)
    expect(repo.checkBackup(good).backup).toBe(good)

    const partial = structuredClone(good)
    const ghost = { ...partial.data.sets[0], id: 'ghost-set', sessionId: 'ghost-session' }
    const ghost2 = { ...partial.data.sets[1], id: 'ghost-set-2', sessionId: 'ghost-session' }
    // Its workout exists, so it stays (it still belongs to a logged workout).
    const stray = { ...partial.data.sets[0], id: 'stray-set', sessionExerciseId: 'not-in-this-session' }
    partial.data.sets.push(ghost, ghost2, stray)
    const checked = repo.checkBackup(partial)
    expect(checked.droppedSets).toBe(2)
    expect(checked.backup.data.sets).toHaveLength(total + 1)
    expect(checked.backup.data.sets.map((x) => x.id)).not.toContain('ghost-set')
    expect(partial.data.sets).toHaveLength(total + 3) // the parsed file itself is not mutated

    const d2 = new FormaDB(`test-${i++}`)
    await repo.importBackup(partial, d2)
    expect(await d2.sets.count()).toBe(total + 1)
    expect(await d2.sets.get('ghost-set')).toBeUndefined()
    expect(s.endedAt).toBeNull()
  })
})

describe('startSession', () => {
  it('a double tap never creates two active sessions', async () => {
    const p = program()
    const [a, b, c] = await Promise.all([
      repo.startSession({ program: p, workout: p.workouts[0] }, d),
      repo.startSession({ program: p, workout: p.workouts[0] }, d),
      repo.startSession({ title: 'free' }, d),
    ])
    expect(b.id).toBe(a.id)
    expect(c.id).toBe(a.id)
    expect(await d.sessions.count()).toBe(1)
    expect(await d.sets.count()).toBe(7)
  })
})

describe('programs: fixed days and the active-program record', () => {
  const ACTIVE = 'schedule.active'
  const scheduled = (): Program => ({
    ...program(),
    id: 'src',
    workouts: [
      { id: 'wa', name: 'A', exercises: [{ id: 's1', exerciseId: 'barbell-bench-press', sets: 3, repMin: 6, repMax: 10, restSec: 120 }] },
      { id: 'wb', name: 'B', exercises: [] },
    ],
    schedule: { mode: 'weekdays', days: ['wa', null, 'wb', null, 'wa', null, null], reminder: { enabled: true, time: '07:30' } },
  })

  it('duplicateProgram maps the fixed days onto the copy’s new workouts and copies their plan history', async () => {
    await d.programs.put(scheduled())
    await repo.setMeta('schedule.since:src', 1_000, d)
    await repo.setMeta('schedule.changed:src', { 2: 2_000 }, d)
    const copy = (await repo.duplicateProgram('src', '(copy)', d))!
    const stored = (await d.programs.get(copy.id))!
    const [a, b] = stored.workouts.map((w) => w.id)
    expect([a, b]).not.toContain('wa')
    expect(stored.schedule).toEqual({ mode: 'weekdays', days: [a, null, b, null, a, null, null], reminder: { enabled: true, time: '07:30' } })
    expect(await repo.getMeta('schedule.since:' + copy.id, d)).toBe(1_000)
    expect(await repo.getMeta('schedule.changed:' + copy.id, d)).toEqual({ 2: 2_000 })
    // The source keeps its own ids.
    expect((await d.programs.get('src'))!.schedule).toEqual(scheduled().schedule)
  })

  it('duplicateProgram leaves a rotation program (or none) as it is', async () => {
    await d.programs.put({ ...scheduled(), schedule: { mode: 'rotation' } })
    const rot = (await repo.duplicateProgram('src', 'x', d))!
    expect((await d.programs.get(rot.id))!.schedule).toEqual({ mode: 'rotation' })
    await d.programs.put(program())
    const none = (await repo.duplicateProgram('p', 'x', d))!
    expect((await d.programs.get(none.id))!.schedule).toBeUndefined()
    expect(await repo.getMeta('schedule.since:' + none.id, d)).toBeUndefined()
    expect(await repo.duplicateProgram('gone', 'x', d)).toBeNull()
  })

  it('activateProgram records when the active program changes, and only then', async () => {
    await repo.activateProgram('p', d)
    const first = await repo.getMeta<{ programId: string; since: number }>(ACTIVE, d)
    expect(first?.programId).toBe('p')
    expect(first?.since).toBeTypeOf('number')
    expect((await repo.getSettings(d)).activeProgramId).toBe('p')
    await repo.setMeta(ACTIVE, { programId: 'p', since: 5 }, d)
    await repo.activateProgram('p', d)
    expect(await repo.getMeta(ACTIVE, d)).toEqual({ programId: 'p', since: 5 })
    // No active program: the record stays as it was.
    await repo.activateProgram(null, d)
    expect((await repo.getSettings(d)).activeProgramId).toBeNull()
    expect(await repo.getMeta(ACTIVE, d)).toEqual({ programId: 'p', since: 5 })
  })

  it('deleteProgram hands "active" to the newest program that is not archived, recorded in the same write', async () => {
    await d.programs.bulkPut([
      { ...program(), id: 'gone', updatedAt: 1 },
      { ...program(), id: 'old', updatedAt: 2 },
      { ...program(), id: 'hidden', updatedAt: 3, archived: true },
    ])
    await repo.setMeta('schedule.since:gone', 1, d)
    await repo.activateProgram('gone', d)
    await repo.deleteProgram('gone', d)
    expect((await repo.getSettings(d)).activeProgramId).toBe('old')
    expect((await repo.getMeta<{ programId: string }>(ACTIVE, d))?.programId).toBe('old')
    expect(await repo.getMeta('schedule.since:gone', d)).toBeUndefined()
    // Deleting another program leaves the active one and its record alone.
    const before = await repo.getMeta(ACTIVE, d)
    await repo.deleteProgram('hidden', d)
    expect((await repo.getSettings(d)).activeProgramId).toBe('old')
    expect(await repo.getMeta(ACTIVE, d)).toEqual(before)
  })
})
