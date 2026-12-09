/**
 * V3-WORKOUT-UX §6.2 / §6.4: the workout-screen settings (screenAwake and its v2 shadow
 * keepScreenOn, notificationStyle, earbudChime, debugForceLive, garminRecord) and the focus menu's
 * repository operations (Replace and Later, with their inverses).
 */
import { beforeEach, describe, expect, it } from 'vitest'
import { FormaDB } from './db'
import * as repo from './repo'
import type { Program, Settings } from './types'

let d: FormaDB
let i = 0
beforeEach(async () => {
  d = new FormaDB(`focus-ops-${i++}`)
  await d.open()
})

describe('workout-screen settings (§6.2, §6.4 migration)', () => {
  it('a new install reads smart, auto, chime on, force-live off, recording on', async () => {
    expect(await repo.getSettings(d)).toMatchObject({
      screenAwake: 'smart',
      keepScreenOn: true,
      notificationStyle: 'auto',
      earbudChime: true,
      debugForceLive: false,
      garminRecord: true,
    })
    await repo.updateSettings({ restSound: false }, d)
    expect(await d.settings.get('app')).toMatchObject({ screenAwake: 'smart', keepScreenOn: true })
  })

  it('a v2 row keeps its behaviour: keepScreenOn true → always, false → off', async () => {
    const { screenAwake, notificationStyle, earbudChime, debugForceLive, garminRecord, ...v2 } = repo.DEFAULT_SETTINGS
    void [screenAwake, notificationStyle, earbudChime, debugForceLive, garminRecord]
    await d.settings.put({ ...v2, keepScreenOn: true } as Settings)
    expect((await repo.getSettings(d)).screenAwake).toBe('always')
    await d.settings.put({ ...v2, keepScreenOn: false } as Settings)
    expect(await repo.getSettings(d)).toMatchObject({ screenAwake: 'off', keepScreenOn: false })
    // The first write stores the mapped value, so the choice survives the shadow switch.
    await repo.updateSettings({ restSound: false }, d)
    expect(await d.settings.get('app')).toMatchObject({ screenAwake: 'off', keepScreenOn: false })
  })

  it('keepScreenOn is always written as screenAwake !== off (older builds and backups round-trip)', async () => {
    await repo.updateSettings({ screenAwake: 'off' }, d)
    expect(await d.settings.get('app')).toMatchObject({ screenAwake: 'off', keepScreenOn: false })
    await repo.updateSettings({ screenAwake: 'always' }, d)
    expect(await d.settings.get('app')).toMatchObject({ screenAwake: 'always', keepScreenOn: true })
    await repo.updateSettings({ screenAwake: 'smart' }, d)
    expect(await d.settings.get('app')).toMatchObject({ screenAwake: 'smart', keepScreenOn: true })
    // The v2 switch still works: off is off; on keeps a smart choice, and turns 'off' into 'always'.
    await repo.updateSettings({ keepScreenOn: true }, d)
    expect((await repo.getSettings(d)).screenAwake).toBe('smart')
    await repo.updateSettings({ keepScreenOn: false }, d)
    expect((await repo.getSettings(d)).screenAwake).toBe('off')
    await repo.updateSettings({ keepScreenOn: true }, d)
    expect((await repo.getSettings(d)).screenAwake).toBe('always')
    // A newer backup's unknown value reads as the v2 shadow, then the default.
    expect(repo.withSettingsDefaults({ id: 'app', screenAwake: 'dim' as never, keepScreenOn: false }).screenAwake).toBe('off')
    expect(repo.withSettingsDefaults({ id: 'app', screenAwake: 'dim' as never }).screenAwake).toBe('smart')
  })

  it('wrong-typed values read as their defaults; choices stick', async () => {
    expect(
      repo.withSettingsDefaults({ id: 'app', notificationStyle: 'loud' as never, earbudChime: 'yes' as never, debugForceLive: 1 as never, garminRecord: null as never }),
    ).toMatchObject({ notificationStyle: 'auto', earbudChime: true, debugForceLive: false, garminRecord: true })
    await repo.updateSettings({ notificationStyle: 'live', earbudChime: false, debugForceLive: true, garminRecord: false }, d)
    expect(await repo.getSettings(d)).toMatchObject({ notificationStyle: 'live', earbudChime: false, debugForceLive: true, garminRecord: false })
  })

  it('Garmin 2b: heart rate from the watch and the open request are on by default; a wrong type reads as on; off sticks', async () => {
    expect(await repo.getSettings(d)).toMatchObject({ watchHeartRate: true, openWatchApp: true })
    expect(repo.withSettingsDefaults({ id: 'app', watchHeartRate: 'no' as never, openWatchApp: 0 as never })).toMatchObject({ watchHeartRate: true, openWatchApp: true })
    await repo.updateSettings({ watchHeartRate: false, openWatchApp: false }, d)
    expect(await repo.getSettings(d)).toMatchObject({ watchHeartRate: false, openWatchApp: false, garminRecord: true })
  })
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
        { id: 'slot1', exerciseId: 'barbell-bench-press', sets: 3, repMin: 6, repMax: 10, restSec: 150, targetKg: 80 },
        { id: 'slot2', exerciseId: 'pec-deck', sets: 2, repMin: 10, repMax: 15, restSec: 90 },
        { id: 'slot3', exerciseId: 'cable-reverse-fly', sets: 2, repMin: 12, repMax: 15, restSec: 60, supersetGroup: 'g' },
        { id: 'slot4', exerciseId: 'lateral-raise', sets: 2, repMin: 12, repMax: 15, restSec: 60, supersetGroup: 'g' },
      ],
    },
  ],
})

async function started() {
  const p = program()
  const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
  const sets = await repo.getSessionSets(s.id, d)
  return { s, sets }
}

describe('replaceSessionExerciseAt / undoReplaceSessionExercise', () => {
  it('nothing logged: re-points in place; undo restores the exercise, the slot and the typed values', async () => {
    const { s, sets } = await started()
    const bench = sets.filter((x) => x.exerciseId === 'barbell-bench-press')
    await repo.updateSet(bench[2].id, { weightKg: 85 }, d)
    const r = await repo.replaceSessionExerciseAt(s.id, 0, 'dumbbell-bench-press', d)
    expect(r).not.toBeNull()
    expect(r!.session.exercises[0]).toMatchObject({ id: s.exercises[0].id, exerciseId: 'dumbbell-bench-press', slotId: null })
    expect((await d.sets.get(bench[2].id))!.weightKg).toBeNull()

    const back = await repo.undoReplaceSessionExercise(r!.undo, d)
    expect(back!.exercises).toEqual(s.exercises)
    expect((await d.sessions.get(s.id))!.exercises).toEqual(s.exercises)
    const after = await repo.getSessionSets(s.id, d)
    for (const x of bench) expect(after.find((y) => y.id === x.id)).toMatchObject({ exerciseId: 'barbell-bench-press', sessionExerciseId: x.sessionExerciseId, index: x.index })
    expect(after.find((y) => y.id === bench[2].id)!.weightKg).toBe(85)
  })

  it('some sets logged: the rest move to a new session exercise; undo merges them back', async () => {
    const { s, sets } = await started()
    const bench = sets.filter((x) => x.exerciseId === 'barbell-bench-press')
    await repo.toggleSetDone(bench[0].id, { weightKg: 80, reps: 8 }, d)
    const r = await repo.replaceSessionExerciseAt(s.id, 0, 'dumbbell-bench-press', d)
    expect(r!.session.exercises).toHaveLength(5)
    expect(r!.session.exercises[1]).toMatchObject({ exerciseId: 'dumbbell-bench-press', repMin: 6, repMax: 10, restSec: 150 })
    expect(r!.undo.addedSetId).toBeNull()

    await repo.undoReplaceSessionExercise(r!.undo, d)
    const session = (await d.sessions.get(s.id))!
    expect(session.exercises).toEqual(s.exercises)
    const after = (await repo.getSessionSets(s.id, d)).filter((x) => x.sessionExerciseId === s.exercises[0].id)
    expect(after.map((x) => [x.id, x.index, x.exerciseId, x.done])).toEqual([
      [bench[0].id, 0, 'barbell-bench-press', true],
      [bench[1].id, 1, 'barbell-bench-press', false],
      [bench[2].id, 2, 'barbell-bench-press', false],
    ])
  })

  it('a set logged on the new exercise since keeps it; only the open sets go back', async () => {
    const { s, sets } = await started()
    const bench = sets.filter((x) => x.exerciseId === 'barbell-bench-press')
    const r = await repo.replaceSessionExerciseAt(s.id, 0, 'dumbbell-bench-press', d)
    await repo.toggleSetDone(bench[0].id, { weightKg: 30, reps: 10 }, d)
    await repo.undoReplaceSessionExercise(r!.undo, d)
    const session = (await d.sessions.get(s.id))!
    expect(session.exercises.map((e) => e.exerciseId)).toEqual(['barbell-bench-press', 'dumbbell-bench-press', 'pec-deck', 'cable-reverse-fly', 'lateral-raise'])
    expect(session.exercises[0]).toEqual(s.exercises[0])
    const all = await repo.getSessionSets(s.id, d)
    expect(all.find((x) => x.id === bench[0].id)).toMatchObject({ exerciseId: 'dumbbell-bench-press', sessionExerciseId: session.exercises[1].id, index: 0, done: true })
    expect(all.filter((x) => x.sessionExerciseId === s.exercises[0].id).map((x) => [x.id, x.index])).toEqual([
      [bench[1].id, 0],
      [bench[2].id, 1],
    ])
  })

  it('every set logged: the blank set the replace added goes on undo', async () => {
    const { s, sets } = await started()
    const deck = sets.filter((x) => x.exerciseId === 'pec-deck')
    for (const x of deck) await repo.toggleSetDone(x.id, { weightKg: 40, reps: 12 }, d)
    const r = await repo.replaceSessionExerciseAt(s.id, 1, 'cable-crossover', d)
    expect(r!.undo.addedSetId).not.toBeNull()
    await repo.undoReplaceSessionExercise(r!.undo, d)
    expect((await d.sessions.get(s.id))!.exercises).toEqual(s.exercises)
    expect(await d.sets.get(r!.undo.addedSetId!)).toBeUndefined()
  })

  it('the same exercise or a missing index is not a replace', async () => {
    const { s } = await started()
    expect(await repo.replaceSessionExerciseAt(s.id, 0, 'barbell-bench-press', d)).toBeNull()
    expect(await repo.replaceSessionExerciseAt(s.id, 9, 'pec-deck', d)).toBeNull()
  })
})

describe('moveSessionExerciseToEnd / restoreSessionExerciseOrder', () => {
  it('moves the exercise (logged sets along) to the end; the order comes back', async () => {
    const { s, sets } = await started()
    await repo.toggleSetDone(sets[0].id, { weightKg: 80, reps: 8 }, d)
    const r = await repo.moveSessionExerciseToEnd(s.id, 0, d)
    expect(r!.session.exercises.map((e) => e.exerciseId)).toEqual(['pec-deck', 'cable-reverse-fly', 'lateral-raise', 'barbell-bench-press'])
    expect(r!.order).toEqual(s.exercises.map((e) => e.id))
    expect((await d.sets.get(sets[0].id))!.done).toBe(true)
    const back = await repo.restoreSessionExerciseOrder(s.id, r!.order, d)
    expect(back!.exercises).toEqual(s.exercises)
    expect((await d.sessions.get(s.id))!.exercises).toEqual(s.exercises)
  })

  it('a superset block moves together; the last exercise (or block) does not move', async () => {
    const { s } = await started()
    expect(await repo.moveSessionExerciseToEnd(s.id, 3, d)).toBeNull()
    expect(await repo.moveSessionExerciseToEnd(s.id, 2, d)).toBeNull()
    const order = s.exercises.map((e) => e.id)
    await repo.reorderSessionExercises(s.id, [order[2], order[3], order[0], order[1]], d)
    const r = await repo.moveSessionExerciseToEnd(s.id, 1, d)
    expect(r!.session.exercises.map((e) => e.exerciseId)).toEqual(['barbell-bench-press', 'pec-deck', 'cable-reverse-fly', 'lateral-raise'])
  })

  it('restoring keeps exercises added since (after the known ones) and ignores ids that are gone', async () => {
    const { s } = await started()
    const r = await repo.moveSessionExerciseToEnd(s.id, 0, d)
    const added = await repo.addExerciseToSession(
      s.id,
      { id: 'face-pull', repRange: [12, 15], restSec: 60 } as Parameters<typeof repo.addExerciseToSession>[1],
      {},
      d,
    )
    const back = await repo.restoreSessionExerciseOrder(s.id, ['gone', ...r!.order], d)
    expect(back!.exercises.map((e) => e.id)).toEqual([...s.exercises.map((e) => e.id), added!.id])
  })
})
