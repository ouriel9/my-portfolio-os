import Dexie from 'dexie'
import { describe, expect, it } from 'vitest'
import { FormaDB } from './db'
import { MIGRATION_FLAGS, migrateReverseFlySlots, migrateSetupMemos, reverseFlyProgram } from './migrations'
import { getExerciseMemo, saveExercisePrefs, setExerciseMemo, startSession } from './repo'
import type { Program, Session, WorkoutSet } from './types'

const program = (id: string, slots: Array<[string, string]>): Program => ({
  id,
  name: id,
  createdAt: 1,
  updatedAt: 2,
  workouts: [
    {
      id: `${id}-w`,
      name: 'A',
      exercises: slots.map(([slotId, exerciseId]) => ({
        id: slotId,
        exerciseId,
        sets: 4,
        repMin: 12,
        repMax: 20,
        restSec: 60,
        notes: `note ${slotId}`,
        targetKg: 15,
      })),
    },
  ],
})

/** The v1 schema exactly as shipped (db.ts version(1)). */
function openV1(name: string) {
  const v1 = new Dexie(name)
  v1.version(1).stores({
    programs: 'id, updatedAt',
    sessions: 'id, startedAt, endedAt, workoutId, programId',
    sets: 'id, sessionId, sessionExerciseId, exerciseId, completedAt, [exerciseId+completedAt]',
    bodyweights: 'id, &day',
    customExercises: 'id',
    settings: 'id',
    exercisePrefs: 'exerciseId',
  })
  return v1
}

const liveSession: Session = {
  id: 'live',
  programId: 'p1',
  workoutId: 'p1-w',
  title: 'A',
  startedAt: 100,
  endedAt: null,
  exercises: [{ id: 'se1', exerciseId: 'face-pull', slotId: 's2', repMin: 12, repMax: 20, restSec: 60 }],
}
const loggedSet: WorkoutSet = {
  id: 'set1',
  sessionId: 'old',
  sessionExerciseId: 'se0',
  exerciseId: 'face-pull',
  index: 0,
  kind: 'normal',
  weightKg: 20,
  reps: 15,
  done: true,
  completedAt: 50,
  createdAt: 40,
}

describe('reverseFlyProgram', () => {
  it('re-points face-pull slots and keeps everything else', () => {
    const p = program('p', [
      ['s1', 'pec-deck'],
      ['s2', 'face-pull'],
    ])
    const next = reverseFlyProgram(p)!
    expect(next.workouts[0].exercises[1]).toEqual({ ...p.workouts[0].exercises[1], exerciseId: 'cable-reverse-fly' })
    expect(next.workouts[0].exercises[0]).toBe(p.workouts[0].exercises[0])
    expect(p.workouts[0].exercises[1].exerciseId).toBe('face-pull') // input untouched
  })
  it('returns null when there is nothing to change', () => {
    expect(reverseFlyProgram(program('p', [['s1', 'pec-deck']]))).toBeNull()
  })
})

describe('schema v2 upgrade', () => {
  it('migrates program slots once, leaves history and the live session alone, copies setup memos', async () => {
    const name = 'upgrade-v2'
    const v1 = openV1(name)
    await v1.open()
    await v1.table('programs').bulkPut([
      program('p1', [
        ['s1', 'barbell-bench-press'],
        ['s2', 'face-pull'],
      ]),
      program('p2', [['s3', 'face-pull']]),
      program('p3', [['s4', 'pull-up']]),
    ])
    await v1.table('sessions').bulkPut([liveSession, { ...liveSession, id: 'old', endedAt: 60, startedAt: 10 }])
    await v1.table('sets').put(loggedSet)
    await v1.table('exercisePrefs').put({ exerciseId: 'face-pull', setup: [{ label: 'Pulley', value: '14' }], updatedAt: 7 })
    v1.close()

    const d = new FormaDB(name)
    await d.open()
    const programs = await d.programs.toArray()
    const ids = programs.flatMap((p) => p.workouts.flatMap((w) => w.exercises.map((e) => `${e.id}:${e.exerciseId}`)))
    expect(ids.sort()).toEqual(['s1:barbell-bench-press', 's2:cable-reverse-fly', 's3:cable-reverse-fly', 's4:pull-up'])
    const s2 = programs.find((p) => p.id === 'p1')!.workouts[0].exercises[1]
    expect(s2).toMatchObject({ sets: 4, repMin: 12, repMax: 20, restSec: 60, notes: 'note s2', targetKg: 15 })
    // History and the unfinished session keep face-pull.
    expect((await d.sessions.get('live'))!.exercises[0].exerciseId).toBe('face-pull')
    expect((await d.sets.get('set1'))!.exerciseId).toBe('face-pull')
    expect(await d.meta.get(MIGRATION_FLAGS.reverseFlySlots)).toBeTruthy()
    expect(await getExerciseMemo('face-pull', d)).toMatchObject({ items: [{ key: 'Pulley', value: '14' }] })

    // Idempotent: a face pull added after the migration stays a face pull.
    await d.programs.put(program('p4', [['s5', 'face-pull']]))
    expect(await migrateReverseFlySlots(d)).toBe(0)
    expect((await d.programs.get('p4'))!.workouts[0].exercises[0].exerciseId).toBe('face-pull')
    d.close()

    // Re-opening does not run it again either.
    const again = new FormaDB(name)
    await again.open()
    expect((await again.programs.get('p4'))!.workouts[0].exercises[0].exerciseId).toBe('face-pull')
    again.close()
  })

  it('a fresh install starts at the current schema (v3) with empty memos/meta and nothing to migrate', async () => {
    const d = new FormaDB('fresh-v2')
    await d.open()
    expect(d.verno).toBe(3)
    expect(await d.meta.count()).toBe(0)
    expect(await migrateReverseFlySlots(d)).toBe(0)
    expect(await d.meta.get(MIGRATION_FLAGS.reverseFlySlots)).toBeTruthy()
    expect(await migrateSetupMemos(d)).toBe(0)
    d.close()
  })

  it('migrates when called directly on a database that has face-pull slots', async () => {
    const d = new FormaDB('direct-v2')
    await d.programs.put(program('p', [['s', 'face-pull']]))
    expect(await migrateReverseFlySlots(d)).toBe(1)
    expect((await d.programs.get('p'))!.workouts[0].exercises[0].exerciseId).toBe('cable-reverse-fly')
    expect(await migrateReverseFlySlots(d)).toBe(0)
    d.close()
  })
})

describe('exercise memos', () => {
  it('set/get, trimming, deleting, and mirroring with ExercisePrefs.setup', async () => {
    const d = new FormaDB('memos')
    expect(await getExerciseMemo('x', d)).toBeUndefined()
    await setExerciseMemo('x', [{ key: ' גובה פולי ', value: '14 ' }, { key: '', value: '' }], d)
    expect((await getExerciseMemo('x', d))!.items).toEqual([{ key: 'גובה פולי', value: '14' }])
    expect((await d.exercisePrefs.get('x'))!.setup).toEqual([{ label: 'גובה פולי', value: '14' }])

    // v1 setup editor → memo
    await saveExercisePrefs('x', { setup: [{ label: 'מושב', value: '3' }] }, d)
    expect((await getExerciseMemo('x', d))!.items).toEqual([{ key: 'מושב', value: '3' }])
    // other prefs patches leave the memo alone
    await saveExercisePrefs('x', { note: 'hi' }, d)
    expect((await getExerciseMemo('x', d))!.items).toEqual([{ key: 'מושב', value: '3' }])

    await setExerciseMemo('x', [], d)
    expect(await getExerciseMemo('x', d)).toBeUndefined()
    expect((await d.exercisePrefs.get('x'))!).toMatchObject({ setup: [], note: 'hi' })
    d.close()
  })

  it('finishing or discarding a session drops its focus state', async () => {
    const d = new FormaDB('focus-meta')
    const s = await startSession({ title: 'X' }, d)
    await d.meta.put({ key: `focus:${s.id}`, value: { v: 1 }, updatedAt: 1 })
    const { discardSession } = await import('./repo')
    await discardSession(s.id, d)
    expect(await d.meta.get(`focus:${s.id}`)).toBeUndefined()
    d.close()
  })
})
