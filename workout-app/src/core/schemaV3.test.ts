/**
 * Dexie v3 (V3-SPEC X1, §4.3, §12.1 "Migration" and "Keys"): a v2 database opens unchanged with
 * empty new tables, a fresh database opens at v3, and the `&externalKey` rule (omit, never null).
 */
import Dexie from 'dexie'
import { describe, expect, it } from 'vitest'
import { FormaDB } from './db'
import { addActivity, normalizeActivity, updateActivity } from './activities'
import type { Activity, ExerciseMemo, Program, Session, WorkoutSet } from './types'

let n = 0
const name = (tag: string) => `schema-v3-${tag}-${n++}`

/** The v1 + v2 schema exactly as Spotter 2.0 shipped it (db.ts version(1) and version(2)). */
function openV2(dbName: string) {
  const v2 = new Dexie(dbName)
  v2.version(1).stores({
    programs: 'id, updatedAt',
    sessions: 'id, startedAt, endedAt, workoutId, programId',
    sets: 'id, sessionId, sessionExerciseId, exerciseId, completedAt, [exerciseId+completedAt]',
    bodyweights: 'id, &day',
    customExercises: 'id',
    settings: 'id',
    exercisePrefs: 'exerciseId',
  })
  v2.version(2).stores({ exerciseMemos: 'exerciseId', meta: 'key' })
  return v2
}

const program: Program = {
  id: 'p1',
  name: 'התוכנית שלי',
  createdAt: 1,
  updatedAt: 2,
  workouts: [{ id: 'A', name: 'A', exercises: [{ id: 's1', exerciseId: 'barbell-bench-press', sets: 4, repMin: 6, repMax: 10, restSec: 180 }] }],
  schedule: { mode: 'weekdays', days: ['A', null, null, null, 'A', null, null], reminder: { enabled: true, time: '07:30' } },
}
const finished: Session = {
  id: 's-done',
  programId: 'p1',
  workoutId: 'A',
  title: 'A',
  startedAt: 1_000,
  endedAt: 5_000,
  exercises: [{ id: 'se1', exerciseId: 'barbell-bench-press', slotId: 's1', repMin: 6, repMax: 10, restSec: 180 }],
}
const live: Session = { ...finished, id: 's-live', startedAt: 9_000, endedAt: null }
const set: WorkoutSet = {
  id: 'x1',
  sessionId: 's-done',
  sessionExerciseId: 'se1',
  exerciseId: 'barbell-bench-press',
  index: 0,
  kind: 'normal',
  weightKg: 80,
  reps: 8,
  rpe: null,
  done: true,
  completedAt: 2_000,
  createdAt: 1_500,
}
const memo: ExerciseMemo = { exerciseId: 'cable-reverse-fly', items: [{ key: 'גובה פולי', value: '14' }], updatedAt: 3 }

const activity = (patch: Partial<Activity> = {}): Activity => ({
  id: `a${n++}`,
  type: 'run',
  startedAt: 10_000,
  endedAt: 10_000 + 1_800_000,
  durationSec: 1800,
  source: 'manual',
  createdAt: 1,
  updatedAt: 1,
  ...patch,
})

describe('Dexie v3', () => {
  it('opens a v2 database with programs, sessions, sets and memos intact, and empty new tables', async () => {
    const dbName = name('upgrade')
    const v2 = openV2(dbName)
    await v2.open()
    await v2.table('programs').put(program)
    await v2.table('sessions').bulkPut([finished, live])
    await v2.table('sets').put(set)
    await v2.table('exerciseMemos').put(memo)
    await v2.table('meta').put({ key: 'migration.v2.reverseFlySlots', value: 7, updatedAt: 7 })
    await v2.table('settings').put({ id: 'app', locale: 'he', units: 'kg', onboarded: true })
    v2.close()

    const d = new FormaDB(dbName)
    await d.open()
    expect(d.verno).toBe(4)
    expect(await d.programs.get('p1')).toEqual(program)
    expect(await d.sessions.get('s-done')).toEqual(finished)
    expect(await d.sessions.get('s-live')).toEqual(live)
    expect(await d.sets.get('x1')).toEqual(set)
    expect(await d.exerciseMemos.get('cable-reverse-fly')).toEqual(memo)
    expect(await d.meta.get('migration.v2.reverseFlySlots')).toMatchObject({ value: 7 })
    expect(await d.settings.get('app')).toEqual({ id: 'app', locale: 'he', units: 'kg', onboarded: true })
    expect(await d.activities.count()).toBe(0)
    expect(await d.heartRate.count()).toBe(0)
    expect(await d.routines.count()).toBe(0)
    // The v2 indexes still answer.
    expect((await d.sets.where('[exerciseId+completedAt]').between(['barbell-bench-press', 1], ['barbell-bench-press', Infinity]).toArray()).map((x) => x.id)).toEqual(['x1'])
    d.close()
  })

  it('a fresh database opens at v3 with every table', async () => {
    const d = new FormaDB(name('fresh'))
    await d.open()
    expect(d.verno).toBe(4)
    // "Delete all data" clears d.tables, so it covers the new tables with no change.
    expect(d.tables.map((t) => t.name).sort()).toEqual(
      ['activities', 'bodyweights', 'customExercises', 'dayPlans', 'exerciseMemos', 'exercisePrefs', 'heartRate', 'meta', 'programs', 'routines', 'sessions', 'sets', 'settings', 'weekPlan'].sort(),
    )
    expect(d.activities.schema.indexes.map((i) => i.name).sort()).toEqual(['externalKey', 'sessionId', 'startedAt', 'type'])
    expect(d.activities.schema.indexes.find((i) => i.name === 'externalKey')!.unique).toBe(true)
    expect(d.heartRate.schema.primKey.keyPath).toEqual(['ownerId', 'segment'])
    d.close()
  })

  it('reopening a v3 database changes nothing', async () => {
    const dbName = name('reopen')
    const d = new FormaDB(dbName)
    await d.activities.put(activity({ id: 'keep' }))
    d.close()
    const again = new FormaDB(dbName)
    expect((await again.activities.get('keep'))?.type).toBe('run')
    again.close()
  })
})

describe('&externalKey: omit, never null', () => {
  it('activities without a key never collide; two with the same key do', async () => {
    const d = new FormaDB(name('keys'))
    await d.activities.bulkAdd([activity(), activity(), activity()])
    expect(await d.activities.count()).toBe(3)
    await d.activities.add(activity({ externalKey: 'hc:abc' }))
    await expect(d.activities.add(activity({ externalKey: 'hc:abc' }))).rejects.toMatchObject({ name: 'ConstraintError' })
    expect(await d.activities.where('externalKey').equals('hc:abc').count()).toBe(1)
    d.close()
  })

  it('the activity helpers strip a null or empty key before it reaches the index', async () => {
    const d = new FormaDB(name('strip'))
    const a = await addActivity({ type: 'run', startedAt: 1, durationSec: 600, externalKey: null as unknown as string }, d)
    const b = await addActivity({ type: 'run', startedAt: 2, durationSec: 600, externalKey: '' }, d)
    expect(a).not.toHaveProperty('externalKey')
    expect(await d.activities.get(a.id)).not.toHaveProperty('externalKey')
    expect(await d.activities.get(b.id)).not.toHaveProperty('externalKey')
    // Clearing a key through an update removes it rather than storing null.
    const c = await addActivity({ type: 'run', startedAt: 3, durationSec: 600, externalKey: 'fit:x:3', source: 'fit' }, d)
    await updateActivity(c.id, { externalKey: null as unknown as string }, d)
    expect(await d.activities.get(c.id)).not.toHaveProperty('externalKey')
    expect(await d.activities.where('externalKey').equals('fit:x:3').count()).toBe(0)
    d.close()
  })

  it('normalizeActivity keeps a real key and returns the same object when nothing changes', () => {
    const withKey = activity({ externalKey: 'hc:1' })
    expect(normalizeActivity(withKey)).toBe(withKey)
    const without = activity()
    expect(normalizeActivity(without)).toBe(without)
    expect(normalizeActivity({ ...without, externalKey: undefined })).not.toHaveProperty('externalKey')
  })
})
