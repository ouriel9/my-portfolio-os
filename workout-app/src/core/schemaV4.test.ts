/**
 * Dexie v4 (3.2, requests §6): the weekly plan. A v3 database upgrades with every plan kept: the
 * programs' lifting days stay as they were, each routine's weekday slots move into `weekPlan`
 * (warm-ups before the lifting workout, the others after), and the routines lose `days`. A backup
 * made before 3.2 is restored the same way.
 */
import Dexie from 'dexie'
import { describe, expect, it } from 'vitest'
import { FormaDB } from './db'
import { migrateRoutineDaysToPlan, PLAN_FLAG, planFromRoutines, withoutDays, type MetaRow } from './migrations'
import { BACKUP_FORMAT, exportBackup, importBackup } from './repo'
import type { Program, StretchRoutine, WeekPlanDay } from './types'

let n = 0
const name = (tag: string) => `schema-v4-${tag}-${n++}`

/** The v1–v3 schema exactly as Spotter 3.1 shipped it (db.ts versions 1, 2 and 3). */
function openV3(dbName: string) {
  const v3 = new Dexie(dbName)
  v3.version(1).stores({
    programs: 'id, updatedAt',
    sessions: 'id, startedAt, endedAt, workoutId, programId',
    sets: 'id, sessionId, sessionExerciseId, exerciseId, completedAt, [exerciseId+completedAt]',
    bodyweights: 'id, &day',
    customExercises: 'id',
    settings: 'id',
    exercisePrefs: 'exerciseId',
  })
  v3.version(2).stores({ exerciseMemos: 'exerciseId', meta: 'key' })
  v3.version(3).stores({ activities: 'id, startedAt, type, sessionId, &externalKey', heartRate: '[ownerId+segment], ownerId', routines: 'id' })
  return v3
}

const program: Program = {
  id: 'p1',
  name: 'התוכנית שלי',
  createdAt: 1,
  updatedAt: 2,
  workouts: [
    { id: 'A', name: 'A', exercises: [] },
    { id: 'B', name: 'B', exercises: [] },
  ],
  schedule: { mode: 'weekdays', days: ['A', 'B', null, 'A', 'B', null, null], reminder: { enabled: true, time: '07:30' } },
}
const other: Program = { ...program, id: 'p2', schedule: { mode: 'weekdays', days: [null, 'A', null, null, null, 'B', null] } }
const routine = (id: string, role: StretchRoutine['role'], days?: StretchRoutine['days'], hidden = false): StretchRoutine => ({
  id,
  role,
  exercises: [],
  ...(days ? { days } : {}),
  ...(hidden ? { hidden } : {}),
  createdAt: n++,
  updatedAt: 1,
})
const routines = [
  routine('full', 'mobility', [3]),
  routine('warm', 'warm-up', [0, 3]),
  routine('cool', 'cool-down', [0]),
  routine('off', 'quick', [1], true),
  routine('none', 'quick'),
]
const ids = () => {
  let i = 0
  return () => `i${++i}`
}
const shape = (rows: WeekPlanDay[]) =>
  [...rows]
    .sort((a, b) => a.weekday - b.weekday)
    .map((r) => [r.weekday, r.items.map((x) => (x.kind === 'routine' ? x.routineId : x.kind))])

describe('planFromRoutines', () => {
  it('puts each visible routine on its weekdays, warm-ups before the lifting workout', () => {
    expect(shape(planFromRoutines(routines, ids(), 5))).toEqual([
      [0, ['warm', 'lifting', 'cool']],
      [3, ['warm', 'lifting', 'full']],
    ])
  })
  it('writes nothing without slots', () => {
    expect(planFromRoutines([routine('x', 'quick', [])], ids(), 5)).toEqual([])
  })
})

describe('Dexie v4', () => {
  it('upgrades a v3 database keeping every plan: lifting days on the programs, routine slots in the week', async () => {
    const dbName = name('upgrade')
    const v3 = openV3(dbName)
    await v3.open()
    await v3.table('programs').bulkPut([program, other])
    await v3.table('routines').bulkPut(routines)
    await v3.table('settings').put({ id: 'app', locale: 'he', units: 'kg', onboarded: true, activeProgramId: 'p1' })
    v3.close()

    const d = new FormaDB(dbName)
    await d.open()
    expect(d.verno).toBe(4)
    // The lifting plans are untouched, the active one and the other alike.
    expect(await d.programs.get('p1')).toEqual(program)
    expect(await d.programs.get('p2')).toEqual(other)
    expect(shape(await d.weekPlan.toArray())).toEqual([
      [0, ['warm', 'lifting', 'cool']],
      [3, ['warm', 'lifting', 'full']],
    ])
    // The routines keep everything but their slots (the plan holds them now).
    const after = await d.routines.toArray()
    expect(after.every((r) => !('days' in r))).toBe(true)
    const brief = (rs: StretchRoutine[]) => rs.map(({ id, role, hidden }) => ({ id, role, hidden })).sort((a, b) => a.id.localeCompare(b.id))
    expect(brief(after)).toEqual(brief(routines))
    expect(await d.meta.get(PLAN_FLAG)).toBeTruthy()
    expect(await d.dayPlans.count()).toBe(0)
    d.close()
  })

  it('a fresh database opens at v4 with an empty plan', async () => {
    const d = new FormaDB(name('fresh'))
    await d.open()
    expect(d.verno).toBe(4)
    expect(await d.weekPlan.count()).toBe(0)
    expect(await d.dayPlans.count()).toBe(0)
    d.close()
  })

  it('the move runs once, and never writes over a weekday the plan already has', async () => {
    const meta = new Map<string, MetaRow>()
    const rows = new Map<number, WeekPlanDay>([[0, { weekday: 0, items: [{ id: 'keep', kind: 'activity', type: 'tennis' }], updatedAt: 1 }]])
    const stored = new Map(routines.map((r) => [r.id, r]))
    const t = {
      routines: { toArray: async () => [...stored.values()], get: async (k: string) => stored.get(k), put: async (r: StretchRoutine) => void stored.set(r.id, r) },
      weekPlan: { toArray: async () => [...rows.values()], put: async (r: WeekPlanDay) => void rows.set(r.weekday, r) },
      meta: { toArray: async () => [...meta.values()], get: async (k: string) => meta.get(k), put: async (r: MetaRow) => void meta.set(r.key, r) },
    }
    expect(await migrateRoutineDaysToPlan(t, ids(), 9)).toBe(1)
    expect(rows.get(0)!.items.map((i) => i.id)).toEqual(['keep'])
    expect(shape([...rows.values()])).toEqual([
      [0, ['activity']],
      [3, ['warm', 'lifting', 'full']],
    ])
    expect(await migrateRoutineDaysToPlan(t, ids(), 10)).toBe(0)
  })
})

describe('backups and the plan', () => {
  it('a backup carries the plan and the dates; restoring it brings them back', async () => {
    const d = new FormaDB(name('backup'))
    await d.open()
    await d.programs.put(program)
    await d.weekPlan.put({ weekday: 1, items: [{ id: 't', kind: 'activity', type: 'tennis' }, { id: 'L', kind: 'lifting' }], updatedAt: 1 })
    await d.dayPlans.put({ day: '2026-12-21', items: [{ id: 'r', kind: 'activity', type: 'run', replaces: 't' }], updatedAt: 1 })
    const file = JSON.parse(JSON.stringify(await exportBackup(d)))
    expect(file.data.weekPlan).toHaveLength(1)
    expect(file.data.dayPlans).toHaveLength(1)
    await d.weekPlan.clear()
    await d.dayPlans.clear()
    await importBackup(file, d)
    expect(await d.weekPlan.get(1)).toMatchObject({ items: [{ id: 't' }, { id: 'L' }] })
    expect(await d.dayPlans.get('2026-12-21')).toMatchObject({ items: [{ kind: 'activity', type: 'run', replaces: 't' }] })
    d.close()
  })

  it("a backup made before 3.2 moves its routines' slots into the plan", async () => {
    const d = new FormaDB(name('old-backup'))
    await d.open()
    const file = {
      format: BACKUP_FORMAT,
      version: 1,
      exportedAt: 1,
      data: { programs: [program], sessions: [], sets: [], bodyweights: [], customExercises: [], settings: [], routines: routines.map((r) => ({ ...r })) },
    }
    await importBackup(file, d)
    expect(shape(await d.weekPlan.toArray())).toEqual([
      [0, ['warm', 'lifting', 'cool']],
      [3, ['warm', 'lifting', 'full']],
    ])
    expect((await d.routines.toArray()).every((r) => !('days' in r))).toBe(true)
    expect(await d.programs.get('p1')).toEqual(program)
    d.close()
  })

  it('withoutDays leaves a routine without slots as it is', () => {
    const r = routine('x', 'quick')
    expect(withoutDays(r)).toBe(r)
  })
})
