import { describe, expect, it } from 'vitest'
import { db } from '@/core/db'
import { getMeta, getSettings, setMeta, updateSettings } from '@/core/repo'
import type { Program, WeekdayPlan } from '@/core/types'
import { keepActiveRecord, loadActiveHistory, loadActiveRecord, storeActiveRecord } from '@/features/schedule/history'
import { scheduleChangedKey, scheduleSinceKey, staleWeekdays, trainingDayCount } from '@/features/schedule/schedule'
import { archiveProgram, duplicateProgramKeepingDays, restoreProgram, setActiveProgram } from './data'

const source: Program = {
  id: 'src',
  name: 'My program',
  createdAt: 1,
  updatedAt: 1,
  workouts: [
    { id: 'wa', name: 'A', exercises: [{ id: 'x1', exerciseId: 'bench', sets: 3, repMin: 8, repMax: 10, restSec: 120 }] },
    { id: 'wb', name: 'B', exercises: [] },
  ],
  schedule: { mode: 'weekdays', days: ['wa', 'wb', null, 'wa', 'wb', null, null] as WeekdayPlan, reminder: { enabled: true, time: '18:30' } },
}

describe('duplicateProgramKeepingDays', () => {
  it('maps the fixed days onto the copy’s new workout ids and copies the plan history', async () => {
    await db.programs.put(structuredClone(source))
    await setMeta(scheduleSinceKey('src'), 1_000)
    await setMeta(scheduleChangedKey('src'), { 6: 2_000 })

    const copy = await duplicateProgramKeepingDays('src', '(copy)')
    expect(copy).not.toBeNull()
    const stored = (await db.programs.get(copy!.id))!
    const [a, b] = stored.workouts.map((w) => w.id)
    expect(a).not.toBe('wa')
    expect(stored.schedule).toEqual({ mode: 'weekdays', days: [a, b, null, a, b, null, null], reminder: { enabled: true, time: '18:30' } })
    expect(staleWeekdays(stored)).toEqual([])
    expect(trainingDayCount(stored)).toBe(4)
    expect(await getMeta(scheduleSinceKey(copy!.id))).toBe(1_000)
    expect(await getMeta(scheduleChangedKey(copy!.id))).toEqual({ 6: 2_000 })
    // The source is untouched.
    expect((await db.programs.get('src'))!.schedule).toEqual(source.schedule)
  })

  it('a rotation program is copied as it is', async () => {
    await db.programs.put({ ...structuredClone(source), id: 'rot', schedule: { mode: 'rotation' } })
    const copy = await duplicateProgramKeepingDays('rot', '(copy)')
    expect((await db.programs.get(copy!.id))!.schedule).toEqual({ mode: 'rotation' })
    expect(await getMeta(scheduleSinceKey(copy!.id))).toBeUndefined()
  })
})

describe('the active-program record (schedule/history.ts)', () => {
  const prog = (id: string, updatedAt: number): Program => ({ ...structuredClone(source), id, updatedAt })
  const reset = async (active: string | null) => {
    await db.programs.clear()
    await db.meta.clear()
    await db.settings.clear()
    await db.programs.bulkPut([prog('x', 10), prog('y', 20)])
    await updateSettings({ activeProgramId: active })
  }

  it('setActiveProgram records when the program became active; again on the same one keeps it', async () => {
    await reset('y')
    await setActiveProgram('x')
    const first = await loadActiveRecord()
    expect(first?.programId).toBe('x')
    expect(first?.since).toBeTypeOf('number')
    expect((await getSettings()).activeProgramId).toBe('x')
    await setActiveProgram('x')
    expect(await loadActiveRecord()).toEqual(first)
  })

  it('archiving the active program records the one that takes over; the undo puts the old record back', async () => {
    await reset('x')
    await storeActiveRecord({ programId: 'x', since: 1_000 })
    const done = await archiveProgram('x')
    expect(done).toEqual({ wasActive: true, activeRecord: { programId: 'x', since: 1_000 } })
    expect((await getSettings()).activeProgramId).toBe('y')
    const taken = await loadActiveRecord()
    expect(taken?.programId).toBe('y')
    expect(taken!.since!).toBeGreaterThan(1_000)

    await restoreProgram('x', done!.wasActive, done!.activeRecord)
    expect((await getSettings()).activeProgramId).toBe('x')
    expect(await loadActiveRecord()).toEqual({ programId: 'x', since: 1_000 })
  })

  it('archiving another program leaves the record alone', async () => {
    await reset('x')
    await storeActiveRecord({ programId: 'x', since: 1_000 })
    expect(await archiveProgram('y')).toEqual({ wasActive: false, activeRecord: null })
    expect(await loadActiveRecord()).toEqual({ programId: 'x', since: 1_000 })
  })

  it('the Train tab keeps a missing record, but never one for a program no longer active or already recorded', async () => {
    await reset('x')
    await keepActiveRecord({ programId: 'x', since: null })
    expect(await loadActiveRecord()).toEqual({ programId: 'x', since: null })
    // Already recorded for x: not overwritten.
    await keepActiveRecord({ programId: 'x', since: 5_000 })
    expect(await loadActiveRecord()).toEqual({ programId: 'x', since: null })
    // y is no longer active (x became active since the read): nothing written.
    await keepActiveRecord({ programId: 'y', since: 5_000 })
    expect(await loadActiveRecord()).toEqual({ programId: 'x', since: null })
  })

  it('loadActiveHistory: a program made active today judges no day before today', async () => {
    await reset('y')
    await setMeta(scheduleSinceKey('x'), 1_000)
    await setActiveProgram('x')
    const { history, store } = await loadActiveHistory('x', Date.now())
    expect(store).toBeNull()
    expect(history.since).toBe((await loadActiveRecord())!.since)
  })
})
