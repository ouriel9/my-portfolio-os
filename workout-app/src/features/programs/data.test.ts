import { describe, expect, it } from 'vitest'
import { db } from '@/core/db'
import { getMeta, setMeta } from '@/core/repo'
import type { Program, WeekdayPlan } from '@/core/types'
import { scheduleChangedKey, scheduleSinceKey, staleWeekdays, trainingDayCount } from '@/features/schedule/schedule'
import { duplicateProgramKeepingDays } from './data'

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
