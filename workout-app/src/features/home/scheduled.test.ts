import { describe, expect, it } from 'vitest'
import type { Program, Session, WeekdayPlan } from '@/core/types'
import { resolveScheduledToday, type NextOverride } from './train'

const at = (y: number, m: number, d: number, h = 10) => new Date(y, m - 1, d, h).getTime()

// Sun A · Mon B · Wed A · Thu B. 2026-12-06 is a Sunday.
const program: Program = {
  id: 'p',
  name: 'P',
  createdAt: 0,
  updatedAt: 0,
  workouts: [
    { id: 'a', name: 'A', exercises: [] },
    { id: 'b', name: 'B', exercises: [] },
  ],
  schedule: { mode: 'weekdays', days: ['a', 'b', null, 'a', 'b', null, null] as WeekdayPlan },
}

const session = (startedAt: number, workoutId = 'a', ended = true): Session => ({
  id: `s${startedAt}`,
  programId: 'p',
  workoutId,
  title: workoutId.toUpperCase(),
  startedAt,
  endedAt: ended ? startedAt + 3600_000 : null,
  exercises: [],
})

const base = { program, sessions: [] as Session[], override: null, lastFinished: null }

describe('resolveScheduledToday', () => {
  it('a training day: today’s workout is the hero; tomorrow is next', () => {
    expect(resolveScheduledToday({ ...base, now: at(2026, 12, 6) })).toMatchObject({
      planned: 'a',
      doneToday: false,
      hero: { workoutId: 'a', reason: 'planned' },
      missed: null,
      next: { day: '2026-12-07', workoutId: 'b', daysAway: 1 },
    })
  })

  it('a rest day: no hero, next training day', () => {
    expect(resolveScheduledToday({ ...base, now: at(2026, 12, 8), since: at(2026, 12, 1) })).toMatchObject({
      planned: null,
      hero: null,
      next: { day: '2026-12-09', workoutId: 'a', daysAway: 1 },
    })
  })

  it('today done: the done screen (no hero) with the next day', () => {
    const done = session(at(2026, 12, 6, 7))
    const r = resolveScheduledToday({ ...base, sessions: [done], lastFinished: done, now: at(2026, 12, 6, 12) })
    expect(r).toMatchObject({ planned: 'a', doneToday: true, hero: null, next: { workoutId: 'b', daysAway: 1 } })
  })

  it('missed yesterday on a rest day → prompt; dismissed for today → none', () => {
    // Thursday B missed, Friday is rest.
    const now = at(2026, 12, 11)
    expect(resolveScheduledToday({ ...base, now }).missed).toMatchObject({ day: '2026-12-10', workoutId: 'b' })
    expect(resolveScheduledToday({ ...base, now, dismissed: '2026-12-11' }).missed).toBeNull()
    expect(resolveScheduledToday({ ...base, now, dismissed: '2026-12-10' }).missed).not.toBeNull()
  })

  it('missed yesterday on a training day → prompt to do it instead; not when it is the same workout', () => {
    // Wednesday A missed, Thursday B planned.
    expect(resolveScheduledToday({ ...base, now: at(2026, 12, 10) }).missed).toMatchObject({ workoutId: 'a' })
    const daily: Program = { ...program, schedule: { mode: 'weekdays', days: ['a', 'a', 'a', 'a', 'a', 'a', 'a'] as WeekdayPlan } }
    expect(resolveScheduledToday({ ...base, program: daily, now: at(2026, 12, 10) }).missed).toBeNull()
  })

  it('make-up pick: the missed workout becomes today’s hero, the prompt goes away', () => {
    const now = at(2026, 12, 10, 12)
    const override: NextOverride = { programId: 'p', workoutId: 'a', at: at(2026, 12, 10, 11), makeUp: '2026-12-09' }
    expect(resolveScheduledToday({ ...base, override, now })).toMatchObject({
      hero: { workoutId: 'a', reason: 'makeUp' },
      missed: null,
    })
  })

  it('a pick counts only on the day it was made and until a session finishes after it', () => {
    const override: NextOverride = { programId: 'p', workoutId: 'b', at: at(2026, 12, 8, 9) }
    // Same day (rest day): picked.
    expect(resolveScheduledToday({ ...base, override, now: at(2026, 12, 8, 12), since: at(2026, 12, 1) }).hero).toEqual({
      workoutId: 'b',
      reason: 'picked',
    })
    // The next day: today's plan again.
    expect(resolveScheduledToday({ ...base, override, now: at(2026, 12, 9, 12) }).hero).toEqual({ workoutId: 'a', reason: 'planned' })
    // Trained after the pick: gone.
    const done = session(at(2026, 12, 8, 10), 'b')
    expect(resolveScheduledToday({ ...base, override, sessions: [done], lastFinished: done, now: at(2026, 12, 8, 12) }).hero).toBeNull()
  })

  it('picking today’s own workout is just the plan', () => {
    const override: NextOverride = { programId: 'p', workoutId: 'a', at: at(2026, 12, 6, 9) }
    expect(resolveScheduledToday({ ...base, override, now: at(2026, 12, 6, 12) }).hero).toEqual({ workoutId: 'a', reason: 'planned' })
  })

  it('an in-progress session today is not "done"', () => {
    const live = session(at(2026, 12, 6, 9), 'a', false)
    expect(resolveScheduledToday({ ...base, sessions: [live], now: at(2026, 12, 6, 10) }).doneToday).toBe(false)
  })
})
