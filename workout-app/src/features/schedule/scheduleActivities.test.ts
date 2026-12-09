/**
 * v3 phase 1 (V3-SPEC §6.3, §4.5, §12.1 "Schedule and history"): activities sit next to the plan
 * without bending it, and a session of another kind (a stretch session from a newer backup) never
 * marks a lifting day. The v2 week rules are pinned by schedule.test.ts, unchanged.
 */
import { describe, expect, it } from 'vitest'
import { dayKey } from '@/core/dates'
import { nextWorkout } from '@/core/rotation'
import type { Activity, Program, Session, WeekdayPlan } from '@/core/types'
import { activitiesOn, activityClause, missedWorkout, scheduleWeek, trainedDays, trainedOn, weekProgress } from './schedule'
import { buildWeek, lastRotationSession, liftingStreakStarts, resolveScheduledToday, weekSessionCount } from '@/features/home/train'
import { weekStreak } from '@/core/dates'

const at = (y: number, m: number, d: number, h = 10, min = 0) => new Date(y, m - 1, d, h, min).getTime()
// 2026-12-06 is a Sunday.
const SUN = at(2026, 12, 6)
const MON = at(2026, 12, 7)
const TUE = at(2026, 12, 8)
const WED = at(2026, 12, 9)

/** A/B on Sun A, Mon B, Wed A, Thu B. */
const program: Program = {
  id: 'p',
  name: 'p',
  createdAt: 0,
  updatedAt: 0,
  workouts: [
    { id: 'a', name: 'A', exercises: [] },
    { id: 'b', name: 'B', exercises: [] },
  ],
  schedule: { mode: 'weekdays', days: ['a', 'b', null, 'a', 'b', null, null] as WeekdayPlan },
}

let n = 0
const session = (startedAt: number, over: Partial<Session> = {}): Session => ({
  id: `s${++n}`,
  programId: 'p',
  workoutId: 'a',
  title: 'A',
  startedAt,
  endedAt: startedAt + 3600_000,
  exercises: [],
  ...over,
})
const stretch = (startedAt: number): Session => session(startedAt, { kind: 'stretch', programId: null, workoutId: null, title: 'Mobility' })

const activity = (startedAt: number, over: Partial<Activity> = {}): Activity => ({
  id: `a${++n}`,
  type: 'tennis',
  variant: 'doubles',
  startedAt,
  endedAt: startedAt + 5400_000,
  durationSec: 5400,
  source: 'manual',
  createdAt: startedAt,
  updatedAt: startedAt,
  ...over,
})

describe('activities never mark a day', () => {
  it('tennis on a planned lifting day: the day stays "today", with the mark', () => {
    const week = scheduleWeek(program, [], at(2026, 12, 9, 20), 0, {}, [activity(at(2026, 12, 9, 8))])
    const wed = week[3]
    expect(wed.state).toBe('today')
    expect(wed.activities.map((a) => [a.type, a.variant, a.durationSec])).toEqual([['tennis', 'doubles', 5400]])
  })

  it('… and "missed" the next day if nothing was lifted', () => {
    const week = scheduleWeek(program, [], at(2026, 12, 10, 9), 0, {}, [activity(at(2026, 12, 9, 8))])
    expect(week[3].state).toBe('missed')
    expect(week[3].activities).toHaveLength(1)
  })

  it('a rest day with tennis stays "rest", with the mark', () => {
    const week = scheduleWeek(program, [], at(2026, 12, 9, 9), 0, {}, [activity(TUE)])
    expect(week[2].state).toBe('rest')
    expect(week[2].activities).toHaveLength(1)
  })

  it('weekProgress counts lifting only; the "+ n" clause counts the activities', () => {
    const acts = [activity(TUE), activity(at(2026, 12, 8, 18), { type: 'run', variant: undefined, durationSec: 2400, endedAt: at(2026, 12, 8, 18) + 2400_000 })]
    const week = scheduleWeek(program, [session(SUN), session(MON, { workoutId: 'b' })], at(2026, 12, 9, 9), 0, {}, acts)
    expect(weekProgress(week)).toEqual({ done: 2, planned: 4 })
    expect(activityClause(week)).toEqual({ count: 2, totalSec: 5400 + 2400 })
  })

  it('a warm-up linked to a session has no mark of its own and is not in the clause', () => {
    const s = session(MON, { workoutId: 'b' })
    const week = scheduleWeek(program, [s], at(2026, 12, 9, 9), 0, {}, [activity(MON, { type: 'treadmill', sessionId: s.id, durationSec: 600 })])
    expect(week[1].activities).toEqual([])
    expect(activityClause(week).count).toBe(0)
  })

  it('a live activity is marked but not counted in the clause; midnight belongs to the start day', () => {
    const live = activity(at(2026, 12, 8, 23, 30), { endedAt: null, durationSec: 0 })
    const week = scheduleWeek(program, [], at(2026, 12, 9, 0, 30), 0, {}, [live])
    expect(week[2].activities[0].live).toBe(true)
    expect(week[3].activities).toEqual([])
    expect(activityClause(week).count).toBe(0)
  })

  it('an unknown type from a newer backup shows as "other"', () => {
    expect(activitiesOn([activity(TUE, { type: 'padel', label: 'Padel' })], dayKey(TUE))[0]).toMatchObject({ type: 'other', label: 'Padel' })
  })

  it('without activities every day has an empty list (v2 callers unchanged)', () => {
    expect(scheduleWeek(program, [], WED).every((d) => d.activities.length === 0)).toBe(true)
  })
})

describe('a stretch session never marks a lifting day (isLifting)', () => {
  it('trainedOn / trainedDays ignore it; the strip lists only lifting sessions', () => {
    const s = stretch(SUN)
    expect(trainedOn([s], dayKey(SUN))).toBe(false)
    expect(trainedDays([s]).size).toBe(0)
    const week = scheduleWeek(program, [s], at(2026, 12, 9, 9))
    expect(week[0].state).toBe('missed')
    expect(week[0].sessions).toEqual([])
  })
  it('missedWorkout ignores it, and ignores activities (they are not sessions)', () => {
    const missed = missedWorkout(program, [stretch(SUN), stretch(MON)], at(2026, 12, 8, 9))
    expect(missed?.day).toBe(dayKey(MON))
  })
  it('weekProgress ignores it', () => {
    expect(weekProgress(scheduleWeek(program, [stretch(SUN)], at(2026, 12, 9, 9)))).toEqual({ done: 0, planned: 4 })
  })
})

describe('the Train tab (train.ts)', () => {
  it('the missed prompt names the activity of the missed day (copy variant); its logic is unchanged', () => {
    const r = resolveScheduledToday({
      program,
      sessions: [session(SUN)],
      activities: [activity(at(2026, 12, 7, 19))],
      override: null,
      lastFinished: null,
      now: at(2026, 12, 8, 9),
    })
    expect(r.missed?.workoutId).toBe('b')
    expect(r.missedActivities.map((a) => a.type)).toEqual(['tennis'])
  })
  it('no activity that day: the plain prompt', () => {
    const r = resolveScheduledToday({ program, sessions: [session(SUN)], override: null, lastFinished: null, now: at(2026, 12, 8, 9) })
    expect(r.missed?.workoutId).toBe('b')
    expect(r.missedActivities).toEqual([])
  })
  it('an activity today does not make today "done"', () => {
    const r = resolveScheduledToday({ program, sessions: [], activities: [activity(at(2026, 12, 9, 7))], override: null, lastFinished: null, now: at(2026, 12, 9, 12) })
    expect(r.doneToday).toBe(false)
    expect(r.hero?.workoutId).toBe('a')
  })
  it('buildWeek: dots are lifting sessions only; activities are listed apart', () => {
    const week = buildWeek([session(SUN), stretch(MON)], program, WED, 0, [activity(TUE)])
    expect(weekSessionCount(week)).toBe(1)
    expect(week[1].dots).toEqual([])
    expect(week[2].activities).toHaveLength(1)
  })
  it('the rotation: lastRotationSession and nextWorkout ignore stretch sessions', () => {
    const a = session(SUN)
    const newestFirst = [stretch(MON), a]
    expect(lastRotationSession(program, newestFirst)?.id).toBe(a.id)
    expect(nextWorkout(program, newestFirst)?.id).toBe('b')
  })
  it('the week streak is lifting only: a stretch-only week breaks it', async () => {
    const lifting = new Set([at(2026, 12, 7), at(2026, 11, 24)])
    const all = [at(2026, 12, 7), at(2026, 11, 30), at(2026, 11, 24)] // 30 Nov week: a stretch session only
    const starts = await liftingStreakStarts(
      all,
      async (w) => [...lifting].find((t) => t >= w && t < w + 7 * 864e5) ?? null,
      WED,
      0,
    )
    expect(weekStreak(starts, WED, 0)).toBe(1)
    expect(weekStreak(all, WED, 0)).toBe(3)
  })
  it('the week streak: alive from last week when this week has nothing yet', async () => {
    const all = [at(2026, 11, 30), at(2026, 11, 23)]
    const starts = await liftingStreakStarts(all, async (w) => all.find((t) => t >= w && t < w + 7 * 864e5) ?? null, WED, 0)
    expect(weekStreak(starts, WED, 0)).toBe(2)
  })
})
