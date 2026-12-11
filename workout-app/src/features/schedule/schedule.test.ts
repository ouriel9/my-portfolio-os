import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { dayKey } from '@/core/dates'
import { WEEK_START, type Program, type ProgramSchedule, type Session, type WeekdayPlan } from '@/core/types'
import {
  changedWeekdays,
  defaultPreset,
  defaultWeekdays,
  displayOrder,
  emptyDays,
  formatTime,
  isWeekdays,
  judgedFrom,
  missedWorkout,
  nextTrainingDay,
  parseTime,
  planDays,
  presetDays,
  reminderOf,
  remapSchedule,
  resolveDays,
  scheduleOf,
  scheduleWeek,
  staleWeekdays,
  todayPlan,
  trainedOn,
  trainedWorkout,
  trainingDayCount,
  weekdayOf,
  weekProgress,
  withActivation,
  withDay,
} from './schedule'
import { weekStartFor } from '@/features/progress/lib/weeks'

/* Local-time fixtures: every test runs in a zone with DST, so day maths that assumes 24-hour
   days would fail here. Restored afterwards (other test files assume the runner's zone). */
// Node re-reads TZ when it is assigned (src has no Node types, hence the cast).
const env = (globalThis as unknown as { process: { env: Record<string, string | undefined> } }).process.env
const originalTZ = env.TZ
const useZone = (tz: string) => {
  env.TZ = tz
}
// Set before the fixtures below are computed (module scope), restored after the file.
useZone('Asia/Jerusalem')
beforeAll(() => useZone('Asia/Jerusalem'))
afterAll(() => {
  if (originalTZ === undefined) delete env.TZ
  else env.TZ = originalTZ
})

const at = (y: number, m: number, d: number, h = 10, min = 0) => new Date(y, m - 1, d, h, min).getTime()

const workouts = (names: string[]) => names.map((n) => ({ id: n.toLowerCase(), name: n, exercises: [] }))

/** [Sun … Sat] with workout ids or null. */
const days = (...d: (string | null)[]): WeekdayPlan => d as WeekdayPlan

function program(names: string[], schedule?: ProgramSchedule, id = 'p'): Program {
  return { id, name: id, createdAt: 0, updatedAt: 0, workouts: workouts(names), schedule }
}

/** A/B on Sun A, Mon B, Wed A, Thu B (the Hebrew 4-day preset). */
const ab4 = () => program(['A', 'B'], { mode: 'weekdays', days: days('a', 'b', null, 'a', 'b', null, null) })

let n = 0
function session(startedAt: number, opts: { ended?: boolean; programId?: string | null; workoutId?: string } = {}): Session {
  return {
    id: `s${++n}`,
    programId: opts.programId === undefined ? 'p' : opts.programId,
    workoutId: opts.workoutId ?? 'a',
    title: (opts.workoutId ?? 'a').toUpperCase(),
    startedAt,
    endedAt: opts.ended === false ? null : startedAt + 3600_000,
    exercises: [],
  }
}

// 2026-12-06 is a Sunday.
const SUN = at(2026, 12, 6)
const MON = at(2026, 12, 7)
const TUE = at(2026, 12, 8)
const WED = at(2026, 12, 9)
const THU = at(2026, 12, 10)
const SAT = at(2026, 12, 12)

describe('zone fixture', () => {
  it('runs in a zone with DST (the tests below rely on it)', () => {
    expect(new Date(2026, 2, 26, 12).getTimezoneOffset()).toBe(-120)
    expect(new Date(2026, 2, 28, 12).getTimezoneOffset()).toBe(-180)
    expect(weekdayOf(SUN)).toBe(0)
    expect(weekdayOf(SAT)).toBe(6)
  })
})

describe('scheduleOf / planDays / resolveDays', () => {
  it('defaults to rotation (v1 behaviour)', () => {
    expect(scheduleOf(program(['A', 'B']))).toEqual({ mode: 'rotation' })
    expect(scheduleOf(null)).toEqual({ mode: 'rotation' })
    expect(scheduleOf({ schedule: { mode: 'bogus' } as unknown as ProgramSchedule })).toEqual({ mode: 'rotation' })
    expect(isWeekdays(program(['A']))).toBe(false)
    expect(isWeekdays(ab4())).toBe(true)
  })

  it('cleans malformed stored days into a 7-tuple', () => {
    expect(planDays({ mode: 'weekdays', days: ['a', 'b'] as unknown as WeekdayPlan })).toEqual(['a', 'b', null, null, null, null, null])
    expect(planDays({ mode: 'weekdays', days: [1, '', 'a', null, 'b', 'c', 'd', 'e'] as unknown as WeekdayPlan })).toEqual([
      null,
      null,
      'a',
      null,
      'b',
      'c',
      'd',
    ])
    expect(planDays({ mode: 'rotation' })).toEqual(emptyDays())
  })

  it('turns a deleted workout into a flagged rest day', () => {
    const p = program(['A'], { mode: 'weekdays', days: days('a', 'gone', null, null, null, null, null) })
    const r = resolveDays(p)
    expect(r[0]).toEqual({ weekday: 0, workoutId: 'a', stale: false })
    expect(r[1]).toEqual({ weekday: 1, workoutId: null, stale: true })
    expect(r[2]).toEqual({ weekday: 2, workoutId: null, stale: false })
    expect(staleWeekdays(p)).toEqual([1])
    expect(trainingDayCount(p)).toBe(1)
    expect(todayPlan(p, MON)).toEqual({ mode: 'weekdays', day: '2026-12-07', weekday: 1, workoutId: null })
    expect(nextTrainingDay(p, MON)).toMatchObject({ workoutId: 'a', daysAway: 6 })
  })

  it('rotation has no training days', () => {
    expect(trainingDayCount(program(['A', 'B']))).toBe(0)
    expect(resolveDays(program(['A'])).every((d) => d.workoutId === null && !d.stale)).toBe(true)
  })
})

describe('todayPlan', () => {
  it('is rotation without fixed days', () => {
    expect(todayPlan(program(['A', 'B']), SUN)).toEqual({ mode: 'rotation' })
  })

  it('reads the local weekday: training days and rest days', () => {
    const p = ab4()
    expect(todayPlan(p, SUN)).toEqual({ mode: 'weekdays', day: '2026-12-06', weekday: 0, workoutId: 'a' })
    expect(todayPlan(p, MON)).toMatchObject({ weekday: 1, workoutId: 'b' })
    expect(todayPlan(p, TUE)).toMatchObject({ weekday: 2, workoutId: null })
  })

  it('uses local time at the edges of the day', () => {
    const p = ab4()
    // 23:59 Sunday is still Sunday, 00:00 Monday is Monday, whatever UTC says.
    expect(todayPlan(p, at(2026, 12, 6, 23, 59))).toMatchObject({ day: '2026-12-06', workoutId: 'a' })
    expect(todayPlan(p, at(2026, 12, 7, 0, 0))).toMatchObject({ day: '2026-12-07', workoutId: 'b' })
    expect(todayPlan(p, at(2026, 12, 7, 0, 30))).toMatchObject({ day: '2026-12-07', workoutId: 'b' })
  })

  it('follows the program it is given (program switched)', () => {
    const x = ab4()
    const y = program(['Push', 'Pull', 'Legs'], { mode: 'weekdays', days: days(null, null, 'push', null, 'pull', null, 'legs') }, 'y')
    expect(todayPlan(x, TUE)).toMatchObject({ workoutId: null })
    expect(todayPlan(y, TUE)).toMatchObject({ workoutId: 'push' })
    expect(todayPlan(program(['A', 'B'], undefined, 'z'), TUE)).toEqual({ mode: 'rotation' })
  })
})

describe('nextTrainingDay', () => {
  it('includes today by default, excludes it on request', () => {
    const p = ab4()
    expect(nextTrainingDay(p, SUN)).toEqual({ day: '2026-12-06', weekday: 0, workoutId: 'a', daysAway: 0 })
    expect(nextTrainingDay(p, SUN, { includeToday: false })).toEqual({ day: '2026-12-07', weekday: 1, workoutId: 'b', daysAway: 1 })
  })

  it('finds the next one from a rest day', () => {
    expect(nextTrainingDay(ab4(), TUE)).toEqual({ day: '2026-12-09', weekday: 3, workoutId: 'a', daysAway: 1 })
  })

  it('crosses the week boundary (Thursday B → Sunday A)', () => {
    expect(nextTrainingDay(ab4(), THU, { includeToday: false })).toEqual({ day: '2026-12-13', weekday: 0, workoutId: 'a', daysAway: 3 })
    expect(nextTrainingDay(ab4(), SAT)).toMatchObject({ day: '2026-12-13', daysAway: 1 })
    // Across a month and a year: Thursday 31 Dec (B) → Sunday 3 Jan.
    expect(nextTrainingDay(ab4(), at(2026, 12, 31))).toMatchObject({ day: '2026-12-31', workoutId: 'b', daysAway: 0 })
    expect(nextTrainingDay(ab4(), at(2026, 12, 31), { includeToday: false })).toMatchObject({ day: '2027-01-03', weekday: 0, daysAway: 3 })
  })

  it('one training day a week: the same weekday a week later when today is excluded', () => {
    const p = program(['A'], { mode: 'weekdays', days: days(null, null, null, 'a', null, null, null) })
    expect(nextTrainingDay(p, WED)).toMatchObject({ day: '2026-12-09', daysAway: 0 })
    expect(nextTrainingDay(p, WED, { includeToday: false })).toMatchObject({ day: '2026-12-16', daysAway: 7 })
  })

  it('null with no training days or in rotation', () => {
    expect(nextTrainingDay(program(['A'], { mode: 'weekdays', days: emptyDays() }), SUN)).toBeNull()
    expect(nextTrainingDay(program(['A', 'B']), SUN)).toBeNull()
    // Only a deleted workout planned: nothing to train.
    expect(nextTrainingDay(program(['A'], { mode: 'weekdays', days: days('x', null, null, null, null, null, null) }), SUN)).toBeNull()
  })

  it('programs with 1, 2 and 3 workouts', () => {
    const one = program(['A'], { mode: 'weekdays', days: presetDays('three', ['a'], 0) })
    const two = program(['A', 'B'], { mode: 'weekdays', days: presetDays('three', ['a', 'b'], 0) })
    const three = program(['A', 'B', 'C'], { mode: 'weekdays', days: presetDays('three', ['a', 'b', 'c'], 0) })
    expect([SUN, TUE, THU].map((t) => todayPlan(one, t))).toMatchObject([{ workoutId: 'a' }, { workoutId: 'a' }, { workoutId: 'a' }])
    expect([SUN, TUE, THU].map((t) => todayPlan(two, t))).toMatchObject([{ workoutId: 'a' }, { workoutId: 'b' }, { workoutId: 'a' }])
    expect([SUN, TUE, THU].map((t) => todayPlan(three, t))).toMatchObject([{ workoutId: 'a' }, { workoutId: 'b' }, { workoutId: 'c' }])
    expect(nextTrainingDay(three, MON)).toMatchObject({ workoutId: 'b', daysAway: 1 })
  })
})

describe('DST', () => {
  // Israel 2026: clocks jump 02:00 → 03:00 on Friday 27 March and fall back 02:00 → 01:00 on Sunday 25 October.
  const fri = program(['A', 'B'], { mode: 'weekdays', days: days('b', null, null, null, null, 'a', null) })

  it('spring forward: the next day is the next calendar day, at any hour', () => {
    expect(nextTrainingDay(fri, at(2026, 3, 26, 23, 30))).toEqual({ day: '2026-03-27', weekday: 5, workoutId: 'a', daysAway: 1 })
    expect(nextTrainingDay(fri, at(2026, 3, 26, 0, 30))).toMatchObject({ day: '2026-03-27', daysAway: 1 })
    expect(todayPlan(fri, at(2026, 3, 27, 3, 30))).toMatchObject({ day: '2026-03-27', weekday: 5, workoutId: 'a' })
    // Friday after the jump → Sunday, two calendar days (47 hours).
    expect(nextTrainingDay(fri, at(2026, 3, 27, 23, 30), { includeToday: false })).toMatchObject({ day: '2026-03-29', daysAway: 2 })
  })

  it('fall back: the repeated hour stays on its own day', () => {
    const sun = program(['A'], { mode: 'weekdays', days: days('a', null, null, null, null, null, null) })
    // 01:30 happens twice on 25 Oct; both are Sunday.
    const first = new Date(2026, 9, 25, 1, 30).getTime()
    expect(todayPlan(sun, first)).toMatchObject({ day: '2026-10-25', weekday: 0, workoutId: 'a' })
    expect(todayPlan(sun, first + 3600_000)).toMatchObject({ day: '2026-10-25', weekday: 0 })
    expect(nextTrainingDay(sun, at(2026, 10, 24, 23, 30))).toMatchObject({ day: '2026-10-25', daysAway: 1 })
    expect(nextTrainingDay(sun, at(2026, 10, 25, 23, 30), { includeToday: false })).toMatchObject({ day: '2026-11-01', daysAway: 7 })
  })

  it('a week strip across a change has 7 local midnights and consecutive days', () => {
    for (const now of [at(2026, 3, 27, 12), at(2026, 10, 25, 12)]) {
      const week = scheduleWeek(fri, [], now, 0)
      expect(week).toHaveLength(7)
      week.forEach((d, i) => {
        expect(new Date(d.start).getHours()).toBe(0)
        expect(new Date(d.start).getMinutes()).toBe(0)
        expect(d.weekday).toBe(i)
        expect(dayKey(d.start)).toBe(d.day)
      })
      expect(week.filter((d) => d.isToday)).toHaveLength(1)
    }
  })

  it('missed workout across a change: yesterday is the previous calendar day', () => {
    // Fri A missed; checked on Saturday 28 March after the spring-forward night.
    expect(missedWorkout(fri, [], at(2026, 3, 28, 0, 15))).toMatchObject({ day: '2026-03-27', workoutId: 'a', daysAway: -1 })
    expect(missedWorkout(fri, [session(at(2026, 3, 27, 22, 30))], at(2026, 3, 28, 0, 15))).toBeNull()
  })

  it('another zone (New York, 8 March / 1 November 2026)', () => {
    useZone('America/New_York')
    try {
      expect(new Date(2026, 2, 7, 12).getTimezoneOffset()).toBe(300)
      expect(new Date(2026, 2, 9, 12).getTimezoneOffset()).toBe(240)
      const sun = program(['A'], { mode: 'weekdays', days: days('a', null, null, null, null, null, null) })
      expect(nextTrainingDay(sun, new Date(2026, 2, 7, 23, 30).getTime())).toMatchObject({ day: '2026-03-08', daysAway: 1 })
      expect(nextTrainingDay(sun, new Date(2026, 9, 31, 23, 30).getTime())).toMatchObject({ day: '2026-11-01', daysAway: 1 })
      const week = scheduleWeek(sun, [], new Date(2026, 10, 1, 12).getTime(), 0)
      expect(week.map((d) => d.day)).toEqual(['2026-11-01', '2026-11-02', '2026-11-03', '2026-11-04', '2026-11-05', '2026-11-06', '2026-11-07'])
    } finally {
      useZone('Asia/Jerusalem')
    }
  })
})

describe('missedWorkout', () => {
  const p = ab4()

  it('yesterday’s planned workout with nothing trained since', () => {
    expect(missedWorkout(p, [], TUE)).toEqual({ day: '2026-12-07', weekday: 1, workoutId: 'b', daysAway: -1 })
  })

  it('nothing when yesterday was trained, or the make-up was done today', () => {
    expect(missedWorkout(p, [session(at(2026, 12, 7, 19), { workoutId: 'b' })], TUE)).toBeNull()
    expect(missedWorkout(p, [session(at(2026, 12, 8, 7), { workoutId: 'b' })], at(2026, 12, 8, 12))).toBeNull()
  })

  it('an in-progress session does not count yet', () => {
    expect(missedWorkout(p, [session(at(2026, 12, 8, 9), { workoutId: 'b', ended: false })], TUE)).toMatchObject({ workoutId: 'b' })
  })

  it('a rest day yesterday: nothing (default lookback = yesterday only)', () => {
    expect(missedWorkout(p, [], WED)).toBeNull()
  })

  it('a longer lookback finds the most recent missed day', () => {
    expect(missedWorkout(p, [], WED, 3)).toMatchObject({ day: '2026-12-07', workoutId: 'b', daysAway: -2 })
    // Trained on Tuesday (a rest day) → Monday was made up.
    expect(missedWorkout(p, [session(TUE)], WED, 3)).toBeNull()
  })

  it('a week boundary: Saturday → Sunday', () => {
    const sat = program(['A'], { mode: 'weekdays', days: days(null, null, null, null, null, null, 'a') })
    expect(missedWorkout(sat, [], at(2026, 12, 13, 8))).toMatchObject({ day: '2026-12-12', weekday: 6, workoutId: 'a' })
  })

  it('days before the plan existed are never missed', () => {
    // Days set on Tuesday morning: Monday is not "missed".
    expect(missedWorkout(p, [], at(2026, 12, 8, 12), 1, { since: at(2026, 12, 8, 9) })).toBeNull()
    // Set on Monday evening: Monday is not judged either (trained or rested before the switch).
    expect(missedWorkout(p, [], TUE, 1, { since: at(2026, 12, 7, 20) })).toBeNull()
    expect(missedWorkout(p, [], THU, 1, { since: TUE })).toMatchObject({ day: '2026-12-09', workoutId: 'a' })
  })

  it('a deleted workout yesterday is a rest day, not a missed one', () => {
    const q = program(['A'], { mode: 'weekdays', days: days(null, 'gone', null, null, null, null, null) })
    expect(missedWorkout(q, [], TUE)).toBeNull()
  })

  it('program switched: a session of the previous program still counts as training', () => {
    expect(missedWorkout(p, [session(at(2026, 12, 7, 18), { programId: 'old', workoutId: 'x' })], TUE)).toBeNull()
    expect(missedWorkout(program(['A', 'B']), [], TUE)).toBeNull()
  })
})

describe('scheduleWeek', () => {
  const p = ab4()

  it('states: done, missed, today, upcoming, rest', () => {
    // Today = Wednesday (A). Sunday A trained, Monday B missed, Tuesday rest, Thursday B ahead.
    const week = scheduleWeek(p, [session(at(2026, 12, 6, 18))], at(2026, 12, 9, 12), 0)
    expect(week.map((d) => d.state)).toEqual(['done', 'missed', 'rest', 'today', 'upcoming', 'rest', 'rest'])
    expect(week.map((d) => d.planned)).toEqual(['a', 'b', null, 'a', 'b', null, null])
    expect(week[3].isToday).toBe(true)
    expect(weekProgress(week)).toEqual({ done: 1, planned: 4 })
    expect(trainedWorkout(week[0], p)).toBe('a')
  })

  it('training on a rest day shows as done; the trained workout is reported', () => {
    const week = scheduleWeek(p, [session(at(2026, 12, 8, 18), { workoutId: 'b' })], at(2026, 12, 9, 12), 0)
    expect(week[2]).toMatchObject({ state: 'done', planned: null })
    expect(trainedWorkout(week[2], p)).toBe('b')
    // A session of another program is done, but not a workout of this one.
    const other = scheduleWeek(p, [session(at(2026, 12, 8, 18), { programId: 'q' })], at(2026, 12, 9, 12), 0)
    expect(other[2].state).toBe('done')
    expect(trainedWorkout(other[2], p)).toBeNull()
  })

  it('today done, and an in-progress session today stays "today"', () => {
    expect(scheduleWeek(p, [session(at(2026, 12, 9, 7))], at(2026, 12, 9, 12), 0)[3].state).toBe('done')
    const live = scheduleWeek(p, [session(at(2026, 12, 9, 11), { ended: false })], at(2026, 12, 9, 12), 0)[3]
    expect(live.state).toBe('today')
    expect(live.sessions).toMatchObject([{ active: true }])
    expect(weekProgress(scheduleWeek(p, [session(at(2026, 12, 9, 11), { ended: false })], at(2026, 12, 9, 12), 0)).done).toBe(0)
  })

  it('days before the plan existed are "past", not "missed"', () => {
    const week = scheduleWeek(p, [], at(2026, 12, 9, 12), 0, { since: at(2026, 12, 8, 9) })
    expect(week.map((d) => d.state)).toEqual(['past', 'past', 'rest', 'today', 'upcoming', 'rest', 'rest'])
  })

  it('fixed days switched on Monday evening: Monday is never missed, and the count leaves it out', () => {
    const since = at(2026, 12, 7, 21, 30)
    const tue = at(2026, 12, 8, 8)
    expect(missedWorkout(p, [], tue, 1, { since })).toBeNull()
    const week = scheduleWeek(p, [], tue, 0, { since })
    expect(week.map((d) => d.state)).toEqual(['past', 'past', 'rest', 'upcoming', 'upcoming', 'rest', 'rest'])
    expect(weekProgress(week)).toEqual({ done: 0, planned: 2 })
    // A session that Monday before the switch still shows it as done, and counts.
    const trained = scheduleWeek(p, [session(at(2026, 12, 7, 18), { workoutId: 'b' })], tue, 0, { since })
    expect(trained[1].state).toBe('done')
    expect(weekProgress(trained)).toEqual({ done: 1, planned: 3 })
  })

  it('activated mid-week: only planned days from the activation day count', () => {
    // Made active Wednesday morning; Sunday and Monday (planned) and a Tuesday session came before.
    const { history } = withActivation({}, { programId: 'p', since: at(2026, 12, 9, 9) }, 'p', at(2026, 12, 9, 12))
    const week = scheduleWeek(p, [session(at(2026, 12, 8, 18), { programId: 'q', workoutId: 'x' })], at(2026, 12, 9, 12), 0, history)
    expect(week.map((d) => d.state)).toEqual(['past', 'past', 'done', 'today', 'upcoming', 'rest', 'rest'])
    expect(weekProgress(week)).toEqual({ done: 0, planned: 2 })
  })

  it('week boundaries: Sunday-first and Monday-first weeks around a Sunday', () => {
    const sunFirst = scheduleWeek(p, [], SUN, 0)
    expect(sunFirst.map((d) => d.day)).toEqual(['2026-12-06', '2026-12-07', '2026-12-08', '2026-12-09', '2026-12-10', '2026-12-11', '2026-12-12'])
    expect(sunFirst[0].isToday).toBe(true)
    const monFirst = scheduleWeek(p, [], SUN, 1)
    expect(monFirst.map((d) => d.day)).toEqual(['2026-11-30', '2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04', '2026-12-05', '2026-12-06'])
    expect(monFirst.map((d) => d.weekday)).toEqual([1, 2, 3, 4, 5, 6, 0])
    expect(monFirst[6]).toMatchObject({ isToday: true, state: 'today', planned: 'a' })
    // Sessions from outside the week are ignored.
    expect(weekProgress(scheduleWeek(p, [session(at(2026, 12, 5, 9))], SUN, 0)).done).toBe(0)
    expect(weekProgress(scheduleWeek(p, [session(at(2026, 12, 5, 9))], SUN, 1)).done).toBe(1)
  })

  it('a deleted workout shows as a flagged rest day', () => {
    const q = program(['A'], { mode: 'weekdays', days: days('a', 'gone', null, null, null, null, null) })
    const week = scheduleWeek(q, [], WED, 0)
    expect(week[1]).toMatchObject({ planned: null, stale: true, state: 'rest' })
    expect(weekProgress(week)).toEqual({ done: 0, planned: 1 })
  })

  it('rotation: every day is rest', () => {
    expect(scheduleWeek(program(['A', 'B']), [], WED, 0).every((d) => d.state === 'rest' || d.state === 'done')).toBe(true)
  })
})

describe('weekProgress', () => {
  const p = ab4()
  // Wednesday 9 Dec, Sunday-first week: Sun A · Mon B · Wed A · Thu B planned.
  const now = at(2026, 12, 9, 20)
  const progress = (sessions: Session[]) => weekProgress(scheduleWeek(p, sessions, now, 0))

  it('counts trained days, not sessions: two sessions on one day are one', () => {
    expect(progress([session(at(2026, 12, 7, 7), { workoutId: 'b' }), session(at(2026, 12, 7, 18), { workoutId: 'b' })])).toEqual({
      done: 1,
      planned: 4,
    })
  })

  it('a make-up on a rest day counts; never above the plan', () => {
    // Monday B missed, made up on Tuesday (rest).
    expect(progress([session(SUN), session(at(2026, 12, 8, 18), { workoutId: 'b' })])).toEqual({ done: 2, planned: 4 })
    // Five training days this week: 4/4, not 5/4.
    const five = [6, 7, 8, 9].map((d) => session(at(2026, 12, d, 9)))
    const week = scheduleWeek(p, [...five, session(at(2026, 12, 10, 9))], at(2026, 12, 10, 20), 0)
    expect(weekProgress(week)).toEqual({ done: 4, planned: 4 })
  })

  it('a session of another program is a trained day, as the strip shows it', () => {
    const week = scheduleWeek(p, [session(at(2026, 12, 9, 7), { programId: 'q', workoutId: 'x' })], now, 0)
    expect(week[3].state).toBe('done')
    expect(weekProgress(week)).toEqual({ done: 1, planned: 4 })
  })

  it('no planned days: 0 planned (the line is hidden)', () => {
    const none = program(['A', 'B'], { mode: 'weekdays', days: days(null, null, null, null, null, null, null) })
    expect(weekProgress(scheduleWeek(none, [session(MON)], now, 0))).toEqual({ done: 0, planned: 0 })
  })

  it('in-progress sessions do not count', () => {
    expect(progress([session(at(2026, 12, 9, 19), { ended: false })]).done).toBe(0)
  })
})

describe('plan history', () => {
  const p = ab4()

  it('trainedOn: any finished session started that local day', () => {
    const list = [session(at(2026, 12, 7, 23, 30), { programId: 'q' }), session(at(2026, 12, 8, 9), { ended: false })]
    expect(trainedOn(list, '2026-12-07')).toBe(true)
    expect(trainedOn(list, '2026-12-08')).toBe(false)
  })

  it('changedWeekdays: only the days whose workout changed', () => {
    const before = { mode: 'weekdays', days: days('a', 'b', null, 'a', 'b', null, null) } as const
    expect(changedWeekdays(before, { mode: 'weekdays', days: days('a', 'b', null, 'a', 'b', null, 'a') })).toEqual([6])
    expect(changedWeekdays(before, before)).toEqual([])
    expect(changedWeekdays(before, { mode: 'weekdays', days: days('b', 'a', null, 'a', 'b', null, null) })).toEqual([0, 1])
  })

  it('judgedFrom: the later of since and the weekday’s own change, from the next local midnight', () => {
    expect(judgedFrom(3)).toBe(-Infinity)
    expect(judgedFrom(3, { since: at(2026, 12, 6, 9) })).toBe(at(2026, 12, 7, 0))
    expect(judgedFrom(3, { since: at(2026, 12, 6, 9), changed: { 3: at(2026, 12, 10, 8) } })).toBe(at(2026, 12, 11, 0))
    expect(judgedFrom(4, { since: at(2026, 12, 6, 9), changed: { 3: at(2026, 12, 10, 8) } })).toBe(at(2026, 12, 7, 0))
  })

  it('editing Saturday on Thursday keeps Wednesday missed; re-planning Wednesday makes it "past"', () => {
    const since = at(2026, 12, 6, 8)
    const kept = scheduleWeek(p, [], THU, 0, { since, changed: { 6: THU } })
    expect(kept[3].state).toBe('missed')
    expect(missedWorkout(p, [], THU, 1, { since, changed: { 6: THU } })).toMatchObject({ day: '2026-12-09' })
    const replanned = scheduleWeek(p, [], THU, 0, { since, changed: { 3: THU } })
    expect(replanned[3].state).toBe('past')
    expect(replanned[1].state).toBe('missed')
    expect(missedWorkout(p, [], THU, 1, { since, changed: { 3: THU } })).toBeNull()
  })

  it('a weekday changed today still counts from today on (today, upcoming)', () => {
    const week = scheduleWeek(p, [], WED, 0, { changed: { 3: WED, 4: WED } })
    expect(week[3].state).toBe('today')
    expect(week[4].state).toBe('upcoming')
  })
})

describe('program switched (withActivation)', () => {
  const p = ab4()
  // Sun A · Mon B · Wed A · Thu B, set up long ago; the program became active on Tuesday.
  const since = at(2026, 11, 22, 9)

  it('made active today: yesterday’s planned workout is not missed, its cell is "past"', () => {
    const { history, store } = withActivation({ since, changed: null }, { programId: 'p', since: at(2026, 12, 8, 9) }, 'p', at(2026, 12, 8, 12))
    expect(store).toBeNull()
    expect(missedWorkout(p, [], at(2026, 12, 8, 12), 1, history)).toBeNull()
    const week = scheduleWeek(p, [], at(2026, 12, 8, 12), 0, history)
    expect(week.map((d) => d.state)).toEqual(['past', 'past', 'rest', 'upcoming', 'upcoming', 'rest', 'rest'])
    // Without the activation the same Monday is missed.
    expect(missedWorkout(p, [], at(2026, 12, 8, 12), 1, { since })).toMatchObject({ day: '2026-12-07' })
  })

  it('days since the activation are judged as usual; a trained day before it stays done', () => {
    const { history } = withActivation({ since }, { programId: 'p', since: at(2026, 12, 7, 20) }, 'p', THU)
    // Active from Monday evening: the activation day is not judged, Wednesday on is.
    const week = scheduleWeek(p, [session(at(2026, 12, 6, 8), { programId: 'q', workoutId: 'x' })], THU, 0, history)
    expect(week.map((d) => d.state)).toEqual(['done', 'past', 'rest', 'missed', 'today', 'rest', 'rest'])
    expect(missedWorkout(p, [], THU, 1, history)).toMatchObject({ day: '2026-12-09', workoutId: 'a' })
  })

  it('the later of the two wins: fixed days switched on after the activation', () => {
    const { history } = withActivation({ since: at(2026, 12, 8, 7) }, { programId: 'p', since: at(2026, 12, 1) }, 'p', THU)
    expect(history.since).toBe(at(2026, 12, 8, 7))
    expect(missedWorkout(p, [], THU, 1, history)).toMatchObject({ day: '2026-12-09' })
    expect(missedWorkout(p, [], at(2026, 12, 9, 12), 1, history)).toBeNull()
  })

  it('no record yet (active since before records were kept): no limit, and one to store', () => {
    const r = withActivation({ since }, null, 'p', TUE)
    expect(r.history).toEqual({ since })
    expect(r.store).toEqual({ programId: 'p', since: null })
    expect(missedWorkout(p, [], TUE, 1, r.history)).toMatchObject({ day: '2026-12-07' })
    // Stored as "since before records": still no limit.
    expect(withActivation({ since }, { programId: 'p', since: null }, 'p', TUE)).toEqual({ history: { since }, store: null })
  })

  it('a record of another program (switched without one): judged from today, and one to store', () => {
    const now = at(2026, 12, 8, 12)
    const r = withActivation({ since, changed: { 1: since } }, { programId: 'q', since: at(2026, 12, 1) }, 'p', now)
    expect(r.store).toEqual({ programId: 'p', since: now })
    expect(r.history).toEqual({ since: now, changed: { 1: since } })
    expect(missedWorkout(p, [], now, 1, r.history)).toBeNull()
    expect(scheduleWeek(p, [], now, 0, r.history)[1].state).toBe('past')
  })
})

describe('editing helpers', () => {
  it('one week-start rule for chips and strip alike: Sunday in Hebrew, Monday in English, or the day picked', () => {
    // By language (the default): spec §4, display only.
    expect(weekStartFor('he', WEEK_START.byLanguage)).toBe(0)
    expect(weekStartFor('en', WEEK_START.byLanguage)).toBe(1)
    expect(weekStartFor('he', undefined)).toBe(0)
    expect(weekStartFor('en', undefined)).toBe(1)
    // A day picked in Settings wins in every language.
    expect(weekStartFor('he', WEEK_START.monday)).toBe(1)
    expect(weekStartFor('en', WEEK_START.sunday)).toBe(0)
    // The editor chips and the Train strip start on the same day.
    for (const [locale, pref] of [['he', WEEK_START.byLanguage], ['en', WEEK_START.byLanguage], ['he', WEEK_START.monday], ['en', WEEK_START.sunday]] as const) {
      const ws = weekStartFor(locale, pref)
      expect(scheduleWeek(ab4(), [], WED, ws).map((d) => d.weekday)).toEqual(displayOrder(ws))
    }
    expect(displayOrder(weekStartFor('he', WEEK_START.byLanguage))).toEqual([0, 1, 2, 3, 4, 5, 6])
    expect(displayOrder(weekStartFor('en', WEEK_START.byLanguage))).toEqual([1, 2, 3, 4, 5, 6, 0])
    // Presets read Sun · Tue · Thu in Hebrew and Mon · Wed · Fri in English; storage stays Sunday = 0.
    expect(presetDays('three', ['a', 'b'], weekStartFor('he', WEEK_START.byLanguage))).toEqual(['a', null, 'b', null, 'a', null, null])
    expect(presetDays('three', ['a', 'b'], weekStartFor('en', WEEK_START.byLanguage))).toEqual([null, 'a', null, 'b', null, 'a', null])
  })

  it('withDay changes one day without touching the input', () => {
    const d = days('a', null, null, null, null, null, null)
    const next = withDay(d, 3, 'b')
    expect(next).toEqual(['a', null, null, 'b', null, null, null])
    expect(d[3]).toBeNull()
    expect(withDay(next, 0, null)[0]).toBeNull()
  })

  it('presets: A/B alternating on 3 and 4 days, every other day, in the display week', () => {
    expect(presetDays('three', ['a', 'b'], 0)).toEqual(['a', null, 'b', null, 'a', null, null]) // Sun Tue Thu
    expect(presetDays('four', ['a', 'b'], 0)).toEqual(['a', 'b', null, 'a', 'b', null, null]) // Sun Mon Wed Thu
    expect(presetDays('everyOther', ['a', 'b'], 0)).toEqual(['a', null, 'b', null, 'a', null, 'b']) // Sun Tue Thu Sat
    expect(presetDays('three', ['a', 'b'], 1)).toEqual([null, 'a', null, 'b', null, 'a', null]) // Mon Wed Fri
    expect(presetDays('four', ['a', 'b'], 1)).toEqual([null, 'a', 'b', null, 'a', 'b', null]) // Mon Tue Thu Fri
    expect(presetDays('everyOther', ['a', 'b'], 1)).toEqual(['b', 'a', null, 'b', null, 'a', null]) // Mon Wed Fri Sun
    expect(presetDays('four', ['a', 'b', 'c'], 0)).toEqual(['a', 'b', null, 'c', 'a', null, null])
    expect(presetDays('three', ['a'], 0)).toEqual(['a', null, 'a', null, 'a', null, null])
    expect(presetDays('four', [], 0)).toEqual(emptyDays())
  })

  it('default: A/B gets 4 days, others 3', () => {
    expect(defaultPreset(1)).toBe('three')
    expect(defaultPreset(2)).toBe('four')
    expect(defaultPreset(3)).toBe('three')
    expect(defaultWeekdays(program(['A', 'B']), 0)).toEqual({ mode: 'weekdays', days: ['a', 'b', null, 'a', 'b', null, null] })
  })

  it('remapSchedule follows new workout ids (duplicated program)', () => {
    const s: ProgramSchedule = { mode: 'weekdays', days: days('a', 'b', null, null, 'x', null, null), reminder: { enabled: true, time: '07:30' } }
    expect(remapSchedule(s, new Map([['a', 'a2'], ['b', 'b2']]))).toEqual({
      mode: 'weekdays',
      days: ['a2', 'b2', null, null, 'x', null, null],
      reminder: { enabled: true, time: '07:30' },
    })
    expect(remapSchedule(s, { a: 'a3' })).toMatchObject({ days: ['a3', 'b', null, null, 'x', null, null] })
    expect(remapSchedule({ mode: 'rotation' }, { a: 'b' })).toEqual({ mode: 'rotation' })
    expect(remapSchedule(undefined, { a: 'b' })).toBeUndefined()
  })

  it('reminder time: parse, format, defaults', () => {
    expect(parseTime('07:05')).toEqual({ hour: 7, minute: 5 })
    expect(parseTime('7:05')).toEqual({ hour: 7, minute: 5 })
    expect(parseTime('24:00')).toBeNull()
    expect(parseTime('12:60')).toBeNull()
    expect(parseTime('noon')).toBeNull()
    expect(parseTime(undefined)).toBeNull()
    expect(formatTime(7, 5)).toBe('07:05')
    expect(reminderOf(undefined)).toEqual({ enabled: false, time: '18:00' })
    expect(reminderOf({ mode: 'weekdays', days: emptyDays(), reminder: { enabled: true, time: '6:30' } })).toEqual({ enabled: true, time: '06:30' })
    expect(reminderOf({ mode: 'weekdays', days: emptyDays(), reminder: { enabled: true, time: 'bad' } })).toEqual({ enabled: true, time: '18:00' })
  })
})
