/**
 * 3.2 (requests §6): the weekly plan holds any activity type, several a day in order; a date can
 * have its own list (an addition, a swap, a skip) that leaves the weekly plan alone; what was done
 * closes the planned item of that day.
 */
import { describe, expect, it } from 'vitest'
import { dayKey } from '@/core/dates'
import type { DayPlan, Program, StretchRoutine, WeekdayPlan, WeekPlanDay } from '@/core/types'
import {
  addItem,
  closeItems,
  itemsOn,
  LIFTING_KEY,
  liftingOnDate,
  moveItem,
  removeItem,
  sameItems,
  skippedOn,
  toPlanItems,
  weeklyDay,
  weekSummary,
  routineWeekdays,
  leadItem,
  type DayItemState,
  type PlanSource,
} from './plan'
import { missedWorkout, nextTrainingDay, scheduleWeek, todayPlan } from './schedule'

const at = (y: number, m: number, d: number, h = 10) => new Date(y, m - 1, d, h).getTime()
// 2026-12-06 is a Sunday.
const SUN = at(2026, 12, 6)
const MON = at(2026, 12, 7)
const TUE = at(2026, 12, 8)
const WED = at(2026, 12, 9)

const program: Program = {
  id: 'p',
  name: 'p',
  createdAt: 0,
  updatedAt: 0,
  workouts: [
    { id: 'a', name: 'A', exercises: [] },
    { id: 'b', name: 'B', exercises: [] },
  ],
  // Sunday A, Monday B, Wednesday A.
  schedule: { mode: 'weekdays', days: ['a', 'b', null, 'a', null, null, null] as WeekdayPlan },
}
const rotation: Program = { ...program, schedule: { mode: 'rotation' } }

const row = (weekday: WeekPlanDay['weekday'], items: WeekPlanDay['items']): WeekPlanDay => ({ weekday, items, updatedAt: 0 })
const routine = (id: string, hidden = false): StretchRoutine => ({ id, role: 'mobility', exercises: [], hidden, createdAt: 0, updatedAt: 0 })

// Sunday: warm-up, A, cool-down. Monday: tennis then B (lifting first by default, so tennis is placed
// before it on purpose). Tuesday: run in the morning, stretching in the evening.
const week: WeekPlanDay[] = [
  row(0, [
    { id: 'w', kind: 'routine', routineId: 'warm' },
    { id: 'L0', kind: 'lifting' },
    { id: 'c', kind: 'routine', routineId: 'cool' },
  ]),
  row(1, [
    { id: 't', kind: 'activity', type: 'tennis' },
    { id: 'L1', kind: 'lifting' },
  ]),
  row(2, [
    { id: 'r', kind: 'activity', type: 'run' },
    { id: 's', kind: 'routine', routineId: 'cool' },
  ]),
]
const routines = [routine('warm'), routine('cool'), routine('gone', true)]
const plan: PlanSource = { week, routines }

describe('the weekly plan of a day', () => {
  it('holds any activity type, several a day, in order, with the lifting workout at its place', () => {
    expect(weeklyDay(program, 0, plan).map((i) => [i.kind, i.workoutId ?? i.routineId ?? i.type])).toEqual([
      ['routine', 'warm'],
      ['lifting', 'a'],
      ['routine', 'cool'],
    ])
    expect(weeklyDay(program, 1, plan).map((i) => i.workoutId ?? i.type)).toEqual(['tennis', 'b'])
    expect(weeklyDay(program, 2, plan).map((i) => i.routineId ?? i.type)).toEqual(['run', 'cool'])
  })
  it("puts a program's lifting day first when the plan has no lifting item for it", () => {
    expect(weeklyDay(program, 3, plan)).toEqual([{ key: LIFTING_KEY, kind: 'lifting', workoutId: 'a' }])
  })
  it('drops a lifting item on a day without a workout, and in rotation mode', () => {
    const p = { ...plan, week: [row(4, [{ id: 'x', kind: 'lifting' }, { id: 'y', kind: 'activity', type: 'run' }])] }
    expect(weeklyDay(program, 4, p).map((i) => i.kind)).toEqual(['activity'])
    expect(weeklyDay(rotation, 0, plan).map((i) => i.kind)).toEqual(['routine', 'routine'])
  })
  it('leaves out a hidden or deleted routine; an unknown activity type reads as other', () => {
    const p = { routines, week: [row(5, [{ id: 'h', kind: 'routine', routineId: 'gone' }, { id: 'd', kind: 'routine', routineId: 'nope' }, { id: 'u', kind: 'activity', type: 'padel-x', label: 'Padel' }])] }
    expect(weeklyDay(program, 5, p)).toEqual([{ key: 'u', kind: 'activity', type: 'other', label: 'Padel' }])
  })
})

describe('a date of its own', () => {
  const day = dayKey(MON)
  // This Monday only: no tennis, a run instead of it, and B moved to A.
  const own: DayPlan = {
    day,
    updatedAt: 0,
    items: [
      { id: 'run1', kind: 'activity', type: 'run', replaces: 't' },
      { id: 'L1', kind: 'lifting', workoutId: 'a' },
    ],
  }
  const p: PlanSource = { ...plan, dates: { [day]: own } }

  it('replaces the weekday for that date only', () => {
    expect(itemsOn(program, day, 1, p).map((i) => [i.key, i.workoutId ?? i.type, !!i.oneOff])).toEqual([
      ['run1', 'run', true],
      ['L1', 'a', false],
    ])
    expect(itemsOn(program, day, 1, p)[0].replaces).toBe('t')
    // The next Monday keeps the weekly plan.
    expect(itemsOn(program, '2026-12-14', 1, p).map((i) => i.workoutId ?? i.type)).toEqual(['tennis', 'b'])
  })
  it('says which weekly items it skips', () => {
    expect(skippedOn(program, day, 1, p).map((i) => i.key)).toEqual(['t'])
    expect(skippedOn(program, '2026-12-14', 1, p)).toEqual([])
  })
  it('moves the lifting day for that date: today, next, missed', () => {
    expect(liftingOnDate(program, day, 1, p)).toBe('a')
    expect(todayPlan(program, MON, p)).toMatchObject({ workoutId: 'a' })
    // Skipping Sunday's A: Monday's prompt has nothing waiting from Sunday.
    const skipSun: PlanSource = { ...plan, dates: { [dayKey(SUN)]: { day: dayKey(SUN), updatedAt: 0, items: [] } } }
    expect(missedWorkout(program, [], MON, 1)).toMatchObject({ workoutId: 'a' })
    expect(missedWorkout(program, [], MON, 1, {}, skipSun)).toBeNull()
    // Adding B on Tuesday makes it the next training day after Monday.
    const addTue: PlanSource = { ...plan, dates: { [dayKey(TUE)]: { day: dayKey(TUE), updatedAt: 0, items: [{ id: 'x', kind: 'lifting', workoutId: 'b' }] } } }
    expect(nextTrainingDay(program, MON, { includeToday: false })).toMatchObject({ workoutId: 'a', daysAway: 2 })
    expect(nextTrainingDay(program, MON, { includeToday: false }, addTue)).toMatchObject({ workoutId: 'b', daysAway: 1 })
  })
  it('a lifting item of a deleted workout, or in rotation mode, plans nothing', () => {
    const bad: PlanSource = { dates: { [day]: { day, updatedAt: 0, items: [{ id: 'x', kind: 'lifting', workoutId: 'gone' }] } } }
    expect(itemsOn(program, day, 1, bad)).toEqual([])
    expect(itemsOn(rotation, day, 1, p).map((i) => i.kind)).toEqual(['activity'])
  })
  it('the week strip plans the date as its own list says', () => {
    const days = scheduleWeek(program, [], WED, 0, {}, undefined, p)
    expect(days[1].planned).toBe('a')
    expect(days[1].items?.map((i) => i.key)).toEqual(['run1', 'L1'])
  })
})

describe('done closes planned', () => {
  const items = itemsOn(program, dayKey(SUN), 0, plan)

  it('a lifting session closes the lifting item, a stretch session its own routine first', () => {
    const { items: out, extra } = closeItems(items, {
      lifting: [{ id: 's1', startedAt: SUN, active: false }],
      stretch: [{ id: 'st', routineId: 'cool', startedAt: SUN + 1, active: false }],
    })
    expect(out.map((i) => [i.key, i.status, i.doneId ?? null])).toEqual([
      ['w', 'open', null],
      ['L0', 'done', 's1'],
      ['c', 'done', 'st'],
    ])
    expect(extra).toEqual([])
  })
  it('a stretch session of another routine closes the first open routine item', () => {
    const { items: out } = closeItems(items, { stretch: [{ id: 'st', routineId: 'other', startedAt: SUN, active: false }] })
    expect(out.map((i) => i.status)).toEqual(['done', 'open', 'open'])
  })
  it('a running session or live activity marks its item live', () => {
    const { items: out } = closeItems(items, { lifting: [{ id: 's1', startedAt: SUN, active: true }] })
    expect(out[1]).toMatchObject({ status: 'live', doneId: 's1' })
  })
  it("a watch tennis match closes today's planned tennis; a second one is extra", () => {
    const mon = itemsOn(program, dayKey(MON), 1, plan)
    const { items: out, extra } = closeItems(mon, {
      activities: [
        { id: 'm1', type: 'tennis', startedAt: MON, live: false },
        { id: 'm2', type: 'tennis', startedAt: MON + 1, live: false },
        { id: 'r', type: 'run', startedAt: MON + 2, live: false },
      ],
    })
    expect(out.map((i) => [i.key, i.status])).toEqual([
      ['t', 'done'],
      ['L1', 'open'],
    ])
    expect(extra.map((e) => e.id)).toEqual(['m2', 'r'])
  })
  it("'other' matches by label when both have one", () => {
    const other = [{ key: 'o', kind: 'activity' as const, type: 'other' as const, label: 'Padel' }]
    expect(closeItems(other, { activities: [{ id: 'x', type: 'other', label: 'Yoga', startedAt: 0, live: false }] }).items[0].status).toBe('open')
    expect(closeItems(other, { activities: [{ id: 'x', type: 'other', label: ' padel ', startedAt: 0, live: false }] }).items[0].status).toBe('done')
    expect(closeItems(other, { activities: [{ id: 'x', type: 'other', startedAt: 0, live: false }] }).items[0].status).toBe('done')
  })
  it('the week strip closes items with the day’s sessions and activities', () => {
    const sessions = [{ id: 's1', programId: 'p', workoutId: 'b', title: 'B', startedAt: MON, endedAt: MON + 3_600_000 }]
    const activities = [{ id: 'm1', type: 'tennis' as const, startedAt: MON - 7_200_000, endedAt: MON - 3_600_000, durationSec: 3600 }]
    const days = scheduleWeek(program, sessions, WED, 0, {}, activities, plan)
    expect(days[1].items?.map((i) => i.status)).toEqual(['done', 'done'])
    expect(days[1].state).toBe('done')
  })
})

describe('editing a list', () => {
  const list = week[0].items
  it('adds at the end; a lifting item replaces the lifting item in its place', () => {
    expect(addItem(list, { id: 'n', kind: 'activity', type: 'run' }).map((i) => i.id)).toEqual(['w', 'L0', 'c', 'n'])
    expect(addItem(list, { id: 'L9', kind: 'lifting', workoutId: 'b' }).map((i) => i.id)).toEqual(['w', 'L9', 'c'])
  })
  it('moves one place and stops at the ends; removes by id', () => {
    expect(moveItem(list, 'c', -1).map((i) => i.id)).toEqual(['w', 'c', 'L0'])
    expect(moveItem(list, 'w', -1).map((i) => i.id)).toEqual(['w', 'L0', 'c'])
    expect(moveItem(list, 'c', 1).map((i) => i.id)).toEqual(['w', 'L0', 'c'])
    expect(removeItem(list, 'L0').map((i) => i.id)).toEqual(['w', 'c'])
  })
  it('stores a day as items: a date keeps its workout, the weekly plan the place only', () => {
    const day = weeklyDay(program, 3, plan)
    expect(toPlanItems(day, true)).toEqual([{ id: LIFTING_KEY, kind: 'lifting', workoutId: 'a' }])
    expect(toPlanItems(day, false)).toEqual([{ id: LIFTING_KEY, kind: 'lifting' }])
  })
  it('a date list equal to its weekday is the same plan', () => {
    const day = weeklyDay(program, 1, plan)
    expect(sameItems(day, itemsOn(program, dayKey(MON), 1, plan))).toBe(true)
    expect(sameItems(day, day.slice(1))).toBe(false)
  })
})

describe('the week in one line', () => {
  it('counts the strength days and the other items of a week', () => {
    // Sunday A, Monday B, Wednesday A; warm-up, cool-down, tennis, run and stretching besides.
    expect(weekSummary(program, plan)).toEqual({ liftingDays: 3, others: 5 })
  })
  it('rotation mode plans no strength day', () => {
    expect(weekSummary(rotation, plan)).toEqual({ liftingDays: null, others: 5 })
  })
  it('an empty plan with no program', () => {
    expect(weekSummary(null, {})).toEqual({ liftingDays: null, others: 0 })
  })
})

describe('a routine in the week', () => {
  it('lists the weekdays that plan it, in order', () => {
    expect(routineWeekdays(week, 'cool')).toEqual([0, 2])
    expect(routineWeekdays(week, 'warm')).toEqual([0])
    expect(routineWeekdays(week, 'none')).toEqual([])
    expect(routineWeekdays(undefined, 'cool')).toEqual([])
  })
})

describe('what a day leads with', () => {
  const item = (key: string, kind: DayItemState['kind'], status: DayItemState['status'] = 'open'): DayItemState => ({ key, kind, status })
  it('a strength workout, then an activity, then a routine; plan order within a kind', () => {
    expect(leadItem([item('s', 'routine'), item('t', 'activity'), item('L', 'lifting')])?.key).toBe('L')
    expect(leadItem([item('s', 'routine'), item('t', 'activity'), item('r', 'activity')])?.key).toBe('t')
    expect(leadItem([item('s', 'routine'), item('c', 'routine')])?.key).toBe('s')
  })
  it('only what is still open', () => {
    expect(leadItem([item('L', 'lifting', 'done'), item('t', 'activity', 'live'), item('s', 'routine')])?.key).toBe('s')
    expect(leadItem([item('L', 'lifting', 'done')])).toBeNull()
    expect(leadItem([])).toBeNull()
  })
})
