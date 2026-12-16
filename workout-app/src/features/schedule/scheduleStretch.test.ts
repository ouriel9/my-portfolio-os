/**
 * v3 phase 4 (V3-SPEC §6.3, §12.1 "Schedule"): a stretch routine's days are their own slot. A
 * mobility session never marks a lifting day and a workout never marks a stretch slot; a stretch
 * slot is never missed; `weekProgress` and `missedWorkout` ignore stretch slots.
 */
import { describe, expect, it } from 'vitest'
import { dayKey } from '@/core/dates'
import type { Program, Session, StretchRoutine, WeekdayPlan } from '@/core/types'
import { planFromRoutines } from '@/core/migrations'
import { routinesOnDate, type PlanSource } from './plan'
import { activityClause, dayPlanStates, missedWorkout, scheduleWeek, stretchDay, trainedOn, weekProgress } from './schedule'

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
  schedule: { mode: 'weekdays', days: ['a', 'b', null, 'a', 'b', null, null] as WeekdayPlan },
}

let n = 0
const session = (startedAt: number, over: Partial<Session> = {}): Session => ({
  id: `s${++n}`,
  programId: 'p',
  workoutId: 'a',
  title: 'A',
  startedAt,
  endedAt: startedAt + 3_600_000,
  exercises: [],
  ...over,
})
const stretchSession = (startedAt: number) => session(startedAt, { kind: 'stretch', programId: null, workoutId: null, title: 'Mobility' })

const routine = (id: string, days: StretchRoutine['days'], hidden = false): StretchRoutine => ({ id, role: 'mobility', exercises: [], days, hidden, createdAt: 0, updatedAt: 0 })
/** 3.2: the weekly plan that holds the routines' old weekday slots (as the v4 upgrade writes it). */
let ids = 0
const planOf = (routines: StretchRoutine[]): PlanSource => ({ week: planFromRoutines(routines, () => `i${++ids}`, 0), routines })

describe('trainedOn per kind', () => {
  it('a stretch session never marks a lifting day, a lifting one never marks a stretch slot', () => {
    const day = dayKey(MON)
    expect(trainedOn([stretchSession(MON)], day)).toBe(false)
    expect(trainedOn([stretchSession(MON)], day, 'lifting')).toBe(false)
    expect(trainedOn([stretchSession(MON)], day, 'stretch')).toBe(true)
    expect(trainedOn([session(MON)], day)).toBe(true)
    expect(trainedOn([session(MON)], day, 'stretch')).toBe(false)
  })
  it('an unfinished stretch session does not count yet', () => {
    expect(trainedOn([{ ...stretchSession(MON), endedAt: null }], dayKey(MON), 'stretch')).toBe(false)
  })
})

describe('stretch slots in the week', () => {
  const routines = [routine('r1', [1, 4]), routine('r2', [4]), routine('hidden', [1], true), routine('none', [])]

  it('lists the visible routines planned on each weekday, independent of the lifting plan', () => {
    const plan = planOf(routines)
    expect(routinesOnDate(program, dayKey(MON), 1, plan)).toEqual(['r1'])
    expect(routinesOnDate(program, '2026-12-10', 4, plan)).toEqual(['r1', 'r2'])
    expect(routinesOnDate(program, dayKey(WED), 3, plan)).toEqual([])
    expect(routinesOnDate(program, dayKey(MON), 1, {})).toEqual([])
  })

  it('scheduleWeek carries the stretch mark and never changes a day state', () => {
    const plain = scheduleWeek(program, [], WED, 0)
    const withRoutines = scheduleWeek(program, [], WED, 0, {}, undefined, planOf(routines))
    expect(withRoutines.map((d) => d.state)).toEqual(plain.map((d) => d.state))
    expect(withRoutines.map((d) => d.stretch?.routineIds ?? null)).toEqual([null, ['r1'], null, null, ['r1', 'r2'], null, null])
    // Without routines the key is absent (every v2 and phase 1 caller sees no change).
    expect(plain.every((d) => d.stretch === undefined)).toBe(true)
  })

  it('a stretch slot on a lifting day or a rest day leaves the lifting plan alone', () => {
    const week = scheduleWeek(program, [], WED, 0, {}, undefined, planOf([routine('r', [1, 2])]))
    expect(week[1]).toMatchObject({ planned: 'b', state: 'missed' }) // Monday B was planned and not trained
    expect(week[2]).toMatchObject({ planned: null, state: 'rest' }) // Tuesday stays a rest day
    expect(week[1].stretch).toEqual({ routineIds: ['r'], done: false })
    expect(week[2].stretch).toEqual({ routineIds: ['r'], done: false })
  })

  it('a finished stretch session makes its day done for the stretch slot only (and shows even when unplanned)', () => {
    const week = scheduleWeek(program, [stretchSession(TUE)], WED, 0, {}, undefined, planOf([routine('r', [1])]))
    expect(week[2]).toMatchObject({ state: 'rest', stretch: { routineIds: [], done: true } })
    expect(week[1].stretch).toEqual({ routineIds: ['r'], done: false })
    expect(week[2].sessions).toEqual([])
  })

  it('a stretch slot is never missed: weekProgress and missedWorkout ignore it', () => {
    const routines2 = [routine('r', [0, 1, 2, 3, 4, 5, 6])]
    const noStretch = scheduleWeek(program, [], WED, 0)
    const withStretch = scheduleWeek(program, [], WED, 0, {}, undefined, planOf(routines2))
    expect(weekProgress(withStretch)).toEqual(weekProgress(noStretch))
    // Monday's B is missed; a stretch session on Tuesday does not make it up.
    expect(missedWorkout(program, [stretchSession(TUE)], WED, 2)?.workoutId).toBe('b')
    expect(missedWorkout(program, [], TUE, 1)?.workoutId).toBe('b')
  })

  it('stretchDay is undefined with nothing planned and nothing done', () => {
    expect(stretchDay([], [], dayKey(MON))).toBeUndefined()
    expect(stretchDay(['r'], [], dayKey(MON))).toEqual({ routineIds: ['r'], done: false })
    expect(stretchDay([], [stretchSession(SUN)], dayKey(SUN))).toEqual({ routineIds: [], done: true, doneSec: [3600] })
  })
})

describe('stretch sessions in the week\'s "+ n" clause (§6.3 phase 4)', () => {
  const stretchFor = (startedAt: number, minutes: number) => ({ ...stretchSession(startedAt), endedAt: startedAt + minutes * 60_000 })
  const tennis = [{ id: 't', type: 'tennis' as const, startedAt: MON, endedAt: MON + 90 * 60_000, durationSec: 90 * 60 }]

  it('1 tennis (90 min) + 1 stretch session (19 min) = 2 activities, 109 min', () => {
    const week = scheduleWeek(program, [stretchFor(TUE, 19)], WED, 0, {}, tennis, planOf([routine('r', [2])]))
    expect(activityClause(week)).toEqual({ count: 2, totalSec: 109 * 60 })
  })
  it('counts each finished stretch session; an unfinished one and a week without any add nothing', () => {
    const week = scheduleWeek(program, [stretchFor(TUE, 10), stretchFor(TUE + 3_600_000, 5), { ...stretchSession(WED), endedAt: null }], WED, 0, {}, undefined, planOf([]))
    expect(activityClause(week)).toEqual({ count: 2, totalSec: 15 * 60 })
    expect(activityClause(scheduleWeek(program, [], WED, 0, {}, undefined, planOf([])))).toEqual({ count: 0, totalSec: 0 })
  })
})

describe('dayPlanStates (3.2, the weekly plan screen)', () => {
  const plan = planOf([routine('r1', [2])])

  it('closes the planned items and returns what closed nothing as extra', () => {
    // Tuesday: no lifting day; r1 is planned. A workout was done anyway, and r1's session.
    const out = dayPlanStates(program, dayKey(TUE), 2, plan, [session(TUE), { ...stretchSession(TUE + 1), routineId: 'r1' }], [])
    expect(out.items.map((i) => [i.kind, i.status])).toEqual([['routine', 'done']])
    expect(out.extra).toEqual([{ kind: 'lifting', id: expect.any(String), active: false }])
  })

  it('a lifting day closed by its workout has nothing extra', () => {
    const out = dayPlanStates(program, dayKey(MON), 1, plan, [session(MON)], [])
    expect(out.items.map((i) => [i.kind, i.status])).toEqual([['lifting', 'done']])
    expect(out.extra).toEqual([])
  })
})
