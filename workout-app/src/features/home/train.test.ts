import { describe, expect, it } from 'vitest'
import type { Program, Session } from '@/core/types'
import { breakDays, buildWeek, isOverrideLive, medianKcal, resolveNext, typicalMinutes, weekSessionCount } from './train'

const program: Program = {
  id: 'p',
  name: 'P',
  createdAt: 0,
  updatedAt: 0,
  workouts: [
    { id: 'a', name: 'A', exercises: [] },
    { id: 'b', name: 'B', exercises: [] },
    { id: 'c', name: 'C', exercises: [] },
  ],
}

const at = (y: number, m: number, d: number, h = 18) => new Date(y, m - 1, d, h).getTime()

const session = (id: string, workoutId: string, startedAt: number, ended = true, programId = 'p'): Session => ({
  id,
  programId,
  workoutId,
  title: workoutId.toUpperCase(),
  startedAt,
  endedAt: ended ? startedAt + 3600_000 : null,
  exercises: [],
})

describe('resolveNext', () => {
  it('follows the rotation without an override', () => {
    const r = resolveNext(program, [session('1', 'a', at(2026, 12, 1))], null)
    expect(r?.workout.id).toBe('b')
    expect(r?.overridden).toBe(false)
  })

  it('starts at the first workout with no history', () => {
    expect(resolveNext(program, [], null)?.workout.id).toBe('a')
  })

  it('ignores sessions of other programs and unfinished ones', () => {
    const r = resolveNext(
      program,
      [session('3', 'b', at(2026, 12, 2), false), session('2', 'x', at(2026, 12, 1), true, 'other'), session('1', 'a', at(2026, 11, 30))],
      null,
    )
    expect(r?.workout.id).toBe('b')
  })

  it('a manual pick wins until a session of the program finishes after it', () => {
    const history = [session('1', 'a', at(2026, 12, 1))]
    const override = { programId: 'p', workoutId: 'c', at: at(2026, 12, 2, 9) }
    const r = resolveNext(program, history, override)
    expect(r?.workout.id).toBe('c')
    expect(r?.rotation.id).toBe('b')
    expect(r?.overridden).toBe(true)

    // C was done after the pick → override expires, rotation continues from C.
    const after = [session('2', 'c', at(2026, 12, 2, 18)), ...history]
    const r2 = resolveNext(program, after, override)
    expect(r2?.workout.id).toBe('a')
    expect(r2?.overridden).toBe(false)
  })

  it('an override equal to the rotation is not reported as overridden', () => {
    const r = resolveNext(program, [], { programId: 'p', workoutId: 'a', at: 1 })
    expect(r?.overridden).toBe(false)
  })

  it('an override for another program or a deleted workout is ignored', () => {
    expect(isOverrideLive({ programId: 'q', workoutId: 'a', at: 1 }, program, null)).toBe(false)
    expect(isOverrideLive({ programId: 'p', workoutId: 'gone', at: 1 }, program, null)).toBe(false)
    expect(isOverrideLive({ programId: 'p', workoutId: 'b', at: 10 }, program, { endedAt: 5 })).toBe(true)
  })

  it('returns null for a program without workouts', () => {
    expect(resolveNext({ ...program, workouts: [] }, [], null)).toBeNull()
  })
})

describe('buildWeek', () => {
  // Wednesday 2 Dec 2026
  const now = at(2026, 12, 2, 12)

  it('is Sunday-first by default and marks today and the future', () => {
    const w = buildWeek([], program, now, 0)
    expect(w).toHaveLength(7)
    expect(new Date(w[0].start).getDay()).toBe(0)
    expect(new Date(w[0].start).getDate()).toBe(29)
    expect(w.findIndex((d) => d.isToday)).toBe(3)
    expect(w.filter((d) => d.isFuture)).toHaveLength(3)
  })

  it('is Monday-first when asked', () => {
    const w = buildWeek([], program, now, 1)
    expect(new Date(w[0].start).getDay()).toBe(1)
    expect(w.findIndex((d) => d.isToday)).toBe(2)
  })

  it('places sessions on their day with the workout colour index', () => {
    const w = buildWeek(
      [
        session('1', 'a', at(2026, 11, 29)),
        session('2', 'b', at(2026, 11, 30)),
        session('3', 'x', at(2026, 11, 30, 20), true, 'other'),
        session('4', 'c', at(2026, 12, 2), false),
        session('0', 'a', at(2026, 11, 28)), // previous week
      ],
      program,
      now,
      0,
    )
    expect(w[0].dots.map((d) => d.colorIndex)).toEqual([0])
    expect(w[1].dots.map((d) => d.colorIndex)).toEqual([1, -1])
    expect(w[3].dots[0]).toMatchObject({ colorIndex: 2, active: true })
    expect(weekSessionCount(w)).toBe(4)
  })
})

describe('breakDays', () => {
  const now = at(2026, 12, 2)
  it('is null under two weeks and counts calendar days from 14', () => {
    expect(breakDays(null, now)).toBeNull()
    expect(breakDays(at(2026, 11, 20), now)).toBeNull()
    expect(breakDays(at(2026, 11, 18, 23), now)).toBe(14)
    expect(breakDays(at(2026, 10, 1), now)).toBe(62)
  })
})

describe('typicalMinutes', () => {
  it('uses the median of the last three, rounded to 5', () => {
    expect(typicalMinutes([])).toBeNull()
    expect(typicalMinutes([62 * 60000, 71 * 60000, 58 * 60000, 200 * 60000])).toBe(60)
    expect(typicalMinutes([2 * 60000])).toBeNull()
  })
})

describe('medianKcal', () => {
  it('takes the median of the estimates, ignoring missing ones', () => {
    expect(medianKcal([])).toBeNull()
    expect(medianKcal([null, undefined])).toBeNull()
    expect(medianKcal([380, 420, 300])).toBe(380)
    expect(medianKcal([380, null, 420])).toBe(400)
    expect(medianKcal([355])).toBe(355)
  })
})
