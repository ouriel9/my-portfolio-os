import { describe, expect, it } from 'vitest'
import { suggestNext, type SessionSets } from '@/core/progression'
import type { SetKind, WorkoutSet } from '@/core/types'
import { mainWorkingLoad, suggestionBaseLoad, suggestionIncrementKg } from './suggest'

const set = (index: number, weightKg: number, reps: number, kind: SetKind = 'normal', done = true): WorkoutSet => ({
  id: `s${index}`,
  sessionId: 'prev',
  sessionExerciseId: 'se',
  exerciseId: 'curl',
  index,
  kind,
  weightKg,
  reps,
  done,
  completedAt: 1000,
  createdAt: 1000,
})
const session = (sets: WorkoutSet[], completedAt = 1000): SessionSets => ({ sessionId: 'prev', completedAt, sets })

describe('suggestionIncrementKg', () => {
  it('takes the lifter’s own step first', () => {
    expect(suggestionIncrementKg(5, 2, [set(0, 17.5, 10)], 'kg')).toBe(5)
  })
  it('else fits the exercise default to last time’s loads', () => {
    // 17.5 kg dumbbells with a default of 2: the rack steps by 2.5.
    expect(suggestionIncrementKg(null, 2, [set(0, 17.5, 10), set(1, 17.5, 10)], 'kg')).toBe(2.5)
    expect(suggestionIncrementKg(undefined, 2, [set(0, 16, 10)], 'kg')).toBe(2)
    expect(suggestionIncrementKg(undefined, 2, undefined, 'kg')).toBe(2)
    // Sets not done do not count.
    expect(suggestionIncrementKg(undefined, 2, [set(0, 16, 10), set(1, 17.5, 10, 'normal', false)], 'kg')).toBe(2)
  })
})

describe('suggestionBaseLoad', () => {
  it('is the load a weight suggestion adds to, drop sets left out', () => {
    // 100 × 10, then two drop sets at 70: the suggestion is 102.5, the hint +2.5 (not +32.5).
    const recent = [session([set(0, 100, 10), set(1, 70, 8, 'drop'), set(2, 70, 6, 'drop')])]
    const s = suggestNext(recent, 8, 10, 2.5, { now: 1000 })
    expect(s).toMatchObject({ kind: 'weight', weightKg: 102.5 })
    expect(suggestionBaseLoad(recent)).toBe(100)
    expect(s.weightKg! - suggestionBaseLoad(recent)!).toBe(2.5)
  })
  it('reads the same session as suggestNext and ignores warm-ups', () => {
    const empty = session([set(0, 20, 10, 'warmup')], 2000)
    const prev = session([set(0, 20, 10, 'warmup'), set(1, 60, 10), set(2, 60, 10)], 1000)
    expect(suggestionBaseLoad([empty, prev])).toBe(60)
    expect(suggestionBaseLoad([session([set(0, 50, 10, 'drop')])])).toBe(50)
    expect(suggestionBaseLoad([])).toBeNull()
    expect(suggestionBaseLoad(undefined)).toBeNull()
  })
})

describe('mainWorkingLoad', () => {
  it('is the load the main sets used, drop sets left out while there are others', () => {
    expect(mainWorkingLoad([set(0, 100, 10), set(1, 70, 8, 'drop'), set(2, 70, 6, 'drop')])).toBe(100)
    // Drop sets alone still have a load; warm-ups and sets not done never count.
    expect(mainWorkingLoad([set(0, 20, 10, 'warmup'), set(1, 50, 10, 'drop'), set(2, 40, 8, 'drop'), set(3, 50, 6, 'drop')])).toBe(50)
    expect(mainWorkingLoad([set(0, 20, 10, 'warmup'), set(1, 60, 10, 'normal', false)])).toBeNull()
  })
})
