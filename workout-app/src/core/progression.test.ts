import { describe, expect, it } from 'vitest'
import { suggestNext, workingLoad, deloadTarget, type SessionSets } from './progression'
import { formatWeight, fromDisplay, toDisplay } from './units'
import type { WorkoutSet } from './types'

const NOW = new Date(2026, 11, 2).getTime()
const DAY = 864e5
let n = 0
const set = (sessionId: string, weightKg: number, reps: number, kind: WorkoutSet['kind'] = 'normal'): WorkoutSet => ({
  id: `s${n++}`, sessionId, sessionExerciseId: 'se', exerciseId: 'ex', index: n, kind,
  weightKg, reps, done: true, completedAt: NOW - DAY, createdAt: NOW - DAY,
})
const sess = (id: string, sets: WorkoutSet[], daysAgo = 2): SessionSets => ({ sessionId: id, completedAt: NOW - daysAgo * DAY, sets })

describe('suggestNext (double progression 8–12)', () => {
  it('new exercise', () => expect(suggestNext([], 8, 12, 2.5, NOW)).toEqual({ kind: 'new', weightKg: null, reps: 8 }))
  it('all sets at top → add weight when feasible', () => {
    const h = [sess('a', [set('a', 60, 12), set('a', 60, 12), set('a', 60, 13), set('a', 60, 12)])]
    const s = suggestNext(h, 8, 12, 2.5, NOW)
    expect(s.kind).toBe('weight')
    expect(s.weightKg).toBe(62.5)
    expect(s.reps).toBeGreaterThanOrEqual(8)
  })
  it('coarse increment → keep adding reps instead of an infeasible jump', () => {
    const h = [sess('a', [set('a', 10, 12), set('a', 10, 12)])]
    const s = suggestNext(h, 8, 12, 5, NOW) // +50 % jump
    expect(s.kind).toBe('reps')
    expect(s.reason).toBe('increment-too-big')
    expect(s.perSet).toEqual([13, 13])
  })
  it('in range → +1 rep per set below the top', () => {
    const h = [sess('a', [set('a', 60, 11), set('a', 60, 10), set('a', 60, 12)])]
    const s = suggestNext(h, 8, 12, 2.5, NOW)
    expect(s).toMatchObject({ kind: 'reps', weightKg: 60, perSet: [12, 11, 12], reps: 11 })
  })
  it('below range once → hold', () => {
    const h = [sess('a', [set('a', 60, 7), set('a', 60, 8)])]
    expect(suggestNext(h, 8, 12, 2.5, NOW).kind).toBe('hold')
  })
  it('below range twice at same load → deload that actually reduces', () => {
    const h = [sess('b', [set('b', 60, 6)]), sess('a', [set('a', 60, 7)], 5)]
    expect(suggestNext(h, 8, 12, 2.5, NOW)).toMatchObject({ kind: 'deload', weightKg: 52.5 })
    const light = [sess('b', [set('b', 12.5, 6)]), sess('a', [set('a', 12.5, 7)], 5)]
    expect(suggestNext(light, 8, 12, 2.5, NOW).weightKg).toBe(10)
  })
  it('deloadTarget never returns the same load', () => {
    expect(deloadTarget(20, 5)).toBe(15)
    expect(deloadTarget(10, 2)).toBe(8)
    expect(deloadTarget(40, 5)).toBe(35)
  })
  it('break detection', () => {
    const base = [set('a', 100, 10), set('a', 100, 10)]
    expect(suggestNext([sess('a', base, 15)], 8, 12, 2.5, NOW)).toMatchObject({ kind: 'hold', reason: 'break' })
    expect(suggestNext([sess('a', base, 30)], 8, 12, 2.5, NOW)).toMatchObject({ kind: 'deload', weightKg: 90 })
    expect(suggestNext([sess('a', base, 60)], 8, 12, 2.5, NOW)).toMatchObject({ kind: 'deload', weightKg: 80 })
    expect(suggestNext([sess('a', base, 120)], 8, 12, 2.5, NOW)).toMatchObject({ kind: 'deload', weightKg: 70 })
  })
  it('ignores warm-up sets when finding the working load', () => {
    expect(workingLoad([set('a', 20, 10, 'warmup'), set('a', 60, 8), set('a', 60, 8)])).toBe(60)
  })
})

describe('lb users get loadable suggestions', () => {
  const lb = (v: number) => fromDisplay(v, 'lb')
  const shown = (kg: number | null) => Number(formatWeight(kg, 'lb'))
  const onGrid = (kg: number | null, step: number) => {
    const v = toDisplay(kg ?? 0, 'lb')
    return Math.abs(v / step - Math.round(v / step)) < 1e-6
  }

  it('135 lb × 10 at the top of 6–10 → 140 lb (not 137.8)', () => {
    const h = [sess('a', [set('a', lb(135), 10), set('a', lb(135), 10), set('a', lb(135), 10)])]
    const s = suggestNext(h, 6, 10, 2.5, { now: NOW, units: 'lb' })
    expect(s.kind).toBe('weight')
    expect(shown(s.weightKg)).toBe(140)
    expect(onGrid(s.weightKg, 5)).toBe(true)
    // kg users keep the kg grid
    expect(suggestNext(h, 6, 10, 2.5, { now: NOW, units: 'kg' }).weightKg).toBe(62.5)
  })

  it('a 1 kg step is a 2.5 lb step; a 5 kg step is 10 lb', () => {
    const h = [sess('a', [set('a', lb(135), 10), set('a', lb(135), 10)])]
    expect(shown(suggestNext(h, 6, 10, 1, { now: NOW, units: 'lb' }).weightKg)).toBe(137.5)
    const m = [sess('a', [set('a', lb(150), 12), set('a', lb(150), 12)])]
    expect(shown(suggestNext(m, 8, 12, 5, { now: NOW, units: 'lb' }).weightKg)).toBe(160)
  })

  it('history logged in kg snaps onto the lb grid', () => {
    const h = [sess('a', [set('a', 60, 12), set('a', 60, 12)])] // 132.3 lb
    const s = suggestNext(h, 8, 12, 2.5, { now: NOW, units: 'lb' })
    expect(shown(s.weightKg)).toBe(135)
  })

  it('deloads land on the lb grid', () => {
    const miss = [sess('b', [set('b', lb(135), 5)]), sess('a', [set('a', lb(135), 5)], 5)]
    const s = suggestNext(miss, 6, 10, 2.5, { now: NOW, units: 'lb' })
    expect(s).toMatchObject({ kind: 'deload', reason: 'misses' })
    expect(shown(s.weightKg)).toBe(120) // not 121.3
    const base = [set('a', lb(225), 5), set('a', lb(225), 5)]
    expect(shown(suggestNext([sess('a', base, 30)], 3, 5, 2.5, { now: NOW, units: 'lb' }).weightKg)).toBe(200)
    expect(shown(deloadTarget(lb(45), 2.5, 0.1, 'lb'))).toBe(40)
    expect(shown(deloadTarget(lb(22.3), 2.5, 0.1, 'lb'))).toBe(15)
  })

  it('suggestNext still accepts a bare clock as the 5th argument', () => {
    const h = [sess('a', [set('a', 60, 12)])]
    expect(suggestNext(h, 8, 12, 2.5, NOW).weightKg).toBe(62.5)
  })
})
