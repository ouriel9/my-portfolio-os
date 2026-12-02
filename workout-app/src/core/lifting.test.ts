import { describe, expect, it } from 'vitest'
import { estimate1RM, loadPlates, warmupRamp, weightForReps, rpeToRir, DEFAULT_PLATES_KG } from './lifting'

describe('estimate1RM', () => {
  it('returns the weight for a single', () => expect(estimate1RM(140, 1)).toBe(140))
  it('is null for invalid input or too many reps', () => {
    expect(estimate1RM(0, 5)).toBeNull()
    expect(estimate1RM(100, 0)).toBeNull()
    expect(estimate1RM(60, 15)).toBeNull()
  })
  it('lands between Epley and Brzycki for 2–10 reps', () => {
    const e = estimate1RM(100, 5)!
    expect(e).toBeGreaterThan(112.4) // brzycki 112.5
    expect(e).toBeLessThan(116.7) // epley 116.67
  })
  it('accounts for reps in reserve', () => {
    expect(estimate1RM(100, 5, 2)!).toBeCloseTo(estimate1RM(100, 7)!, 6)
    expect(rpeToRir(8)).toBe(2)
    expect(rpeToRir(null)).toBe(0)
  })
  it('weightForReps inverts the estimate', () => {
    const one = estimate1RM(100, 8)!
    expect(weightForReps(one, 8)).toBeCloseTo(100, 0)
  })
})

describe('loadPlates', () => {
  it('loads 100 kg on a 20 kg bar', () => {
    const r = loadPlates(100, 20, DEFAULT_PLATES_KG)
    expect(r.perSide).toEqual([25, 15])
    expect(r.achievedKg).toBe(100)
    expect(r.remainderKg).toBe(0)
  })
  it('handles fractional plates', () => {
    expect(loadPlates(62.5, 20, DEFAULT_PLATES_KG).perSide).toEqual([20, 1.25])
  })
  it('reports remainder when not achievable', () => {
    const r = loadPlates(61, 20, DEFAULT_PLATES_KG)
    expect(r.achievedKg).toBe(60)
    expect(r.remainderKg).toBe(1)
  })
  it('respects limited counts', () => {
    const r = loadPlates(120, 20, [20, 10], { '20': 1, '10': 4 })
    expect(r.perSide).toEqual([20, 10, 10, 10])
  })
  it('empty bar', () => expect(loadPlates(20, 20, DEFAULT_PLATES_KG).perSide).toEqual([]))
})

describe('warmupRamp', () => {
  it('ramps to a heavy working set without exceeding it', () => {
    const ramp = warmupRamp(100, 20)
    expect(ramp[0]).toMatchObject({ kg: 20, reps: 10 })
    expect(ramp.every((s) => s.kg < 100)).toBe(true)
    expect(ramp.map((s) => s.kg)).toEqual([20, 40, 60, 75, 85])
  })
  it('skips the heavy single for light working weights', () => {
    const ramp = warmupRamp(40, 20)
    expect(ramp.some((s) => s.pct === 0.85)).toBe(false)
  })
  it('returns nothing when working weight ≤ bar', () => expect(warmupRamp(20, 20)).toEqual([]))
})
