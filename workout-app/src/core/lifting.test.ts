import { describe, expect, it } from 'vitest'
import { estimate1RM, loadPlates, warmupRamp, weightForReps, repsForLoad, rpeToRir, DEFAULT_PLATES_KG, DEFAULT_PLATES_LB } from './lifting'

describe('estimate1RM', () => {
  it('returns the weight for a single', () => expect(estimate1RM(140, 1)).toBe(140))
  it('is null for invalid input or too many reps', () => {
    expect(estimate1RM(0, 5)).toBeNull()
    expect(estimate1RM(100, 0)).toBeNull()
    expect(estimate1RM(60, 13)).toBeNull()
  })
  it('lands between Epley and Brzycki for 2–10 reps', () => {
    const e = estimate1RM(100, 5)!
    expect(e).toBeGreaterThan(112.4)
    expect(e).toBeLessThan(116.7)
  })
  it('PR mode: ≤ 10 reps and never RIR-adjusted', () => {
    expect(estimate1RM(60, 11, 0, { forPR: true })).toBeNull()
    expect(estimate1RM(100, 5, 3, { forPR: true })).toBe(estimate1RM(100, 5))
  })
  it('caps RIR at 3 and ignores RPE < 7', () => {
    expect(rpeToRir(8)).toBe(2)
    expect(rpeToRir(6)).toBe(0)
    expect(rpeToRir(null)).toBe(0)
    expect(estimate1RM(100, 5, 9)).toBeCloseTo(estimate1RM(100, 8)!, 6)
  })
  it('inverse functions round-trip', () => {
    const one = estimate1RM(100, 8)!
    expect(weightForReps(one, 8)).toBeCloseTo(100, 0)
    expect(repsForLoad(one, 100)).toBeCloseTo(8, 0)
    expect(repsForLoad(100, 120)).toBe(0)
  })
})

describe('loadPlates', () => {
  it('loads 100 kg on a 20 kg bar', () => {
    const r = loadPlates(100, 20, DEFAULT_PLATES_KG)
    expect(r.perSide).toEqual([25, 15])
    expect(r.achieved).toBe(100)
    expect(r.remainder).toBe(0)
  })
  it('handles fractional plates exactly', () => {
    expect(loadPlates(62.5, 20, DEFAULT_PLATES_KG).perSide).toEqual([20, 1.25])
    expect(loadPlates(23.5, 20, [...DEFAULT_PLATES_KG, 0.5]).perSide).toEqual([1.25, 0.5])
  })
  it('reports nearest under/over when not achievable', () => {
    const r = loadPlates(61, 20, DEFAULT_PLATES_KG)
    expect(r.achieved).toBe(60)
    expect(r.remainder).toBe(1)
    expect(r.under).toBe(60)
    expect(r.over).toBe(62.5)
  })
  it('limited counts use DP (greedy would fail)', () => {
    const r = loadPlates(80, 20, [20, 15], { '20': 1, '15': 2 })
    expect(r.perSide).toEqual([15, 15])
    expect(r.remainder).toBe(0)
  })
  it('works natively in lb with a 45 lb bar', () => {
    expect(loadPlates(225, 45, DEFAULT_PLATES_LB).perSide).toEqual([45, 45])
  })
  it('empty bar', () => expect(loadPlates(20, 20, DEFAULT_PLATES_KG).perSide).toEqual([]))
})

describe('warmupRamp', () => {
  it('heavy low-rep barbell work gets the full ramp', () => {
    const ramp = warmupRamp(100, { reps: 5 })
    expect(ramp.map((s) => s.kg)).toEqual([20, 40, 60, 75, 85])
    expect(ramp[0].reps).toBe(10)
  })
  it('hypertrophy sets drop the heavy single', () => {
    expect(warmupRamp(100, { reps: 8 }).map((s) => s.kg)).toEqual([20, 40, 60, 80])
    expect(warmupRamp(100, { reps: 12 }).map((s) => s.kg)).toEqual([20, 50, 75])
  })
  it('never prescribes a bar for dumbbells', () => {
    const ramp = warmupRamp(30, { reps: 10, equipment: 'other', stepKg: 2 })
    expect(ramp.every((s) => s.pct > 0)).toBe(true)
    expect(ramp.map((s) => s.kg)).toEqual([16, 22])
  })
  it('returns nothing when working weight ≤ bar', () => expect(warmupRamp(20)).toEqual([]))
})
