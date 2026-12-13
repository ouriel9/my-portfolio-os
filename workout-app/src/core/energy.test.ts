import { describe, expect, it } from 'vitest'
import { estimateEnergy, sessionMET, MET_LIGHT, MET_VIGOROUS } from './energy'

describe('energy estimate', () => {
  it('maps density to the Compendium MET range', () => {
    expect(sessionMET(90, 10)).toBe(MET_LIGHT) // very low density
    expect(sessionMET(30, 30)).toBe(MET_VIGOROUS) // 1 set/min (circuit-like)
    const mid = sessionMET(80, 32) // 0.4 sets/min
    expect(mid).toBeGreaterThan(MET_LIGHT)
    expect(mid).toBeLessThan(MET_VIGOROUS)
  })
  it('legs bump the MET a little', () => {
    expect(sessionMET(80, 32, 1)).toBeGreaterThan(sessionMET(80, 32, 0))
  })
  it("owner's workout A: ~90 min, 32 sets, 80 kg → a few hundred active kcal", () => {
    const e = estimateEnergy({ durationMin: 90, workingSets: 32, bodyweightKg: 80 })!
    expect(e.kcal).toBeGreaterThan(250)
    expect(e.kcal).toBeLessThan(450)
    expect(e.low).toBeLessThan(e.kcal)
    expect(e.high).toBeGreaterThan(e.kcal)
    expect(e.totalKcal).toBeGreaterThan(e.kcal)
    expect(e.assumedBodyweight).toBe(false)
  })
  it('scales with bodyweight and falls back to 75 kg', () => {
    const a = estimateEnergy({ durationMin: 60, workingSets: 20, bodyweightKg: 100 })!
    const b = estimateEnergy({ durationMin: 60, workingSets: 20, bodyweightKg: 50 })!
    expect(a.kcal).toBeGreaterThan(b.kcal)
    expect(estimateEnergy({ durationMin: 60, workingSets: 20 })!.assumedBodyweight).toBe(true)
  })
  it('ignores empty or tiny sessions and caps runaway durations', () => {
    expect(estimateEnergy({ durationMin: 2, workingSets: 3 })).toBeNull()
    expect(estimateEnergy({ durationMin: 60, workingSets: 0 })).toBeNull()
    const capped = estimateEnergy({ durationMin: 900, workingSets: 30, bodyweightKg: 80 })!
    const four = estimateEnergy({ durationMin: 240, workingSets: 30, bodyweightKg: 80 })!
    expect(capped.kcal).toBe(four.kcal)
  })
})

import { estimateSessionEnergy } from './energy'
describe('estimateSessionEnergy', () => {
  it('derives density and leg share from logged sets', () => {
    const sets = [
      ...Array.from({ length: 16 }, () => ({ done: true, kind: 'normal', reps: 10, exerciseId: 'leg-press' })),
      ...Array.from({ length: 16 }, () => ({ done: true, kind: 'normal', reps: 10, exerciseId: 'pull-up' })),
      { done: true, kind: 'warmup', reps: 10, exerciseId: 'leg-press' },
      { done: false, kind: 'normal', reps: null, exerciseId: 'pull-up' },
    ]
    const e = estimateSessionEnergy({
      startedAt: 0, endedAt: 80 * 60000, sets, bodyweightKg: 80,
      groupOf: (id) => (id === 'leg-press' ? 'legs' : 'back'),
    })!
    const plain = estimateEnergy({ durationMin: 80, workingSets: 32, bodyweightKg: 80, legShare: 0.5 })!
    expect(e.kcal).toBe(plain.kcal)
  })
})
