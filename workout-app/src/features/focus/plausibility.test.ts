/**
 * The plausibility check (V3-WORKOUT-UX §3.7, AC-U6): a value typed a decimal place off, or far
 * from the set's reference, asks before it is committed. Pure functions in view.ts.
 */
import { describe, expect, it } from 'vitest'
import { plausibilityRef, repsPlausibility, suggestWeight, weightPlausibility, type PlausibilitySet } from './view'

const logged = (kind: PlausibilitySet['kind'], weightKg: number | null): PlausibilitySet => ({ kind, weightKg, done: true })
const open = (kind: PlausibilitySet['kind'], weightKg: number | null): PlausibilitySet => ({ kind, weightKg, done: false })

describe('weightPlausibility (normal sets)', () => {
  it('725 vs 70 → suggest 72.5; 7.5 vs 70 → 75', () => {
    expect(weightPlausibility(725, 70, 'normal')).toEqual({ suspect: true, suggest: 72.5 })
    expect(weightPlausibility(7.5, 70, 'normal')).toEqual({ suspect: true, suggest: 75 })
  })

  it('100 vs 70 → suspect (30 kg more, inclusive); 90 vs 70 → fine', () => {
    expect(weightPlausibility(100, 70, 'normal')).toEqual({ suspect: true, suggest: 70 }) // no decimal slip near 70: the reference
    expect(weightPlausibility(90, 70, 'normal')).toEqual({ suspect: false, suggest: null })
    expect(weightPlausibility(99.5, 70, 'failure').suspect).toBe(false)
  })

  it('too low only when it is also 10 kg or more less', () => {
    expect(weightPlausibility(30, 70, 'normal').suspect).toBe(true)
    expect(weightPlausibility(8, 15, 'normal').suspect).toBe(false) // under half, but only 7 kg less
  })

  it('with no reference, only above 400 kg', () => {
    expect(weightPlausibility(400, null, 'normal').suspect).toBe(false)
    expect(weightPlausibility(401, null, 'normal')).toEqual({ suspect: true, suggest: null })
    expect(weightPlausibility(0, 70, 'normal').suspect).toBe(false) // nothing to check
  })
})

describe('weightPlausibility by kind', () => {
  it('a 40 kg warm-up, then 80 on the first working set (planned 80) → fine', () => {
    const warm = plausibilityRef({ kind: 'warmup', plannedKg: 40, earlier: [] })
    expect(weightPlausibility(40, warm, 'warmup').suspect).toBe(false)
    const ref = plausibilityRef({ kind: 'normal', plannedKg: 80, earlier: [logged('warmup', 40)] })
    expect(ref).toBe(80) // the warm-up is never the reference
    expect(weightPlausibility(80, ref, 'normal').suspect).toBe(false)
  })

  it('warm-up 400 planned 40 → suspect; a light warm-up is never too low', () => {
    expect(weightPlausibility(400, plausibilityRef({ kind: 'warmup', plannedKg: 40, earlier: [] }), 'warmup')).toEqual({ suspect: true, suggest: 40 })
    expect(weightPlausibility(20, 80, 'warmup').suspect).toBe(false)
    // no planned warm-up weight: the first working set's plan
    expect(plausibilityRef({ kind: 'warmup', plannedKg: null, earlier: [], firstWorkingPlannedKg: 60 })).toBe(60)
  })

  it('drop 80 → 35 fine; 80 → 350 suspect; 80 → 3.5 suspect', () => {
    const ref = plausibilityRef({ kind: 'drop', plannedKg: null, earlier: [logged('normal', 80)] })
    expect(ref).toBe(80)
    expect(weightPlausibility(35, ref, 'drop').suspect).toBe(false)
    expect(weightPlausibility(350, ref, 'drop').suspect).toBe(true)
    expect(weightPlausibility(3.5, ref, 'drop').suspect).toBe(true)
    expect(weightPlausibility(80, ref, 'drop').suspect).toBe(true) // a drop is lighter
  })

  it('the reference skips warm-up and drop sets', () => {
    // normal: the newest earlier LOGGED normal / failure set, past drops and warm-ups
    expect(plausibilityRef({ kind: 'normal', plannedKg: 90, earlier: [logged('warmup', 40), logged('normal', 70), logged('drop', 50), logged('warmup', 30)] })).toBe(70)
    expect(plausibilityRef({ kind: 'normal', plannedKg: 90, earlier: [logged('failure', 75)] })).toBe(75)
    // an open (not logged) set is no reference: the plan
    expect(plausibilityRef({ kind: 'normal', plannedKg: 90, earlier: [open('normal', 70)] })).toBe(90)
    // then last session's top working set, then none
    expect(plausibilityRef({ kind: 'normal', plannedKg: null, earlier: [], lastTopKg: 85 })).toBe(85)
    expect(plausibilityRef({ kind: 'normal', plannedKg: null, earlier: [] })).toBeNull()
    // a drop drops from the newest non-drop set, not from an earlier drop
    expect(plausibilityRef({ kind: 'drop', plannedKg: null, earlier: [logged('normal', 80), logged('drop', 60)] })).toBe(80)
    expect(plausibilityRef({ kind: 'drop', plannedKg: null, earlier: [] })).toBeNull()
  })
})

describe('suggestWeight', () => {
  it('takes the decimal slip closest to the reference within 25 %, else the reference', () => {
    expect(suggestWeight(725, 70)).toBe(72.5)
    expect(suggestWeight(8, 80)).toBe(80) // × 10
    expect(suggestWeight(8000, 80)).toBe(80) // / 100
    expect(suggestWeight(300, 70)).toBe(70) // 30, 3000, 3: none near 70
  })
})

describe('repsPlausibility', () => {
  it('52 reps vs 8–12 → suspect; 15 vs 8–12 → fine', () => {
    expect(repsPlausibility(52, 12)).toEqual({ suspect: true, suggest: 12 })
    expect(repsPlausibility(15, 12)).toEqual({ suspect: false, suggest: null })
    expect(repsPlausibility(25, 12).suspect).toBe(true) // over twice the top and 13 more
    expect(repsPlausibility(7, 3).suspect).toBe(false) // over twice, but only 4 more
    expect(repsPlausibility(99, null).suspect).toBe(false)
  })
})
