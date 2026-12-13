import { describe, expect, it } from 'vitest'
import { loadRepsText, repRangeText, schemeText, setText } from './setText'

const w = (kg: number) => String(kg)

describe('setText: one way to write a set, weight first', () => {
  it('weighted sets: "80 × 9"', () => {
    expect(loadRepsText(80, 9, w)).toBe('80 × 9')
    expect(setText({ weightKg: 62.5, reps: 8 }, w)).toBe('62.5 × 8')
  })

  it('bodyweight: added load signed, assistance with a true minus, the reps alone without load', () => {
    expect(loadRepsText(10, 6, w, true)).toBe('+10 × 6')
    expect(loadRepsText(-20, 5, w, true)).toBe('−20 × 5')
    expect(loadRepsText(0, 12, w, true)).toBe('12')
    expect(loadRepsText(null, 12, w, true)).toBe('12')
  })

  it('missing reps read as a dash, never "undefined"', () => {
    expect(loadRepsText(80, null, w)).toBe('80 × –')
  })

  it('uses the unit formatter for the weight', () => {
    expect(loadRepsText(100, 5, (kg) => (kg * 2.2046).toFixed(0))).toBe('220 × 5')
  })
})

describe('schemeText: reps first, then the sets', () => {
  it('"10–15 × 4" and a single rep count', () => {
    expect(schemeText(4, 10, 15)).toBe('10–15 × 4')
    expect(schemeText(3, 8, 8)).toBe('8 × 3')
    expect(repRangeText(6, 10)).toBe('6–10')
  })
})
