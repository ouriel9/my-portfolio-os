import { describe, expect, it } from 'vitest'
import { formatNumber, formatWeight, parseDecimal, toDisplay, fromDisplay, stepFor } from './units'

describe('units', () => {
  it('formatNumber keeps integer zeros and strips decimal zeros', () => {
    expect(formatNumber(280, 0)).toBe('280')
    expect(formatNumber(10, 0)).toBe('10')
    expect(formatNumber(82.5)).toBe('82.5')
    expect(formatNumber(80)).toBe('80')
    expect(formatNumber(1.25)).toBe('1.25')
    expect(formatNumber(100.0, 1)).toBe('100')
  })
  it('formats weights in kg and lb', () => {
    expect(formatWeight(100, 'kg')).toBe('100')
    expect(formatWeight(20, 'lb')).toBe('44.1')
    expect(formatWeight(null, 'kg')).toBe('–')
  })
  it('parses comma and point decimals', () => {
    expect(parseDecimal('62,5')).toBe(62.5)
    expect(parseDecimal(' 80 ')).toBe(80)
    expect(parseDecimal('')).toBeNull()
    expect(parseDecimal('abc')).toBeNull()
  })
  it('round-trips display units', () => {
    expect(fromDisplay(toDisplay(60, 'lb'), 'lb')).toBeCloseTo(60, 9)
    expect(stepFor('kg', 2.5)).toBe(2.5)
    expect(stepFor('lb', 2.5)).toBe(5)
  })
})
