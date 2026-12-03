import { describe, expect, it } from 'vitest'
import { formatNumber, formatWeight, parseDecimal, toDisplay, fromDisplay, stepFor, snapLoadKg, snapTo, snapForeignLoadKg } from './units'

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

describe('snapLoadKg', () => {
  it('kg users snap to the kg increment', () => {
    expect(snapLoadKg(61.3, 'kg', 2.5)).toBe(62.5)
    expect(snapLoadKg(61.3, 'kg', 2.5, 'floor')).toBe(60)
    expect(snapLoadKg(100 * 0.8, 'kg', 2.5, 'floor')).toBe(80)
    expect(snapLoadKg(61.3, 'kg', 0)).toBe(61.3)
  })
  it('lb users snap to the lb step of that increment', () => {
    const lb = (kg: number) => formatWeight(kg, 'lb')
    expect(lb(snapLoadKg(62.5, 'lb', 2.5))).toBe('140') // 137.8 lb → 140
    expect(lb(snapLoadKg(fromDisplay(135, 'lb') * 0.8, 'lb', 2.5, 'floor'))).toBe('105') // drop set from 135
    expect(lb(snapLoadKg(fromDisplay(137, 'lb'), 'lb', 1))).toBe('137.5')
    expect(lb(snapLoadKg(fromDisplay(137, 'lb'), 'lb', 5, 'ceil'))).toBe('140')
  })
  it('is stable on values already on the grid (no float drift down a step)', () => {
    const k = snapLoadKg(fromDisplay(140, 'lb'), 'lb', 2.5)
    expect(snapLoadKg(k, 'lb', 2.5, 'floor')).toBe(k)
    expect(snapLoadKg(k, 'lb', 2.5, 'ceil')).toBe(k)
    expect(toDisplay(k, 'lb')).toBeCloseTo(140, 4)
    expect(snapTo(139.99999, 5, 'floor')).toBe(140)
  })
})

describe('snapForeignLoadKg', () => {
  it('snaps loads from the other unit to a loadable step', () => {
    expect(toDisplay(snapForeignLoadKg(70, 'lb'), 'lb')).toBeCloseTo(155, 4)
    expect(toDisplay(snapForeignLoadKg(65, 'lb'), 'lb')).toBeCloseTo(142.5, 4)
    expect(toDisplay(snapForeignLoadKg(45, 'lb'), 'lb')).toBeCloseTo(100, 4)
    expect(snapForeignLoadKg(fromDisplay(135, 'lb'), 'kg')).toBe(61.25)
    expect(toDisplay(snapForeignLoadKg(-20, 'lb'), 'lb')).toBeCloseTo(-45, 4)
  })
  it("leaves loads entered in the display unit alone", () => {
    expect(snapForeignLoadKg(6.8, 'kg')).toBe(6.8)
    expect(snapForeignLoadKg(61.25, 'kg')).toBe(61.25)
    const lb = snapLoadKg(fromDisplay(137.5, 'lb'), 'lb', 1)
    expect(snapForeignLoadKg(lb, 'lb')).toBe(lb)
  })
})
