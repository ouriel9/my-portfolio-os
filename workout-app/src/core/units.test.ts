import { describe, expect, it } from 'vitest'
import {
  decimalMark,
  formatPlain,
  formatWeightPlain,
  localizeDecimal,
  setNumberLocale,
  thousandsMark,
  healIncrementKg,
  formatNumber,
  formatWeight,
  parseDecimal,
  toDisplay,
  fromDisplay,
  fromDisplayClean,
  stepFor,
  snapLoadKg,
  snapTo,
  snapForeignLoadKg,
  LB_INCREMENTS_KG,
} from './units'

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
  it('stores the lb increment choices as kg values that step by what they say', () => {
    expect(LB_INCREMENTS_KG.map((kg) => stepFor('lb', kg))).toEqual([2.5, 5, 10])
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
  it('snaps loads entered in the other unit down to a loadable step', () => {
    expect(toDisplay(snapForeignLoadKg(70, 'lb'), 'lb')).toBeCloseTo(152.5, 4)
    expect(toDisplay(snapForeignLoadKg(65, 'lb'), 'lb')).toBeCloseTo(142.5, 4)
    expect(toDisplay(snapForeignLoadKg(45, 'lb'), 'lb')).toBeCloseTo(97.5, 4)
    expect(snapForeignLoadKg(fromDisplay(135, 'lb'), 'kg')).toBe(60)
    expect(snapForeignLoadKg(Number(fromDisplay(135, 'lb').toFixed(4)), 'kg')).toBe(60)
    // Assistance: down = more assistance (easier), never less.
    expect(toDisplay(snapForeignLoadKg(-20, 'lb'), 'lb')).toBeCloseTo(-45, 4)
  })
  it('never turns a same-weight plan into a heavier weight', () => {
    for (let kg = 1; kg <= 200; kg += 0.5) expect(snapForeignLoadKg(kg, 'lb')).toBeLessThanOrEqual(kg + 1e-9)
  })
  it('leaves loads entered in the display unit alone, odd ones included', () => {
    expect(snapForeignLoadKg(6.8, 'kg')).toBe(6.8)
    expect(snapForeignLoadKg(61.25, 'kg')).toBe(61.25)
    // lb entries as older keypad versions stored them (kg to 4 decimals) and as imports store them (6).
    for (let lb = 1; lb <= 400; lb += 0.5) {
      const k4 = Number(fromDisplay(lb, 'lb').toFixed(4))
      const k6 = Number(fromDisplay(lb, 'lb').toFixed(6))
      expect(snapForeignLoadKg(k4, 'lb')).toBe(k4)
      expect(snapForeignLoadKg(k6, 'lb')).toBe(k6)
    }
  })
  it('leaves every typed lb load alone, whichever screen stored it', () => {
    // Each writer's formula for a typed load. The history set editor used to round to 3 decimals:
    // 11 lb → 4.99 kg read back as 11.001 lb, taken for a kg entry and offered as 10 lb.
    const writers: Record<string, (lb: number) => number> = {
      // Workout keypad (PadDock): fromDisplayClean, negative for assistance.
      keypad: (lb) => fromDisplayClean(lb, 'lb'),
      keypadAssisted: (lb) => fromDisplayClean(lb, 'lb') * -1 || 0,
      // History set editor (SetEditorSheet): the magnitude, then the bodyweight sign.
      setEditor: (lb) => fromDisplayClean(lb, 'lb'),
      setEditorAssisted: (lb) => -fromDisplayClean(lb, 'lb'),
      // Program slot target (SlotSheet).
      slotTarget: (lb) => fromDisplayClean(lb, 'lb'),
    }
    for (const [writer, store] of Object.entries(writers))
      for (let lb = 1; lb <= 400; lb += 0.5) {
        const kg = store(lb)
        expect(snapForeignLoadKg(kg, 'lb'), `${writer}: ${lb} lb`).toBe(kg)
        expect(toDisplay(kg, 'lb'), `${writer}: ${lb} lb`).toBeCloseTo(kg < 0 ? -lb : lb, 4)
      }
  })
})

describe('healIncrementKg: lb steps older builds stored as exact kg', () => {
  it('maps 2.5 / 5 / 10 lb stored as exact kg to today\'s codes, in either unit', () => {
    expect(healIncrementKg(fromDisplay(2.5, 'lb'))).toBe(1)
    expect(healIncrementKg(Number(fromDisplay(2.5, 'lb').toFixed(3)))).toBe(1)
    expect(healIncrementKg(fromDisplay(5, 'lb'))).toBe(2.5)
    expect(healIncrementKg(fromDisplay(10, 'lb'))).toBe(5)
    expect(stepFor('lb', healIncrementKg(fromDisplay(2.5, 'lb')))).toBe(2.5)
    expect(stepFor('kg', healIncrementKg(fromDisplay(2.5, 'lb')))).toBe(1)
    expect(stepFor('lb', healIncrementKg(fromDisplay(10, 'lb')))).toBe(10)
  })
  it('leaves every increment the app stores today alone', () => {
    for (const v of [0.5, 1, 1.25, 2, 2.5, 5, 10]) expect(healIncrementKg(v)).toBe(v)
  })
})

describe('number marks of the UI language (D74)', () => {
  it('French writes a decimal comma; Hebrew and English a point', () => {
    expect(formatNumber(82.5, 2, 'fr')).toBe('82,5')
    expect(formatNumber(82.5, 2, 'he')).toBe('82.5')
    expect(formatNumber(82.5, 2, 'en')).toBe('82.5')
    expect(formatWeight(1.25, 'kg', 'fr')).toBe('1,25')
    expect(formatNumber(80, 2, 'fr')).toBe('80')
  })
  it('an input value stays "." in every language, and a typed comma still parses', () => {
    setNumberLocale('fr')
    try {
      expect(formatPlain(82.5)).toBe('82.5')
      expect(formatWeightPlain(82.5, 'kg')).toBe('82.5')
      expect(formatNumber(82.5)).toBe('82,5')
      expect(localizeDecimal('0.5×')).toBe('0,5×')
      expect(parseDecimal('82,5')).toBe(82.5)
      expect(thousandsMark()).toBe('\u202f')
      expect(decimalMark()).toBe(',')
    } finally {
      setNumberLocale('he')
    }
    expect(thousandsMark()).toBe(',')
  })
})
