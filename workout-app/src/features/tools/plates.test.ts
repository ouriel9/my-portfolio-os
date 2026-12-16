import { describe, expect, it } from 'vitest'
import { lbToKg, setNumberLocale } from '@/core/units'
import {
  barChoices,
  calcPlates,
  defaultSetupKg,
  groupPlates,
  labelWidth,
  layoutBar,
  luminance,
  percentTable,
  plateChoices,
  plateDims,
  plateLook,
  repsTable,
  resolvePlateSetup,
  setupToKg,
  warmupPlan,
} from './plates'

const KG = resolvePlateSetup('kg', 20, [25, 20, 15, 10, 5, 2.5, 1.25])
const LB = resolvePlateSetup('lb', lbToKg(45), [45, 35, 25, 10, 5, 2.5].map(lbToKg))

describe('resolvePlateSetup', () => {
  it('reads kg settings in kg', () => {
    expect(KG).toEqual({ units: 'kg', bar: 20, plates: [25, 20, 15, 10, 5, 2.5, 1.25], step: 2.5 })
  })

  it('round-trips lb plates stored as kg', () => {
    expect(LB.bar).toBe(45)
    expect(LB.plates).toEqual([45, 35, 25, 10, 5, 2.5])
    expect(LB.step).toBe(5)
  })

  it('falls back to the unit standard set when the stored plates belong to the other unit', () => {
    const s = resolvePlateSetup('lb', 20, [25, 20, 15, 10, 5, 2.5, 1.25])
    expect(s.bar).toBe(45)
    expect(s.plates).toEqual([45, 35, 25, 10, 5, 2.5])
    const k = resolvePlateSetup('kg', lbToKg(45), [45, 35].map(lbToKg))
    expect(k.bar).toBe(20)
    expect(k.plates[0]).toBe(25)
  })

  it('sorts, de-duplicates and keeps fractional plates', () => {
    const s = resolvePlateSetup('kg', 15, [0.5, 10, 25, 10])
    expect(s.plates).toEqual([25, 10, 0.5])
    expect(s.bar).toBe(15)
    expect(s.step).toBe(1)
  })

  it('accepts an empty bar (plate-loaded machines) and rejects nonsense bars', () => {
    expect(resolvePlateSetup('kg', 0, [20]).bar).toBe(0)
    expect(resolvePlateSetup('kg', -3, [20]).bar).toBe(20)
    expect(resolvePlateSetup('kg', null, null).plates).toEqual([25, 20, 15, 10, 5, 2.5, 1.25])
  })

  it('setupToKg / defaultSetupKg invert resolvePlateSetup', () => {
    const { barKg, platesKg } = setupToKg('lb', 35, [45, 10, 2.5])
    expect(resolvePlateSetup('lb', barKg, platesKg)).toMatchObject({ bar: 35, plates: [45, 10, 2.5] })
    const d = defaultSetupKg('lb')
    expect(resolvePlateSetup('lb', d.barKg, d.platesKg)).toMatchObject({ bar: 45, plates: [45, 35, 25, 10, 5, 2.5] })
    expect(defaultSetupKg('kg')).toEqual({ barKg: 20, platesKg: [25, 20, 15, 10, 5, 2.5, 1.25] })
  })

  it('offers unit-specific choices', () => {
    expect(barChoices('kg')).toEqual([20, 15, 10])
    expect(barChoices('lb')).toEqual([45, 35])
    expect(plateChoices('kg').fractional).toEqual([0.5])
    expect(plateChoices('lb').standard).toContain(45)
  })
})

describe('plate look', () => {
  it('uses IWF colours and readable ink', () => {
    expect(plateLook(25, 'kg')).toMatchObject({ color: '#D32F2F', ink: 'light', outline: false })
    expect(plateLook(15, 'kg')).toMatchObject({ ink: 'dark' })
    expect(plateLook(45, 'lb').color).toBe('#1565C0')
  })

  it('outlines white plates', () => {
    expect(plateLook(5, 'kg').outline).toBe(true)
    expect(plateLook(0.5, 'kg').outline).toBe(true)
    expect(plateLook(10, 'lb').outline).toBe(true)
    expect(plateLook(20, 'kg').outline).toBe(false)
  })

  it('computes WCAG luminance', () => {
    expect(luminance('#000000')).toBe(0)
    expect(luminance('#FFFFFF')).toBeCloseTo(1)
  })
})

describe('layoutBar', () => {
  it('puts the heaviest plate innermost and plates edge to edge from the collar', () => {
    const l = layoutBar([2.5, 25, 10], 'kg')
    expect(l.plates.map((p) => p.weight)).toEqual([25, 10, 2.5])
    expect(l.plates[0].x).toBeCloseTo(l.collar.x + l.collar.w + 1)
    for (let i = 1; i < l.plates.length; i++) {
      const prev = l.plates[i - 1]
      expect(l.plates[i].x).toBeCloseTo(prev.x + prev.w + 2)
    }
  })

  it('scales height with diameter and width with thickness', () => {
    const l = layoutBar([25, 15, 10, 5, 1.25], 'kg')
    for (const p of l.plates) {
      const [d, t] = plateDims(p.weight, 'kg')
      expect(p.h).toBeCloseTo(d * l.scaleY)
      expect(p.w).toBeCloseTo(t * l.scaleX)
    }
    const [big, , , , small] = l.plates
    expect(big.h).toBeCloseTo(l.height) // a 450 mm plate fills the height
    expect(big.h / small.h).toBeCloseTo(450 / 160)
  })

  it('finds a fractional plate in French too: the table keys are never the screen text "2,5"', () => {
    const look = plateLook(2.5, 'kg')
    setNumberLocale('fr')
    try {
      expect(plateDims(2.5, 'kg')).toEqual([190, 16])
      expect(plateDims(1.25, 'lb')).toEqual([130, 11])
      expect(plateDims(1.3, 'kg')).toEqual([160, 13])
      expect(plateLook(2.5, 'kg')).toEqual(look)
      expect(() => layoutBar([20, 1.25, 0.75], 'kg')).not.toThrow()
    } finally {
      setNumberLocale('en')
    }
  })

  it('centres every plate on the bar axis', () => {
    const l = layoutBar([20, 5], 'kg')
    for (const p of l.plates) expect(p.y + p.h / 2).toBeCloseTo(l.height / 2)
    expect(l.sleeve.y + l.sleeve.h / 2).toBeCloseTo(l.height / 2)
  })

  it('shrinks the thickness scale so a heavy load still fits the width', () => {
    const light = layoutBar([25], 'kg', { width: 328 })
    const heavy = layoutBar(Array(12).fill(25), 'kg', { width: 328 })
    expect(heavy.scaleX).toBeLessThan(light.scaleX)
    const last = heavy.plates[heavy.plates.length - 1]
    expect(last.x + last.w).toBeLessThanOrEqual(328)
  })

  it('labels wide plates horizontally, thin ones rotated', () => {
    const l = layoutBar([25, 0.5], 'kg')
    expect(l.plates[0].labelMode).toBe('h')
    expect(l.plates[0].label).toBe('25')
    expect(l.plates[1].labelMode).toBe('v')
    expect(l.plates[1].label).toBe('0.5')
    expect(labelWidth('1.25')).toBeGreaterThan(labelWidth('25'))
  })

  it('draws an empty bar', () => {
    const l = layoutBar([], 'kg')
    expect(l.plates).toEqual([])
    expect(l.sleeve.x + l.sleeve.w).toBe(l.width)
  })
})

describe('groupPlates', () => {
  it('groups per size, heaviest first', () => {
    expect(groupPlates([10, 25, 25, 2.5])).toEqual([
      { weight: 25, count: 2 },
      { weight: 10, count: 1 },
      { weight: 2.5, count: 1 },
    ])
    expect(groupPlates([])).toEqual([])
  })
})

describe('calcPlates', () => {
  it('handles exact loads', () => {
    const c = calcPlates(100, KG)
    expect(c.status).toBe('exact')
    expect(c.result!.perSide).toEqual([25, 15])
    expect(c.perSideTotal).toBe(40)
  })

  it('reports the nearest loads when not exact', () => {
    const c = calcPlates(101, KG)
    expect(c.status).toBe('nearest')
    expect(c.result!.under).toBe(100)
    expect(c.result!.over).toBe(102.5)
  })

  it('handles the bar alone, below the bar and no target', () => {
    expect(calcPlates(20, KG).status).toBe('bar-only')
    expect(calcPlates(15, KG).status).toBe('below-bar')
    expect(calcPlates(null, KG).status).toBe('empty')
    expect(calcPlates(0, KG).status).toBe('empty')
  })

  it('loads a 45 lb bar in lb', () => {
    const c = calcPlates(225, LB)
    expect(c.status).toBe('exact')
    expect(c.result!.perSide).toEqual([45, 45])
  })
})

describe('warmupPlan', () => {
  it('ramps to a barbell working weight with plates per step', () => {
    const steps = warmupPlan(100, 5, 'barbell', KG)
    expect(steps[0]).toMatchObject({ kind: 'bar', load: 20, reps: 10 })
    expect(steps[0].plates!.perSide).toEqual([])
    expect(steps.at(-1)).toMatchObject({ kind: 'working', load: 100, reps: 5 })
    expect(steps.at(-1)!.plates!.perSide).toEqual([25, 15])
    for (const s of steps.slice(0, -1)) {
      expect(s.load).toBeLessThan(100)
      expect(s.plates!.remainder).toBe(0)
    }
    const loads = steps.map((s) => s.load)
    expect([...loads].sort((a, b) => a - b)).toEqual(loads)
  })

  it('works in lb with a 45 lb bar and 5 lb steps', () => {
    const steps = warmupPlan(225, 5, 'barbell', LB)
    expect(steps[0]).toMatchObject({ kind: 'bar', load: 45 })
    for (const s of steps) expect(s.load % 5).toBe(0)
    expect(steps.at(-1)!.plates!.perSide).toEqual([45, 45])
  })

  it('skips the bar and plates for other equipment', () => {
    const steps = warmupPlan(40, 10, 'other', KG)
    expect(steps.every((s) => s.plates === null)).toBe(true)
    expect(steps.some((s) => s.kind === 'bar')).toBe(false)
    expect(steps.at(-1)!.kind).toBe('working')
  })

  it('returns only the working set when it is the bar or lighter', () => {
    expect(warmupPlan(20, 5, 'barbell', KG).map((s) => s.kind)).toEqual(['working'])
    expect(warmupPlan(0, 5, 'barbell', KG)).toEqual([])
  })
})

describe('1RM tables', () => {
  it('percent table runs 100 → 50 in 5 % steps, loads rounded to the step', () => {
    const rows = percentTable(100, 2.5)
    expect(rows.map((r) => r.pct)).toEqual([100, 95, 90, 85, 80, 75, 70, 65, 60, 55, 50])
    expect(rows[0]).toEqual({ pct: 100, load: 100, reps: 1 })
    expect(rows.find((r) => r.pct === 80)!.load).toBe(80)
    for (const r of rows) expect((r.load / 2.5) % 1).toBe(0)
    expect(rows.at(-1)!.reps).toBeNull() // 50 % is past the reliable range
    const reps = rows.map((r) => r.reps ?? 99)
    expect([...reps].sort((a, b) => a - b)).toEqual(reps)
  })

  it('reps table goes down as reps go up', () => {
    const rows = repsTable(140, 2.5)
    expect(rows).toHaveLength(12)
    expect(rows[0]).toEqual({ reps: 1, load: 140 })
    for (let i = 1; i < rows.length; i++) expect(rows[i].load).toBeLessThanOrEqual(rows[i - 1].load)
  })

  it('returns nothing without a 1RM', () => {
    expect(percentTable(0, 2.5)).toEqual([])
    expect(repsTable(Number.NaN, 2.5)).toEqual([])
  })
})
