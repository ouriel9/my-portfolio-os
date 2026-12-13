import { describe, expect, it } from 'vitest'
import { downsample, lttbIndices } from './lttb'
import { linearScale, nearestIndex, niceStep, niceTicks, timeTicks, valueDomain } from './scale'

describe('linearScale', () => {
  it('maps and inverts', () => {
    const s = linearScale([0, 100], [10, 210])
    expect(s(0)).toBe(10)
    expect(s(50)).toBe(110)
    expect(s.invert(110)).toBe(50)
  })
  it('handles an inverted range (y axis grows upwards)', () => {
    const s = linearScale([60, 100], [200, 0])
    expect(s(60)).toBe(200)
    expect(s(100)).toBe(0)
    expect(s(80)).toBe(100)
  })
  it('maps a zero-width domain to the middle', () => {
    expect(linearScale([5, 5], [0, 100])(5)).toBe(50)
  })
})

describe('niceStep / niceTicks', () => {
  it('uses 1/2/2.5/5 × 10^k steps', () => {
    expect(niceStep(0.9)).toBe(1)
    expect(niceStep(1.7)).toBe(2)
    expect(niceStep(2.2)).toBe(2.5)
    expect(niceStep(3)).toBe(5)
    expect(niceStep(7)).toBe(10)
    expect(niceStep(23)).toBe(25)
    expect(niceStep(1200)).toBe(2000)
  })
  it('integer axes never use fractional steps', () => {
    expect(niceStep(2.2, true)).toBe(5)
    expect(niceStep(0.3, true)).toBe(1)
  })
  it('rounds the domain out to tick boundaries', () => {
    const t = niceTicks(61.3, 97.8, 4)
    expect(t.domain).toEqual([60, 100])
    expect(t.ticks).toEqual([60, 70, 80, 90, 100])
  })
  it('avoids float drift on fractional steps', () => {
    const t = niceTicks(0, 1, 4)
    expect(t.ticks).toEqual([0, 0.25, 0.5, 0.75, 1])
  })
  it('expands a flat range', () => {
    const t = niceTicks(80, 80, 4)
    expect(t.domain[0]).toBeLessThan(80)
    expect(t.domain[1]).toBeGreaterThan(80)
  })
})

describe('valueDomain', () => {
  it('zooms in on a narrow band far from zero and reports it', () => {
    const d = valueDomain([92, 95, 101, 104])
    expect(d.includesZero).toBe(false)
    expect(d.domain[0]).toBeGreaterThan(0)
    expect(d.domain[0]).toBeLessThanOrEqual(92)
    expect(d.domain[1]).toBeGreaterThanOrEqual(104)
  })
  it('includes zero for data that reaches most of the way down', () => {
    const d = valueDomain([3, 8, 12], { integer: true })
    expect(d.includesZero).toBe(true)
    expect(d.domain[0]).toBe(0)
  })
  it('crosses zero for negative (assisted) loads', () => {
    const d = valueDomain([-20, -15, -10])
    expect(d.domain[0]).toBeLessThanOrEqual(-20)
    expect(d.domain[1]).toBeGreaterThanOrEqual(0)
    expect(d.includesZero).toBe(true)
  })
  it('never pads a positive series below zero', () => {
    expect(valueDomain([1, 1.1]).domain[0]).toBeGreaterThanOrEqual(0)
  })
  it('a minimum span keeps a small change small (+0.8 kg is not the full plot height)', () => {
    const tight = valueDomain([80, 80.8])
    expect(tight.domain[1] - tight.domain[0]).toBeLessThan(2)
    const d = valueDomain([80, 80.8], { minSpan: 5 })
    expect(d.domain[1] - d.domain[0]).toBeGreaterThanOrEqual(5)
    expect(d.domain[0]).toBeLessThanOrEqual(80)
    expect(d.domain[1]).toBeGreaterThanOrEqual(80.8)
    // Ticks on whole or half units (here plate-friendly 2.5 kg steps), never quarter kilos.
    expect(d.ticks.every((t) => Number.isInteger(t * 2))).toBe(true)
    expect(d.includesZero).toBe(false)
    // Wide data is left alone.
    expect(valueDomain([60, 100], { minSpan: 5 }).domain).toEqual(valueDomain([60, 100]).domain)
  })
})

describe('timeTicks', () => {
  const day = (y: number, m: number, d: number) => new Date(y, m - 1, d).getTime()
  it('uses month starts for a 3-month window', () => {
    const ticks = timeTicks(day(2026, 9, 2), day(2026, 12, 2), 4)
    expect(ticks.map((t) => new Date(t.t).getDate())).toEqual([1, 1, 1])
    expect(ticks.every((t) => t.unit === 'month')).toBe(true)
    expect(ticks.length).toBeLessThanOrEqual(4)
  })
  it('uses week starts (Sunday) for a month', () => {
    const ticks = timeTicks(day(2026, 11, 2), day(2026, 12, 2), 5, 0)
    expect(ticks[0].unit).toBe('week')
    expect(ticks.every((t) => new Date(t.t).getDay() === 0)).toBe(true)
  })
  it('respects Monday-first weeks', () => {
    const ticks = timeTicks(day(2026, 11, 2), day(2026, 12, 2), 5, 1)
    expect(ticks.every((t) => new Date(t.t).getDay() === 1)).toBe(true)
  })
  it('uses years for multi-year spans', () => {
    const ticks = timeTicks(day(2021, 3, 1), day(2026, 12, 1), 4)
    expect(ticks.every((t) => t.unit === 'year')).toBe(true)
    expect(ticks.length).toBeLessThanOrEqual(4)
    expect(ticks.length).toBeGreaterThan(0)
  })
  it('never returns more than maxTicks', () => {
    for (const span of [3, 20, 60, 200, 800, 3000]) {
      const t0 = day(2024, 1, 15)
      const ticks = timeTicks(t0, t0 + span * 864e5, 4)
      expect(ticks.length).toBeLessThanOrEqual(4)
    }
  })
})

describe('nearestIndex', () => {
  const xs = [0, 10, 20, 40]
  it('finds the nearest by binary search', () => {
    expect(nearestIndex(xs, -5)).toBe(0)
    expect(nearestIndex(xs, 4)).toBe(0)
    expect(nearestIndex(xs, 6)).toBe(1)
    expect(nearestIndex(xs, 29)).toBe(2)
    expect(nearestIndex(xs, 31)).toBe(3)
    expect(nearestIndex(xs, 99)).toBe(3)
    expect(nearestIndex([], 3)).toBe(-1)
  })
})

describe('LTTB', () => {
  const series = Array.from({ length: 1000 }, (_, i) => ({ x: i, y: Math.sin(i / 40) * 10 + (i === 517 ? 80 : 0) }))
  it('returns everything below the threshold', () => {
    expect(lttbIndices(series.slice(0, 50), 200)).toHaveLength(50)
  })
  it('returns exactly `threshold` points, keeping the ends', () => {
    const idx = lttbIndices(series, 200)
    expect(idx).toHaveLength(200)
    expect(idx[0]).toBe(0)
    expect(idx[idx.length - 1]).toBe(999)
    expect([...idx].sort((a, b) => a - b)).toEqual(idx)
  })
  it('keeps a spike', () => {
    expect(lttbIndices(series, 100)).toContain(517)
  })
  it('downsample keeps forced points (PRs)', () => {
    const out = downsample(series, 50, (_, i) => i === 3 || i === 998)
    expect(out.map((p) => p.x)).toContain(3)
    expect(out.map((p) => p.x)).toContain(998)
    expect(out.length).toBeLessThanOrEqual(52)
  })
})
