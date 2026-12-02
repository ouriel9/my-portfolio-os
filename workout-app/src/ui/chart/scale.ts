/**
 * Chart maths, hand-written (no d3-scale): linear scales, "nice" value ticks and
 * calendar-aligned time ticks. Pure and unit-tested (scale.test.ts).
 */

export interface LinearScale {
  (value: number): number
  invert(px: number): number
  domain: [number, number]
  range: [number, number]
}

/** Maps [d0, d1] → [r0, r1]. A zero-width domain maps everything to the middle of the range. */
export function linearScale(domain: [number, number], range: [number, number]): LinearScale {
  const [d0, d1] = domain
  const [r0, r1] = range
  const span = d1 - d0
  const f = ((v: number) => (span === 0 ? (r0 + r1) / 2 : r0 + ((v - d0) / span) * (r1 - r0))) as LinearScale
  f.invert = (px: number) => (r1 === r0 ? d0 : d0 + ((px - r0) / (r1 - r0)) * span)
  f.domain = domain
  f.range = range
  return f
}

/** Steps a value axis may use: 1, 2, 2.5, 5 × 10^k (2.5 suits kg plates). Integer axes skip 2.5. */
export function niceStep(rawStep: number, integer = false): number {
  if (!(rawStep > 0) || !Number.isFinite(rawStep)) return 1
  const mags = Math.pow(10, Math.floor(Math.log10(rawStep)))
  const steps = integer ? [1, 2, 5, 10] : [1, 2, 2.5, 5, 10]
  for (const s of steps) {
    const step = s * mags
    if (step >= rawStep - 1e-12) return integer ? Math.max(1, Math.round(step)) : step
  }
  return 10 * mags
}

const fix = (v: number) => Number(v.toFixed(10))

export interface NiceTicks {
  domain: [number, number]
  ticks: number[]
  step: number
}

/**
 * Round a value range out to tick boundaries with about `count` intervals.
 *   niceTicks(61.3, 97.8, 4) → domain [60, 100], ticks [60, 70, 80, 90, 100]
 */
export function niceTicks(min: number, max: number, count = 4, opts: { integer?: boolean } = {}): NiceTicks {
  let lo = Math.min(min, max)
  let hi = Math.max(min, max)
  if (!Number.isFinite(lo) || !Number.isFinite(hi)) return { domain: [0, 1], ticks: [0, 1], step: 1 }
  if (hi - lo < 1e-9) {
    const pad = Math.max(Math.abs(lo) * 0.1, opts.integer ? 1 : 0.5)
    lo -= pad
    hi += pad
  }
  const step = niceStep((hi - lo) / Math.max(1, count), opts.integer)
  const d0 = fix(Math.floor(lo / step + 1e-9) * step)
  const d1 = fix(Math.ceil(hi / step - 1e-9) * step)
  const ticks: number[] = []
  for (let v = d0, i = 0; v <= d1 + step / 2 && i < 100; v = fix(v + step), i++) ticks.push(v)
  return { domain: [d0, d1], ticks, step }
}

export interface ValueDomain extends NiceTicks {
  /** False when the axis is zoomed in (min > 0): the chart must say so (design-principles D6). */
  includesZero: boolean
}

/**
 * Y domain for a series. Includes 0 when the data touches or crosses it, or when the
 * data already spans most of the way down to it; otherwise zooms in (and reports it).
 * `minSpan` (in value units) keeps a zoomed axis from blowing a small change up to the
 * full plot height (+0.8 kg on a 79.75–81 axis): the window is widened around the data.
 */
export function valueDomain(
  values: number[],
  opts: { count?: number; integer?: boolean; zero?: 'auto' | 'always'; minSpan?: number } = {},
): ValueDomain {
  const finite = values.filter((v) => Number.isFinite(v))
  if (!finite.length) return { ...niceTicks(0, 1, opts.count ?? 4, opts), includesZero: true }
  let lo = Math.min(...finite)
  let hi = Math.max(...finite)
  const wantZero = opts.zero === 'always' || lo <= 0 || lo < hi * 0.35
  if (wantZero) {
    lo = Math.min(0, lo)
    hi = Math.max(0, hi)
    const span = hi - lo || Math.max(1, Math.abs(hi))
    if (hi > 0) hi += span * 0.06
    if (lo < 0) lo -= span * 0.06
  } else {
    const span = hi - lo || Math.abs(hi) * 0.1 || 1
    lo = Math.max(0, lo - span * 0.12)
    hi += span * 0.12
    const min = opts.minSpan ?? 0
    if (hi - lo < min) {
      const mid = (lo + hi) / 2
      lo = Math.max(0, mid - min / 2)
      hi = lo + min
    }
  }
  const t = niceTicks(lo, hi, opts.count ?? 4, opts)
  return { ...t, includesZero: t.domain[0] <= 0 && t.domain[1] >= 0 }
}

/* ───────────────────────── Time ticks ───────────────────────── */

export type TimeTickUnit = 'day' | 'week' | 'month' | 'year'

export interface TimeTick {
  t: number
  unit: TimeTickUnit
}

interface Interval {
  unit: TimeTickUnit
  every: number
}

const INTERVALS: Interval[] = [
  { unit: 'day', every: 1 },
  { unit: 'day', every: 2 },
  { unit: 'week', every: 1 },
  { unit: 'week', every: 2 },
  { unit: 'month', every: 1 },
  { unit: 'month', every: 2 },
  { unit: 'month', every: 3 },
  { unit: 'month', every: 6 },
  { unit: 'year', every: 1 },
  { unit: 'year', every: 2 },
  { unit: 'year', every: 5 },
]

function floorTo(t: number, iv: Interval, weekStartsOn: 0 | 1): Date {
  const d = new Date(t)
  d.setHours(0, 0, 0, 0)
  if (iv.unit === 'week') d.setDate(d.getDate() - ((d.getDay() - weekStartsOn + 7) % 7))
  if (iv.unit === 'month') {
    d.setDate(1)
    d.setMonth(d.getMonth() - (d.getMonth() % iv.every))
  }
  if (iv.unit === 'year') {
    d.setMonth(0, 1)
    d.setFullYear(d.getFullYear() - (d.getFullYear() % iv.every))
  }
  return d
}

function step(d: Date, iv: Interval) {
  if (iv.unit === 'day') d.setDate(d.getDate() + iv.every)
  else if (iv.unit === 'week') d.setDate(d.getDate() + 7 * iv.every)
  else if (iv.unit === 'month') d.setMonth(d.getMonth() + iv.every)
  else d.setFullYear(d.getFullYear() + iv.every)
}

function ticksFor(t0: number, t1: number, iv: Interval, weekStartsOn: 0 | 1): TimeTick[] {
  const out: TimeTick[] = []
  const d = floorTo(t0, iv, weekStartsOn)
  // Local-calendar stepping (setDate/setMonth) stays correct across DST changes.
  for (let i = 0; i < 400 && d.getTime() <= t1; i++) {
    if (d.getTime() >= t0) out.push({ t: d.getTime(), unit: iv.unit })
    step(d, iv)
  }
  return out
}

/**
 * Calendar-aligned ticks (local midnight, week start, 1st of month, 1 Jan) for [t0, t1],
 * using the finest interval that yields at most `maxTicks` ticks (and at least one where possible).
 */
export function timeTicks(t0: number, t1: number, maxTicks: number, weekStartsOn: 0 | 1 = 0): TimeTick[] {
  if (!(t1 >= t0) || maxTicks < 1) return []
  let fallback: TimeTick[] = []
  for (const iv of INTERVALS) {
    const ticks = ticksFor(t0, t1, iv, weekStartsOn)
    if (ticks.length <= maxTicks) return ticks.length ? ticks : fallback
    fallback = ticks.slice(0, 1)
  }
  return fallback
}

/** Index of the sorted `xs` entry nearest to `x` (binary search). -1 for an empty array. */
export function nearestIndex(xs: readonly number[], x: number): number {
  const n = xs.length
  if (!n) return -1
  let lo = 0
  let hi = n - 1
  if (x <= xs[0]) return 0
  if (x >= xs[hi]) return hi
  while (hi - lo > 1) {
    const mid = (lo + hi) >> 1
    if (xs[mid] <= x) lo = mid
    else hi = mid
  }
  return x - xs[lo] <= xs[hi] - x ? lo : hi
}
