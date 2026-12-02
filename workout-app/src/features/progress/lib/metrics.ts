/**
 * Chart metrics for one exercise: which metrics apply, the value of each series point,
 * chart PR flags (running maximum) and time ranges.
 */
import type { LoadTraits, SeriesPoint } from '@/core/stats'

export type MetricId = 'e1rm' | 'max' | 'volume' | 'bestSet' | 'reps'
/** load = kg (converted to the user's unit), volume = kg·reps, count = reps. */
export type MetricKind = 'load' | 'volume' | 'count'

export const METRIC_KIND: Record<MetricId, MetricKind> = {
  e1rm: 'load',
  max: 'load',
  volume: 'volume',
  bestSet: 'volume',
  reps: 'count',
}

export function metricValue(p: SeriesPoint, m: MetricId): number | null {
  switch (m) {
    case 'e1rm':
      return p.e1rm
    case 'max':
      return p.maxKg
    case 'volume':
      return p.volume > 0 ? p.volume : null
    case 'bestSet':
      return p.bestSetVolume > 0 ? p.bestSetVolume : null
    case 'reps':
      return p.maxReps > 0 ? p.maxReps : null
  }
}

export interface MetricPoint {
  sessionId: string
  at: number
  value: number
  /** Beat every earlier value of this metric (never the first session, never a low-confidence estimate). */
  pr: boolean
  lowConfidence: boolean
  point: SeriesPoint
}

/** Points with a value for `m`, oldest → newest, with chart PR flags from the full history. */
export function metricSeries(series: SeriesPoint[], m: MetricId): MetricPoint[] {
  const out: MetricPoint[] = []
  let best = -Infinity
  for (const p of series) {
    const v = metricValue(p, m)
    if (v == null || !Number.isFinite(v)) continue
    const low = m === 'e1rm' && p.e1rmLowConfidence
    const pr = out.length > 0 && !low && v > best + 1e-6
    out.push({ sessionId: p.sessionId, at: p.at, value: v, pr, lowConfidence: low, point: p })
    if (v > best) best = v
  }
  return out
}

/**
 * Metrics offered for an exercise, in segment order. Bodyweight exercises lead with reps
 * and added load; e1RM and volume need a logged bodyweight for them.
 * `bestSet` is a sub-option of volume (not a segment of its own).
 */
export function availableMetrics(traits: LoadTraits, hasBodyweight: boolean): MetricId[] {
  if (traits.bodyweight) return hasBodyweight ? ['reps', 'max', 'e1rm', 'volume'] : ['reps', 'max']
  return ['e1rm', 'max', 'volume', 'reps']
}

export const defaultMetric = (traits: LoadTraits): MetricId => (traits.bodyweight ? 'reps' : 'e1rm')

export type RangeId = '1m' | '3m' | '1y' | 'all'
export const RANGES: RangeId[] = ['1m', '3m', '1y', 'all']

/** Start of a range ending now (local calendar months), or null for all time. */
export function rangeStart(range: RangeId, now = Date.now()): number | null {
  if (range === 'all') return null
  const d = new Date(now)
  d.setHours(0, 0, 0, 0)
  d.setMonth(d.getMonth() - (range === '1m' ? 1 : range === '3m' ? 3 : 12))
  return d.getTime()
}

export function inRange<T extends { at: number }>(points: T[], range: RangeId, now = Date.now()): T[] {
  const start = rangeStart(range, now)
  return start == null ? points : points.filter((p) => p.at >= start)
}
