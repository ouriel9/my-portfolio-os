/**
 * Chart metrics for one exercise: which metrics apply, which one a chart opens on, the
 * value of each series point, chart PR flags (running maximum) and time ranges.
 */
import { E1RM_CHART_MAX_REPS, E1RM_HEADLINE_MAX_REPS } from '@/core/lifting'
import { isWorkingSet, LOAD_EPS, setE1RM, type LoadTraits, type SeriesPoint } from '@/core/stats'
import type { WorkoutSet } from '@/core/types'

export type MetricId = 'e1rm' | 'max' | 'volume' | 'bestSet' | 'reps' | 'time'
/** load = kg (converted to the user's unit), volume = kg·reps, count = reps, time = seconds. */
export type MetricKind = 'load' | 'volume' | 'count' | 'time'

export const METRIC_KIND: Record<MetricId, MetricKind> = {
  e1rm: 'load',
  max: 'load',
  volume: 'volume',
  bestSet: 'volume',
  reps: 'count',
  time: 'time',
}

/** A series point plus what core/stats does not track: the longest timed set (plank). */
export interface ProgressPoint extends SeriesPoint {
  /** Longest working set in seconds (timed exercises), 0 when none. */
  maxSec: number
}

/** Adds each session's longest timed set to core's series. */
export function withDurations(series: SeriesPoint[], sets: WorkoutSet[]): ProgressPoint[] {
  const longest = new Map<string, number>()
  for (const s of sets) {
    if (!isWorkingSet(s) || !s.durationSec) continue
    longest.set(s.sessionId, Math.max(longest.get(s.sessionId) ?? 0, s.durationSec))
  }
  return series.map((p) => ({ ...p, maxSec: longest.get(p.sessionId) ?? 0 }))
}

export function metricValue(p: SeriesPoint & { maxSec?: number }, m: MetricId): number | null {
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
    case 'time':
      return p.maxSec ? p.maxSec : null
  }
}

export interface MetricPoint {
  sessionId: string
  at: number
  value: number
  /**
   * Beat every earlier value of this metric (never the first session, never a low-confidence
   * estimate). e1RM follows the PR rule instead of the plotted (RPE-adjusted) value: the
   * session's performed-reps e1RM (≤ 10 reps, `prE1rm`) beats every earlier one, so bodyweight
   * exercises and a first ≤ 10-rep session never flag one (as in the banner and the PR feed).
   */
  pr: boolean
  lowConfidence: boolean
  point: ProgressPoint
}

/** Points with a value for `m`, oldest → newest, with chart PR flags from the full history. */
export function metricSeries(series: Array<SeriesPoint & { maxSec?: number }>, m: MetricId): MetricPoint[] {
  const out: MetricPoint[] = []
  let best = -Infinity
  let bestPrE1rm: number | null = null
  for (const p of series) {
    const v = metricValue(p, m)
    const priorPrE1rm = bestPrE1rm
    if (p.prE1rm != null && (bestPrE1rm == null || p.prE1rm > bestPrE1rm)) bestPrE1rm = p.prE1rm
    if (v == null || !Number.isFinite(v)) continue
    const low = m === 'e1rm' && p.e1rmLowConfidence
    const pr =
      m === 'e1rm'
        ? !low && p.prE1rm != null && priorPrE1rm != null && p.prE1rm > priorPrE1rm + LOAD_EPS
        : out.length > 0 && v > best + 1e-6
    out.push({ sessionId: p.sessionId, at: p.at, value: v, pr, lowConfidence: low, point: { maxSec: 0, ...p } })
    if (v > best) best = v
  }
  return out
}

/**
 * Metrics offered for an exercise, in segment order. Bodyweight exercises lead with reps
 * and added load; e1RM and volume need a logged bodyweight for them.
 * `bestSet` is a sub-option of volume (not a segment of its own).
 */
export function availableMetrics(traits: LoadTraits, hasBodyweight: boolean, timed = false): MetricId[] {
  if (timed) return ['time']
  if (traits.bodyweight) return hasBodyweight ? ['reps', 'max', 'e1rm', 'volume'] : ['reps', 'max']
  return ['e1rm', 'max', 'volume', 'reps']
}

/** Sessions the default-metric choice looks at: the current block of training. */
export const DEFAULT_WINDOW = 12

/**
 * The metric a chart (and the trained-list sparkline) opens on.
 * e1RM only works for sets of up to 12 reps (≤ 10 for a confident estimate), so it is the
 * default only when most recent sets are in that range and nearly every recent session has
 * an estimate. Otherwise (isolation work at 12–20 reps) the chart opens on what actually
 * moved over the recent sessions: the heaviest weight, or reps when the load stayed put.
 */
export function defaultMetricFor(series: SeriesPoint[], sets: WorkoutSet[], traits: LoadTraits, timed = false): MetricId {
  if (timed) return 'time'
  if (traits.bodyweight) return 'reps'
  const recent = series.slice(-DEFAULT_WINDOW)
  if (!recent.length) return 'e1rm'
  const ids = new Set(recent.map((p) => p.sessionId))
  let withReps = 0
  let high = 0
  for (const s of sets) {
    if (!ids.has(s.sessionId) || !isWorkingSet(s) || !(s.reps && s.reps > 0)) continue
    withReps++
    if (s.reps > E1RM_HEADLINE_MAX_REPS) high++
  }
  const covered = recent.filter((p) => p.e1rm != null).length / recent.length
  if (withReps > 0 && high / withReps <= 0.5 && covered >= 0.8) return 'e1rm'
  return relativeChange(recent, (p) => p.maxReps) > relativeChange(recent, (p) => p.maxKg) + 0.02 ? 'reps' : 'max'
}

/** |change| between the mean of the first and last few points, relative to the start. */
function relativeChange(points: SeriesPoint[], f: (p: SeriesPoint) => number): number {
  const k = Math.max(1, Math.min(3, Math.floor(points.length / 3)))
  const mean = (xs: SeriesPoint[]) => xs.reduce((a, p) => a + f(p), 0) / xs.length
  const a = mean(points.slice(0, k))
  const b = mean(points.slice(-k))
  return a > LOAD_EPS ? Math.abs(b - a) / a : 0
}

/**
 * The set behind each session's chart e1RM (core/stats.exerciseSeries' rule: the highest
 * estimate from sets of ≤ 12 reps; on a tie the ≤ 10-rep set, which is the confident one),
 * so a readout can say "≈ 93 from 70 × 10" with the set that really produced the number.
 */
export function e1rmSources(sets: WorkoutSet[], traits: LoadTraits, bodyweightAt?: (t: number) => number | null): Map<string, WorkoutSet> {
  const best = new Map<string, { set: WorkoutSet; e: number; confident: boolean }>()
  for (const s of sets) {
    if (!isWorkingSet(s)) continue
    const reps = s.reps ?? 0
    if (reps > E1RM_CHART_MAX_REPS) continue
    const bw = traits.bodyweight ? (bodyweightAt?.(s.completedAt || s.createdAt) ?? null) : null
    const e = setE1RM(s, traits, bw)
    if (e == null) continue
    const confident = reps <= E1RM_HEADLINE_MAX_REPS
    const cur = best.get(s.sessionId)
    if (!cur || e > cur.e + 1e-9 || (Math.abs(e - cur.e) <= 1e-9 && confident && !cur.confident)) best.set(s.sessionId, { set: s, e, confident })
  }
  return new Map([...best].map(([k, v]) => [k, v.set]))
}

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
