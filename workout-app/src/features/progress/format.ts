/**
 * Number formatting for progress views. Canonical kg → the user's unit; metric-specific
 * rounding (e1RM to a whole number like the brief's "≈ 118 ק״ג", volume grouped).
 */
import type { Units } from '@/core/types'
import { formatNumber, toDisplay, formatWeight } from '@/core/units'
import { fmtNumber, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { useUnitLabel, useUnits } from '@/ui/units'
import type { MetricKind } from './lib/metrics'
import { progressStrings } from './strings'

/**
 * Display-unit value → the number as it is shown: whole reps/seconds/volume; estimates
 * to a whole number (to 0.5 under 40, where 1 unit is a big step); loads to 0.01 kg /
 * 0.1 lb. Deltas are computed from rounded values, so "≈ 10.5 ↓ 0.5" never contradicts
 * the value it started from.
 */
export function roundShown(kind: MetricKind, v: number, units: Units, estimate = false): number {
  if (kind !== 'load') return Math.round(v)
  if (estimate) return Math.abs(v) >= 40 ? Math.round(v) : Math.round(v * 2) / 2
  const f = units === 'kg' ? 100 : 10
  return Math.round(v * f) / f
}

export function useProgressFormat() {
  const units = useUnits()
  const unitLabel = useUnitLabel()
  const locale = useLocale()
  const c = useStrings(common)
  const p = useStrings(progressStrings)

  /** Canonical value → display unit (reps and seconds unchanged). */
  const toUnit = (kind: MetricKind, v: number) => (kind === 'count' || kind === 'time' ? v : toDisplay(v, units))

  const round = (kind: MetricKind, v: number, opts: { estimate?: boolean } = {}) => roundShown(kind, v, units, opts.estimate)

  /** Display-unit value → text without unit. */
  const value = (kind: MetricKind, v: number, opts: { estimate?: boolean } = {}) => {
    const r = round(kind, v, opts)
    // Integers via String(): core formatNumber(v, 0) strips significant zeros ("10" → "1").
    if (kind === 'count' || kind === 'time') return String(r)
    if (kind === 'volume') return fmtNumber(r, locale, 0)
    return formatNumber(r, opts.estimate ? 1 : units === 'kg' ? 2 : 1)
  }

  /** Unit label of a metric; with `n`, a count word agrees with it ("1 rep", "+2 חזרות"). */
  const unitFor = (kind: MetricKind, n?: number) =>
    kind === 'count' ? (n == null ? c.reps : p.repUnit(n)) : kind === 'time' ? c.sec : unitLabel

  /** Weight (kg) → display text without unit, e.g. "62.5". */
  const weight = (kg: number | null | undefined) => formatWeight(kg, units)

  /** "62.5 × 8" (display units, no unit). Negative loads keep a true minus. */
  const setText = (kg: number | null | undefined, reps: number | null | undefined) => {
    const w = kg == null ? '–' : kg < 0 ? `−${formatWeight(-kg, units)}` : formatWeight(kg, units)
    return `${w} × ${reps ?? '–'}`
  }

  return { units, unitLabel, locale, toUnit, round, value, unitFor, weight, setText }
}
