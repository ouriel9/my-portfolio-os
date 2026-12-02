/**
 * Number formatting for progress views. Canonical kg → the user's unit; metric-specific
 * rounding (e1RM to a whole number like the brief's "≈ 118 ק״ג", volume grouped).
 */
import { formatNumber, toDisplay, formatWeight } from '@/core/units'
import { fmtNumber, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { useUnitLabel, useUnits } from '@/ui/units'
import type { MetricKind } from './lib/metrics'

export function useProgressFormat() {
  const units = useUnits()
  const unitLabel = useUnitLabel()
  const locale = useLocale()
  const c = useStrings(common)

  /** Canonical value → display unit (reps unchanged). */
  const toUnit = (kind: MetricKind, v: number) => (kind === 'count' ? v : toDisplay(v, units))

  /** Display-unit value → text without unit. */
  const value = (kind: MetricKind, v: number, opts: { estimate?: boolean } = {}) => {
    // Integers via String(): core formatNumber(v, 0) strips significant zeros ("10" → "1").
    if (kind === 'count') return String(Math.round(v))
    if (kind === 'volume') return fmtNumber(Math.round(v), locale, 0)
    if (opts.estimate) return formatNumber(Math.abs(v) >= 40 ? Math.round(v) : Math.round(v * 2) / 2, 1)
    return formatNumber(v, units === 'kg' ? 2 : 1)
  }

  const unitFor = (kind: MetricKind) => (kind === 'count' ? c.reps : unitLabel)

  /** Weight (kg) → display text without unit, e.g. "62.5". */
  const weight = (kg: number | null | undefined) => formatWeight(kg, units)

  /** "62.5 × 8" (display units, no unit). Negative loads keep a true minus. */
  const setText = (kg: number | null | undefined, reps: number | null | undefined) => {
    const w = kg == null ? '–' : kg < 0 ? `−${formatWeight(-kg, units)}` : formatWeight(kg, units)
    return `${w} × ${reps ?? '–'}`
  }

  return { units, unitLabel, locale, toUnit, value, unitFor, weight, setText }
}
