import type { Locale, Units } from './types'

export const LB_PER_KG = 2.2046226218

export const kgToLb = (kg: number) => kg * LB_PER_KG
export const lbToKg = (lb: number) => lb / LB_PER_KG

/** Convert a canonical kg value to the display unit. */
export function toDisplay(kg: number, units: Units): number {
  return units === 'kg' ? kg : kgToLb(kg)
}

/** Convert a value typed in the display unit back to canonical kg. */
export function fromDisplay(value: number, units: Units): number {
  return units === 'kg' ? value : lbToKg(value)
}

/** Round to the nearest multiple of `step` (avoids 62.49999 artefacts). */
export function roundTo(value: number, step: number): number {
  if (!step) return value
  const r = Math.round(value / step) * step
  return Number(r.toFixed(4))
}

/* ── the language's number marks (3.2, D74) ── */

/**
 * The UI language for numbers on screen: French writes a decimal comma ("82,5") and a narrow
 * no-break space between thousands ("4 240"); Hebrew and English write "82.5" and "4,240". Set by
 * src/i18n at start-up and on every language change (core stays free of the i18n store).
 */
let numberLocale: Locale = 'he'
export function setNumberLocale(l: Locale) {
  numberLocale = l
}
export const decimalMark = (l: Locale = numberLocale) => (l === 'fr' ? ',' : '.')
export const thousandsMark = (l: Locale = numberLocale) => (l === 'fr' ? '\u202f' : ',')

/**
 * A number as the program reads it: "." decimals, trailing zeros stripped, up to `maxDecimals`.
 * For values that go into an input (NumberPad, a text field) or a file; never for display text.
 */
export function formatPlain(value: number, maxDecimals = 2): string {
  if (!Number.isFinite(value)) return '–'
  const fixed = value.toFixed(maxDecimals)
  // Only strip zeros after a decimal point ("82.50" → "82.5"), never integer zeros ("280").
  return maxDecimals > 0 ? fixed.replace(/\.?0+$/, '') || '0' : fixed
}

/**
 * Format a number for display: strips trailing zeros, keeps up to 2 decimals (1.25 kg plates
 * exist), always Western digits (also in Hebrew), with the decimal mark of `locale` (the UI
 * language by default: "82,5" in French).
 */
export function formatNumber(value: number, maxDecimals = 2, locale: Locale = numberLocale): string {
  const s = formatPlain(value, maxDecimals)
  return decimalMark(locale) === '.' ? s : s.replace('.', decimalMark(locale))
}

/** A display string's "." decimal as the language writes it ("82.5" → "82,5" in French). */
export const localizeDecimal = (s: string, locale: Locale = numberLocale) => (decimalMark(locale) === '.' ? s : s.replace(/(\d)\.(\d)/g, `$1${decimalMark(locale)}$2`))

/** "55%" / "55 %": French puts a no-break space before the percent sign. */
export const percentText = (value: number | string, locale: Locale = numberLocale) => `${value}${locale === 'fr' ? '\u00a0' : ''}%`

const weightValue = (kg: number, units: Units) => {
  const v = toDisplay(kg, units)
  // lb values are shown to 1 decimal at most; kg up to 2 (1.25 plates).
  return [units === 'kg' ? roundTo(v, 0.01) : roundTo(v, 0.1), units === 'kg' ? 2 : 1] as const
}

/** A weight for display, in the UI language's decimal mark ("82,5" in French). */
export function formatWeight(kg: number | null | undefined, units: Units, locale: Locale = numberLocale): string {
  if (kg == null) return '–'
  const [v, dp] = weightValue(kg, units)
  return formatNumber(v, dp, locale)
}

/** A weight for an input's value: always "." ("82.5"), see formatPlain. */
export function formatWeightPlain(kg: number | null | undefined, units: Units): string {
  if (kg == null) return '–'
  const [v, dp] = weightValue(kg, units)
  return formatPlain(v, dp)
}

/**
 * Parse a user-typed number. Accepts "62,5" (comma decimal) and "62.5".
 * Returns null for empty/invalid input.
 */
export function parseDecimal(input: string): number | null {
  const s = input.trim().replace(',', '.')
  if (s === '' || s === '.' || s === '-') return null
  const n = Number(s)
  return Number.isFinite(n) ? n : null
}

/**
 * Older builds saved a custom exercise's lb step chip as its exact kg value (2.5 lb as 1.134 kg).
 * Today's chips save the codes in LB_INCREMENTS_KG (1 / 2.5 / 5), which read as 2.5 / 5 / 10 lb
 * and step by the matching 1 / 2.5 / 5 kg. Custom exercises are healed to those codes on read.
 */
const LEGACY_LB_STEPS: ReadonlyArray<readonly [lb: number, code: number]> = [
  [2.5, 1],
  [5, 2.5],
  [10, 5],
]

/** A stored increment as today's code: 1.134 kg (an older build's "2.5 lb") → 1. Others unchanged. */
export function healIncrementKg(incrementKg: number): number {
  const legacy = LEGACY_LB_STEPS.find(([lb]) => Math.abs(incrementKg - lb / LB_PER_KG) < 1e-3)
  return legacy ? legacy[1] : incrementKg
}

/**
 * Weight increment in the display unit, for steppers and suggestions. Pure: some callers pass
 * an exact lb step as kg on purpose (the warm-up tool ramps on a 5 lb grid computed in kg), so
 * stored legacy values are healed where they are read (data/library healCustomExercise).
 */
export function stepFor(units: Units, incrementKg = 2.5): number {
  if (units === 'kg') return incrementKg
  // Map common kg jumps to sensible lb jumps.
  if (incrementKg <= 1) return 2.5
  if (incrementKg <= 2.5) return 5
  return 10
}

/**
 * The increments lb users choose from, as the kg values to store: stepFor turns them into 2.5 /
 * 5 / 10 lb. Never store an lb choice as lbToKg(lb): 2.5 lb is 1.13 kg, which steps by 5 lb.
 */
export const LB_INCREMENTS_KG: readonly number[] = [1, 2.5, 5]

export type SnapMode = 'round' | 'floor' | 'ceil'

/**
 * Snap a computed load (kg) to what the user can actually load: a multiple of
 * `stepFor(units, incrementKg)` in the DISPLAY unit, returned as kg. kg users
 * get the kg grid (62.5); lb users get the lb grid (135 lb → 140 lb, never
 * 137.8 lb). Use it for every suggested number (progression, deload, drop
 * sets, warm-ups); never for numbers the user typed.
 */
export function snapLoadKg(kg: number, units: Units, incrementKg = 2.5, mode: SnapMode = 'round'): number {
  const step = stepFor(units, incrementKg)
  return fromDisplayClean(snapTo(toDisplay(kg, units), step, mode), units)
}

/** True when `x` has at most two decimals, within `tol` hundredths (storage rounding). */
const twoDecimals = (x: number, tol: number) => Math.abs(x * 100 - Math.round(x * 100)) < tol

/**
 * A stored load that was entered in the other unit (70 kg read in lb is 154.32 lb; 135 lb read
 * in kg is 61.23 kg) is not a load anyone can put on. Suggested and ghost loads snap it DOWN to a
 * fine loadable step of the display unit (152.5 lb, 60 kg). Down, so a "same weight" plan never
 * turns into a heavier weight or a record nobody lifted.
 *
 * "Entered in the other unit": it reads as a plain number in that unit and not in this one. A kg
 * entry is stored as typed (70, 6.8); an lb entry is stored as kg rounded to 4–6 decimals, so it
 * reads back within a few hundred-thousandths of what was typed (17 lb → 7.7111 kg → 16.99996 lb).
 * Loads entered in the display unit, including odd ones (6.8 kg, 17 lb), are returned unchanged.
 * "Previous" values are never passed through this; they show what was done.
 */
export function snapForeignLoadKg(kg: number, units: Units, incrementKg = 2.5): number {
  const kgPlain = twoDecimals(kg, 1e-3)
  const lbPlain = twoDecimals(toDisplay(kg, 'lb'), 0.02)
  const foreign = units === 'lb' ? kgPlain && !lbPlain : !kgPlain && lbPlain
  if (!foreign) return kg
  const step = Math.min(stepFor(units, incrementKg), units === 'kg' ? 1.25 : 2.5)
  return fromDisplayClean(snapTo(toDisplay(kg, units), step, 'floor'), units)
}

/** Multiple of `step` (round / floor / ceil), tolerant of float noise (139.9999 floors to 140). */
export function snapTo(value: number, step: number, mode: SnapMode = 'round'): number {
  if (!(step > 0)) return value
  const q = value / step
  const n = mode === 'floor' ? Math.floor(q + 1e-4) : mode === 'ceil' ? Math.ceil(q - 1e-4) : Math.round(q)
  return Number((n * step).toFixed(4))
}

/** Display value → kg without float tails (140 lb → 63.502932 kg; kg values unchanged). */
export function fromDisplayClean(value: number, units: Units): number {
  return units === 'kg' ? value : Number(fromDisplay(value, units).toFixed(6))
}
