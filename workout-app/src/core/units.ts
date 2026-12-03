import type { Units } from './types'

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

/**
 * Format a weight for display: strips trailing zeros, keeps up to 2 decimals
 * (1.25 kg plates exist), always Western digits (also used in Hebrew UI).
 */
export function formatNumber(value: number, maxDecimals = 2): string {
  if (!Number.isFinite(value)) return '–'
  const fixed = value.toFixed(maxDecimals)
  // Only strip zeros after a decimal point ("82.50" → "82.5"), never integer zeros ("280").
  return maxDecimals > 0 ? fixed.replace(/\.?0+$/, '') || '0' : fixed
}

export function formatWeight(kg: number | null | undefined, units: Units): string {
  if (kg == null) return '–'
  const v = toDisplay(kg, units)
  // lb values are shown to 1 decimal at most; kg up to 2 (1.25 plates).
  return formatNumber(units === 'kg' ? roundTo(v, 0.01) : roundTo(v, 0.1), units === 'kg' ? 2 : 1)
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

/** Weight increments offered by steppers in the display unit. */
/** Plate steps lb lifters load (microplates to 5 lb pairs). */
const LB_STEPS = [1.25, 2.5, 5, 10]

export function stepFor(units: Units, incrementKg = 2.5): number {
  if (units === 'kg') return incrementKg
  // An lb step stored as its exact kg value (1.134 kg = 2.5 lb, as older builds saved a custom
  // exercise's lb chip) is that lb step, not the kg jump it happens to be closest to.
  const lb = toDisplay(incrementKg, 'lb')
  const exact = LB_STEPS.find((s) => Math.abs(lb - s) < 0.01)
  if (exact) return exact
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
