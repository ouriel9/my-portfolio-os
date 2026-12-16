/**
 * Plate tools: pure logic shared by the plate calculator, the warm-up planner
 * and the 1RM tables. Everything here works in the user's DISPLAY unit
 * (kg plates with a kg bar, lb plates with a lb bar); conversion to and from
 * the canonical kg settings happens in `resolvePlateSetup` / `setupToKg`.
 * Unit tested in plates.test.ts.
 */
import {
  DEFAULT_BAR,
  DEFAULT_PLATES_KG,
  DEFAULT_PLATES_LB,
  FRACTIONAL_PLATES_KG,
  PLATE_COLORS_KG,
  PLATE_COLORS_LB,
  loadPlates,
  repsForLoad,
  warmupRamp,
  weightForReps,
  type PlateResult,
  type WarmupEquipment,
} from '@/core/lifting'
import { formatNumber, formatPlain, fromDisplay, roundTo, toDisplay } from '@/core/units'
import type { Units } from '@/core/types'

/* ───────────────────────── Setup (bar + plates) ───────────────────────── */

export interface PlateSetup {
  units: Units
  /** Bar weight in the display unit. */
  bar: number
  /** Available plates in the display unit, heaviest first. */
  plates: number[]
  /** Smallest loadable jump on the bar (2 × the lightest plate). */
  step: number
}

/** Plates offered as toggle chips in Settings, per unit. */
export function plateChoices(units: Units): { standard: number[]; fractional: number[] } {
  return units === 'kg'
    ? { standard: [...DEFAULT_PLATES_KG], fractional: [...FRACTIONAL_PLATES_KG] }
    : { standard: [...DEFAULT_PLATES_LB], fractional: [1.25] }
}

/** Common bar weights per unit (Settings + the calculator's bar switch). */
export function barChoices(units: Units): number[] {
  return units === 'kg' ? [20, 15, 10] : [45, 35]
}

const two = (v: number) => Math.round(v * 100) / 100
/** Real plates and bars are multiples of 0.25 in their own unit (kg or lb). */
const isQuarter = (v: number) => Math.abs(v * 4 - Math.round(v * 4)) < 0.02

/**
 * Bar + plates in the display unit. Stored values are kg; a kg plate set read
 * in lb mode (or the reverse) does not land on whole plate sizes, so it falls
 * back to that unit's standard set instead of showing 44.09 lb "plates".
 */
export function resolvePlateSetup(units: Units, barKg: number | null | undefined, platesKg: number[] | null | undefined): PlateSetup {
  const conv = (kg: number) => two(toDisplay(kg, units))
  const fallbackPlates = units === 'kg' ? DEFAULT_PLATES_KG : DEFAULT_PLATES_LB
  let plates = [...new Set((platesKg ?? []).map(conv))].filter((p) => p > 0).sort((a, b) => b - a)
  if (!plates.length || !plates.every(isQuarter)) plates = [...fallbackPlates]
  let bar = barKg == null ? Number.NaN : conv(barKg)
  if (!(bar >= 0) || !isQuarter(bar)) bar = DEFAULT_BAR[units]
  const smallest = plates[plates.length - 1]
  return { units, bar: snap(bar), plates: plates.map(snap), step: two(smallest * 2) }
}

const snap = (v: number) => Math.round(v * 4) / 4

/** Display-unit bar/plates → canonical kg for `setSettings`. */
export function setupToKg(units: Units, bar: number, plates: number[]): { barKg: number; platesKg: number[] } {
  const k = (v: number) => Number(fromDisplay(v, units).toFixed(6))
  return { barKg: k(bar), platesKg: [...new Set(plates)].sort((a, b) => b - a).map(k) }
}

/** The standard bar + plate set of a unit, in kg (used when the user switches units). */
export function defaultSetupKg(units: Units): { barKg: number; platesKg: number[] } {
  return units === 'kg'
    ? setupToKg('kg', DEFAULT_BAR.kg, DEFAULT_PLATES_KG)
    : setupToKg('lb', DEFAULT_BAR.lb, DEFAULT_PLATES_LB)
}

/* ───────────────────────── Plate look ───────────────────────── */

const FALLBACK_COLOR = '#B0BEC5'

/** IWF colour of a plate (core/lifting tables). Always printed with its number. */
export function plateColor(weight: number, units: Units): string {
  const table = units === 'kg' ? PLATE_COLORS_KG : PLATE_COLORS_LB
  return table[formatPlain(weight)] ?? FALLBACK_COLOR
}

/** Relative luminance (WCAG) of a #rrggbb colour. */
export function luminance(hex: string): number {
  const n = hex.replace('#', '')
  const c = [0, 2, 4].map((i) => parseInt(n.slice(i, i + 2), 16) / 255)
  const lin = c.map((v) => (v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4))
  return 0.2126 * lin[0] + 0.7152 * lin[1] + 0.0722 * lin[2]
}

export interface PlateLook {
  color: string
  /** Label ink that contrasts with the plate (fixed in both themes). */
  ink: 'dark' | 'light'
  /** Light plates (white, grey, yellow) get an outline so they never vanish on a light page. */
  outline: boolean
}

export function plateLook(weight: number, units: Units): PlateLook {
  const color = plateColor(weight, units)
  const l = luminance(color)
  return { color, ink: l > 0.3 ? 'dark' : 'light', outline: l > 0.4 }
}

/* ───────────────────────── Geometry ───────────────────────── */

/**
 * Approximate plate sizes in mm: [diameter, thickness]. Modelled on calibrated
 * plates, with thickness growing with weight so the drawing reads at a glance.
 */
const DIMS_KG: Record<string, [number, number]> = {
  '25': [450, 30], '20': [450, 26], '15': [400, 23], '10': [325, 21], '5': [230, 19],
  '2.5': [190, 16], '2': [175, 15], '1.5': [160, 14], '1.25': [160, 13], '1': [136, 12], '0.5': [110, 10],
}
const DIMS_LB: Record<string, [number, number]> = {
  '55': [450, 32], '45': [450, 27], '35': [400, 24], '25': [330, 21], '10': [230, 17],
  '5': [190, 15], '2.5': [160, 13], '1.25': [130, 11],
}

/** [diameter, thickness] in mm; unknown sizes take the nearest known plate by weight. */
export function plateDims(weight: number, units: Units): [number, number] {
  const table = units === 'kg' ? DIMS_KG : DIMS_LB
  const exact = table[formatPlain(weight)] // a key, never the screen's "2,5"
  if (exact) return exact
  const keys = Object.keys(table).map(Number)
  const nearest = keys.reduce((a, b) => (Math.abs(Math.log(b / weight)) < Math.abs(Math.log(a / weight)) ? b : a))
  return table[formatPlain(nearest)]
}

export interface Rect {
  x: number
  y: number
  w: number
  h: number
}

export interface PlateRect extends Rect, PlateLook {
  weight: number
  label: string
  /** 'h' horizontal label, 'v' rotated −90°, null when the plate is too thin to carry one. */
  labelMode: 'h' | 'v' | null
}

export interface BarLayout {
  width: number
  height: number
  shaft: Rect
  collar: Rect
  sleeve: Rect
  plates: PlateRect[]
  /** px per mm of thickness actually used (shrinks when many plates must fit). */
  scaleX: number
  /** px per mm of diameter. */
  scaleY: number
}

export const LABEL_FONT = 13
const DIGIT_EM = 0.56
const DOT_EM = 0.3

/** Rough rendered width of a numeric label in the condensed bold numeral face. */
export function labelWidth(label: string, fontSize = LABEL_FONT): number {
  let w = 0
  for (const ch of label) w += (ch === '.' ? DOT_EM : DIGIT_EM) * fontSize
  return w
}

/**
 * One side of a loaded bar, drawn LTR (a physical picture, never mirrored):
 * shaft stub → collar → plates from the collar outward, heaviest innermost.
 * Height ∝ diameter, width ∝ thickness; the thickness scale shrinks so any
 * load fits `width`.
 */
export function layoutBar(
  perSide: number[],
  units: Units,
  opts: { width?: number; height?: number; gap?: number; scaleX?: number } = {},
): BarLayout {
  const width = opts.width ?? 328
  const height = opts.height ?? 132
  const gap = opts.gap ?? 2
  const scaleY = height / 450
  const mid = height / 2

  const shaft: Rect = { x: 0, y: mid - 5, w: 22, h: 10 }
  const collar: Rect = { x: shaft.w, y: mid - 18, w: 8, h: 36 }
  const sleeveX = collar.x + collar.w
  const sleeve: Rect = { x: sleeveX, y: mid - 8, w: width - sleeveX, h: 16 }

  // Heaviest innermost, whatever order the caller passes.
  const plates = [...perSide].sort((a, b) => b - a)
  const dims = plates.map((p) => plateDims(p, units))
  const available = width - sleeveX - 1 - 12 // keep a bit of sleeve visible past the last plate
  const gaps = Math.max(0, plates.length - 1) * gap
  const thick = dims.reduce((s, [, t]) => s + t, 0)
  const scaleX = thick > 0 ? Math.min(opts.scaleX ?? 1.6, Math.max(0, (available - gaps) / thick)) : (opts.scaleX ?? 1.6)

  let x = sleeveX + 1
  const rects: PlateRect[] = plates.map((weight, i) => {
    const [d, t] = dims[i]
    const w = t * scaleX
    const h = d * scaleY
    const label = formatNumber(weight)
    const lw = labelWidth(label)
    const labelMode: PlateRect['labelMode'] = lw + 6 <= w ? 'h' : lw + 6 <= h && w >= LABEL_FONT + 1 ? 'v' : null
    const r: PlateRect = { x, y: mid - h / 2, w, h, weight, label, labelMode, ...plateLook(weight, units) }
    x += w + gap
    return r
  })
  return { width, height, shaft, collar, sleeve, plates: rects, scaleX, scaleY }
}

/** Per-side plates grouped by size, heaviest first: [25, 25, 10] → [{25, 2}, {10, 1}]. */
export function groupPlates(perSide: number[]): Array<{ weight: number; count: number }> {
  const out: Array<{ weight: number; count: number }> = []
  for (const w of [...perSide].sort((a, b) => b - a)) {
    const last = out[out.length - 1]
    if (last && last.weight === w) last.count++
    else out.push({ weight: w, count: 1 })
  }
  return out
}

/* ───────────────────────── Calculator ───────────────────────── */

export type PlateStatus = 'empty' | 'below-bar' | 'bar-only' | 'exact' | 'nearest'

export interface PlateCalc {
  status: PlateStatus
  target: number | null
  bar: number
  result: PlateResult | null
  /** Sum of one side. */
  perSideTotal: number
}

/** The calculator's whole answer for a display-unit target. */
export function calcPlates(target: number | null, setup: Pick<PlateSetup, 'bar' | 'plates'>): PlateCalc {
  const { bar, plates } = setup
  if (target == null || !(target > 0)) return { status: 'empty', target: null, bar, result: null, perSideTotal: 0 }
  if (target < bar) return { status: 'below-bar', target, bar, result: null, perSideTotal: 0 }
  const result = loadPlates(target, bar, plates)
  const perSideTotal = two(result.perSide.reduce((a, b) => a + b, 0))
  if (result.remainder === 0) return { status: result.perSide.length ? 'exact' : 'bar-only', target, bar, result, perSideTotal }
  return { status: 'nearest', target, bar, result, perSideTotal }
}

/* ───────────────────────── Warm-up ───────────────────────── */

export interface WarmupStep {
  kind: 'bar' | 'warmup' | 'working'
  /** Fraction of the working weight (0 for the empty bar, 1 for the working set). */
  pct: number
  /** Load in the display unit. */
  load: number
  reps: number
  /** Plate loading per side (barbell only). */
  plates: PlateResult | null
}

/**
 * Warm-up ramp (core `warmupRamp`, computed in kg so its thresholds hold) in
 * the display unit, with plate loading per step for barbell work. The last
 * step is the working set itself.
 */
export function warmupPlan(working: number, reps: number, equipment: WarmupEquipment, setup: PlateSetup): WarmupStep[] {
  if (!(working > 0) || !(reps > 0)) return []
  const { units } = setup
  const barbell = equipment === 'barbell'
  const step = barbell ? setup.step : units === 'kg' ? 2.5 : 5
  const ramp = warmupRamp(fromDisplay(working, units), {
    reps,
    equipment,
    barKg: fromDisplay(setup.bar, units),
    stepKg: fromDisplay(step, units),
  })
  const load = (v: number) => (barbell ? loadPlates(v, setup.bar, setup.plates) : null)
  const steps: WarmupStep[] = ramp.map((s) => {
    const v = roundTo(two(toDisplay(s.kg, units)), step / 2)
    return { kind: s.pct === 0 ? 'bar' : 'warmup', pct: s.pct, load: v, reps: s.reps, plates: load(v) }
  })
  steps.push({ kind: 'working', pct: 1, load: working, reps, plates: load(working) })
  return steps
}

/* ───────────────────────── 1RM tables ───────────────────────── */

/** Reps shown in the % table are capped: estimates past 12 reps are not reliable. */
export const TABLE_MAX_REPS = 12

export interface PercentRow {
  pct: number
  load: number
  /** Whole reps you could do at that load, or null past TABLE_MAX_REPS. */
  reps: number | null
}

/** 100 % → 50 % of a 1RM in 5 % steps, loads rounded to `step`. */
export function percentTable(oneRm: number, step: number): PercentRow[] {
  if (!(oneRm > 0)) return []
  const rows: PercentRow[] = []
  for (let pct = 100; pct >= 50; pct -= 5) {
    const raw = (oneRm * pct) / 100
    const r = pct === 100 ? 1 : Math.floor(repsForLoad(oneRm, raw) + 0.05)
    rows.push({ pct, load: roundTo(raw, step), reps: r > TABLE_MAX_REPS ? null : Math.max(1, r) })
  }
  return rows
}

/** 1 → `maxReps` reps with the load you could lift for each, rounded to `step`. */
export function repsTable(oneRm: number, step: number, maxReps = TABLE_MAX_REPS): Array<{ reps: number; load: number }> {
  if (!(oneRm > 0)) return []
  return Array.from({ length: maxReps }, (_, i) => ({ reps: i + 1, load: roundTo(weightForReps(oneRm, i + 1), step) }))
}
