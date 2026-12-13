/**
 * Strength maths: estimated 1RM, plate loading, warm-up ramps.
 * Pure functions — unit tested in lifting.test.ts.
 * Spec: docs/research/training-science.md §1, §4, §5.
 */
import { fromDisplayClean, snapTo, stepFor, toDisplay } from './units'
import type { Units } from './types'

/* ───────────────────────── Estimated 1RM ───────────────────────── */

export const epley = (w: number, r: number) => w * (1 + r / 30)
export const brzycki = (w: number, r: number) => (w * 36) / (37 - r)

/** Headline e1RM and e1RM PRs only use sets of ≤ 10 performed reps. */
export const E1RM_HEADLINE_MAX_REPS = 10
/** Trend chart accepts up to 12 performed reps (11–12 drawn as low confidence). */
export const E1RM_CHART_MAX_REPS = 12
/** RPE-derived reps-in-reserve shift is capped (RPE < 7 ignored). */
export const E1RM_MAX_RIR = 3

/**
 * Estimated one-rep max (blend validated within −1.5 % of the RTS chart for
 * 2–10 reps).
 *  - 1 rep → the weight itself; 2–10 → mean(Epley, Brzycki); 11–15 → Epley.
 *  - `forPR`: performed reps ≤ 10 and NO RIR adjustment (self-rated RPE must
 *    never mint a PR).
 */
export function estimate1RM(weightKg: number, reps: number, rir = 0, opts: { forPR?: boolean } = {}): number | null {
  if (!(weightKg > 0) || !(reps > 0)) return null
  const forPR = !!opts.forPR
  if (reps > (forPR ? E1RM_HEADLINE_MAX_REPS : E1RM_CHART_MAX_REPS)) return null
  const n = reps + (forPR ? 0 : Math.min(E1RM_MAX_RIR, Math.max(0, rir)))
  if (n === 1) return weightKg
  if (n <= 10) return (epley(weightKg, n) + brzycki(weightKg, n)) / 2
  if (n <= 15) return epley(weightKg, n)
  return null
}

/** RPE (6–10) → reps in reserve; RPE < 7 is too unreliable to use. */
export const rpeToRir = (rpe: number | null | undefined) =>
  rpe == null || rpe < 7 ? 0 : Math.max(0, Math.min(E1RM_MAX_RIR, 10 - rpe))

/** Load you could lift for `reps` given a 1RM (inverse of the blend). */
export function weightForReps(oneRm: number, reps: number): number {
  if (reps <= 1) return oneRm
  const e = oneRm / (1 + reps / 30)
  const b = (oneRm * (37 - reps)) / 36
  return reps <= 10 ? (e + b) / 2 : e
}

/** Reps you could do at `load` given a 1RM (inverse; fractional, ≥ 0). */
export function repsForLoad(oneRm: number, load: number): number {
  if (!(load > 0) || !(oneRm > 0)) return 0
  if (load >= oneRm) return load === oneRm ? 1 : 0
  // Monotone in reps → bisection on the blended curve.
  let lo = 1
  let hi = 30
  for (let i = 0; i < 40; i++) {
    const mid = (lo + hi) / 2
    if (weightForReps(oneRm, mid) > load) lo = mid
    else hi = mid
  }
  return lo
}

/* ───────────────────────── Plate calculator ───────────────────────── */

export interface PlateResult {
  /** Plates for ONE side, heaviest first. */
  perSide: number[]
  /** Total load actually achievable with these plates. */
  achieved: number
  /** target − achieved (> 0 when the target cannot be hit exactly). */
  remainder: number
  /** When not exact: nearest achievable totals below/above the target. */
  under?: number
  over?: number
}

export const DEFAULT_PLATES_KG = [25, 20, 15, 10, 5, 2.5, 1.25]
export const FRACTIONAL_PLATES_KG = [0.5]
export const DEFAULT_PLATES_LB = [45, 35, 25, 10, 5, 2.5]
export const DEFAULT_BAR = { kg: 20, lb: 45 } as const

/** IWF plate colours (kg). The UI always prints the number too (never colour-only). */
export const PLATE_COLORS_KG: Record<string, string> = {
  '25': '#D32F2F', '20': '#1565C0', '15': '#F9A825', '10': '#2E7D32', '5': '#F5F5F5',
  '2.5': '#D32F2F', '2': '#1565C0', '1.5': '#F9A825', '1.25': '#B0BEC5', '1': '#2E7D32', '0.5': '#F5F5F5',
}
export const PLATE_COLORS_LB: Record<string, string> = {
  '55': '#D32F2F', '45': '#1565C0', '35': '#F9A825', '25': '#2E7D32', '10': '#F5F5F5', '5': '#B0BEC5', '2.5': '#B0BEC5',
}

/**
 * Plate loading per side, in the plate set's OWN unit (kg plates with a kg bar,
 * lb plates with a lb bar). Exact integer arithmetic (1/100 units).
 * Unlimited plates → greedy (optimal for standard sets). Limited `counts`
 * (pairs available per size) → DP minimising plate count.
 */
export function loadPlates(target: number, bar: number, available: number[], counts?: Record<string, number>): PlateResult {
  const U = 100
  const sizes = [...new Set(available)].filter((p) => p > 0).sort((a, b) => b - a)
  const units = sizes.map((p) => Math.round(p * U))
  const want = Math.max(0, Math.round(((target - bar) / 2) * U))

  const solve = (perSideUnits: number): number[] | null => {
    if (!counts) {
      let rem = perSideUnits
      const out: number[] = []
      units.forEach((u, i) => {
        while (rem >= u) {
          out.push(sizes[i])
          rem -= u
        }
      })
      return rem === 0 ? out : null
    }
    // Bounded DP: best[x] = min plates to make x; choice tracking per state.
    const INF = Number.MAX_SAFE_INTEGER
    const best = new Array<number>(perSideUnits + 1).fill(INF)
    const from: Array<number[] | null> = new Array(perSideUnits + 1).fill(null)
    best[0] = 0
    from[0] = []
    units.forEach((u, i) => {
      const max = counts[String(sizes[i])] ?? Infinity
      for (let k = 0; k < Math.min(max, 60); k++) {
        for (let x = perSideUnits; x >= u; x--) {
          if (best[x - u] !== INF && best[x - u] + 1 < best[x]) {
            const prev = from[x - u]!
            if (prev.filter((v) => v === sizes[i]).length >= max) continue
            best[x] = best[x - u] + 1
            from[x] = [...prev, sizes[i]]
          }
        }
      }
    })
    return from[perSideUnits] ? [...from[perSideUnits]!].sort((a, b) => b - a) : null
  }

  const exact = solve(want)
  if (exact) {
    return { perSide: exact, achieved: round2(bar + 2 * sum(exact)), remainder: 0 }
  }
  // Not exact: find nearest under / over (search down/up in 1/100 steps, bounded).
  let underPlates: number[] = []
  for (let x = want - 1; x >= 0; x--) {
    const s = solve(x)
    if (s) {
      underPlates = s
      break
    }
  }
  let over: number | undefined
  for (let x = want + 1; x <= want + 50 * U; x++) {
    const s = solve(x)
    if (s) {
      over = round2(bar + 2 * sum(s))
      break
    }
  }
  const achieved = round2(bar + 2 * sum(underPlates))
  return { perSide: underPlates, achieved, remainder: round2(Math.max(0, target - achieved)), under: achieved, over }
}

const sum = (a: number[]) => a.reduce((x, y) => x + y, 0)
const round2 = (v: number) => Math.round(v * 100) / 100

/* ───────────────────────── Warm-up ramp ───────────────────────── */

export interface WarmupSet {
  pct: number
  kg: number
  reps: number
}

export type WarmupEquipment = 'barbell' | 'other'

/**
 * Warm-up ramp scaled by working reps (training-science §4):
 *  ≤ 5 reps:  bar×10 · 40%×6 · 60%×4 · 75%×3 · 85%×1 (+92%×1 at ≥ 120 kg)
 *  6–9 reps:  bar×10 · 40%×8 · 60%×5 · 80%×3
 *  ≥ 10 reps: (bar×10) · 50%×8 · 75%×4
 * Only barbell-type equipment gets a "bar" step; others start at 40–50 %.
 * Loads are rounded to the user's grid, de-duplicated, and always < working
 * weight. `stepKg` is the exercise increment in kg; with `units` = 'lb' the
 * loads land on the lb grid (`stepFor('lb', stepKg)`) and a kg bar setting
 * that is not a real lb bar falls back to the 45 lb bar.
 */
export function warmupRamp(
  workingKg: number,
  opts: { reps?: number; equipment?: WarmupEquipment; barKg?: number; stepKg?: number; units?: Units } = {},
): WarmupSet[] {
  const reps = opts.reps ?? 8
  const equipment = opts.equipment ?? 'barbell'
  const units = opts.units ?? 'kg'
  const bar = opts.barKg ?? DEFAULT_BAR.kg
  // Only callers that state the unit get the bar sanity check (tools pass a bar already in their unit).
  const barKg = equipment !== 'barbell' ? 0 : opts.units ? barForUnits(bar, units) : bar
  const step = stepFor(units, opts.stepKg ?? 2.5)
  if (!(workingKg > 0) || (equipment === 'barbell' && workingKg <= barKg)) return []
  let scheme: Array<[number, number]>
  if (reps <= 5) {
    scheme = [[0, 10], [0.4, 6], [0.6, 4], [0.75, 3], [0.85, 1]]
    if (workingKg >= 120) scheme.push([0.92, 1])
  } else if (reps <= 9) {
    scheme = [[0, 10], [0.4, 8], [0.6, 5], [0.8, 3]]
  } else {
    scheme = [[0, 10], [0.5, 8], [0.75, 4]]
  }
  if (equipment !== 'barbell') scheme = scheme.filter(([pct]) => pct > 0)
  const out: WarmupSet[] = []
  for (const [pct, r] of scheme) {
    const raw = pct === 0 ? barKg : workingKg * pct
    const snapped = fromDisplayClean(snapTo(toDisplay(raw, units), step), units)
    const kg = units === 'kg' ? round2(Math.max(barKg, snapped)) : Math.max(barKg, snapped)
    if (kg <= 0 || kg >= workingKg - 1e-6) continue
    if (out.some((s) => Math.abs(s.kg - kg) < 1e-6)) continue
    out.push({ pct, kg, reps: r })
  }
  // Light working weights: drop near-max singles (fatigue without benefit).
  if (equipment === 'barbell' && workingKg < barKg * 2.5) return out.filter((s) => s.pct < 0.85)
  return out
}

/**
 * The bar (kg) on the user's grid: a stored bar that is not a real bar in
 * that unit (20 kg read as 44.09 lb) falls back to the unit's standard bar.
 */
export function barForUnits(barKg: number, units: Units): number {
  const v = toDisplay(barKg, units)
  const real = v >= 0 && Math.abs(v * 4 - Math.round(v * 4)) < 0.02
  return real ? barKg : fromDisplayClean(DEFAULT_BAR[units], units)
}
