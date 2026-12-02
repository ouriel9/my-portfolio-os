/**
 * Strength maths: estimated 1RM, plate loading, warm-up ramps.
 * Pure functions — unit tested in lifting.test.ts.
 */

/* ───────────────────────── Estimated 1RM ───────────────────────── */

export const epley = (w: number, r: number) => w * (1 + r / 30)
export const brzycki = (w: number, r: number) => (w * 36) / (37 - r)

/** Reps above this are too far from a single to estimate meaningfully. */
export const E1RM_MAX_REPS = 12

/**
 * Estimated one-rep max.
 *  - 1 rep → the weight itself.
 *  - 2–10 reps → mean of Epley and Brzycki (they bracket each other: Brzycki
 *    reads lower at low reps, Epley lower at higher reps; the mean tracks
 *    observed data well in this range).
 *  - 11–12 reps → Epley (Brzycki inflates as reps approach its asymptote).
 *  - >12 reps → null (not shown; volume/rep PRs cover those sets).
 * Optional RIR (reps in reserve) adds the unperformed reps first.
 */
export function estimate1RM(weightKg: number, reps: number, rir = 0): number | null {
  if (!(weightKg > 0) || !(reps > 0)) return null
  const r = reps + Math.max(0, rir)
  if (r === 1) return weightKg
  if (r > E1RM_MAX_REPS) return null
  if (r <= 10) return (epley(weightKg, r) + brzycki(weightKg, r)) / 2
  return epley(weightKg, r)
}

/** Convert RPE (6–10) to reps in reserve. RPE 10 = 0 RIR. */
export const rpeToRir = (rpe: number | null | undefined) =>
  rpe == null ? 0 : Math.max(0, Math.min(4, 10 - rpe))

/** Weight you could lift for `reps` given a 1RM (inverse Epley/Brzycki mean). */
export function weightForReps(oneRm: number, reps: number): number {
  if (reps <= 1) return oneRm
  const e = oneRm / (1 + reps / 30)
  const b = (oneRm * (37 - reps)) / 36
  return reps <= 10 ? (e + b) / 2 : e
}

/* ───────────────────────── Plate calculator ───────────────────────── */

export interface PlateResult {
  /** Plates for ONE side, heaviest first. */
  perSide: number[]
  /** Total bar weight actually achievable with these plates. */
  achievedKg: number
  /** target − achieved (≥ 0 when we could not hit the target exactly). */
  remainderKg: number
}

/**
 * Greedy plate loading per side (optimal for standard denominations where each
 * plate is ≥ 2× the next smaller one or the set is the IWF set). `available`
 * is the list of distinct plate sizes; quantities are assumed unlimited
 * unless `counts` gives pairs available per size.
 */
export function loadPlates(
  targetKg: number,
  barKg: number,
  available: number[],
  counts?: Record<string, number>,
): PlateResult {
  const sizes = [...new Set(available)].filter((p) => p > 0).sort((a, b) => b - a)
  let perSideRemaining = Math.max(0, (targetKg - barKg) / 2)
  const perSide: number[] = []
  const EPS = 1e-6
  for (const p of sizes) {
    let max = counts?.[String(p)] ?? Infinity
    while (perSideRemaining + EPS >= p && max > 0) {
      perSide.push(p)
      perSideRemaining -= p
      max--
    }
  }
  const achievedKg = barKg + 2 * perSide.reduce((a, b) => a + b, 0)
  return {
    perSide,
    achievedKg: Number(achievedKg.toFixed(3)),
    remainderKg: Number(Math.max(0, targetKg - achievedKg).toFixed(3)),
  }
}

export const DEFAULT_PLATES_KG = [25, 20, 15, 10, 5, 2.5, 1.25]
export const DEFAULT_PLATES_LB_AS_KG = [45, 35, 25, 10, 5, 2.5].map((lb) => lb / 2.2046226218)

/* ───────────────────────── Warm-up ramp ───────────────────────── */

export interface WarmupSet {
  pct: number
  kg: number
  reps: number
}

/**
 * Warm-up ramp for a heavy compound lift. Classic scheme:
 * empty bar ×10, 40%×8, 60%×5, 75%×3, 85%×1 — trimmed when the working
 * weight is light so we never prescribe sets heavier than needed, and each
 * load is rounded to a loadable increment and de-duplicated.
 */
export function warmupRamp(workingKg: number, barKg = 20, roundStepKg = 2.5): WarmupSet[] {
  if (!(workingKg > barKg)) return []
  const scheme: Array<[number, number]> = [
    [0, 10],
    [0.4, 8],
    [0.6, 5],
    [0.75, 3],
    [0.85, 1],
  ]
  const out: WarmupSet[] = []
  for (const [pct, reps] of scheme) {
    const raw = pct === 0 ? barKg : workingKg * pct
    const kg = Math.max(barKg, Math.round(raw / roundStepKg) * roundStepKg)
    if (kg >= workingKg) continue
    if (out.some((s) => s.kg === kg)) continue
    out.push({ pct, kg, reps })
  }
  // Light working weights: skip the near-max single, it adds fatigue for no benefit.
  if (workingKg < barKg * 2.5) return out.filter((s) => s.pct < 0.85)
  return out
}
