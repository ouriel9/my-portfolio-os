/**
 * Double-progression suggestions (training-science §2.7).
 *
 *  0. Break detection (days since this exercise was last done):
 *       11–20 d hold · 21–41 d −10 % · 42–90 d −20 % · > 90 d −30 % (recalibrate)
 *  1. Every working set at/above the top of the range → add load, but only if
 *     the predicted reps at the new load reach the bottom of the range;
 *     otherwise keep adding reps (soft cap repMax + 3) — avoids the
 *     jump → miss → deload → same-weight loop for coarse increments.
 *  2. Below the range two sessions in a row at the same load → deload
 *     (min(floor(load·0.9), load − inc)).
 *  3. Below the range once → hold.
 *  4. Otherwise: +1 rep on each set that is below the top (per-set targets).
 *
 * New loads are computed on the user's loadable grid: kg users step by the
 * exercise increment in kg, lb users by `stepFor('lb', increment)` in lb
 * (135 lb → 140 lb), so a one-tap commit never stores 137.8 lb.
 */
import { estimate1RM, repsForLoad } from './lifting'
import { fromDisplayClean, snapTo, stepFor, toDisplay } from './units'
import type { Units, WorkoutSet } from './types'

export type SuggestionKind = 'new' | 'weight' | 'reps' | 'deload' | 'hold'
export type SuggestionReason = 'break' | 'increment-too-big' | 'misses' | undefined

export interface Suggestion {
  kind: SuggestionKind
  reason?: SuggestionReason
  /** Proposed working load (kg) — null when unknown. */
  weightKg: number | null
  /** Headline target reps (lowest per-set target). */
  reps: number | null
  /** Per-set rep targets, aligned with last session's working sets. */
  perSet?: number[]
  /** Days since the exercise was last done (for "welcome back" copy). */
  gapDays?: number
}

export interface SessionSets {
  sessionId: string
  completedAt: number
  sets: WorkoutSet[]
}

const isWorking = (s: WorkoutSet) => s.done && s.kind !== 'warmup' && s.reps != null && s.reps > 0
const EPS = 0.05

/** Most common (modal) working load of a session — the "working weight". */
export function workingLoad(sets: WorkoutSet[]): number | null {
  const loads = sets.filter(isWorking).map((s) => s.weightKg ?? 0)
  if (!loads.length) return null
  const freq = new Map<number, number>()
  for (const l of loads) freq.set(l, (freq.get(l) ?? 0) + 1)
  let best = loads[0]
  let bestN = 0
  for (const [l, n] of freq) if (n > bestN || (n === bestN && l > best)) [best, bestN] = [l, n]
  return best
}

export const floorTo = (v: number, s: number) => (s ? Number((Math.floor(v / s + 1e-9) * s).toFixed(3)) : v)
const roundTo = (v: number, s: number) => (s ? Number((Math.round(v / s) * s).toFixed(3)) : v)

/**
 * Deload target that always actually reduces the load by at least one step
 * and lands on the user's grid: floor(min(load·(1−pct), load − step)).
 * `inc` is the exercise increment in kg; with `units` = 'lb' the maths runs
 * on the lb grid (`stepFor('lb', inc)`).
 */
export function deloadTarget(load: number, inc: number, pct = 0.1, units: Units = 'kg'): number {
  if (load <= 0) return load
  const step = stepFor(units, inc)
  const v = toDisplay(load, units)
  const target = Math.max(0, snapTo(Math.min(v * (1 - pct), v - step), step, 'floor'))
  return fromDisplayClean(target, units)
}

export interface SuggestOptions {
  /** Clock for break detection (tests). */
  now?: number
  /** The user's unit: suggested loads are rounded to its grid. Default kg. */
  units?: Units
}

export function suggestNext(
  history: SessionSets[], // newest first
  repMin: number,
  repMax: number,
  incrementKg: number,
  opts: SuggestOptions | number = {},
): Suggestion {
  const { now = Date.now(), units = 'kg' } = typeof opts === 'number' ? { now: opts } : opts
  const last = history.find((h) => h.sets.some(isWorking))
  if (!last) return { kind: 'new', weightKg: null, reps: repMin }
  const load = workingLoad(last.sets)
  const working = last.sets.filter((s) => isWorking(s) && Math.abs((s.weightKg ?? 0) - (load ?? 0)) < EPS)
  if (load == null || !working.length) return { kind: 'new', weightKg: null, reps: repMin }
  const reps = working.sort((a, b) => a.index - b.index).map((s) => s.reps ?? 0)
  const inc = incrementKg || 2.5

  // 0. Breaks
  const gapDays = Math.floor((now - last.completedAt) / 864e5)
  if (gapDays > 20) {
    const pct = gapDays > 90 ? 0.3 : gapDays > 41 ? 0.2 : 0.1
    const w = load > 0 ? deloadTarget(load, inc, pct, units) : load
    return { kind: 'deload', reason: 'break', weightKg: w, reps: repMin, perSet: reps.map(() => repMin), gapDays }
  }
  if (gapDays > 10) {
    return { kind: 'hold', reason: 'break', weightKg: load, reps: Math.min(...reps), perSet: reps, gapDays }
  }

  // 1. Top of the range everywhere → add load if feasible.
  if (reps.every((r) => r >= repMax)) {
    // Bodyweight exercises (load ≤ 0 = strict/assisted): progress by reps or reduced assistance.
    const step = stepFor(units, inc)
    const next = fromDisplayClean(roundTo(toDisplay(load, units) + step, step), units)
    if (load <= 0) {
      return { kind: 'weight', weightKg: next, reps: repMin, perSet: reps.map(() => repMin) }
    }
    const e1 = Math.max(...reps.map((r) => estimate1RM(load, Math.min(r, 15)) ?? 0))
    const predicted = repsForLoad(e1, next)
    if (predicted >= repMin || Math.min(...reps) >= repMax + 3) {
      const target = Math.max(repMin, Math.min(repMax, Math.floor(predicted)))
      return { kind: 'weight', weightKg: next, reps: target, perSet: reps.map(() => target) }
    }
    const perSet = reps.map((r) => Math.min(repMax + 3, r + 1))
    return { kind: 'reps', reason: 'increment-too-big', weightKg: load, reps: Math.min(...perSet), perSet }
  }

  // 2/3. Below the range
  if (reps.some((r) => r < repMin)) {
    const prev = history.slice(history.indexOf(last) + 1).find((h) => h.sets.some(isWorking))
    const prevLoad = prev ? workingLoad(prev.sets) : null
    const prevBelow =
      prev &&
      prevLoad != null &&
      Math.abs(prevLoad - load) < EPS &&
      prev.sets.filter((s) => isWorking(s) && Math.abs((s.weightKg ?? 0) - load) < EPS).some((s) => (s.reps ?? 0) < repMin)
    if (prevBelow && load > 0) {
      return { kind: 'deload', reason: 'misses', weightKg: deloadTarget(load, inc, 0.1, units), reps: repMin, perSet: reps.map(() => repMin) }
    }
    const perSet = reps.map((r) => Math.max(r, repMin))
    return { kind: 'hold', weightKg: load, reps: Math.min(...perSet), perSet }
  }

  // 4. Rep progression per set
  const perSet = reps.map((r) => Math.min(repMax, r + (r < repMax ? 1 : 0)))
  return { kind: 'reps', weightKg: load, reps: Math.min(...perSet), perSet }
}
