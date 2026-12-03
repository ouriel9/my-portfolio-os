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
 *     Barbell loads never go below the empty bar (`barKg`): a deload stops at the bar, and at
 *     the bar itself a break restarts at the bar (the reps drop) and two misses hold it.
 *     Below one weight step a deload follows `deloadFloor` (bodyweight, a finer grid, or hold).
 *  3. Below the range once → hold.
 *  4. Otherwise: +1 rep on each set that is below the top (per-set targets).
 *
 * Per-set rep targets (`repTarget`) never ask for fewer reps than the set did
 * last time at the same load, except after a deload or a break.
 *
 * Mixed loads: when last session's working sets used more than one load (a
 * top set and back-offs; pull-ups at +5, bodyweight and assisted) no load
 * change is suggested. Each set keeps its own load (`mixed`, `weightKg` null)
 * and its rep target follows its own reps by the same rules.
 *
 * New loads are computed on the user's loadable grid: kg users step by the
 * exercise increment in kg, lb users by `stepFor('lb', increment)` in lb
 * (135 lb → 140 lb), so a one-tap commit never stores 137.8 lb.
 */
import { calendarDaysBetween } from './dates'
import { barForUnits, epley, estimate1RM, repsForLoad } from './lifting'
import { fromDisplayClean, snapForeignLoadKg, snapTo, stepFor, toDisplay } from './units'
import type { Units, WorkoutSet } from './types'

export type SuggestionKind = 'new' | 'weight' | 'reps' | 'deload' | 'hold'
/**
 * Why: 'break' (long gap), 'increment-too-big' (reps first), 'misses' (deload after two misses),
 * 'top' (mixed loads, every set reached the top: the lifter decides which load to raise).
 */
export type SuggestionReason = 'break' | 'increment-too-big' | 'misses' | 'top' | undefined

export interface Suggestion {
  kind: SuggestionKind
  reason?: SuggestionReason
  /** Proposed working load (kg) — null when unknown, or with `mixed` loads (each set keeps its own). */
  weightKg: number | null
  /** Headline target reps (lowest per-set target). */
  reps: number | null
  /** Per-set rep targets, aligned with last session's working sets (warm-ups and drop sets excluded). */
  perSet?: number[]
  /** Last session's working sets used more than one load: no load change, per-set targets only. */
  mixed?: boolean
  /** Days since the exercise was last done (for "welcome back" copy). */
  gapDays?: number
  /**
   * A break deload with nothing lighter to load (the empty bar, a stack's first plate,
   * bodyweight): the weight stays and only the reps restart lower.
   */
  sameLoad?: boolean
}

/**
 * What a deload does to a load that one weight step would take to zero or below.
 *  - 'bodyweight': the load is ADDED to bodyweight, so zero (bodyweight) is the next load down.
 *  - 'fine': free weights that also come in finer steps (light dumbbells: 8 lb → 7 lb,
 *    2.5 kg → 2 kg) deload on a 1 lb / 0.5 kg grid.
 *  - 'hold' (default): there is nothing lighter (a stack's first plate), so the load stays.
 */
export type DeloadFloor = 'bodyweight' | 'fine' | 'hold'

export interface SessionSets {
  sessionId: string
  completedAt: number
  sets: WorkoutSet[]
}

const isWorking = (s: WorkoutSet) => s.done && s.kind !== 'warmup' && s.reps != null && s.reps > 0
const EPS = 0.05

/** Most reps the feasibility check reads: the domain of `repsForLoad`, its inverse. */
const JUMP_MAX_REPS = 30

/**
 * e1RM for the weight-jump feasibility check: the reps performed (the 2–10 blend, then Epley),
 * so isolation ranges that top out above the chart's 12-rep cap (10–15, 12–20, 15–25) can still
 * earn a heavier weight. Only the ratio between the two loads matters here (the estimate goes
 * straight back into `repsForLoad`), so Epley's drift past ~10 reps does not; a cap below
 * repMin (15 against a 15–25 range) would make every jump look infeasible. Never null for a
 * load > 0.
 */
function jumpE1RM(load: number, reps: number): number {
  const r = Math.min(reps, JUMP_MAX_REPS)
  return estimate1RM(load, r) ?? epley(load, r)
}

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

/** A session's working sets without its drop sets, unless drop sets are all it worked. */
function mainWorkingSets(sets: readonly WorkoutSet[]): WorkoutSet[] {
  const working = sets.filter(isWorking)
  return working.some((s) => s.kind !== 'drop') ? working.filter((s) => s.kind !== 'drop') : working
}

/**
 * A session's working (modal) load as `suggestNext` reads it: drop sets left out when the
 * session has other working sets. 100 × 10 then two drop sets at 70 worked at 100, not 70.
 */
export function mainWorkingLoad(sets: readonly WorkoutSet[]): number | null {
  return workingLoad(mainWorkingSets(sets))
}

export const floorTo = (v: number, s: number) => (s ? Number((Math.floor(v / s + 1e-9) * s).toFixed(3)) : v)
const roundTo = (v: number, s: number) => (s ? Number((Math.round(v / s) * s).toFixed(3)) : v)

/**
 * Deload target that always actually reduces the load by at least one step
 * and lands on the user's grid: floor(min(load·(1−pct), load − step)).
 * `inc` is the exercise increment in kg; with `units` = 'lb' the maths runs
 * on the lb grid (`stepFor('lb', inc)`).
 */
export function deloadTarget(load: number, inc: number, pct = 0.1, units: Units = 'kg', floor: DeloadFloor = 'hold'): number {
  if (load <= 0) return load
  const step = stepFor(units, inc)
  const v = toDisplay(load, units)
  const target = snapTo(Math.min(v * (1 - pct), v - step), step, 'floor')
  if (target > 0) return fromDisplayClean(target, units)
  // One step reaches zero: see DeloadFloor.
  if (floor === 'bodyweight') return 0
  if (floor === 'hold') return load
  const fine = units === 'lb' ? 1 : 0.5
  const light = snapTo(Math.min(v * (1 - pct), v - fine), fine, 'floor')
  return light > 0 ? fromDisplayClean(light, units) : load
}

export interface SuggestOptions {
  /** Clock for break detection (tests). */
  now?: number
  /** The user's unit: suggested loads are rounded to its grid. Default kg. */
  units?: Units
  /**
   * The empty bar (kg, settings) when the exercise is loaded on one (equipment 'barbell'):
   * deloads never suggest less. Omit for every other exercise.
   */
  barKg?: number
  /** What a deload does below one weight step (DeloadFloor). Default 'hold'. */
  deloadFloor?: DeloadFloor
}

/**
 * Rep target for one working set that was done for `prevReps` last time, under suggestion `s`.
 * At an unchanged load it is never lower than `prevReps`, except after a deload or a break.
 */
export function repTarget(s: Suggestion, prevReps: number, repMin: number, repMax: number): number {
  switch (s.kind) {
    case 'new':
    case 'weight':
      // A new load: the reps start over at the predicted target.
      return s.reps ?? repMin
    case 'deload':
      // Mixed loads keep every load, so the deload is in the reps only.
      return s.mixed ? Math.min(prevReps, repMin) : repMin
    case 'hold':
      return s.reason === 'break' || s.reason === 'top' ? prevReps : Math.max(prevReps, repMin)
    case 'reps': {
      const cap = s.reason === 'increment-too-big' ? repMax + 3 : repMax
      return prevReps < cap ? prevReps + 1 : prevReps
    }
  }
}

/** Fills in `perSet` (from each set's own reps) and the headline `reps` (the lowest target). */
function withTargets(s: Suggestion, reps: number[], repMin: number, repMax: number): Suggestion {
  const perSet = reps.map((r) => repTarget(s, r, repMin, repMax))
  return { ...s, reps: perSet.length ? Math.min(...perSet) : s.reps, perSet }
}

export function suggestNext(
  history: SessionSets[], // newest first
  repMin: number,
  repMax: number,
  incrementKg: number,
  opts: SuggestOptions | number = {},
): Suggestion {
  const { now = Date.now(), units = 'kg', barKg, deloadFloor } = typeof opts === 'number' ? { now: opts } : opts
  const last = history.find((h) => h.sets.some(isWorking))
  if (!last) return { kind: 'new', weightKg: null, reps: repMin }
  // Working sets that carry the plan (drop sets are paired and ghosted on their own).
  const main = mainWorkingSets(last.sets).sort((a, b) => a.index - b.index)
  const loads: number[] = []
  for (const s of main) {
    const w = s.weightKg ?? 0
    if (!loads.some((l) => Math.abs(l - w) < EPS)) loads.push(w)
  }
  const reps = main.map((s) => s.reps ?? 0)
  const inc = incrementKg || 2.5
  // Calendar days, as every date label and "N days ago" in the app counts them.
  const gapDays = calendarDaysBetween(last.completedAt, now)

  if (loads.length > 1) {
    const base = { mixed: true, weightKg: null, reps: null } as const
    if (gapDays > 20) return withTargets({ ...base, kind: 'deload', reason: 'break', gapDays }, reps, repMin, repMax)
    if (gapDays > 10) return withTargets({ ...base, kind: 'hold', reason: 'break', gapDays }, reps, repMin, repMax)
    if (reps.every((r) => r >= repMax)) return withTargets({ ...base, kind: 'hold', reason: 'top' }, reps, repMin, repMax)
    if (reps.some((r) => r < repMin)) return withTargets({ ...base, kind: 'hold' }, reps, repMin, repMax)
    return withTargets({ ...base, kind: 'reps' }, reps, repMin, repMax)
  }
  const load = loads[0]
  // A deload never goes below the empty bar (the bar on this unit's grid); a load at or under it stays.
  const bar = barKg != null && barKg > 0 ? barForUnits(barKg, units) : 0
  // The weight actually offered for a stored load: one logged in the other unit lands on this
  // unit's grid (154.32 lb → 152.5 lb), and a load at or over the bar never lands under it (a
  // 20 kg empty bar read in lb is 44.09 lb: the 45 lb bar, not 42.5).
  const offer = (kg: number) => {
    const snapped = snapForeignLoadKg(kg, units, inc)
    return bar > 0 && kg >= Math.min(bar, barKg!) - EPS ? Math.max(snapped, bar) : snapped
  }
  const target = (s: Suggestion) =>
    withTargets({ ...s, weightKg: s.weightKg == null ? null : offer(s.weightKg) }, reps, repMin, repMax)
  const lighter = (pct: number) => Math.max(deloadTarget(load, inc, pct, units, deloadFloor), Math.min(bar, load))

  // 0. Breaks
  if (gapDays > 20) {
    const pct = gapDays > 90 ? 0.3 : gapDays > 41 ? 0.2 : 0.1
    const w = load > 0 ? lighter(pct) : load
    // "Same weight" is judged on what is offered, so the copy matches the weight in the sets.
    const same = offer(w) >= offer(load) - EPS ? { sameLoad: true } : {}
    return target({ kind: 'deload', reason: 'break', weightKg: w, reps: repMin, gapDays, ...same })
  }
  if (gapDays > 10) return target({ kind: 'hold', reason: 'break', weightKg: load, reps: null, gapDays })

  // 1. Top of the range everywhere → add load if feasible.
  if (reps.every((r) => r >= repMax)) {
    // Bodyweight exercises (load ≤ 0 = strict/assisted): progress by reps or reduced assistance.
    const step = stepFor(units, inc)
    const next = fromDisplayClean(roundTo(toDisplay(load, units) + step, step), units)
    if (load <= 0) return target({ kind: 'weight', weightKg: next, reps: repMin })
    const e1 = Math.max(...reps.map((r) => jumpE1RM(load, r)))
    const predicted = repsForLoad(e1, next)
    if (predicted >= repMin || Math.min(...reps) >= repMax + 3) {
      return target({ kind: 'weight', weightKg: next, reps: Math.max(repMin, Math.min(repMax, Math.floor(predicted))) })
    }
    return target({ kind: 'reps', reason: 'increment-too-big', weightKg: load, reps: null })
  }

  // 2/3. Below the range
  if (reps.some((r) => r < repMin)) {
    const prev = history.slice(history.indexOf(last) + 1).find((h) => h.sets.some(isWorking))
    // Drop sets are not the working load (100 × 5 then drops at 70 worked at 100).
    const prevMain = prev ? mainWorkingSets(prev.sets) : []
    const prevLoad = workingLoad(prevMain)
    const prevBelow =
      prevLoad != null &&
      Math.abs(prevLoad - load) < EPS &&
      prevMain.filter((s) => Math.abs((s.weightKg ?? 0) - load) < EPS).some((s) => (s.reps ?? 0) < repMin)
    if (prevBelow && load > 0) {
      const w = lighter(0.1)
      // Already at the empty bar there is nothing lighter to load: hold it and rebuild the reps.
      if (offer(w) < offer(load) - EPS) return target({ kind: 'deload', reason: 'misses', weightKg: w, reps: repMin })
    }
    return target({ kind: 'hold', weightKg: load, reps: null })
  }

  // 4. Rep progression per set
  return target({ kind: 'reps', weightKg: load, reps: null })
}

const INCREMENT_CANDIDATES = [5, 2.5, 2, 1.25, 1, 0.5]

/**
 * The weight step for an exercise without a step of the lifter's own: its default, unless the
 * loads of the latest session are not on that grid (12.5 kg dumbbells with a default of 2). Then
 * the step closest to the default that holds them (2.5), so ± and suggestions land on weights
 * that exist (12.5 → 15, not 14.5).
 */
export function inferIncrementKg(defaultKg: number, loadsKg: readonly number[], units: Units = 'kg'): number {
  const loads = loadsKg.map((l) => Math.abs(l)).filter((l) => l > 0)
  const fits = (inc: number) => {
    const step = stepFor(units, inc)
    return loads.every((l) => {
      const q = toDisplay(l, units) / step
      return Math.abs(q - Math.round(q)) < 0.02
    })
  }
  if (!loads.length || !(defaultKg > 0) || fits(defaultKg)) return defaultKg
  const near = [...INCREMENT_CANDIDATES].sort(
    (a, b) => Math.abs(Math.log(a / defaultKg)) - Math.abs(Math.log(b / defaultKg)) || a - b,
  )
  return near.find(fits) ?? defaultKg
}
