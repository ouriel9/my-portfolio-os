/**
 * 3.1.0: the session effort worked out from heart rate (docs/v31-research/tennis-hr-effort.md,
 * V3-SPEC §18). Pure: no reads or writes, no clock beyond the `at` it is given.
 *
 *  - Each second with a reading becomes an intensity: the share of the heart-rate reserve (Karvonen)
 *    when the profile has the lifter's own maximum and resting HR, else estimated from the share of
 *    the maximum, %HRR ≈ (%HRmax − 37) / 0.64 (Swain 1994; the same correspondence as the ACSM table).
 *  - The intensity becomes a CR-10 value through the ACSM intensity table (`HRR_TO_CR10`).
 *  - The session's effort is the mean of those seconds, rounded to a whole number on the app's 0–10
 *    scale; its load is the unrounded mean × the moving minutes, the unit of session-RPE load.
 *  - The time in zones uses the five zones the heart-rate chart draws (`zoneLowerBounds`).
 *
 * The rating by feel (`Activity.effort`) is never changed or blended: `countedEffort` says which of
 * the two the weekly load uses (feel first, heart rate when there is no rating, research §7.4).
 */
import { isEffort } from './effort'
import { isGarminStrengthLabel, zoneLowerBounds, zoneProfile } from './importMap'
import type { Activity, Profile } from './types'

/** At least this many seconds of readings (the Keytel calorie estimate's floor too). */
export const HR_EFFORT_MIN_SEC = 10 * 60
/** Readings must cover at least this share of the moving time. */
export const HR_EFFORT_MIN_COVERAGE = 0.5
/** Under this share the effort is flagged approximate. */
export const HR_EFFORT_GOOD_COVERAGE = 0.8
/**
 * A gap of up to this many seconds between two readings is filled in a straight line before anything is
 * worked out. The import fills by the series' own spacing (`hrFillGapSec`), but a series stored before
 * it was filled only up to 10 s, and a Health Connect series may hold one reading every 15–60 s (its
 * sample spacing from Garmin is not documented); heart rate moves little within a minute. Longer gaps
 * stay missing (research §4).
 */
export const HR_EFFORT_FILL_SEC = 60
/** Filled seconds above this share of the time with heart rate: the series was sparse (approximate). */
export const HR_EFFORT_SPARSE_SHARE = 0.2
/** Readings above the maximum (by more than `ABOVE_MAX_MARGIN` bpm) for this long: the maximum looks low. */
export const ABOVE_MAX_SEC = 30
export const ABOVE_MAX_MARGIN = 2

/** %HRmax → %HRR without a resting HR (Swain et al. 1994): (%HRmax − 0.37) / 0.64. */
export const HRMAX_TO_HRR = { intercept: 0.37, slope: 0.64 } as const

/**
 * %HRR (0–1) → CR-10, piecewise linear: ACSM very light < 30 %, light 30–39 %, moderate 40–59 %,
 * vigorous 60–89 %, near-maximal ≥ 90 % (Garber 2011) on Foster's CR-10 words (research §3.2):
 * very light 0–1, light 2, moderate 3–4, vigorous 5–7, near-maximal 8–10. Each band edge sits half-way
 * between two whole values (30 % → 1.5, 40 % → 2.5, 60 % → 4.5, 90 % → 7.5), so the whole effort the
 * app shows always falls inside the band's own words.
 */
export const HRR_TO_CR10: ReadonlyArray<readonly [number, number]> = [
  [0, 0],
  [0.3, 1.5],
  [0.4, 2.5],
  [0.6, 4.5],
  [0.9, 7.5],
  [1, 10],
]

const clamp01 = (v: number) => Math.min(1, Math.max(0, v))

/** CR-10 of an intensity given as a share of the heart-rate reserve (clamped to 0–1). */
export function cr10FromHrr(f: number): number {
  if (!Number.isFinite(f)) return 0
  const x = clamp01(f)
  for (let i = 1; i < HRR_TO_CR10.length; i++) {
    const [x0, y0] = HRR_TO_CR10[i - 1]
    const [x1, y1] = HRR_TO_CR10[i]
    if (x <= x1) return y0 + ((x - x0) / (x1 - x0)) * (y1 - y0)
  }
  return HRR_TO_CR10[HRR_TO_CR10.length - 1][1]
}

/** The share of the heart-rate reserve of one reading: Karvonen with a resting HR, else from %HRmax. Clamped to 0–1. */
export function hrrShare(bpm: number, maxHr: number, restingHr: number | null | undefined): number {
  if (!(bpm > 0) || !(maxHr > 0)) return 0
  if (restingHr != null && restingHr > 0 && restingHr < maxHr) return clamp01((bpm - restingHr) / (maxHr - restingHr))
  return clamp01((bpm / maxHr - HRMAX_TO_HRR.intercept) / HRMAX_TO_HRR.slope)
}

/** Why no effort can be worked out. */
export type HrEffortMissing = 'no-hr' | 'too-short' | 'gaps' | 'no-max'
/** Why a worked-out effort is approximate. */
export type HrEffortNote = 'age-max' | 'no-rest' | 'gaps' | 'sparse' | 'max-exceeded'

export interface HrEffortOk {
  status: 'ok'
  /** Whole 0–10 (the app's effort scale). */
  effort: number
  /** The unrounded mean CR-10 (sums and the load use it). */
  exact: number
  /** exact × moving minutes: the unit of session-RPE load. */
  load: number
  /** Seconds in zones 1–5 (the chart's zones); readings under zone 1 are in `belowSec`. */
  zoneSec: number[]
  belowSec: number
  /** Seconds with a reading, and their share of the moving time (capped at 1). */
  hrSec: number
  coverage: number
  avg: number
  peak: number
  maxHr: number
  maxSource: 'profile' | 'age'
  /** The resting HR used, or null (then the intensity is estimated from %HRmax). */
  restingHr: number | null
  basis: 'reserve' | 'max'
  /** The zone lower bounds 1–5 and the maximum (6 numbers, bpm). */
  bounds: number[]
  /** Edwards' summated-zone TRIMP (zone minutes × 1–5), for comparison with the literature. */
  edwards: number
  /** Seconds more than `ABOVE_MAX_MARGIN` bpm above the maximum. */
  aboveMaxSec: number
  approximate: boolean
  notes: HrEffortNote[]
}

export interface HrEffortNone {
  status: 'none'
  reason: HrEffortMissing
  hrSec: number
  coverage: number
}

export type HrEffortResult = HrEffortOk | HrEffortNone

export interface HrEffortInput {
  /** 1 Hz readings over the activity; 0 = no reading. */
  bpm: readonly number[] | null | undefined
  /** The activity's moving seconds (the load's minutes, as session RPE). */
  durationSec: number
  profile: Profile | null | undefined
  /** When the activity happened (epoch ms): the age for an estimated maximum. */
  at: number
  /** Garmin's resting heart rate of that day (`SessionMetrics.hrRest`): used when the profile has none. */
  measuredRest?: number | null
}

/**
 * The series with every gap of up to `maxGap` seconds between two readings filled in a straight line
 * (leading and trailing gaps stay empty), and how many seconds were filled.
 */
export function fillHrGaps(bpm: readonly number[], maxGap = HR_EFFORT_FILL_SEC): { bpm: number[]; filled: number } {
  const out = bpm.map((v) => (v > 0 ? v : 0))
  let filled = 0
  let prev = -1
  for (let j = 0; j < out.length; j++) {
    if (!(out[j] > 0)) continue
    if (prev >= 0 && j - prev > 1 && j - prev <= maxGap) {
      for (let k = prev + 1; k < j; k++) out[k] = out[prev] + ((out[j] - out[prev]) * (k - prev)) / (j - prev)
      filled += j - prev - 1
    }
    prev = j
  }
  return { bpm: out, filled }
}

/**
 * Whether an activity takes an effort from heart rate: every activity but lifting. Spotter's lifting
 * sessions are not activities; a Garmin Strength record that found no session to join is one, and heart
 * rate under-reads resistance training (research §7.2), so it keeps its rating by feel only.
 */
export const hrEffortApplies = (a: Pick<Activity, 'type' | 'label'>): boolean => !(a.type === 'other' && isGarminStrengthLabel(a.label))

/** The effort from heart rate, or why there is none (research §7.1). */
export function hrEffort({ bpm: raw, durationSec, profile, at, measuredRest }: HrEffortInput): HrEffortResult {
  const { bpm, filled } = fillHrGaps(raw ?? [])
  let hrSec = 0
  for (const v of bpm) if (v > 0) hrSec++
  const base = durationSec > 0 ? durationSec : bpm.length
  const coverage = base > 0 ? Math.min(1, hrSec / base) : 0
  const none = (reason: HrEffortMissing): HrEffortNone => ({ status: 'none', reason, hrSec, coverage })
  if (!hrSec) return none('no-hr')
  if (hrSec < HR_EFFORT_MIN_SEC) return none('too-short')
  if (coverage < HR_EFFORT_MIN_COVERAGE) return none('gaps')
  const { maxHr, restingHr } = zoneProfile(profile ?? {}, at, measuredRest)
  if (maxHr == null) return none('no-max')
  const maxSource: HrEffortOk['maxSource'] = profile?.maxHr != null && Math.round(profile.maxHr) === maxHr ? 'profile' : 'age'

  const lower = zoneLowerBounds(maxHr, restingHr)
  const bounds = [...lower, maxHr]
  const zoneSec = [0, 0, 0, 0, 0]
  let belowSec = 0
  let sum = 0
  let hrTotal = 0
  let peak = 0
  let aboveMaxSec = 0
  for (const v of bpm) {
    if (!(v > 0)) continue
    sum += cr10FromHrr(hrrShare(v, maxHr, restingHr))
    hrTotal += v
    if (v > peak) peak = v
    if (v > maxHr + ABOVE_MAX_MARGIN) aboveMaxSec++
    let z = -1
    for (let k = 4; k >= 0; k--) {
      if (v >= lower[k]) {
        z = k
        break
      }
    }
    if (z >= 0) zoneSec[z]++
    else belowSec++
  }
  const exact = sum / hrSec
  const minutes = Math.max(0, durationSec) / 60
  const notes: HrEffortNote[] = []
  if (maxSource === 'age') notes.push('age-max')
  if (restingHr == null) notes.push('no-rest')
  if (coverage < HR_EFFORT_GOOD_COVERAGE) notes.push('gaps')
  if (filled > HR_EFFORT_SPARSE_SHARE * hrSec) notes.push('sparse')
  if (aboveMaxSec >= ABOVE_MAX_SEC) notes.push('max-exceeded')
  return {
    status: 'ok',
    effort: Math.min(10, Math.max(0, Math.round(exact))),
    exact,
    load: exact * minutes,
    zoneSec,
    belowSec,
    hrSec,
    coverage,
    avg: Math.round(hrTotal / hrSec),
    peak,
    maxHr,
    maxSource,
    restingHr,
    basis: restingHr != null ? 'reserve' : 'max',
    bounds,
    edwards: zoneSec.reduce((t, s, i) => t + (s / 60) * (i + 1), 0),
    aboveMaxSec,
    approximate: notes.length > 0,
    notes,
  }
}

/* ───────────────────────── Which effort counts (research §7.4) ───────────────────────── */

export type EffortBasis = 'feel' | 'hr'

export interface CountedEffort {
  basis: EffortBasis
  /** The rating by feel (whole), or the unrounded heart-rate effort. */
  value: number
  /** value × moving minutes; null without a duration. */
  load: number | null
}

/**
 * The effort an entry's load counts: the rating by feel when there is one (session RPE, valid across
 * lifting and activities), else the heart-rate effort; null when neither exists.
 */
export function countedEffort(feel: number | null | undefined, hr: HrEffortResult | null | undefined, durationSec: number): CountedEffort | null {
  const min = durationSec > 0 ? durationSec / 60 : null
  if (isEffort(feel)) return { basis: 'feel', value: feel, load: min != null ? feel * min : null }
  if (hr?.status === 'ok') return { basis: 'hr', value: hr.exact, load: min != null ? hr.exact * min : null }
  return null
}
