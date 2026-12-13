/**
 * v3 (c): active-kcal estimates for activities (V3-SPEC §6.2, X4; [act §4]). Pure: no Dexie, no
 * React; every input is a parameter. Estimates are computed on read and never stored, so a
 * corrected Compendium row fixes old entries too.
 *
 * One convention with the lifting estimate (core/energy): ACTIVE kcal = (MET − 1) × kg × h.
 *
 * Sources, in priority order (the headline is the first one available):
 *  1. typed by the lifter (`Activity.kcal`);
 *  2. a device's active kcal (`metrics.kcalActive`);
 *  3. a device's total made active (`metrics.kcalTotal − kg × h`, X4);
 *  4. an estimate:
 *     - run: from speed (distance / time) over the Compendium running anchors (§6.2);
 *     - treadmill: the same level cost per segment plus the ACSM grade term;
 *     - heart rate (Keytel 2005) for continuous types (run, treadmill, other) when the profile has
 *       sex and birth year, there are ≥ 10 min of heart rate and the average is ≥ 90 bpm;
 *     - tennis and jump rope with heart rate: the mean of the MET and heart-rate estimates (wrist HR
 *       is least accurate in racket sports [reported]);
 *     - the Compendium value by type (tennis variant and mode, rope cadence, "other" intensity,
 *       a run without speed: 12020).
 * Every available estimate is returned side by side (`ActivityEnergy.estimates`) for the calorie
 * sheet, so a 30 % gap from Garmin is visible rather than hidden.
 *
 * Evidence: the MET rows are checked against the official 2024 Compendium (data/compendium.ts).
 * The Keytel coefficients and the two ACSM equations are [reported] (secondary sources; PubMed
 * served only a browser check to this build, 9 Dec 2026).
 */
import { COMPENDIUM, OLDER_ADULT_AGE, RUNNING_ANCHORS, RUN_SPEED_MAX_KMH, RUN_SPEED_MIN_KMH, type CompendiumRow } from '@/data/compendium'
import { ACTIVITY_CATALOG, type ActivityCalorieRule } from '@/data/activities'
import { DEFAULT_BODYWEIGHT_KG, deviceActiveKcal } from './energy'
import { activityTypeOf } from './kinds'
import type { Activity, ActivityIntensity, Profile, TreadmillSegment } from './types'

/* ───────────────────────── Methods and bands ───────────────────────── */

/**
 * How a number was made (the calorie sheet's label, §10.1 row 4):
 *  - typed: typed by the lifter;
 *  - device: Garmin's number (active as stated, or the total with resting removed);
 *  - pace: a run from its speed ("from pace");
 *  - treadmill: treadmill speed and incline ("from pace" plus the incline);
 *  - heart-rate: Keytel ("from heart rate");
 *  - met-hr: the mean of the type value and heart rate (tennis, jump rope);
 *  - type: the Compendium value by type ("by activity type").
 */
export type EnergyMethod = 'typed' | 'device' | 'pace' | 'treadmill' | 'heart-rate' | 'met-hr' | 'type'

/** "Likely range" half-widths (§6.2). Typed and device numbers have none. */
export const ENERGY_BANDS = {
  runSpeed: 0.15,
  treadmillGradeOrWalk: 0.2,
  heartRate: 0.25,
  tennisOrRope: 0.3,
  otherOrNoSpeed: 0.35,
} as const

/** Entries shorter than this show their estimate without a band ([act §11] 19). */
export const NO_BAND_UNDER_SEC = 5 * 60
/** Shorter entries are rejected by the form; no estimate is made ([act §11] 19). */
export const MIN_ACTIVITY_SEC = 60

/** Keytel gates (§6.2). */
export const KEYTEL_MIN_HR = 90
export const KEYTEL_MIN_SEC = 10 * 60

export interface KcalEstimate {
  method: EnergyMethod
  /** Active kcal for display: estimates rounded to 5, typed and device numbers to 1. */
  kcal: number
  /** Unrounded active kcal: sums add these. */
  exact: number
  /** Likely range (§6.2), null for typed and device numbers and for entries under 5 min. */
  low: number | null
  high: number | null
  band: number | null
  /** The MET behind a MET estimate (time-weighted for treadmill segments; the type's MET for met-hr). */
  met?: number
  /** Compendium codes used (two anchors for an interpolated speed). */
  codes?: string[]
  /** Built on a row not checked at the official source: the sheet says "approximate" (decision 4). */
  approximate: boolean
  /** device: the source stated active kcal, or its total was made active (X4). */
  deviceBasis?: 'active' | 'total'
  /** device: the total as reported (resting included), shown raw in the sheet (X4, §7.8). */
  rawTotal?: number
}

/** Why there is no heart-rate estimate (the sheet's one-line hint), or 'used'. */
export type HeartRateStatus = 'used' | 'no-hr' | 'no-profile' | 'too-short' | 'too-low'

export interface ActivityEnergy {
  /** The number shown (priority above); null under 1 min. */
  headline: KcalEstimate | null
  /** Every available number, headline first: typed, device, then the estimates (the calorie sheet). */
  estimates: KcalEstimate[]
  /** The bodyweight used, and whether it was the 75 kg default (the v2 "log your bodyweight" prompt). */
  bodyweight: { kg: number; assumed: boolean }
  heartRate: HeartRateStatus
  /**
   * The profile says 60 or older: the 2024 Adult Compendium covers ages 19–59, and the Older Adult
   * Compendium has no rows for these activities, so the sheet notes it (§17 decision 7).
   */
  ageNote: boolean
}

export interface EnergyContext {
  /** The logged bodyweight for the activity's day (progress/lib/bodyweight `bwAt`), else null. */
  bodyweightKg?: number | null
  profile?: Profile | null
  /**
   * Seconds of heart rate behind the average (a series' non-zero samples, phase 2b). Default: the
   * whole duration when an average is known (a typed or device average covers the session).
   */
  hrSeconds?: number
}

/* ───────────────────────── Small helpers ───────────────────────── */

const round5 = (v: number) => Math.round(v / 5) * 5
const kgOf = (kg: number | null | undefined) => (kg != null && kg > 25 ? kg : DEFAULT_BODYWEIGHT_KG)
const finite = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v)
const metKcal = (met: number, kg: number, sec: number) => Math.max(0, met - 1) * kg * (Math.max(0, sec) / 3600)

function estimate(method: EnergyMethod, exact: number, band: number | null, durationSec: number, extra: Partial<KcalEstimate> = {}): KcalEstimate {
  const b = band != null && durationSec >= NO_BAND_UNDER_SEC ? band : null
  return {
    method,
    exact,
    kcal: round5(exact),
    low: b != null ? round5(exact * (1 - b)) : null,
    high: b != null ? round5(exact * (1 + b)) : null,
    band: b,
    approximate: false,
    ...extra,
  }
}

const rowsApproximate = (rows: readonly CompendiumRow[]) => rows.some((r) => !r.checked)
const codesOf = (rows: readonly CompendiumRow[]) => rows.flatMap((r) => (r.code ? [r.code] : []))

/* ───────────────────────── Running ───────────────────────── */

export interface MetPick {
  met: number
  rows: CompendiumRow[]
}

/**
 * Level running MET at `speedKmh` (§6.2): piecewise-linear over the Compendium anchors, clamped to
 * 7.32–17.70 km/h; below 7.32 km/h it is 12020 jogging (7.5), the floor.
 */
export function runningMet(speedKmh: number): MetPick {
  if (!(speedKmh >= RUN_SPEED_MIN_KMH)) return { met: COMPENDIUM.jogGeneral.met, rows: [COMPENDIUM.jogGeneral] }
  const rowOf = (code: string) => Object.values(COMPENDIUM).find((r) => r.code === code)!
  const v = Math.min(speedKmh, RUN_SPEED_MAX_KMH)
  for (let i = 1; i < RUNNING_ANCHORS.length; i++) {
    const a = RUNNING_ANCHORS[i - 1]
    const b = RUNNING_ANCHORS[i]
    if (v <= b.kmh) {
      if (v === a.kmh) return { met: a.met, rows: [rowOf(a.code)] }
      if (v === b.kmh) return { met: b.met, rows: [rowOf(b.code)] }
      const f = (v - a.kmh) / (b.kmh - a.kmh)
      return { met: a.met + f * (b.met - a.met), rows: [rowOf(a.code), rowOf(b.code)] }
    }
  }
  const last = RUNNING_ANCHORS[RUNNING_ANCHORS.length - 1]
  return { met: last.met, rows: [rowOf(last.code)] }
}

/** m/min from km/h. */
const mPerMin = (kmh: number) => (kmh * 1000) / 60

/**
 * The vertical term of the ACSM running equation, as MET: 0.9 · v · grade / 3.5 (v in m/min,
 * grade as a fraction) [reported]. A decline adds nothing (the equation is for level and uphill).
 */
export const runGradeMet = (speedKmh: number, inclinePct: number): number =>
  inclinePct > 0 && speedKmh > 0 ? (0.9 * mPerMin(speedKmh) * (inclinePct / 100)) / 3.5 : 0

/**
 * The ACSM walking equation as MET: (0.1 · v + 1.8 · v · grade + 3.5) / 3.5, v in m/min
 * ([reported]; valid at about 50–100 m/min). Only for a stored treadmill `variant: 'walk'`: this
 * build offers no walking variant (decision 15). A decline adds nothing.
 */
export const walkMet = (speedKmh: number, inclinePct: number): number => {
  const v = mPerMin(Math.max(0, speedKmh))
  return (0.1 * v + 1.8 * v * (Math.max(0, inclinePct) / 100) + 3.5) / 3.5
}

/** MET of one treadmill segment: level running (Compendium) + the ACSM grade term, or walking. */
export function treadmillSegmentMet(seg: Pick<TreadmillSegment, 'speedKmh' | 'inclinePct'>, variant?: string): MetPick {
  if (variant === 'walk') return { met: walkMet(seg.speedKmh, seg.inclinePct), rows: [] }
  const level = runningMet(seg.speedKmh)
  return { met: level.met + runGradeMet(seg.speedKmh, seg.inclinePct), rows: level.rows }
}

/**
 * The treadmill segments an estimate runs over: the stored ones (one segment covers the whole
 * entry), else one segment from distance / time at 0 %. Empty when there is no speed.
 */
export function treadmillSegmentsOf(a: Pick<Activity, 'segments' | 'durationSec' | 'distanceM'>): TreadmillSegment[] {
  const segs = (a.segments ?? []).filter((s) => finite(s.speedKmh) && s.speedKmh > 0 && finite(s.durationSec) && s.durationSec >= 0)
  if (segs.length === 1) return [{ ...segs[0], inclinePct: finite(segs[0].inclinePct) ? segs[0].inclinePct : 0, durationSec: a.durationSec }]
  if (segs.length > 1) return segs.map((s) => ({ ...s, inclinePct: finite(s.inclinePct) ? s.inclinePct : 0 }))
  const speed = speedKmhOf(a)
  return speed ? [{ durationSec: a.durationSec, speedKmh: speed, inclinePct: 0 }] : []
}

/** Average speed from distance and moving time, km/h; null without both. */
export function speedKmhOf(a: Pick<Activity, 'distanceM' | 'durationSec'>): number | null {
  return finite(a.distanceM) && a.distanceM > 0 && a.durationSec > 0 ? a.distanceM / 1000 / (a.durationSec / 3600) : null
}

/* ───────────────────────── Tennis, jump rope, other ───────────────────────── */

/**
 * Tennis (§6.2): singles match 8.0 (15690); practice, either variant, 6.8 (15675); doubles match
 * 6.0 (15680), 4.5 (15685) when marked light or effort ≤ 3. The doubles mapping is [design].
 * Missing mode = match; missing variant = 15675 (general, moderate).
 */
export function tennisRow(a: Pick<Activity, 'variant' | 'mode' | 'intensity' | 'effort'>): CompendiumRow {
  if (a.mode === 'practice') return COMPENDIUM.tennisGeneralModerate
  if (a.variant === 'singles') return COMPENDIUM.tennisSingles
  if (a.variant === 'doubles') {
    const light = a.intensity === 'light' || (finite(a.effort) && a.effort <= 3)
    return light ? COMPENDIUM.tennisDoublesLight : COMPENDIUM.tennisDoubles
  }
  return COMPENDIUM.tennisGeneralModerate
}

/** Work seconds of a jump-rope entry: the typed work time, else the whole duration (rest = 0 kcal). */
export function ropeWorkSec(a: Pick<Activity, 'jumps' | 'durationSec'>): number {
  const w = a.jumps?.workSec
  return finite(w) && w > 0 ? Math.min(w, a.durationSec > 0 ? a.durationSec : w) : Math.max(0, a.durationSec)
}

/** Skips per minute of work time, null without a count. */
export function ropeCadence(a: Pick<Activity, 'jumps' | 'durationSec'>): number | null {
  const n = a.jumps?.count
  const sec = ropeWorkSec(a)
  return finite(n) && n > 0 && sec > 0 ? n / (sec / 60) : null
}

/**
 * Jump rope (§6.2): double-unders 10.0 (15554); cadence ≥ 120 12.3 (15550); 100–119 or unknown
 * 11.8 (15551); < 100 8.3 (15552).
 */
export function jumpRopeRow(a: Pick<Activity, 'jumps' | 'durationSec'>): CompendiumRow {
  if (a.jumps?.doubleUnders) return COMPENDIUM.ropeDoubleUnder
  const c = ropeCadence(a)
  if (c == null) return COMPENDIUM.ropeModerate
  if (c >= 120) return COMPENDIUM.ropeFast
  if (c >= 100) return COMPENDIUM.ropeModerate
  return COMPENDIUM.ropeSlow
}

/** Effort 0–10 → intensity ([act §4.6]): 0–2 light, 3–4 moderate, ≥ 5 vigorous. */
export function intensityFromEffort(effort: number | null | undefined): ActivityIntensity | null {
  if (!finite(effort)) return null
  return effort <= 2 ? 'light' : effort <= 4 ? 'moderate' : 'vigorous'
}

/** "Other" by intensity (design values): the typed intensity, else from effort, else moderate. */
export function otherRow(a: Pick<Activity, 'intensity' | 'effort'>): CompendiumRow {
  const i = a.intensity ?? intensityFromEffort(a.effort) ?? 'moderate'
  return i === 'light' ? COMPENDIUM.otherLight : i === 'vigorous' ? COMPENDIUM.otherVigorous : COMPENDIUM.otherModerate
}

/* ───────────────────────── Heart rate (Keytel 2005) ───────────────────────── */

/** Age in whole years in the calendar year of `at` (the profile keeps only a birth year). */
export function ageAt(birthYear: number | null | undefined, at: number): number | null {
  if (!finite(birthYear) || birthYear < 1900) return null
  const age = new Date(at).getFullYear() - Math.round(birthYear)
  return age >= 10 && age <= 110 ? age : null
}

/**
 * Keytel et al. 2005, without VO2max [reported]: gross kJ/min
 *  men   −55.0969 + 0.6309·HR + 0.1988·kg + 0.2017·age
 *  women −20.4022 + 0.4472·HR − 0.1263·kg + 0.074·age
 * ÷ 4.184 → kcal/min; minus kg/60 (the 1-MET resting allowance) → active, floored at 0.
 */
export function keytelActiveKcalPerMin(hr: number, kg: number, age: number, sex: 'male' | 'female'): number {
  const kj = sex === 'male' ? -55.0969 + 0.6309 * hr + 0.1988 * kg + 0.2017 * age : -20.4022 + 0.4472 * hr - 0.1263 * kg + 0.074 * age
  return Math.max(0, kj / 4.184 - kg / 60)
}

/** The average heart rate behind an activity: typed, else the device's. */
export function hrAvgOf(a: Pick<Activity, 'hrAvg' | 'metrics'>): number | null {
  if (finite(a.hrAvg) && a.hrAvg > 0) return a.hrAvg
  const m = a.metrics?.hrAvg
  return finite(m) && m > 0 ? m : null
}

/** The Keytel estimate when its gates pass, else why not. */
export function keytelEstimate(
  a: Pick<Activity, 'hrAvg' | 'metrics' | 'durationSec' | 'startedAt'>,
  kg: number,
  ctx: EnergyContext,
): { kcal: number } | { status: Exclude<HeartRateStatus, 'used'> } {
  const hr = hrAvgOf(a)
  if (hr == null) return { status: 'no-hr' }
  const sex = ctx.profile?.sex
  const age = ageAt(ctx.profile?.birthYear, a.startedAt)
  if ((sex !== 'male' && sex !== 'female') || age == null) return { status: 'no-profile' }
  const hrSec = ctx.hrSeconds ?? a.durationSec
  if (!(hrSec >= KEYTEL_MIN_SEC)) return { status: 'too-short' }
  if (hr < KEYTEL_MIN_HR) return { status: 'too-low' }
  return { kcal: keytelActiveKcalPerMin(hr, kg, age, sex) * (a.durationSec / 60) }
}

/* ───────────────────────── The estimate ───────────────────────── */

/** The type's own estimate (no device, no heart rate), with its band. Null when there is nothing to estimate. */
function typeEstimate(rule: ActivityCalorieRule, a: Activity, kg: number): KcalEstimate | null {
  const sec = Math.max(0, a.durationSec)
  switch (rule) {
    case 'run-speed': {
      const speed = speedKmhOf(a)
      if (speed != null) {
        const p = runningMet(speed)
        return estimate('pace', metKcal(p.met, kg, sec), ENERGY_BANDS.runSpeed, sec, { met: p.met, codes: codesOf(p.rows), approximate: rowsApproximate(p.rows) })
      }
      const r = COMPENDIUM.jogGeneral
      return estimate('type', metKcal(r.met, kg, sec), ENERGY_BANDS.otherOrNoSpeed, sec, { met: r.met, codes: codesOf([r]), approximate: !r.checked })
    }
    case 'treadmill': {
      const segs = treadmillSegmentsOf(a)
      if (!segs.length) {
        const r = COMPENDIUM.jogGeneral
        return estimate('type', metKcal(r.met, kg, sec), ENERGY_BANDS.otherOrNoSpeed, sec, { met: r.met, codes: codesOf([r]), approximate: !r.checked })
      }
      let kcal = 0
      let metSec = 0
      let segSec = 0
      const rows: CompendiumRow[] = []
      for (const s of segs) {
        const p = treadmillSegmentMet(s, a.variant)
        kcal += metKcal(p.met, kg, s.durationSec)
        metSec += p.met * s.durationSec
        segSec += s.durationSec
        for (const r of p.rows) if (!rows.includes(r)) rows.push(r)
      }
      const graded = a.variant === 'walk' || segs.some((s) => s.inclinePct > 0)
      return estimate('treadmill', kcal, graded ? ENERGY_BANDS.treadmillGradeOrWalk : ENERGY_BANDS.runSpeed, sec, {
        met: segSec > 0 ? metSec / segSec : undefined,
        codes: codesOf(rows),
        approximate: rowsApproximate(rows),
      })
    }
    case 'tennis': {
      const r = tennisRow(a)
      return estimate('type', metKcal(r.met, kg, sec), ENERGY_BANDS.tennisOrRope, sec, { met: r.met, codes: codesOf([r]), approximate: !r.checked })
    }
    case 'jump-rope': {
      const r = jumpRopeRow(a)
      return estimate('type', metKcal(r.met, kg, ropeWorkSec(a)), ENERGY_BANDS.tennisOrRope, sec, { met: r.met, codes: codesOf([r]), approximate: !r.checked })
    }
    case 'other-intensity': {
      const r = otherRow(a)
      return estimate('type', metKcal(r.met, kg, sec), ENERGY_BANDS.otherOrNoSpeed, sec, { met: r.met, codes: codesOf([r]), approximate: !r.checked })
    }
  }
}

/**
 * Every calorie number for an activity, and the headline (§6.2, X4). `ctx.bodyweightKg`: the
 * logged bodyweight for the activity's day (else the 75 kg default, flagged).
 */
export function activityEnergy(a: Activity, ctx: EnergyContext = {}): ActivityEnergy {
  const kg = kgOf(ctx.bodyweightKg)
  const bodyweight = { kg, assumed: !(ctx.bodyweightKg != null && ctx.bodyweightKg > 25) }
  const age = ageAt(ctx.profile?.birthYear, a.startedAt)
  const ageNote = age != null && age >= OLDER_ADULT_AGE
  const def = ACTIVITY_CATALOG[activityTypeOf(a)]
  const sec = Math.max(0, a.durationSec)
  if (!(sec >= MIN_ACTIVITY_SEC)) return { headline: null, estimates: [], bodyweight, heartRate: 'no-hr', ageNote }

  const out: KcalEstimate[] = []
  // 1. typed
  if (finite(a.kcal) && a.kcal >= 0) {
    out.push({ method: 'typed', exact: a.kcal, kcal: Math.round(a.kcal), low: null, high: null, band: null, approximate: false })
  }
  // 2–3. device (X4: active as stated, else the total made active)
  const device = deviceActiveKcal(a.metrics, kg, sec)
  if (device != null) {
    const stated = a.metrics?.kcalActive != null && finite(a.metrics.kcalActive)
    out.push({
      method: 'device',
      exact: device,
      kcal: Math.round(device),
      low: null,
      high: null,
      band: null,
      approximate: false,
      deviceBasis: stated ? 'active' : 'total',
      ...(finite(a.metrics?.kcalTotal) ? { rawTotal: a.metrics!.kcalTotal } : {}),
    })
  }
  // 4. estimates
  const own = typeEstimate(def.calorieRule, a, kg)
  const hr = keytelEstimate(a, kg, ctx)
  const heartRate: HeartRateStatus = 'kcal' in hr ? 'used' : hr.status
  const estimates: KcalEstimate[] = []
  if ('kcal' in hr) {
    const keytel = estimate('heart-rate', hr.kcal, ENERGY_BANDS.heartRate, sec)
    if (def.continuous) {
      // Speed leads when there is one (HR is the cross-check); otherwise heart rate leads.
      const speedLed = own && (own.method === 'pace' || own.method === 'treadmill')
      if (speedLed) estimates.push(own, keytel)
      else estimates.push(keytel, ...(own ? [own] : []))
    } else if (own) {
      const mean = estimate('met-hr', (own.exact + hr.kcal) / 2, ENERGY_BANDS.tennisOrRope, sec, { met: own.met, codes: own.codes, approximate: own.approximate })
      estimates.push(mean, own, keytel)
    }
  } else if (own) estimates.push(own)
  out.push(...estimates)
  return { headline: out[0] ?? null, estimates: out, bodyweight, heartRate, ageNote }
}

/** The headline active kcal (unrounded, for sums), or null (X4: active added to active). */
export const activityActiveKcal = (a: Activity, ctx: EnergyContext = {}): number | null => activityEnergy(a, ctx).headline?.exact ?? null
