/**
 * v3 (c): distance, speed and pace in both units (V3-SPEC §6.1, §4.1 `distanceUnit`,
 * `treadmillSpeedUnit`). Storage is canonical (metres, km/h, seconds); the display converts, as
 * core/units does for kg and lb. Pure.
 *
 * The owner's answer (decisions 8, 15): wherever a run or treadmill speed appears, show both the
 * speed (km/h) and the pace (min/km), and accept either as input (`parseSpeedOrPace`).
 *
 * Text here is plain: callers put numbers, paces and units in an LTR run (`<bdi>` / `ltrRun`).
 */
import type { DistanceUnit, Locale, SpeedUnit } from './types'
import { formatPlain, localizeDecimal, parseDecimal } from './units'

export const M_PER_MI = 1609.344
export const KM_PER_MI = 1.609344

/* ───────────────────────── Conversions ───────────────────────── */

/** Metres → km or mi. */
export const toDisplayDistance = (m: number, unit: DistanceUnit): number => (unit === 'mi' ? m / M_PER_MI : m / 1000)

/** km or mi → metres. */
export const fromDisplayDistance = (v: number, unit: DistanceUnit): number => (unit === 'mi' ? v * M_PER_MI : v * 1000)

/** km/h → km/h or mph. */
export const toDisplaySpeed = (kmh: number, unit: SpeedUnit): number => (unit === 'mph' ? kmh / KM_PER_MI : kmh)

/** km/h or mph → km/h. */
export const fromDisplaySpeed = (v: number, unit: SpeedUnit): number => (unit === 'mph' ? v * KM_PER_MI : v)

/** The speed unit that goes with a distance unit (km → km/h, mi → mph). */
export const speedUnitFor = (unit: DistanceUnit): SpeedUnit => (unit === 'mi' ? 'mph' : 'kmh')

/** Seconds per km (or per mi) at `kmh`; null when not moving. */
export function paceFromKmh(kmh: number, unit: DistanceUnit = 'km'): number | null {
  if (!(kmh > 0) || !Number.isFinite(kmh)) return null
  return unit === 'mi' ? (3600 * KM_PER_MI) / kmh : 3600 / kmh
}

/** km/h from seconds per km (or per mi); null for a zero or invalid pace. */
export function kmhFromPace(secPerUnit: number, unit: DistanceUnit = 'km'): number | null {
  if (!(secPerUnit > 0) || !Number.isFinite(secPerUnit)) return null
  return unit === 'mi' ? (3600 * KM_PER_MI) / secPerUnit : 3600 / secPerUnit
}

/** Average pace of an entry, seconds per km (or per mi); null without distance or time. */
export function paceOf(distanceM: number | null | undefined, durationSec: number, unit: DistanceUnit = 'km'): number | null {
  if (!(distanceM != null && distanceM > 0) || !(durationSec > 0)) return null
  return durationSec / toDisplayDistance(distanceM, unit)
}

/* ───────────────────────── Formatting ───────────────────────── */

/**
 * A distance in the display unit: 2 decimals under 10 (trailing zeros trimmed, at least one kept:
 * 8 → "8.0", 7.1 → "7.1", 5.25 → "5.25"), one decimal from 10 ("21.1").
 */
export function formatDistance(m: number, unit: DistanceUnit): string {
  const v = toDisplayDistance(m, unit)
  if (!Number.isFinite(v)) return '–'
  if (Math.abs(v) >= 10) return localizeDecimal(v.toFixed(1))
  const s = formatPlain(v, 2)
  return localizeDecimal(s.includes('.') ? s : `${s}.0`)
}

/** A speed in the display unit, one decimal ("10.0"). */
export function formatSpeed(kmh: number, unit: SpeedUnit): string {
  const v = toDisplaySpeed(kmh, unit)
  return Number.isFinite(v) ? localizeDecimal(v.toFixed(1)) : '–'
}

/** A pace as a clock, "5:38" (seconds rounded); "1:02:05" past an hour. */
export function formatPace(secPerUnit: number | null | undefined): string {
  if (secPerUnit == null || !Number.isFinite(secPerUnit) || secPerUnit <= 0) return '–'
  const s = Math.round(secPerUnit)
  const h = Math.floor(s / 3600)
  const m = Math.floor((s % 3600) / 60)
  const ss = String(s % 60).padStart(2, '0')
  return h > 0 ? `${h}:${String(m).padStart(2, '0')}:${ss}` : `${m}:${ss}`
}

/** Unit labels (§10 copy rules: ק״מ, קמ״ש). */
export const DISTANCE_UNIT_LABEL: Record<DistanceUnit, Record<Locale, string>> = {
  km: { he: 'ק״מ', en: 'km', fr: 'km' },
  mi: { he: 'מייל', en: 'mi', fr: 'mi' },
}
export const SPEED_UNIT_LABEL: Record<SpeedUnit, Record<Locale, string>> = {
  kmh: { he: 'קמ״ש', en: 'km/h', fr: 'km/h' },
  mph: { he: 'מייל לשעה', en: 'mph', fr: 'mph' },
}

/** "8.0 km" / "8.0 ק״מ". */
export const formatDistanceWithUnit = (m: number, unit: DistanceUnit, locale: Locale): string =>
  `${formatDistance(m, unit)} ${DISTANCE_UNIT_LABEL[unit][locale]}`

/** "10.0 km/h" / "10.0 קמ״ש". */
export const formatSpeedWithUnit = (kmh: number, unit: SpeedUnit, locale: Locale): string =>
  `${formatSpeed(kmh, unit)} ${SPEED_UNIT_LABEL[unit][locale]}`

/** "5:38 /km" / "5:38 /ק״מ" (§6.1: pace shows as m:ss /km). */
export const formatPaceWithUnit = (secPerUnit: number | null | undefined, unit: DistanceUnit, locale: Locale): string =>
  `${formatPace(secPerUnit)} /${DISTANCE_UNIT_LABEL[unit][locale]}`

/* ───────────────────────── Parsing ───────────────────────── */

/**
 * A typed pace → seconds: "5:38", "5'38", "5'38\"" → 338; "5" → 300 (whole minutes). Seconds must
 * be 00–59. Null for anything else.
 */
export function parsePace(input: string): number | null {
  const s = input.trim().replace(/["”″]$/, '')
  if (!s) return null
  const m = /^(\d{1,2})\s*[:'’′]\s*(\d{1,2})$/.exec(s)
  if (m) {
    const sec = Number(m[2])
    if (sec > 59 || m[2].length !== 2) return null
    const total = Number(m[1]) * 60 + sec
    return total > 0 ? total : null
  }
  if (/^\d{1,2}$/.test(s)) {
    const total = Number(s) * 60
    return total > 0 ? total : null
  }
  return null
}

/**
 * A typed duration → seconds: "1:02:03" (h:mm:ss) → 3723, "45:00" (m:ss) → 2700, "45" → 2700
 * (whole minutes), "1:30:00" → 5400. Minutes and seconds after a colon are 00–59. Null otherwise.
 */
export function parseDuration(input: string): number | null {
  const s = input.trim()
  if (!s) return null
  if (/^\d{1,4}$/.test(s)) return Number(s) * 60
  const parts = s.split(':')
  if (parts.length < 2 || parts.length > 3 || parts.some((p) => !/^\d{1,3}$/.test(p))) return null
  const nums = parts.map(Number)
  if (nums.slice(1).some((n, i) => n > 59 || parts[i + 1].length !== 2)) return null
  const sec = nums.length === 3 ? nums[0] * 3600 + nums[1] * 60 + nums[2] : nums[0] * 60 + nums[1]
  return sec >= 0 ? sec : null
}

/**
 * The owner types a treadmill or run speed either way: "10" or "10.5" is a speed in the display
 * speed unit; "5:38" is a pace per display distance unit. Returns km/h, or null.
 */
export function parseSpeedOrPace(input: string, speedUnit: SpeedUnit, distanceUnit: DistanceUnit): { kmh: number; typed: 'speed' | 'pace' } | null {
  const s = input.trim()
  if (/[:'’′]/.test(s)) {
    const pace = parsePace(s)
    const kmh = pace != null ? kmhFromPace(pace, distanceUnit) : null
    return kmh != null ? { kmh, typed: 'pace' } : null
  }
  const v = parseDecimal(s)
  return v != null && v > 0 ? { kmh: fromDisplaySpeed(v, speedUnit), typed: 'speed' } : null
}

/* ───────────────────────── Any two of distance, time and pace ───────────────────────── */

export type RunField = 'distance' | 'duration' | 'pace'

export interface RunValues {
  distanceM: number | null
  durationSec: number | null
  /** Seconds per km (canonical). */
  paceSecPerKm: number | null
}

/**
 * The run form's live fill (§6.1): any two of distance, time and pace fill the third. `recent` is
 * the order the lifter last edited the fields, newest first; the field to derive is the one of the
 * three that is not among the two newest edited fields that hold a value. Returns the values with
 * that field filled (or unchanged when fewer than two are known).
 */
export function fillRun(v: RunValues, recent: readonly RunField[] = []): RunValues & { derived: RunField | null } {
  const has: Record<RunField, boolean> = {
    distance: v.distanceM != null && v.distanceM > 0,
    duration: v.durationSec != null && v.durationSec > 0,
    pace: v.paceSecPerKm != null && v.paceSecPerKm > 0,
  }
  const order: RunField[] = [...new Set([...recent, 'distance', 'duration', 'pace'] as RunField[])]
  const keep = order.filter((f) => has[f]).slice(0, 2)
  if (keep.length < 2) return { ...v, derived: null }
  const derived = (['distance', 'duration', 'pace'] as RunField[]).find((f) => !keep.includes(f))!
  const out = { ...v }
  if (derived === 'pace') out.paceSecPerKm = v.durationSec! / (v.distanceM! / 1000)
  else if (derived === 'duration') out.durationSec = Math.round((v.distanceM! / 1000) * v.paceSecPerKm!)
  else out.distanceM = Math.round((v.durationSec! / v.paceSecPerKm!) * 1000)
  return { ...out, derived }
}
