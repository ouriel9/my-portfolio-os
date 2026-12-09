/**
 * v3 Settings › Profile (§10.1 row 15, §17 decision 7): sex, birth year, resting and maximum heart
 * rate, all optional. Used only for calorie and heart-rate-zone estimates; kept on this phone and in
 * backup files, never sent anywhere. No value is ever hard-coded (the repository is public).
 */
import { ageAt } from '@/core/activityEnergy'
import type { Profile } from '@/core/types'

/** Accepted ranges; anything outside is not stored (the field stays empty). */
export const PROFILE_BOUNDS = {
  /** Ages 10–110 in the current year. */
  ageYears: [10, 110] as const,
  restingHr: [25, 120] as const,
  maxHr: [100, 240] as const,
}

const inRange = (v: unknown, [lo, hi]: readonly [number, number]): v is number => typeof v === 'number' && Number.isFinite(v) && v >= lo && v <= hi

/** The birth years the picker offers, newest first (the current year minus 10 down to minus 110). */
export function birthYearOptions(now = Date.now()): number[] {
  const y = new Date(now).getFullYear()
  const [lo, hi] = PROFILE_BOUNDS.ageYears
  return Array.from({ length: hi - lo + 1 }, (_, i) => y - lo - i)
}

/**
 * A profile with every out-of-range or malformed value removed (whole numbers; a resting HR at or
 * above the maximum drops the resting one). Use it before saving a patch from the form.
 */
export function cleanProfile(p: Partial<Record<keyof Profile, unknown>> | null | undefined, now = Date.now()): Profile {
  const out: Profile = {}
  if (!p) return out
  if (p.sex === 'male' || p.sex === 'female') out.sex = p.sex
  const year = typeof p.birthYear === 'number' ? Math.round(p.birthYear) : NaN
  const age = ageAt(year, now)
  if (age != null && inRange(age, PROFILE_BOUNDS.ageYears)) out.birthYear = year
  if (inRange(p.restingHr, PROFILE_BOUNDS.restingHr)) out.restingHr = Math.round(p.restingHr)
  if (inRange(p.maxHr, PROFILE_BOUNDS.maxHr)) out.maxHr = Math.round(p.maxHr)
  if (out.restingHr != null && out.maxHr != null && out.restingHr >= out.maxHr) delete out.restingHr
  return out
}

/** True when the heart-rate calorie formula can run (sex and birth year present, §6.2). */
export const profileReadyForHeartRate = (p: Profile | null | undefined): boolean => !!p?.sex && p.birthYear != null
