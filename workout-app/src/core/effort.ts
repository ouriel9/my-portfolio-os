/**
 * v3: session effort 0–10 (modified CR-10, Foster 2001) for a lifting session or an activity
 * (V3-SPEC §6.4, §10.1 row 10). It is NEVER the 6–10 set RPE (X11): it is not shown with the RPE
 * chips and never feeds e1RM or progression. Whole numbers; a missing rating stays missing (it is
 * never imputed).
 */
import { db, type FormaDB } from './db'
import type { ID, Locale } from './types'
import { EFFORT_ANCHORS } from '@/data/activities'

export const EFFORT_MIN = 0
export const EFFORT_MAX = 10

/** A typed or slid value → a whole 0–10 effort; null for nothing or a non-number. */
export function clampEffort(v: unknown): number | null {
  if (typeof v !== 'number' || !Number.isFinite(v)) return null
  return Math.min(EFFORT_MAX, Math.max(EFFORT_MIN, Math.round(v)))
}

/** True for a stored effort the app can use (a whole number 0–10). */
export const isEffort = (v: unknown): v is number => typeof v === 'number' && Number.isInteger(v) && v >= EFFORT_MIN && v <= EFFORT_MAX

/** The CR-10 word of an anchor value (0 rest, 2 easy, 3 moderate, 5 hard, 7 very hard, 10 maximal); null between anchors. */
export function effortWord(v: number | null | undefined, locale: Locale): string | null {
  const a = EFFORT_ANCHORS.find((x) => x.value === v)
  return a ? a.name[locale] : null
}

/**
 * The CR-10 word that covers a whole value (3.1.0, the heart-rate effort): each anchor's word holds
 * until the next anchor (1–2 easy, 3–4 moderate, 5–6 hard, 7–9 very hard). Null off the scale.
 */
export function effortWordNear(v: number | null | undefined, locale: Locale): string | null {
  if (typeof v !== 'number' || !Number.isFinite(v)) return null
  const r = Math.round(v)
  if (r < EFFORT_MIN || r > EFFORT_MAX) return null
  const a = r === 1 ? EFFORT_ANCHORS[1] : [...EFFORT_ANCHORS].reverse().find((x) => x.value <= r)
  return a ? a.name[locale] : null
}

/** Session-RPE load (Foster): effort × minutes; null without a rating or a duration. */
export function sessionLoad(effort: number | null | undefined, durationSec: number): number | null {
  if (!isEffort(effort) || !(durationSec > 0)) return null
  return effort * (durationSec / 60)
}

/**
 * Saves (or clears, with null) the effort of a lifting session (the finish sheet, §10.1 row 10;
 * "Skip" saves nothing). Returns the stored value.
 */
export async function setSessionEffort(sessionId: ID, effort: number | null, d: FormaDB = db): Promise<number | null> {
  const v = clampEffort(effort)
  await d.sessions.update(sessionId, { effort: v })
  return v
}
