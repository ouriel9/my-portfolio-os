/**
 * v3: per-entry numbers every activity screen reads (history row, detail, progress series).
 * Canonical units; the display converts with core/distance.
 */
import { speedKmhOf } from '@/core/activityEnergy'
import { activityTypeOf } from '@/core/kinds'
import type { Activity, Locale } from '@/core/types'
import { activityDefOf, type ActivityFamily } from '@/data/activities'
import { treadmillAvgKmh, treadmillDistanceM } from './treadmill'

const pos = (v: number | null | undefined): v is number => typeof v === 'number' && Number.isFinite(v) && v > 0

/** The family an activity counts under (running, racket, conditioning, other); unknown types → other. */
export const familyOf = (a: Pick<Activity, 'type'>): ActivityFamily => activityDefOf(a).family

/** Distance in metres: typed (run, other), or a treadmill's typed or segment distance. Null for tennis and jump rope. */
export function activityDistanceM(a: Pick<Activity, 'type' | 'distanceM' | 'segments' | 'durationSec'>): number | null {
  const t = activityTypeOf(a)
  if (t === 'treadmill') return treadmillDistanceM(a)
  if (t === 'tennis' || t === 'jump-rope') return null
  return pos(a.distanceM) ? a.distanceM : null
}

/** Average speed, km/h (run, treadmill, other with a distance); null without one. */
export function activitySpeedKmh(a: Pick<Activity, 'type' | 'distanceM' | 'segments' | 'durationSec'>): number | null {
  const t = activityTypeOf(a)
  if (t === 'treadmill') return treadmillAvgKmh(a)
  if (t === 'tennis' || t === 'jump-rope') return null
  return speedKmhOf(a)
}

/** Average pace, seconds per km; null without a distance. */
export function activityPaceSecPerKm(a: Pick<Activity, 'type' | 'distanceM' | 'segments' | 'durationSec'>): number | null {
  const m = activityDistanceM(a)
  return m != null && a.durationSec > 0 ? a.durationSec / (m / 1000) : null
}

/** True for a finished, stand-alone activity (not live, not a warm-up linked to a workout). */
export const isStandalone = (a: Pick<Activity, 'endedAt' | 'sessionId'>): boolean => a.endedAt != null && !a.sessionId

/**
 * The name a row shows: the catalog name ("Tennis"), an "other" entry's label ("Padel"), or for a
 * type this build does not know, its label or its stored id ([act §11] 15). `generic` is true when
 * the name is not the catalog's, so the screen can prefix "Other ·".
 */
export function activityTitle(a: Pick<Activity, 'type' | 'label'>, locale: Locale): { name: string; generic: boolean } {
  const def = activityDefOf(a)
  const label = a.label?.trim()
  if (def.id !== 'other') return { name: def.name[locale], generic: false }
  if (label) return { name: label, generic: true }
  return a.type === 'other' ? { name: def.name[locale], generic: false } : { name: a.type, generic: true }
}

/** The variant and mode words ("Doubles", "Match") of an entry, in catalog order; empty when it has none. */
export function activityChoiceNames(a: Pick<Activity, 'type' | 'variant' | 'mode'>, locale: Locale): string[] {
  const def = activityDefOf(a)
  const out: string[] = []
  const v = def.variants.find((x) => x.id === a.variant)
  if (v) out.push(v.name[locale])
  const m = def.modes.find((x) => x.id === a.mode)
  if (m) out.push(m.name[locale])
  return out
}
