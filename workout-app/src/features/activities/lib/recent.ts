/**
 * v3: what the forms remember from the table itself (no extra store):
 *  - the last 5 distinct "other" labels, as chips in the type picker ([act §3.3], §10.1 row 2);
 *  - the last tennis choice, preselected on the next tennis form (owner, decision 13);
 *  - recent durations of a type (the "Still going?" suggestion, §6.5).
 * Every function takes the activities in any order and reads them newest first.
 */
import { activityTypeOf } from '@/core/kinds'
import type { Activity, ActivityTypeId } from '@/core/types'
import { MIN_ACTIVITY_SEC } from '@/core/activityEnergy'

const newestFirst = <T extends Pick<Activity, 'startedAt'>>(list: readonly T[]): T[] => [...list].sort((a, b) => b.startedAt - a.startedAt)

/** The last `n` distinct labels of "other" entries (case and spacing ignored; the newest spelling kept). */
export function recentOtherLabels(activities: ReadonlyArray<Pick<Activity, 'type' | 'label' | 'startedAt'>>, n = 5): string[] {
  const out: string[] = []
  const seen = new Set<string>()
  for (const a of newestFirst(activities)) {
    if (activityTypeOf(a) !== 'other') continue
    const label = a.label?.trim().replace(/\s+/g, ' ')
    if (!label) continue
    const key = label.toLocaleLowerCase()
    if (seen.has(key)) continue
    seen.add(key)
    out.push(label)
    if (out.length >= n) break
  }
  return out
}

export interface TennisChoice {
  variant: 'singles' | 'doubles' | null
  mode: 'match' | 'practice' | null
}

/** The variant and mode of the newest tennis entry that has them (each looked up on its own). */
export function lastTennisChoice(activities: ReadonlyArray<Pick<Activity, 'type' | 'variant' | 'mode' | 'startedAt'>>): TennisChoice {
  const out: TennisChoice = { variant: null, mode: null }
  for (const a of newestFirst(activities)) {
    if (activityTypeOf(a) !== 'tennis') continue
    if (!out.variant && (a.variant === 'singles' || a.variant === 'doubles')) out.variant = a.variant
    if (!out.mode && (a.mode === 'match' || a.mode === 'practice')) out.mode = a.mode
    if (out.variant && out.mode) break
  }
  return out
}

/** Durations (s) of the last `n` finished entries of a type, newest first (entries under 1 min skipped). */
export function recentDurations(
  activities: ReadonlyArray<Pick<Activity, 'type' | 'startedAt' | 'endedAt' | 'durationSec'>>,
  type: ActivityTypeId,
  n = 3,
): number[] {
  return newestFirst(activities)
    .filter((a) => activityTypeOf(a) === type && a.endedAt != null && a.durationSec >= MIN_ACTIVITY_SEC)
    .slice(0, n)
    .map((a) => a.durationSec)
}

/** Median of a list; null when empty. */
export function median(values: readonly number[]): number | null {
  if (!values.length) return null
  const s = [...values].sort((a, b) => a - b)
  const mid = s.length >> 1
  return s.length % 2 ? s[mid] : (s[mid - 1] + s[mid]) / 2
}

/** What "Repeat last" fills in: the newest finished stand-alone entry (a linked warm-up is part of its workout). */
export interface RepeatLast {
  type: ActivityTypeId
  label: string | null
  variant: 'singles' | 'doubles' | null
  mode: 'match' | 'practice' | null
  intensity: Activity['intensity'] | null
  durationSec: number | null
}

export function lastRepeatable(
  activities: ReadonlyArray<Pick<Activity, 'type' | 'label' | 'variant' | 'mode' | 'intensity' | 'startedAt' | 'endedAt' | 'durationSec' | 'sessionId'>>,
): RepeatLast | null {
  const a = newestFirst(activities).find((x) => x.endedAt != null && !x.sessionId)
  if (!a) return null
  const type = activityTypeOf(a)
  return {
    type,
    label: type === 'other' ? a.label?.trim() || null : null,
    variant: a.variant === 'singles' || a.variant === 'doubles' ? a.variant : null,
    mode: a.mode === 'match' || a.mode === 'practice' ? a.mode : null,
    intensity: a.intensity ?? null,
    durationSec: a.durationSec >= MIN_ACTIVITY_SEC ? Math.round(a.durationSec / 60) * 60 : null,
  }
}

/** Typical lengths per type (seconds): a match or a class runs in hours, a run in half hours, a rope set in minutes. */
export function durationPresets(type: ActivityTypeId): readonly number[] {
  if (type === 'run') return [1800, 2700, 3600]
  if (type === 'treadmill') return [1200, 1800, 2700]
  if (type === 'jump-rope') return [300, 600, 900]
  return [3600, 5400, 7200]
}

/**
 * The log form's duration chips: the type's last duration first, then its presets (tennis:
 * 1:00 · 1:30 · 2:00), no repeats. Whole minutes.
 */
export function durationChips(last: number | null | undefined, presets: readonly number[]): number[] {
  const out: number[] = []
  const lastMin = last != null && last >= MIN_ACTIVITY_SEC ? Math.round(last / 60) * 60 : null
  if (lastMin) out.push(lastMin)
  for (const p of presets) if (!out.includes(p)) out.push(p)
  return out
}
