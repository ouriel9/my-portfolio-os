/**
 * v3 live phone-timer activity (§6.5, §10.1 row 5). The state lives in Dexie (`startedAt`, endedAt
 * null) and meta `activity.live:<id>` (pauses), via core/activities `startActivity`,
 * `pauseActivity`, `resumeActivity` and `finishActivity`; a killed app resumes with the right
 * elapsed time. This module derives what the card and screen show:
 *  - the stopwatch (`00:42:10`), paused or running;
 *  - "Still going?" once the wall time passes the type's `maxMin` (run 360, treadmill 180,
 *    tennis 300, jump rope 90, other 360), with a suggested end at start + the median of the last
 *    3 durations of that type (else 60 min);
 *  - "End": the log form prefilled (`endDraft`), its end moved by the chips "Now / 10 / 20 / 30 min
 *    ago" (`setLiveEnd`, V3-WORKOUT-UX §4.16);
 *  - the card's own "Still going?" alarm (`liveCheckAt`, V3-WORKOUT-UX §4.16).
 */
import { isPaused, liveElapsedSec, type LiveActivityState } from '@/core/activities'
import { MIN_ACTIVITY_SEC } from '@/core/activityEnergy'
import { activityTypeOf } from '@/core/kinds'
import type { Activity } from '@/core/types'
import { activityDefOf } from '@/data/activities'
import { draftFromActivity, setDuration, type ActivityDraft } from './draft'
import { median, recentDurations } from './recent'

/** The suggested length when the type has no history (§6.5). */
export const DEFAULT_SUGGESTED_SEC = 60 * 60

export interface LiveView {
  activity: Activity
  /** Moving seconds (pauses excluded). */
  elapsedSec: number
  paused: boolean
  /** Wall time past the type's `maxMin`: ask "Still going?". */
  stale: boolean
  maxMin: number
  /** For the stale prompt: the end to offer (never after `now`, never before start + 1 min). */
  suggestedEndAt: number
}

/** The live card's numbers at `now`. `history`: other activities (any order) for the suggested end. */
export function liveView(
  a: Activity,
  state: LiveActivityState | undefined,
  now: number,
  history: ReadonlyArray<Pick<Activity, 'type' | 'startedAt' | 'endedAt' | 'durationSec'>> = [],
): LiveView {
  const pauses = state?.pauses ?? []
  const maxMin = activityDefOf(a).bounds.maxMin
  const typical = median(recentDurations(history, activityTypeOf(a), 3)) ?? DEFAULT_SUGGESTED_SEC
  return {
    activity: a,
    elapsedSec: liveElapsedSec(a.startedAt, pauses, now),
    paused: isPaused(state),
    stale: now - a.startedAt > maxMin * 60_000,
    maxMin,
    suggestedEndAt: Math.max(a.startedAt + 60_000, Math.min(now, a.startedAt + Math.round(typical) * 1000)),
  }
}

/**
 * "End" (or the stale prompt's "End at <time>"): the log form for the live entry, ended at `at`
 * (default now), with the moving time up to then as the duration.
 */
export const endDraft = (a: Activity, state: LiveActivityState | undefined, at: number): ActivityDraft =>
  draftFromActivity(a, { live: state ?? { pauses: [] }, at })

/** The End form's chips: minutes before now (V3-WORKOUT-UX §4.16, "עכשיו / לפני 10 דק׳ / …"). */
export const END_AGO_MIN = [0, 10, 20, 30] as const

/** Whether the live entry can end at `at`: at least a minute after its start. */
export const canEndAt = (d: Pick<ActivityDraft, 'startedAt'>, at: number): boolean => at - d.startedAt >= MIN_ACTIVITY_SEC * 1000

/**
 * An End-form chip: the live entry ends at `at` instead. The duration becomes the moving time up to
 * then (pauses before `at` excluded); the start and every other field stay (a run refills its pace).
 */
export function setLiveEnd(d: ActivityDraft, state: LiveActivityState | undefined, at: number): ActivityDraft {
  const end = Math.max(at, d.startedAt + MIN_ACTIVITY_SEC * 1000)
  const sec = liveElapsedSec(d.startedAt, state?.pauses ?? [], end)
  return setDuration({ ...d, endAnchor: end, pausedMs: Math.max(0, end - d.startedAt - sec * 1000) }, sec)
}

/** The card's "Still going?" (7405) fires at start + this; JS passes it as `checkAt`. */
export const CHECK_FLOOR_MIN = 90

/**
 * When the live card asks "Still going?" (V3-WORKOUT-UX §4.16): start + min(maxMin, max(90 min,
 * 1.5 × the median duration of that type)). The median needs at least 3 finished activities of the
 * type (the 10 newest); without them, start + maxMin (V3-SPEC §6.5).
 */
export function liveCheckAt(
  a: Pick<Activity, 'type' | 'startedAt'>,
  history: ReadonlyArray<Pick<Activity, 'type' | 'startedAt' | 'endedAt' | 'durationSec'>> = [],
): number {
  const maxMin = activityDefOf(a).bounds.maxMin
  const past = recentDurations(history, activityTypeOf(a), 10)
  const typical = past.length >= 3 ? median(past) : null
  const min = typical == null ? maxMin : Math.min(maxMin, Math.max(CHECK_FLOOR_MIN, (1.5 * typical) / 60))
  return a.startedAt + Math.round(min * 60_000)
}

/** The stopwatch: always h:mm:ss with two-digit hours, "00:42:10" (seconds floored, as a stopwatch ticks). */
export function formatStopwatch(totalSec: number): string {
  const s = Math.max(0, Math.floor(Number.isFinite(totalSec) ? totalSec : 0))
  const p = (n: number) => String(n).padStart(2, '0')
  return `${p(Math.floor(s / 3600))}:${p(Math.floor((s % 3600) / 60))}:${p(s % 60)}`
}
