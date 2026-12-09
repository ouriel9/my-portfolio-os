/**
 * v3 live phone-timer activity (§6.5, §10.1 row 5). The state lives in Dexie (`startedAt`, endedAt
 * null) and meta `activity.live:<id>` (pauses), via core/activities `startActivity`,
 * `pauseActivity`, `resumeActivity` and `finishActivity`; a killed app resumes with the right
 * elapsed time. This module derives what the card and screen show:
 *  - the stopwatch (`00:42:10`), paused or running;
 *  - "Still going?" once the wall time passes the type's `maxMin` (run 360, treadmill 180,
 *    tennis 300, jump rope 90, other 360), with a suggested end at start + the median of the last
 *    3 durations of that type (else 60 min);
 *  - "End": the log form prefilled (`endDraft`).
 */
import { isPaused, liveElapsedSec, type LiveActivityState } from '@/core/activities'
import { activityTypeOf } from '@/core/kinds'
import type { Activity } from '@/core/types'
import { activityDefOf } from '@/data/activities'
import { draftFromActivity, type ActivityDraft } from './draft'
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

/** The stopwatch: always h:mm:ss with two-digit hours, "00:42:10" (seconds floored, as a stopwatch ticks). */
export function formatStopwatch(totalSec: number): string {
  const s = Math.max(0, Math.floor(Number.isFinite(totalSec) ? totalSec : 0))
  const p = (n: number) => String(n).padStart(2, '0')
  return `${p(Math.floor(s / 3600))}:${p(Math.floor((s % 3600) / 60))}:${p(s % 60)}`
}
