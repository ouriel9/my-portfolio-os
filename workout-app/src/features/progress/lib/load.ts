/**
 * v3 weekly load (V3-SPEC §6.4, §10.1 row 13). Three numbers per week:
 *  1. minutes by kind (lifting, mobility, running, racket, conditioning, other): always shown;
 *  2. active kcal, lifting plus activities: always shown;
 *  3. session-RPE load = effort × minutes (Foster), shown only when ≥ 80 % of the week's minutes
 *     carry an effort rating. A missing rating is never imputed.
 *     3.1.0 (V3-SPEC §18.4): an activity with no rating counts its effort from heart rate when there
 *     is one (`hrEffort`); a rating by feel always wins over it (core/hrEffort `countedEffort`).
 * The week is compared with "your 4-week average" (`compareWithAverage`), with no risk label (the
 * ACWR evidence is contested).
 *
 * No double counting (§6.5): a lifting session's minutes exclude the minutes of its linked warm-up
 * activities inside it (core/energy `linkedWarmupSec`); the warm-up counts once, under its own
 * family, with its own effort and kcal.
 */
import { activityActiveKcal, type EnergyContext } from '@/core/activityEnergy'
import { linkedWarmupSec } from '@/core/energy'
import { isEffort } from '@/core/effort'
import { countedEffort, type HrEffortResult } from '@/core/hrEffort'
import { isLifting, isStretch } from '@/core/kinds'
import type { Activity, Session } from '@/core/types'
import { familyOf } from '@/features/activities/lib/stats'

export type MinutesKind = 'lifting' | 'mobility' | 'running' | 'racket' | 'conditioning' | 'other'
export const MINUTES_KINDS: readonly MinutesKind[] = ['lifting', 'mobility', 'running', 'racket', 'conditioning', 'other']

/** The rated share of minutes from which the load is shown (§6.4). */
export const LOAD_RATED_SHARE = 0.8
/** A session left open overnight counts at most this long (as the energy estimate caps it). */
export const MAX_SESSION_SEC = 240 * 60

export type LoadSession = Pick<Session, 'id' | 'kind' | 'startedAt' | 'endedAt' | 'effort'>

export interface WeekLoadInput {
  /** Sessions that started in the week (live ones are skipped). */
  sessions: readonly LoadSession[]
  /** Activities that started in the week, linked warm-ups included (live ones are skipped). */
  activities: readonly Activity[]
  /** Active kcal of a lifting session (progress/data `sessionEnergy` with its warm-ups); null when none. */
  liftingKcal?: (s: LoadSession) => number | null
  /** Bodyweight and profile for an activity's estimate. */
  activityCtx?: (a: Activity) => EnergyContext
  /** 3.1.0: an activity's effort from heart rate (counted only when it has no rating by feel). */
  hrEffort?: (a: Activity) => HrEffortResult | null | undefined
}

export interface WeekLoad {
  /** Seconds by kind. */
  seconds: Record<MinutesKind, number>
  totalSec: number
  /** Seconds that carry an effort rating (by feel, or from heart rate for an unrated activity). */
  ratedSec: number
  /** Of `ratedSec`, the seconds whose effort came from heart rate. */
  hrSec: number
  /** ratedSec / totalSec (0 for an empty week). */
  ratedShare: number
  /** Σ effort × minutes, only when ratedShare ≥ 80 %; null otherwise (or for an empty week). */
  load: number | null
  kcal: { lifting: number; activities: number; total: number }
}

const emptySeconds = (): Record<MinutesKind, number> => ({ lifting: 0, mobility: 0, running: 0, racket: 0, conditioning: 0, other: 0 })

/** Counted seconds of a finished session: wall time (capped), lifting minus its linked warm-ups. */
export function sessionSeconds(s: LoadSession, activities: readonly Activity[]): number {
  if (s.endedAt == null) return 0
  const wall = Math.min(MAX_SESSION_SEC, Math.max(0, (s.endedAt - s.startedAt) / 1000))
  if (!isLifting(s)) return Math.round(wall)
  return Math.max(0, Math.round(wall - linkedWarmupSec(s, activities, s.endedAt)))
}

export function weekLoad({ sessions, activities, liftingKcal, activityCtx, hrEffort }: WeekLoadInput): WeekLoad {
  const seconds = emptySeconds()
  let ratedSec = 0
  let hrSec = 0
  let load = 0
  const kcal = { lifting: 0, activities: 0, total: 0 }

  for (const s of sessions) {
    if (s.endedAt == null) continue
    const sec = sessionSeconds(s, activities)
    const kind: MinutesKind = isLifting(s) ? 'lifting' : isStretch(s) ? 'mobility' : 'other'
    seconds[kind] += sec
    if (isEffort(s.effort) && sec > 0) {
      ratedSec += sec
      load += s.effort * (sec / 60)
    }
    if (isLifting(s)) kcal.lifting += liftingKcal?.(s) ?? 0
  }

  for (const a of activities) {
    if (a.endedAt == null) continue
    const sec = Math.max(0, a.durationSec)
    seconds[familyOf(a)] += sec
    const counted = sec > 0 ? countedEffort(a.effort, hrEffort?.(a), sec) : null
    if (counted?.load != null) {
      ratedSec += sec
      load += counted.load
      if (counted.basis === 'hr') hrSec += sec
    }
    kcal.activities += activityActiveKcal(a, activityCtx?.(a) ?? {}) ?? 0
  }

  const totalSec = MINUTES_KINDS.reduce((t, k) => t + seconds[k], 0)
  const ratedShare = totalSec > 0 ? ratedSec / totalSec : 0
  kcal.total = kcal.lifting + kcal.activities
  return {
    seconds,
    totalSec,
    ratedSec,
    hrSec,
    ratedShare,
    load: totalSec > 0 && ratedShare >= LOAD_RATED_SHARE ? load : null,
    kcal,
  }
}

export interface WeekComparison {
  /** Mean of the earlier weeks that have a value; null when none has. */
  average: number | null
  /** How many earlier weeks the mean is over (≤ 4). */
  weeks: number
  /** current / average; null without both. */
  ratio: number | null
}

/**
 * "vs your 4-week average": `previous` are the 4 weeks before this one, newest first (null = a
 * week with no value, e.g. a load under the 80 % gate; it is left out, never counted as 0).
 */
export function compareWithAverage(current: number | null, previous: ReadonlyArray<number | null>): WeekComparison {
  const vals = previous.slice(0, 4).filter((v): v is number => v != null && Number.isFinite(v))
  const average = vals.length ? vals.reduce((t, v) => t + v, 0) / vals.length : null
  return { average, weeks: vals.length, ratio: average != null && average > 0 && current != null ? current / average : null }
}
