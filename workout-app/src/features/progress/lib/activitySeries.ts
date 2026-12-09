/**
 * v3 Progress for activities (V3-SPEC §10.1 rows 13 and 14):
 *  - the week card's activities row ("Activities: 2 tennis, 1 run · 3 h"): stand-alone finished
 *    activities, as on the week strip's "+ n" clause (a linked warm-up belongs to its workout);
 *  - per family (`/progress/activity/:family`):
 *    running (run + treadmill): weekly distance, pace per run, longest run, best average pace for
 *    runs of at least 3 / 5 / 10 km (an average over the whole entry, never called a "PR": manual
 *    entries have no splits);
 *    tennis: weekly hours, match record;
 *    jump rope: skips and skips per minute per session.
 * Every list is oldest first (charts keep time left → right, D9). Canonical units.
 */
import { activityTypeOf } from '@/core/kinds'
import type { Activity, ActivityTypeId } from '@/core/types'
import { ACTIVITY_ORDER } from '@/data/activities'
import { jumpRopeSummary } from '@/features/activities/lib/jumpRope'
import { activityDistanceM, activityPaceSecPerKm, familyOf, isStandalone } from '@/features/activities/lib/stats'
import { bucketByWeek } from './weeks'

const byStart = <T extends Pick<Activity, 'startedAt'>>(list: readonly T[]) => [...list].sort((a, b) => a.startedAt - b.startedAt)
const finished = (list: readonly Activity[]) => list.filter((a) => a.endedAt != null)

/* ───────────────────────── Week card ───────────────────────── */

export interface WeekActivitySummary {
  /** Stand-alone finished activities. */
  count: number
  /** Per catalog type, in picker order (unknown types count as "other"); only types that occur. */
  byType: Array<{ type: ActivityTypeId; count: number; totalSec: number }>
  totalSec: number
  /** Run + treadmill distance, metres (entries without a distance add nothing). */
  runningDistanceM: number
}

export function weekActivitySummary(activities: readonly Activity[]): WeekActivitySummary {
  const list = activities.filter(isStandalone)
  const per = new Map<ActivityTypeId, { count: number; totalSec: number }>()
  let runningDistanceM = 0
  for (const a of list) {
    const t = activityTypeOf(a)
    const row = per.get(t) ?? { count: 0, totalSec: 0 }
    row.count++
    row.totalSec += Math.max(0, a.durationSec)
    per.set(t, row)
    if (familyOf(a) === 'running') runningDistanceM += activityDistanceM(a) ?? 0
  }
  return {
    count: list.length,
    byType: ACTIVITY_ORDER.filter((t) => per.has(t)).map((type) => ({ type, ...per.get(type)! })),
    totalSec: list.reduce((t, a) => t + Math.max(0, a.durationSec), 0),
    runningDistanceM,
  }
}

/* ───────────────────────── Running ───────────────────────── */

export interface RunPoint {
  id: string
  t: number
  type: ActivityTypeId
  distanceM: number
  durationSec: number
  paceSecPerKm: number
}

/** Runs and treadmill runs with a distance, oldest first (warm-ups included: they are real runs). */
export function runPoints(activities: readonly Activity[]): RunPoint[] {
  const out: RunPoint[] = []
  for (const a of byStart(finished(activities))) {
    if (familyOf(a) !== 'running') continue
    const distanceM = activityDistanceM(a)
    const pace = activityPaceSecPerKm(a)
    if (distanceM == null || pace == null) continue
    out.push({ id: a.id, t: a.startedAt, type: activityTypeOf(a), distanceM, durationSec: a.durationSec, paceSecPerKm: pace })
  }
  return out
}

/** Weekly running distance (m), keyed by week start, oldest first. Weeks with no run are absent. */
export function weeklyDistance(points: readonly RunPoint[], weekStartsOn: 0 | 1): Array<{ weekStart: number; distanceM: number; runs: number }> {
  return [...bucketByWeek([...points], (p) => p.t, weekStartsOn)]
    .map(([weekStart, list]) => ({ weekStart, distanceM: list.reduce((t, p) => t + p.distanceM, 0), runs: list.length }))
    .sort((a, b) => a.weekStart - b.weekStart)
}

/** The longest run by distance (the earlier one on a tie); null without runs. */
export const longestRun = (points: readonly RunPoint[]): RunPoint | null =>
  points.reduce<RunPoint | null>((best, p) => (!best || p.distanceM > best.distanceM ? p : best), null)

export const BEST_PACE_DISTANCES_M = [3000, 5000, 10_000] as const

/**
 * The best (lowest) average pace among runs of at least each distance; null for a distance no run
 * reached. Not a "PR": it is the average over the whole entry.
 */
export function bestAveragePace(points: readonly RunPoint[]): Array<{ minDistanceM: number; best: RunPoint | null }> {
  return BEST_PACE_DISTANCES_M.map((minDistanceM) => ({
    minDistanceM,
    best: points
      .filter((p) => p.distanceM >= minDistanceM)
      .reduce<RunPoint | null>((b, p) => (!b || p.paceSecPerKm < b.paceSecPerKm ? p : b), null),
  }))
}

/* ───────────────────────── Tennis ───────────────────────── */

/** Weekly tennis court time (s), oldest first. */
export function weeklyTennis(activities: readonly Activity[], weekStartsOn: 0 | 1): Array<{ weekStart: number; seconds: number; sessions: number }> {
  const tennis = finished(activities).filter((a) => activityTypeOf(a) === 'tennis')
  return [...bucketByWeek(tennis, (a) => a.startedAt, weekStartsOn)]
    .map(([weekStart, list]) => ({ weekStart, seconds: list.reduce((t, a) => t + Math.max(0, a.durationSec), 0), sessions: list.length }))
    .sort((a, b) => a.weekStart - b.weekStart)
}

export interface MatchRecord {
  won: number
  lost: number
  unfinished: number
  /** Matches with no result entered. */
  noResult: number
}

/** Match record over tennis entries in match mode (or with a result); `variant` narrows to singles or doubles. */
export function matchRecord(activities: readonly Activity[], variant?: 'singles' | 'doubles'): MatchRecord {
  const r: MatchRecord = { won: 0, lost: 0, unfinished: 0, noResult: 0 }
  for (const a of finished(activities)) {
    if (activityTypeOf(a) !== 'tennis' || (variant && a.variant !== variant)) continue
    const result = a.tennis?.result
    if (a.mode !== 'match' && !result) continue
    if (result === 'won' || result === 'lost' || result === 'unfinished') r[result]++
    else r.noResult++
  }
  return r
}

/* ───────────────────────── Jump rope ───────────────────────── */

export interface RopePoint {
  id: string
  t: number
  skips: number | null
  perMinute: number | null
  rounds: number | null
  workSec: number
  doubleUnders: boolean
}

/** Jump-rope sessions, oldest first. */
export function ropePoints(activities: readonly Activity[]): RopePoint[] {
  return byStart(finished(activities))
    .filter((a) => activityTypeOf(a) === 'jump-rope')
    .map((a) => {
      const s = jumpRopeSummary(a)
      return { id: a.id, t: a.startedAt, skips: s.skips, perMinute: s.perMinute, rounds: s.rounds, workSec: s.workSec, doubleUnders: s.doubleUnders }
    })
}
