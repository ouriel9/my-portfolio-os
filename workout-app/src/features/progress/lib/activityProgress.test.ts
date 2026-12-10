/**
 * v3 phase 1 Progress (V3-SPEC §4.5, §6.4, §6.5, §10.1 rows 13–14): lifting-only paths, weekly
 * load and kcal with activities, the week card's activities row, per-family series.
 */
import { describe, expect, it } from 'vitest'
import { activityActiveKcal } from '@/core/activityEnergy'
import { hrEffort, type HrEffortResult } from '@/core/hrEffort'
import { getBuiltinExercise, LIBRARY, unknownExercise } from '@/data/library'
import type { Activity, Session, WorkoutSet } from '@/core/types'
import { buildIndex, sessionEnergy } from '../data'
import {
  bestAveragePace,
  longestRun,
  matchRecord,
  ropePoints,
  runPoints,
  weekActivitySummary,
  weeklyDistance,
  weeklyTennis,
} from './activitySeries'
import { compareWithAverage, LOAD_RATED_SHARE, sessionSeconds, weekLoad } from './load'
import { weekWorkouts } from './weeks'

const at = (m: number, d: number, h = 10, min = 0) => new Date(2026, m - 1, d, h, min).getTime()
const MIN = 60_000
let n = 0
const session = (startedAt: number, minutes: number, over: Partial<Session> = {}): Session => ({
  id: `s${++n}`,
  programId: 'p',
  workoutId: 'a',
  title: 'A',
  startedAt,
  endedAt: startedAt + minutes * MIN,
  exercises: [],
  ...over,
})
const activity = (startedAt: number, over: Partial<Activity> = {}): Activity => {
  const durationSec = over.durationSec ?? 3600
  return {
    id: `a${++n}`,
    type: 'tennis',
    variant: 'doubles',
    startedAt,
    endedAt: startedAt + durationSec * 1000,
    durationSec,
    source: 'manual',
    createdAt: 0,
    updatedAt: 0,
    ...over,
  }
}
const ex = LIBRARY[0]
const set = (sessionId: string, at: number, over: Partial<WorkoutSet> = {}): WorkoutSet => ({
  id: `w${++n}`,
  sessionId,
  sessionExerciseId: `se-${sessionId}`,
  exerciseId: ex.id,
  index: n,
  kind: 'normal',
  weightKg: 60,
  reps: 8,
  rpe: null,
  done: true,
  completedAt: at,
  createdAt: at,
  ...over,
})

describe('lifting-only paths (§4.5)', () => {
  it('buildIndex drops stretch sessions and their sets from PRs and summaries', () => {
    const lift = session(at(12, 1), 60)
    const stretch = session(at(12, 2), 20, { kind: 'stretch', programId: null, workoutId: null })
    const idx = buildIndex(
      { sessions: [stretch, lift], sets: [set(lift.id, at(12, 1, 10, 5)), set(stretch.id, at(12, 2, 10, 5))], bodyweights: [], programs: [] },
      (id) => getBuiltinExercise(id) ?? unknownExercise(id),
    )
    expect(idx.sessions.map((s) => s.id)).toEqual([lift.id])
    expect(idx.sessionById.has(stretch.id)).toBe(false)
    expect(idx.setsByExercise.get(ex.id)).toHaveLength(1)
  })
  it('weekWorkouts (weekly sets, session count) ignores a stretch session', () => {
    const lift = session(at(12, 7), 60)
    const stretch = session(at(12, 8), 20, { kind: 'stretch' })
    const w = weekWorkouts([lift, stretch], [set(lift.id, at(12, 7, 10, 5)), set(stretch.id, at(12, 8, 10, 5))], at(12, 6, 0), at(12, 13, 0))
    expect(w.workouts.map((x) => x.session.id)).toEqual([lift.id])
  })
  it('sessionEnergy: null for a stretch session; a linked warm-up inside the session is removed', () => {
    const s = session(at(12, 7), 70)
    const sets = Array.from({ length: 20 }, (_, i) => set(s.id, s.startedAt + i * 3 * MIN))
    const plain = sessionEnergy(s, sets, () => 'chest', () => 80)!
    const warm = activity(s.startedAt, { type: 'treadmill', sessionId: s.id, durationSec: 600 })
    const less = sessionEnergy(s, sets, () => 'chest', () => 80, [warm])!
    expect(less.kcal).toBeLessThan(plain.kcal)
    expect(sessionEnergy({ ...s, kind: 'stretch' }, sets, () => 'chest', () => 80)).toBeNull()
    // An activity linked to another session changes nothing.
    expect(sessionEnergy(s, sets, () => 'chest', () => 80, [{ ...warm, sessionId: 'other' }])!.kcal).toBe(plain.kcal)
  })
})

describe('weekly load (§6.4)', () => {
  const lift = session(at(12, 7), 70, { effort: 7 })
  const warm = activity(lift.startedAt, { type: 'treadmill', sessionId: lift.id, durationSec: 600, effort: 4 })
  const tennis = activity(at(12, 8), { durationSec: 5400, effort: 5 })
  const run = activity(at(12, 9), { type: 'run', variant: undefined, durationSec: 2700, distanceM: 8000 })

  it('minutes by kind: the warm-up counts once, under running', () => {
    const w = weekLoad({ sessions: [lift], activities: [warm, tennis, run] })
    expect(w.seconds).toEqual({ lifting: 60 * 60, mobility: 0, running: 600 + 2700, racket: 5400, conditioning: 0, other: 0 })
    expect(sessionSeconds(lift, [warm])).toBe(3600)
    expect(w.totalSec).toBe(3600 + 600 + 2700 + 5400)
  })
  it('load only when ≥ 80 % of minutes are rated; never imputed', () => {
    const partial = weekLoad({ sessions: [lift], activities: [warm, tennis, run] })
    expect(partial.ratedSec).toBe(3600 + 600 + 5400)
    expect(partial.ratedShare).toBeCloseTo(9600 / 12300, 6)
    expect(partial.ratedShare).toBeLessThan(LOAD_RATED_SHARE)
    expect(partial.load).toBeNull()
    const full = weekLoad({ sessions: [lift], activities: [warm, tennis, { ...run, effort: 3 }] })
    expect(full.load).toBeCloseTo(7 * 60 + 4 * 10 + 5 * 90 + 3 * 45, 6)
    expect(weekLoad({ sessions: [], activities: [] }).load).toBeNull()
  })
  it('stretch sessions count as mobility; live entries are skipped', () => {
    const w = weekLoad({
      sessions: [session(at(12, 7), 20, { kind: 'stretch', effort: 2 }), session(at(12, 8), 60, { endedAt: null })],
      activities: [activity(at(12, 9), { endedAt: null, durationSec: 0 })],
    })
    expect(w.seconds.mobility).toBe(1200)
    expect(w.seconds.lifting).toBe(0)
    expect(w.load).toBe(40)
  })
  it('active kcal = lifting + activities', () => {
    const ctx = { bodyweightKg: 80 }
    const w = weekLoad({ sessions: [lift], activities: [warm, tennis], liftingKcal: () => 250, activityCtx: () => ctx })
    const acts = activityActiveKcal(warm, ctx)! + activityActiveKcal(tennis, ctx)!
    expect(w.kcal.lifting).toBe(250)
    expect(w.kcal.activities).toBeCloseTo(acts, 6)
    expect(w.kcal.total).toBeCloseTo(250 + acts, 6)
  })
  it('3.1.0: an unrated activity counts its heart-rate effort; a rating by feel wins (§18.4)', () => {
    // A steady hour and a half at 50 % of the heart-rate reserve: 3.5 unrounded (shown as 4).
    const hr = hrEffort({ bpm: new Array<number>(5400).fill(125), durationSec: 5400, profile: { maxHr: 190, restingHr: 60 }, at: at(12, 8) })
    const unratedTennis = { ...tennis, effort: null }
    const byId = new Map<string, HrEffortResult>([[unratedTennis.id, hr], [run.id, { status: 'none', reason: 'no-max', hrSec: 2700, coverage: 1 }]])
    const w = weekLoad({ sessions: [lift], activities: [warm, unratedTennis, run], hrEffort: (a) => byId.get(a.id) })
    expect(w.ratedSec).toBe(3600 + 600 + 5400)
    expect(w.hrSec).toBe(5400)
    // The run has no rating and no heart-rate effort: under the 80 % gate, so no load.
    expect(w.load).toBeNull()
    const full = weekLoad({ sessions: [lift], activities: [warm, unratedTennis, { ...run, effort: 3 }], hrEffort: (a) => byId.get(a.id) })
    expect(hr.status === 'ok' && hr.exact).toBeCloseTo(3.5, 6)
    expect(full.load).toBeCloseTo(7 * 60 + 4 * 10 + 3.5 * 90 + 3 * 45, 6)
    // Rated by feel (5): the heart-rate effort (3.5) is not used.
    const rated = weekLoad({ sessions: [lift], activities: [warm, tennis, { ...run, effort: 3 }], hrEffort: () => hr })
    expect(rated.hrSec).toBe(0)
    expect(rated.load).toBeCloseTo(7 * 60 + 4 * 10 + 5 * 90 + 3 * 45, 6)
    // Without the callback nothing changes (lifting sessions never use heart rate).
    expect(weekLoad({ sessions: [lift], activities: [warm, unratedTennis, run] }).hrSec).toBe(0)
  })
  it('vs the 4-week average: weeks without a value are left out', () => {
    expect(compareWithAverage(600, [400, null, 600, 500, 9999])).toEqual({ average: 500, weeks: 3, ratio: 1.2 })
    expect(compareWithAverage(600, [null, null])).toEqual({ average: null, weeks: 0, ratio: null })
    expect(compareWithAverage(null, [300]).ratio).toBeNull()
  })
})

describe('the week card activities row', () => {
  it('stand-alone finished activities by type in picker order; running distance', () => {
    const list = [
      activity(at(12, 7)),
      activity(at(12, 8), { durationSec: 5400 }),
      activity(at(12, 9), { type: 'run', durationSec: 2700, distanceM: 8000 }),
      activity(at(12, 9, 18), { type: 'treadmill', durationSec: 600, sessionId: 's' }),
      activity(at(12, 10), { endedAt: null, durationSec: 0 }),
      activity(at(12, 10, 12), { type: 'padel', label: 'Padel', durationSec: 3600 }),
    ]
    const s = weekActivitySummary(list)
    expect(s.count).toBe(4)
    expect(s.byType).toEqual([
      { type: 'run', count: 1, totalSec: 2700 },
      { type: 'tennis', count: 2, totalSec: 9000 },
      { type: 'other', count: 1, totalSec: 3600 },
    ])
    expect(s.totalSec).toBe(2700 + 9000 + 3600)
    expect(s.runningDistanceM).toBe(8000)
  })
})

describe('per-family series (§10.1 row 14)', () => {
  const runs = [
    activity(at(12, 1), { type: 'run', durationSec: 1500, distanceM: 5000 }), // 5:00
    activity(at(12, 3), { type: 'run', durationSec: 3300, distanceM: 10_000 }), // 5:30
    activity(at(12, 8), { type: 'treadmill', durationSec: 1200, segments: [{ durationSec: 1200, speedKmh: 12, inclinePct: 1 }] }), // 4 km, 5:00
    activity(at(12, 9), { type: 'run', durationSec: 900, distanceM: 2900 }),
    activity(at(12, 9, 18), { type: 'run', durationSec: 1800 }), // no distance
    activity(at(12, 10), { type: 'tennis', durationSec: 3600 }),
  ]
  it('running points, weekly distance, longest run', () => {
    const pts = runPoints(runs)
    expect(pts.map((p) => [p.type, Math.round(p.distanceM), Math.round(p.paceSecPerKm)])).toEqual([
      ['run', 5000, 300],
      ['run', 10000, 330],
      ['treadmill', 4000, 300],
      ['run', 2900, 310],
    ])
    expect(weeklyDistance(pts, 0).map((w) => [w.runs, Math.round(w.distanceM)])).toEqual([
      [2, 15000],
      [2, 6900],
    ])
    expect(longestRun(pts)?.distanceM).toBe(10_000)
    expect(longestRun([])).toBeNull()
  })
  it('best average pace for runs of at least 3 / 5 / 10 km', () => {
    const best = bestAveragePace(runPoints(runs))
    expect(best.map((b) => [b.minDistanceM, b.best && Math.round(b.best.paceSecPerKm)])).toEqual([
      [3000, 300],
      [5000, 300],
      [10_000, 330],
    ])
    expect(bestAveragePace([]).every((b) => b.best === null)).toBe(true)
  })
  it('tennis hours per week and the match record', () => {
    const t = [
      activity(at(12, 1), { mode: 'match', tennis: { result: 'won' } }),
      activity(at(12, 2), { mode: 'match', variant: 'singles', tennis: { result: 'lost', score: '4-6' } }),
      activity(at(12, 3), { mode: 'match' }),
      activity(at(12, 8), { mode: 'practice' }),
      activity(at(12, 9), { tennis: { result: 'unfinished' } }),
    ]
    expect(weeklyTennis(t, 0).map((w) => [w.sessions, w.seconds])).toEqual([
      [3, 3 * 3600],
      [2, 2 * 3600],
    ])
    expect(matchRecord(t)).toEqual({ won: 1, lost: 1, unfinished: 1, noResult: 1 })
    expect(matchRecord(t, 'singles')).toEqual({ won: 0, lost: 1, unfinished: 0, noResult: 0 })
  })
  it('jump rope: skips and skips per minute', () => {
    const r = ropePoints([
      activity(at(12, 2), { type: 'jump-rope', durationSec: 900, jumps: { count: 1100, rounds: 10, workSec: 600 } }),
      activity(at(12, 1), { type: 'jump-rope', durationSec: 600 }),
    ])
    expect(r.map((p) => [p.skips, p.perMinute, p.rounds])).toEqual([
      [null, null, null],
      [1100, 110, 10],
    ])
  })
})
