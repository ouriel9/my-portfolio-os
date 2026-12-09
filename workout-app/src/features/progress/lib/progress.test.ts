import { describe, expect, it } from 'vitest'
import { buildPRBook, prsForSet } from '@/core/stats'
import { startOfWeek } from '@/core/dates'
import { WEEK_START, type Session, type WorkoutSet } from '@/core/types'
import { makeBodyweightAt } from './bodyweight'
import { roundShown } from '../format'
import { availableMetrics, defaultMetricFor, e1rmSources, inRange, metricSeries, rangeStart, withDurations } from './metrics'
import { buildPRFeed, exercisePRs } from './prFeed'
import { bucketByWeek, groupByBand, muscleRows, shiftWeek, weekBounds, weekStartFor, weekWorkouts } from './weeks'
import { exerciseSeries } from '@/core/stats'

let n = 0
const set = (
  sessionId: string,
  weightKg: number,
  reps: number,
  at: number,
  kind: WorkoutSet['kind'] = 'normal',
  exerciseId = 'ex',
): WorkoutSet => ({
  id: `s${n++}`,
  sessionId,
  sessionExerciseId: `se-${sessionId}`,
  exerciseId,
  index: n,
  kind,
  weightKg,
  reps,
  rpe: null,
  done: true,
  completedAt: at,
  createdAt: at,
})

/* ───────────────────────── PR feed ───────────────────────── */

describe('PR feed builder', () => {
  it('never mints PRs in the first session', () => {
    const r = exercisePRs('ex', [set('a', 60, 8, 1), set('a', 70, 8, 2), set('a', 80, 8, 3)])
    expect(r.events).toHaveLength(0)
    expect(r.kindsBySet.size).toBe(0)
  })

  it('one event per exercise per session with the best headline', () => {
    const sets = [set('a', 60, 8, 1), set('b', 62.5, 8, 10), set('b', 65, 6, 11), set('c', 65, 7, 20)]
    const r = exercisePRs('ex', sets)
    expect(r.events.map((e) => e.sessionId)).toEqual(['b', 'c'])
    const b = r.events[0]
    expect(b.kind).toBe('e1rm')
    expect(b.kinds).toContain('weight')
    expect(b.setIds).toHaveLength(2)
    // c: 65 × 7 beats 65 × 6 → e1RM PR (heavier e1RM), not just reps
    expect(r.events[1].kind).toBe('e1rm')
  })

  it('rep PR at a load used before', () => {
    const r = exercisePRs('ex', [set('a', 60, 8, 1), set('b', 60, 9, 10)])
    // 60 × 9 has a higher e1RM than 60 × 8, so e1RM wins the headline; reps only when nothing else
    expect(r.events[0].kind).toBe('e1rm')
    const r2 = exercisePRs('ex', [set('a', 60, 12, 1), set('b', 60, 11, 5), set('c', 50, 13, 10), set('d', 50, 14, 20)])
    expect(r2.events.find((e) => e.sessionId === 'd')!.kind).toBe('reps')
  })

  it('assisted pull-ups only earn "less assistance" (no weight PR)', () => {
    const traits = { bodyweight: true }
    const r = exercisePRs('pu', [set('a', -30, 8, 1), set('b', -25, 8, 10), set('c', 5, 6, 20)], traits)
    expect(r.events[0].kind).toBe('assist')
    expect(r.events[1].kind).toBe('weight')
    expect(r.events.every((e) => !e.kinds.includes('e1rm'))).toBe(true)
  })

  it('ignores warm-ups and drop sets for e1RM', () => {
    const r = exercisePRs('ex', [set('a', 60, 8, 1), set('b', 100, 5, 10, 'warmup'), set('c', 70, 5, 20, 'drop')])
    expect(r.events.map((e) => e.sessionId)).toEqual(['c'])
    expect(r.events[0].kinds).not.toContain('e1rm')
  })

  it('matches core prsForSet (and the e1RM chart flags) on randomised histories', () => {
    let seed = 7
    const rand = () => ((seed = (seed * 1664525 + 1013904223) >>> 0) / 2 ** 32)
    for (let trial = 0; trial < 40; trial++) {
      const bodyweight = trial % 3 === 0
      const traits = { bodyweight }
      const sets: WorkoutSet[] = []
      let t = 1
      for (let s = 0; s < 12; s++) {
        const count = 1 + Math.floor(rand() * 4)
        for (let k = 0; k < count; k++) {
          const w = bodyweight ? Math.round((rand() * 40 - 25) / 2.5) * 2.5 : 40 + Math.round((rand() * 30) / 2.5) * 2.5
          const kind = rand() < 0.1 ? 'warmup' : rand() < 0.1 ? 'drop' : 'normal'
          // 3–15 reps: histories with only 11+ rep sets have no e1RM baseline yet.
          sets.push(set(`t${trial}-${s}`, w, 3 + Math.floor(rand() * 13), t++, kind))
        }
      }
      const { kindsBySet } = exercisePRs('ex', sets, traits)
      const firstSession = sets.find((s) => s.kind !== 'warmup')?.sessionId
      for (const s of sets) {
        if (s.sessionId === firstSession) continue
        const history = sets.filter((h) => h.completedAt < s.completedAt)
        expect(kindsBySet.get(s.id) ?? []).toEqual(prsForSet(s, history, traits))
      }
      // The e1RM chart flags exactly the sessions with an e1RM PR set (low-confidence points aside).
      const e1rmSessions = new Set(sets.filter((s) => kindsBySet.get(s.id)?.includes('e1rm')).map((s) => s.sessionId))
      for (const p of metricSeries(exerciseSeries(sets, traits), 'e1rm')) {
        expect(p.pr).toBe(!p.lowConfidence && e1rmSessions.has(p.sessionId))
      }
    }
  })

  it('assisted → strict: the first 0 kg set is "less assistance", later ones are rep records', () => {
    const traits = { bodyweight: true }
    const strict = set('c', 0, 3, 20)
    const r = exercisePRs('pu', [set('a', -10, 8, 1), set('b', -5, 8, 10), strict, set('d', 0, 5, 30)], traits)
    expect(r.events.map((e) => e.kind)).toEqual(['assist', 'assist', 'reps'])
    expect(r.kindsBySet.get(strict.id)).toEqual(['assist'])
  })

  it('aggregates across exercises, newest first, with per-session counts', () => {
    const byEx = new Map([
      ['a', [set('s1', 60, 8, 1, 'normal', 'a'), set('s2', 65, 8, 10, 'normal', 'a')]],
      ['b', [set('s1', 20, 10, 2, 'normal', 'b'), set('s2', 22, 10, 11, 'normal', 'b'), set('s3', 24, 10, 30, 'normal', 'b')]],
    ])
    const feed = buildPRFeed(byEx, () => ({}))
    expect(feed.events.map((e) => e.sessionId)).toEqual(['s3', 's2', 's2'])
    expect(feed.countBySession.get('s2')).toBe(2)
    expect(feed.countBySession.get('s3')).toBe(1)
    expect(feed.countBySession.has('s1')).toBe(false)
  })
})

/* ───────────────────────── Metrics ───────────────────────── */

describe('no baseline, no PR: every surface agrees', () => {
  // Decision: an exercise's first session, and for e1RM its first set of ≤ 10 performed reps,
  // only set the baseline. The PR book keeps them as records, but the live banner, the workout
  // summary (prsForSet), the PR feed and history marks (exercisePRs) and the chart flags
  // (metricSeries) never announce them as a new PR.
  it('a fatigued 40 × 10 after 40 × 12–14 is not an e1RM PR anywhere', () => {
    const sets = [set('a', 40, 12, 1), set('a', 40, 13, 2), set('b', 40, 14, 10), set('b', 40, 12, 11), set('b', 40, 10, 12)]
    const fatigued = sets[4]
    expect(prsForSet(fatigued, sets.slice(0, 4))).toEqual([])
    const { events, kindsBySet } = exercisePRs('ex', sets)
    expect(kindsBySet.get(fatigued.id)).toBeUndefined()
    expect(events.map((e) => e.kinds)).toEqual([['reps']])
    expect(buildPRBook(sets).e1rm?.setId).toBe(fatigued.id)
  })
  it('the chart flags the first e1RM that beats an earlier ≤ 10-rep estimate, as the feed does', () => {
    const sets = [set('a', 30, 12, 1), set('b', 40, 10, 10), set('c', 42.5, 10, 20)]
    expect(metricSeries(exerciseSeries(sets), 'e1rm').map((p) => p.pr)).toEqual([false, false, true])
    expect(prsForSet(sets[1], [sets[0]])).toEqual(['weight'])
    const { kindsBySet } = exercisePRs('ex', sets)
    expect(kindsBySet.get(sets[1].id)).toEqual(['weight'])
    expect(kindsBySet.get(sets[2].id)).toEqual(['e1rm', 'weight'])
  })
  it('the baseline can be set earlier in the same session: a pyramid flags the chart as the feed does', () => {
    // 12+ rep history, then 40 × 10 (baseline), 45 × 10 and 50 × 8 beat it in the same session.
    const sets = [set('a', 30, 12, 1), set('b', 40, 10, 10), set('b', 45, 10, 11), set('b', 50, 8, 12)]
    expect(prsForSet(sets[2], sets.slice(0, 2))).toEqual(['e1rm', 'weight'])
    expect(exercisePRs('ex', sets).events.map((e) => e.kind)).toEqual(['e1rm'])
    expect(metricSeries(exerciseSeries(sets), 'e1rm').map((p) => p.pr)).toEqual([false, true])
    // …but never in an exercise's first session.
    const first = [set('a', 40, 10, 1), set('a', 45, 10, 2)]
    expect(metricSeries(exerciseSeries(first), 'e1rm').map((p) => p.pr)).toEqual([false])
  })
})

describe('metric series', () => {
  const series = exerciseSeries([
    set('a', 60, 8, 1),
    set('b', 62.5, 8, 10),
    set('c', 60, 8, 20),
    set('d', 65, 8, 30),
  ])
  it('flags chart PRs as a running maximum, never on the first point', () => {
    const pts = metricSeries(series, 'max')
    expect(pts.map((p) => p.pr)).toEqual([false, true, false, true])
  })
  it('low-confidence e1RM points are never PRs', () => {
    const s = exerciseSeries([set('a', 60, 8, 1), set('b', 70, 12, 10)])
    const pts = metricSeries(s, 'e1rm')
    expect(pts[1].lowConfidence).toBe(true)
    expect(pts[1].pr).toBe(false)
  })
  it('e1RM chart PRs come from performed reps, never from RPE (100 × 6 @ 7 after 100 × 8)', () => {
    const sets = [set('a', 100, 8, 1), set('b', 100, 8, 10), { ...set('c', 100, 6, 20), rpe: 7 }]
    const pts = metricSeries(exerciseSeries(sets), 'e1rm')
    // The plotted line still reads the RPE (≈ 129 against ≈ 125)…
    expect(pts[2].value).toBeGreaterThan(pts[1].value)
    // …but fewer reps at the same weight is no record, as in the banner and the PR feed.
    expect(pts.map((p) => p.pr)).toEqual([false, false, false])
    expect(prsForSet(sets[2], sets.slice(0, 2))).toEqual([])
    expect(exercisePRs('ex', sets).events).toHaveLength(0)
    const more = [...sets, set('d', 102.5, 8, 30)]
    expect(metricSeries(exerciseSeries(more), 'e1rm').at(-1)!.pr).toBe(true)
  })
  it('bodyweight exercises: a heavier bodyweight alone never flags an e1RM PR', () => {
    const t = { bodyweight: true }
    const sets = [set('a', 0, 8, 1), set('b', 0, 8, 10)]
    const pts = metricSeries(exerciseSeries(sets, t, (at) => (at < 5 ? 80 : 84)), 'e1rm')
    expect(pts[1].value).toBeGreaterThan(pts[0].value)
    expect(pts[1].pr).toBe(false)
  })
  it('bodyweight exercises lead with reps; e1RM and volume need a bodyweight', () => {
    expect(availableMetrics({ bodyweight: true }, false)).toEqual(['reps', 'max'])
    expect(availableMetrics({ bodyweight: true }, true)[0]).toBe('reps')
    expect(availableMetrics({}, false)[0]).toBe('e1rm')
  })
  it('ranges are calendar months back from today', () => {
    const now = new Date(2026, 11, 2, 15).getTime()
    expect(new Date(rangeStart('3m', now)!).getMonth()).toBe(8)
    expect(new Date(rangeStart('1y', now)!).getFullYear()).toBe(2025)
    expect(rangeStart('all', now)).toBeNull()
    const pts = [{ at: new Date(2026, 5, 1).getTime() }, { at: new Date(2026, 10, 20).getTime() }]
    expect(inRange(pts, '1m', now)).toHaveLength(1)
    expect(inRange(pts, 'all', now)).toHaveLength(2)
  })
})

describe('default chart metric', () => {
  /** One session per day: `sets` of (kg × reps). */
  const history = (sessions: Array<Array<[number, number]>>) =>
    sessions.flatMap((ss, i) => ss.map(([kg, r], k) => set(`d${i}`, kg, r, i * 864e5 + k * 60_000)))

  it('opens on e1RM for low-rep work', () => {
    const sets = history(Array.from({ length: 8 }, (_, i) => [[80 + i * 2.5, 6], [80 + i * 2.5, 6]]))
    expect(defaultMetricFor(exerciseSeries(sets), sets, {})).toBe('e1rm')
  })

  it('high-rep work at a fixed load opens on reps (calf raise 100 × 13 → 21)', () => {
    const sets = history(Array.from({ length: 18 }, (_, i) => [[100, 13 + Math.floor(i / 2)], [100, 12 + Math.floor(i / 2)]]))
    const series = exerciseSeries(sets)
    // e1RM exists only for the first sessions (≤ 12 reps), so the chart would show a false decline.
    expect(series.filter((p) => p.e1rm != null).length).toBeLessThan(4)
    expect(defaultMetricFor(series, sets, {})).toBe('reps')
  })

  it('high-rep work with rising loads opens on weight (double progression)', () => {
    const sets = history(Array.from({ length: 12 }, (_, i) => [[10 + Math.floor(i / 3) * 2.5, 12 + (i % 3) * 3]]))
    expect(defaultMetricFor(exerciseSeries(sets), sets, {})).toBe('max')
  })

  it('bodyweight → reps, timed → time', () => {
    const sets = history([[[0, 10]], [[0, 12]]])
    expect(defaultMetricFor(exerciseSeries(sets, { bodyweight: true }), sets, { bodyweight: true })).toBe('reps')
    expect(defaultMetricFor([], [], {}, true)).toBe('time')
    expect(availableMetrics({}, false, true)).toEqual(['time'])
  })

  it('looks at the current block: an old low-rep phase does not keep e1RM as the default', () => {
    const old = Array.from({ length: 20 }, (_, i): Array<[number, number]> => [[60, 8 + (i % 2)]])
    const now = Array.from({ length: 12 }, (_, i): Array<[number, number]> => [[40, 15 + (i % 4)]])
    const sets = history([...old, ...now])
    expect(defaultMetricFor(exerciseSeries(sets), sets, {})).not.toBe('e1rm')
  })
})

describe('e1RM source set', () => {
  it('names the set that produced the estimate: a higher 11–12-rep estimate wins, drawn low-confidence', () => {
    const a = set('a', 100, 12, 1) // chart e1RM 140 (low confidence, wins)
    const b = set('a', 100, 8, 2) //  ≈ 125 (confident)
    const series = exerciseSeries([a, b])
    const src = e1rmSources([a, b], {})
    expect(src.get('a')?.id).toBe(a.id)
    expect(series[0].e1rmLowConfidence).toBe(true)
    expect(series[0].e1rm).toBeCloseTo(140)
  })
  it('names the ≤ 10-rep set when its estimate is the higher one', () => {
    const a = set('a', 70, 12, 1) // 98 (low confidence)
    const b = set('a', 90, 6, 2) //  ≈ 107 (confident, wins)
    const series = exerciseSeries([a, b])
    expect(e1rmSources([a, b], {}).get('a')?.id).toBe(b.id)
    expect(series[0].e1rmLowConfidence).toBe(false)
    expect(series[0].best).toMatchObject({ weightKg: 90, reps: 6 })
  })
  it('falls back to the best 11–12-rep set when that is all there is', () => {
    const a = set('a', 50, 11, 1)
    const b = set('a', 52.5, 12, 2)
    expect(e1rmSources([a, b, set('a', 40, 20, 3)], {}).get('a')?.id).toBe(b.id)
  })
})

describe('timed sets', () => {
  it('chart the longest hold per session', () => {
    const t = (sid: string, sec: number, at: number): WorkoutSet => ({ ...set(sid, 0, 0, at), reps: null, durationSec: sec })
    const sets = [t('a', 30, 1), t('a', 45, 2), t('b', 50, 10)]
    const pts = metricSeries(withDurations(exerciseSeries(sets), sets), 'time')
    expect(pts.map((p) => p.value)).toEqual([45, 50])
    expect(pts[1].pr).toBe(true)
  })
})

describe('shown rounding', () => {
  it('rounds estimates under 40 to 0.5 and whole numbers above, so deltas match the readouts', () => {
    const last = roundShown('load', 10.25, 'kg', true)
    const first = roundShown('load', 10.5, 'kg', true)
    expect(last - first).toBe(0) // 10.25 shows as 10.5: "↓ 0.5 since …" would contradict it
    expect(roundShown('load', 93.4, 'kg', true)).toBe(93)
    expect(roundShown('load', 62.504, 'kg')).toBe(62.5)
    expect(roundShown('time', 44.6, 'kg')).toBe(45)
  })
})

/* ───────────────────────── Weeks ───────────────────────── */

describe('week bucketing', () => {
  const day = (m: number, d: number, h = 12) => new Date(2026, m - 1, d, h).getTime()
  it('weeks start by language by default (Sunday in Hebrew, Monday in English)', () => {
    expect(weekStartFor('he', WEEK_START.byLanguage)).toBe(0)
    expect(weekStartFor('en', WEEK_START.byLanguage)).toBe(1)
    // No setting yet (a fresh row), or a value this build does not know: by language too.
    expect(weekStartFor('he', undefined)).toBe(0)
    expect(weekStartFor('en', null)).toBe(1)
    expect(weekStartFor('en', 3 as never)).toBe(1)
  })
  it('a day the lifter picked wins in every language', () => {
    expect(weekStartFor('he', WEEK_START.monday)).toBe(1)
    expect(weekStartFor('en', WEEK_START.monday)).toBe(1)
    expect(weekStartFor('he', WEEK_START.sunday)).toBe(0)
    expect(weekStartFor('en', WEEK_START.sunday)).toBe(0)
  })
  it('settings stored before "by language" existed: 0 (only ever the default) follows the language, 1 stays Monday', () => {
    // v1 and early v2 rows (and their backups) hold 0 = the old default, or 1 = Monday picked.
    expect(WEEK_START).toEqual({ byLanguage: 0, monday: 1, sunday: 7 })
    expect(weekStartFor('en', 0)).toBe(1)
    expect(weekStartFor('he', 0)).toBe(0)
    expect(weekStartFor('he', 1)).toBe(1)
    // An explicit Sunday (7) is still Sunday in the week maths of a build that reads it raw.
    expect(new Date(startOfWeek(day(12, 2), 7 as never)).getDay()).toBe(0)
  })
  it('bounds are local midnights, 7 days apart', () => {
    // Wed 2 Dec 2026
    const { start, end } = weekBounds(day(12, 2), 0)
    expect(new Date(start).getDay()).toBe(0)
    expect(new Date(start).getDate()).toBe(29)
    expect(new Date(end).getDate()).toBe(6)
    expect(new Date(weekBounds(day(12, 2), 1).start).getDay()).toBe(1)
  })
  it('steps across DST changes by calendar days', () => {
    // Israel DST ends late October; a week step must land on Sunday midnight.
    const { start } = weekBounds(day(10, 20), 0)
    const next = shiftWeek(start, 1)
    expect(new Date(next).getDay()).toBe(0)
    expect(new Date(next).getHours()).toBe(0)
  })
  it('buckets Saturday and Sunday into different Sunday-first weeks', () => {
    const b = bucketByWeek([day(11, 28), day(11, 29), day(12, 2)], (t) => t, 0)
    expect([...b.values()].map((v) => v.length)).toEqual([1, 2])
    const m = bucketByWeek([day(11, 28), day(11, 29), day(12, 2)], (t) => t, 1)
    expect([...m.values()].map((v) => v.length)).toEqual([2, 1])
  })
  it('a workout past midnight into a new week counts once, whole, in the week it started', () => {
    // Sat 5 Dec 23:50 → Sun 6 Dec 00:20; weeks start on Sunday.
    const started = new Date(2026, 11, 5, 23, 50).getTime()
    const sess: Session = { id: 'late', title: 'A', startedAt: started, endedAt: started + 30 * 60_000, exercises: [] }
    const sets = [set('late', 60, 8, started + 5 * 60_000), set('late', 60, 8, started + 8 * 60_000), set('late', 60, 8, started + 15 * 60_000)]
    const prev = weekBounds(started, 0)
    const next = weekBounds(prev.end, 0)
    const a = weekWorkouts([sess], sets, prev.start, prev.end)
    const b = weekWorkouts([sess], sets, next.start, next.end)
    expect(a.workouts).toHaveLength(1)
    expect(a.hardSets).toBe(3)
    expect(b.workouts).toHaveLength(0)
    expect(b.hardSets).toBe(0)
  })
  it('muscle rows sort by sets and group by the 10–20 band', () => {
    const rows = muscleRows({ chest: 12, triceps: 22, biceps: 6, lats: 0, quads: 10 })
    expect(rows.map((r) => r.muscle)).toEqual(['triceps', 'chest', 'quads', 'biceps'])
    expect(groupByBand(rows).map((g) => [g.group, g.rows.length])).toEqual([
      ['above', 1],
      ['in', 2],
      ['below', 1],
    ])
  })
})

/* ───────────────────────── Bodyweight ───────────────────────── */

describe('bodyweight lookup', () => {
  const e = (day: string, kg: number) => ({ id: day, day, kg, createdAt: 0 })
  const at = makeBodyweightAt([e('2026-11-20', 82), e('2026-11-01', 83), e('2026-11-27', 81.5)])
  it('uses the latest entry on or before the day, else the earliest', () => {
    expect(at(new Date(2026, 10, 25).getTime())).toBe(82)
    expect(at(new Date(2026, 10, 27, 23).getTime())).toBe(81.5)
    expect(at(new Date(2026, 9, 1).getTime())).toBe(83)
    expect(makeBodyweightAt([])(0)).toBeNull()
  })
})
