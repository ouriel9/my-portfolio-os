/**
 * v3 phase 1 log form, live timer and helpers (V3-SPEC §6.1, §6.5, §10.1 rows 2, 3, 5;
 * [act §11] 2, 7, 19). Fixtures are invented values only.
 */
import { describe, expect, it } from 'vitest'
import { activityEnergy } from '@/core/activityEnergy'
import type { Activity, Session } from '@/core/types'
import {
  addDraftSegment,
  checkDraft,
  draftDurationSec,
  draftEnergy,
  draftFromActivity,
  draftValues,
  newDraft,
  removeDraftSegment,
  setDuration,
  setRunField,
  setSegment,
  setStart,
  clampEndToNow,
} from './draft'
import { jumpRopeSummary, totalSkips } from './jumpRope'
import { linkableSession, linkWindowEndsAt } from './link'
import { canEndAt, DEFAULT_SUGGESTED_SEC, endDraft, formatStopwatch, liveCheckAt, liveView, setLiveEnd } from './live'
import { lastTennisChoice, median, recentDurations, recentOtherLabels } from './recent'
import { activityChoiceNames, activityDistanceM, activityPaceSecPerKm, activitySpeedKmh, activityTitle, familyOf, isStandalone } from './stats'
import { addSegment, normalizeSegments, removeSegment, segmentsAvgKmh, segmentsDistanceM, segmentsTotalSec, treadmillDistanceM } from './treadmill'
import { checkActivity } from './validate'

const NOW = new Date(2026, 11, 9, 18, 0).getTime()
const MIN = 60_000
let n = 0
const act = (over: Partial<Activity> = {}): Activity => ({
  id: `a${++n}`,
  type: 'run',
  startedAt: NOW - 120 * MIN,
  endedAt: NOW - 75 * MIN,
  durationSec: 2700,
  source: 'manual',
  createdAt: 0,
  updatedAt: 0,
  ...over,
})
const codes = (list: { code: string }[]) => list.map((x) => x.code)

describe('treadmill segments', () => {
  it('totals, distance and average speed', () => {
    const segs = [
      { durationSec: 600, speedKmh: 10, inclinePct: 1 },
      { durationSec: 300, speedKmh: 13, inclinePct: 1 },
      { durationSec: null, speedKmh: 8, inclinePct: 0 },
    ]
    expect(segmentsTotalSec(segs)).toBe(900)
    expect(segmentsDistanceM(segs)).toBeCloseTo(1666.67 + 1083.33, 1)
    expect(segmentsAvgKmh(segs)).toBeCloseTo(11, 6)
    expect(segmentsAvgKmh([{ durationSec: null, speedKmh: 10 }])).toBeNull()
  })
  it('normalize: one segment covers the whole entry; incomplete ones are dropped; incline defaults to 0', () => {
    expect(normalizeSegments([{ durationSec: null, speedKmh: 10.29, inclinePct: null }], 1800)).toEqual([{ durationSec: 1800, speedKmh: 10.29, inclinePct: 0 }])
    expect(
      normalizeSegments(
        [
          { durationSec: 600, speedKmh: 10, inclinePct: 2 },
          { durationSec: 300, speedKmh: 12, inclinePct: null },
          { durationSec: null, speedKmh: 12, inclinePct: 1 },
        ],
        null,
      ),
    ).toEqual([
      { durationSec: 600, speedKmh: 10, inclinePct: 2 },
      { durationSec: 300, speedKmh: 12, inclinePct: 0 },
    ])
    expect(normalizeSegments([{ durationSec: 600, speedKmh: null, inclinePct: 3 }], 600)).toBeUndefined()
  })
  it('"+ segment" copies speed and incline; the first segment keeps the whole time; the list never empties', () => {
    const two = addSegment([{ durationSec: null, speedKmh: 10, inclinePct: 1 }], 1200)
    expect(two).toEqual([
      { durationSec: 1200, speedKmh: 10, inclinePct: 1 },
      { durationSec: null, speedKmh: 10, inclinePct: 1 },
    ])
    expect(removeSegment(two, 0)).toEqual([{ durationSec: null, speedKmh: 10, inclinePct: 1 }])
    expect(removeSegment([{ durationSec: 1, speedKmh: 1, inclinePct: 1 }], 0)).toEqual([{ durationSec: null, speedKmh: null, inclinePct: null }])
  })
  it('distance: the typed display distance wins, else the segments', () => {
    expect(treadmillDistanceM({ distanceM: 5000, durationSec: 1800, segments: [{ durationSec: 1800, speedKmh: 10, inclinePct: 0 }] })).toBe(5000)
    expect(treadmillDistanceM({ distanceM: null, durationSec: 1800, segments: [{ durationSec: 99, speedKmh: 10, inclinePct: 0 }] })).toBeCloseTo(5000, 6)
    expect(treadmillDistanceM({ durationSec: 1800 })).toBeNull()
  })
})

describe('jump rope', () => {
  it('per-round skips sum; summary with cadence and rest', () => {
    expect(totalSkips([120, null, 130, 0])).toBe(250)
    expect(totalSkips([])).toBeNull()
    const s = jumpRopeSummary({ durationSec: 900, jumps: { count: 1100, rounds: 10, workSec: 600 } })
    expect(s).toEqual({ skips: 1100, rounds: 10, workSec: 600, restSec: 300, perMinute: 110, doubleUnders: false })
    expect(jumpRopeSummary({ durationSec: 600 })).toMatchObject({ skips: null, rounds: null, workSec: 600, restSec: 0, perMinute: null })
  })
})

describe('stats', () => {
  it('distance, speed, pace by type; unknown types read as other', () => {
    const run = act({ distanceM: 8000, durationSec: 2700 })
    expect(activityDistanceM(run)).toBe(8000)
    expect(activitySpeedKmh(run)).toBeCloseTo(10.667, 3)
    expect(activityPaceSecPerKm(run)).toBe(337.5)
    const tm = act({ type: 'treadmill', durationSec: 1800, segments: [{ durationSec: 1800, speedKmh: 12, inclinePct: 1 }] })
    expect(activityDistanceM(tm)).toBeCloseTo(6000, 6)
    expect(activitySpeedKmh(tm)).toBeCloseTo(12, 6)
    expect(activityDistanceM(act({ type: 'tennis', distanceM: 3000 }))).toBeNull()
    expect(familyOf(act({ type: 'padel' }))).toBe('other')
    expect(familyOf(act({ type: 'tennis' }))).toBe('racket')
    expect(familyOf(act({ type: 'jump-rope' }))).toBe('conditioning')
    expect(isStandalone(act())).toBe(true)
    expect(isStandalone(act({ sessionId: 's1' }))).toBe(false)
    expect(isStandalone(act({ endedAt: null }))).toBe(false)
  })
})

describe('names', () => {
  it('catalog name, an "other" label, an unknown type by label or id', () => {
    expect(activityTitle({ type: 'tennis' }, 'he')).toEqual({ name: 'טניס', generic: false })
    expect(activityTitle({ type: 'other', label: ' Padel ' }, 'en')).toEqual({ name: 'Padel', generic: true })
    expect(activityTitle({ type: 'other' }, 'en')).toEqual({ name: 'Other', generic: false })
    expect(activityTitle({ type: 'padel' }, 'en')).toEqual({ name: 'padel', generic: true })
    expect(activityTitle({ type: 'padel', label: 'Padel' }, 'he')).toEqual({ name: 'Padel', generic: true })
  })
  it('variant and mode words', () => {
    expect(activityChoiceNames({ type: 'tennis', variant: 'doubles', mode: 'match' }, 'en')).toEqual(['Doubles', 'Match'])
    expect(activityChoiceNames({ type: 'tennis', variant: 'singles' }, 'he')).toEqual(['יחידים'])
    expect(activityChoiceNames({ type: 'run', variant: 'x' }, 'en')).toEqual([])
  })
})

describe('recent choices', () => {
  const list = [
    act({ type: 'other', label: 'Padel', startedAt: 10 }),
    act({ type: 'other', label: ' padel ', startedAt: 20 }),
    act({ type: 'other', label: 'Hike', startedAt: 5 }),
    act({ type: 'other', label: 'Yoga', startedAt: 30 }),
    act({ type: 'other', label: 'Swim', startedAt: 40 }),
    act({ type: 'other', label: 'Row', startedAt: 50 }),
    act({ type: 'other', label: 'Climb', startedAt: 60 }),
    act({ type: 'other', startedAt: 70 }),
    act({ type: 'tennis', variant: 'doubles', mode: 'practice', startedAt: 80 }),
  ]
  it('the last 5 distinct "other" labels, newest first, newest spelling', () => {
    expect(recentOtherLabels(list)).toEqual(['Climb', 'Row', 'Swim', 'Yoga', 'padel'])
    expect(recentOtherLabels(list, 2)).toEqual(['Climb', 'Row'])
  })
  it('the last tennis choice (variant and mode looked up separately)', () => {
    expect(lastTennisChoice(list)).toEqual({ variant: 'doubles', mode: 'practice' })
    expect(lastTennisChoice([act({ type: 'tennis', variant: 'singles', startedAt: 5 }), act({ type: 'tennis', mode: 'match', startedAt: 9 })])).toEqual({ variant: 'singles', mode: 'match' })
    expect(lastTennisChoice([])).toEqual({ variant: null, mode: null })
  })
  it('recent durations of a type and the median', () => {
    const runs = [act({ durationSec: 1800, startedAt: 1 }), act({ durationSec: 2400, startedAt: 2 }), act({ durationSec: 30, startedAt: 3 }), act({ durationSec: 3000, startedAt: 4 }), act({ durationSec: 600, startedAt: 5, endedAt: null })]
    expect(recentDurations(runs, 'run')).toEqual([3000, 2400, 1800])
    expect(median([3000, 2400, 1800])).toBe(2400)
    expect(median([1, 3])).toBe(2)
    expect(median([])).toBeNull()
  })
})

describe('checks: blocking vs soft ([act §11] 7, 19)', () => {
  it('duration missing or under 1 min blocks', () => {
    expect(codes(checkActivity({ type: 'run' }).errors)).toEqual(['duration-missing'])
    const short = checkActivity({ type: 'run', durationSec: 59 })
    expect(short.canSave).toBe(false)
    expect(codes(short.errors)).toEqual(['too-short'])
    expect(checkActivity({ type: 'run', durationSec: 60 }).canSave).toBe(true)
  })
  it('tennis needs singles / doubles; other needs a label; an unknown type needs neither', () => {
    expect(codes(checkActivity({ type: 'tennis', durationSec: 3600 }).errors)).toEqual(['variant-required'])
    expect(checkActivity({ type: 'tennis', variant: 'doubles', durationSec: 3600 }).canSave).toBe(true)
    expect(codes(checkActivity({ type: 'other', label: '  ', durationSec: 3600 }).errors)).toEqual(['label-required'])
    expect(checkActivity({ type: 'padel', durationSec: 3600 }).canSave).toBe(true)
  })
  it('soft warnings never block', () => {
    const r = checkActivity({
      type: 'run',
      durationSec: 600,
      distanceM: 8000, // 48 km/h
      hrAvg: 250,
      hrMax: 180,
    })
    expect(r.canSave).toBe(true)
    expect(codes(r.warnings)).toEqual(['speed-range', 'hr-range', 'hr-avg-above-max'])
    expect(r.warnings[0].range).toEqual([4, 25])
    expect(codes(checkActivity({ type: 'run', durationSec: 2700, distanceM: 8000, hrMax: 20 }).warnings)).toEqual(['hr-range'])
  })
  it('treadmill: speed and incline per segment, incomplete segments', () => {
    const r = checkActivity({
      type: 'treadmill',
      durationSec: 1200,
      segments: [
        { durationSec: 600, speedKmh: 30, inclinePct: 45 },
        { durationSec: 600, speedKmh: 10, inclinePct: 0 },
        { durationSec: null, speedKmh: 11, inclinePct: 0 },
      ],
    })
    expect(r.canSave).toBe(true)
    expect(r.warnings.map((w) => [w.code, w.segment])).toEqual([
      ['speed-range', 0],
      ['incline-range', 0],
      ['segment-incomplete', 2],
    ])
  })
  it('jump rope: cadence above 300 (not with double-unders), work above duration', () => {
    expect(codes(checkActivity({ type: 'jump-rope', durationSec: 600, jumps: { count: 4000, workSec: 700 } }).warnings)).toEqual(['work-above-duration', 'cadence-high'])
    expect(checkActivity({ type: 'jump-rope', durationSec: 600, jumps: { count: 4000, doubleUnders: true } }).warnings).toEqual([])
  })
})

describe('the log form draft', () => {
  it('new: start = now − duration until a time is picked', () => {
    let d = newDraft('run', { now: NOW })
    expect(d.startedAt).toBe(NOW)
    d = setDuration(d, 2700)
    expect(d.startedAt).toBe(NOW - 2700_000)
    d = setStart(d, NOW - 5 * 3600_000)
    d = setDuration(d, 1800)
    expect(d.startedAt).toBe(NOW - 5 * 3600_000)
    expect(draftValues(d)).toMatchObject({ startedAt: NOW - 5 * 3600_000, endedAt: NOW - 5 * 3600_000 + 1800_000, durationSec: 1800 })
  })
  it('run: any two of distance, time and pace fill the third', () => {
    let d = newDraft('run', { now: NOW })
    d = setRunField(d, 'distance', 8000)
    d = setRunField(d, 'duration', 2700)
    expect(d.paceSecPerKm).toBe(337.5)
    d = setRunField(d, 'pace', 300) // the two newest: pace, duration → distance
    expect(d.distanceM).toBe(9000)
    let e = newDraft('run', { now: NOW })
    e = setRunField(e, 'pace', 330)
    e = setRunField(e, 'distance', 10_000)
    expect(e.durationSec).toBe(3300)
    expect(e.startedAt).toBe(NOW - 3300_000)
  })
  it('tennis preselects the last choice (decision 13); values carry variant, mode, result, score', () => {
    const recent = [act({ type: 'tennis', variant: 'doubles', mode: 'match', startedAt: 1 })]
    let d = newDraft('tennis', { now: NOW, recent })
    expect([d.variant, d.mode]).toEqual(['doubles', 'match'])
    d = setDuration({ ...d, result: 'won', score: ' 6-4 3-6 10-7 ' }, 5400)
    expect(draftValues(d)).toMatchObject({ type: 'tennis', variant: 'doubles', mode: 'match', tennis: { result: 'won', score: '6-4 3-6 10-7' }, durationSec: 5400 })
    expect(newDraft('tennis', { now: NOW }).variant).toBeNull()
    expect(checkDraft(newDraft('tennis', { now: NOW })).errors.map((e) => e.code)).toEqual(['duration-missing', 'variant-required'])
  })
  it('treadmill: one segment covers the whole entry; with two the duration is their sum', () => {
    let d = newDraft('treadmill', { now: NOW })
    d = setDuration(d, 1800)
    d = setSegment(d, 0, { speedKmh: 10, inclinePct: 1 })
    expect(draftValues(d)).toMatchObject({ durationSec: 1800, segments: [{ durationSec: 1800, speedKmh: 10, inclinePct: 1 }] })
    d = addDraftSegment(d)
    expect(d.segments[0].durationSec).toBe(1800)
    d = setSegment(setSegment(d, 0, { durationSec: 600 }), 1, { durationSec: 300, speedKmh: 13 })
    expect(draftDurationSec(d)).toBe(900)
    expect(d.startedAt).toBe(NOW - 900_000)
    expect(draftValues(d)!.segments).toEqual([
      { durationSec: 600, speedKmh: 10, inclinePct: 1 },
      { durationSec: 300, speedKmh: 13, inclinePct: 1 },
    ])
    d = removeDraftSegment(d, 1)
    expect(draftValues(d)!.segments).toEqual([{ durationSec: 600, speedKmh: 10, inclinePct: 1 }])
  })
  it('jump rope and other', () => {
    const rope = setDuration({ ...newDraft('jump-rope', { now: NOW }), skips: 1100, rounds: 10, workSec: 600 }, 900)
    expect(draftValues(rope)!.jumps).toEqual({ count: 1100, rounds: 10, workSec: 600, doubleUnders: false })
    expect(draftValues(setDuration(newDraft('jump-rope', { now: NOW }), 600))!.jumps).toBeUndefined()
    const other = setDuration({ ...newDraft('other', { now: NOW, label: '  Padel  ' }), intensity: 'vigorous' as const }, 3600)
    expect(draftValues(other)).toMatchObject({ type: 'other', label: 'Padel', intensity: 'vigorous' })
  })
  it('common fields: HR, typed kcal, effort clamped, notes, link; a cleared value is written as cleared', () => {
    const d = setDuration({ ...newDraft('run', { now: NOW, sessionId: 's1' }), hrAvg: 151.4, kcal: 432.6, effort: 12, notes: '  ' }, 1200)
    expect(draftValues(d)).toMatchObject({ hrAvg: 151, hrMax: null, kcal: 433, effort: 10, notes: undefined, sessionId: 's1', distanceM: null })
  })
  it('edit keeps what the form does not show (device metrics, unknown fields) and the pause gap', () => {
    const a = act({ type: 'run', startedAt: NOW - 3600_000, endedAt: NOW - 600_000, durationSec: 2700, distanceM: 8000, metrics: { source: 'watch', kcalTotal: 700 } as Activity['metrics'] })
    const d = draftFromActivity(a)
    expect(d.pausedMs).toBe(300_000)
    expect(d.paceSecPerKm).toBe(337.5)
    const v = draftValues(setRunField(d, 'distance', 8200))!
    expect(v.endedAt).toBe(a.endedAt)
    expect(v.distanceM).toBe(8200)
    expect('metrics' in v).toBe(false)
    expect(draftEnergy(d, { bodyweightKg: 80 }, a)!.headline!.method).toBe('device')
  })
  it('an unknown type round-trips its id', () => {
    const d = draftFromActivity(act({ type: 'padel', label: 'Padel', durationSec: 3600 }))
    expect(draftValues(d)).toMatchObject({ type: 'padel', label: 'Padel', durationSec: 3600 })
  })
  it('the live calorie placeholder is the estimate the entry will get', () => {
    let d = newDraft('run', { now: NOW })
    expect(draftEnergy(d)).toBeNull()
    d = setRunField(setRunField(d, 'distance', 8000), 'duration', 2700)
    const e = draftEnergy(d, { bodyweightKg: 80 })!
    expect(e.headline!.method).toBe('pace')
    expect(e.headline!.kcal).toBe(activityEnergy({ ...draftValues(d)!, id: 'x', source: 'manual', createdAt: 0, updatedAt: 0 }, { bodyweightKg: 80 }).headline!.kcal)
  })
})

describe('the live activity', () => {
  const live = act({ type: 'tennis', variant: 'doubles', startedAt: NOW - 50 * MIN, endedAt: null, durationSec: 0, source: 'phone' })
  const pauses = { pauses: [{ from: NOW - 30 * MIN, to: NOW - 22 * MIN }] }

  it('elapsed moving time, paused flag, stopwatch format', () => {
    const v = liveView(live, pauses, NOW)
    expect(v.elapsedSec).toBe(42 * 60)
    expect(v.paused).toBe(false)
    expect(v.stale).toBe(false)
    expect(formatStopwatch(v.elapsedSec + 10.9)).toBe('00:42:10')
    expect(formatStopwatch(3 * 3600 + 5)).toBe('03:00:05')
    expect(liveView(live, { pauses: [{ from: NOW - MIN, to: null }] }, NOW).paused).toBe(true)
  })
  it('"Still going?" past the type\'s maxMin, ending at start + the median of the last 3 (else 60 min)', () => {
    const old = { ...live, startedAt: NOW - 301 * MIN }
    const none = liveView(old, undefined, NOW)
    expect(none.stale).toBe(true)
    expect(none.maxMin).toBe(300)
    expect(none.suggestedEndAt).toBe(old.startedAt + DEFAULT_SUGGESTED_SEC * 1000)
    const history = [5400, 3600, 7200].map((s, i) => act({ type: 'tennis', durationSec: s, startedAt: i }))
    expect(liveView(old, undefined, NOW, history).suggestedEndAt).toBe(old.startedAt + 5400_000)
    const rope = { ...live, type: 'jump-rope', startedAt: NOW - 91 * MIN }
    expect(liveView(rope, undefined, NOW).stale).toBe(true)
  })
  it('"End" opens the form prefilled with the moving time; the pause gap is kept', () => {
    const d = endDraft(live, pauses, NOW)
    expect(d).toMatchObject({ id: live.id, live: true, durationSec: 42 * 60, pausedMs: 8 * MIN, variant: 'doubles', startTouched: true })
    expect(draftValues(d)).toMatchObject({ startedAt: live.startedAt, endedAt: NOW, durationSec: 42 * 60 })
  })
  it('the End chips move the end back: the moving time up to then, the start and the rest kept', () => {
    const d = { ...endDraft(live, pauses, NOW), notes: 'x' }
    // 10 min ago: after the pause, so 32 moving minutes and the same 8 paused.
    const ten = setLiveEnd(d, pauses, NOW - 10 * MIN)
    expect(ten).toMatchObject({ durationSec: 32 * 60, pausedMs: 8 * MIN, startedAt: live.startedAt, notes: 'x', variant: 'doubles' })
    expect(draftValues(ten)).toMatchObject({ startedAt: live.startedAt, endedAt: NOW - 10 * MIN, durationSec: 32 * 60 })
    // 25 min ago falls inside the pause: 20 moving minutes, paused only up to then.
    const inPause = setLiveEnd(d, pauses, NOW - 25 * MIN)
    expect(inPause).toMatchObject({ durationSec: 20 * 60, pausedMs: 5 * MIN })
    expect(draftValues(inPause)!.endedAt).toBe(NOW - 25 * MIN)
    // Back to now.
    expect(setLiveEnd(ten, pauses, NOW)).toMatchObject({ durationSec: 42 * 60, pausedMs: 8 * MIN })
    // Never before start + 1 min (a chip that would is not offered).
    expect(canEndAt(d, live.startedAt + 59_000)).toBe(false)
    expect(canEndAt(d, NOW - 30 * MIN)).toBe(true)
    expect(setLiveEnd(d, undefined, live.startedAt - MIN).durationSec).toBe(60)
  })
  it('a run ended earlier keeps its distance and refills the pace', () => {
    const run = act({ type: 'run', startedAt: NOW - 40 * MIN, endedAt: null, durationSec: 0, distanceM: 6000, source: 'phone' })
    const d = setLiveEnd(endDraft(run, undefined, NOW), undefined, NOW - 10 * MIN)
    expect(d).toMatchObject({ durationSec: 30 * 60, distanceM: 6000, paceSecPerKm: 300 })
  })
  it('the card asks "Still going?" at start + min(maxMin, max(90 min, 1.5 × median)); maxMin below 3 past ones', () => {
    const tennis = { type: 'tennis', startedAt: NOW }
    expect(liveCheckAt(tennis)).toBe(NOW + 300 * MIN)
    const two = [3600, 3600].map((s, i) => act({ type: 'tennis', durationSec: s, startedAt: i }))
    expect(liveCheckAt(tennis, two)).toBe(NOW + 300 * MIN)
    const three = [3600, 5400, 7200].map((s, i) => act({ type: 'tennis', durationSec: s, startedAt: i }))
    expect(liveCheckAt(tennis, three)).toBe(NOW + 135 * MIN)
    // Short sessions: never before 90 min; long ones: never past maxMin.
    const short = [600, 900, 1200].map((s, i) => act({ type: 'tennis', durationSec: s, startedAt: i }))
    expect(liveCheckAt(tennis, short)).toBe(NOW + 90 * MIN)
    const rope = [5000, 5000, 5000].map((s, i) => act({ type: 'jump-rope', durationSec: s, startedAt: i }))
    expect(liveCheckAt({ type: 'jump-rope', startedAt: NOW }, rope)).toBe(NOW + 90 * MIN)
    // Other types and live entries do not count.
    const mixed = [...three.map((a) => ({ ...a, type: 'run' })), act({ type: 'tennis', endedAt: null, durationSec: 9000 })]
    expect(liveCheckAt(tennis, mixed)).toBe(NOW + 300 * MIN)
  })
})

describe('"Part of today\'s workout"', () => {
  const s = (over: Partial<Session>): Session => ({ id: `s${++n}`, programId: 'p', workoutId: 'a', title: 'A', startedAt: NOW - 3 * 3600_000, endedAt: NOW - 2 * 3600_000, exercises: [], ...over })
  it('the live lifting session, else one ended in the last 2 h; never a stretch session', () => {
    const liveS = s({ startedAt: NOW - 20 * MIN, endedAt: null })
    const ended = s({ endedAt: NOW - 119 * MIN })
    const tooOld = s({ endedAt: NOW - 121 * MIN })
    const stretch = s({ kind: 'stretch', startedAt: NOW - 10 * MIN, endedAt: null })
    expect(linkableSession([ended, liveS, stretch], NOW)?.id).toBe(liveS.id)
    expect(linkableSession([ended, tooOld, stretch], NOW)?.id).toBe(ended.id)
    expect(linkableSession([tooOld, stretch], NOW)).toBeNull()
  })
  it('the offer expires 2 h after the workout ended; a live workout has no end yet', () => {
    expect(linkWindowEndsAt(s({ endedAt: NOW - 30 * MIN }))).toBe(NOW - 30 * MIN + 120 * MIN)
    expect(linkWindowEndsAt(s({ endedAt: null }))).toBeNull()
    expect(linkWindowEndsAt(null)).toBeNull()
    expect(linkWindowEndsAt(undefined)).toBeNull()
  })
})

describe('an end in the future (W3-A14)', () => {
  // Start 10:00, now 10:30, 60 min typed: the end is 11:00.
  const TEN = new Date(2026, 11, 9, 10, 0).getTime()
  const NOW_1030 = TEN + 30 * MIN
  const future = () => setDuration(setStart(newDraft('run', { now: NOW_1030 }), TEN), 3600)

  it('warns (never blocks) and the save moves the start back so the end is not after now', () => {
    const d = future()
    const check = checkDraft(d, NOW_1030)
    expect(check.canSave).toBe(true)
    expect(check.warnings).toContainEqual(expect.objectContaining({ code: 'ends-in-future', field: 'duration', blocking: false }))
    const v = draftValues(d)!
    expect(v.endedAt).toBe(TEN + 60 * MIN)
    const saved = clampEndToNow(v, NOW_1030)
    expect(saved.endedAt).toBeLessThanOrEqual(NOW_1030)
    expect(saved.endedAt).toBe(NOW_1030)
    expect(saved.durationSec).toBe(3600)
    expect(saved.startedAt).toBe(TEN - 30 * MIN)
    expect(saved.endedAt! - saved.startedAt).toBe(3600 * 1000)
  })
  it('an end now, or within the clock jitter, is left alone and raises no warning', () => {
    const d = setDuration(setStart(newDraft('run', { now: NOW_1030 }), NOW_1030 - 60 * MIN), 3600)
    expect(checkDraft(d, NOW_1030).warnings.some((w) => w.code === 'ends-in-future')).toBe(false)
    const v = draftValues(d)!
    expect(clampEndToNow(v, NOW_1030)).toBe(v)
    const jitter = { ...v, endedAt: NOW_1030 + 30_000 }
    expect(clampEndToNow(jitter, NOW_1030)).toBe(jitter)
  })
  it('checkActivity reads endedAt against the given clock', () => {
    expect(checkActivity({ type: 'run', durationSec: 3600, endedAt: NOW_1030 + 5 * MIN }, NOW_1030).warnings.map((w) => w.code)).toContain('ends-in-future')
    expect(checkActivity({ type: 'run', durationSec: 3600, endedAt: NOW_1030 + 5 * MIN }, NOW_1030 + 10 * MIN).warnings.map((w) => w.code)).not.toContain('ends-in-future')
  })
})
