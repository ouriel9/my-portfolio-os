/**
 * v3 phase 1 History (V3-SPEC §6.5, §10.1 row 11, [act §11] 12 and 14): merged timeline, filters,
 * calendar glyphs, moving and deleting a session with linked warm-ups.
 */
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { addActivity, getActivity, deleteActivity } from '@/core/activities'
import { FormaDB } from '@/core/db'
import { dayKey } from '@/core/dates'
import type { Activity, Session } from '@/core/types'
import { deleteSessionWithActivities, moveSession, restoreDeletedSession } from './data'
import {
  ALL,
  buildTimeline,
  calendarMarks,
  HISTORY_FILTER_KEY,
  historyFilterChips,
  historyFilterKey,
  loadHistoryFilter,
  parseHistoryFilter,
  saveHistoryFilter,
} from './lib/timeline'

const T = (d: number, h = 10, m = 0) => new Date(2026, 11, d, h, m).getTime()
let n = 0
const session = (startedAt: number, over: Partial<Session> = {}): Session => ({
  id: `s${++n}`,
  programId: 'p',
  workoutId: 'a',
  title: 'A',
  startedAt,
  endedAt: startedAt + 3600_000,
  exercises: [],
  ...over,
})
const activity = (startedAt: number, over: Partial<Activity> = {}): Activity => ({
  id: `a${++n}`,
  type: 'tennis',
  variant: 'doubles',
  startedAt,
  endedAt: startedAt + 3600_000,
  durationSec: 3600,
  source: 'manual',
  createdAt: 0,
  updatedAt: 0,
  ...over,
})

describe('the merged timeline', () => {
  const lift = session(T(7, 18))
  const stretch = session(T(8, 7), { kind: 'stretch', programId: null, workoutId: null })
  const warm = activity(T(7, 18, 2), { type: 'treadmill', variant: undefined, sessionId: lift.id, durationSec: 600 })
  const tennis = activity(T(8, 19))
  const singles = activity(T(6, 9), { variant: 'singles' })
  const run = activity(T(7, 18), { type: 'run', variant: undefined })
  const live = activity(T(9, 8), { endedAt: null })
  const orphan = activity(T(5, 8), { type: 'run', variant: undefined, sessionId: 'gone' })
  const all = [warm, tennis, singles, run, live, orphan]

  it('All: newest first, warm-ups folded into their session, live activities left out', () => {
    const items = buildTimeline([lift, stretch], all)
    expect(items.map((i) => i.id)).toEqual([tennis.id, stretch.id, lift.id, run.id, singles.id, orphan.id])
    const s = items.find((i) => i.kind === 'session' && i.session.id === lift.id)
    expect(s?.kind === 'session' && s.warmups.map((a) => a.id)).toEqual([warm.id])
  })
  it('Lifting: lifting sessions only (stretch sessions and activities out)', () => {
    expect(buildTimeline([lift, stretch], all, { kind: 'lifting' }).map((i) => i.id)).toEqual([lift.id])
  })
  it('Activities: every finished activity, a warm-up on its own with its session', () => {
    const items = buildTimeline([lift, stretch], all, { kind: 'activities' })
    expect(items.map((i) => i.id)).toEqual([tennis.id, warm.id, run.id, singles.id, orphan.id])
    const w = items.find((i) => i.id === warm.id)
    expect(w?.kind === 'activity' && w.linkedTo?.id).toBe(lift.id)
  })
  it('a type and a tennis variant', () => {
    expect(buildTimeline([lift], all, { kind: 'type', type: 'tennis' }).map((i) => i.id)).toEqual([tennis.id, singles.id])
    expect(buildTimeline([lift], all, { kind: 'type', type: 'tennis', variant: 'doubles' }).map((i) => i.id)).toEqual([tennis.id])
    expect(buildTimeline([lift], [activity(T(3), { type: 'padel' })], { kind: 'type', type: 'other' })).toHaveLength(1)
  })
  it('chips: All, Lifting, then Activities and the types present; variants when both occur', () => {
    expect(historyFilterChips([]).map(historyFilterKey)).toEqual(['all', 'lifting'])
    expect(historyFilterChips(all).map(historyFilterKey)).toEqual(['all', 'lifting', 'activities', 'type:run', 'type:treadmill', 'type:tennis', 'type:tennis:singles', 'type:tennis:doubles'])
    expect(historyFilterChips([tennis]).map(historyFilterKey)).toEqual(['all', 'lifting', 'activities', 'type:tennis'])
  })
})

describe('the stored filter (forma.history.filter)', () => {
  afterEach(() => localStorage.clear())
  it('round-trips; junk and unknown types read as All', () => {
    for (const k of ['all', 'lifting', 'activities', 'type:run', 'type:tennis:doubles']) expect(historyFilterKey(parseHistoryFilter(k))).toBe(k)
    expect(parseHistoryFilter('type:padel')).toEqual(ALL)
    expect(parseHistoryFilter('type:run:doubles')).toEqual({ kind: 'type', type: 'run' })
    expect(parseHistoryFilter(null)).toEqual(ALL)
    expect(parseHistoryFilter(42)).toEqual(ALL)
  })
  it('save and load', () => {
    expect(loadHistoryFilter()).toEqual(ALL)
    saveHistoryFilter({ kind: 'type', type: 'tennis', variant: 'singles' })
    expect(localStorage.getItem(HISTORY_FILTER_KEY)).toBe('type:tennis:singles')
    expect(loadHistoryFilter()).toEqual({ kind: 'type', type: 'tennis', variant: 'singles' })
  })
})

describe('calendar marks', () => {
  it('lifting sessions, then up to 3 glyphs and "+n"; warm-ups and live entries get none; the start day counts', () => {
    const lift = session(T(7, 18))
    const acts = [
      activity(T(7, 18, 5), { sessionId: lift.id, type: 'treadmill' }),
      activity(T(7, 7)),
      activity(T(7, 8), { type: 'run' }),
      activity(T(7, 9), { type: 'jump-rope' }),
      activity(T(7, 23, 30), { type: 'padel' }),
      activity(T(7, 12), { endedAt: null }),
    ]
    const marks = calendarMarks([lift, session(T(7, 6), { kind: 'stretch' })], acts)
    const day = marks.get(dayKey(T(7)))!
    expect(day.lifting.map((s) => s.id)).toEqual([lift.id])
    expect(day.glyphs.map((g) => (g.kind === 'activity' ? g.type : 'stretch'))).toEqual(['stretch', 'tennis', 'run'])
    expect(day.more).toBe(2)
    expect(day.activities).toHaveLength(4)
    expect(marks.has(dayKey(T(8)))).toBe(false)
  })
})

describe('moving and deleting a session with linked warm-ups', () => {
  let d: FormaDB
  let i = 0
  const s = session(T(7, 18))
  beforeEach(async () => {
    d = new FormaDB(`history-act-${i++}`)
    await d.open()
    await d.sessions.add(s)
    await d.sets.add({ id: 'x1', sessionId: s.id, sessionExerciseId: 'se', exerciseId: 'bench', index: 0, kind: 'normal', weightKg: 60, reps: 8, rpe: null, done: true, completedAt: s.startedAt + 60_000, createdAt: 0 })
  })

  it('moveSession moves the linked activities by the same offset; others stay', async () => {
    const warm = await addActivity({ type: 'treadmill', startedAt: s.startedAt - 600_000, durationSec: 600, sessionId: s.id }, d)
    const other = await addActivity({ type: 'run', startedAt: s.startedAt, durationSec: 1800 }, d)
    await moveSession(s.id, s.startedAt - 86_400_000, d)
    expect((await getActivity(warm.id, d))!.startedAt).toBe(warm.startedAt - 86_400_000)
    expect((await getActivity(warm.id, d))!.endedAt).toBe(warm.endedAt! - 86_400_000)
    expect((await getActivity(other.id, d))!.startedAt).toBe(other.startedAt)
  })

  it('"Keep" (the default) unlinks the warm-up; undo restores the session and links it again', async () => {
    const warm = await addActivity({ type: 'treadmill', startedAt: s.startedAt, durationSec: 600, sessionId: s.id }, d)
    const r = (await deleteSessionWithActivities(s.id, undefined, d))!
    expect(r.unlinked).toEqual([warm.id])
    expect(await d.sessions.get(s.id)).toBeUndefined()
    expect(await d.sets.where('sessionId').equals(s.id).count()).toBe(0)
    expect((await getActivity(warm.id, d))!.sessionId).toBeNull()
    await restoreDeletedSession(r, d)
    expect(await d.sessions.get(s.id)).toEqual(s)
    expect(await d.sets.where('sessionId').equals(s.id).count()).toBe(1)
    expect((await getActivity(warm.id, d))!.sessionId).toBe(s.id)
  })

  it('"Delete" deletes the warm-up too; undo restores both', async () => {
    const warm = await addActivity({ type: 'treadmill', startedAt: s.startedAt, durationSec: 600, sessionId: s.id }, d)
    const r = (await deleteSessionWithActivities(s.id, 'delete', d))!
    expect(r.activities.map((x) => x.activity.id)).toEqual([warm.id])
    expect(await getActivity(warm.id, d)).toBeUndefined()
    await restoreDeletedSession(r, d)
    expect(await getActivity(warm.id, d)).toEqual(warm)
    expect(await d.sessions.get(s.id)).toEqual(s)
  })

  it('Garmin 2b: the heart rate goes with the session, comes back with undo, and moves with it', async () => {
    const row = { ownerId: s.id, owner: 'session' as const, segment: 1, source: 'watch' as const, t0: s.startedAt, stepSec: 1, bpm: [120, 121], updatedAt: 1 }
    await d.heartRate.put(row)
    await d.sets.update('x1', { startedAt: s.startedAt + 30_000 })
    await moveSession(s.id, s.startedAt + 3_600_000, d)
    expect((await d.heartRate.get([s.id, 1]))!.t0).toBe(s.startedAt + 3_600_000)
    expect((await d.sets.get('x1'))!.startedAt).toBe(s.startedAt + 3_630_000)
    const r = (await deleteSessionWithActivities(s.id, 'keep', d))!
    expect(r.heartRate).toHaveLength(1)
    expect(await d.heartRate.count()).toBe(0)
    await restoreDeletedSession(r, d)
    expect(await d.heartRate.get([s.id, 1])).toEqual({ ...row, t0: s.startedAt + 3_600_000 })
  })

  it('a warm-up deleted on its own meanwhile does not block the undo; a missing session returns null', async () => {
    const warm = await addActivity({ type: 'treadmill', startedAt: s.startedAt, durationSec: 600, sessionId: s.id }, d)
    const r = (await deleteSessionWithActivities(s.id, 'keep', d))!
    await deleteActivity(warm.id, d)
    await restoreDeletedSession(r, d)
    expect(await d.sessions.get(s.id)).toEqual(s)
    expect(await deleteSessionWithActivities('nope', 'keep', d)).toBeNull()
  })
})
