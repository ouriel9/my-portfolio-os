import { beforeEach, describe, expect, it } from 'vitest'
import { FormaDB } from './db'
import {
  activitiesForSession,
  activitiesInRange,
  activityLiveKey,
  ActivityError,
  addActivity,
  deleteActivity,
  finishActivity,
  getLiveActivity,
  getLiveState,
  isPaused,
  linkActivity,
  liveElapsedSec,
  liveStates,
  moveSessionActivities,
  putLiveStates,
  pauseActivity,
  restoreActivity,
  resumeActivity,
  startActivity,
  unlinkSessionActivities,
  updateActivity,
} from './activities'
import { putHeartRate } from './heartRateStore'

let d: FormaDB
let i = 0
beforeEach(async () => {
  d = new FormaDB(`activities-${i++}`)
  await d.open()
})

const MIN = 60_000

describe('logging', () => {
  it('addActivity fills id, source, timestamps and endedAt = start + duration', async () => {
    const a = await addActivity({ type: 'tennis', variant: 'doubles', mode: 'match', startedAt: 1_000, durationSec: 5400 }, d, 77)
    expect(a).toMatchObject({ type: 'tennis', variant: 'doubles', source: 'manual', endedAt: 1_000 + 5400_000, createdAt: 77, updatedAt: 77 })
    expect(a.id).toHaveLength(12)
    expect(await d.activities.get(a.id)).toEqual(a)
  })

  it('updateActivity merges, bumps updatedAt and keeps createdAt', async () => {
    const a = await addActivity({ type: 'run', startedAt: 0, durationSec: 1800, distanceM: 5000 }, d, 1)
    const b = await updateActivity(a.id, { distanceM: 5200, effort: 6 }, d, 2)
    expect(b).toMatchObject({ distanceM: 5200, effort: 6, createdAt: 1, updatedAt: 2 })
    expect(await updateActivity('nope', { effort: 1 }, d)).toBeUndefined()
  })

  it('an unknown type from a newer build is stored and read back as it is', async () => {
    const a = await addActivity({ type: 'padel-x', label: 'Padel', startedAt: 0, durationSec: 3600 }, d)
    expect((await d.activities.get(a.id))!.type).toBe('padel-x')
  })

  it('activitiesInRange: started in [start, end), oldest first', async () => {
    for (const t of [30, 10, 20, 40]) await addActivity({ type: 'run', startedAt: t * MIN, durationSec: 600 }, d)
    expect((await activitiesInRange(10 * MIN, 40 * MIN, d)).map((a) => a.startedAt / MIN)).toEqual([10, 20, 30])
    expect(await activitiesInRange(5, 5, d)).toEqual([])
  })
})

describe('links to a lifting session', () => {
  it('link, list, move with the session, unlink', async () => {
    const a = await addActivity({ type: 'treadmill', variant: 'walk', startedAt: 10 * MIN, durationSec: 600 }, d)
    const b = await addActivity({ type: 'run', startedAt: 5 * MIN, durationSec: 300 }, d)
    await linkActivity(a.id, 's1', d)
    await linkActivity(b.id, 's1', d)
    expect((await activitiesForSession('s1', d)).map((x) => x.id)).toEqual([b.id, a.id])
    await moveSessionActivities('s1', 60 * MIN, d)
    const moved = await d.activities.get(a.id)
    expect(moved).toMatchObject({ startedAt: 70 * MIN, endedAt: 70 * MIN + 600_000 })
    const ids = await unlinkSessionActivities('s1', d)
    expect(ids.sort()).toEqual([a.id, b.id].sort())
    expect(await activitiesForSession('s1', d)).toEqual([])
    expect((await d.activities.get(a.id))!.sessionId).toBeNull()
  })
})

describe('delete + undo', () => {
  it('takes the heart-rate series and live pauses along, and puts them back', async () => {
    const a = await startActivity({ type: 'tennis', variant: 'singles' }, d, 0)
    await pauseActivity(a.id, d, 10 * MIN)
    await putHeartRate({ ownerId: a.id, owner: 'activity', segment: 0, source: 'health-connect', t0: 0, stepSec: 1, bpm: [100, 120] }, d)
    const snap = (await deleteActivity(a.id, d))!
    expect(snap.heartRate).toHaveLength(1)
    expect(snap.live?.pauses).toHaveLength(1)
    expect(await d.activities.count()).toBe(0)
    expect(await d.heartRate.count()).toBe(0)
    expect(await d.meta.get(activityLiveKey(a.id))).toBeUndefined()

    expect(await restoreActivity(snap, d)).toBe(true)
    expect(await d.activities.get(a.id)).toEqual(snap.activity)
    expect(await d.heartRate.count()).toBe(1)
    expect(isPaused(await getLiveState(a.id, d))).toBe(true)
    expect(await deleteActivity('nope', d)).toBeNull()
  })

  it('undo refuses a second live activity, and a key an import took in the meantime', async () => {
    const a = await startActivity({ type: 'run' }, d, 0)
    const snap = (await deleteActivity(a.id, d))!
    await startActivity({ type: 'tennis' }, d, 1)
    expect(await restoreActivity(snap, d)).toBe(false)

    const imported = await addActivity({ type: 'run', startedAt: 0, durationSec: 600, externalKey: 'hc:1', source: 'health-connect' }, d)
    const snap2 = (await deleteActivity(imported.id, d))!
    await addActivity({ type: 'run', startedAt: 0, durationSec: 600, externalKey: 'hc:1', source: 'health-connect' }, d)
    expect(await restoreActivity(snap2, d)).toBe(false)
  })
})

describe('the live phone-timer activity', () => {
  it('at most one: a second start (a double tap) returns the live one', async () => {
    const [a, b, c] = await Promise.all([startActivity({ type: 'run' }, d), startActivity({ type: 'run' }, d), startActivity({ type: 'tennis' }, d)])
    expect(b.id).toBe(a.id)
    expect(c.id).toBe(a.id)
    expect(await d.activities.count()).toBe(1)
    expect(await getLiveActivity(d)).toMatchObject({ id: a.id, endedAt: null, source: 'phone', durationSec: 0 })
  })

  it('is found by scan (endedAt null is not indexable) and coexists with finished entries', async () => {
    await addActivity({ type: 'run', startedAt: 100 * MIN, durationSec: 600 }, d)
    expect(await getLiveActivity(d)).toBeUndefined()
    const live = await startActivity({ type: 'jump-rope' }, d, 50 * MIN)
    expect((await getLiveActivity(d))?.id).toBe(live.id)
  })

  it('refuses to turn a finished entry back into a second live one', async () => {
    const done = await addActivity({ type: 'run', startedAt: 0, durationSec: 600 }, d)
    await startActivity({ type: 'tennis' }, d)
    await expect(updateActivity(done.id, { endedAt: null }, d)).rejects.toBeInstanceOf(ActivityError)
  })

  it('pause / resume shift the moving time; finish stores it and drops the pauses row', async () => {
    const a = await startActivity({ type: 'tennis', variant: 'doubles' }, d, 0)
    await pauseActivity(a.id, d, 30 * MIN)
    await pauseActivity(a.id, d, 31 * MIN) // already paused: no-op
    await resumeActivity(a.id, d, 40 * MIN)
    await resumeActivity(a.id, d, 41 * MIN) // not paused: no-op
    const state = await getLiveState(a.id, d)
    expect(state.pauses).toEqual([{ from: 30 * MIN, to: 40 * MIN }])
    expect(liveElapsedSec(0, state.pauses, 60 * MIN)).toBe(50 * 60)

    const done = await finishActivity(a.id, { effort: 5 }, d, 60 * MIN)
    expect(done).toMatchObject({ endedAt: 60 * MIN, durationSec: 50 * 60, effort: 5, source: 'phone' })
    expect(await d.meta.get(activityLiveKey(a.id))).toBeUndefined()
    expect(await getLiveActivity(d)).toBeUndefined()
    await expect(finishActivity('nope', {}, d)).rejects.toBeInstanceOf(ActivityError)
  })

  it('the form values override the computed end and duration', async () => {
    const a = await startActivity({ type: 'run' }, d, 0)
    const done = await finishActivity(a.id, { endedAt: 20 * MIN, durationSec: 1000, distanceM: 3000 }, d, 90 * MIN)
    expect(done).toMatchObject({ endedAt: 20 * MIN, durationSec: 1000, distanceM: 3000 })
  })

  it('liveElapsedSec counts an open pause up to now and never goes negative', () => {
    expect(liveElapsedSec(0, [{ from: 10 * MIN, to: null }], 15 * MIN)).toBe(10 * 60)
    expect(liveElapsedSec(0, [], 90_500)).toBe(90)
    expect(liveElapsedSec(10 * MIN, [{ from: 0, to: 20 * MIN }], 15 * MIN)).toBe(0)
    expect(liveElapsedSec(10 * MIN, [], 5 * MIN)).toBe(0)
  })
})

describe('a workout that disappears keeps its warm-ups, unlinked (§6.5)', () => {
  it('discardSession and an empty finishSession clear the link instead of leaving it dangling', async () => {
    const { discardSession, finishSession, startSession } = await import('./repo')
    const s1 = await startSession({ title: 'A' }, d)
    const w1 = await addActivity({ type: 'treadmill', startedAt: s1.startedAt, durationSec: 600, sessionId: s1.id }, d)
    await discardSession(s1.id, d)
    expect(await d.sessions.get(s1.id)).toBeUndefined()
    expect((await d.activities.get(w1.id))!.sessionId).toBeNull()

    // Finishing with nothing ticked deletes the workout: the warm-up stays, unlinked.
    const s2 = await startSession({ title: 'B' }, d)
    const w2 = await addActivity({ type: 'run', startedAt: s2.startedAt, durationSec: 600, sessionId: s2.id }, d)
    expect(await finishSession(s2.id, d)).toBeNull()
    expect((await d.activities.get(w2.id))!.sessionId).toBeNull()
    expect(await activitiesForSession(s2.id, d)).toEqual([])
  })
})

describe("a restore's undo keeps the live pauses (meta is not in a backup)", () => {
  it('takes the live rows and puts back only those whose activity is live again', async () => {
    const a = await startActivity({ type: 'tennis' }, d, 0)
    await pauseActivity(a.id, d, 10 * MIN)
    await resumeActivity(a.id, d, 15 * MIN)
    const rows = await liveStates(d)
    expect(rows.map((r) => r.key)).toEqual([activityLiveKey(a.id)])
    // What a restore does: the activity and its pauses go; the undo puts the activity back.
    const snap = await deleteActivity(a.id, d)
    await d.activities.put(snap!.activity)
    expect(await d.meta.get(activityLiveKey(a.id))).toBeUndefined()
    await putLiveStates(rows, d)
    expect((await getLiveState(a.id, d)).pauses).toEqual([{ from: 10 * MIN, to: 15 * MIN }])
    // An activity that is not live (or gone) gets no pauses row.
    await d.meta.delete(activityLiveKey(a.id))
    await d.activities.update(a.id, { endedAt: 20 * MIN })
    await putLiveStates(rows, d)
    expect(await d.meta.get(activityLiveKey(a.id))).toBeUndefined()
  })
})
