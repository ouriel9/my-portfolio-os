import { describe, expect, it } from 'vitest'
import { addActivity } from '@/core/activities'
import { FormaDB } from '@/core/db'
import { getHeartRate, putHeartRate } from '@/core/heartRateStore'
import { HC_REREAD_MS, hcReadFrom, hcRunDue, HC_MIN_INTERVAL_MS, IMPORT_HC_KEY, readCursor, withDismissed, type HcImportCursor } from '@/core/importCursor'
import { candidateFromHealthConnect, HC_TYPE, IMPORT_LABELS, type ImportCandidate } from '@/core/importMap'
import { getSettings, updateSettings, withSettingsDefaults } from '@/core/repo'
import type { Session } from '@/core/types'
import type { HcChanges, HcDetails, HcSession, HcStatus, HealthConnectApi } from '@/native/healthConnect'
import { HealthConnectError, normalizeStatus } from '@/native/healthConnect'
import { answerReview, applyCandidates, backfilledMetrics, keepImported, markRemoved, rateImported, reconsiderQueue, removeImported, skipEffort } from './apply'
import { runHealthConnectImport } from './healthConnectRun'
import { effortPrompts, EFFORT_PROMPT_MS, getInbox, readInbox } from './inbox'

let n = 0
const fresh = async (hc: Partial<{ enabled: boolean; auto: string[]; walks: boolean }> = {}) => {
  const d = new FormaDB(`imports-${n++}`)
  await updateSettings({ locale: 'he', healthConnectImport: { enabled: true, auto: ['run', 'treadmill', 'tennis'], walks: false, ...hc } as never }, d)
  return d
}

const H = 3600_000
const T = Date.UTC(2026, 11, 7, 6, 0)
const NOW = T + 2 * 24 * H

const hcSession = (o: Partial<HcSession> = {}): HcSession => ({
  id: 'r1',
  start: T,
  end: T + H,
  type: HC_TYPE.RUNNING,
  origin: 'com.garmin.android.apps.connectmobile',
  modified: T + H,
  segments: [],
  laps: 0,
  ...o,
})
const details = (s: HcSession): HcDetails => ({
  hr: { t: [s.start, s.start + 1000, s.start + 2000], bpm: [120, 125, 130] },
  kcalTotal: 600,
  kcalActive: 480,
  distanceM: 10_000,
})
const cand = (o: Partial<HcSession> = {}): ImportCandidate => {
  const s = hcSession(o)
  return candidateFromHealthConnect(s, details(s))
}

async function addSession(d: FormaDB, o: Partial<Session> = {}): Promise<Session> {
  const s: Session = { id: 'ses1', title: 'A', startedAt: T, endedAt: T + H, exercises: [], ...o }
  await d.sessions.add(s)
  return s
}

describe('applyCandidates', () => {
  it('auto types are added at once with heart rate as segment 0; others wait for review', async () => {
    const d = await fresh()
    const r = await applyCandidates([cand(), cand({ id: 'r2', type: HC_TYPE.HIGH_INTENSITY_INTERVAL_TRAINING, start: T + 3 * H, end: T + 4 * H })], { d, now: NOW })
    expect(r.added).toHaveLength(1)
    expect(r.queued).toBe(1)
    const [a] = await d.activities.toArray()
    expect(a).toMatchObject({ type: 'run', externalKey: 'hc:r1', source: 'health-connect', durationSec: 3600, distanceM: 10_000, metrics: { kcalTotal: 600, kcalActive: 480 } })
    expect(a.effort).toBeUndefined()
    const hr = await getHeartRate(a.id, d)
    expect(hr).toHaveLength(1)
    expect(hr[0]).toMatchObject({ segment: 0, source: 'health-connect', owner: 'activity', stepSec: 1 })
    const inbox = await getInbox(d)
    expect(inbox.review.map((x) => [x.key, x.kind])).toEqual([['hc:r2', 'new']])

    // The same records again: nothing doubles.
    const again = await applyCandidates([cand()], { d, now: NOW })
    expect(again).toMatchObject({ added: [], skipped: 1 })
    expect(await d.activities.count()).toBe(1)
  })

  it('tennis takes the last singles / doubles choice', async () => {
    const d = await fresh()
    await addActivity({ type: 'tennis', variant: 'doubles', mode: 'match', startedAt: T - 5 * 24 * H, durationSec: 3600 }, d)
    await applyCandidates([cand({ type: HC_TYPE.TENNIS })], { d, now: NOW })
    const t = await d.activities.where('externalKey').equals('hc:r1').first()
    expect(t).toMatchObject({ type: 'tennis', variant: 'doubles', mode: 'match' })
  })

  it('walks only when on; an empty auto list queues everything', async () => {
    const d = await fresh({ auto: [] })
    const walk = cand({ type: HC_TYPE.WALKING })
    expect((await applyCandidates([walk], { d, now: NOW })).skipped).toBe(1)
    await updateSettings({ healthConnectImport: { enabled: true, auto: [], walks: true } }, d)
    const r = await applyCandidates([walk, cand({ id: 'r9', start: T + 5 * H, end: T + 6 * H })], { d, now: NOW })
    expect(r.queued).toBe(2)
    expect(await d.activities.count()).toBe(0)
  })

  it("decision 16 (ד): Garmin Strength fills the Spotter session's segment 0 and kcal, never an activity", async () => {
    const d = await fresh()
    const s = await addSession(d)
    await putHeartRate({ ownerId: s.id, owner: 'session', segment: 1, source: 'watch', t0: T, stepSec: 1, bpm: [140] }, d)
    const r = await applyCandidates([cand({ type: HC_TYPE.STRENGTH_TRAINING, start: T - 120_000, end: T + H + 60_000 })], { d, now: NOW })
    expect(r.backfilled).toEqual([s.id])
    expect(await d.activities.count()).toBe(0)
    const rows = await getHeartRate(s.id, d)
    expect(rows.map((x) => [x.segment, x.source])).toEqual([
      [0, 'health-connect'],
      [1, 'watch'],
    ])
    const after = await d.sessions.get(s.id)
    expect(after?.metrics).toMatchObject({ source: 'health-connect', kcalTotal: 600 })
  })

  it("Spotter's own recording coming back keeps the watch summary and only fills gaps", async () => {
    const d = await fresh()
    const s = await addSession(d, { metrics: { source: 'watch', kcalTotal: 410, garmin: { recorded: true, saved: true, segments: 1 } } })
    await applyCandidates([cand({ type: HC_TYPE.STRENGTH_TRAINING })], { d, now: NOW })
    const after = await d.sessions.get(s.id)
    expect(after?.metrics).toMatchObject({ source: 'watch', kcalTotal: 410, kcalActive: 480, garmin: { recorded: true } })
  })

  it('a FIT record of an activity read from Health Connect merges into it (imported vs imported)', async () => {
    const d = await fresh()
    await applyCandidates([cand()], { d, now: NOW })
    const fit: ImportCandidate = { ...cand(), key: 'fit:abcd:1', source: 'fit', metrics: { source: 'fit', kcalTotal: 610 }, distanceM: 10_050, startedAt: T + 5000, hr: { t0: T, bpm: [111, 112] } }
    const r = await applyCandidates([fit], { d, now: NOW })
    expect(r.merged).toHaveLength(1)
    const [a] = await d.activities.toArray()
    expect(a).toMatchObject({ externalKey: 'hc:r1', importKeys: ['fit:abcd:1'], source: 'fit', distanceM: 10_050, metrics: { source: 'fit', kcalTotal: 610 } })
    expect((await getHeartRate(a.id, d))[0]).toMatchObject({ source: 'fit', bpm: [111, 112] })
    // A Health Connect copy afterwards never replaces the FIT heart rate.
    await applyCandidates([cand({ id: 'r1-edited', start: T + 2000 })], { d, now: NOW })
    const [b] = await d.activities.toArray()
    expect(b.importKeys).toEqual(['fit:abcd:1', 'hc:r1-edited'])
    expect((await getHeartRate(a.id, d))[0].source).toBe('fit')
  })

  it('W3-A15: a Health Connect id that changed in Garmin (late heart rate) is re-read; an identical record is still skipped', async () => {
    const d = await fresh()
    const first = (): ImportCandidate => {
      const s = hcSession()
      // The first read came before the watch synced its heart rate and kcal.
      return candidateFromHealthConnect(s, { distanceM: 10_000 })
    }
    await applyCandidates([first()], { d, now: NOW })
    const [a0] = await d.activities.toArray()
    expect(a0.metrics?.hrAvg).toBeUndefined()
    expect(await getHeartRate(a0.id, d)).toHaveLength(0)
    // Identical record: skipped, nothing rewritten.
    const same = await applyCandidates([first()], { d, now: NOW })
    expect(same).toMatchObject({ merged: [], skipped: 1 })
    // Same id, modified later, with its heart rate and kcal now in: merged into the same row.
    const s2 = hcSession({ modified: T + 2 * H })
    const r = await applyCandidates([candidateFromHealthConnect(s2, details(s2))], { d, now: NOW })
    expect(r.merged).toEqual([a0.id])
    expect(await d.activities.count()).toBe(1)
    const a1 = (await d.activities.toArray())[0]
    expect(a1.metrics).toMatchObject({ hrAvg: 125, kcalTotal: 600, modifiedAt: T + 2 * H })
    expect(a1.externalKey).toBe('hc:r1')
    expect(a1.importKeys ?? []).toEqual([])
    const seg0 = (await getHeartRate(a1.id, d))[0]
    expect(seg0).toMatchObject({ segment: 0, source: 'health-connect' })
    expect(seg0.bpm.filter((x) => x > 0)).toHaveLength(3)
    // The same later record again: skipped.
    const again = await applyCandidates([candidateFromHealthConnect(s2, details(s2))], { d, now: NOW })
    expect(again.merged).toEqual([])
    expect(again.skipped).toBe(1)
    // Richer without a later modified time (more readings): re-read.
    const s3 = hcSession({ modified: T + 2 * H })
    const more = candidateFromHealthConnect(s3, { ...details(s3), hr: { t: [0, 1, 2, 3, 4].map((i) => s3.start + i * 1000), bpm: [120, 125, 130, 135, 140] } })
    expect((await applyCandidates([more], { d, now: NOW })).merged).toEqual([a0.id])
    expect((await getHeartRate(a1.id, d))[0].bpm.filter((x) => x > 0)).toHaveLength(5)
  })

  it('W3-A16: two imports of one run at once (Health Connect and its FIT copy) give one activity', async () => {
    const d = await fresh()
    const fit: ImportCandidate = { ...cand(), key: 'fit:abcd:1', source: 'fit', metrics: { source: 'fit', kcalTotal: 610 }, hr: { t0: T, bpm: [111, 112] } }
    const [r1, r2] = await Promise.all([applyCandidates([cand()], { d, now: NOW }), applyCandidates([fit], { d, now: NOW })])
    expect(await d.activities.count()).toBe(1)
    expect(r1.added.length + r2.added.length).toBe(1)
    expect(r1.merged.length + r2.merged.length).toBe(1)
    const [a] = await d.activities.toArray()
    expect(a.importKeys).toBeDefined()
    // A failed batch does not stop the next one.
    await expect(applyCandidates([cand({ id: 'bad', start: Number.NaN as never })], { d, now: NOW, settings: null as never })).rejects.toBeDefined()
    expect((await applyCandidates([cand({ id: 'r9', start: T + 5 * H, end: T + 6 * H })], { d, now: NOW })).added).toHaveLength(1)
  })

  it('W3-A16: a queued record keeps no heart-rate series in the inbox; Add brings it back, and the parked series goes', async () => {
    const d = await fresh({ auto: [] })
    const r = await applyCandidates([cand()], { d, now: NOW })
    expect(r.queued).toBe(1)
    const row = await d.meta.get('import.inbox')
    expect(JSON.stringify(row?.value)).not.toContain('bpm')
    const [item] = (await getInbox(d)).review
    expect(item.candidate.hr).toBeUndefined()
    expect(item.candidate.metrics.hrAvg).toBe(125)
    expect((await d.heartRate.toArray()).map((h) => h.ownerId)).toEqual(['pending:hc:r1'])
    const id = await answerReview('hc:r1', { action: 'add' }, { d, now: NOW })
    expect(id).toBeTruthy()
    const seg = await getHeartRate(id!, d)
    expect(seg[0].bpm.filter((x) => x > 0)).toHaveLength(3)
    expect((await d.heartRate.toArray()).map((h) => h.ownerId)).toEqual([id])
    // Dismissing drops the parked series too.
    await applyCandidates([cand({ id: 'r2', start: T + 4 * H, end: T + 5 * H })], { d, now: NOW })
    expect(await d.heartRate.where('ownerId').equals('pending:hc:r2').count()).toBe(1)
    await answerReview('hc:r2', { action: 'dismiss' }, { d, now: NOW })
    expect(await d.heartRate.where('ownerId').equals('pending:hc:r2').count()).toBe(0)
  })

  it('a hand-logged entry is offered for a merge; accepting keeps the effort and takes the device numbers', async () => {
    const d = await fresh()
    const manual = await addActivity({ type: 'run', startedAt: T + 5 * 60_000, durationSec: 3500, effort: 6, notes: 'easy', kcal: 300 }, d)
    const r = await applyCandidates([cand()], { d, now: NOW })
    expect(r.queued).toBe(1)
    const [item] = (await getInbox(d)).review
    expect(item).toMatchObject({ kind: 'merge', targetId: manual.id })
    await answerReview(item.key, { action: 'merge' }, { d, now: NOW })
    const a = await d.activities.get(manual.id)
    expect(a).toMatchObject({ effort: 6, notes: 'easy', externalKey: 'hc:r1', startedAt: T, durationSec: 3600, kcal: null, metrics: { kcalTotal: 600 } })
    expect((await getInbox(d)).review).toEqual([])
    expect(await getHeartRate(manual.id, d)).toHaveLength(1)
  })

  it('a record that overlaps the live phone-timer activity waits, then is offered once it ends', async () => {
    const d = await fresh()
    const live = await addActivity({ type: 'run', startedAt: T + 60_000, durationSec: 0 }, d)
    await d.activities.update(live.id, { endedAt: null })
    await applyCandidates([cand()], { d, now: T + H })
    expect((await getInbox(d)).review[0]).toMatchObject({ kind: 'wait', targetId: live.id })
    // Still running: the record keeps waiting and nothing counts as newly queued.
    expect(await reconsiderQueue({ d, now: NOW })).toMatchObject({ queued: 0 })
    expect((await getInbox(d)).review[0]).toMatchObject({ kind: 'wait', targetId: live.id })
    await d.activities.update(live.id, { endedAt: T + H, durationSec: 3540 })
    await reconsiderQueue({ d, now: NOW })
    expect((await getInbox(d)).review[0]).toMatchObject({ kind: 'merge', targetId: live.id })
  })

  it('review answers: a generic workout gets its type; dismiss is remembered', async () => {
    const d = await fresh()
    await applyCandidates([cand({ id: 'g', type: HC_TYPE.OTHER_WORKOUT }), cand({ id: 'y', type: HC_TYPE.YOGA, start: T + 5 * H, end: T + 6 * H })], { d, now: NOW })
    const id = await answerReview('hc:g', { action: 'add', type: 'jump-rope' }, { d, now: NOW })
    expect((await d.activities.get(id!))?.type).toBe('jump-rope')
    await answerReview('hc:y', { action: 'dismiss' }, { d, now: NOW })
    expect((await getInbox(d)).review).toEqual([])
    const cursor = readCursor((await d.meta.get(IMPORT_HC_KEY))?.value)
    expect(cursor.dismissed).toEqual(['hc:y'])
    expect((await applyCandidates([cand({ id: 'y', type: HC_TYPE.YOGA, start: T + 5 * H, end: T + 6 * H })], { d, now: NOW })).skipped).toBe(1)
  })

  it('a yoga record added from review is "other" with its label in the lifter language', async () => {
    const d = await fresh()
    await applyCandidates([cand({ id: 'y', type: HC_TYPE.YOGA })], { d, now: NOW })
    const id = await answerReview('hc:y', { action: 'add' }, { d, now: NOW })
    expect(await d.activities.get(id!)).toMatchObject({ type: 'other', label: IMPORT_LABELS.yoga.he })
  })
})

describe('removed in Garmin Connect', () => {
  it('is listed, never deleted silently; Remove deletes, Keep unlinks', async () => {
    const d = await fresh()
    await applyCandidates([cand(), cand({ id: 'r2', start: T + 5 * H, end: T + 6 * H })], { d, now: NOW })
    expect(await markRemoved(['r1', 'r2', 'unknown'], d)).toBe(2)
    const inbox = await getInbox(d)
    expect(inbox.removed).toHaveLength(2)
    expect(await d.activities.count()).toBe(2)
    const [a, b] = inbox.removed
    const snap = await removeImported(a, d)
    expect(snap?.heartRate).toHaveLength(1)
    await keepImported(b, d)
    const kept = await d.activities.get(b)
    expect(kept?.externalKey).toBeUndefined()
    expect(kept?.source).toBe('manual')
    expect((await getInbox(d)).removed).toEqual([])
    expect(await d.activities.count()).toBe(1)
  })

  it('Keep promotes a FIT key when the row has one', async () => {
    const d = await fresh()
    const a = await addActivity({ type: 'run', startedAt: T, durationSec: 3600, externalKey: 'hc:r1', importKeys: ['fit:x:1'], source: 'fit' }, d)
    await markRemoved(['r1'], d)
    await keepImported(a.id, d)
    expect(await d.activities.get(a.id)).toMatchObject({ externalKey: 'fit:x:1', source: 'fit' })
    expect((await d.activities.get(a.id))?.importKeys).toBeUndefined()
  })
})

describe('effort chip (§7.5, row 46)', () => {
  it('offered for 7 days after the start of an unrated import; rating or skipping ends it', async () => {
    const d = await fresh()
    await applyCandidates([cand()], { d, now: NOW })
    const all = await d.activities.toArray()
    const inbox = await getInbox(d)
    expect(effortPrompts(all, inbox, NOW)).toHaveLength(1)
    expect(effortPrompts(all, inbox, T + EFFORT_PROMPT_MS + 1)).toHaveLength(0)
    await rateImported(all[0].id, 7.4, d)
    expect((await d.activities.get(all[0].id))?.effort).toBe(7)
    expect(effortPrompts(await d.activities.toArray(), inbox, NOW)).toHaveLength(0)

    const d2 = await fresh()
    await applyCandidates([cand()], { d: d2, now: NOW })
    const [x] = await d2.activities.toArray()
    const after = await skipEffort(x.id, d2, NOW)
    expect(effortPrompts([x], after, NOW)).toHaveLength(0)
    // A hand-logged entry never asks.
    const manual = await addActivity({ type: 'run', startedAt: T, durationSec: 600 }, d2)
    expect(effortPrompts([manual], after, NOW)).toHaveLength(0)
  })
})

describe('the import cursor and settings', () => {
  it('15-minute spacing, read window, dismissed keys', () => {
    const c: HcImportCursor = readCursor({ changesToken: 't', lastRunAt: NOW - 60_000, dismissed: ['abc', 'fit:x:1', 'abc', 7] })
    expect(c.dismissed).toEqual(['hc:abc', 'fit:x:1'])
    expect(hcRunDue(c, NOW)).toBe(false)
    expect(hcRunDue(c, NOW, true)).toBe(true)
    expect(hcRunDue(c, NOW - 60_000 + HC_MIN_INTERVAL_MS)).toBe(true)
    expect(hcRunDue(readCursor(null), NOW)).toBe(true)
    expect(hcReadFrom({ lastRunAt: NOW - 10 * H }, NOW)).toBe(NOW - 10 * H - HC_REREAD_MS)
    expect(hcReadFrom({ lastRunAt: null }, NOW)).toBe(NOW - 30 * 24 * H)
    expect(withDismissed(c, ['q']).dismissed).toEqual(['hc:abc', 'fit:x:1', 'hc:q'])
  })

  it('healthConnectImport defaults and read-time checks', () => {
    expect(withSettingsDefaults({}).healthConnectImport).toEqual({ enabled: false, auto: ['run', 'treadmill', 'tennis'], walks: false })
    expect(withSettingsDefaults({ healthConnectImport: { enabled: true, auto: ['run', 'padel', 'run'], walks: 'x' } as never }).healthConnectImport).toEqual({
      enabled: true,
      auto: ['run'],
      walks: false,
    })
  })

  it('the inbox drops broken rows', () => {
    expect(readInbox({ review: [{ key: 'k' }, null], removed: ['a', 'a', 3], skipped: 'x' })).toEqual({ review: [], removed: ['a'], skipped: [] })
  })

  it('backfilled metrics: FIT over Health Connect, never Health Connect over FIT', () => {
    const fitC = { ...cand(), source: 'fit' as const, metrics: { source: 'fit' as const, kcalTotal: 700 } }
    expect(backfilledMetrics({ source: 'health-connect', kcalTotal: 600 }, fitC)).toEqual({ source: 'fit', kcalTotal: 700 })
    expect(backfilledMetrics({ source: 'fit', kcalTotal: 700 }, cand())).toMatchObject({ source: 'fit', kcalTotal: 700, kcalActive: 480 })
  })
})

/* ───────────────────────── A fake Health Connect ───────────────────────── */

function fakeHc(o: { sessions?: HcSession[]; changes?: HcChanges[]; status?: Partial<HcStatus>; fail?: string } = {}) {
  const calls: string[] = []
  let changeIndex = 0
  const api: HealthConnectApi = {
    getStatus: async () => normalizeStatus({ sdk: 'available', granted: ['exercise', 'heartRate', 'totalCalories'], ...o.status }, true),
    requestAccess: async () => ({ granted: ['exercise'] }),
    open: async () => ({ opened: true }),
    getChangesToken: async () => {
      calls.push('token')
      return { token: 'fresh' }
    },
    getChanges: async ({ token }) => {
      calls.push(`changes:${token}`)
      if (o.fail) throw new HealthConnectError(o.fail as never)
      return o.changes?.[changeIndex++] ?? { upserts: [], deletions: [], hasMore: false, expired: false, nextToken: token }
    },
    readSessions: async ({ start }) => {
      calls.push(`range:${start}`)
      return { sessions: o.sessions ?? [] }
    },
    readDetails: async ({ start }) => {
      calls.push(`details:${start}`)
      const s = (o.sessions ?? []).find((x) => x.start === start) ?? hcSession({ start })
      return details(s)
    },
  }
  return { api, calls }
}

describe('runHealthConnectImport', () => {
  it('first run: token first, then a 30-day range read; the cursor moves', async () => {
    const d = await fresh()
    const { api, calls } = fakeHc({ sessions: [hcSession()] })
    const out = await runHealthConnectImport({ d, api, now: NOW })
    expect(out).toMatchObject({ status: 'done', fallback: true, sessions: 1 })
    expect(calls).toEqual(['token', `range:${NOW - 30 * 24 * H}`, `details:${T}`])
    const cursor = readCursor((await d.meta.get(IMPORT_HC_KEY))?.value)
    expect(cursor).toMatchObject({ changesToken: 'fresh', lastRunAt: NOW, lastError: null, lastCounts: { added: 1 } })
  })

  it('with a token: every page of changes; deletions are listed; not due again for 15 min', async () => {
    const d = await fresh()
    await applyCandidates([cand({ id: 'old' , start: T - 24 * H, end: T - 23 * H })], { d, now: NOW })
    await d.meta.put({ key: IMPORT_HC_KEY, value: { changesToken: 't1', lastRunAt: NOW - H, dismissed: [] }, updatedAt: 0 })
    const { api, calls } = fakeHc({
      changes: [
        { upserts: [hcSession()], deletions: [], nextToken: 't2', hasMore: true, expired: false },
        { upserts: [hcSession({ id: 'r3', start: T + 3 * H, end: T + 4 * H, type: HC_TYPE.TENNIS })], deletions: ['old'], nextToken: 't3', hasMore: false, expired: false },
      ],
      sessions: [hcSession(), hcSession({ id: 'r3', start: T + 3 * H, end: T + 4 * H, type: HC_TYPE.TENNIS })],
    })
    const out = await runHealthConnectImport({ d, api, now: NOW })
    expect(out).toMatchObject({ status: 'done', fallback: false, removed: 1, sessions: 2 })
    expect(calls.slice(0, 2)).toEqual(['changes:t1', 'changes:t2'])
    expect(readCursor((await d.meta.get(IMPORT_HC_KEY))?.value).changesToken).toBe('t3')
    expect((await getInbox(d)).removed).toHaveLength(1)
    expect(await runHealthConnectImport({ d, api, now: NOW + 60_000 })).toEqual({ status: 'skipped', reason: 'not-due' })
  })

  it('an expired token falls back to a range read from the last run minus 2 days', async () => {
    const d = await fresh()
    await d.meta.put({ key: IMPORT_HC_KEY, value: { changesToken: 'old', lastRunAt: NOW - 5 * 24 * H, dismissed: [] }, updatedAt: 0 })
    const { api, calls } = fakeHc({ changes: [{ upserts: [], deletions: [], hasMore: false, expired: true }], sessions: [hcSession()] })
    const out = await runHealthConnectImport({ d, api, now: NOW })
    expect(out).toMatchObject({ status: 'done', fallback: true })
    expect(calls.slice(0, 3)).toEqual(['changes:old', 'token', `range:${NOW - 5 * 24 * H - HC_REREAD_MS}`])
    expect(readCursor((await d.meta.get(IMPORT_HC_KEY))?.value).changesToken).toBe('fresh')
  })

  it('a failure keeps the token and records the error; off, unavailable and no permission skip', async () => {
    const d = await fresh()
    await d.meta.put({ key: IMPORT_HC_KEY, value: { changesToken: 'keep', lastRunAt: NOW - H, dismissed: [] }, updatedAt: 0 })
    const failing = fakeHc({ fail: 'RATE_LIMITED' })
    expect(await runHealthConnectImport({ d, api: failing.api, now: NOW })).toEqual({ status: 'failed', code: 'RATE_LIMITED' })
    expect(readCursor((await d.meta.get(IMPORT_HC_KEY))?.value)).toMatchObject({ changesToken: 'keep', lastRunAt: NOW - H, lastError: 'RATE_LIMITED' })

    expect(await runHealthConnectImport({ d, api: fakeHc({ status: { sdk: 'unavailable' } }).api, now: NOW, force: true })).toEqual({ status: 'skipped', reason: 'unavailable' })
    expect(await runHealthConnectImport({ d, api: fakeHc({ status: { granted: [] } }).api, now: NOW, force: true })).toEqual({ status: 'skipped', reason: 'no-permission' })
    await updateSettings({ healthConnectImport: { ...(await getSettings(d)).healthConnectImport, enabled: false } }, d)
    expect(await runHealthConnectImport({ d, api: fakeHc().api, now: NOW, force: true })).toEqual({ status: 'skipped', reason: 'disabled' })
  })
})

describe('FIT / ZIP files through the same pipeline', () => {
  it('a zip with a run and a Garmin Strength file: the run is added, Strength backfills the session', async () => {
    const { zipSync } = await import('fflate')
    const { buildActivityFit } = await import('@/core/fit/testing/fitWriter')
    const { importFiles } = await import('./fileImport')
    const d = await fresh()
    const s = await addSession(d, { startedAt: T + 4 * H, endedAt: T + 5 * H })
    const run = buildActivityFit({ start: T, elapsedSec: 1800, sport: 1, kcal: 300, hr: { everySec: 1, bpm: () => 150 } })
    const strength = buildActivityFit({ start: T + 4 * H - 60_000, elapsedSec: 3700, sport: 10, subSport: 20, kcal: 250, hr: { everySec: 2, bpm: () => 110 } })
    const zip = zipSync({ 'run.fit': run, 'strength.fit': strength, 'notes.txt': new Uint8Array([1]) })
    const report = await importFiles([{ name: 'export.zip', bytes: zip }, { name: 'bad.pdf', bytes: new TextEncoder().encode('%PDF-1.7 hello there') }], { d, now: NOW })
    expect(report.found).toBe(2)
    expect(report.result.added).toHaveLength(1)
    expect(report.result.backfilled).toEqual([s.id])
    expect(report.problems).toEqual([{ name: 'bad.pdf', problem: 'unsupported' }])
    const [a] = await d.activities.toArray()
    expect(a).toMatchObject({ type: 'run', source: 'fit', durationSec: 1800, metrics: { kcalTotal: 300 } })
    expect((await getHeartRate(s.id, d))[0]).toMatchObject({ segment: 0, source: 'fit' })
    // The same zip again: nothing new (the backfill is written again, the same values).
    const again = await importFiles([{ name: 'export.zip', bytes: zip }], { d, now: NOW })
    expect(again.result).toMatchObject({ added: [], skipped: 1, backfilled: [s.id] })
    expect(await d.activities.count()).toBe(1)
    expect(await getHeartRate(s.id, d)).toHaveLength(1)
  })
})
