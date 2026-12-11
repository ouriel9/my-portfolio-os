/**
 * Regression tests from the Garmin 2a review (IMPORT-REVIEW): repeated imports never lose or double
 * an activity, a re-written Garmin record is not offered as "removed", a deleted import stays deleted,
 * queued copies of one activity merge, and the screens name each Health Connect state truthfully.
 */
import { describe, expect, it } from 'vitest'
import { addActivity, deleteActivity, restoreActivity } from '@/core/activities'
import { FormaDB } from '@/core/db'
import { IMPORT_HC_KEY, readCursor } from '@/core/importCursor'
import { candidateFromHealthConnect, HC_TYPE, type ImportCandidate } from '@/core/importMap'
import { getHeartRate } from '@/core/heartRateStore'
import { exportBackup, importBackup, updateSettings } from '@/core/repo'
import type { HcChanges, HcDetails, HcSession, HealthConnectApi } from '@/native/healthConnect'
import type { Session } from '@/core/types'
import { normalizeStatus } from '@/native/healthConnect'
import { answerReview, applyCandidates, markRemoved, reconsiderQueue, type ApplyResult } from './apply'
import { claimAnnouncement, isolateCounts } from './components/announce'
import { candidatesInFiles } from './fileImport'
import { runHealthConnectImport } from './healthConnectRun'
import { getInbox } from './inbox'
import { hcState } from './status'
import { importStrings } from './strings'

let n = 0
const fresh = async (auto: string[] = ['run', 'treadmill', 'tennis']) => {
  const d = new FormaDB(`imports-review-${n++}`)
  await updateSettings({ locale: 'he', healthConnectImport: { enabled: true, auto, walks: false } as never }, d)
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
const details = (s: HcSession): HcDetails => ({ hr: { t: [s.start, s.start + 1000], bpm: [120, 125] }, kcalTotal: 600, kcalActive: 480, distanceM: 10_000 })
const cand = (o: Partial<HcSession> = {}): ImportCandidate => {
  const s = hcSession(o)
  return candidateFromHealthConnect(s, details(s))
}

function fakeHc(o: { sessions?: HcSession[]; changes?: HcChanges[] } = {}): HealthConnectApi {
  let i = 0
  return {
    getStatus: async () => normalizeStatus({ sdk: 'available', granted: ['exercise', 'heartRate'] }, true),
    requestAccess: async () => ({ granted: ['exercise'] }),
    open: async () => ({ opened: true }),
    getChangesToken: async () => ({ token: 'fresh' }),
    getChanges: async ({ token }) => o.changes?.[i++] ?? { upserts: [], deletions: [], hasMore: false, expired: false, nextToken: token },
    readSessions: async () => ({ sessions: o.sessions ?? [] }),
    readDetails: async ({ start }) => details((o.sessions ?? []).find((s) => s.start === start) ?? hcSession({ start })),
  }
}

describe('removed in Garmin Connect, or written again under a new record', () => {
  it('an edit that re-writes the record (old id deleted, new id upserted) relinks the row and asks nothing', async () => {
    const d = await fresh()
    await applyCandidates([cand()], { d, now: NOW })
    await d.meta.put({ key: IMPORT_HC_KEY, value: { changesToken: 't1', lastRunAt: NOW - H, dismissed: [] }, updatedAt: 0 })
    const edited = hcSession({ id: 'r1-new', start: T + 1000, end: T + H + 1000 })
    const api = fakeHc({ changes: [{ upserts: [edited], deletions: ['r1'], nextToken: 't2', hasMore: false, expired: false }], sessions: [edited] })
    const out = await runHealthConnectImport({ d, api, now: NOW, force: true })
    expect(out).toMatchObject({ status: 'done', removed: 0 })
    expect((await getInbox(d)).removed).toEqual([])
    const all = await d.activities.toArray()
    expect(all).toHaveLength(1)
    // The deleted record's key leaves the row; the new one leads.
    expect(all[0].externalKey).toBe('hc:r1-new')
    expect(all[0].importKeys).toBeUndefined()
  })

  it('the deletion seen first, the new record in a later run: the prompt goes away again', async () => {
    const d = await fresh()
    await applyCandidates([cand()], { d, now: NOW })
    expect(await markRemoved(['r1'], d)).toBe(1)
    expect((await getInbox(d)).removed).toHaveLength(1)
    const r = await applyCandidates([cand({ id: 'r1-new', start: T + 1000, end: T + H + 1000 })], { d, now: NOW })
    expect(r.merged).toHaveLength(1)
    expect((await getInbox(d)).removed).toEqual([])
  })

  it('a row whose only other link is a FIT key is still asked about', async () => {
    const d = await fresh()
    await addActivity({ type: 'run', startedAt: T, durationSec: 3600, externalKey: 'hc:r1', importKeys: ['fit:x:1'], source: 'fit' }, d)
    expect(await markRemoved(['r1'], d)).toBe(1)
  })
})

describe('a deleted import stays deleted', () => {
  it('a range re-read (expired token, restore) does not bring back an activity the lifter deleted', async () => {
    const d = await fresh()
    await applyCandidates([cand()], { d, now: NOW })
    const [a] = await d.activities.toArray()
    const snap = await deleteActivity(a.id, d)
    expect(readCursor((await d.meta.get(IMPORT_HC_KEY))?.value).dismissed).toEqual(['hc:r1'])
    const again = await applyCandidates([cand()], { d, now: NOW })
    expect(again).toMatchObject({ added: [], skipped: 1 })
    expect(await d.activities.count()).toBe(0)
    // Undo puts it back, and it is known again (never doubled).
    expect(await restoreActivity(snap!, d)).toBe(true)
    expect(await applyCandidates([cand()], { d, now: NOW })).toMatchObject({ added: [], skipped: 1 })
    expect(await d.activities.count()).toBe(1)
  })

  it('a hand-logged activity leaves no dismissed key behind', async () => {
    const d = await fresh()
    const a = await addActivity({ type: 'run', startedAt: T, durationSec: 600 }, d)
    await deleteActivity(a.id, d)
    expect(await d.meta.get(IMPORT_HC_KEY)).toBeUndefined()
  })
})

describe('two queued copies of one Garmin activity', () => {
  it('adding one merges the other into it (Health Connect generic + FIT jump rope)', async () => {
    const d = await fresh([])
    const hc = cand({ id: 'g', type: HC_TYPE.OTHER_WORKOUT })
    const fit: ImportCandidate = { ...cand(), key: 'fit:abcd:1', source: 'fit', type: 'jump-rope', label: undefined, metrics: { source: 'fit', kcalTotal: 610 } }
    await applyCandidates([hc], { d, now: NOW })
    await applyCandidates([fit], { d, now: NOW })
    expect((await getInbox(d)).review.map((r) => r.key)).toEqual(['hc:g', 'fit:abcd:1'])
    const id = await answerReview('fit:abcd:1', { action: 'add' }, { d, now: NOW })
    expect(await d.activities.count()).toBe(1)
    expect((await getInbox(d)).review).toEqual([])
    expect(await d.activities.get(id!)).toMatchObject({ type: 'jump-rope', externalKey: 'fit:abcd:1', importKeys: ['hc:g'] })
  })

  it('"Add" on a record whose activity arrived meanwhile merges instead of doubling', async () => {
    const d = await fresh([])
    await applyCandidates([cand({ id: 'g', type: HC_TYPE.OTHER_WORKOUT })], { d, now: NOW })
    // The same activity, added from a FIT file directly (bypassing the queue).
    await addActivity({ type: 'jump-rope', startedAt: T, durationSec: 3600, externalKey: 'fit:abcd:1', source: 'fit' }, d)
    const id = await answerReview('hc:g', { action: 'add', type: 'jump-rope' }, { d, now: NOW })
    expect(await d.activities.count()).toBe(1)
    expect((await d.activities.get(id!))?.importKeys).toEqual(['hc:g'])
  })

  it('a queued record already in the log leaves the queue on the next reconsider', async () => {
    const d = await fresh([])
    await applyCandidates([cand({ id: 'c', type: HC_TYPE.BIKING })], { d, now: NOW })
    await addActivity({ type: 'other', label: 'x', startedAt: T, durationSec: 3600, externalKey: 'hc:c', source: 'health-connect' }, d)
    await reconsiderQueue({ d, now: NOW })
    expect((await getInbox(d)).review).toEqual([])
  })
})

describe('"Merge with the manual log?" after the log changed', () => {
  it('the hand-logged entry was deleted: Merge falls back to the normal decision, the record is not lost', async () => {
    const d = await fresh()
    const manual = await addActivity({ type: 'run', startedAt: T + 5 * 60_000, durationSec: 3500 }, d)
    await applyCandidates([cand()], { d, now: NOW })
    expect((await getInbox(d)).review[0]).toMatchObject({ kind: 'merge', targetId: manual.id })
    await deleteActivity(manual.id, d)
    const id = await answerReview('hc:r1', { action: 'merge' }, { d, now: NOW })
    expect(id).not.toBeNull()
    expect(await d.activities.get(id!)).toMatchObject({ type: 'run', externalKey: 'hc:r1' })
    expect((await getInbox(d)).review).toEqual([])
  })
})

describe('permission taken back, then given again', () => {
  it('a run skipped for no permission does not hold off the next run for 15 minutes', async () => {
    const d = await fresh()
    await d.meta.put({ key: IMPORT_HC_KEY, value: { changesToken: 't1', lastRunAt: NOW - H, lastAttemptAt: NOW - H, dismissed: [] }, updatedAt: 0 })
    const denied: HealthConnectApi = { ...fakeHc(), getStatus: async () => normalizeStatus({ sdk: 'available', granted: [] }, true) }
    expect(await runHealthConnectImport({ d, api: denied, now: NOW })).toEqual({ status: 'skipped', reason: 'no-permission' })
    const out = await runHealthConnectImport({ d, api: fakeHc(), now: NOW + 60_000 })
    expect(out.status).toBe('done')
  })

  it('a stale "no permission" error is not shown once the workouts read is granted', () => {
    const status = normalizeStatus({ sdk: 'available', androidSdk: 36, builtIn: true, providerInstalled: true, granted: ['exercise'] }, true)
    expect(hcState(status, { enabled: true }, { lastError: 'PERMISSION' })).toBe('connected')
    expect(hcState(status, { enabled: true }, { lastError: 'IO' })).toBe('error')
  })
})

describe('Health Connect states by Android version', () => {
  const st = (o: Record<string, unknown>) => normalizeStatus({ granted: [], ...o }, true)
  it('Android 9-13 without the Health Connect app: install, not update', () => {
    // connect-client 1.1.0 reports SDK_UNAVAILABLE_PROVIDER_UPDATE_REQUIRED when the app is missing on API 28-33.
    expect(hcState(st({ sdk: 'update-required', androidSdk: 31, builtIn: false, providerInstalled: false }), { enabled: false })).toBe('not-installed')
    expect(hcState(st({ sdk: 'update-required', androidSdk: 31, builtIn: false, providerInstalled: true }), { enabled: false })).toBe('update')
  })
  it('Android 8 (no Health Connect at all) is unavailable, never "install"', () => {
    expect(hcState(st({ sdk: 'unavailable', androidSdk: 27, builtIn: false, providerInstalled: false }), { enabled: false })).toBe('unavailable')
  })
})

describe('picked files', () => {
  it('a file far beyond the limits is refused before it is read into memory', async () => {
    let read = false
    const huge = {
      name: 'export.zip',
      size: 2 * 1024 * 1024 * 1024,
      arrayBuffer: async () => {
        read = true
        return new ArrayBuffer(0)
      },
    } as unknown as File
    const r = await candidatesInFiles([huge])
    expect(read).toBe(false)
    expect(r.problems).toEqual([{ name: 'export.zip', problem: 'too-large' }])
  })
})

describe('a backup round trip keeps what the imports wrote', () => {
  it('imported activities with their keys and heart rate, and a backfilled session, survive; the same records do not double after the restore', async () => {
    const d = await fresh()
    const session: Session = { id: 'ses1', title: 'A', startedAt: T + 4 * H, endedAt: T + 5 * H, exercises: [] }
    await d.sessions.add(session)
    const strength = cand({ id: 's1', type: HC_TYPE.STRENGTH_TRAINING, start: T + 4 * H - 60_000, end: T + 5 * H })
    const run = cand()
    const fit: ImportCandidate = { ...cand(), key: 'fit:abcd:1', source: 'fit', metrics: { source: 'fit', kcalTotal: 610 } }
    await applyCandidates([run, strength], { d, now: NOW })
    await applyCandidates([fit], { d, now: NOW })
    const file = JSON.parse(JSON.stringify(await exportBackup(d)))

    const e = await fresh()
    await importBackup(file, e)
    const [a] = await e.activities.toArray()
    expect(a).toMatchObject({ externalKey: 'hc:r1', importKeys: ['fit:abcd:1'], source: 'fit' })
    expect((await getHeartRate(a.id, e)).map((h) => [h.segment, h.source])).toEqual([[0, 'fit']])
    expect((await e.sessions.get('ses1'))?.metrics).toMatchObject({ source: 'health-connect', kcalTotal: 600, kcalActive: 480 })
    expect((await getHeartRate('ses1', e)).map((h) => [h.segment, h.owner])).toEqual([[0, 'session']])
    // The import after a restore re-reads by time range: nothing doubles, the backfill is written again.
    const again = await applyCandidates([run, strength, fit], { d: e, now: NOW })
    expect(again).toMatchObject({ added: [], skipped: 2, backfilled: ['ses1'] })
    expect(await e.activities.count()).toBe(1)
  })
})

describe('the toast after a run', () => {
  it('announces a shared run once: Import now while the run on open is still going gets the same result', async () => {
    const d = await fresh()
    const api = fakeHc({ sessions: [hcSession()] })
    const first = runHealthConnectImport({ api, d, now: NOW })
    const forced = runHealthConnectImport({ api, d, now: NOW, force: true })
    const [a, b] = await Promise.all([first, forced])
    expect(a).toBe(b)
    const r = (a as { result: ApplyResult }).result
    expect(claimAnnouncement(r)).toBe(true)
    expect(claimAnnouncement(r)).toBe(false)
    expect(claimAnnouncement({ ...r })).toBe(true)
  })

  it('says one added activity in the singular next to queued ones', () => {
    expect(importStrings.he.doneToast(1, 3)).toBe('נוספה פעילות אחת מ-Garmin, 3 מחכות בהיסטוריה')
    expect(importStrings.he.doneToast(2, 1)).toBe('נוספו 2 פעילויות מ-Garmin, ועוד אחת מחכה בהיסטוריה')
    expect(importStrings.en.doneToast(1, 3)).toBe('1 added from Garmin, 3 waiting in History')
    // "Garmin, 3" would be one LTR run (the 3 shown beside "מ-"): every count is its own isolate.
    expect(isolateCounts(importStrings.he.doneToast(1, 3))).toBe('נוספה פעילות אחת מ-Garmin, \u20663\u2069 מחכות בהיסטוריה')
    expect(isolateCounts('עודכנו 12 פעילויות')).toBe('עודכנו \u206612\u2069 פעילויות')
  })
})
