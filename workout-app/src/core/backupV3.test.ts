/**
 * Backup v3 (V3-SPEC §4.4, §12.1 "Keys and backup"): format and version unchanged, the optional
 * activities / heartRate / routines arrays, their checks and repairs, replace-all, the import
 * summary counts, the `import.hc` reset, and a real Spotter 2.0 export restoring unchanged.
 */
import { beforeEach, describe, expect, it } from 'vitest'
import { FormaDB } from './db'
import * as repo from './repo'
import { addActivity, activityLiveKey, pauseActivity, startActivity } from './activities'
import { putHeartRate } from './heartRateStore'
import { saveRoutine } from './routines'
import { HC_REREAD_MS, IMPORT_HC_KEY, cursorAfterRestore, type HcImportCursor } from './importCursor'
import type { Activity, HeartRateSeries, Session, StretchRoutine } from './types'
/** A backup file exported by Spotter 2.0 (the v2 code at commit 6249cfd, before any v3 change). */
import V2_FILE from './fixtures/v2-backup.json?raw'

let d: FormaDB
let i = 0
const fresh = () => new FormaDB(`backup-v3-${i++}`)
beforeEach(async () => {
  d = fresh()
  await d.open()
})

const DAY = 24 * 60 * 60_000
const clone = <T>(x: T): T => JSON.parse(JSON.stringify(x))

const activity = (id: string, patch: Partial<Activity> = {}): Activity => ({
  id,
  type: 'run',
  startedAt: 1_000_000,
  endedAt: 1_000_000 + 1_800_000,
  durationSec: 1800,
  distanceM: 5000,
  source: 'manual',
  createdAt: 1,
  updatedAt: 1,
  ...patch,
})
const series = (ownerId: string, owner: HeartRateSeries['owner'] | undefined, segment = 1): HeartRateSeries =>
  ({ ownerId, owner, segment, source: segment === 0 ? 'health-connect' : 'watch', t0: 0, stepSec: 1, bpm: [100, 110, 0, 120], updatedAt: 1 }) as HeartRateSeries
const routine = (id: string): StretchRoutine => ({
  id,
  templateId: 't3-mobility',
  role: 'mobility',
  exercises: [{ id: 'r1', exerciseId: 'hip-flexor-stretch', sets: 2, repMin: 1, repMax: 1, restSec: 0, pace: 'auto', holdSec: 30, sidePolicy: 'both' }],
  days: [2, 5],
  createdAt: 1,
  updatedAt: 1,
})
const session = (id: string, patch: Partial<Session> = {}): Session => ({ id, title: 'A', startedAt: 1, endedAt: 2, exercises: [], ...patch })

/** A minimal valid file with the given v3 arrays. */
const file = (data: Partial<repo.Backup['data']> = {}): repo.Backup => ({
  format: repo.BACKUP_FORMAT,
  version: repo.BACKUP_VERSION,
  exportedAt: 1,
  data: { programs: [], sessions: [session('s1')], sets: [], bodyweights: [], customExercises: [], settings: [], ...data },
})

describe('format', () => {
  it('stays forma-backup version 1, so an older build can still restore the lifting data', () => {
    expect(repo.BACKUP_FORMAT).toBe('forma-backup')
    expect(repo.BACKUP_VERSION).toBe(1)
  })
})

describe('round trip', () => {
  it('activities, heart rate, routines and the profile come back exactly', async () => {
    const s = await repo.startSession({ title: 'free' }, d)
    const a = await addActivity({ type: 'treadmill', variant: 'walk', startedAt: 5, durationSec: 900, segments: [{ durationSec: 900, speedKmh: 5.5, inclinePct: 8 }], sessionId: s.id }, d)
    const t = await addActivity({ type: 'tennis', variant: 'doubles', mode: 'match', startedAt: 9, durationSec: 5400, tennis: { result: 'won', score: '6-4 6-3' }, effort: 6 }, d)
    await putHeartRate({ ownerId: t.id, owner: 'activity', segment: 0, source: 'health-connect', t0: 9, stepSec: 1, bpm: [120, 130] }, d)
    await putHeartRate({ ownerId: s.id, owner: 'session', segment: 1, source: 'watch', t0: 5, stepSec: 1, bpm: [90] }, d)
    await saveRoutine(routine('r1'), d)
    await repo.updateSettings({ profile: { sex: 'male', birthYear: 1990 } }, d)

    const exported = clone(await repo.exportBackup(d))
    expect(exported.data.activities).toHaveLength(2)
    expect(exported.data.heartRate).toHaveLength(2)
    expect(exported.data.routines).toHaveLength(1)

    const checked = repo.checkBackup(exported)
    expect(checked).toMatchObject({ droppedSets: 0, duplicateActivities: 0, clearedActivityLinks: 0, droppedHeartRate: 0, clearedAfterSession: 0 })
    expect(checked.backup).toBe(exported)

    const d2 = fresh()
    await repo.importBackup(exported, d2)
    expect(await d2.activities.get(a.id)).toEqual(await d.activities.get(a.id))
    expect(await d2.activities.get(t.id)).toEqual(await d.activities.get(t.id))
    expect(await d2.heartRate.toArray()).toEqual(await d.heartRate.toArray())
    expect(await d2.routines.toArray()).toEqual(await d.routines.toArray())
    expect((await repo.getSettings(d2)).profile).toEqual({ sex: 'male', birthYear: 1990 })
    d2.close()
  })

  it('an unknown activity type survives a round trip', async () => {
    await repo.importBackup(file({ activities: [activity('a1', { type: 'padel-x', label: 'Padel', variant: 'whatever' })] }), d)
    const again = clone(await repo.exportBackup(d))
    expect(again.data.activities![0]).toMatchObject({ id: 'a1', type: 'padel-x', label: 'Padel', variant: 'whatever' })
  })

  it('a session with a kind passes the v2 session check unchanged', () => {
    const f = file({ sessions: [session('s1', { kind: 'stretch', programId: null, workoutId: null, routineId: 'r1', templateId: 't3-mobility', effort: 3 })] })
    expect(repo.checkBackup(f).backup.data.sessions[0]).toMatchObject({ kind: 'stretch', routineId: 'r1', effort: 3 })
  })
})

describe('a Spotter 2.0 backup', () => {
  it('passes the checks unchanged, with nothing repaired', () => {
    const raw = JSON.parse(V2_FILE)
    expect(raw.data).not.toHaveProperty('activities')
    const checked = repo.checkBackup(raw)
    expect(checked.backup).toBe(raw)
    expect(checked).toMatchObject({ droppedSets: 0, duplicateActivities: 0, clearedActivityLinks: 0, droppedHeartRate: 0, clearedAfterSession: 0 })
  })

  it('restores exactly; the new tables end empty; the confirmation counts what it removes', async () => {
    // This phone already has v3 data the file does not hold.
    const live = await startActivity({ type: 'tennis', variant: 'singles' }, d)
    await pauseActivity(live.id, d)
    const logged = await addActivity({ type: 'run', startedAt: 1, durationSec: 1800 }, d)
    await putHeartRate({ ownerId: logged.id, owner: 'activity', segment: 0, source: 'fit', t0: 1, stepSec: 1, bpm: [140] }, d)
    await saveRoutine(routine('r1'), d)
    await repo.setMeta<HcImportCursor>(IMPORT_HC_KEY, { changesToken: 'tok', lastRunAt: 5, dismissed: ['hc:x'] }, d)

    const raw = JSON.parse(V2_FILE)
    expect(await repo.importImpact(raw, d)).toEqual({ activitiesRemoved: 2, liveActivityRemoved: true, heartRateRemoved: 1, routinesRemoved: 1 })

    await repo.importBackup(raw, d)
    const v2 = JSON.parse(V2_FILE)
    expect(await d.programs.toArray()).toEqual(v2.data.programs)
    expect(await d.sessions.orderBy('startedAt').toArray()).toEqual([...v2.data.sessions].sort((a: Session, b: Session) => a.startedAt - b.startedAt))
    expect((await d.sets.toArray()).length).toBe(v2.data.sets.length)
    expect(await d.sets.toArray()).toEqual(expect.arrayContaining(v2.data.sets))
    expect(await d.exerciseMemos.toArray()).toEqual(v2.data.exerciseMemos)
    expect(await d.customExercises.toArray()).toEqual(v2.data.customExercises)
    expect(await d.settings.toArray()).toEqual(v2.data.settings)
    expect(await d.activities.count()).toBe(0)
    expect(await d.heartRate.count()).toBe(0)
    expect(await d.routines.count()).toBe(0)
    // The removed live activity's pauses go too; the HC cursor keeps only the dismissed list.
    expect(await d.meta.get(activityLiveKey(live.id))).toBeUndefined()
    expect(await repo.getMeta(IMPORT_HC_KEY, d)).toEqual({ changesToken: null, lastRunAt: null, dismissed: ['hc:x'] })
    // Its settings read with every v3 default.
    expect(await repo.getSettings(d)).toMatchObject({ distanceUnit: 'km', treadmillSpeedUnit: 'kmh', profile: {}, askSessionEffort: true, volumeFromWorkMap: false })
    // And an export from here still has the same lifting data.
    const back = await repo.exportBackup(d)
    expect(back.data.programs).toEqual(v2.data.programs)
    expect(back.data.activities).toEqual([])
  })
})

describe('checks', () => {
  const rejects = (f: unknown) => expect(() => repo.checkBackup(f)).toThrow(repo.BackupError)

  it('at most one live activity per file', () => {
    expect(() => repo.checkBackup(file({ activities: [activity('a', { endedAt: null }), activity('b')] }))).not.toThrow()
    rejects(file({ activities: [activity('a', { endedAt: null }), activity('b', { endedAt: null })] }))
  })

  it('activityOk: id, type, startedAt, durationSec, endedAt; optional numbers; segments', () => {
    const bad: Array<Partial<Record<keyof Activity, unknown>>> = [
      { id: 5 },
      { type: undefined },
      { startedAt: '2026' },
      { durationSec: null },
      { endedAt: undefined },
      { distanceM: '5 km' },
      { hrAvg: Number.NaN },
      { effort: '7' },
      { segments: [{ durationSec: 60, speedKmh: '10', inclinePct: 0 }] },
      { segments: {} },
      { jumps: { count: 'many' } },
      { tennis: 'won' },
      { label: 4 },
      { importKeys: 'hc:1' },
      { metrics: 7 },
    ]
    for (const patch of bad) rejects(file({ activities: [{ ...activity('a'), ...patch } as Activity] }))
    const raw = { ...activity('a'), distanceM: null, hrAvg: null, segments: [{ durationSec: 60, speedKmh: 10, inclinePct: 1 }], jumps: { count: null } }
    expect(() => repo.checkBackup(file({ activities: [raw] }))).not.toThrow()
    rejects(file({ activities: {} as unknown as Activity[] }))
  })

  it('heartRateOk: ownerId, segment, t0, a positive step and a number array', () => {
    const ok = series('s1', 'session')
    expect(() => repo.checkBackup(file({ heartRate: [ok] }))).not.toThrow()
    for (const patch of [{ ownerId: 1 }, { segment: '1' }, { t0: null }, { stepSec: 0 }, { bpm: [1, '2'] }, { bpm: 'x' }, { owner: 'user' }])
      rejects(file({ heartRate: [{ ...ok, ...patch } as unknown as HeartRateSeries] }))
  })

  it('routineOk: id, role and slots that pass the v2 slot check', () => {
    expect(() => repo.checkBackup(file({ routines: [routine('r')] }))).not.toThrow()
    rejects(file({ routines: [{ ...routine('r'), role: undefined } as unknown as StretchRoutine] }))
    rejects(file({ routines: [{ ...routine('r'), exercises: [{ id: 'x', exerciseId: 'y' }] } as unknown as StretchRoutine] }))
    rejects(file({ routines: [{ ...routine('r'), days: ['mon'] } as unknown as StretchRoutine] }))
  })
})

describe('repairs (counted, never failing the restore)', () => {
  it('duplicate externalKeys: the newest updatedAt is kept, the rest dropped and counted', async () => {
    const f = file({
      activities: [
        activity('old', { externalKey: 'hc:1', updatedAt: 10, notes: 'old' }),
        activity('new', { externalKey: 'hc:1', updatedAt: 30, notes: 'new' }),
        activity('mid', { externalKey: 'hc:1', updatedAt: 20 }),
        activity('fit', { externalKey: 'fit:abc:1' }),
        activity('manual-a'),
        activity('manual-b'),
      ],
    })
    const checked = repo.checkBackup(f)
    expect(checked.duplicateActivities).toBe(2)
    expect(checked.backup.data.activities!.map((a) => a.id)).toEqual(['new', 'fit', 'manual-a', 'manual-b'])
    expect(f.data.activities).toHaveLength(6) // the parsed file itself is not mutated
    await repo.importBackup(f, d) // bulkPut on the unique index would throw on a duplicate
    expect((await d.activities.toArray()).map((a) => a.id).sort()).toEqual(['fit', 'manual-a', 'manual-b', 'new'])
  })

  it('a tie on updatedAt keeps the later row in the file', () => {
    const checked = repo.checkBackup(file({ activities: [activity('first', { externalKey: 'k' }), activity('second', { externalKey: 'k' })] }))
    expect(checked.backup.data.activities!.map((a) => a.id)).toEqual(['second'])
  })

  it('orphans: a dangling sessionId is cleared (the activity stays), an orphan series dropped, a dangling afterSessionId cleared', async () => {
    const f = file({
      sessions: [session('s1'), session('cool', { kind: 'stretch', afterSessionId: 'gone' }), session('cool2', { kind: 'stretch', afterSessionId: 's1' })],
      activities: [activity('linked', { sessionId: 's1' }), activity('dangling', { sessionId: 'gone' })],
      heartRate: [
        series('s1', 'session'),
        series('linked', 'activity', 0),
        series('gone', 'session'),
        series('s1', 'activity'), // the owner kind says activity, and no activity has that id
        series('dangling', undefined, 2), // no owner kind: either table will do
        series('nobody', undefined, 3),
      ],
    })
    const checked = repo.checkBackup(f)
    expect(checked).toMatchObject({ clearedActivityLinks: 1, droppedHeartRate: 3, clearedAfterSession: 1, duplicateActivities: 0, droppedSets: 0 })
    const data = checked.backup.data
    expect(data.activities!.find((a) => a.id === 'dangling')!.sessionId).toBeNull()
    expect(data.activities!.find((a) => a.id === 'linked')!.sessionId).toBe('s1')
    expect(data.heartRate!.map((h) => `${h.ownerId}/${h.segment}/${h.owner}`)).toEqual(['s1/1/session', 'linked/0/activity', 'dangling/2/activity'])
    expect(data.sessions.find((s) => s.id === 'cool')).not.toHaveProperty('afterSessionId')
    expect(data.sessions.find((s) => s.id === 'cool2')!.afterSessionId).toBe('s1')
    await repo.importBackup(f, d)
    expect(await d.activities.count()).toBe(2)
    expect(await d.heartRate.count()).toBe(3)
  })

  it('a series without owner or updatedAt gets them from the file', () => {
    const { updatedAt, ...noStamp } = series('s1', undefined)
    void updatedAt
    const checked = repo.checkBackup(file({ activities: [activity('a1')], heartRate: [noStamp as HeartRateSeries, series('a1', undefined, 0)] }))
    expect(checked.droppedHeartRate).toBe(0)
    expect(checked.backup.data.heartRate!.map((h) => [h.owner, h.updatedAt])).toEqual([
      ['session', 0],
      ['activity', 1],
    ])
  })

  it('a null or empty externalKey and missing bookkeeping fields are tidied, not rejected', () => {
    const raw = { ...activity('a'), externalKey: null, label: null, source: undefined, createdAt: undefined, updatedAt: undefined }
    const b = { ...activity('b'), externalKey: '' }
    const checked = repo.checkBackup(file({ activities: [raw as unknown as Activity, b] }))
    const [a1, b1] = checked.backup.data.activities!
    expect(a1).not.toHaveProperty('externalKey')
    expect(a1).not.toHaveProperty('label')
    expect(a1).toMatchObject({ source: 'manual', createdAt: raw.startedAt, updatedAt: raw.startedAt })
    expect(b1).not.toHaveProperty('externalKey')
  })
})

describe('replace-all and device state', () => {
  it('importImpact: a phone activity the file holds (by id or import key) is not counted', async () => {
    await addActivity({ id: 'same', type: 'run', startedAt: 1, durationSec: 600 }, d)
    await addActivity({ type: 'run', startedAt: 2, durationSec: 600, externalKey: 'hc:9', source: 'health-connect' }, d)
    await addActivity({ type: 'run', startedAt: 3, durationSec: 600, externalKey: 'hc:merged', source: 'health-connect' }, d)
    await addActivity({ type: 'tennis', startedAt: 4, durationSec: 600 }, d)
    const f = file({
      activities: [activity('same'), activity('other-id', { externalKey: 'hc:9' }), activity('merged', { externalKey: 'fit:1:1', importKeys: ['hc:merged'] })],
    })
    expect(await repo.importImpact(f, d)).toEqual({ activitiesRemoved: 1, liveActivityRemoved: false, heartRateRemoved: 0, routinesRemoved: 0 })
  })

  it('a routines array round-trips, and a file without one leaves the table empty', async () => {
    await repo.importBackup(file({ routines: [routine('r1'), routine('r2')] }), d)
    expect((await d.routines.toArray()).map((r) => r.id)).toEqual(['r1', 'r2'])
    await repo.importBackup(file(), d)
    expect(await d.routines.count()).toBe(0)
  })

  it('the pauses of a live activity the file holds are kept; any other live pauses go', async () => {
    const live = await startActivity({ type: 'run' }, d, 1_000)
    await pauseActivity(live.id, d, 2_000)
    await d.meta.put({ key: activityLiveKey('stale'), value: { pauses: [] }, updatedAt: 1 })
    const exported = clone(await repo.exportBackup(d))
    await repo.importBackup(exported, d)
    expect(await d.meta.get(activityLiveKey(live.id))).toMatchObject({ value: { pauses: [{ from: 2_000, to: null }] } })
    expect(await d.meta.get(activityLiveKey('stale'))).toBeUndefined()
  })

  it('import.hc: the token is cleared and lastRunAt = newest Health Connect start in the file − 2 days', async () => {
    await repo.setMeta<HcImportCursor>(IMPORT_HC_KEY, { changesToken: 'tok', lastRunAt: 99 * DAY, dismissed: ['hc:z'] }, d)
    await repo.importBackup(
      file({
        activities: [
          activity('hc-old', { source: 'health-connect', externalKey: 'hc:1', startedAt: 10 * DAY }),
          activity('hc-new', { source: 'health-connect', externalKey: 'hc:2', startedAt: 20 * DAY }),
          activity('fit-newer', { source: 'fit', externalKey: 'fit:a:1', startedAt: 30 * DAY }),
          activity('manual-newest', { startedAt: 40 * DAY }),
        ],
      }),
      d,
    )
    expect(await repo.getMeta(IMPORT_HC_KEY, d)).toEqual({ changesToken: null, lastRunAt: 20 * DAY - HC_REREAD_MS, dismissed: ['hc:z'] })
  })

  it('import.hc: no Health Connect activity in the file and no cursor on the phone writes nothing', async () => {
    await repo.importBackup(file({ activities: [activity('m')] }), d)
    expect(await repo.getMeta(IMPORT_HC_KEY, d)).toBeUndefined()
    // A cursor appears when the file holds an import, even on a phone that never imported.
    await repo.importBackup(file({ activities: [activity('h', { source: 'fit', externalKey: 'fit:x:1', importKeys: ['hc:7'], startedAt: 5 * DAY })] }), d)
    expect(await repo.getMeta(IMPORT_HC_KEY, d)).toEqual({ changesToken: null, lastRunAt: 3 * DAY, dismissed: [] })
  })

  it('cursorAfterRestore is pure and tolerates a damaged row', () => {
    expect(cursorAfterRestore(undefined, [])).toBeNull()
    expect(cursorAfterRestore({ dismissed: 'x' as unknown as string[] }, [])).toEqual({ changesToken: null, lastRunAt: null, dismissed: [] })
  })

  it('a failed import leaves the v3 tables untouched', async () => {
    await addActivity({ type: 'run', startedAt: 1, durationSec: 600 }, d)
    await expect(repo.importBackup(file({ activities: [activity('a', { endedAt: null }), activity('b', { endedAt: null })] }), d)).rejects.toThrow()
    expect(await d.activities.count()).toBe(1)
  })
})
