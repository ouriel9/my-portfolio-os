import 'fake-indexeddb/auto'
import { describe, expect, it } from 'vitest'
import { FormaDB } from '@/core/db'
import { BACKUP_FORMAT, BACKUP_VERSION, DEFAULT_SETTINGS, exportBackup, getSettings, importBackup, updateSettings, type Backup } from '@/core/repo'
import { WEEK_START, type ExerciseDef } from '@/core/types'
import { weekStartFor } from '@/features/progress/lib/weeks'
import {
  backupFilename,
  csvBlob,
  csvFileText,
  displayAfterImport,
  exportSetsCsv,
  formatBytes,
  ImportError,
  parseBackupText,
  readFileText,
  reviewImport,
  setsCsv,
  summarizeBackup,
  wipeAllData,
} from './backup'
import { fill } from './rich'
import { useTimerPrefs } from '@/features/timer/timerPrefs'

const backup = (patch: Partial<Backup['data']> = {}): Backup => ({
  format: BACKUP_FORMAT,
  version: BACKUP_VERSION,
  exportedAt: Date.UTC(2026, 11, 2, 9),
  data: {
    programs: [{ id: 'p1', name: 'A/B', workouts: [], createdAt: 1, updatedAt: 1 }],
    sessions: [
      { id: 's1', title: 'A', startedAt: 1, endedAt: 2, exercises: [] },
      { id: 's2', title: 'B', startedAt: 3, endedAt: null, exercises: [] },
    ],
    sets: [
      { id: 'x1', sessionId: 's1', sessionExerciseId: 'e1', exerciseId: 'bench', index: 0, kind: 'normal', weightKg: 80, reps: 8, done: true, completedAt: 2, createdAt: 1 },
      { id: 'x2', sessionId: 's2', sessionExerciseId: 'e2', exerciseId: 'bench', index: 0, kind: 'normal', weightKg: null, reps: null, done: false, completedAt: 0, createdAt: 3 },
    ],
    bodyweights: [],
    customExercises: [],
    settings: [],
    exercisePrefs: [],
    ...patch,
  },
})

describe('backupFilename', () => {
  it('uses the local calendar day, zero padded', () => {
    expect(backupFilename('backup', new Date(2026, 0, 5, 23, 59))).toBe('spotter-backup-2026-01-05.json')
    expect(backupFilename('csv', new Date(2026, 11, 2, 0, 1))).toBe('spotter-sets-2026-12-02.csv')
  })

  it('accepts epoch ms', () => {
    expect(backupFilename('backup', new Date(2025, 8, 9).getTime())).toBe('spotter-backup-2025-09-09.json')
  })
})

describe('formatBytes', () => {
  it('rounds to a short human size', () => {
    expect(formatBytes(120)).toEqual({ value: 1, unit: 'KB' })
    expect(formatBytes(48_400)).toEqual({ value: 48, unit: 'KB' })
    expect(formatBytes(1_234_567)).toEqual({ value: 1.2, unit: 'MB' })
    expect(formatBytes(2_500_000_000)).toEqual({ value: 2.5, unit: 'GB' })
  })
})

describe('parseBackupText', () => {
  it('accepts a valid backup (with or without BOM)', () => {
    const text = JSON.stringify(backup())
    expect(parseBackupText(text).backup.data.sets).toHaveLength(2)
    expect(parseBackupText(text).droppedSets).toBe(0)
    expect(parseBackupText('﻿' + text).backup.format).toBe(BACKUP_FORMAT)
  })

  it('leaves out sets of a workout that is not in the file, and counts them', () => {
    const b = backup()
    const orphan = { ...b.data.sets[0], id: 'x3', sessionId: 'gone' }
    const parsed = parseBackupText(JSON.stringify(backup({ sets: [...b.data.sets, orphan] })))
    expect(parsed.droppedSets).toBe(1)
    expect(parsed.backup.data.sets.map((s) => s.id)).toEqual(['x1', 'x2'])
    expect(summarizeBackup(parsed.backup).sets).toBe(1)
  })

  const code = (text: string) => {
    try {
      parseBackupText(text)
      return 'ok'
    } catch (e) {
      return e instanceof ImportError ? e.code : 'other'
    }
  }

  it('maps every failure to a user-facing code', () => {
    expect(code('not json')).toBe('format')
    expect(code('{"hello":1}')).toBe('format')
    // A real backup cut short in transfer is damaged, not "not a backup".
    expect(code(JSON.stringify(backup(), null, 2).slice(0, 120))).toBe('damaged')
    expect(code(JSON.stringify({ ...backup(), version: BACKUP_VERSION + 1 }))).toBe('version')
    expect(code(JSON.stringify({ ...backup(), data: { programs: [] } }))).toBe('damaged')
    expect(code(JSON.stringify(backup({ sets: [{ id: 1 } as never] })))).toBe('damaged')
    expect(code(JSON.stringify(backup({ programs: [null as never] })))).toBe('damaged')
    expect(code(JSON.stringify(backup({ exercisePrefs: 'x' as never })))).toBe('damaged')
  })

  it('rejects records that parse but would break the app, before anything is replaced', () => {
    const s1 = backup().data.sessions[0]
    const x1 = backup().data.sets[0]
    const { endedAt: _e, ...noEnd } = s1
    const { exercises: _x, ...noExercises } = s1
    expect(code(JSON.stringify(backup({ sessions: [noEnd as never] })))).toBe('damaged')
    expect(code(JSON.stringify(backup({ sessions: [noExercises as never] })))).toBe('damaged')
    expect(code(JSON.stringify(backup({ sessions: [{ ...s1, startedAt: 'monday' } as never] })))).toBe('damaged')
    expect(
      code(JSON.stringify(backup({ sessions: [{ ...s1, endedAt: null }, { ...s1, id: 's9', endedAt: null }] }))),
    ).toBe('damaged')
    expect(code(JSON.stringify(backup({ sets: [{ ...x1, weightKg: '80' } as never] })))).toBe('damaged')
    expect(code(JSON.stringify(backup({ sets: [{ ...x1, done: 1 } as never] })))).toBe('damaged')
    expect(code(JSON.stringify(backup({ programs: [{ id: 'p', name: 'X', workouts: [{ id: 'w' }] } as never] })))).toBe('damaged')
    expect(code(JSON.stringify(backup({ customExercises: [{ id: 'c1', name: 'Row' } as never] })))).toBe('damaged')
    expect(code(JSON.stringify(backup({ settings: [{ id: 'other' } as never] })))).toBe('damaged')
    expect(code(JSON.stringify(backup({ bodyweights: [{ id: 'b', day: '2026-12-01', kg: null } as never] })))).toBe('damaged')
  })

  it('accepts what the app itself exports', async () => {
    const d = new FormaDB(`backup-shape-${Math.random()}`)
    await importBackup(backup(), d)
    const text = JSON.stringify(await exportBackup(d))
    expect(code(text)).toBe('ok')
    d.close()
  })
})

describe('setsCsv', () => {
  it('writes the local calendar day and clock, not UTC', () => {
    const at = new Date(2026, 11, 2, 0, 30).getTime() // 00:30 local on 2 Dec
    const b = backup({
      sets: [{ ...backup().data.sets[0], completedAt: at }],
    })
    const [head, row] = setsCsv(b.data.sessions, b.data.sets, () => 'Bench press').split('\n')
    expect(head).toBe('date,time,workout,exercise,set,kind,weight_kg,reps,rpe,duration_sec')
    expect(row).toBe('2026-12-02,00:30,A,Bench press,1,normal,80,8,,')
  })

  it('leaves out unlogged sets and quotes or defuses risky text', () => {
    const b = backup()
    const csv = setsCsv(b.data.sessions, b.data.sets, () => '=HYPERLINK("x"), row')
    const lines = csv.split('\n')
    expect(lines).toHaveLength(2)
    expect(lines[1]).toContain(`"'=HYPERLINK(""x""), row"`)
  })
})

describe('exportSetsCsv', () => {
  const custom = (id: string, en: string, archived?: boolean): ExerciseDef => ({
    id,
    name: { he: `${en} (he)`, en, fr: en },
    equipment: 'machine',
    category: 'compound',
    group: 'shoulders',
    primary: ['front-delts'],
    secondary: [],
    logType: 'weight_reps',
    repRange: [8, 12],
    restSec: 90,
    incrementKg: 2.5,
    animation: null,
    custom: true,
    ...(archived ? { archived } : {}),
  })

  it('names custom exercises (archived ones too) from the database, not by their ids', async () => {
    // The bug: the export used a lookup captured before the custom exercises had loaded,
    // so every custom exercise came out as "custom-…".
    const d = new FormaDB('csv-names-test')
    const set = backup().data.sets[0]
    await importBackup(
      backup({
        customExercises: [custom('custom-zz1', 'My shoulder press'), custom('custom-old', 'Old machine row', true)],
        sets: [
          { ...set, id: 'a', exerciseId: 'custom-zz1', completedAt: 10 },
          { ...set, id: 'b', exerciseId: 'custom-old', completedAt: 20 },
          { ...set, id: 'c', exerciseId: 'barbell-bench-press', completedAt: 30 },
          { ...set, id: 'd', exerciseId: 'custom-deleted', completedAt: 40 },
        ],
      }),
      d,
    )
    const rows = (await exportSetsCsv((e) => e.name.en, d)).split('\n').slice(1)
    expect(rows.map((r) => r.split(',')[3])).toEqual(['My shoulder press', 'Old machine row', 'Barbell Bench Press', 'custom-deleted'])
    // The caller picks the language.
    const he = (await exportSetsCsv((e) => e.name.he, d)).split('\n')[1]
    expect(he.split(',')[3]).toBe('My shoulder press (he)')
    d.close()
  })
})

describe('summarizeBackup', () => {
  it('counts finished workouts and logged sets only', () => {
    expect(summarizeBackup(backup())).toEqual({ exportedAt: Date.UTC(2026, 11, 2, 9), sessions: 1, sets: 1, programs: 1, activities: 0 })
  })
  it('v3: counts finished activities; the review adds what replace-all removes here', async () => {
    const act = (id: string, endedAt: number | null) => ({ id, type: 'run', startedAt: 1, endedAt, durationSec: 600, source: 'manual' as const, createdAt: 1, updatedAt: 1 })
    const b = backup({ activities: [act('a1', 2), act('a2', 3), act('a3', null)] })
    expect(summarizeBackup(b).activities).toBe(2)
    const d = new FormaDB('review-import')
    await d.open()
    await d.activities.bulkAdd([act('a1', 2), act('here', 5)])
    const r = await reviewImport(b, d)
    expect(r.summary.activities).toBe(2)
    expect(r.impact).toMatchObject({ activitiesRemoved: 1, liveActivityRemoved: false })
    d.close()
  })
  it('counts sets of finished workouts only, as it counts the workouts', () => {
    const b = backup()
    b.data.sets.push({ ...b.data.sets[0], id: 'x3', sessionId: 's2', done: true, completedAt: 4 })
    expect(summarizeBackup(b)).toMatchObject({ sessions: 1, sets: 1 })
  })
})

describe('csvBlob', () => {
  it('prefixes a UTF-8 BOM for Excel', async () => {
    const b = csvBlob('a,b\n1,2')
    const buf = await new Promise<ArrayBuffer>((resolve) => {
      const r = new FileReader()
      r.onload = () => resolve(r.result as ArrayBuffer)
      r.readAsArrayBuffer(b)
    })
    const bytes = new Uint8Array(buf)
    expect([...bytes.slice(0, 3)]).toEqual([0xef, 0xbb, 0xbf])
    expect(b.type).toContain('text/csv')
  })

  it('csvFileText is the same file as text (BOM first), for the native save', () => {
    expect(csvFileText('a,b')).toBe('\uFEFFa,b')
    expect([...new TextEncoder().encode(csvFileText('a')).slice(0, 3)]).toEqual([0xef, 0xbb, 0xbf])
  })
})

describe('export → wipe → import round trip', () => {
  it('restores exactly what was exported', async () => {
    const d = new FormaDB('roundtrip-test')
    const b = backup({ settings: [{ id: 'app' } as never] })
    await importBackup(b, d)
    const exported = await exportBackup(d)
    await wipeAllData(d)
    expect(await d.sets.count()).toBe(0)
    expect(await d.programs.count()).toBe(0)
    await importBackup(parseBackupText(JSON.stringify(exported)).backup, d)
    expect(await d.sets.count()).toBe(2)
    expect(await d.sessions.count()).toBe(2)
    expect((await d.programs.get('p1'))?.name).toBe('A/B')
    d.close()
  })
})

describe('backups made before the rename to Spotter', () => {
  // A backup file saved by the app while it was still called Forma (v1: no exerciseMemos yet),
  // exactly as it sits on the phone: `forma-backup-2026-11-30.json`, `"format": "forma-backup"`.
  const OLD_FORMA_BACKUP = JSON.stringify({
    format: 'forma-backup',
    version: 1,
    exportedAt: Date.UTC(2026, 10, 30, 18),
    data: {
      programs: [{ id: 'p1', name: 'A/B', workouts: [], createdAt: 1, updatedAt: 1 }],
      sessions: [{ id: 's1', title: 'A', startedAt: 1, endedAt: 2, exercises: [] }],
      sets: [
        { id: 'x1', sessionId: 's1', sessionExerciseId: 'e1', exerciseId: 'bench', index: 0, kind: 'normal', weightKg: 80, reps: 8, done: true, completedAt: 2, createdAt: 1 },
      ],
      bodyweights: [],
      customExercises: [],
      settings: [],
      exercisePrefs: [{ exerciseId: 'face-pull', setup: [{ label: 'Pulley', value: '14' }], updatedAt: 5 }],
    },
  })

  it('still imports an old file named forma-backup-….json', async () => {
    // Import reads the text (readFileText → parseBackupText); the file name is never checked.
    const file = { name: 'forma-backup-2026-11-30.json', text: async () => OLD_FORMA_BACKUP } as unknown as File
    const parsed = parseBackupText(await readFileText(file))
    expect(parsed.droppedSets).toBe(0)
    const d = new FormaDB(`old-forma-backup-${Math.random()}`)
    await importBackup(parsed.backup, d)
    expect(await d.sets.count()).toBe(1)
    expect((await d.programs.get('p1'))?.name).toBe('A/B')
    expect((await d.exerciseMemos.get('face-pull'))?.items).toEqual([{ key: 'Pulley', value: '14' }])
    d.close()
  })

  it('a Forma (v1) backup gets the v2 migration on import: face pull -> cable reverse fly', async () => {
    const v1 = JSON.parse(OLD_FORMA_BACKUP)
    const slot = (id: string, exerciseId: string) => ({ id, exerciseId, sets: 4, repMin: 12, repMax: 20, restSec: 90 })
    v1.data.programs = [
      { id: 'my-ab', name: 'התוכנית שלי', createdAt: 1, updatedAt: 1, workouts: [{ id: 'A', name: 'A', exercises: [slot('a1', 'bench'), slot('a7', 'face-pull')] }] },
    ]
    const d = new FormaDB(`v1-reverse-fly-${Math.random()}`)
    await importBackup(parseBackupText(JSON.stringify(v1)).backup, d)
    const a = (await d.programs.get('my-ab'))!.workouts[0].exercises
    expect(a.map((e) => e.exerciseId)).toEqual(['bench', 'cable-reverse-fly'])
    expect(a[1]).toMatchObject({ id: 'a7', sets: 4, repMin: 12, repMax: 20, restSec: 90 })
    // A v2 backup (exerciseMemos present) keeps a face pull the lifter picked on purpose.
    await importBackup(parseBackupText(JSON.stringify({ ...v1, data: { ...v1.data, exerciseMemos: [] } })).backup, d)
    expect((await d.programs.get('my-ab'))!.workouts[0].exercises[1].exerciseId).toBe('face-pull')
    d.close()
  })

  it('new exports keep the format id, so an older build can still restore them', async () => {
    expect(BACKUP_FORMAT).toBe('forma-backup')
    const d = new FormaDB(`new-export-${Math.random()}`)
    await importBackup(JSON.parse(OLD_FORMA_BACKUP), d)
    expect((await exportBackup(d)).format).toBe('forma-backup')
    expect(backupFilename('backup', new Date(2026, 11, 9))).toBe('spotter-backup-2026-12-09.json')
    d.close()
  })
})

describe('the week-start setting in backups', () => {
  it('older backups follow the language unless Monday was picked; a day picked now survives a round trip', async () => {
    const d = new FormaDB(`week-start-${Math.random()}`)
    const weekStart = async (locale: 'he' | 'en') => weekStartFor(locale, (await getSettings(d)).weekStartsOn)
    // A fresh install: by language.
    expect(DEFAULT_SETTINGS.weekStartsOn).toBe(WEEK_START.byLanguage)
    expect(await weekStart('he')).toBe(0)
    expect(await weekStart('en')).toBe(1)
    // Before "by language" existed a backup held 0 (only ever the default) or 1 (Monday picked).
    await importBackup(backup({ settings: [{ ...DEFAULT_SETTINGS, locale: 'en', weekStartsOn: 0 }] }), d)
    expect(await weekStart('en')).toBe(1)
    expect(await weekStart('he')).toBe(0)
    await importBackup(backup({ settings: [{ ...DEFAULT_SETTINGS, weekStartsOn: 1 }] }), d)
    expect(await weekStart('he')).toBe(1)
    // A settings row from before the setting existed at all.
    await importBackup(backup({ settings: [{ id: 'app', locale: 'en' } as never] }), d)
    expect(await weekStart('en')).toBe(1)
    // Sunday picked: export → wipe → import keeps it, in English too.
    await updateSettings({ weekStartsOn: WEEK_START.sunday }, d)
    const file = JSON.stringify(await exportBackup(d))
    await wipeAllData(d)
    expect(await weekStart('en')).toBe(1)
    await importBackup(parseBackupText(file).backup, d)
    expect((await getSettings(d)).weekStartsOn).toBe(WEEK_START.sunday)
    expect(await weekStart('en')).toBe(0)
    expect(await weekStart('he')).toBe(0)
    d.close()
  })
})

describe('fill', () => {
  it('replaces slots with nodes and keeps text', () => {
    const out = fill('{a} sets · {b}', { a: 3, b: 'x' })
    expect(out).toHaveLength(5)
    expect(out[2]).toBe(' sets · ')
    expect(fill('{missing} ok', {})).toEqual(['', '{missing}', ' ok'])
  })
})

describe('displayAfterImport', () => {
  const device = { locale: 'he', units: 'kg', theme: 'dark', onboarded: true, barKg: 20, platesKg: [25, 20, 10, 5] } as const
  const lbBackup = { locale: 'en', units: 'lb', theme: 'light', barKg: 20.41, platesKg: [20.41, 15.88] } as const

  it('keeps the device language, units and theme, and its plates when the backup used the other unit', () => {
    const r = displayAfterImport({ ...device, platesKg: [...device.platesKg] }, { ...lbBackup, platesKg: [...lbBackup.platesKg] })
    expect(r.kept).toEqual(['locale', 'units', 'theme'])
    expect(r.patch).toEqual({ locale: 'he', units: 'kg', theme: 'dark', onboarded: true, barKg: 20, platesKg: [25, 20, 10, 5] })
  })

  it('takes the backup bar and plates when the unit is the same', () => {
    const r = displayAfterImport({ ...device, platesKg: [...device.platesKg] }, { units: 'kg', barKg: 15, platesKg: [20] })
    expect(r.patch.barKg).toBeUndefined()
    expect(r.patch.platesKg).toBeUndefined()
    expect(r.patch.units).toBe('kg')
  })

  it('v3: keeps the device distance and treadmill speed units (a pre-v3 device row lets the backup\'s stand)', () => {
    const r = displayAfterImport({ ...device, platesKg: [], distanceUnit: 'km', treadmillSpeedUnit: 'kmh' }, { ...lbBackup, platesKg: [], distanceUnit: 'mi', treadmillSpeedUnit: 'mph' })
    expect(r.kept).toEqual(['locale', 'units', 'theme', 'distanceUnit', 'treadmillSpeedUnit'])
    expect(r.patch).toMatchObject({ distanceUnit: 'km', treadmillSpeedUnit: 'kmh' })
    expect(displayAfterImport({ ...device, platesKg: [] }, { distanceUnit: 'mi' }).patch.distanceUnit).toBeUndefined()
  })

  it('takes language and theme from the backup on a fresh install', () => {
    const r = displayAfterImport({ ...device, onboarded: false, platesKg: [] }, { ...lbBackup, platesKg: [] })
    expect(r.kept).toEqual([])
    expect(r.patch).toEqual({ locale: 'en', theme: 'light', onboarded: true })
  })
})

describe('rest-alert mode in the backup', () => {
  const mode = () => useTimerPrefs.getState().alertMode
  const setMode = (m: 'standard' | 'alarm' | 'vibrate') => useTimerPrefs.getState().setAlertMode(m)

  it('is exported and restored after a reinstall (localStorage wiped)', async () => {
    const d = new FormaDB(`alert-mode-${Math.random()}`)
    setMode('alarm') // "ring even on silent"
    const file = JSON.stringify(await exportBackup(d))
    expect(JSON.parse(file).data.restAlertMode).toBe('alarm')
    expect(JSON.parse(file).format).toBe('forma-backup')
    setMode('standard') // fresh install
    await importBackup(parseBackupText(file).backup, d)
    expect(mode()).toBe('alarm')
    d.close()
  })

  it('is optional: an older backup without it still imports and keeps the device mode', async () => {
    const d = new FormaDB(`alert-mode-old-${Math.random()}`)
    setMode('vibrate')
    const old = backup()
    expect('restAlertMode' in old.data).toBe(false)
    await importBackup(parseBackupText(JSON.stringify(old)).backup, d)
    expect(await d.sets.count()).toBe(2)
    expect(mode()).toBe('vibrate')
    // A mode this build does not know (newer build) is ignored, not an error.
    await importBackup(parseBackupText(JSON.stringify(backup({ restAlertMode: 'loud' as never }))).backup, d)
    expect(mode()).toBe('vibrate')
    setMode('standard')
    d.close()
  })
})
