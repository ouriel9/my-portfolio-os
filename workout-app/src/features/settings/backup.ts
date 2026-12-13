/**
 * Backup / export helpers for the Settings data section: file names, parsing an
 * imported file into a typed error, a summary for the confirm dialog, file
 * hand-off (download, share, clipboard) and the "delete all data" wipe.
 * Pure parts are unit tested in backup.test.ts.
 */
import { db, type FormaDB } from '@/core/db'
import { dayKey } from '@/core/dates'
import { BackupError, checkBackup, importImpact, type Backup, type CheckedBackup, type ImportImpact } from '@/core/repo'
import type { ExerciseDef, Session, Settings, WorkoutSet } from '@/core/types'
import { getBuiltinExercise, unknownExercise } from '@/data/library'

/* ───────────────────────── Names & sizes ───────────────────────── */

/**
 * `spotter-backup-2026-12-02.json` / `spotter-sets-2026-12-02.csv` (local calendar day).
 * Backups saved before the rename are named `forma-backup-….json`; import reads the file's
 * `format` field, never its name, so they restore the same way (repo.ts `BACKUP_FORMAT`).
 */
export function backupFilename(kind: 'backup' | 'csv', date: Date | number = new Date()): string {
  return kind === 'backup' ? `spotter-backup-${dayKey(date)}.json` : `spotter-sets-${dayKey(date)}.csv`
}

/** Bytes → a short size for humans: 812 B → "1 KB", 1_234_567 → "1.2 MB". */
export function formatBytes(bytes: number): { value: number; unit: 'KB' | 'MB' | 'GB' } {
  if (bytes >= 1e9) return { value: Math.round(bytes / 1e8) / 10, unit: 'GB' }
  if (bytes >= 1e6) return { value: Math.round(bytes / 1e5) / 10, unit: 'MB' }
  return { value: Math.max(1, Math.round(bytes / 1e3)), unit: 'KB' }
}

/** CSV with a UTF-8 BOM so Excel opens Hebrew exercise names correctly. */
export function csvBlob(csv: string): Blob {
  return new Blob([csvFileText(csv)], { type: 'text/csv;charset=utf-8' })
}

/** The CSV file's exact text (BOM first), for savers that take text rather than a Blob. */
export const csvFileText = (csv: string) => '\uFEFF' + csv

export function jsonBlob(backup: Backup): Blob {
  return new Blob([JSON.stringify(backup)], { type: 'application/json' })
}

/* ───────────────────────── CSV ───────────────────────── */

const pad2 = (n: number) => String(n).padStart(2, '0')

/** Quote when needed; text that a spreadsheet would run as a formula gets a leading '. */
function csvCell(v: string, text = false) {
  const safe = text && /^[=+\-@\t\r]/.test(v) ? `'${v}` : v
  return /[",\n\r]/.test(safe) ? `"${safe.replace(/"/g, '""')}"` : safe
}

/**
 * Flat CSV of every logged set (kg). Date and time are the LOCAL calendar day and
 * clock, like everywhere else in the app: a set at 00:30 belongs to that day, not
 * to the previous one as a UTC timestamp would put it.
 */
export function setsCsv(sessions: Session[], sets: WorkoutSet[], nameOf: (exerciseId: string) => string): string {
  const byId = new Map(sessions.map((s) => [s.id, s]))
  const rows = [['date', 'time', 'workout', 'exercise', 'set', 'kind', 'weight_kg', 'reps', 'rpe', 'duration_sec'].join(',')]
  const done = sets.filter((s) => s.done).sort((a, b) => a.completedAt - b.completedAt || a.index - b.index)
  const n = (v: number | null | undefined) => (v == null ? '' : String(v))
  for (const s of done) {
    const at = new Date(s.completedAt)
    rows.push(
      [
        dayKey(at),
        `${pad2(at.getHours())}:${pad2(at.getMinutes())}`,
        csvCell(byId.get(s.sessionId)?.title ?? '', true),
        csvCell(nameOf(s.exerciseId), true),
        String(s.index + 1),
        s.kind,
        n(s.weightKg),
        n(s.reps),
        n(s.rpe),
        n(s.durationSec),
      ].join(','),
    )
  }
  return rows.join('\n')
}

/**
 * The CSV of everything in `d`. Exercise names come from the custom exercises read in the
 * same transaction as the sets (archived ones too), then the library: a lookup taken from a
 * live query at render time has no custom exercises yet when the export starts, which wrote
 * them as their ids ("custom-a8Kd…").
 */
export async function exportSetsCsv(nameOf: (exercise: ExerciseDef) => string, d: FormaDB = db): Promise<string> {
  const [sessions, sets, custom] = await d.transaction('r', [d.sessions, d.sets, d.customExercises], () =>
    Promise.all([d.sessions.toArray(), d.sets.toArray(), d.customExercises.toArray()]),
  )
  const customById = new Map(custom.map((e) => [e.id, e]))
  return setsCsv(sessions, sets, (id) => nameOf(customById.get(id) ?? getBuiltinExercise(id) ?? unknownExercise(id)))
}

/* ───────────────────────── Import ───────────────────────── */

export type ImportErrorCode = 'format' | 'version' | 'damaged' | 'read'

export class ImportError extends Error {
  constructor(public code: ImportErrorCode) {
    super(code)
  }
}

/**
 * Parse the text of a chosen file into the backup as it will be imported, plus how many
 * sets it leaves out (sets of a workout that is not in the file; the confirm dialog says so).
 * Throws ImportError with a code the UI maps to copy.
 */
export function parseBackupText(text: string): CheckedBackup {
  let raw: unknown
  try {
    raw = JSON.parse(text.replace(/^﻿/, ''))
  } catch {
    // A backup cut short in transfer still starts like one: say it is damaged, not "not a backup".
    const head = text.replace(/^\uFEFF/, '').trimStart()
    throw new ImportError(head.startsWith('{') && /"format"\s*:\s*"forma-backup"/.test(head.slice(0, 200)) ? 'damaged' : 'format')
  }
  try {
    // Envelope + every record's fields (core/backupShape): one check, shared with importBackup.
    return checkBackup(raw)
  } catch (e) {
    if (e instanceof BackupError) throw new ImportError(e.message === 'format' ? 'format' : e.message === 'version' ? 'version' : 'damaged')
    throw new ImportError('damaged')
  }
}

export interface BackupSummary {
  exportedAt: number
  sessions: number
  sets: number
  programs: number
  /** v3: finished activities in the file (0 for a file made before v3). */
  activities: number
}

/** What the confirm dialog tells the user they are about to restore. */
export function summarizeBackup(b: Backup): BackupSummary {
  // Both counts cover finished workouts only, as History does: a workout in progress is in the
  // file, but its sets are not counted against a workout count that leaves it out.
  const finished = new Set(b.data.sessions.filter((s) => s.endedAt != null).map((s) => s.id))
  return {
    exportedAt: b.exportedAt,
    sessions: finished.size,
    sets: b.data.sets.filter((s) => s.done && finished.has(s.sessionId)).length,
    programs: b.data.programs.filter((p) => !p.archived).length,
    activities: (b.data.activities ?? []).filter((a) => a.endedAt != null).length,
  }
}

/**
 * The restore confirmation (V3-SPEC §10.1 row 16): what the file holds, and what replace-all
 * removes from this phone ("12 activities on this phone are not in this backup and will be
 * removed."). Read-only.
 */
export async function reviewImport(b: Backup, d: FormaDB = db): Promise<{ summary: BackupSummary; impact: ImportImpact }> {
  return { summary: summarizeBackup(b), impact: await importImpact(b, d) }
}

/** Settings that describe how THIS device shows things, not the training data (v3: distance and treadmill speed units too). */
export type DisplayKey = 'locale' | 'units' | 'theme' | 'distanceUnit' | 'treadmillSpeedUnit'

const DISPLAY_KEYS: readonly DisplayKey[] = ['locale', 'units', 'theme', 'distanceUnit', 'treadmillSpeedUnit']

export interface DisplayAfterImport {
  /** Applied on top of the imported settings. */
  patch: Partial<Omit<Settings, 'id'>>
  /** What the device keeps from before (empty on a fresh install). */
  kept: DisplayKey[]
}

/**
 * A restore brings back data, not how this phone shows it: a set-up device keeps
 * its language, units, theme and (v3) distance and treadmill speed units (a backup made in lb
 * must not silently turn a kg phone into lb, nor one in miles a km phone into miles). Its bar and plates stay too when the backup was in the other
 * unit ("45 lb" stored as 20.41 kg makes no sense on a kg device). A fresh install
 * (not onboarded yet) takes everything from the backup.
 */
export function displayAfterImport(
  device: Pick<Settings, 'locale' | 'units' | 'theme' | 'onboarded' | 'barKg' | 'platesKg'> & Partial<Pick<Settings, 'distanceUnit' | 'treadmillSpeedUnit'>>,
  backup: Partial<Settings> | undefined,
): DisplayAfterImport {
  if (!device.onboarded) {
    return { patch: { locale: backup?.locale ?? device.locale, theme: backup?.theme ?? device.theme, onboarded: true }, kept: [] }
  }
  const patch: Partial<Omit<Settings, 'id'>> = {
    locale: device.locale,
    units: device.units,
    theme: device.theme,
    onboarded: true,
  }
  const kept: DisplayKey[] = ['locale', 'units', 'theme']
  // A device row from before v3 may lack the distance units: then the backup's (or the default) stand.
  if (device.distanceUnit != null) {
    patch.distanceUnit = device.distanceUnit
    kept.push('distanceUnit')
  }
  if (device.treadmillSpeedUnit != null) {
    patch.treadmillSpeedUnit = device.treadmillSpeedUnit
    kept.push('treadmillSpeedUnit')
  }
  if (backup?.units != null && backup.units !== device.units) {
    patch.barKg = device.barKg
    patch.platesKg = device.platesKg
  }
  return { patch, kept: DISPLAY_KEYS.filter((k) => kept.includes(k)) }
}

export async function readFileText(file: File): Promise<string> {
  try {
    return await file.text()
  } catch {
    throw new ImportError('read')
  }
}

/* ───────────────────────── Hand-off ───────────────────────── */

/**
 * Blob + anchor download, for browsers. The Android app's WebView drops these clicks
 * (no DownloadListener): it saves through the system save screen instead
 * (saveFileNatively, src/native/backupFile.ts).
 */
export function saveBlob(blob: Blob, filename: string) {
  const url = URL.createObjectURL(blob)
  const a = document.createElement('a')
  a.href = url
  a.download = filename
  a.rel = 'noopener'
  a.style.display = 'none'
  document.body.appendChild(a)
  a.click()
  a.remove()
  setTimeout(() => URL.revokeObjectURL(url), 60_000)
}

export function canShareFile(file: File): boolean {
  try {
    return typeof navigator.share === 'function' && !!navigator.canShare?.({ files: [file] })
  } catch {
    return false
  }
}

export async function shareFile(file: File, title: string) {
  await navigator.share({ files: [file], title })
}

export async function copyText(text: string) {
  if (navigator.clipboard?.writeText) {
    await navigator.clipboard.writeText(text)
    return
  }
  // Older WebViews: a hidden textarea + execCommand.
  const ta = document.createElement('textarea')
  ta.value = text
  ta.setAttribute('readonly', '')
  ta.style.position = 'fixed'
  ta.style.opacity = '0'
  document.body.appendChild(ta)
  ta.select()
  const ok = document.execCommand('copy')
  ta.remove()
  if (!ok) throw new Error('copy')
}

/* ───────────────────────── Storage ───────────────────────── */

export interface StorageStatus {
  persisted: boolean | null
  usage: number | null
  canPersist: boolean
}

export async function readStorageStatus(): Promise<StorageStatus> {
  const s = typeof navigator !== 'undefined' ? navigator.storage : undefined
  const [persisted, estimate] = await Promise.all([
    s?.persisted?.().catch(() => null) ?? Promise.resolve(null),
    s?.estimate?.().catch(() => null) ?? Promise.resolve(null),
  ])
  return { persisted, usage: estimate?.usage ?? null, canPersist: typeof s?.persist === 'function' }
}

export async function requestPersist(): Promise<boolean> {
  try {
    return (await navigator.storage?.persist?.()) ?? false
  } catch {
    return false
  }
}

/* ───────────────────────── Wipe ───────────────────────── */

/**
 * "Delete all data": clears every table in one transaction (programs, sessions,
 * sets, bodyweights, custom exercises, prefs, settings). The language stays in
 * localStorage so onboarding opens in the language the user was using.
 */
export async function wipeAllData(d: FormaDB = db) {
  await d.transaction('rw', d.tables, async () => {
    await Promise.all(d.tables.map((t) => t.clear()))
  })
  try {
    localStorage.removeItem('forma.tools.v1')
  } catch {
    /* ignore */
  }
}
