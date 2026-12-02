/**
 * Backup / export helpers for the Settings data section: file names, parsing an
 * imported file into a typed error, a summary for the confirm dialog, file
 * hand-off (download, share, clipboard) and the "delete all data" wipe.
 * Pure parts are unit tested in backup.test.ts.
 */
import { db, type FormaDB } from '@/core/db'
import { dayKey } from '@/core/dates'
import { BackupError, validateBackup, type Backup } from '@/core/repo'
import type { Session, WorkoutSet } from '@/core/types'

/* ───────────────────────── Names & sizes ───────────────────────── */

/** `forma-backup-2026-12-02.json` / `forma-sets-2026-12-02.csv` (local calendar day). */
export function backupFilename(kind: 'backup' | 'csv', date: Date | number = new Date()): string {
  return kind === 'backup' ? `forma-backup-${dayKey(date)}.json` : `forma-sets-${dayKey(date)}.csv`
}

/** Bytes → a short size for humans: 812 B → "1 KB", 1_234_567 → "1.2 MB". */
export function formatBytes(bytes: number): { value: number; unit: 'KB' | 'MB' | 'GB' } {
  if (bytes >= 1e9) return { value: Math.round(bytes / 1e8) / 10, unit: 'GB' }
  if (bytes >= 1e6) return { value: Math.round(bytes / 1e5) / 10, unit: 'MB' }
  return { value: Math.max(1, Math.round(bytes / 1e3)), unit: 'KB' }
}

/** CSV with a UTF-8 BOM so Excel opens Hebrew exercise names correctly. */
export function csvBlob(csv: string): Blob {
  return new Blob(['﻿', csv], { type: 'text/csv;charset=utf-8' })
}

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

export async function exportSetsCsv(nameOf: (exerciseId: string) => string, d: FormaDB = db): Promise<string> {
  const [sessions, sets] = await Promise.all([d.sessions.toArray(), d.sets.toArray()])
  return setsCsv(sessions, sets, nameOf)
}

/* ───────────────────────── Import ───────────────────────── */

export type ImportErrorCode = 'format' | 'version' | 'damaged' | 'read'

export class ImportError extends Error {
  constructor(public code: ImportErrorCode) {
    super(code)
  }
}

/** Parse the text of a chosen file. Throws ImportError with a code the UI maps to copy. */
export function parseBackupText(text: string): Backup {
  let raw: unknown
  try {
    raw = JSON.parse(text.replace(/^﻿/, ''))
  } catch {
    throw new ImportError('format')
  }
  try {
    const b = validateBackup(raw)
    if (!backupShapeOk(b.data)) throw new BackupError('shape')
    return b
  } catch (e) {
    if (e instanceof BackupError) throw new ImportError(e.message === 'format' ? 'format' : e.message === 'version' ? 'version' : 'damaged')
    throw new ImportError('damaged')
  }
}

/* Field checks. Import replaces everything, so a file that parses but would crash
   the screens (a session without endedAt counts as the active workout; one without
   exercises breaks every list) is rejected before anything is touched. */
type Rec = Record<string, unknown>
const isRec = (v: unknown): v is Rec => !!v && typeof v === 'object' && !Array.isArray(v)
const str = (v: unknown) => typeof v === 'string'
const num = (v: unknown) => typeof v === 'number' && Number.isFinite(v)
const numOrNull = (v: unknown) => v === null || num(v)
const optNumOrNull = (v: unknown) => v === undefined || numOrNull(v)
const arrOf = (v: unknown, ok: (r: Rec) => boolean) => Array.isArray(v) && v.every((r) => isRec(r) && ok(r))
const withId = (ok: (r: Rec) => boolean) => (r: Rec) => str(r.id) && ok(r)

const programOk = withId(
  (p) =>
    str(p.name) &&
    arrOf(p.workouts, (w) => str(w.id) && str(w.name) && arrOf(w.exercises, (e) => str(e.id) && str(e.exerciseId) && num(e.sets))),
)
const sessionOk = withId(
  (s) =>
    str(s.title) &&
    num(s.startedAt) &&
    'endedAt' in s &&
    numOrNull(s.endedAt) &&
    arrOf(s.exercises, (e) => str(e.id) && str(e.exerciseId)),
)
const setOk = withId(
  (s) =>
    str(s.sessionId) &&
    str(s.sessionExerciseId) &&
    str(s.exerciseId) &&
    str(s.kind) &&
    num(s.index) &&
    typeof s.done === 'boolean' &&
    num(s.completedAt) &&
    optNumOrNull(s.weightKg) &&
    optNumOrNull(s.reps) &&
    optNumOrNull(s.durationSec),
)
const bodyweightOk = withId((b) => str(b.day) && num(b.kg))
const exerciseOk = withId(
  (e) =>
    isRec(e.name) &&
    str(e.name.he) &&
    str(e.name.en) &&
    str(e.group) &&
    str(e.logType) &&
    Array.isArray(e.primary) &&
    Array.isArray(e.secondary) &&
    Array.isArray(e.repRange),
)
const settingsOk = (s: Rec) => s.id === 'app'
const prefsOk = (p: Rec) => str(p.exerciseId)

/** True when every record has the fields the app reads without a fallback. */
export function backupShapeOk(d: Backup['data']): boolean {
  return (
    arrOf(d.programs, programOk) &&
    arrOf(d.sessions, sessionOk) &&
    d.sessions.filter((s) => s.endedAt === null).length <= 1 &&
    arrOf(d.sets, setOk) &&
    arrOf(d.bodyweights, bodyweightOk) &&
    arrOf(d.customExercises, exerciseOk) &&
    arrOf(d.settings, settingsOk) &&
    (d.exercisePrefs == null || arrOf(d.exercisePrefs, prefsOk))
  )
}

export interface BackupSummary {
  exportedAt: number
  sessions: number
  sets: number
  programs: number
}

/** What the confirm dialog tells the user they are about to restore. */
export function summarizeBackup(b: Backup): BackupSummary {
  return {
    exportedAt: b.exportedAt,
    sessions: b.data.sessions.filter((s) => s.endedAt != null).length,
    sets: b.data.sets.filter((s) => s.done).length,
    programs: b.data.programs.filter((p) => !p.archived).length,
  }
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
 * Blob + anchor download. Works in browsers and in recent Android WebViews
 * (Capacitor); Share and Copy are offered next to it as fallbacks.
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
