/**
 * Backup / export helpers for the Settings data section: file names, parsing an
 * imported file into a typed error, a summary for the confirm dialog, file
 * hand-off (download, share, clipboard) and the "delete all data" wipe.
 * Pure parts are unit tested in backup.test.ts.
 */
import { db, type FormaDB } from '@/core/db'
import { dayKey } from '@/core/dates'
import { BackupError, validateBackup, type Backup } from '@/core/repo'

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
    // Deeper shape checks than core's: every record table must hold objects with ids.
    const d = b.data
    const tables = [d.programs, d.sessions, d.sets, d.bodyweights, d.customExercises, d.settings] as unknown[][]
    if (tables.some((t) => t.some((r) => !r || typeof r !== 'object' || typeof (r as { id?: unknown }).id !== 'string')))
      throw new BackupError('shape')
    if (d.exercisePrefs != null && !Array.isArray(d.exercisePrefs)) throw new BackupError('shape')
    return b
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
