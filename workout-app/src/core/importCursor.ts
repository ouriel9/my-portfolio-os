/**
 * v3 (b, phase 2a): the Health Connect import cursor, meta row `import.hc` (device state, never
 * backed up; V3-SPEC §4.1, §4.4, §7.5), and the pure rules of a run: when to read, from where, and
 * what the cursor becomes. The run itself is `src/features/imports/healthConnectRun.ts`.
 */
import type { Activity } from './types'

export const IMPORT_HC_KEY = 'import.hc'

/**
 * The import cursor. `dismissed` holds the dedupe keys the lifter dismissed in review (`hc:<id>`, or
 * a `fit:` key); a bare Health Connect record id (an early row) reads as `hc:<id>`.
 */
export interface HcImportCursor {
  changesToken: string | null
  /** The last run that finished (its token and reads all went through). */
  lastRunAt: number | null
  dismissed: string[]
  /** The last attempt, finished or not (the 15-minute spacing counts from here). */
  lastAttemptAt?: number | null
  /** Why the last attempt failed (a HealthConnectError code), or null after a good run. */
  lastError?: string | null
  /** What the last good run added, merged or queued (the settings status line). */
  lastCounts?: { added: number; merged: number; queued: number; backfilled: number } | null
}

/** How far back the import re-reads after a restore or an expired token. */
export const HC_REREAD_MS = 2 * 24 * 60 * 60_000

/** True for an activity that came from Health Connect (also after an HC + FIT merge, §7.5). */
export const isHealthConnectActivity = (a: Pick<Activity, 'source' | 'externalKey' | 'importKeys'>) =>
  a.source === 'health-connect' ||
  !!a.externalKey?.startsWith('hc:') ||
  !!a.importKeys?.some((k) => typeof k === 'string' && k.startsWith('hc:'))

/**
 * The cursor after a backup restore (§4.4). The changes token is cleared, and `lastRunAt` becomes
 * the newest start of a Health Connect activity in the file minus 2 days (null when the file holds
 * none), so the next import re-reads by time range from there and `externalKey` dedupe skips what
 * the file already holds. Without this, Garmin activities newer than the backup would never be
 * imported again, because the token is past them. `dismissed` stays (it is this device's review).
 * Returns null when there is nothing to keep or set (no row is written then).
 */
export function cursorAfterRestore(
  current: Partial<HcImportCursor> | undefined,
  fileActivities: ReadonlyArray<Pick<Activity, 'startedAt' | 'source' | 'externalKey' | 'importKeys'>>,
): HcImportCursor | null {
  let newest: number | null = null
  for (const a of fileActivities) if (isHealthConnectActivity(a) && (newest == null || a.startedAt > newest)) newest = a.startedAt
  const dismissed = Array.isArray(current?.dismissed) ? current.dismissed.filter((x): x is string => typeof x === 'string') : []
  if (newest == null && !current) return null
  return { changesToken: null, lastRunAt: newest == null ? null : newest - HC_REREAD_MS, dismissed }
}

/* ───────────────────────── Run rules ───────────────────────── */

/** Runs on open and resume are at least this far apart (§7.5); "Import now" ignores it. */
export const HC_MIN_INTERVAL_MS = 15 * 60_000
/** A first run (or one with no cursor) reads this far back; Health Connect itself keeps 30 days readable without the history permission. */
export const HC_FIRST_READ_MS = 30 * 24 * 60 * 60_000
/** Dismissed keys kept at most (oldest dropped first). */
export const MAX_DISMISSED = 500

/** A stored row with every field checked. */
export function readCursor(raw: unknown): HcImportCursor {
  const r = (raw && typeof raw === 'object' ? raw : {}) as Partial<Record<keyof HcImportCursor, unknown>>
  const num = (v: unknown) => (typeof v === 'number' && Number.isFinite(v) ? v : null)
  const dismissed = Array.isArray(r.dismissed) ? r.dismissed.filter((x): x is string => typeof x === 'string' && x !== '').map(dismissedKey) : []
  const counts = r.lastCounts && typeof r.lastCounts === 'object' ? (r.lastCounts as HcImportCursor['lastCounts']) : null
  return {
    changesToken: typeof r.changesToken === 'string' && r.changesToken ? r.changesToken : null,
    lastRunAt: num(r.lastRunAt),
    dismissed: [...new Set(dismissed)],
    lastAttemptAt: num(r.lastAttemptAt),
    lastError: typeof r.lastError === 'string' ? r.lastError : null,
    lastCounts: counts,
  }
}

/** A dismissed entry as a dedupe key: a bare record id is a Health Connect one. */
export const dismissedKey = (k: string) => (k.includes(':') ? k : `hc:${k}`)

/** True when an automatic run may start now (manual runs always may). */
export function hcRunDue(cursor: HcImportCursor, now: number, force = false): boolean {
  if (force) return true
  const last = cursor.lastAttemptAt ?? cursor.lastRunAt
  return last == null || now - last >= HC_MIN_INTERVAL_MS || now < last
}

/**
 * Where a time-range read starts: the last good run minus 2 days (an expired token, a restore), or
 * 30 days back on a first run. Never in the future.
 */
export function hcReadFrom(cursor: Pick<HcImportCursor, 'lastRunAt'>, now: number): number {
  const from = cursor.lastRunAt != null ? cursor.lastRunAt - HC_REREAD_MS : now - HC_FIRST_READ_MS
  return Math.min(from, now - HC_REREAD_MS)
}

/** The cursor with more dismissed keys (deduplicated, capped). */
export function withDismissed(cursor: HcImportCursor, keys: readonly string[]): HcImportCursor {
  const all = [...new Set([...cursor.dismissed, ...keys.map(dismissedKey)])]
  return { ...cursor, dismissed: all.slice(Math.max(0, all.length - MAX_DISMISSED)) }
}

/** The cursor without these dismissed keys (the undo of a deleted watch match takes its keys back). */
export function withoutDismissed(cursor: HcImportCursor, keys: readonly string[]): HcImportCursor {
  const gone = new Set(keys.map(dismissedKey))
  return { ...cursor, dismissed: cursor.dismissed.filter((k) => !gone.has(k)) }
}
