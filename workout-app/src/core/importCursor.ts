/**
 * v3 (b, phase 2a): the Health Connect import cursor, meta row `import.hc` (device state, never
 * backed up; V3-SPEC §4.1, §4.4, §7.5). Phase 1 defines the row and the backup-restore rule only;
 * the import itself is phase 2a.
 */
import type { Activity } from './types'

export const IMPORT_HC_KEY = 'import.hc'

/** The import cursor. `dismissed` holds Health Connect record ids the lifter dismissed in review. */
export interface HcImportCursor {
  changesToken: string | null
  lastRunAt: number | null
  dismissed: string[]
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
