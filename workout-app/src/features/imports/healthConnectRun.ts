/**
 * v3 (b, phase 2a): one Health Connect import run (V3-SPEC §7.5 "Flow"):
 *  1. at most every 15 minutes on open and resume ("Import now" any time), only when the import is on,
 *     Health Connect is available and the exercise read is granted;
 *  2. with a changes token: every page of changes since it. Upserted Garmin sessions are read, deleted
 *     records are listed for "Remove here too?";
 *  3. with no token, or an expired one: a fresh token FIRST, then a time-range read from the last good
 *     run minus 2 days (30 days back on a first run), so nothing written in between is missed;
 *     `externalKey` dedupe makes the overlap harmless;
 *  4. each session's heart rate, calories and distance are read, mapped, and written by
 *     `applyCandidates`; queued records are decided again (`reconsiderQueue`);
 *  5. the cursor moves only when every step went through. A failed run keeps the old token and
 *     records the error for the settings screen.
 */
import { db, type FormaDB } from '@/core/db'
import { candidateFromHealthConnect, type ImportCandidate } from '@/core/importMap'
import { hcReadFrom, hcRunDue, IMPORT_HC_KEY, readCursor, type HcImportCursor } from '@/core/importCursor'
import { getSettings } from '@/core/repo'
import { getHealthConnect, toHealthConnectError, type HcSession, type HealthConnectApi } from '@/native/healthConnect'
import { applyCandidates, markRemoved, reconsiderQueue, type ApplyResult } from './apply'

/** Garmin Connect's package: the plugin filters by it; checked again here. */
export const GARMIN_ORIGIN = 'com.garmin.android.apps.connectmobile'

/** Safety caps for one run (pages of changes, pages of sessions). */
const MAX_PAGES = 50

export type HcRunSkip = 'disabled' | 'not-due' | 'unavailable' | 'no-permission' | 'busy'

export type HcRunOutcome =
  | { status: 'done'; result: ApplyResult; removed: number; sessions: number; fallback: boolean }
  | { status: 'skipped'; reason: HcRunSkip }
  | { status: 'failed'; code: string }

export interface HcRunOptions {
  /** "Import now": ignores the 15-minute spacing. */
  force?: boolean
  now?: number
  d?: FormaDB
  api?: HealthConnectApi
}

let running: Promise<HcRunOutcome> | null = null

async function writeCursor(d: FormaDB, patch: Partial<HcImportCursor>) {
  await d.transaction('rw', d.meta, async () => {
    const cur = readCursor((await d.meta.get(IMPORT_HC_KEY))?.value)
    await d.meta.put({ key: IMPORT_HC_KEY, value: { ...cur, ...patch }, updatedAt: Date.now() })
  })
}

/** Runs the import unless one is already running (then that run's outcome is returned). */
export function runHealthConnectImport(opts: HcRunOptions = {}): Promise<HcRunOutcome> {
  if (running) return opts.force ? running : Promise.resolve({ status: 'skipped', reason: 'busy' })
  running = run(opts).finally(() => {
    running = null
  })
  return running
}

async function run(opts: HcRunOptions): Promise<HcRunOutcome> {
  const d = opts.d ?? db
  const now = opts.now ?? Date.now()
  const api = opts.api ?? getHealthConnect()
  const settings = await getSettings(d)
  if (!settings.healthConnectImport.enabled) return { status: 'skipped', reason: 'disabled' }
  const cursor = readCursor((await d.meta.get(IMPORT_HC_KEY))?.value)
  if (!hcRunDue(cursor, now, opts.force)) return { status: 'skipped', reason: 'not-due' }

  let status
  try {
    status = await api.getStatus()
  } catch {
    return { status: 'skipped', reason: 'unavailable' }
  }
  if (status.sdk !== 'available') return { status: 'skipped', reason: 'unavailable' }
  if (!status.granted.includes('exercise')) {
    // No attempt stamp: once the read is allowed again (in Health Connect's settings), the next
    // return to the app imports at once instead of waiting out the 15 minutes.
    await writeCursor(d, { lastError: 'PERMISSION' })
    return { status: 'skipped', reason: 'no-permission' }
  }

  await writeCursor(d, { lastAttemptAt: now })
  try {
    const sessions = new Map<string, HcSession>()
    const deletions = new Set<string>()
    let token = cursor.changesToken
    let fallback = !token
    if (token) {
      for (let page = 0; page < MAX_PAGES; page++) {
        const ch = await api.getChanges({ token })
        if (ch.expired) {
          fallback = true
          break
        }
        for (const s of ch.upserts) sessions.set(s.id, s)
        for (const id of ch.deletions) deletions.add(id)
        if (ch.nextToken) token = ch.nextToken
        if (!ch.hasMore) break
      }
    }
    if (fallback) {
      // Token first: anything Garmin writes while the range is read arrives through it next time.
      token = (await api.getChangesToken()).token
      const start = hcReadFrom(cursor, now)
      let pageToken: string | undefined
      for (let page = 0; page < MAX_PAGES; page++) {
        const r = await api.readSessions({ start, end: now, ...(pageToken ? { pageToken } : {}) })
        for (const s of r.sessions) sessions.set(s.id, s)
        pageToken = r.pageToken
        if (!pageToken) break
      }
    }
    // A session deleted in the same batch is not imported.
    for (const id of deletions) sessions.delete(id)

    const candidates: ImportCandidate[] = []
    for (const s of [...sessions.values()].sort((a, b) => a.start - b.start)) {
      if (s.origin && s.origin !== GARMIN_ORIGIN) continue
      if (!(s.end > s.start)) continue
      const details = await api.readDetails({ start: s.start, end: s.end })
      candidates.push(candidateFromHealthConnect(s, details))
    }
    const result = await applyCandidates(candidates, { d, now, settings })
    const again = await reconsiderQueue({ d, now, settings })
    // After the upserts: a record Garmin wrote again under a new id has merged into its row by now,
    // so its old id's deletion only relinks that row (never "Removed in Garmin Connect").
    const removed = await markRemoved([...deletions], d, now)
    const total: ApplyResult = {
      added: [...result.added, ...again.added],
      merged: [...result.merged, ...again.merged],
      backfilled: [...result.backfilled, ...again.backfilled],
      queued: result.queued + again.queued,
      skipped: result.skipped + again.skipped,
    }
    await writeCursor(d, {
      changesToken: token,
      lastRunAt: now,
      lastAttemptAt: now,
      lastError: null,
      lastCounts: { added: total.added.length, merged: total.merged.length, queued: total.queued, backfilled: total.backfilled.length },
    })
    return { status: 'done', result: total, removed, sessions: candidates.length, fallback }
  } catch (e) {
    const code = toHealthConnectError(e).code
    await writeCursor(d, { lastAttemptAt: now, lastError: code })
    return { status: 'failed', code }
  }
}
