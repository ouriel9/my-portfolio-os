/**
 * Tennis kept on Spotter's watch app: the watch's match summaries into the log (tennis-on-the-watch
 * design §5.6). Runs on app start, on resume and on the plugin's 'tennis' event (`TennisWatchSync`).
 * For each summary native holds, in this order:
 *  1. the lifter deleted the match (`watch:<mid>` dismissed) → acknowledged and dropped;
 *  2–6. placed in the log (`placeWatchMatch`: the match's row, a newer revision, a merge into the
 *     imported records of the match, or a new activity with id = mid);
 * then acknowledged (native deletes it and keeps a tombstone) and the match's live heart rate is
 * drained. Queued import records of the match then join it (`reconsiderQueue` → rule 2w).
 * A summary native stored as malformed, one that fails `parseSummary`, or one whose id or revision is
 * not the one native lists, stays for diagnostics and is never acknowledged; a live score
 * (`st: "live"`, later work) is ignored. A summary that cannot be written is left for the next pass.
 * Native deletes a file on `ackTennisMatch` only while its revision is ≤ the acknowledged one.
 */
import { db, type FormaDB } from '@/core/db'
import { IMPORT_HC_KEY, readCursor } from '@/core/importCursor'
import { inDismissedSpans, matchSpans, parseSummary, tennisFromSummary, watchKey, type TennisSummary } from '@/core/tennisScore'
import type { ID } from '@/core/types'
import { drainWatchMetrics } from '@/features/focus/watchSync'
import { inImportTurn, reconsiderQueue } from '@/features/imports/apply'
import { getTennisWatch, type TennisWatchBridge } from '@/native/tennisWatch'
import { matchFromSummary, placeWatchMatch, type PlaceOutcome } from './tennisWatchMatch'

export type UpsertOutcome = PlaceOutcome | { action: 'dismissed'; id: null; absorbed: [] }

/** Steps 1–6 for one summary (call it inside the import turn). */
export async function upsertTennisSummary(s: TennisSummary, d: FormaDB = db, now = Date.now()): Promise<UpsertOutcome> {
  const cursor = readCursor((await d.meta.get(IMPORT_HC_KEY))?.value)
  // Deleted: the match itself, or the imported record of it that waited for this score (by its parts:
  // the hours between a part and one continued after a restore are not the match).
  if (cursor.dismissed.includes(watchKey(s.mid)) || inDismissedSpans(cursor.dismissed, matchSpans(s, s.a * 1000, s.b * 1000))) return { action: 'dismissed', id: null, absorbed: [] }
  return placeWatchMatch(matchFromSummary(s, tennisFromSummary(s)), d, now)
}

export interface TennisSyncResult {
  created: ID[]
  updated: ID[]
  merged: ID[]
  /** Rows that already held the revision. */
  same: ID[]
  /** Summaries of deleted matches (acknowledged, not stored). */
  dropped: string[]
  /** Summaries that could not be read (kept by native for diagnostics). */
  bad: string[]
}

export interface TennisSyncOptions {
  bridge?: TennisWatchBridge
  d?: FormaDB
  now?: number
  /** The heart-rate drain of a match id (default: the watch metrics drain). */
  drain?: (mid: string) => Promise<unknown>
  /** Queued import records decided again (default: `reconsiderQueue`). */
  reconsider?: () => Promise<unknown>
}

/** One pass over what native holds. Never throws for one bad summary. */
export async function syncTennisWatch(opts: TennisSyncOptions = {}): Promise<TennisSyncResult> {
  const out: TennisSyncResult = { created: [], updated: [], merged: [], same: [], dropped: [], bad: [] }
  const bridge = opts.bridge ?? getTennisWatch()
  if (!bridge.available) return out
  const d = opts.d ?? db
  const drain = opts.drain ?? ((mid: string) => drainWatchMetrics(mid, { d }))
  for (const m of await bridge.list()) {
    const s = m.bad ? null : parseSummary(m.json)
    // Native lists the file under the summary's own id and revision; one that disagrees is not acknowledged
    // (a tombstone for the wrong revision would swallow the real one when the watch resends it).
    if (!s || s.mid !== m.mid || s.v !== m.v) {
      out.bad.push(m.mid)
      continue
    }
    if (s.st === 'live') continue
    const now = opts.now ?? Date.now()
    let r: UpsertOutcome
    try {
      r = await inImportTurn(() => upsertTennisSummary(s, d, now))
    } catch {
      // Not stored, so not acknowledged: the next pass tries it again, and the other summaries go on.
      continue
    }
    if (r.action === 'dismissed') out.dropped.push(s.mid)
    else out[r.action === 'created' ? 'created' : r.action === 'updated' ? 'updated' : r.action === 'merged' ? 'merged' : 'same'].push(r.id)
    await bridge.ack(m.mid, m.v)
    if (r.action !== 'dismissed') await drain(s.mid).catch(() => undefined)
  }
  if (out.created.length || out.updated.length || out.merged.length) await (opts.reconsider ?? (() => reconsiderQueue({ d })))().catch(() => undefined)
  return out
}

/**
 * One sync at a time: a request while one runs queues exactly one more (a 'tennis' event during the
 * start-up pass, say).
 */
export function createTennisWatchSyncer(run: () => Promise<unknown> = () => syncTennisWatch()) {
  let running: Promise<void> | null = null
  let again = false
  const go = (): Promise<void> => {
    if (running) {
      again = true
      return running
    }
    running = (async () => {
      try {
        await run()
      } catch {
        /* the next event or resume tries again */
      }
      running = null
      if (again) {
        again = false
        await go()
      }
    })()
    return running
  }
  return { sync: go }
}
