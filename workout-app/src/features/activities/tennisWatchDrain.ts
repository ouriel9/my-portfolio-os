/**
 * Tennis on the watch: the watch's live heart rate of a match, from the native file into Dexie
 * (tennis-on-the-watch design §5.6 "HR drain"). The watch streams a match's heart rate under its match
 * id (`tw…`), as it does a workout's under the session id; `drainWatchMetrics` (focus/watchSync.ts)
 * hands over every id that is not a session's, and the owner is resolved here:
 *  - an activity with that id, or one holding the key `watch:<id>` (a match merged into an import):
 *    the lines become its watch segments (owner 'activity', segment g) and its device summary, then
 *    they are acknowledged;
 *  - a match id with no activity yet: the lines stay, unacknowledged, because the summary may come
 *    later; after 3 days they are dropped;
 *  - anything else: dropped (the caller acknowledges), as before.
 */
import type { FormaDB } from '@/core/db'
import { getHeartRate } from '@/core/heartRateStore'
import { isWatchTennisSid, watchKey } from '@/core/tennisScore'
import type { Activity } from '@/core/types'
import { applyWatchRead } from '@/features/focus/watchSync'
import type { WatchMetricsBridge, WatchMetricsRead } from '@/native/watchMetrics'

/** How long the lines of a match id with no activity wait for its summary. */
export const WATCH_MATCH_WAIT_MS = 3 * 24 * 3600_000

/** The activity a watch id stands for: its own id, or the `watch:<id>` key of a merged match. */
export async function watchOwner(sid: string, d: FormaDB): Promise<Activity | undefined> {
  const own = await d.activities.get(sid)
  if (own) return own
  if (!isWatchTennisSid(sid)) return undefined
  const key = watchKey(sid)
  return d.activities.filter((a) => !!a.importKeys?.includes(key)).first()
}

/**
 * Drains a read whose id is no session's. Returns the lines stored (acknowledged), 0 when the lines wait
 * for their match's summary (not acknowledged), or undefined when they belong to nothing (the caller
 * acknowledges and drops them).
 */
export async function drainWatchActivity(sid: string, read: WatchMetricsRead, opts: { bridge: WatchMetricsBridge; d: FormaDB; now: number }): Promise<number | undefined> {
  const { bridge, d, now } = opts
  const owner = await watchOwner(sid, d)
  if (owner) {
    await d.transaction('rw', [d.activities, d.heartRate], async () => {
      const a = (await d.activities.get(owner.id)) ?? owner
      const stored = await getHeartRate(a.id, d)
      const out = applyWatchRead(read, stored, a.metrics)
      if (out.series.length) await d.heartRate.bulkPut(out.series.map((s) => ({ ...s, ownerId: a.id, owner: 'activity' as const, updatedAt: now })))
      if (out.metrics) {
        // Garmin's kcal of the whole match (the summary) is never lowered by the kcal of the lines
        // that reached the phone (the stream may have missed a part).
        const kept = a.metrics?.kcalTotal
        const metrics = kept != null && (out.metrics.kcalTotal == null || out.metrics.kcalTotal < kept) ? { ...out.metrics, kcalTotal: kept } : out.metrics
        await d.activities.update(a.id, { metrics, updatedAt: now })
      }
    })
    await bridge.ack(sid, read.upTo)
    return read.lines.length
  }
  if (isWatchTennisSid(sid)) {
    const newest = read.lines.reduce((m, l) => Math.max(m, l.at), 0)
    if (now - newest < WATCH_MATCH_WAIT_MS) return 0
  }
  return undefined
}

/** Watch matches whose heart rate may still arrive: those started in the last 3 days (their match ids, newest first). */
export async function recentWatchTennis(d: FormaDB, now = Date.now()): Promise<string[]> {
  const rows = await d.activities.where('startedAt').above(now - WATCH_MATCH_WAIT_MS).toArray()
  return rows
    .filter((a) => !!a.tennis?.watch?.mid)
    .sort((a, b) => b.startedAt - a.startedAt)
    .slice(0, 6)
    .map((a) => a.tennis!.watch!.mid)
}
