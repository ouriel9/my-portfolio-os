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
import { hasKey } from '@/core/importDedupe'
import { isWatchTennisSid, watchKey } from '@/core/tennisScore'
import type { Activity, SessionMetrics } from '@/core/types'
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
  return d.activities.filter((a) => hasKey(a, key)).first()
}

/**
 * The device summary after a drain: Garmin's numbers for the whole match (the summary's kcal, HR
 * average and maximum, or the FIT file's or the import's) stay, because the lines that reached the
 * phone may cover only part of the match; the lines fill them where the row has none. The import's
 * `modifiedAt` stays too (rule 1 tells a changed Health Connect record by it).
 */
export function drainedMetrics(drained: SessionMetrics, current: SessionMetrics | undefined): SessionMetrics {
  if (!current) return drained
  const m: SessionMetrics = { ...drained }
  if (current.kcalTotal != null && (m.kcalTotal == null || m.kcalTotal < current.kcalTotal)) m.kcalTotal = current.kcalTotal
  if (current.hrAvg != null) m.hrAvg = current.hrAvg
  if (current.hrMax != null) m.hrMax = current.hrMax
  if (current.modifiedAt != null) m.modifiedAt = current.modifiedAt
  // The screens read a watch summary's kcal per part when the parts have them: parts that hold less
  // than the whole match's kcal (only the stretch the phone heard) give theirs up, so the whole stays.
  const parts = m.garmin?.parts
  const partsKc = parts?.reduce((sum, p) => sum + (p.kc ?? 0), 0) ?? 0
  if (m.garmin && parts?.some((p) => p.kc != null) && m.kcalTotal != null && partsKc < m.kcalTotal) {
    m.garmin = { ...m.garmin, parts: parts.map(({ kc: _kc, ...p }) => p) }
  }
  return m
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
      if (out.metrics) await d.activities.update(a.id, { metrics: drainedMetrics(out.metrics, a.metrics), updatedAt: now })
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
