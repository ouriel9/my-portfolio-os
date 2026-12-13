/**
 * Garmin 2b: the watch's heart rate, calories and recording status, from the native file into Dexie
 * (V3-SPEC §7.3, §7.4; docs/V3-CONTRACTS.md "Garmin 2b").
 *
 *  - `applyWatchRead` (pure) turns one `getWatchMetrics` read into the session's stored series, one
 *    per watch segment (`heartRate`, owner 'session', source 'watch', 1 Hz from the segment's anchor),
 *    and its device summary (`Session.metrics`, source 'watch', with the recording's parts).
 *  - `drainWatchMetrics(sid)` reads, writes both in one transaction and then acknowledges the lines,
 *    so a crash between the two at worst stores the same samples again (the merge is idempotent).
 *    Lines of a session that no longer exists (deleted, a backup restored over it) are dropped.
 *  - `createWatchDrainer` coalesces drains per session: an event that arrives while one runs drains
 *    once more right after it.
 *
 * JS drains on resume, on the 'metrics' event (throttled) and after the workout stops, because the
 * watch's `rec saved` comes after the phone saved the workout (`WatchMetricsSync`).
 */
import { db, type FormaDB } from '@/core/db'
import { mergeBatches, ownerSeries, stats, zoneBounds, zoneTime, type HrBatch } from '@/core/heartRate'
import { getHeartRate } from '@/core/heartRateStore'
import type { GarminPart, HeartRateSeries, SessionMetrics } from '@/core/types'
import { getWatchMetrics, type WatchHrLine, type WatchMetricsBridge, type WatchMetricsRead, type WatchRecLine } from '@/native/watchMetrics'

type StoredSeries = Pick<HeartRateSeries, 'ownerId' | 'segment' | 'source' | 't0' | 'stepSec' | 'bpm'>

export interface AppliedRead {
  /** The watch segments to store (whole rows, merged with what was stored). */
  series: Array<Omit<HeartRateSeries, 'updatedAt'>>
  /** The session's new device summary; null when the read changes nothing about it. */
  metrics: SessionMetrics | null
}

const REC_RANK: Record<NonNullable<GarminPart['st']>, number> = { started: 0, saved: 1, discarded: 1, failed: 1 }

/**
 * One read applied to what the session holds. Pure: `stored` is the owner's rows (any segment),
 * `current` its metrics. A part's state only moves forward (started → saved / discarded / failed);
 * its kcal and seconds take the newest batch's (`e` = ms since the segment started), and a `saved`
 * summary overrides both.
 */
export function applyWatchRead(read: WatchMetricsRead, stored: readonly StoredSeries[], current: SessionMetrics | undefined): AppliedRead {
  const sid = read.sid
  const hr = read.lines.filter((l): l is WatchHrLine => l.t === 'hr')
  const recs = read.lines.filter((l): l is WatchRecLine => l.t === 'rec')
  if (read.rec && !recs.some((r) => r.n === read.rec!.n && r.g === read.rec!.g && r.st === read.rec!.st)) recs.unshift(read.rec)

  /* ── series, one per watch segment ── */
  const bySeg = new Map<number, WatchHrLine[]>()
  for (const l of hr) {
    const list = bySeg.get(l.g) ?? []
    list.push(l)
    bySeg.set(l.g, list)
  }
  const series: AppliedRead['series'] = []
  const after = new Map<number, StoredSeries>(stored.map((s) => [s.segment, s]))
  for (const [g, lines] of bySeg) {
    const nativeAnchor = read.segments.find((s) => s.g === g)?.anchor
    const anchor = nativeAnchor ?? Math.min(...lines.map((l) => l.a))
    const prev = stored.find((s) => s.segment === g && s.source === 'watch')
    const batches: HrBatch[] = lines.map((l) => ({ o: l.o, h: l.h }))
    const merged = mergeBatches(prev ?? null, batches, anchor)
    if (!merged.bpm.length && !prev) continue
    const row = { ownerId: sid, owner: 'session' as const, segment: g, source: 'watch' as const, t0: merged.t0, stepSec: 1, bpm: merged.bpm }
    series.push(row)
    after.set(g, row)
  }

  /* ── the recording's parts ── */
  if (!hr.length && !recs.length) return { series, metrics: null }
  const parts = new Map<number, GarminPart>((current?.source === 'watch' ? (current.garmin?.parts ?? []) : []).map((p) => [p.g, { ...p }]))
  const part = (g: number) => {
    let p = parts.get(g)
    if (!p) {
      p = { g }
      parts.set(g, p)
    }
    return p
  }
  for (const l of hr) {
    const p = part(l.g)
    const sec = Math.max(0, Math.round(l.e / 1000))
    if (l.kc != null && (p.st !== 'saved' || p.kc == null) && sec >= (p.sec ?? 0)) {
      p.kc = Math.round(l.kc)
      p.sec = sec
    }
  }
  let zones = current?.source === 'watch' ? current.zones : undefined
  let sport = current?.garmin?.sport
  let subSport = current?.garmin?.subSport
  for (const r of recs.sort((a, b) => a.n - b.n)) {
    const p = part(r.g)
    if (p.st == null || REC_RANK[r.st] >= REC_RANK[p.st]) p.st = r.st
    if (r.st === 'saved') {
      if (r.kc != null) p.kc = Math.round(r.kc)
      if (r.dur != null) p.sec = Math.max(0, Math.round(r.dur / 1000))
      if (r.partial) p.partial = true
    }
    if (r.z) zones = r.z
    if (r.sp != null) sport = r.sp
    if (r.ss != null) subSport = r.ss
  }
  const list = [...parts.values()].sort((a, b) => a.g - b.g)
  const states = list.map((p) => p.st).filter((x): x is NonNullable<GarminPart['st']> => x != null)
  const recorded = states.length > 0 && states.some((x) => x !== 'failed')
  const saved = !states.length ? null : states.some((x) => x === 'failed' || x === 'discarded') ? false : states.every((x) => x === 'saved') ? true : null

  /* ── the summary: heart rate from every stored segment, kcal from the parts ── */
  const all = ownerSeries([...after.values()])
  const st = stats(all)
  const savedRec = [...recs].reverse().find((r) => r.st === 'saved')
  const kcParts = list.filter((p) => p.kc != null)
  const m: SessionMetrics = {
    ...(current && current.source !== 'watch' ? stripDevice(current) : {}),
    source: 'watch',
  }
  if (kcParts.length) m.kcalTotal = kcParts.reduce((a, p) => a + (p.kc ?? 0), 0)
  else if (current?.kcalTotal != null) m.kcalTotal = current.kcalTotal
  if (!kcParts.length && current?.kcalActive != null) m.kcalActive = current.kcalActive
  if (st) {
    m.hrAvg = st.avg
    m.hrMax = st.max
  } else if (savedRec?.ha != null || savedRec?.hm != null) {
    if (savedRec.ha != null) m.hrAvg = savedRec.ha
    if (savedRec.hm != null) m.hrMax = savedRec.hm
  } else {
    if (current?.hrAvg != null) m.hrAvg = current.hrAvg
    if (current?.hrMax != null) m.hrMax = current.hrMax
  }
  if (zones) {
    m.zones = zones
    const b = zoneBounds({ watch: zones })
    if (b && all) m.zoneSec = zoneTime(all, b)
  }
  if (current?.distanceM != null) m.distanceM = current.distanceM
  m.garmin = {
    recorded,
    saved,
    segments: list.length,
    ...(sport != null ? { sport } : {}),
    ...(subSport != null ? { subSport } : {}),
    parts: list,
  }
  return { series, metrics: m }
}

/** An imported summary under the watch's: the device's own fields go (the watch's replace them). */
function stripDevice(m: SessionMetrics): Partial<SessionMetrics> {
  const { source: _s, kcalTotal: _t, kcalActive: _a, hrAvg: _h, hrMax: _m, zones: _z, zoneSec: _zs, garmin: _g, ...rest } = m
  void [_s, _t, _a, _h, _m, _z, _zs, _g]
  return rest
}

/**
 * Reads the native file of `sid`, stores it and acknowledges it. Returns the lines stored (0 when
 * there was nothing), or null when the session is gone (its lines are dropped).
 */
export async function drainWatchMetrics(sid: string, opts: { bridge?: WatchMetricsBridge; d?: FormaDB; now?: number } = {}): Promise<number | null> {
  const bridge = opts.bridge ?? getWatchMetrics()
  const d = opts.d ?? db
  if (!bridge.available) return 0
  const read = await bridge.get(sid)
  if (!read.lines.length) return 0
  const now = opts.now ?? Date.now()
  const kept = await d.transaction('rw', [d.sessions, d.heartRate], async () => {
    const session = await d.sessions.get(sid)
    if (!session) return false
    const stored = await getHeartRate(sid, d)
    const out = applyWatchRead(read, stored, session.metrics)
    if (out.series.length) await d.heartRate.bulkPut(out.series.map((s) => ({ ...s, updatedAt: now })))
    if (out.metrics) await d.sessions.update(sid, { metrics: out.metrics })
    return true
  })
  if (!kept) {
    // Tennis on the watch: a match's heart rate (an activity, or a summary still to come).
    const other = await import('@/features/activities/tennisWatchDrain').then((m) => m.drainWatchActivity(sid, read, { bridge, d, now }))
    if (other !== undefined) return other
  }
  await bridge.ack(sid, read.upTo)
  return kept ? read.lines.length : null
}

/**
 * One drain per session at a time; a request while one runs queues exactly one more. `minGapMs`
 * spaces drains of the same session (the 'metrics' event comes every 5 s while streaming).
 */
export function createWatchDrainer(run: (sid: string) => Promise<unknown>, minGapMs = 2000, clock: () => number = Date.now) {
  const state = new Map<string, { running: Promise<void> | null; again: boolean; lastAt: number; timer: ReturnType<typeof setTimeout> | null }>()
  const go = (sid: string): Promise<void> => {
    let s = state.get(sid)
    if (!s) {
      s = { running: null, again: false, lastAt: -Infinity, timer: null }
      state.set(sid, s)
    }
    const st = s
    if (st.running) {
      st.again = true
      return st.running
    }
    const wait = st.lastAt + minGapMs - clock()
    if (wait > 0) {
      if (!st.timer)
        st.timer = setTimeout(() => {
          st.timer = null
          void go(sid)
        }, wait)
      return Promise.resolve()
    }
    st.lastAt = clock()
    st.running = (async () => {
      try {
        await run(sid)
      } catch {
        /* the next event or resume tries again */
      }
      st.running = null
      if (st.again) {
        st.again = false
        await go(sid)
      }
    })()
    return st.running
  }
  return {
    drain: go,
    /** Drains now, past the gap (resume, stop). */
    now(sid: string) {
      const s = state.get(sid)
      if (s) s.lastAt = -Infinity
      return go(sid)
    },
    dispose() {
      for (const s of state.values()) if (s.timer) clearTimeout(s.timer)
      state.clear()
    },
  }
}

/** Sessions whose watch data may still arrive: the open one and those started in the last 2 days (newest first, at most 6). */
export async function recentWatchSessions(d: FormaDB = db, now = Date.now()): Promise<string[]> {
  const from = now - 2 * 24 * 3600_000
  const rows = await d.sessions.where('startedAt').above(from).toArray()
  return rows
    .sort((a, b) => b.startedAt - a.startedAt)
    .slice(0, 6)
    .map((s) => s.id)
}
