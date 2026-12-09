/**
 * Garmin 2b on the workout screen (V3-WORKOUT-UX §3.1, §3.2; V3-SPEC §10.2 rows 16–18).
 *
 *  - A tiny store of the newest 'metrics' event per session (`noteWatchUpdate`, fed by
 *    `WatchMetricsSync`): the heart rate shows the moment it arrives, before the drain stores it.
 *  - `focusLiveFrom` (pure) builds what the screen draws from the stored series, that event, the
 *    session's watch summary and the watch-app status: the heart-rate chip and its zone, the live
 *    active kcal (decision 17: Garmin's kcal without the resting share), the recovery line and the
 *    sparkline in REST, and the watch strip ("open Spotter on the watch", "recording failed").
 *  - `doneHrFrom` (pure): the DONE line "avg · max · kcal (Garmin, resting removed)".
 */
import { useSyncExternalStore } from 'react'
import { latest, metricsKcal, recovery, sparkline, zoneBounds, zoneOf, HR_FRESH_MS, type SeriesLike } from '@/core/heartRate'
import type { GarminPart, SessionMetrics } from '@/core/types'
import type { WatchAppStatus, WatchMetricsRead, WatchMetricsUpdate, WatchRecState } from '@/native/watchMetrics'
import type { FocusLive } from './components/GarminChips'

/* ───────────────────────── the event store ───────────────────────── */

export interface WatchLiveValue {
  sid: string
  /** The segment of the newest message. */
  g: number
  /** The newest heart rate and when it arrived. */
  bpm: number | null
  bpmAt: number | null
  /** The newest recording state of segment `g` (null: none yet in this segment). */
  rec: WatchRecState | null
  recAt: number | null
}

const MAX_SESSIONS = 8
const values = new Map<string, WatchLiveValue>()
const subs = new Set<() => void>()
const emit = () => subs.forEach((f) => f())

/** One 'metrics' event: newer values replace older ones; a new segment starts without a state. */
export function noteWatchUpdate(u: WatchMetricsUpdate) {
  const p = values.get(u.sid)
  const sameSeg = !!p && p.g === u.g
  if (p && u.g < p.g) return // a late event of an older segment
  const next: WatchLiveValue = {
    sid: u.sid,
    g: u.g,
    bpm: u.bpm ?? (p?.bpm ?? null),
    bpmAt: u.bpm != null ? u.at : (p?.bpmAt ?? null),
    rec: u.rec ?? (sameSeg ? p!.rec : null),
    recAt: u.rec ? u.at : sameSeg ? p!.recAt : null,
  }
  values.delete(u.sid)
  values.set(u.sid, next)
  while (values.size > MAX_SESSIONS) values.delete(values.keys().next().value!)
  emit()
}

/** A read's `latest` and `rec` (they outlive the acknowledgement): seeds the store after a restart. */
export function noteWatchRead(r: WatchMetricsRead) {
  const p = values.get(r.sid)
  if (r.latest && (!p || p.bpmAt == null || r.latest.at > p.bpmAt) && r.latest.bpm != null) {
    noteWatchUpdate({ sid: r.sid, g: Math.max(r.latest.g, p?.g ?? 1), at: r.latest.at, bpm: r.latest.bpm, kcal: r.latest.kcal, rec: null })
  }
  const q = values.get(r.sid)
  if (r.rec && (!q || q.g < r.rec.g || (q.g === r.rec.g && (q.recAt == null || r.rec.at > q.recAt)))) {
    noteWatchUpdate({ sid: r.sid, g: r.rec.g, at: r.rec.at, bpm: null, kcal: null, rec: r.rec.st })
  }
}

export function watchLiveValue(sid: string | null | undefined): WatchLiveValue | null {
  return (sid && values.get(sid)) || null
}

/** Tests only. */
export function resetWatchLive() {
  values.clear()
  emit()
}

const subscribe = (f: () => void) => {
  subs.add(f)
  return () => void subs.delete(f)
}

export function useWatchLiveValue(sid: string | null | undefined): WatchLiveValue | null {
  return useSyncExternalStore(
    subscribe,
    () => watchLiveValue(sid),
    () => null,
  )
}

/* ───────────────────────── what the screen draws ───────────────────────── */

export interface FocusLiveInput {
  now: number
  /** The session's stored heart rate (`ownerSeries` of its rows). */
  series: SeriesLike | null
  /** The newest 'metrics' event of the session. */
  event: WatchLiveValue | null
  metrics: SessionMetrics | null | undefined
  /** The profile's maximum (zones when the watch sent none). */
  maxHr: number | null
  /** The profile's resting heart rate, when both are set: zones are of the reserve (W3-A17). */
  restingHr?: number | null
  /** Bodyweight for the resting share of Garmin's kcal. */
  kg: number | null
  /** REST: the set just logged (its peak → now). */
  restSet: { startedAt?: number | null; completedAt: number } | null
  /** Settings: the Garmin companion is on and the watch should record. */
  expectRecording: boolean
  /** What the phone knows about the watch app (null: not asked yet). */
  app: WatchAppStatus | null
}

const watchParts = (m: SessionMetrics | null | undefined): GarminPart[] => (m?.source === 'watch' ? [...(m.garmin?.parts ?? [])].sort((a, b) => a.g - b.g) : [])

/** The newest recording state: the event when it is of the newest segment, else the stored parts. */
export function recState(metrics: SessionMetrics | null | undefined, event: WatchLiveValue | null): WatchRecState | null {
  const last = watchParts(metrics).at(-1)
  if (event?.rec && event.g >= (last?.g ?? 0)) {
    // A stored final state of the same segment wins over an older event.
    if (last && last.g === event.g && last.st && last.st !== 'started' && event.rec === 'started') return last.st
    return event.rec
  }
  return last?.st ?? null
}

/**
 * The watch strip's state (V3-WORKOUT-UX §3.1): 'failed' after `rec failed`; 'recording' after
 * `rec started` (DONE shows "● recording on the watch" until the save); 'waiting' while a watch is
 * known, the watch app has said nothing for 75 s and nothing records. Null otherwise: no recording
 * expected (option ד, Garmin's own Strength activity), no watch known, or the recording ended.
 */
export function watchState(i: Pick<FocusLiveInput, 'expectRecording' | 'app' | 'metrics' | 'event' | 'now'>): FocusLive['watch'] {
  if (!i.expectRecording) return null
  const st = recState(i.metrics, i.event)
  if (st === 'failed') return 'failed'
  if (st === 'started') return 'recording'
  if (st) return null
  const streaming = i.event?.bpmAt != null && i.now - i.event.bpmAt <= HR_FRESH_MS
  if (!streaming && i.app?.known && i.app.appOpen === false) return 'waiting'
  return null
}

export function focusLiveFrom(i: FocusLiveInput): FocusLive | null {
  const fromSeries = latest(i.series, i.now)
  let hr = fromSeries ? { bpm: fromSeries.bpm, at: fromSeries.at } : null
  if (i.event?.bpm != null && i.event.bpmAt != null && i.event.bpmAt <= i.now + 5000 && (!hr || i.event.bpmAt > hr.at)) hr = { bpm: i.event.bpm, at: i.event.bpmAt }

  const bounds = zoneBounds({ watch: i.metrics?.source === 'watch' ? i.metrics.zones : null, maxHr: i.maxHr, restingHr: i.restingHr })
  const zone = hr && bounds ? zoneOf(hr.bpm, bounds) : null

  const k = i.metrics?.source === 'watch' && i.metrics.garmin?.parts?.some((p) => p.kc != null) ? metricsKcal(i.metrics, i.kg, 0) : null

  let rec = i.restSet ? recovery(i.series, i.restSet, i.now) : null
  if (rec && hr && i.now - hr.at <= HR_FRESH_MS && fromSeries && hr.at > fromSeries.at) rec = { ...rec, to: hr.bpm }
  const spark = i.restSet ? sparkline(i.series, i.now) : null

  const watch = watchState(i)
  if (!hr && !k && !rec && !watch) return null
  return {
    hr: hr?.bpm ?? null,
    hrAt: hr?.at ?? null,
    zone: zone || null,
    kcal: k ? k.active : null,
    recovery: rec,
    spark: spark && spark.length > 1 ? spark : null,
    watch,
  }
}

/** DONE's heart-rate line from the session's watch summary (null without one). */
export function doneHrFrom(m: SessionMetrics | null | undefined, kg: number | null, source: string): { avg: number; max: number; kcal: number | null; source: string } | null {
  if (m?.source !== 'watch' || m.hrAvg == null || m.hrMax == null) return null
  const k = m.garmin?.parts?.some((p) => p.kc != null) ? metricsKcal(m, kg, 0) : null
  return { avg: Math.round(m.hrAvg), max: Math.round(m.hrMax), kcal: k ? k.active : null, source }
}
