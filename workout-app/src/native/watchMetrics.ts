/**
 * Garmin phase 2b: heart rate, calories and the recording's fate from Spotter's watch app (V3-SPEC
 * §5.3, §7.3, §7.4, §7.9; docs/V3-CONTRACTS.md "Garmin 2b"). Native (`WatchMetrics.java`, methods on
 * the WorkoutSession plugin) anchors each `hr` batch per (session, segment), appends it to a file that
 * outlives process death, and keeps the acknowledgement the next watch state carries. JS drains the
 * file into Dexie (`features/focus/watchSync.ts`) and drops what it stored:
 *
 *   const wm = getWatchMetrics()
 *   const r = await wm.get(sid)            // every stored line, oldest first; segments with anchors
 *   ...store r.lines...
 *   await wm.ack(sid, r.upTo)              // the stored lines go
 *   wm.addListener((u) => drainSoon(u.sid)) // an hr batch or a rec change arrived
 *
 * Everything the plugin returns is parsed defensively and no call rejects: an older native build,
 * a broken file or the web all read as "nothing". On the web and iOS the no-op below stands.
 */
import { Capacitor, registerPlugin, type PluginListenerHandle } from '@capacitor/core'

/** One `hr` batch as stored (V3-SPEC §5.3): samples `h[i]` at `anchor + (o + i) s`. */
export interface WatchHrLine {
  t: 'hr'
  /** Line number in the file (ack up to it). */
  n: number
  g: number
  o: number
  /** ms since the segment started, when the watch sent it. */
  e: number
  /** Phone time it arrived (epoch ms) and its anchor candidate `at − e`. */
  at: number
  a: number
  h: number[]
  /** The watch's kcal so far in this segment (resting included). */
  kc?: number
  dm?: number
}

export type WatchRecState = 'started' | 'saved' | 'discarded' | 'failed'

/** One `rec` message as stored. The summary fields come with `saved`. */
export interface WatchRecLine {
  t: 'rec'
  n: number
  g: number
  st: WatchRecState
  at: number
  sp?: number
  ss?: number
  /** Six zone bounds from the watch's user profile. */
  z?: number[]
  partial?: boolean
  err?: string
  /** Timer ms of the saved recording. */
  dur?: number
  kc?: number
  ha?: number
  hm?: number
  laps?: number
}

export type WatchLine = WatchHrLine | WatchRecLine

/** What `getWatchMetrics({sid})` returns. */
export interface WatchMetricsRead {
  sid: string
  lines: WatchLine[]
  /** Per segment: the anchor (phone time of offset 0) and how far it is stored without a gap. */
  segments: Array<{ g: number; hn: number; anchor: number | null }>
  /** The newest values native holds (also after the lines were acknowledged). */
  latest: { at: number; g: number; bpm: number | null; kcal: number | null } | null
  /** The newest `rec` line, also after the lines were acknowledged. */
  rec: WatchRecLine | null
  /** The last line's number: pass it to `ack` once the lines are stored. 0 = none. */
  upTo: number
}

/** The 'metrics' event: what one message changed. */
export interface WatchMetricsUpdate {
  sid: string
  g: number
  at: number
  bpm: number | null
  kcal: number | null
  rec: WatchRecState | null
}

/** The answer to an open request (`ConnectIQ.openApplication`, V3-SPEC §7.9). */
export type OpenWatchStatus = 'prompt-shown' | 'prompt-not-shown' | 'not-installed' | 'already-running' | 'failed' | 'no-answer' | 'no-watch' | 'unavailable'

/** What the phone knows about Spotter's watch app (getGarminStatus, Garmin 2b keys). */
export interface WatchAppStatus {
  /** Garmin Connect lists a watch for Spotter (connected, or the watch app not installed on it). */
  known: boolean
  /** A message from the watch app arrived within the last 75 s (null: an older native build does not say). */
  appOpen: boolean | null
  /** The feature level of the app that last said hello: 'v3' records and streams; null before any hello. */
  watchApp: 'v2' | 'v3' | null
  /** The last open request (automatic or from the app). */
  openRequest: { sid: string | null; status: OpenWatchStatus; at: number; auto: boolean } | null
}

export interface WatchMetricsListener {
  remove(): Promise<void>
}

export interface WatchMetricsBridge {
  readonly available: boolean
  get(sid: string): Promise<WatchMetricsRead>
  /** Drops the stored lines up to `upTo`; the lines left, or null when the call failed. */
  ack(sid: string, upTo: number): Promise<number | null>
  /** After a backup restore: deletes every other session's metrics; the files dropped, or null. */
  drop(keepSids: readonly string[]): Promise<number | null>
  /** Settings.garminRecord changed during a workout. */
  setRecording(on: boolean): Promise<void>
  /** Asks the watch to open Spotter (the watch shows its own prompt). */
  openWatchApp(): Promise<OpenWatchStatus>
  appStatus(): Promise<WatchAppStatus>
  addListener(cb: (u: WatchMetricsUpdate) => void): Promise<WatchMetricsListener>
}

/* ───────────────────────── parsing ───────────────────────── */

const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)
const num = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v)
const int = (v: unknown, min = 0): v is number => num(v) && Number.isInteger(v) && v >= min
const REC: ReadonlySet<string> = new Set<WatchRecState>(['started', 'saved', 'discarded', 'failed'])
const OPEN: ReadonlySet<string> = new Set<OpenWatchStatus>(['prompt-shown', 'prompt-not-shown', 'not-installed', 'already-running', 'failed', 'no-answer', 'no-watch', 'unavailable'])

const EMPTY = (sid: string): WatchMetricsRead => ({ sid, lines: [], segments: [], latest: null, rec: null, upTo: 0 })

function optNum<T extends object>(o: T, k: string, v: unknown) {
  if (num(v)) (o as Record<string, unknown>)[k] = v
}

export function parseLine(raw: unknown): WatchLine | null {
  if (!isRecord(raw)) return null
  const { t, n, g, at } = raw
  if (!int(n, 1) || !int(g, 1) || !num(at)) return null
  if (t === 'hr') {
    const { o, e, a, h } = raw
    if (!int(o) || !num(e) || !Array.isArray(h) || h.length > 600) return null
    const line: WatchHrLine = { t: 'hr', n, g, o, e, at, a: num(a) ? a : at - Math.max(0, e), h: h.map((x) => (num(x) && x > 0 ? Math.round(x) : 0)) }
    optNum(line, 'kc', raw.kc)
    optNum(line, 'dm', raw.dm)
    return line
  }
  if (t === 'rec') {
    const st = raw.st
    if (typeof st !== 'string' || !REC.has(st)) return null
    const line: WatchRecLine = { t: 'rec', n, g, st: st as WatchRecState, at }
    for (const k of ['sp', 'ss', 'dur', 'kc', 'ha', 'hm', 'laps'] as const) optNum(line, k, raw[k])
    if (Array.isArray(raw.z) && raw.z.length === 6 && raw.z.every(num)) line.z = raw.z as number[]
    if (raw.partial === true) line.partial = true
    if (typeof raw.err === 'string' && raw.err) line.err = raw.err.slice(0, 80)
    return line
  }
  return null
}

/** `getWatchMetrics` parsed: bad lines dropped, lines in file order, one per number. */
export function parseRead(sid: string, raw: unknown): WatchMetricsRead {
  if (!isRecord(raw)) return EMPTY(sid)
  const seen = new Set<number>()
  const lines: WatchLine[] = []
  for (const item of Array.isArray(raw.lines) ? raw.lines : []) {
    const l = parseLine(item)
    if (!l || seen.has(l.n)) continue
    seen.add(l.n)
    lines.push(l)
  }
  lines.sort((a, b) => a.n - b.n)
  const segments: WatchMetricsRead['segments'] = []
  for (const s of Array.isArray(raw.segments) ? raw.segments : []) {
    if (!isRecord(s) || !int(s.g, 1)) continue
    segments.push({ g: s.g, hn: int(s.hn) ? s.hn : 0, anchor: num(s.anchor) ? s.anchor : null })
  }
  const lt = raw.latest
  const latest =
    isRecord(lt) && num(lt.at)
      ? { at: lt.at, g: int(lt.g, 1) ? lt.g : 1, bpm: num(lt.bpm) && lt.bpm > 0 ? Math.round(lt.bpm) : null, kcal: num(lt.kcal) && lt.kcal >= 0 ? lt.kcal : null }
      : null
  const rec = isRecord(raw.rec) ? parseLine({ n: 1, ...raw.rec, t: 'rec' }) : null
  const maxN = lines.reduce((m, l) => Math.max(m, l.n), 0)
  const upTo = int(raw.upTo) ? raw.upTo : maxN
  return { sid, lines, segments, latest, rec: rec && rec.t === 'rec' ? rec : null, upTo }
}

export function parseUpdate(raw: unknown): WatchMetricsUpdate | null {
  if (!isRecord(raw) || typeof raw.sid !== 'string' || !raw.sid || !num(raw.at)) return null
  return {
    sid: raw.sid,
    g: int(raw.g, 1) ? raw.g : 1,
    at: raw.at,
    bpm: num(raw.bpm) && raw.bpm > 0 ? Math.round(raw.bpm) : null,
    kcal: num(raw.kcal) && raw.kcal >= 0 ? raw.kcal : null,
    rec: typeof raw.rec === 'string' && REC.has(raw.rec) ? (raw.rec as WatchRecState) : null,
  }
}

export function parseAppStatus(raw: unknown): WatchAppStatus {
  const r = isRecord(raw) ? raw : {}
  const o = r.openRequest
  const openRequest =
    isRecord(o) && typeof o.status === 'string' && OPEN.has(o.status) && num(o.at)
      ? { sid: typeof o.sid === 'string' && o.sid ? o.sid : null, status: o.status as OpenWatchStatus, at: o.at, auto: o.auto === true }
      : null
  return {
    known: r.state === 'connected' || r.state === 'app-missing',
    appOpen: typeof r.appOpen === 'boolean' ? r.appOpen : null,
    watchApp: r.watchApp === 'v3' || r.watchApp === 'v2' ? r.watchApp : null,
    openRequest,
  }
}

/* ───────────────────────── bridges ───────────────────────── */

export const webWatchMetrics: WatchMetricsBridge = {
  available: false,
  async get(sid) {
    return EMPTY(sid)
  },
  async ack() {
    return null
  },
  async drop() {
    return null
  },
  async setRecording() {},
  async openWatchApp() {
    return 'unavailable'
  },
  async appStatus() {
    return { known: false, appOpen: null, watchApp: null, openRequest: null }
  },
  async addListener() {
    return { async remove() {} }
  },
}

/** The WorkoutSession plugin's Garmin 2b methods (WorkoutSessionPlugin.java). */
export interface WatchMetricsPlugin {
  getWatchMetrics(o: { sid: string }): Promise<unknown>
  ackWatchMetrics(o: { sid: string; upToLine: number }): Promise<{ left?: unknown }>
  dropWatchMetrics(o: { keepSids: string[] }): Promise<{ dropped?: unknown }>
  setGarminRecording(o: { on: boolean }): Promise<void>
  openWatchApp(): Promise<{ status?: unknown }>
  getGarminStatus(): Promise<unknown>
  addListener(event: 'metrics', cb: (data: unknown) => void): Promise<PluginListenerHandle>
}

export function createAndroidWatchMetrics(plugin: WatchMetricsPlugin): WatchMetricsBridge {
  return {
    available: true,
    async get(sid) {
      try {
        return parseRead(sid, await plugin.getWatchMetrics({ sid }))
      } catch {
        return EMPTY(sid)
      }
    },
    async ack(sid, upTo) {
      if (!(upTo > 0)) return null
      try {
        const r = await plugin.ackWatchMetrics({ sid, upToLine: upTo })
        return isRecord(r) && num(r.left) ? r.left : 0
      } catch {
        return null
      }
    },
    async drop(keepSids) {
      try {
        const r = await plugin.dropWatchMetrics({ keepSids: [...keepSids] })
        return isRecord(r) && num(r.dropped) ? r.dropped : 0
      } catch {
        return null
      }
    },
    async setRecording(on) {
      try {
        await plugin.setGarminRecording({ on })
      } catch {
        /* an older native build: the next plan push carries garminRecord */
      }
    },
    async openWatchApp() {
      try {
        const r = await plugin.openWatchApp()
        return isRecord(r) && typeof r.status === 'string' && OPEN.has(r.status) ? (r.status as OpenWatchStatus) : 'failed'
      } catch {
        return 'unavailable'
      }
    },
    async appStatus() {
      try {
        return parseAppStatus(await plugin.getGarminStatus())
      } catch {
        return parseAppStatus(null)
      }
    },
    async addListener(cb) {
      try {
        const h = await plugin.addListener('metrics', (data) => {
          const u = parseUpdate(data)
          if (u) cb(u)
        })
        return {
          async remove() {
            await h.remove()
          },
        }
      } catch {
        return { async remove() {} }
      }
    },
  }
}

/** The e2e stand-in a Playwright test can install before the app loads (web builds only; never used natively). */
declare global {
  interface Window {
    __spotterWatchMetrics?: WatchMetricsPlugin
  }
}

let impl: WatchMetricsBridge | null = null

export function detectAndroidWatchMetrics(): WatchMetricsBridge | null {
  try {
    if (Capacitor.getPlatform() !== 'android' || !Capacitor.isPluginAvailable('WorkoutSession')) return null
    return createAndroidWatchMetrics(registerPlugin<WatchMetricsPlugin>('WorkoutSession'))
  } catch {
    return null
  }
}

export function getWatchMetrics(): WatchMetricsBridge {
  if (!impl) {
    const stand = typeof window !== 'undefined' ? window.__spotterWatchMetrics : undefined
    impl = detectAndroidWatchMetrics() ?? (stand ? createAndroidWatchMetrics(stand) : webWatchMetrics)
  }
  return impl
}

/** Replaces the bridge (tests, the e2e mock; or an explicit install at startup). */
export function setWatchMetrics(bridge: WatchMetricsBridge | null) {
  impl = bridge
}
