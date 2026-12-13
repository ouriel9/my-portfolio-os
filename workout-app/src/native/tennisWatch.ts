/**
 * Tennis kept on Spotter's watch app: the match summaries the phone received (tennis-on-the-watch
 * design §5.2, §5.4). Native (`TennisStore.java`, methods on the WorkoutSession plugin) stores each
 * `t:"tennis"` message as `files/tennis/<mid>.json` (the latest `v` only), acknowledges it to the watch
 * with `tk`, and tells JS; JS turns it into an activity (`features/activities/tennisWatchSyncer.ts`)
 * and acknowledges it here, which deletes the file and leaves a tombstone (a resend is acknowledged
 * to the watch again and never delivered twice).
 *
 * The contract (the Java lane implements the native side):
 *
 *   getTennisMatches()          → { matches: [{ mid, v, json, bad? }] }
 *                                 json: the summary as received (JSON text, or the object itself);
 *                                 bad: true when WorkoutWatch.parse stored a malformed body raw
 *   ackTennisMatch({ mid, v })  → { ok?: boolean }   deletes the file, writes the tombstone (mid → v)
 *   event 'tennis'              → { mid, v }         a summary was stored
 *
 *   const tw = getTennisWatch()
 *   for (const m of await tw.list()) { ...store m... ; await tw.ack(m.mid, m.v) }
 *   tw.addListener((e) => syncSoon(e.mid))
 *
 * Everything the plugin returns is parsed defensively and no call rejects: an older native build
 * (no such methods), the web and iOS all read as "nothing". An e2e test installs
 * `window.__spotterTennisWatch` before the app loads (web builds only).
 */
import { Capacitor, registerPlugin, type PluginListenerHandle } from '@capacitor/core'

/** One stored summary as native lists it. `json` is parsed by `@/core/tennisScore` parseSummary. */
export interface TennisMatchEntry {
  mid: string
  v: number
  json: unknown
  /** Native stored a malformed body raw (diagnostics only). */
  bad: boolean
}

/** The 'tennis' event: a summary was stored. */
export interface TennisMatchEvent {
  mid: string
  v: number
}

export interface TennisWatchListener {
  remove(): Promise<void>
}

export interface TennisWatchBridge {
  readonly available: boolean
  /** Every stored summary (oldest first as native lists them). */
  list(): Promise<TennisMatchEntry[]>
  /** The summary is in the log: native deletes it and keeps a tombstone. False when the call failed. */
  ack(mid: string, v: number): Promise<boolean>
  addListener(cb: (e: TennisMatchEvent) => void): Promise<TennisWatchListener>
}

/** The WorkoutSession plugin's tennis methods (WorkoutSessionPlugin.java). */
export interface TennisWatchPlugin {
  getTennisMatches(): Promise<unknown>
  ackTennisMatch(o: { mid: string; v: number }): Promise<unknown>
  addListener(event: 'tennis', cb: (data: unknown) => void): Promise<PluginListenerHandle>
}

/* ───────────────────────── parsing ───────────────────────── */

const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)
const MID = /^tw\d{9,11}$/
const rev = (v: unknown): v is number => typeof v === 'number' && Number.isInteger(v) && v >= 0 && v <= 999

export function parseMatches(raw: unknown): TennisMatchEntry[] {
  const list = isRecord(raw) && Array.isArray(raw.matches) ? raw.matches : []
  const out: TennisMatchEntry[] = []
  for (const m of list) {
    if (!isRecord(m) || typeof m.mid !== 'string' || !MID.test(m.mid) || !rev(m.v)) continue
    out.push({ mid: m.mid, v: m.v, json: m.json ?? null, bad: m.bad === true })
  }
  return out
}

export function parseMatchEvent(raw: unknown): TennisMatchEvent | null {
  if (!isRecord(raw) || typeof raw.mid !== 'string' || !MID.test(raw.mid) || !rev(raw.v)) return null
  return { mid: raw.mid, v: raw.v }
}

/* ───────────────────────── bridges ───────────────────────── */

export const webTennisWatch: TennisWatchBridge = {
  available: false,
  async list() {
    return []
  },
  async ack() {
    return false
  },
  async addListener() {
    return { async remove() {} }
  },
}

export function createAndroidTennisWatch(plugin: TennisWatchPlugin): TennisWatchBridge {
  return {
    available: true,
    async list() {
      try {
        return parseMatches(await plugin.getTennisMatches())
      } catch {
        return []
      }
    },
    async ack(mid, v) {
      try {
        const r = await plugin.ackTennisMatch({ mid, v })
        return !(isRecord(r) && r.ok === false)
      } catch {
        return false
      }
    },
    async addListener(cb) {
      try {
        const h = await plugin.addListener('tennis', (data) => {
          const e = parseMatchEvent(data)
          if (e) cb(e)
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

declare global {
  interface Window {
    /** The e2e stand-in for the plugin's tennis methods (web builds read it; the Android app never does). */
    __spotterTennisWatch?: TennisWatchPlugin
  }
}

let impl: TennisWatchBridge | null = null

function detectAndroidTennisWatch(): TennisWatchBridge | null {
  try {
    if (Capacitor.getPlatform() !== 'android' || !Capacitor.isPluginAvailable('WorkoutSession')) return null
    return createAndroidTennisWatch(registerPlugin<TennisWatchPlugin>('WorkoutSession'))
  } catch {
    return null
  }
}

export function getTennisWatch(): TennisWatchBridge {
  if (!impl) {
    const stand = typeof window !== 'undefined' ? window.__spotterTennisWatch : undefined
    impl = detectAndroidTennisWatch() ?? (stand ? createAndroidTennisWatch(stand) : webTennisWatch)
  }
  return impl
}

/** Replaces the bridge (tests; or an explicit install at startup). */
export function setTennisWatch(bridge: TennisWatchBridge | null) {
  impl = bridge
}
