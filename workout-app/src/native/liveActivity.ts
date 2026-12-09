/**
 * The live ACTIVITY card (tennis, a run, the treadmill, jump rope: V3-WORKOUT-UX §2.10, §4.16):
 * one ongoing notification with the active time, PAUSE / RESUME and END, and the "Still going?"
 * check. Native owns the card (`LiveActivityNotifications.java`, methods on the WorkoutSession
 * plugin, docs/V3-CONTRACTS.md §10.4); the app owns the activity and applies the pause / resume
 * presses it drains.
 *
 *   const la = getLiveActivity()
 *   await la.start({ sid, type: 'tennis', label: 'טניס · זוגות', startedAt, pausedMs: 0, checkAt })
 *   await la.update({ sid, pausedAt: now })      // paused in the app
 *   for (const c of await la.drain()) apply(c)   // on resume, and on every 'activity' event
 *   await la.stop(sid)                           // ended, discarded, or a backup restored over it
 *
 * Every call resolves (a failure, or an older native build without the methods, is a no-op), so
 * the activity screen never waits on the card. On the web and iOS it is the no-op below.
 */
import { Capacitor, registerPlugin, type PluginListenerHandle } from '@capacitor/core'
import type { Locale, NotificationStyle } from '@/core/types'

export interface LiveActivityArgs {
  /** The activity's id (the session id): every call names it, so a stale card is never touched. */
  sid: string
  /** 'tennis' | 'run' | 'treadmill' | 'jumprope' or another activity type (its glyph). */
  type: string
  /** The full title, e.g. "טניס · זוגות" (native appends " · בהשהיה" when paused). */
  label: string
  /** Epoch ms. */
  startedAt: number
  /** Paused since (epoch ms), or null / absent while running. */
  pausedAt?: number | null
  /** Paused time before `pausedAt`, ms (active time = now − startedAt − pausedMs). */
  pausedMs: number
  /** When to ask "Still going?" (epoch ms). */
  checkAt: number
  locale?: Locale
  notificationStyle?: NotificationStyle
}

export type LiveActivityPatch = Partial<Omit<LiveActivityArgs, 'sid'>> & { sid: string }

/** A press on the card, queued natively until drained. */
export interface LiveActivityCommand {
  sid: string
  c: 'pause' | 'resume'
  at: number
}

export interface LiveActivityListener {
  remove(): Promise<void>
}

export interface LiveActivityBridge {
  readonly available: boolean
  start(a: LiveActivityArgs): Promise<void>
  update(a: LiveActivityPatch): Promise<void>
  /** Cancels the card, the "Still going?" check and its alarm. */
  stop(sid: string): Promise<void>
  /** Returns AND clears the queued presses (oldest first). Never rejects. */
  drain(): Promise<LiveActivityCommand[]>
  /** Presses as they happen (the same entries stay queued until drained). */
  addListener(cb: (commands: LiveActivityCommand[]) => void): Promise<LiveActivityListener>
}

/** Default: nothing native (web, iOS, unit tests). */
export const webLiveActivity: LiveActivityBridge = {
  available: false,
  async start() {},
  async update() {},
  async stop() {},
  async drain() {
    return []
  },
  async addListener() {
    return { async remove() {} }
  },
}

/** The WorkoutSession plugin's live-activity methods (Android; contract §10.4). */
export interface LiveActivityPlugin {
  activityStart(a: LiveActivityArgs): Promise<void>
  activityUpdate(a: LiveActivityPatch): Promise<void>
  activityStop(o: { sid: string }): Promise<void>
  activityDrain(): Promise<{ commands?: unknown }>
  addListener(event: 'activity', cb: (data: { commands?: unknown }) => void): Promise<PluginListenerHandle>
}

const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)

/** Drops anything malformed; keeps the native order (oldest first). */
export function parseActivityCommands(raw: unknown): LiveActivityCommand[] {
  if (!Array.isArray(raw)) return []
  const out: LiveActivityCommand[] = []
  for (const item of raw) {
    if (!isRecord(item)) continue
    const { sid, c, at } = item
    if (typeof sid !== 'string' || !sid || (c !== 'pause' && c !== 'resume') || typeof at !== 'number' || !Number.isFinite(at)) continue
    out.push({ sid, c, at })
  }
  return out
}

/** Undefined keys never cross the bridge (Capacitor would send them as null). */
function clean<T extends object>(a: T): T {
  return Object.fromEntries(Object.entries(a).filter(([, x]) => x !== undefined)) as T
}

export function createAndroidLiveActivity(plugin: LiveActivityPlugin): LiveActivityBridge {
  const quiet = async (f: () => Promise<unknown>) => {
    try {
      await f()
    } catch {
      /* an older native build, or the card could not be posted: the activity goes on */
    }
  }
  return {
    available: true,
    start: (a) => quiet(() => plugin.activityStart(clean(a))),
    update: (a) => quiet(() => plugin.activityUpdate(clean(a))),
    stop: (sid) => quiet(() => plugin.activityStop({ sid })),
    async drain() {
      try {
        const r: unknown = await plugin.activityDrain()
        return parseActivityCommands(isRecord(r) ? r.commands : null)
      } catch {
        return []
      }
    },
    async addListener(cb) {
      try {
        const h = await plugin.addListener('activity', (data) => cb(parseActivityCommands(isRecord(data) ? data.commands : null)))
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
    __spotterLiveActivity?: LiveActivityPlugin
  }
}

let impl: LiveActivityBridge | null = null

export function detectAndroidLiveActivity(): LiveActivityBridge | null {
  try {
    if (Capacitor.getPlatform() !== 'android' || !Capacitor.isPluginAvailable('WorkoutSession')) return null
    return createAndroidLiveActivity(registerPlugin<LiveActivityPlugin>('WorkoutSession'))
  } catch {
    return null
  }
}

export function getLiveActivity(): LiveActivityBridge {
  if (!impl) {
    const stand = typeof window !== 'undefined' ? window.__spotterLiveActivity : undefined
    impl = detectAndroidLiveActivity() ?? (stand ? createAndroidLiveActivity(stand) : webLiveActivity)
  }
  return impl
}

/** Replaces the bridge (tests; or an explicit install at startup). */
export function setLiveActivity(bridge: LiveActivityBridge | null) {
  impl = bridge
}
