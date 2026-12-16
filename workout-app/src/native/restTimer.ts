/**
 * Bridge to the local Android plugin `RestTimer`
 * (android/app/src/main/java/app/forma/training/RestTimerPlugin.java, docs/research/android-timer.md).
 *
 * Contract
 * - JS owns the timer while the app is open: every change of `useTimer` is pushed with start/update/stop,
 *   and a running rest is re-sent (update) when the alert settings or the language change (`watch`).
 * - Native owns it while the app is backgrounded or dead: notification buttons (−15s/+15s/Skip) and the
 *   end alarm change native state, which is reported through the `action` event (bridge alive) and
 *   reconciled with getState() on startup and on every resume.
 * - The end cue: while the activity is visible the web UI plays it (store.finishedAt changes);
 *   otherwise the system notification (sound/vibration per alertMode) is the cue.
 *
 * The planning logic is pure and tested: src/features/timer/nativeSync.ts.
 * App code should not call this directly: use initRestTimerSync() from '@/features/timer/sync'.
 */
import { App } from '@capacitor/app'
import { Capacitor, registerPlugin } from '@capacitor/core'
import type { PermissionState, PluginListenerHandle } from '@capacitor/core'
import {
  isActive,
  planAdopt,
  planPush,
  planReconcile,
  pushKey,
  type NativeAlertMode,
  type NativeSnapshot,
  type TimerSnapshot,
} from '@/features/timer/nativeSync'
import { useTimer, type RestMeta } from '@/features/timer/timerStore'

// ───────────────────────────── Plugin interface ─────────────────────────────

export type { NativeAlertMode }

/** Localized strings (the in-app language can differ from the system language). All optional. */
export interface RestTimerStrings {
  minus?: string // default "−15s"
  plus?: string // default "+15s"
  skip?: string // default "Skip"
  finishedTitle?: string // default "Rest over"
  finishedBody?: string // default: the countdown title
  /** System-settings names + descriptions of the notification channels. */
  channelCountdown?: string
  channelCountdownDesc?: string
  channelDone?: string
  channelDoneDesc?: string
  channelDoneSound?: string
  channelDoneSoundDesc?: string
  channelDoneAlarm?: string
  channelDoneAlarmDesc?: string
  channelDoneVibrate?: string
  channelDoneVibrateDesc?: string
  channelDoneSilent?: string
  channelDoneSilentDesc?: string
}

interface RestTimerCommon {
  title?: string
  body?: string
  alertMode?: NativeAlertMode
  /** Direct alarm-usage vibration in 'alarm' mode. Default true. */
  vibrate?: boolean
  /** Seconds per −/+ button press. Default 15. */
  stepSec?: number
  /** Notification accent, "#RRGGBB". */
  accentColor?: string
  strings?: RestTimerStrings
  /** v3: the app's language (native picks its own words for the card by it; without it it guesses). 3.2: 'fr' too. */
  locale?: 'he' | 'en' | 'fr'
  /** v3: Settings.notificationStyle (V3-WORKOUT-UX §4.2). */
  notificationStyle?: 'auto' | 'card' | 'live'
  /** v3: debug builds only, Settings.debugForceLive. */
  debugForceLive?: boolean
  /** 3.2.0 (D57, D63): Settings.restCountUp / restShowTotal as `rd` bits (restDisplayBits); the card counts up / shows "/ 02:00". */
  restDisplay?: number
}

export interface RestTimerStartOptions extends RestTimerCommon {
  /** Absolute end time, epoch ms (Date.now() based). Must be in the future. */
  endsAt: number
  totalSec: number
  title: string
}

export interface RestTimerUpdateOptions extends RestTimerCommon {
  endsAt?: number
  totalSec?: number
  /** A number pauses with that many seconds left; `null` resumes (then `endsAt` is required). */
  pausedLeftSec?: number | null
}

export interface RestTimerStopOptions {
  /** The rest ended naturally (in-app ticker) rather than being cancelled. */
  finished?: boolean
  /** When the in-app ticker saw the end (epoch ms). */
  finishedAt?: number
  /** Also remove a "Rest over" notification that is still showing. */
  clearFinished?: boolean
}

export type RestTimerActionName = 'start' | 'update' | 'stop' | 'minus' | 'plus' | 'skip' | 'resume' | 'finished' | 'dismissed'

export interface RestTimerState extends NativeSnapshot {
  running: boolean
  /** endsAt − now at the time of the call; negative when overdue. */
  remainingMs: number | null
  title: string
  body: string
  alertMode: NativeAlertMode
  vibrate: boolean
  stepSec: number
  lastAction: RestTimerActionName | null
  lastActionAt: number | null
  /** The user swiped the countdown away (Android 14+); it is not re-posted for this rest. */
  dismissed: boolean
  /** The end alarm is exact (false → may fire late; the countdown still shows the truth). */
  exactAlarm: boolean
  notificationsEnabled: boolean
}

export interface RestTimerPermissionStatus {
  notifications: PermissionState
  exactAlarm: 'granted' | 'denied'
  /** Android 16+ Live Updates (status-bar chip). */
  promoted: 'granted' | 'denied' | 'unavailable'
  /** Battery usage set to "Unrestricted" (helps on aggressive OEM ROMs). */
  batteryUnrestricted: boolean
}

export interface RestTimerActionEvent {
  action: RestTimerActionName
  state: RestTimerState
}

export interface RestTimerPlugin {
  start(options: RestTimerStartOptions): Promise<RestTimerState>
  update(options: RestTimerUpdateOptions): Promise<RestTimerState>
  stop(options?: RestTimerStopOptions): Promise<RestTimerState>
  getState(): Promise<RestTimerState>
  /** Removes a "Rest over" notification that is still in the shade. */
  dismissFinished(): Promise<void>
  checkPermissions(): Promise<RestTimerPermissionStatus>
  /** Shows the Android 13+ notification prompt (no-op below 13). */
  requestPermissions(): Promise<RestTimerPermissionStatus>
  /** Opens "Alarms & reminders" for this app (Android 12+); resolves after the user returns. */
  openExactAlarmSettings(): Promise<RestTimerPermissionStatus>
  /** Opens the app's notification settings, or the Live Updates toggle with { promoted: true }. */
  openNotificationSettings(options?: { promoted?: boolean }): Promise<RestTimerPermissionStatus>
  /** Opens the system battery-optimization list. */
  openBatterySettings(): Promise<RestTimerPermissionStatus>
  addListener(eventName: 'action', listenerFunc: (event: RestTimerActionEvent) => void): Promise<PluginListenerHandle>
  removeAllListeners(): Promise<void>
}

export const RestTimer = registerPlugin<RestTimerPlugin>('RestTimer')

/** True only inside the Android app (the plugin has no web/iOS implementation). */
export const isRestTimerNative = (): boolean => {
  try {
    return Capacitor.getPlatform() === 'android' && Capacitor.isPluginAvailable('RestTimer')
  } catch {
    return false
  }
}

// ───────────────────────────── Store ⇄ native sync ─────────────────────────────

export interface RestTimerBridgeOptions {
  /** Notification title, e.g. "Rest · Bench press" (already localized). */
  title: (meta: RestMeta | null) => string
  /** Second line, e.g. "Next: set 3 · 80 kg × 8"; also called while paused. */
  body?: (meta: RestMeta | null, paused: boolean) => string
  /** Resolved from settings at push time. */
  alert?: () => { alertMode: NativeAlertMode; vibrate: boolean }
  /** Localized strings; `meta` lets the OVER row name the set ("סט 3 · לחיצת חזה"). */
  strings?: (meta: RestMeta | null) => RestTimerStrings
  accentColor?: () => string | undefined
  /** v3: the app's language, the notification style and the debug flag, sent with every push. */
  extras?: () => Pick<RestTimerCommon, 'locale' | 'notificationStyle' | 'debugForceLive' | 'restDisplay'>
  /** The end alert came late (battery restrictions likely): offer the battery tip. */
  onLateAlert?: (lateBySec: number) => void
  /**
   * Subscribes to changes of what the callbacks above read (sound/vibration settings, alert mode,
   * language) and returns the unsubscribe. A change re-sends the running rest, so its end alert
   * and notification text follow the settings right away instead of at the next ±15 or pause.
   */
  watch?: (onChange: () => void) => () => void
}

const SESSION_KEY = 'forma.restTimer.nativeSession'

const readSession = (): number | null => {
  try {
    const v = localStorage.getItem(SESSION_KEY)
    return v == null ? null : Number(v)
  } catch {
    return null
  }
}
const writeSession = (id: number) => {
  try {
    localStorage.setItem(SESSION_KEY, String(id))
  } catch {
    /* private mode etc.: reconciliation degrades to "JS wins" */
  }
}

export interface RestTimerBridgeDeps {
  plugin: Pick<RestTimerPlugin, 'start' | 'update' | 'stop' | 'getState' | 'dismissFinished' | 'addListener'>
  /** Subscribe to app resume (Capacitor App 'resume'). */
  onResume: (cb: () => void) => Promise<PluginListenerHandle> | PluginListenerHandle
  now?: () => number
}

/**
 * Wires `useTimer` to the native plugin. Returns a disposer. No-op outside the Android app
 * unless `deps` are injected (tests).
 */
export function initRestTimerBridge(opts: RestTimerBridgeOptions, deps?: RestTimerBridgeDeps): () => void {
  if (!deps && !isRestTimerNative()) return () => {}
  const plugin = deps?.plugin ?? RestTimer
  const now = deps?.now ?? Date.now
  const onResume = deps?.onResume ?? ((cb: () => void) => App.addListener('resume', cb))

  let knownSession = readSession()
  let lastVersion = 0
  let lastKey = pushKey(useTimer.getState())
  let adopting = false
  let disposed = false
  /** getState() calls in flight; a settings re-send waits for them (see refresh). */
  let reconciling = 0
  let refreshPending = false

  const note = (st: RestTimerState | void) => {
    if (!st) return
    if (st.version > lastVersion) lastVersion = st.version
    if (st.lastActionSource === 'js' && st.lastAction === 'start') {
      knownSession = st.sessionId
      writeSession(st.sessionId)
    }
  }
  const warn = (e: unknown) => console.warn('[RestTimer]', e)

  const common = (meta: RestMeta | null, paused: boolean) => ({
    title: opts.title(meta),
    body: opts.body?.(meta, paused) ?? '',
    ...(opts.alert?.() ?? {}),
    strings: opts.strings?.(meta),
    accentColor: opts.accentColor?.(),
    ...(opts.extras?.() ?? {}),
  })

  /** Push the store state to native. `prev` null = "native knows nothing about this rest". */
  const push = (s: TimerSnapshot, prev: TimerSnapshot | null) => {
    const key = pushKey(s)
    if (prev != null && key === lastKey && isActive(s) === isActive(prev) && s.finishedAt === prev.finishedAt) return
    lastKey = key
    const plan = planPush(s, prev, now())
    switch (plan.kind) {
      case 'none':
        return
      case 'stop':
        plugin
          .stop({ finished: plan.finished, ...(plan.finishedAt != null ? { finishedAt: plan.finishedAt } : {}) })
          .then(note, warn)
        return
      case 'start': {
        const c = common(plan.meta, false)
        plugin
          .start({ endsAt: plan.endsAt, totalSec: plan.totalSec, ...c, title: c.title })
          .then((st) => {
            note(st)
            if (plan.pauseAfter != null) {
              return plugin.update({ pausedLeftSec: plan.pauseAfter, body: opts.body?.(plan.meta, true) }).then(note)
            }
          })
          .catch(warn)
        return
      }
      case 'update': {
        const paused = plan.pausedLeftSec != null
        const patch: RestTimerUpdateOptions = paused
          ? { pausedLeftSec: plan.pausedLeftSec, totalSec: plan.totalSec, ...common(plan.meta, true) }
          : { endsAt: plan.endsAt ?? undefined, pausedLeftSec: null, totalSec: plan.totalSec, ...common(plan.meta, false) }
        plugin.update(patch).then(note, warn)
      }
    }
  }

  /** Apply a native-originated change (notification button, end alarm) to the store. */
  const adopt = (n: RestTimerState) => {
    const cur = useTimer.getState()
    const r = planAdopt(n, cur, lastVersion, knownSession)
    lastVersion = r.lastVersion
    if (r.lateBySec != null) opts.onLateAlert?.(r.lateBySec)
    if (!r.patch) return
    adopting = true
    try {
      useTimer.setState(r.patch)
    } finally {
      lastKey = pushKey(useTimer.getState())
      adopting = false
    }
  }

  /** Settings or language changed: re-send the running rest (an update carries the new common()). */
  const refresh = () => {
    if (disposed) return
    // A getState() is in flight (startup, resume): native may hold changes the store has not adopted
    // yet (e.g. +15 tapped in the shade while the app was dead), and an update now would overwrite
    // them. reconcile() re-sends once it has adopted them.
    if (reconciling > 0) {
      refreshPending = true
      return
    }
    const s = useTimer.getState()
    if (!isActive(s)) return // idle: native has nothing to update (planPush would send a stop)
    if (s.endsAt != null && s.endsAt <= now()) return // over: the ticker finishes it right now
    lastKey = ''
    push(s, s)
  }

  const reconcile = async () => {
    reconciling++
    try {
      const n = await plugin.getState()
      if (disposed) return
      adopt(n)
      const s = useTimer.getState()
      switch (planReconcile(n, s, knownSession)) {
        case 'start':
          refreshPending = false // the start carries the current settings
          push(s, null)
          break
        case 'stop-native':
          lastKey = pushKey(s)
          plugin.stop().then(note, warn)
          break
        case 'update':
          refreshPending = false // so does the update
          lastKey = ''
          push(s, s)
          break
        case 'none':
          break
      }
      // Back in the app with no rest running: the "Rest over" notification has done its job.
      if (!isActive(useTimer.getState())) plugin.dismissFinished().catch(warn)
    } catch (e) {
      warn(e)
    } finally {
      reconciling--
      if (reconciling === 0 && refreshPending) {
        refreshPending = false
        refresh()
      }
    }
  }

  const unsubscribe = useTimer.subscribe((s, prev) => {
    if (!adopting) push(s, prev)
  })
  const unwatch = opts.watch?.(refresh)
  const handles: Array<Promise<PluginListenerHandle> | PluginListenerHandle> = [
    plugin.addListener('action', ({ state }) => adopt(state)),
    onResume(() => void reconcile()),
  ]
  void reconcile()

  return () => {
    disposed = true
    unsubscribe()
    unwatch?.()
    handles.forEach((h) => Promise.resolve(h).then((x) => x.remove()).catch(warn))
  }
}

/**
 * Ask for what the rest timer needs, in context (from the first "start rest", not at launch).
 * Returns the final status; the UI decides whether to offer openExactAlarmSettings().
 */
export async function ensureRestTimerPermissions(): Promise<RestTimerPermissionStatus | null> {
  if (!isRestTimerNative()) return null
  const st = await RestTimer.checkPermissions()
  if (st.notifications === 'prompt' || st.notifications === 'prompt-with-rationale') {
    return RestTimer.requestPermissions()
  }
  return st
}
