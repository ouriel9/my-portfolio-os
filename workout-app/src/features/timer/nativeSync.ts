/**
 * Pure planning logic for keeping the timer store and the native rest timer in sync.
 * No Capacitor imports: `src/native/restTimer.ts` executes the plans, the tests drive them directly.
 *
 * Contract (docs/research/android-timer.md §1)
 *  - App open: JS is the source of truth; every store change becomes start / update / stop.
 *  - App backgrounded or dead: native is the source of truth (notification buttons, end alarm);
 *    JS adopts native changes for the SAME native session only (`sessionId`), never its own echoes.
 */
import type { RestMeta, TimerState } from './timerStore'

/** The user-facing choice in Settings. */
export type RestAlertMode = 'standard' | 'alarm' | 'vibrate'
/** What the Android plugin understands (RestTimerNotifications.MODE_*). */
export type NativeAlertMode = 'standard' | 'sound' | 'alarm' | 'vibrate' | 'silent'

/** The subset of the store this module reads. */
export type TimerSnapshot = Pick<TimerState, 'endsAt' | 'pausedLeftSec' | 'totalSec' | 'meta' | 'finishedAt'> & {
  startedAt?: number | null
}

/** Native state as returned by the plugin (only the fields the planners need). */
export interface NativeSnapshot {
  active: boolean
  paused: boolean
  endsAt: number | null
  pausedLeftSec: number | null
  totalSec: number
  sessionId: number
  version: number
  lastAction: string | null
  lastActionSource: 'js' | 'native' | null
  finishedAt: number | null
}

export const isActive = (s: Pick<TimerState, 'endsAt' | 'pausedLeftSec'>) => s.endsAt != null || s.pausedLeftSec != null

/**
 * Settings → native alert mode. "Vibrate only" ignores the sound toggle; both toggles off
 * means a silent heads-up. `vibrate` gates the direct vibration of the alarm mode.
 */
export function resolveAlertMode(
  mode: RestAlertMode,
  sound: boolean,
  vibration: boolean,
): { alertMode: NativeAlertMode; vibrate: boolean } {
  if (mode === 'vibrate') return { alertMode: vibration ? 'vibrate' : 'silent', vibrate: vibration }
  if (!sound) return { alertMode: vibration ? 'vibrate' : 'silent', vibrate: vibration }
  if (mode === 'alarm') return { alertMode: 'alarm', vibrate: vibration }
  return { alertMode: vibration ? 'standard' : 'sound', vibrate: vibration }
}

/** Dedupe key: a store change that doesn't change any of these needs no native call. */
export const pushKey = (s: TimerSnapshot) =>
  [s.endsAt ?? '', s.pausedLeftSec ?? '', s.totalSec, s.startedAt ?? '', s.meta?.label ?? '', s.meta?.next ?? ''].join('|')

const sameRest = (a: TimerSnapshot, b: TimerSnapshot) =>
  a.startedAt != null || b.startedAt != null ? a.startedAt === b.startedAt : a.meta === b.meta

export type PushPlan =
  | { kind: 'none' }
  /** New rest. `pauseAfter` = also pause it right away (start() needs a future endsAt). */
  | { kind: 'start'; endsAt: number; totalSec: number; meta: RestMeta | null; pauseAfter: number | null }
  | { kind: 'update'; endsAt: number | null; pausedLeftSec: number | null; totalSec: number; meta: RestMeta | null }
  | { kind: 'stop'; finished: boolean; finishedAt: number | null }

/** What to tell native after a store change. `prev` null = "native knows nothing about this rest". */
export function planPush(s: TimerSnapshot, prev: TimerSnapshot | null, now: number): PushPlan {
  if (!isActive(s)) {
    if (prev != null && !isActive(prev) && s.finishedAt === prev.finishedAt) return { kind: 'none' }
    const finished = s.finishedAt != null && s.finishedAt !== prev?.finishedAt
    return { kind: 'stop', finished, finishedAt: finished ? s.finishedAt : null }
  }
  const isNewRest = prev == null || !isActive(prev) || !sameRest(s, prev)
  if (isNewRest) {
    const endsAt = s.endsAt ?? now + (s.pausedLeftSec ?? 1) * 1000
    if (endsAt <= now + 250) return { kind: 'none' } // already over; the in-app ticker finishes it
    return { kind: 'start', endsAt, totalSec: Math.max(1, s.totalSec), meta: s.meta, pauseAfter: s.pausedLeftSec }
  }
  return { kind: 'update', endsAt: s.endsAt, pausedLeftSec: s.pausedLeftSec, totalSec: s.totalSec, meta: s.meta }
}

export interface AdoptResult {
  /** Store patch to apply, or null for "nothing to do". */
  patch: Partial<TimerSnapshot> | null
  lastVersion: number
  /** The end alert fired noticeably after endsAt (evidence for the battery tip). */
  lateBySec: number | null
}

/**
 * Apply a native-originated change (notification button, end alarm) to the store.
 * Ignores: old versions, JS-originated echoes, and other native sessions.
 */
export function planAdopt(
  n: NativeSnapshot,
  cur: TimerSnapshot,
  lastVersion: number,
  knownSession: number | null,
): AdoptResult {
  if (n.version <= lastVersion) return { patch: null, lastVersion, lateBySec: null }
  const next = { patch: null, lastVersion: n.version, lateBySec: null } as AdoptResult
  if (n.lastActionSource !== 'native' || knownSession == null || n.sessionId !== knownSession) return next
  if (n.active) {
    next.patch = n.paused
      ? { endsAt: null, pausedLeftSec: n.pausedLeftSec, totalSec: n.totalSec }
      : { endsAt: n.endsAt, pausedLeftSec: null, totalSec: n.totalSec }
    return next
  }
  if (!isActive(cur)) return next
  if (n.lastAction === 'finished') {
    const at = n.finishedAt ?? cur.endsAt ?? Date.now()
    // keep the native finish time so the UI can skip a stale in-app cue
    next.patch = { endsAt: null, pausedLeftSec: null, finishedAt: at }
    if (cur.endsAt != null && at - cur.endsAt > 30_000) next.lateBySec = Math.round((at - cur.endsAt) / 1000)
  } else {
    next.patch = { endsAt: null, pausedLeftSec: null, meta: null } // minus-past-zero / skip
  }
  return next
}

export type ReconcilePlan = 'start' | 'stop-native' | 'update' | 'none'

/** After adopting (startup, every resume): make native match the store again. */
export function planReconcile(n: NativeSnapshot, s: TimerSnapshot, knownSession: number | null): ReconcilePlan {
  const nativeHasIt = n.active && knownSession != null && n.sessionId === knownSession
  // Native lost or never got this rest (e.g. a failed start()). A reboot or force-stop does not land
  // here: the native prefs survive, and native re-arms the rest itself (onBoot / RestTimerPlugin.load).
  if (isActive(s) && !nativeHasIt) return 'start'
  if (!isActive(s) && nativeHasIt) return 'stop-native'
  if (isActive(s) && (n.endsAt !== s.endsAt || n.pausedLeftSec !== s.pausedLeftSec)) return 'update'
  return 'none'
}

/** "Rest over" cue only for a fresh finish, never when a stale one is adopted on resume. */
export const isFreshFinish = (finishedAt: number | null | undefined, now: number, windowMs = 3000) =>
  finishedAt != null && now - finishedAt >= -1000 && now - finishedAt < windowMs
