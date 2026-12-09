/**
 * Bridge contract for the live-workout session service (Android foreground service with the
 * ongoing notification, rest-end alert, MediaSession music buttons and the Garmin Connect IQ
 * companion). Contract: docs/V2-CONTRACTS.md §6–7.
 *
 * Roles
 *  - JS (features/focus controller) is the source of truth while it runs: it calls
 *    `start(plan, snapshot)` whenever the plan changes (start, skip, jump, exercise edits,
 *    reconcile) and `update(snapshot)` after every other state change.
 *  - Native mirrors the focus state machine (features/focus/machine.ts) for the commands it can
 *    receive while the WebView is paused (notification buttons, music buttons, the watch): it
 *    walks `plan.steps`, re-renders the notification, and appends each command to a persisted
 *    queue (`NativeCommand`, with `at` and an increasing `seq`). JS replays the queue through the
 *    reducer (`{ type: 'NATIVE', commands }`) on resume / on each 'event'; seq ≤ state.nativeSeq
 *    is skipped, so double delivery (event + drain) is harmless.
 *  - stop() ends the service when the workout finishes or is discarded.
 *
 * The default implementation (web, iOS, tests) does nothing and reports `available: false`.
 * The Android implementation registers a Capacitor plugin named 'WorkoutSession' (owner: NATIVE)
 * and replaces `webWorkoutSession` via `getWorkoutSession()`; keep this interface.
 */
import type { Locale, LocalizedText, SetKind, Units } from '@/core/types'
import type { FocusPhase, NativeCommand } from '@/features/focus/machine'
import { detectAndroidWorkoutSession } from './workoutSession.android'

export type { NativeCommand, NativeCommandName } from '@/features/focus/machine'

/** The Connect IQ watch app id (manifest.xml `application id`, phone side `IQApp`). */
export const CONNECT_IQ_APP_ID = 'd486cfd7-3e24-43ad-9edf-33c6edf910d5'
/** Watch protocol version (`p` in every message). */
export const WATCH_PROTOCOL_VERSION = 1

/* ───────────────────────── Plan & snapshot ───────────────────────── */

/** One set the native side can walk without JS. */
export interface SessionPlanStep {
  setId: string
  exerciseIndex: number
  setIndex: number
  exerciseId: string
  /** Exercise name in both languages (notification uses `plan.locale`, watch `plan.watchLanguage`). */
  exercise: LocalizedText
  /** 1-based "exercise n of M". */
  exerciseNo: number
  exerciseCount: number
  /** 1-based "set n of N" within its class (warm-ups are numbered apart). */
  setNo: number
  setCount: number
  kind: SetKind
  /** Target load, kg (bodyweight: added load; null = none). */
  weightKg: number | null
  /** Pre-rendered load in the user's units: "80 kg" / "80 ק״ג", "12 kg/hand", "+5 kg", "" when none. */
  weightLabel: LocalizedText
  /** Target reps (null for duration sets). */
  reps: number | null
  /** Target hold, seconds (duration sets only). */
  durationSec: number | null
  /**
   * Rest AFTER this set when walking straight on to steps[i + 1], seconds (0 = straight on:
   * superset partner / drop set). The last step's value is 0.
   */
  restAfterSec: number
}

export interface SessionPlan {
  v: 1
  sessionId: string
  /** Workout label ("A"). */
  title: string
  /** Session start, epoch ms (elapsed workout time). */
  startedAt: number
  units: Units
  /** App language: notification text. */
  locale: Locale
  /** Watch language (Settings.watchLanguage). */
  watchLanguage: Locale
  /**
   * The remaining open sets in the order a straight run performs them, starting with the cursor
   * set (in rest: the upcoming set). Empty when the workout is done.
   */
  steps: SessionPlanStep[]
  /** Not-skipped sets in the whole workout (progress "11/32"); done ones are in the snapshot. */
  setsTotal: number
  /** Exercises in the workout (progress "exercise 3/8"). */
  exerciseCount: number
  /** Opt-ins (Settings): MediaSession music buttons, Garmin companion. */
  mediaControl: boolean
  garmin: boolean
  /**
   * Optional (additive): per exercise in plan order, the sets not skipped and the sets logged.
   * Android 16 sizes its progress segments with it; without it native derives them from `steps`.
   */
  exerciseSets?: Array<{ total: number; done: number }>
}

/** The live cursor (sent on every change). */
export interface SessionSnapshot {
  /** FocusState.rev (monotonic). Native ignores a snapshot older than the one it has. */
  rev: number
  /** Highest native command seq JS has applied (native drops queue entries ≤ this). */
  nativeSeq: number
  phase: FocusPhase
  /** Index into plan.steps of the cursor set (0 normally; -1 when done). */
  stepIndex: number
  /** When the phase began, epoch ms (working: set timer start; rest: rest start). */
  phaseStartedAt: number
  /** Rest only: countdown end, epoch ms (overtime after it). */
  restEndsAt: number | null
  /** Rest only: planned rest, seconds. */
  restSec: number | null
  /** ready / working: values the next "finish" logs; rest: values of the set just logged. */
  pendingReps: number | null
  pendingWeightKg: number | null
  /**
   * Rest only: the set just logged (the reps the lifter can correct on the watch). Optional
   * (additive) `durationSec`: the time held when that set is timed (a `duration` exercise), null /
   * absent otherwise or when unknown. The watch shows it in place of the reps row.
   */
  logged: { setId: string; exercise: LocalizedText; setNo: number; setCount: number; durationSec?: number | null } | null
  setsDone: number
  setsTotal: number
  /** Exercise number of the cursor (1-based). */
  exerciseNo: number
  updatedAt: number
}

/* ───────────────────────── Bridge ───────────────────────── */

export type GarminStatus =
  /** Garmin Connect is not installed / the SDK is unavailable on this device. */
  | { state: 'unavailable' }
  /** The companion is off (Settings.garminEnabled = false). */
  | { state: 'disabled' }
  /** Looking for the watch / app. */
  | { state: 'searching' }
  /** A paired watch exists but the Spotter watch app is not installed on it. */
  | { state: 'app-missing'; device: string }
  | { state: 'connected'; device: string }

export interface WorkoutSessionPermissions {
  /** POST_NOTIFICATIONS (Android 13+). */
  notifications: 'granted' | 'denied' | 'prompt'
  /** Promoted ongoing notification / Live Updates (Android 16+), when the system lets the app ask. */
  promoted?: 'granted' | 'denied' | 'unsupported'
}

export interface WorkoutSessionEventPayload {
  /** The commands just queued (also kept in the queue until `drainEvents`). */
  commands: NativeCommand[]
}

export interface WorkoutSessionListener {
  remove(): Promise<void>
}

export interface WorkoutSessionBridge {
  /** False on web / iOS / when the plugin is missing: every call is a cheap no-op then. */
  readonly available: boolean
  /** Starts (or replaces the plan of) the session service and shows the ongoing notification. */
  start(plan: SessionPlan, snapshot: SessionSnapshot): Promise<void>
  /** New cursor along the current plan. */
  update(snapshot: SessionSnapshot): Promise<void>
  /** Ends the service, removes the notifications, releases the MediaSession / watch. */
  stop(): Promise<void>
  /** Returns AND clears the persisted command queue (oldest first). */
  drainEvents(): Promise<NativeCommand[]>
  /** Commands handled natively while the bridge is alive (same entries stay queued until drained). */
  addListener(event: 'event', cb: (payload: WorkoutSessionEventPayload) => void): Promise<WorkoutSessionListener>
  /** MediaSession music-button control on / off (Settings.watchMediaControl). */
  setMediaControl(enabled: boolean): Promise<void>
  /** Garmin companion on / off (Settings.garminEnabled). */
  setGarminEnabled(enabled: boolean): Promise<void>
  getGarminStatus(): Promise<GarminStatus>
  /** Opens the Connect IQ store page of the watch app (or Garmin Connect) when possible. */
  openGarminApp?(): Promise<void>
  requestPermissions(): Promise<WorkoutSessionPermissions>
}

/** Default: nothing native (web, iOS, unit tests). */
export const webWorkoutSession: WorkoutSessionBridge = {
  available: false,
  async start() {},
  async update() {},
  async stop() {},
  async drainEvents() {
    return []
  },
  async addListener() {
    return { async remove() {} }
  },
  async setMediaControl() {},
  async setGarminEnabled() {},
  async getGarminStatus() {
    return { state: 'unavailable' }
  },
  async requestPermissions() {
    return { notifications: 'denied', promoted: 'unsupported' }
  },
}

let impl: WorkoutSessionBridge | null = null

/**
 * The bridge to use. On first use the Android implementation (./workoutSession.android.ts) is
 * installed when the app runs on Android with the 'WorkoutSession' plugin; otherwise the web no-op.
 */
export function getWorkoutSession(): WorkoutSessionBridge {
  if (!impl) impl = detectAndroidWorkoutSession() ?? webWorkoutSession
  return impl
}

/** Replaces the bridge (tests; or an explicit install at startup). */
export function setWorkoutSession(bridge: WorkoutSessionBridge) {
  impl = bridge
}

/* ───────────────────────── Garmin watch protocol (v1) ───────────────────────── */
// Dictionaries sent with Connect IQ `Communications` (docs/V2-CONTRACTS.md §7). Short keys keep
// messages small. Every message has t (type) and p (protocol version). Times are SECONDS RELATIVE
// TO `ts` (the phone clock when sent), because the watch clock is not the phone's.

/** phone → watch: full state (sent on every snapshot change, on 'hello' and every 30 s while active). */
export interface WatchStateMessage {
  t: 'state'
  p: 1
  /** Phone time when sent, epoch seconds. */
  ts: number
  /** Phase: 'ready' | 'working' | 'rest' | 'done' | 'idle' (no active workout). */
  ph: FocusPhase | 'idle'
  /** Exercise name (watch language). */
  ex: string
  /** Set n / N of the cursor set. */
  sn: number
  sc: number
  /** Exercise n / M. */
  en: number
  ec: number
  /** Load label (watch language), "" when none. */
  w: string
  /** Reps: working/ready = target; rest = the logged set's reps (editable with UP/DOWN). */
  r: number
  /**
   * Optional (additive, still `p: 1`): present only when the set `r` describes is timed, together
   * with `d`. Older watch apps ignore both keys; a watch app reading them copes with their absence.
   */
  k?: 'time'
  /** With `k`: that set's seconds: the target in ready / working, the time held in rest. */
  d?: number
  /** Seconds since the phase started (working: set timer; rest: time resting). */
  el: number
  /** Rest only: seconds left (negative = overtime). */
  rl?: number
  /** Rest only: the upcoming set "Bench · 80 kg × 8" (watch language). */
  nx?: string
  /** Sets done / total in the workout. */
  sd: number
  st: number
  /** Workout elapsed seconds. */
  wt: number
  /** FocusState.rev (the watch echoes it in commands). */
  rv: number
}

/** watch → phone: a button press. c: start | finish | skip (= end rest) | reps (v = absolute) | undo | end. */
export interface WatchCommandMessage {
  t: 'cmd'
  p: 1
  c: 'start' | 'finish' | 'skip' | 'reps' | 'undo' | 'end'
  v?: number
  /** The `rv` of the state the watch showed. */
  rv: number
}

/** watch → phone on app start: asks for a 'state' message. */
export interface WatchHelloMessage {
  t: 'hello'
  p: 1
}

/** watch → phone on leaving the app (Exit app; best effort on any other exit): the phone stops
 *  counting the watch app as open, so it posts the rest-end alert itself again at once. */
export interface WatchByeMessage {
  t: 'bye'
  p: 1
}

/** How the phone turns a watch command into a queued native command (seq / at assigned by the queue). */
export function watchCommandToNative(msg: WatchCommandMessage): Pick<NativeCommand, 'c' | 'v'> | null {
  switch (msg.c) {
    case 'start':
    case 'finish':
    case 'undo':
    case 'end':
      return { c: msg.c }
    case 'skip':
      return { c: 'endRest' }
    case 'reps':
      return typeof msg.v === 'number' ? { c: 'reps', v: msg.v } : null
  }
}
