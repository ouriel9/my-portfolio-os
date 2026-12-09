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
import type { Locale, LocalizedText, NotificationStyle, SetKind, Units } from '@/core/types'
import type { FocusPhase, LogSource, NativeCommand, NextTarget } from '@/features/focus/machine'
import { detectAndroidWorkoutSession } from './workoutSession.android'

export type { LogSource, NativeCommand, NativeCommandName, NextTarget } from '@/features/focus/machine'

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
  /* ── v3 (V3-WORKOUT-UX §6.2, docs/V3-CONTRACTS.md §10; all optional for older prefs) ── */
  /** The lifter's station memo of the exercise: its items "key value" joined " · ", at most 40 characters. */
  memo?: string
  /** The transition INTO this step is 0 s inside a superset group (not a drop set). */
  superset?: boolean
  /** The top of the slot's rep range: the "only n reps" fallback when the GO target has no reps. Null for timed sets. */
  targetReps?: number | null
  /** The weight step of the exercise, kg (GO · intro weight actions); null for bodyweight and timed sets. */
  incrementKg?: number | null
  /* ── phase 4, stretch auto pace (docs/V3-CONTRACTS.md §14.1; absent on every lifting step) ── */
  /** The side of this hold. Absent = no side. */
  side?: 'left' | 'right' | null
  /** The slot's pace. Absent = `snapshot.pace`. */
  pace?: 'manual' | 'auto'
  /** Sub-cue offsets inside the hold, seconds (PNF: [5]). Absent = none. */
  cueAt?: number[]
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
   * v3: `liveView` reads `done` of the cursor step's exercise for GO · intro (native adds the steps
   * its mirror logged since).
   */
  exerciseSets?: Array<{ total: number; done: number }>
  /* ── v3 (V3-WORKOUT-UX §6.2, docs/V3-CONTRACTS.md §10; optional for older prefs) ── */
  /** Settings.notificationStyle: the CLASSIC / LIVE choice of §4.2. Absent = 'auto'. */
  notificationStyle?: NotificationStyle
  /** Hidden developer switch: post LIVE even when canPostPromotedNotifications() is false (§4.2). */
  debugForceLive?: boolean
  /** Settings.garminRecord: the watch should record; drives "השעון לא מקליט" (§4.6). */
  garminRecord?: boolean
  /** Settings.earbudChime: one rest-end chime in the earbuds on route NONE (§4.10). */
  earbudChime?: boolean
  /** Settings.watchHeartRate: the watch streams heart rate and kcal (Garmin 2b, V3-SPEC §7.3). Absent = on. */
  watchHeartRate?: boolean
  /** Settings.openWatchApp: once per session, ask the watch to open Spotter after 20 s without it (§7.9). Absent = on. */
  openWatchApp?: boolean
  /** What the watch records: absent = strength training; 'stretch' = a stretching session (§7.4). */
  activityKind?: 'strength' | 'stretch'
  /** This workout's number in the week (1 = the first lifting workout of the week), for the DONE text. */
  weekNo?: number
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
  logged: SnapshotLogged | null
  setsDone: number
  setsTotal: number
  /** Exercise number of the cursor (1-based). */
  exerciseNo: number
  updatedAt: number
  /* ── v3 (V3-WORKOUT-UX §2.5–2.6, §6.2, docs/V3-CONTRACTS.md §10; optional for older prefs) ── */
  /** When the newest set was logged (LOG, or a finish), epoch ms: the 2 s LOG guard and `justLogged`. */
  lastLogAt?: number | null
  /** Rest only: the lifter's change to the upcoming set's target (GO), not logged yet (`goValues`). */
  next?: NextTarget | null
  /** Records set in this workout so far (the DONE text). */
  prCount?: number
  /** Phase 4 (V3-SPEC §9.4): the auto-paced hold or rest is paused since then. */
  pausedAt?: number | null
  /** Phase 4 (V3-SPEC §9.4): 'auto' paces holds and rests by themselves (a reps set in working is then WORKING, not GO · started). Absent = manual. */
  pace?: 'manual' | 'auto'
  /** Phase 4 (V3-CONTRACTS §14.1): the current hold's target in seconds, any +10 s included. Absent = `step.durationSec`. */
  holdSec?: number | null
}

/** The set just logged, as the snapshot carries it (rest; and GO after a 0 s transition). */
export interface SnapshotLogged {
  setId: string
  exercise: LocalizedText
  setNo: number
  setCount: number
  /** The time held when that set is timed; null / absent otherwise or when unknown. */
  durationSec?: number | null
  /* ── v3 ── */
  /** Its exercise's index in the plan (REST · next exercise: it differs from the cursor step's). */
  exerciseIndex?: number
  /** Its logged reps and load (the card's "set 2: only 7" and "8 reps logged"). */
  reps?: number | null
  weightKg?: number | null
  /** It is a record (the app's rules, after the plausibility check). */
  pr?: boolean
  /** What it beat: a record, more reps or more load than last time (§3.6), with the difference. */
  moment?: 'pr' | 'moreReps' | 'moreKg' | null
  momentValue?: number
  /** Where its LOG came from. */
  source?: LogSource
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
  /** v3: what the workout card is shown as right now (§4.2): a promoted Live Update, the colour card, or none. */
  liveCard?: LiveCard
}

/** v3 (§4.2): how the workout card is rendered right now. */
export type LiveCard = 'promoted' | 'classic' | 'none'

/**
 * v3 (§4.12, docs/V3-CONTRACTS.md §10.3): what native holds for JS after a process restart or a
 * native save: the plan and the snapshot JS last sent, and every command JS has not acknowledged
 * (oldest first, not marked delivered). `active`: a live (not saved) session is held.
 * `pendingSave`: the workout was saved natively (the DONE card's Save, its dismissal, 10 min in
 * DONE, or the stale alarm) and waits for JS to replay `commands` onto `snapshot`, write the sets
 * and finish the session, then `stop({ reason: 'save', nativeSeq })`.
 */
export interface RestoredSession {
  active: boolean
  pendingSave: boolean
  sessionId: string | null
  plan: SessionPlan | null
  snapshot: SessionSnapshot | null
  commands: NativeCommand[]
  /** When the native save ran (epoch ms), or null. */
  savedAt: number | null
}

/** Why the session stops (`stop()`): the watch's idle `ls` / `le` after a save or a discard. */
export type StopReason = 'save' | 'discard' | 'end'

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
  /**
   * Ends the service, removes the notifications, releases the MediaSession / watch. v3: `reason`
   * goes to the watch as the idle `ls` / `le` (contract §10.6), and `nativeSeq` acknowledges the
   * queue: native clears it only when `nativeSeq` covers the last queued command, otherwise it keeps
   * the commands for `restore()` (§4.12, contract §10.3).
   */
  stop(opts?: { reason?: StopReason; nativeSeq?: number }): Promise<void>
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
  /* ── v3 (V3-WORKOUT-UX §6.2) ── */
  /** Re-posts the card from the current frame (the app came to the foreground; a setting changed): no state change. */
  refreshCard(): Promise<{ liveCard: LiveCard }>
  /** Opens the system's Live Updates page for Spotter (falls back to its notification settings). */
  openPromotionSettings(): Promise<{ opened: boolean }>
  /** Opens the system settings (the Samsung lock-screen tip: no public intent opens the lock-screen style). */
  openSettings(): Promise<{ opened: boolean }>
  /** What native holds (process restart, native save). Never rejects: nothing held → empty. */
  restore(): Promise<RestoredSession>
  /** The card's rendering changed (`liveCard`). */
  addCardListener(cb: (e: { liveCard: LiveCard }) => void): Promise<WorkoutSessionListener>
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
    return { notifications: 'denied', promoted: 'unsupported', liveCard: 'none' }
  },
  async refreshCard() {
    return { liveCard: 'none' }
  },
  async openPromotionSettings() {
    return { opened: false }
  },
  async openSettings() {
    return { opened: false }
  },
  async restore() {
    return { active: false, pendingSave: false, sessionId: null, plan: null, snapshot: null, commands: [], savedAt: null }
  },
  async addCardListener() {
    return { async remove() {} }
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
  /* ── v3 (V3-WORKOUT-UX §2.8; still `p: 1`, every key optional) ── */
  /** One tap: the phone takes `log` and `nreps` (the v3 button map). In every non-idle state. */
  ot?: 1
  /** Station memo of the cursor set, in REST · next exercise and GO · intro; at most 24 characters. */
  mm?: string
  /** The set just logged is a record. */
  pr?: 1
  /** Rest states: the reps of the GO target (what START would log). */
  nr?: number
  /** Rest states: the set number of the logged set ("סט 2 · נרשמו 8"). */
  gn?: number
  /** Step key of the set the screen is about: exerciseIndex × 100 + setIndex. Every state with a cursor set (not done). */
  sk?: number
  /* ── Garmin phase 2b (V3-SPEC §5.2, docs/V3-CONTRACTS.md §13.1), every non-idle state ── */
  /** The session id: the phone speaks v3. */
  sid?: string
  /** 1 = the watch records this session (absent = it does not). */
  rec?: 1
  /** 0 = no heart-rate stream (absent = on). */
  hs?: 0
  /** The activity kind when it is not strength ('stretch'). */
  ak?: string
  /** The load in kg of the set `r` describes (absent for bodyweight, an assisted load and DONE). */
  wkg?: number
  /* ── phase 4, stretch auto pace (docs/V3-CONTRACTS.md §14.3), auto-paced non-DONE states only ── */
  au?: 1
  /** The side of the step `sk` names. */
  lr?: 'l' | 'r'
  /** That step's sub-cue offsets, seconds. */
  cu?: number[]
  /** Paused: `el` / `rl` are frozen at the pause. */
  pz?: 1
  /** A side switch: the countdown between two holds of one item (or, in a hold, the next hold is the same item). */
  sw?: 1
  /** In a hold: the next hold's side. */
  nlr?: 'l' | 'r'
  /** In a hold: the countdown after it, seconds. */
  nrs?: number
  /** In a countdown: the next hold's target, seconds. */
  nd?: number
  /* ── v3 idle after a session ends (docs/V3-CONTRACTS.md §10.6; sent by the companion, not by toWatchState) ── */
  /** The session id that just ended (10 minutes after it). */
  ls?: string
  /** How it ended. */
  le?: 'save' | 'discard'
}

/** Step key of a plan step (`sk`, V3-SPEC §5.2): exerciseIndex × 100 + setIndex. */
export const stepKey = (step: Pick<SessionPlanStep, 'exerciseIndex' | 'setIndex'>) => step.exerciseIndex * 100 + step.setIndex

/** The set id a step key names in the plan, or null (a stale watch: the command is dropped). */
export function setIdForStepKey(plan: Pick<SessionPlan, 'steps'> | null | undefined, sk: unknown): string | null {
  if (!plan || typeof sk !== 'number' || !Number.isInteger(sk) || sk < 0) return null
  return plan.steps.find((x) => stepKey(x) === sk)?.setId ?? null
}

/**
 * watch → phone: a button press. c: start | finish | skip (= end rest) | reps (v = absolute) | undo | end.
 * v3 (only after a state with `ot`): log (START: LOG of the set `sk` names) and nreps (UP / DOWN in
 * GO: v = the GO target's absolute reps for the set `sk`).
 * Phase 4 (only after a state with `au`, V3-CONTRACTS §14.3): pause, resume, hold (v = the hold's
 * new total seconds for the set `sk`), ae / as (the hold / countdown of the set `sk` reached 0).
 */
export interface WatchCommandMessage {
  t: 'cmd'
  p: 1
  c: 'start' | 'finish' | 'skip' | 'reps' | 'undo' | 'end' | 'log' | 'nreps' | 'pause' | 'resume' | 'hold' | 'ae' | 'as'
  v?: number
  /** The `rv` of the state the watch showed. */
  rv: number
  /** v3 `log` / `nreps` (phase 4: `hold`, `ae`, `as`): the step key of the set the watch showed. */
  sk?: number
  /** `hold`: the phase the +10 s was pressed in ('w' hold, 'r' countdown); absent from an older watch app. */
  ph?: 'w' | 'r'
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

/**
 * How the phone turns a watch command into a queued native command (seq / at assigned by the
 * queue). `log` / `nreps` name their set by `sk`, mapped through the plan: a key the plan does not
 * know (a stale watch) drops the command, so it can never log another set.
 */
export function watchCommandToNative(msg: WatchCommandMessage, plan?: Pick<SessionPlan, 'steps'> | null): Pick<NativeCommand, 'c' | 'v' | 'id' | 'r' | 'ph'> | null {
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
    case 'log': {
      const id = setIdForStepKey(plan, msg.sk)
      return id ? { c: 'log', id } : null
    }
    case 'nreps': {
      const id = setIdForStepKey(plan, msg.sk)
      return id && typeof msg.v === 'number' && Number.isFinite(msg.v) && msg.v >= 0 ? { c: 'next', id, r: Math.round(msg.v) } : null
    }
    case 'pause':
    case 'resume':
      return { c: msg.c }
    case 'hold': {
      const id = setIdForStepKey(plan, msg.sk)
      if (!id || typeof msg.v !== 'number' || !Number.isFinite(msg.v) || msg.v < 1) return null
      return msg.ph === 'w' || msg.ph === 'r' ? { c: 'setHold', id, v: Math.round(msg.v), ph: msg.ph } : { c: 'setHold', id, v: Math.round(msg.v) }
    }
    case 'ae':
    case 'as': {
      // The step key in `sk`, or in `v` as V3-SPEC §5.4's table has it (WorkoutWatch.parse too).
      const id = setIdForStepKey(plan, msg.sk ?? msg.v)
      return id ? { c: msg.c === 'ae' ? 'autoEnd' : 'autoStart', id } : null
    }
    default:
      return null
  }
}
