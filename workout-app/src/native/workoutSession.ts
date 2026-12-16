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
  /** Exercise name in every language (notification uses `plan.locale`, watch `plan.watchLanguage`). */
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
  /** Pre-rendered load in the user's units: "80 kg" / "80 ק״ג" / "82,5 kg", "12 kg/hand", "+5 kg", "" when none. */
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
  /* ── 3.2.0 (D71) ── */
  /** The watch counts this set's reps by this movement class (src/data/repMotion.ts). Absent = not counted. */
  mv?: number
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
  /** The watch's language (3.2, D76): the app's, or 'en' with Settings.watchEnglish. Sent to the watch as `lg`. */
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
  /* ── 3.2.0 (docs/V3-CONTRACTS.md §13.1; DECISIONS D56, D57) ── */
  /** Settings.restCountUp / restShowTotal as the watch's `rd` bits: 1 counts up, 2 shows the total. Absent = 0. */
  restDisplay?: number
  /** Settings.watchFields as the watch's codes, in order (`wf`, core/watchFields.ts). Absent: not sent, the watch keeps its own. */
  watchFields?: number[]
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
  /** 3.2.0 (D57): the rest display, bit 1 counts up, bit 2 shows the total (absent = 0, the time left alone). */
  rd?: number
  /** 3.2.0 (D56): the watch fields' codes, in order (absent: the watch keeps the last list it had). */
  wf?: number[]
  /** 3.2 (D76): the language of the watch's own words, the plan's `watchLanguage`. Every non-idle state, never in `nn`. */
  lg?: Locale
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

/**
 * D38, watch sync v4 (design §5.3): the state with the keys only a device at level ≥ 4 receives
 * (`stripWatchV4` below). Kept apart from WatchStateMessage until the companion and the watch app
 * send and read them (the protocol-keys test of workoutSession.android.test.ts lists those).
 */
export interface WatchStateV4 extends WatchStateMessage {
  /** 1: the phone speaks sync v4. Every v4 state. */
  cy?: 1
  /** The phase start, phone session ms (`phaseStartedAt − plan.startedAt`): a cursor set, not DONE. */
  ps?: number
  /** Rest with an end: the rest end, session ms. */
  re?: number
  /** Auto pace, paused: the pause, session ms. */
  pu?: number
  /** Manual pace, the preview of the state after the cursor set is done (READY, REST, WORKING). */
  nn?: WatchNextPreview
  /** Manual pace, 3.2.0 (D71): the cursor set's movement class when the watch counts its reps. */
  mv?: number
  /* added at send by the companion (GarminLink.outgoing, `withWatchSync` below) */
  /** Phone session ms at send. */
  tp?: number
  /** The watch run (`ws`) that `aq` and `ad` refer to. */
  aw?: number
  /** Every entry of `aw` with q ≤ aq is handled (applied or rejected) and in this state (except a deferred undo). */
  aq?: number
  /** The q of an undo the phone accepted but JS must still apply. */
  ad?: number
  /** Echo: the last `t0` received from `aw`, and its receipt time in session ms. */
  tw?: number
  tr?: number
}

/**
 * `nn` (design §5.3): what the screen shows once the cursor set is done, taken from the state the
 * phone's own logic reaches (TAP if not working, then TAP; `toWatchState`). The watch fills in the
 * rest of the REST from its own record (`gn` = its `sn`, `r` = its `r`, `sd` + 1, the times from the
 * press). `{ ph: 'done' }` when that set is the last one.
 */
export type WatchNextPreview =
  | { ph: 'done' }
  | (Pick<WatchStateMessage, 'ex' | 'sn' | 'sc' | 'en' | 'w' | 'nr' | 'nx' | 'mm' | 'nd'> & {
      sk: number
      /** The rest after the cursor set, seconds (0: GO at once). */
      rl: number
      /** That set's movement class (D71). */
      mv?: number
    })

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
  /**
   * v3 `log` / `nreps` (phase 4: `hold`, `ae`, `as`): the step key of the set the watch showed.
   * D38: a level-4 watch talking to a phone without sync v4 also puts it on `start` (ignored there).
   */
  sk?: number
  /** `hold`: the phase the +10 s was pressed in ('w' hold, 'r' countdown); absent from an older watch app. */
  ph?: 'w' | 'r'
}

/** watch → phone on app start: asks for a 'state' message. */
export interface WatchHelloMessage {
  t: 'hello'
  p: 1
  /** The watch app's level (3: v3; 4: sync v4). Absent from a v2 watch app. */
  av?: number
  /** D38 (level 4): the watch run id, and the watch's `System.getTimer()` at transmit. */
  ws?: number
  t0?: number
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

/* ───────────────────────── Watch sync v4 (D38, design §5) ───────────────────────── */
// The watch sends one cumulative, acknowledged list of presses (`cs`); the phone applies each entry
// once (by `q`), back-dated to when it was pressed, bound to the set the watch showed and only in the
// phase it was meant for, and answers every batch at once with `aq`. GarminLink / WorkoutSession
// (Java) do this for real; `resolveWatchBatch` is the shared, tested definition (as
// `watchCommandToNative` is for the v3 parse). The fixture's `watch` section
// (features/focus/__fixtures__/liveViewCases.ts) replays it against the Java and watch code.

/** The watch app level of sync v4 (`av` in hello; any message carrying `ws` counts as at least 4). */
export const WATCH_SYNC_LEVEL = 4
/** At most this many entries in one `cs` list (the watch refuses a press beyond it). */
export const WATCH_CS_MAX = 16
/** Back-dating: a press may have waited this long in transit and queues before the phone got it. */
export const WATCH_TRANSIT_MAX_MS = 15_000

/**
 * The state keys only a device at level ≥ 4 receives; GarminLink strips them for an older one
 * (`stripWatchV4`). `nd` is not here: auto pace sends it to every watch (V3-CONTRACTS §14.3); in
 * manual pace it is v4 only, so `stripWatchV4` drops it when the state has no `au`.
 */
export const WATCH_V4_KEYS = ['cy', 'aw', 'aq', 'ad', 'tp', 'tw', 'tr', 'ps', 're', 'pu', 'nn', 'mv'] as const

/** What a v3 watch (level < 4) receives: the state without the v4 keys (GarminLink.outgoing). */
export function stripWatchV4(m: WatchStateV4): WatchStateMessage {
  const out: Record<string, unknown> = { ...m }
  for (const k of WATCH_V4_KEYS) delete out[k]
  if (m.au !== 1) delete out.nd
  return out as unknown as WatchStateMessage
}

/** `c` of a `cs` entry: WorkoutWatch.parse's names, plus `finish` (auto pace's Skip in a hold only). */
export type WatchEntryName = 'start' | 'log' | 'reps' | 'nreps' | 'skip' | 'undo' | 'pause' | 'resume' | 'hold' | 'ae' | 'as' | 'finish'

/**
 * One press of the `cs` list, `[q, c, sk, v, pt, x, pl]`:
 *  - q:  sequence within `ws`, +1 per entry;
 *  - c:  the command;
 *  - sk: the step key of the cursor set the watch SHOWED when pressed; -1 = "the cursor" (degraded);
 *  - v:  reps / nreps: the absolute value; hold: the new total seconds; otherwise 0;
 *  - pt: press time in phone session ms (the watch's `pl + offD`, not clamped), -1 when the watch has no clock;
 *  - x:  undo: 'l' (the logged set) or 's' (the started set); hold: the phase 'w' / 'r'; otherwise '';
 *  - pl: press time on the watch (`System.getTimer()`).
 */
export type WatchEntry = [q: number, c: WatchEntryName, sk: number, v: number, pt: number, x: string, pl: number]

/** watch → phone (level 4, to a phone whose states carry `cy`): every press not yet acknowledged. */
export interface WatchCommandV4Message {
  t: 'cmd'
  p: 1
  /** The watch run id. */
  ws: number
  /** The watch's `System.getTimer()` at transmit (stamped again on every resend). */
  t0: number
  /** The last phone `rv` the watch saw (logs only). */
  rv: number
  /** The phone session the presses were made on. */
  sid: string
  /** At most WATCH_CS_MAX entries, oldest first. */
  cs: WatchEntry[]
}

/**
 * The phone's record of one watch (Java `WatchAck`, persisted per device id): the run `ws` it
 * acknowledges, the last handled `q`, a deferred undo (`dq`, and `dseq` its queued command's seq:
 * it outlives a new run until JS answers it),
 * the time of the last applied watch command (`lastAt`, epoch ms: watch command times never go
 * back) and the echo of the last message (`echoT0` its `t0`, `echoAt` epoch ms received).
 */
export interface WatchAck {
  ws: number
  lastQ: number
  dq: number
  dseq: number
  lastAt: number
  echoT0: number | null
  echoAt: number | null
  /**
   * The run before `ws` (0 = none): a late copy of one of its messages, landing after the new
   * run's first, changes nothing (it must not reset the acks and re-resolve presses already handled).
   */
  pws?: number
}

/** A late message of the run before the acknowledged one (`pws`): it changes nothing. */
export const isWatchRunBefore = (ack: WatchAck | null, ws: number) => ack != null && ack.ws !== ws && !!ack.pws && ack.pws === ws

/**
 * Any message carrying `ws` / `t0` (hello, cmd, hr, rec): a new run resets the acks (`dseq` stays
 * until JS answers) and remembers the one before (`pws`); the echo follows. A late message of that run before changes nothing.
 */
export function watchAckOnMessage(ack: WatchAck | null, ws: number, t0: number | null, receivedAt: number): WatchAck {
  if (ack && isWatchRunBefore(ack, ws)) return { ...ack }
  // `dseq` stays: the undo it names still waits for JS (DONE's undo stays rejected until then)
  const base: WatchAck = ack && ack.ws === ws ? { ...ack } : { ws, lastQ: 0, dq: 0, dseq: ack?.dseq ?? 0, lastAt: ack?.lastAt ?? 0, echoT0: null, echoAt: null, ...(ack ? { pws: ack.ws } : {}) }
  if (t0 != null) {
    base.echoT0 = t0
    base.echoAt = receivedAt
  }
  return base
}

/**
 * The keys the companion adds at send to a level-4 device (GarminLink.outgoing): `tp` (session ms
 * now), `aw` / `aq` (once the device sent a v4 message), `ad` (a deferred undo), `tw` / `tr` (the
 * echo of its last message in this plan).
 */
export function withWatchSync(m: WatchStateV4, plan: Pick<SessionPlan, 'startedAt'>, ack: WatchAck | null, now: number): WatchStateV4 {
  const out: WatchStateV4 = { ...m, tp: now - plan.startedAt }
  if (ack) {
    out.aw = ack.ws
    out.aq = ack.lastQ
    if (ack.dq > 0) out.ad = ack.dq
    if (ack.echoT0 != null && ack.echoAt != null && ack.echoAt >= plan.startedAt) {
      out.tw = ack.echoT0
      out.tr = ack.echoAt - plan.startedAt
    }
  }
  return out
}

/** The phone's cursor as the resolution reads it, after the entries applied so far. */
export interface WatchBatchView {
  phase: FocusPhase
  /** The cursor set (null once done). */
  setId: string | null
  /** Rest: the set just logged (null when none). */
  loggedSetId: string | null
  /** Epoch ms. */
  phaseStartedAt: number
  lastLogAt: number | null
}

/** The phone the batch is applied to (Java: the mirror under one LOCK). */
export interface WatchBatchHost {
  view(): WatchBatchView
  /**
   * Queues and applies one command (`WorkoutMirror.press`, source 'watch'); returns it with its
   * `seq` and whether the state changed. An undo that changes nothing is deferred to JS (`ad`).
   */
  apply(cmd: Omit<NativeCommand, 'seq' | 'source'>): { cmd: NativeCommand; changed: boolean }
}

export interface WatchBatchResult {
  ack: WatchAck
  /** The commands queued, in order (JS replays exactly these). */
  commands: NativeCommand[]
  /** Per new entry in q order: applied (with its back-dated time) or rejected. */
  entries: Array<{ q: number; applied: boolean; at?: number }>
}

const WATCH_ENTRY_NAMES: readonly string[] = ['start', 'log', 'reps', 'nreps', 'skip', 'undo', 'pause', 'resume', 'hold', 'ae', 'as', 'finish']
const isInt = (x: unknown): x is number => typeof x === 'number' && Number.isInteger(x)

/** A well-formed entry (anything else is rejected but still counted in `lastQ`). */
export function isWatchEntry(e: unknown): e is WatchEntry {
  return (
    Array.isArray(e) &&
    e.length >= 7 &&
    isInt(e[0]) &&
    e[0] >= 1 &&
    typeof e[1] === 'string' &&
    WATCH_ENTRY_NAMES.includes(e[1]) &&
    isInt(e[2]) &&
    e[2] >= -1 &&
    typeof e[3] === 'number' &&
    Number.isFinite(e[3]) &&
    isInt(e[4]) &&
    typeof e[5] === 'string' &&
    isInt(e[6])
  )
}

/**
 * One entry against the phone's cursor now (design §5.4): the command it applies as, or null
 * (rejected: an unknown set, another set than the cursor, or the wrong phase). `id(sk)` searches
 * `plan.steps`; `sk` -1 means the cursor and is accepted only for a start in ready / rest and a log
 * in working, so an unbound press can never log a set that was not started. Every command is
 * marked `wg`. Extension of the design's table: an undo of the logged set ('l') with `sk` -1 in
 * DONE (the watch's DONE screen has no set) applies as the plain undo.
 */
export function watchEntryToNative(e: WatchEntry, plan: Pick<SessionPlan, 'steps'>, view: WatchBatchView): Omit<NativeCommand, 'seq' | 'source' | 'at'> | null {
  const [, c, sk, v, , x] = e
  const { phase } = view
  const cursor = view.setId
  const id = sk === -1 ? null : setIdForStepKey(plan, sk)
  const bound = id != null && id === cursor
  const startable = phase === 'ready' || phase === 'rest'
  switch (c) {
    case 'start':
      if (!startable || !cursor) return null
      return sk === -1 || bound ? { c: 'start', id: cursor, wg: 1 } : null
    case 'log':
      if (sk === -1) return phase === 'working' && cursor ? { c: 'log', id: cursor, wg: 1 } : null
      if (!bound || phase === 'done') return null
      return v > 0 ? { c: 'log', id: cursor!, r: Math.round(v), wg: 1 } : { c: 'log', id: cursor!, wg: 1 }
    case 'reps':
      return phase === 'rest' && bound && view.loggedSetId ? { c: 'reps', id: view.loggedSetId, v, wg: 1 } : null
    case 'nreps':
      return bound && v >= 0 ? { c: 'next', id: cursor!, r: Math.round(v), wg: 1 } : null
    case 'skip':
      return phase === 'rest' && bound ? { c: 'endRest', id: cursor!, wg: 1 } : null
    case 'undo':
      if (x === 's') return phase === 'working' && bound ? { c: 'undo', id: cursor!, uk: 'start', wg: 1 } : null
      if (x !== 'l') return null
      if (sk === -1) return phase === 'done' ? { c: 'undo', wg: 1 } : null
      return phase === 'rest' && bound && view.loggedSetId ? { c: 'undo', id: view.loggedSetId, wg: 1 } : null
    case 'finish':
      return phase === 'working' && bound ? { c: 'finish', id: cursor!, wg: 1 } : null
    case 'pause':
    case 'resume':
      return bound ? { c: c, wg: 1 } : null
    case 'hold': {
      if (!bound || v < 1) return null
      const cmd: Omit<NativeCommand, 'seq' | 'source' | 'at'> = { c: 'setHold', id: cursor!, v: Math.round(v), wg: 1 }
      if (x === 'w' || x === 'r') cmd.ph = x
      return cmd
    }
    case 'ae':
    case 'as':
      return bound ? { c: c === 'ae' ? 'autoEnd' : 'autoStart', id: cursor!, wg: 1 } : null
  }
  return null
}

/**
 * WorkoutSession.pressWatchBatch (design §5.4–5.6): one batch, under one lock, answered by one
 * forced reply (the caller sends `withWatchSync(state, plan, result.ack, receivedAt)`).
 *  1. The run: a new `ws` resets `lastQ` and `dq` (`dseq` stays until JS answers the undo) and
 *     keeps the old one as `pws`; a late message of that run before changes nothing. The echo is
 *     the message's `t0`.
 *  2. A message for another session (`sid`): every entry is rejected, and still acknowledged.
 *  3. Entries with q > lastQ, in q order, each q once (a repeat in the message is skipped); a
 *     malformed one is rejected and counted.
 *  4. Back-dating, per entry i (R = receivedAt, epoch ms):
 *       age = max(0, t0 − pl) (32-bit difference; 0 without t0); hi = R − age; lo = hi − WATCH_TRANSIT_MAX_MS
 *       raw = pt ≠ -1 ? startedAt + pt : hi   (a watch clock behind the phone may give pt < 0 near the start)
 *       over = max(0, max over the new entries of raw − R)   (one shift for the batch)
 *       floor = max(phaseStartedAt, lastLogAt ?? 0, ack.lastAt, startedAt)   (read after i−1)
 *       at = max(max(lo, floor), min(raw − over, hi))   (the lower bound wins: never before floor)
 *  5. A valid entry is applied (`wg`), and `ack.lastAt = at`; a valid undo that changes nothing
 *     natively is deferred: `dq = q`, `dseq` = its seq. An undo that names no set (DONE's) is
 *     rejected while one waits for JS (`dseq`, in this run or the one before). After every entry
 *     `lastQ = q`.
 */
export function resolveWatchBatch(
  plan: Pick<SessionPlan, 'sessionId' | 'startedAt' | 'steps'>,
  msg: WatchCommandV4Message,
  ctx: { ack: WatchAck | null; receivedAt: number },
  host: WatchBatchHost,
): WatchBatchResult {
  const R = ctx.receivedAt
  // A late copy of the run before's message: its presses were handled before that run ended (a
  // run with presses pending keeps its ws), and the screen they were made on is gone.
  if (isWatchRunBefore(ctx.ack, msg.ws)) return { ack: { ...ctx.ack! }, commands: [], entries: [] }
  const ack = watchAckOnMessage(ctx.ack, msg.ws, isInt(msg.t0) ? msg.t0 : null, R)
  const commands: NativeCommand[] = []
  const entries: WatchBatchResult['entries'] = []
  const list = (Array.isArray(msg.cs) ? msg.cs : []) as unknown[]
  const qOf = (e: unknown): number | null => (Array.isArray(e) && isInt(e[0]) && e[0] >= 1 ? e[0] : null)
  const fresh = list.filter((e) => (qOf(e) ?? 0) > ack.lastQ).sort((a, b) => qOf(a)! - qOf(b)!)
  const t0 = isInt(msg.t0) ? msg.t0 : null
  const timing = (e: WatchEntry) => {
    // How long the press waited on the watch before this transmit: a difference of two readings
    // of its 32-bit timer (`| 0` wraps like it; Java: `(int) (t0 - pl)`). Unknown without t0: 0.
    const age = t0 == null ? 0 : Math.max(0, (t0 - e[6]) | 0)
    const hi = R - age
    return { hi, lo: hi - WATCH_TRANSIT_MAX_MS, raw: e[4] !== -1 ? plan.startedAt + e[4] : hi }
  }
  const valid = fresh.filter(isWatchEntry)
  const over = Math.max(0, ...valid.map((e) => timing(e).raw - R))
  const sameSession = msg.sid === plan.sessionId
  for (const raw of fresh) {
    const q = qOf(raw)!
    // A q repeated inside this message: handled already (each q at most once).
    if (q <= ack.lastQ) continue
    let applied = false
    let at: number | undefined
    if (sameSession && isWatchEntry(raw)) {
      const view = host.view()
      const cmd = watchEntryToNative(raw, plan, view)
      // DONE's undo names no set: while an undo waits for JS (`dseq`, even from the run before a
      // watch restart), a second one would undo a second set the watch never showed undone (the
      // first was pressed on the same screen).
      if (cmd && !(cmd.c === 'undo' && cmd.id == null && ack.dseq > 0)) {
        const t = timing(raw)
        const floor = Math.max(view.phaseStartedAt, view.lastLogAt ?? 0, ack.lastAt, plan.startedAt)
        at = Math.max(Math.max(t.lo, floor), Math.min(t.raw - over, t.hi))
        const r = host.apply({ ...cmd, at })
        commands.push(r.cmd)
        applied = true
        ack.lastAt = at
        if (cmd.c === 'undo' && !r.changed) {
          ack.dq = q
          ack.dseq = r.cmd.seq
        }
      }
    }
    entries.push(applied ? { q, applied, at } : { q, applied })
    ack.lastQ = q
  }
  return { ack, commands, entries }
}

/** A JS snapshot was accepted (`WorkoutMirror.update`): a deferred undo it covers is done (forced push). */
export function watchAckOnSnapshot(ack: WatchAck, nativeSeq: number): { ack: WatchAck; push: boolean } {
  if (ack.dseq > 0 && nativeSeq >= ack.dseq) return { ack: { ...ack, dq: 0, dseq: 0 }, push: true }
  return { ack, push: false }
}
