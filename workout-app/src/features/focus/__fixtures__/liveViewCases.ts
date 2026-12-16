/**
 * The cases of `liveView.json` (V3-WORKOUT-UX §2.1, contract docs/V3-CONTRACTS.md §11.3): every
 * display state and flag of §2.2, each reached through the real machine (events from a fresh
 * focus state) and converted with `toSessionPlan` / `toSnapshot`, so the fixture carries exactly
 * what native receives. `expect` holds the hand-written facts of each case; the JSON file holds
 * the full output, which `WorkoutLiveViewTest` compares key for key.
 *
 * Regenerate after changing a case or the selector:
 *   UPDATE_FIXTURES=1 npx vitest run src/features/focus/liveView.test.ts
 *
 * Sections of liveView.json: `plans` (SessionPlan by key), `cases` (LIVE_VIEW_CASES), `presses`
 * (PRESS_CASES), `pressesV4` (PRESS_CASES_V4: the D38 `wg` / `uk` / END_REST id, replayed exactly
 * like `presses`) and `watch` (D38 sync v4, design §10.2), whose shape is below.
 *
 * ── `watch` ── { about, constants, cases }. constants: OFF, WS, WATCH_DONE_GUARD_MS (3000),
 * WATCH_START_GUARD_MS (2000), WATCH_EXPECT_MS (8000), WATCH_CS_MAX (16), WATCH_TRANSIT_MAX_MS
 * (15000), DISPLAY_KEYS, PREDICTED_KEYS. Times: the plans start at T0, so phone session ms =
 * epoch − T0; watch ms = session ms − OFF. One case (WATCH_CASES):
 *
 *   id, name        "WC1", what it shows
 *   legacy          true: a 3.0.1 phone (states without `cy`; the watch sends legacy `cmd`s). No
 *                   batches: the phone side is the pushed states. Java skips these cases.
 *   phoneOnly       true: no presses; batches[0].msg was written by hand. The watch side skips it.
 *   plan, snapshot  the SessionPlan (a key of `plans`) and SessionSnapshot the phone holds when the
 *                   first batch arrives: WorkoutMirror.start(plan, snapshot), its undo stack empty
 *   ack             the phone's WatchAck for this watch before the first batch (null: legacy):
 *                   { ws, lastQ, dq, dseq, lastAt (epoch ms), echoT0 (watch ms), echoAt (epoch ms) }
 *   off             the watch's offD (session ms − watch ms), converged; a wrong clock differs from OFF
 *   ws, q0          the watch run id and the q of its first entry
 *   state           the state the watch shows before the presses (v4: as sent, with tp / aw / aq / tw / tr)
 *   presses         [{ b, at }]  b: start | lap | up | down | menu:done ("Set N already done") |
 *                   menu:undo | menu:cancel ("Cancel set N") | menu:endRest;  at: watch ms
 *   trace           per press { b, at, pt (= at + off), act, blocked, entry, display }; act: start |
 *                   done | already | reps | nreps | skip | undo | cancel | confirm | hint | none |
 *                   stale (a menu item no longer valid); entry: the cs entry or legacy cmd, or null
 *   sent            v4: the `cs` of the last message built ([q, c, sk, v, pt, x, pl]); legacy: every cmd
 *   blocked         indexes of the presses that gave nope (nothing sent)
 *   display         the watch's record after the last press: DISPLAY_KEYS, null = absent, `ph` the
 *                   phase name (Proto.PH_* on the watch), `rk` 0 = degraded REST (rest "--")
 *   batches         what the phone received, in order: { receivedAt (epoch ms), msg, commands (the
 *                   NativeCommands queued: back-dated `at`, `wg`, `uk`, `seq`), entries ([{ q,
 *                   applied, at? }]), ack (after), reply (the forced reply, sent at receivedAt) }
 *   phone_after     the last batch's reply, or null
 *   js              null, or an undo the mirror deferred (`ad`): JS replays `commands` (NATIVE at
 *                   `at`), sends `plan` + `snapshot`; the phone's ack becomes `ack` and it pushes `push`
 *   inbox           every state the watch received after `state`, in arrival order: { at (watch ms),
 *                   state, ignored, override, undo (null | "undone" | "not undone"), display (after) }
 *   override        some inbox state gave the override buzz
 *   gap             max |display.ps − phone_after.ps|, |display.re − phone_after.re| in ms (a card
 *                   press first, or a wrong watch clock; the watch slews it)
 *
 * Who replays it:
 *  - vitest (liveView.test.ts): the hand-written `expect` of each case; the prediction equals
 *    `phone_after` on PREDICTED_KEYS unless the case is listed as differing; JS replaying the
 *    commands (NATIVE) reaches the mirror's state.
 *  - Java (lane N2, WorkoutWatchSyncTest), cases without `legacy`: start a mirror from `plan` and
 *    `snapshot`, set the ack, run pressWatchBatch(msg, receivedAt) per batch; compare the commands,
 *    the ack and the reply key for key (all but ts, wt, rv); then `js` (accept, compare `push`).
 *  - The watch (lanes W2a / W2b, Node), cases without `phoneOnly`: Sync with `ws` / `q0`, Clock with
 *    offD = `off`, Cycle from display(`state`); replay `presses` and compare `trace`, `sent`,
 *    `blocked`, `display`; then each `inbox` state by design §8 (§6.8 for `legacy`).
 */
import type { ExerciseMemoItem, SessionExercise, WorkoutSet } from '@/core/types'
import {
  WATCH_CS_MAX,
  WATCH_TRANSIT_MAX_MS,
  resolveWatchBatch,
  stepKey,
  stripWatchV4,
  watchAckOnSnapshot,
  withWatchSync,
  type SessionPlan,
  type SessionSnapshot,
  type WatchAck,
  type WatchBatchHost,
  type WatchBatchResult,
  type WatchCommandMessage,
  type WatchCommandV4Message,
  type WatchEntry,
  type WatchEntryName,
  type WatchNextPreview,
  type WatchStateV4,
} from '@/native/workoutSession'
import { LAST10_MS, LATE_MS, LIVE_VIEW_KEYS, liveView, type LiveView } from '../liveView'
import {
  LOG_GUARD_MS,
  SET_GUARD_MS,
  START_GUARD_MS,
  buildPlan,
  focusReducer,
  initFocusState,
  nativeToEvent,
  type FocusEvent,
  type FocusPlan,
  type FocusState,
  type FocusValues,
  type LogSource,
  type NativeCommand,
} from '../machine'
import { toSessionPlan, toSnapshot, toWatchState, type SessionPlanOptions, type SnapshotExtras } from '../sessionPlan'

export const T0 = 1_750_000_000_000
/** The rest after the warm-up of the strength plan ends here (logged at T0 + 30 s, 120 s rest). */
const E = T0 + 150_000

const se = (id: string, restSec: number, group: string | null = null): SessionExercise => ({ id, exerciseId: id, repMin: 8, repMax: 12, restSec, supersetGroup: group })
const row = (id: string, seId: string, index: number, kind: WorkoutSet['kind'] = 'normal'): WorkoutSet => ({
  id,
  sessionId: 's',
  sessionExerciseId: seId,
  exerciseId: seId,
  index,
  kind,
  weightKg: null,
  reps: null,
  done: false,
  completedAt: 0,
  createdAt: 0,
})
const v = (weightKg: number | null, reps: number | null, durationSec: number | null = null): FocusValues => ({ weightKg, reps, durationSec })

const NAMES: Record<string, { he: string; en: string; fr: string }> = {
  bench: { he: 'לחיצת חזה', en: 'Bench press', fr: 'Bench press' },
  curl: { he: 'כפיפת מרפקים', en: 'Curl', fr: 'Curl' },
  press: { he: 'לחיצת כתפיים', en: 'Shoulder press', fr: 'Shoulder press' },
  row: { he: 'חתירה', en: 'Row', fr: 'Row' },
  fly: { he: 'פרפר', en: 'Fly', fr: 'Fly' },
  dip: { he: 'מקבילים', en: 'Dip', fr: 'Dip' },
  plank: { he: 'פלאנק', en: 'Plank', fr: 'Plank' },
}
const LOG_TYPES: Record<string, 'weight_reps' | 'bodyweight_reps' | 'duration'> = { dip: 'bodyweight_reps', plank: 'duration' }

function plan(id: string, exercises: SessionExercise[], sets: WorkoutSet[], ghosts: Record<string, FocusValues>): FocusPlan {
  return buildPlan({
    session: { id, startedAt: T0 - 600_000, title: 'A', exercises },
    sets,
    exercise: (x) => ({ name: NAMES[x], logType: LOG_TYPES[x] ?? 'weight_reps', perHand: x === 'curl' }),
    ghosts,
  })
}

/** The base plans (FocusPlan); the fixture stores the SessionPlan each case's state produces. */
export const BASE_PLANS = {
  strength: plan(
    'strength',
    [se('bench', 120), se('curl', 90)],
    [row('w1', 'bench', 0, 'warmup'), row('b1', 'bench', 1), row('b2', 'bench', 2), row('c1', 'curl', 0), row('c2', 'curl', 1)],
    { w1: v(40, 8), b1: v(80, 8), b2: v(80, 8), c1: v(12.5, 10), c2: v(12.5, 10) },
  ),
  superset: plan(
    'superset',
    [se('press', 60, 'g'), se('row', 60, 'g')],
    [row('a1', 'press', 0), row('a2', 'press', 1), row('r1', 'row', 0), row('r2', 'row', 1)],
    { a1: v(20, 10), a2: v(20, 10), r1: v(30, 10), r2: v(30, 10) },
  ),
  drop: plan(
    'drop',
    [se('fly', 90), se('dip', 90)],
    [row('f1', 'fly', 0), row('f2', 'fly', 1, 'drop'), row('d1', 'dip', 0)],
    { f1: v(15, 12), f2: v(10, 12), d1: v(0, 10) },
  ),
  timed: plan(
    'timed',
    [se('plank', 60), se('bench', 120)],
    [row('p1', 'plank', 0), row('p2', 'plank', 1), row('b1', 'bench', 0)],
    { p1: v(null, null, 45), p2: v(null, null, 45), b1: v(80, 8) },
  ),
  /** Stretch auto pace (V3-CONTRACTS §14): calf right / left (30 s, 3 s between sides), then pec; 5 s get-ready. */
  stretch: buildPlan({
    session: {
      id: 'stretch',
      startedAt: T0 - 60_000,
      title: 'Cool-down',
      exercises: [
        { ...se('calf', 3), repMin: 30, repMax: 30, pace: 'auto', holdSec: 30, transitionSec: 5 },
        { ...se('pecs', 3), repMin: 30, repMax: 30, pace: 'auto', holdSec: 30, transitionSec: 5 },
      ],
    },
    sets: [
      { ...row('cR', 'calf', 0), durationSec: 30, side: 'right' },
      { ...row('cL', 'calf', 1), durationSec: 30, side: 'left' },
      { ...row('s1', 'pecs', 0), durationSec: 30 },
    ],
    exercise: (x) => ({
      name: x === 'calf' ? { he: 'מתיחת שוק', en: 'Calf stretch', fr: 'Calf stretch' } : { he: 'מתיחת חזה', en: 'Pec stretch', fr: 'Pec stretch' },
      logType: 'duration' as const,
      perSide: x === 'calf',
      hold: { defaultSec: 30 },
    }),
    ghosts: {},
  }),
} satisfies Record<string, FocusPlan>
export type BasePlanKey = keyof typeof BASE_PLANS

const MEMOS = new Map<string, ExerciseMemoItem[]>([
  ['bench', [{ key: 'מושב', value: '3' }, { key: 'אחיזה', value: 'רחבה' }]],
  ['curl', [{ key: 'כבל', value: 'נמוך' }]],
  ['row', [{ key: 'ידית', value: 'V' }]],
])

export const PLAN_OPTIONS: SessionPlanOptions = {
  units: 'kg',
  locale: 'he',
  watchLanguage: 'en',
  mediaControl: true,
  garmin: true,
  notificationStyle: 'auto',
  garminRecord: true,
  earbudChime: true,
  weekNo: 3,
  memos: MEMOS,
  incrementKg: [2.5, 1],
}

export interface LiveViewCase {
  name: string
  plan: BasePlanKey
  /** Applied in order to `initFocusState(plan, T0)`. */
  events: FocusEvent[]
  now: number
  extras?: SnapshotExtras
  /** A state the machine does not produce yet (phase 4 auto pace) or a malformed one. */
  snapshot?: Partial<SessionSnapshot>
  /** Drops `exerciseSets` (an older JS build): the `intro` fallback. */
  noExerciseSets?: boolean
  /** The hand-written facts (a subset of the output). */
  expect: Partial<LiveView>
}

const TAP = (at: number): FocusEvent => ({ type: 'TAP', at })
/** 3.0.1: the start-then-done cycle's TAP from a surface (the card, the app, the watch's LAP). */
const TAPS = (at: number, setId: string, source: LogSource): FocusEvent => ({ type: 'TAP', at, setId, source })
const AUTO = (at: number, setId: string, edge: 'end' | 'start'): FocusEvent => ({ type: 'AUTO', at, setId, edge })
/** Stretch plan: the get-ready from T0, the right calf held T0 + 5 s → T0 + 35 s, 3 s to the left side. */
const PREP: FocusEvent[] = [{ type: 'PREPARE', at: T0 }]
const CALF_R = [...PREP, AUTO(T0 + 5_000, 'cR', 'start'), AUTO(T0 + 35_000, 'cR', 'end')]
const LOG = (at: number, setId?: string, more: { reps?: number; source?: 'app' | 'notification' | 'watch' | 'media' } = {}): FocusEvent => ({ type: 'LOG', at, setId, ...more })
/** Strength plan: the warm-up started at T0 and logged at T0 + 30 s; the rest runs to E. */
const W1 = [TAP(T0), TAP(T0 + 30_000)]
/** Strength plan: w1, then b1 and b2 logged in one step each (b2's rest to c1 ends at T0 + 450 s). */
const BENCH_DONE = [...W1, LOG(T0 + 200_000, 'b1'), LOG(T0 + 330_000, 'b2')]
const NONE = { last10: false, late: false, intro: false, nextExercise: false, started: false, superset: false, drop: false, paused: false, pr: false }

export const LIVE_VIEW_CASES: LiveViewCase[] = [
  /* ── GO from ready, GO · started ── */
  { name: 'GO · intro: ready on the first set', plan: 'strength', events: [], now: T0 + 5_000, expect: { ...NONE, state: 'go', setId: 'w1', loggedSetId: null, intro: true, lastSet: false, go: { reps: 8, weightKg: 40 }, goAt: T0, justLogged: false, restLeftMs: null, lateMs: null } },
  { name: 'GO · started: a reps set started with LAP', plan: 'strength', events: [TAP(T0)], now: T0 + 23_000, expect: { ...NONE, state: 'go', started: true, intro: true, setId: 'w1', go: { reps: 8, weightKg: 40 }, goAt: T0 } },
  { name: 'WORKING: a reps set in auto pace', plan: 'strength', events: [TAP(T0)], now: T0 + 23_000, snapshot: { pace: 'auto' }, expect: { ...NONE, state: 'working', setId: 'w1', go: null, goAt: null } },
  { name: 'GO · started: justLogged right after a LAP start from the rest', plan: 'strength', events: [...W1, TAP(T0 + 31_000)], now: T0 + 31_500, expect: { ...NONE, state: 'go', started: true, setId: 'b1', loggedSetId: null, justLogged: true, go: { reps: 8, weightKg: 80 }, goAt: T0 + 31_000 } },
  { name: 'GO · intro: ready after skipping to the next exercise', plan: 'strength', events: [{ type: 'SKIP_EXERCISE', at: T0 + 1_000 }], now: T0 + 2_000, expect: { state: 'go', setId: 'c1', intro: true, late: false, go: { reps: 10, weightKg: 12.5 } } },

  /* ── REST and its clock edges ── */
  { name: 'REST: counting', plan: 'strength', events: W1, now: T0 + 60_000, expect: { ...NONE, state: 'rest', setId: 'b1', loggedSetId: 'w1', restLeftMs: 90_000, go: { reps: 8, weightKg: 80 }, goAt: E, lastSet: false, justLogged: false, lateMs: null } },
  { name: 'REST: just logged (+0 ms)', plan: 'strength', events: W1, now: T0 + 30_000, expect: { state: 'rest', restLeftMs: 120_000, justLogged: true } },
  { name: 'REST: 1999 ms after the log', plan: 'strength', events: W1, now: T0 + 30_000 + LOG_GUARD_MS - 1, expect: { state: 'rest', justLogged: true } },
  { name: 'REST: 2000 ms after the log', plan: 'strength', events: W1, now: T0 + 30_000 + LOG_GUARD_MS, expect: { state: 'rest', justLogged: false } },
  { name: 'REST: 10001 ms left', plan: 'strength', events: W1, now: E - LAST10_MS - 1, expect: { state: 'rest', last10: false, restLeftMs: 10_001 } },
  { name: 'REST · last 10: 10000 ms left', plan: 'strength', events: W1, now: E - LAST10_MS, expect: { state: 'rest', last10: true, restLeftMs: 10_000 } },
  { name: 'REST · last 10: 1 ms left', plan: 'strength', events: W1, now: E - 1, expect: { state: 'rest', last10: true, restLeftMs: 1 } },
  { name: 'REST: the lastLogAt is ahead of the clock', plan: 'strength', events: W1, now: T0 + 60_000, snapshot: { lastLogAt: T0 + 70_000 }, expect: { state: 'rest', justLogged: false } },

  /* ── GO after a rest, late ── */
  { name: 'GO: the rest ends (+0 ms)', plan: 'strength', events: W1, now: E, expect: { ...NONE, state: 'go', setId: 'b1', loggedSetId: 'w1', goAt: E, lateMs: 0, late: false, intro: false, restLeftMs: null, go: { reps: 8, weightKg: 80 } } },
  { name: 'GO: 999 ms after the rest', plan: 'strength', events: W1, now: E + LATE_MS - 1, expect: { state: 'go', late: false, lateMs: 999 } },
  { name: 'GO · late: 1000 ms after the rest', plan: 'strength', events: W1, now: E + LATE_MS, expect: { state: 'go', late: true, lateMs: 1_000 } },
  { name: 'GO · late: 42 s after the rest', plan: 'strength', events: W1, now: E + 42_000, expect: { state: 'go', late: true, lateMs: 42_000 } },
  { name: 'GO: a rest without an end time is GO at once, never late', plan: 'strength', events: W1, now: T0 + 60_000, snapshot: { restEndsAt: null }, expect: { state: 'go', late: false, lateMs: null, goAt: T0 + 30_000, superset: false, drop: false } },

  /* ── The GO target (cursor.next) ── */
  { name: 'REST: the GO target changed (reps and load)', plan: 'strength', events: [...W1, { type: 'SET_NEXT', at: T0 + 40_000, setId: 'b1', reps: 6, weightKg: 82.5 }], now: T0 + 60_000, expect: { state: 'rest', go: { reps: 6, weightKg: 82.5 } } },
  { name: 'GO · late: the GO target changed (reps only)', plan: 'strength', events: [...W1, { type: 'SET_NEXT', at: T0 + 40_000, setId: 'b1', reps: 10 }], now: E + 5_000, expect: { state: 'go', late: true, go: { reps: 10, weightKg: 80 } } },
  { name: 'REST: the GO target without a load', plan: 'strength', events: [...W1, { type: 'SET_NEXT', at: T0 + 40_000, setId: 'b1', weightKg: null }], now: T0 + 60_000, expect: { state: 'rest', go: { reps: 8, weightKg: null } } },
  { name: "REST: a correction of the logged set's reps leaves the GO target", plan: 'strength', events: [...W1, { type: 'SET_REPS', reps: 6, at: T0 + 35_000 }], now: T0 + 60_000, expect: { state: 'rest', go: { reps: 8, weightKg: 80 } } },
  { name: 'REST: a SET_NEXT for another set changes nothing', plan: 'strength', events: [...W1, { type: 'SET_NEXT', at: T0 + 40_000, setId: 'b2', reps: 3 }], now: T0 + 60_000, expect: { state: 'rest', go: { reps: 8, weightKg: 80 } } },

  /* ── LOG and undo ── */
  { name: 'REST: one-step LOG from the card, the rest cut short', plan: 'strength', events: [...W1, LOG(T0 + 60_000, 'b1', { source: 'notification' })], now: T0 + 61_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1', restLeftMs: 119_000, justLogged: true, lastSet: true } },
  { name: 'REST: a LOG for another set changes nothing', plan: 'strength', events: [...W1, LOG(T0 + 60_000, 'b2')], now: T0 + 61_000, expect: { state: 'rest', setId: 'b1', loggedSetId: 'w1', restLeftMs: 89_000, justLogged: false } },
  { name: 'REST: a LOG within 2 s of the last log changes nothing', plan: 'strength', events: [...W1, LOG(T0 + 31_500, 'b1')], now: T0 + 31_900, expect: { state: 'rest', setId: 'b1', loggedSetId: 'w1', justLogged: true } },
  { name: 'REST: an undo resumes the old rest', plan: 'strength', events: [...W1, LOG(T0 + 60_000, 'b1'), { type: 'UNDO', at: T0 + 70_000, setId: 'b1' }], now: T0 + 80_000, expect: { state: 'rest', setId: 'b1', loggedSetId: 'w1', restLeftMs: 70_000, justLogged: false } },
  { name: 'REST: an undo within 2 s of its log changes nothing', plan: 'strength', events: [...W1, LOG(T0 + 60_000, 'b1'), { type: 'UNDO', at: T0 + 61_000, setId: 'b1' }], now: T0 + 61_500, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1' } },
  { name: 'GO · late: an undo after the old rest ended', plan: 'strength', events: [...W1, LOG(T0 + 160_000, 'b1'), { type: 'UNDO', at: T0 + 170_000, setId: 'b1' }], now: T0 + 175_000, expect: { state: 'go', setId: 'b1', loggedSetId: 'w1', late: true, lateMs: 25_000, goAt: E } },
  /* ── 3.0.1: start, then done (§2.6 guards; the press cases below replay them natively too) ── */
  { name: "REST: the card's start within 2 s of the log changes nothing", plan: 'strength', events: [...W1, TAPS(T0 + 30_000 + START_GUARD_MS - 1, 'b1', 'notification')], now: T0 + 32_500, expect: { state: 'rest', setId: 'b1', loggedSetId: 'w1', started: false } },
  { name: "GO · started: the card's start 2000 ms after the log", plan: 'strength', events: [...W1, TAPS(T0 + 30_000 + START_GUARD_MS, 'b1', 'notification')], now: T0 + 33_000, expect: { state: 'go', started: true, setId: 'b1', loggedSetId: null, goAt: T0 + 32_000, justLogged: false } },
  { name: "REST: the app's start within 2 s of the log changes nothing", plan: 'strength', events: [...W1, TAPS(T0 + 30_300, 'b1', 'app')], now: T0 + 31_000, expect: { state: 'rest', setId: 'b1', justLogged: true } },
  { name: "GO · started: the watch's LAP start is exempt from the start guard", plan: 'strength', events: [...W1, TAPS(T0 + 30_300, 'b1', 'watch')], now: T0 + 31_000, expect: { state: 'go', started: true, setId: 'b1', goAt: T0 + 30_300, justLogged: true } },
  { name: 'REST: a start naming another set changes nothing', plan: 'strength', events: [...W1, TAPS(T0 + 60_000, 'b2', 'notification')], now: T0 + 61_000, expect: { state: 'rest', setId: 'b1', loggedSetId: 'w1' } },
  { name: "GO · started: the card's done 2999 ms after its start changes nothing", plan: 'strength', events: [...W1, TAPS(T0 + 60_000, 'b1', 'notification'), LOG(T0 + 60_000 + SET_GUARD_MS - 1, 'b1', { source: 'notification' })], now: T0 + 63_500, expect: { state: 'go', started: true, setId: 'b1', goAt: T0 + 60_000 } },
  { name: "REST: the card's done 3000 ms after its start logs the set", plan: 'strength', events: [...W1, TAPS(T0 + 60_000, 'b1', 'notification'), LOG(T0 + 60_000 + SET_GUARD_MS, 'b1', { source: 'notification' })], now: T0 + 63_500, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1', justLogged: true, restLeftMs: 119_500 } },
  { name: "GO · started: the app's done 2999 ms after its start changes nothing", plan: 'strength', events: [...W1, TAPS(T0 + 60_000, 'b1', 'app'), LOG(T0 + 62_999, 'b1', { source: 'app' })], now: T0 + 63_500, expect: { state: 'go', started: true, setId: 'b1' } },
  { name: "REST: the watch's done 2 s after the card's start", plan: 'strength', events: [...W1, TAPS(T0 + 60_000, 'b1', 'notification'), LOG(T0 + 62_000, 'b1', { source: 'watch' })], now: T0 + 63_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1' } },
  { name: "REST: the watch's 'already done' from REST", plan: 'strength', events: [...W1, LOG(T0 + 60_000, 'b1', { source: 'watch' })], now: T0 + 61_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1', restLeftMs: 119_000 } },
  { name: "GO · superset: the card's start within 2 s of the 0 s transition changes nothing", plan: 'superset', events: [TAP(T0), TAP(T0 + 20_000), TAPS(T0 + 20_300, 'r1', 'notification')], now: T0 + 20_500, expect: { state: 'go', superset: true, started: false, setId: 'r1' } },
  { name: "GO · started: the card's start after a superset's 0 s transition", plan: 'superset', events: [TAP(T0), TAP(T0 + 20_000), TAPS(T0 + 22_000, 'r1', 'notification')], now: T0 + 25_000, expect: { state: 'go', superset: false, started: true, setId: 'r1', goAt: T0 + 22_000 } },
  { name: "WORKING: the card's hold end 2999 ms after its start changes nothing", plan: 'timed', events: [LOG(T0 + 1_000, 'p1', { source: 'notification' }), LOG(T0 + 3_999, 'p1', { source: 'notification' })], now: T0 + 4_500, expect: { state: 'working', setId: 'p1' } },
  { name: 'REST: a record was logged', plan: 'strength', events: W1, now: T0 + 40_000, extras: { setId: 'w1', pr: true }, expect: { state: 'rest', pr: true } },

  /* ── Exercises ── */
  { name: 'REST: the next set is the last of its exercise', plan: 'strength', events: [...W1, LOG(T0 + 200_000, 'b1')], now: T0 + 250_000, expect: { state: 'rest', setId: 'b2', lastSet: true, nextExercise: false } },
  { name: 'REST · next exercise', plan: 'strength', events: BENCH_DONE, now: T0 + 360_000, expect: { ...NONE, state: 'rest', setId: 'c1', loggedSetId: 'b2', nextExercise: true, lastSet: false, go: { reps: 10, weightKg: 12.5 }, restLeftMs: 90_000 } },
  { name: 'GO · intro: the rest into the next exercise ends', plan: 'strength', events: BENCH_DONE, now: T0 + 450_000, expect: { state: 'go', setId: 'c1', intro: true, late: false, lateMs: 0, nextExercise: false } },
  { name: 'GO · intro without exerciseSets: the first set of an exercise', plan: 'strength', events: [], now: T0 + 1_000, noExerciseSets: true, expect: { state: 'go', intro: true } },
  { name: 'GO without exerciseSets: a later set of the logged exercise', plan: 'strength', events: W1, now: E + 1_000, noExerciseSets: true, expect: { state: 'go', setId: 'b1', intro: false } },
  { name: 'DONE: every set logged', plan: 'strength', events: [...BENCH_DONE, LOG(T0 + 460_000, 'c1'), LOG(T0 + 560_000, 'c2')], now: T0 + 561_000, expect: { ...NONE, state: 'done', setId: null, loggedSetId: null, lastSet: false, justLogged: false, go: null, goAt: null, restLeftMs: null, lateMs: null } },
  { name: "DONE: no step at the snapshot's index", plan: 'strength', events: [], now: T0 + 1_000, snapshot: { stepIndex: 99 }, expect: { state: 'done', setId: null } },

  /* ── 0 s transitions: superset and drop set ── */
  { name: 'GO · superset: 0 s transition (+0 s)', plan: 'superset', events: [TAP(T0), TAP(T0 + 20_000)], now: T0 + 20_000, expect: { ...NONE, state: 'go', setId: 'r1', loggedSetId: 'a1', superset: true, intro: true, goAt: T0 + 20_000, lateMs: null, justLogged: true, go: { reps: 10, weightKg: 30 } } },
  { name: 'GO · superset: +1 s, never late', plan: 'superset', events: [TAP(T0), TAP(T0 + 20_000)], now: T0 + 21_000, expect: { state: 'go', superset: true, late: false, lateMs: null, justLogged: true } },
  { name: 'GO · superset: +60 s, never late', plan: 'superset', events: [TAP(T0), TAP(T0 + 20_000)], now: T0 + 80_000, expect: { state: 'go', superset: true, late: false, lateMs: null, justLogged: false } },
  { name: 'REST · next exercise: the rest after a superset round', plan: 'superset', events: [TAP(T0), TAP(T0 + 20_000), LOG(T0 + 40_000, 'r1')], now: T0 + 50_000, expect: { state: 'rest', setId: 'a2', loggedSetId: 'r1', nextExercise: true, restLeftMs: 50_000 } },
  { name: "GO: after a superset round's rest, not intro and not superset", plan: 'superset', events: [TAP(T0), TAP(T0 + 20_000), LOG(T0 + 40_000, 'r1')], now: T0 + 100_000, expect: { state: 'go', setId: 'a2', intro: false, superset: false, late: false, lateMs: 0 } },
  { name: 'GO · drop: 0 s transition (+0 s)', plan: 'drop', events: [TAP(T0), TAP(T0 + 30_000)], now: T0 + 30_000, expect: { ...NONE, state: 'go', setId: 'f2', loggedSetId: 'f1', drop: true, superset: false, lastSet: true, intro: false, lateMs: null, go: { reps: 12, weightKg: 10 } } },
  { name: 'GO · drop: +1 s, never late', plan: 'drop', events: [TAP(T0), TAP(T0 + 30_000)], now: T0 + 31_000, expect: { state: 'go', drop: true, late: false } },
  { name: 'GO · drop: +60 s, never late', plan: 'drop', events: [TAP(T0), TAP(T0 + 30_000)], now: T0 + 90_000, expect: { state: 'go', drop: true, late: false, lateMs: null } },
  { name: 'GO · intro: a bodyweight exercise after the drop set', plan: 'drop', events: [TAP(T0), TAP(T0 + 30_000), LOG(T0 + 45_000, 'f2')], now: T0 + 45_000 + 90_000, expect: { state: 'go', setId: 'd1', intro: true, go: { reps: 10, weightKg: 0 } } },

  /* ── Timed holds ── */
  { name: 'GO · intro: a timed set before its hold', plan: 'timed', events: [], now: T0 + 1_000, expect: { ...NONE, state: 'go', setId: 'p1', intro: true, go: { reps: null, weightKg: null }, goAt: T0 } },
  { name: 'WORKING: a hold', plan: 'timed', events: [TAP(T0)], now: T0 + 10_000, expect: { ...NONE, state: 'working', setId: 'p1', go: null, goAt: null, restLeftMs: null } },
  { name: 'WORKING · paused (auto pace)', plan: 'timed', events: [TAP(T0)], now: T0 + 10_000, snapshot: { pace: 'auto', pausedAt: T0 + 5_000 }, expect: { state: 'working', paused: true } },
  { name: 'WORKING: a LOG within 2 s of the hold start changes nothing', plan: 'timed', events: [TAP(T0), LOG(T0 + 1_000, 'p1')], now: T0 + 1_500, expect: { state: 'working', setId: 'p1' } },
  { name: 'REST: after a hold', plan: 'timed', events: [TAP(T0), TAP(T0 + 47_000)], now: T0 + 50_000, expect: { state: 'rest', setId: 'p2', loggedSetId: 'p1', restLeftMs: 57_000, lastSet: true } },
  { name: 'WORKING: a LOG in a rest starts the next hold', plan: 'timed', events: [TAP(T0), TAP(T0 + 47_000), LOG(T0 + 80_000, 'p2')], now: T0 + 81_000, expect: { state: 'working', setId: 'p2', loggedSetId: null } },

  /* ── Stretch auto pace (V3-CONTRACTS §14) ── */
  { name: 'REST: the get-ready countdown before the first hold (auto pace)', plan: 'stretch', events: PREP, now: T0 + 2_000, expect: { ...NONE, state: 'rest', setId: 'cR', loggedSetId: null, restLeftMs: 3_000, last10: true, goAt: T0 + 5_000 } },
  { name: 'REST · paused: a paused countdown keeps its time left', plan: 'stretch', events: [...PREP, { type: 'PAUSE', at: T0 + 1_000 }], now: T0 + 60_000, expect: { state: 'rest', paused: true, restLeftMs: 4_000, late: false } },
  { name: 'REST · paused: paused at its end it stays REST, never GO', plan: 'stretch', events: [...PREP, { type: 'PAUSE', at: T0 + 5_000 }], now: T0 + 9_000, expect: { state: 'rest', paused: true, restLeftMs: 0 } },
  { name: 'WORKING: an auto-paced hold', plan: 'stretch', events: [...PREP, AUTO(T0 + 5_000, 'cR', 'start')], now: T0 + 10_000, expect: { ...NONE, state: 'working', setId: 'cR', go: null } },
  { name: 'WORKING · paused: an auto-paced hold', plan: 'stretch', events: [...PREP, AUTO(T0 + 5_000, 'cR', 'start'), { type: 'PAUSE', at: T0 + 12_000 }], now: T0 + 40_000, expect: { state: 'working', setId: 'cR', paused: true } },
  { name: 'REST: the side switch after an auto hold', plan: 'stretch', events: CALF_R, now: T0 + 36_000, expect: { state: 'rest', setId: 'cL', loggedSetId: 'cR', restLeftMs: 2_000, nextExercise: false, paused: false } },
  { name: 'REST: the get-ready before the next item', plan: 'stretch', events: [...CALF_R, AUTO(T0 + 38_000, 'cL', 'start'), AUTO(T0 + 68_000, 'cL', 'end')], now: T0 + 70_000, expect: { state: 'rest', setId: 's1', loggedSetId: 'cL', restLeftMs: 3_000, nextExercise: true } },
]

/** A native command as the card, the watch or the music buttons send it (`seq` is assigned in order). */
export type Press = Pick<NativeCommand, 'c' | 'at' | 'source'> & Partial<Pick<NativeCommand, 'id' | 'r' | 'wg' | 'uk'>>

/**
 * 3.0.1 (§2.6): the start-then-done guards, replayed on BOTH sides. JS replays `presses` through the
 * reducer (`NATIVE`), Java through `WorkoutMirror.press` from the same plan and snapshot; both must
 * reach the view in `expect` (WorkoutLiveViewTest `everyPressCase…`).
 */
export interface PressCase {
  name: string
  plan: BasePlanKey
  /** Applied in order to `initFocusState(plan, T0)`: the state the presses start from. */
  events: FocusEvent[]
  presses: Press[]
  now: number
  expect: Partial<LiveView>
}

const P = (c: Press['c'], at: number, id: string, source: Press['source'], more: { r?: number } = {}): Press => ({ c, at, id, source, ...more })

export const PRESS_CASES: PressCase[] = [
  { name: 'card: start, then a bounce 300 ms later on "done" logs nothing', plan: 'strength', events: W1, presses: [P('start', T0 + 60_000, 'b1', 'notification'), P('log', T0 + 60_300, 'b1', 'notification')], now: T0 + 61_000, expect: { state: 'go', started: true, setId: 'b1', goAt: T0 + 60_000 } },
  { name: 'card: done, then a bounce 300 ms later on "start" starts nothing', plan: 'strength', events: W1, presses: [P('start', T0 + 60_000, 'b1', 'notification'), P('log', T0 + 100_000, 'b1', 'notification'), P('start', T0 + 100_300, 'b2', 'notification')], now: T0 + 101_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1', restLeftMs: 119_000 } },
  { name: 'card: start, then done after more than 3 s logs exactly one set', plan: 'strength', events: W1, presses: [P('start', T0 + 60_000, 'b1', 'notification'), P('log', T0 + 63_500, 'b1', 'notification')], now: T0 + 64_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1', justLogged: true } },
  { name: 'card: done 2999 ms after the start does nothing', plan: 'strength', events: W1, presses: [P('start', T0 + 60_000, 'b1', 'notification'), P('log', T0 + 60_000 + SET_GUARD_MS - 1, 'b1', 'notification')], now: T0 + 63_500, expect: { state: 'go', started: true, setId: 'b1' } },
  { name: 'card: "only 7 reps" 3000 ms after the start logs', plan: 'strength', events: W1, presses: [P('start', T0 + 60_000, 'b1', 'notification'), P('log', T0 + 60_000 + SET_GUARD_MS, 'b1', 'notification', { r: 7 })], now: T0 + 63_500, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1' } },
  { name: 'card: start 1999 ms after the log does nothing', plan: 'strength', events: W1, presses: [P('start', T0 + 30_000 + START_GUARD_MS - 1, 'b1', 'notification')], now: T0 + 32_500, expect: { state: 'rest', setId: 'b1', loggedSetId: 'w1' } },
  { name: 'card: start 2000 ms after the log starts the set', plan: 'strength', events: W1, presses: [P('start', T0 + 30_000 + START_GUARD_MS, 'b1', 'notification')], now: T0 + 32_500, expect: { state: 'go', started: true, setId: 'b1', goAt: T0 + 32_000 } },
  { name: 'card: a start naming another set does nothing', plan: 'strength', events: W1, presses: [P('start', T0 + 60_000, 'b2', 'notification')], now: T0 + 61_000, expect: { state: 'rest', setId: 'b1' } },
  { name: "watch: 'already done' logs a set in one press from REST", plan: 'strength', events: W1, presses: [P('log', T0 + 60_000, 'b1', 'watch')], now: T0 + 61_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1', restLeftMs: 119_000 } },
  { name: "watch: 'already done' logs a set in one press from GO", plan: 'strength', events: W1, presses: [P('log', T0 + 200_000, 'b1', 'watch')], now: T0 + 201_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1' } },
  { name: "watch: LAP starts 300 ms after a log (exempt)", plan: 'strength', events: W1, presses: [P('start', T0 + 30_300, 'b1', 'watch')], now: T0 + 31_000, expect: { state: 'go', started: true, setId: 'b1', goAt: T0 + 30_300 } },
  { name: "watch: done 2 s after the card's start (exempt)", plan: 'strength', events: W1, presses: [P('start', T0 + 60_000, 'b1', 'notification'), P('log', T0 + 62_000, 'b1', 'watch')], now: T0 + 63_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1' } },
  { name: "music buttons: a log 2 s after the card's start (exempt)", plan: 'strength', events: W1, presses: [P('start', T0 + 60_000, 'b1', 'notification'), P('log', T0 + 62_000, 'b1', 'media')], now: T0 + 63_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1' } },
  { name: 'card: a superset with a 0 s rest goes from done to start, bounce-safe', plan: 'superset', events: [TAP(T0)], presses: [P('log', T0 + 20_000, 'a1', 'notification'), P('start', T0 + 20_300, 'r1', 'notification'), P('start', T0 + 22_000, 'r1', 'notification'), P('log', T0 + 24_999, 'r1', 'notification')], now: T0 + 25_500, expect: { state: 'go', started: true, setId: 'r1', goAt: T0 + 22_000 } },
  { name: 'card: a hold starts and ends on the same place, 3 s apart at least', plan: 'timed', events: [], presses: [P('log', T0 + 1_000, 'p1', 'notification'), P('log', T0 + 3_999, 'p1', 'notification')], now: T0 + 4_500, expect: { state: 'working', setId: 'p1' } },
  { name: 'card: a hold ended 3000 ms after its start is logged', plan: 'timed', events: [], presses: [P('log', T0 + 1_000, 'p1', 'notification'), P('log', T0 + 4_000, 'p1', 'notification')], now: T0 + 4_500, expect: { state: 'rest', setId: 'p2', loggedSetId: 'p1' } },
  { name: 'card: skip 2.5 s into an auto-paced hold ends it (auto pace keeps the 2 s guard)', plan: 'stretch', events: [...PREP, AUTO(T0 + 5_000, 'cR', 'start')], presses: [P('log', T0 + 7_500, 'cR', 'notification')], now: T0 + 8_000, expect: { state: 'rest', setId: 'cL', loggedSetId: 'cR' } },
  { name: 'card: skip 1999 ms into an auto-paced hold does nothing', plan: 'stretch', events: [...PREP, AUTO(T0 + 5_000, 'cR', 'start')], presses: [P('log', T0 + 5_000 + LOG_GUARD_MS - 1, 'cR', 'notification')], now: T0 + 7_500, expect: { state: 'working', setId: 'cR' } },
]

/** The state after a press case's events and presses (JS: the presses as `NATIVE` replays). */
export function pressState(c: PressCase): { before: FocusState; after: FocusState } {
  const base = BASE_PLANS[c.plan]
  let state = initFocusState(base, T0)
  for (const ev of c.events) state = focusReducer(base, state, ev).state
  const before = state
  for (const p of c.presses) {
    const cmd: NativeCommand = { ...p, seq: state.nativeSeq + 1 }
    state = focusReducer(base, state, { type: 'NATIVE', commands: [cmd], at: p.at }).state
  }
  return { before, after: state }
}

/** The machine's state, plan and snapshot of a case (exactly what the bridge would send). */
export function caseInput(c: LiveViewCase): { plan: SessionPlan; snapshot: SessionSnapshot } {
  const base = BASE_PLANS[c.plan]
  let state = initFocusState(base, T0)
  for (const ev of c.events) state = focusReducer(base, state, ev).state
  const plan = toSessionPlan(base, state, PLAN_OPTIONS)
  if (c.noExerciseSets) delete plan.exerciseSets
  const snapshot: SessionSnapshot = { ...toSnapshot(base, state, c.extras), ...c.snapshot }
  return { plan, snapshot }
}

/** The output as the fixture stores it: every key, in a fixed order. */
export function fixtureView(view: LiveView): LiveView {
  const out = {} as Record<string, unknown>
  for (const k of LIVE_VIEW_KEYS) out[k] = view[k]
  return out as unknown as LiveView
}

/** The whole fixture: identical plans are stored once. */
export function buildLiveViewFixture() {
  const plans: Record<string, SessionPlan> = {}
  const keyOf = new Map<string, string>()
  const cases = LIVE_VIEW_CASES.map((c) => {
    const { plan, snapshot } = caseInput(c)
    const json = JSON.stringify(plan)
    let key = keyOf.get(json)
    if (!key) {
      key = `${c.plan}-${keyOf.size + 1}`
      keyOf.set(json, key)
      plans[key] = plan
    }
    return { name: c.name, plan: key, snapshot, now: c.now, expect: fixtureView(liveView(plan, snapshot, c.now)) }
  })
  const planKey = (plan: SessionPlan, name: BasePlanKey) => {
    const json = JSON.stringify(plan)
    let key = keyOf.get(json)
    if (!key) {
      key = `${name}-${keyOf.size + 1}`
      keyOf.set(json, key)
      plans[key] = plan
    }
    return key
  }
  const pressCase = (c: PressCase) => {
    const base = BASE_PLANS[c.plan]
    const { before, after } = pressState(c)
    const key = planKey(toSessionPlan(base, before, PLAN_OPTIONS), c.plan)
    const view = liveView(toSessionPlan(base, after, PLAN_OPTIONS), toSnapshot(base, after), c.now)
    return { name: c.name, plan: key, snapshot: toSnapshot(base, before), commands: c.presses, now: c.now, expect: fixtureView(view) }
  }
  const presses = PRESS_CASES.map(pressCase)
  const pressesV4 = PRESS_CASES_V4.map(pressCase)
  const watch = buildWatchFixture(planKey)
  return {
    version: 1,
    about: 'Generated from src/features/focus/__fixtures__/liveViewCases.ts (V3-CONTRACTS §11.3). Do not edit by hand.',
    constants: { LOG_GUARD_MS, START_GUARD_MS, SET_GUARD_MS, LAST10_MS, LATE_MS },
    plans,
    cases,
    presses,
    pressesV4,
    watch,
  }
}

/* ═══════════════════════ D38, watch sync v4 (design §10.2): PRESS_CASES_V4 and the `watch` section ═══════════════════════
 * The shape of the `watch` section and who checks what are at the top of this file. */

const PW = (c: Press['c'], at: number, id: string, more: Pick<Press, 'uk'> = {}): Press => ({ c, at, id, source: 'watch', wg: 1, ...more })

/**
 * New presses (fixture `pressesV4`, replayed like `presses`; a separate list so a mirror without
 * `wg` / `uk` / the END_REST id keeps passing `presses` until it learns them).
 */
export const PRESS_CASES_V4: PressCase[] = [
  { name: 'watch v4: a done 1 s after its start logs (wg skips the 3 s guard)', plan: 'strength', events: W1, presses: [PW('start', T0 + 60_000, 'b1'), PW('log', T0 + 61_000, 'b1')], now: T0 + 62_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1', restLeftMs: 119_000 } },
  { name: 'watch v4: "Cancel set" (undo uk start) goes back to the rest it ended', plan: 'strength', events: W1, presses: [PW('start', T0 + 60_000, 'b1'), PW('undo', T0 + 65_000, 'b1', { uk: 'start' })], now: T0 + 66_000, expect: { state: 'rest', setId: 'b1', loggedSetId: 'w1', restLeftMs: 84_000 } },
  { name: 'watch v4: End rest naming another set does nothing', plan: 'strength', events: W1, presses: [PW('endRest', T0 + 40_000, 'b2')], now: T0 + 41_000, expect: { state: 'rest', setId: 'b1', restLeftMs: 109_000 } },
  { name: 'watch v4: End rest naming the cursor set ends the rest', plan: 'strength', events: W1, presses: [PW('endRest', T0 + 40_000, 'b1')], now: T0 + 41_000, expect: { state: 'go', setId: 'b1', restLeftMs: null } },
]

/** The watch cases' plans start at T0, so phone session ms = epoch − T0. */
const atT0 = (p: FocusPlan, sessionId = p.sessionId): FocusPlan => ({ ...p, sessionId, startedAt: T0 })
/** The watch's clock: watch ms = phone session ms − OFF (the watch booted 4 940 s before the session). */
export const OFF = -4_940_000
/** The watch run id (design §5.2: below 2^31) and the run before it. */
export const WS = 482_113_907
const OLD_WS = 481_990_115

/** The display record of the watch (design §6.4), every key; null = absent. */
export const DISPLAY_KEYS = ['ph', 'sk', 'ex', 'sn', 'sc', 'en', 'ec', 'w', 'r', 'nr', 'nx', 'gn', 'sd', 'st', 'mm', 'ps', 're', 'nd', 'k', 'd', 'pr', 'nn', 'pz', 'pu', 'rk'] as const
/** The keys a prediction the phone then confirms already shows (ps / re: `gap`; pr is never predicted). */
export const PREDICTED_KEYS = ['ph', 'sk', 'ex', 'sn', 'sc', 'en', 'ec', 'w', 'r', 'nr', 'nx', 'gn', 'sd', 'st', 'mm', 'nd', 'k', 'd'] as const
/** The watch's own guards (design §6.4): done within 3 s of the set's start; start / "already done" within 2 s of the log. */
export const WATCH_DONE_GUARD_MS = SET_GUARD_MS
export const WATCH_START_GUARD_MS = START_GUARD_MS
/** Legacy mode (design §6.8): a state that predates a press is ignored this long. */
export const WATCH_EXPECT_MS = 8_000

type DisplayKey = (typeof DISPLAY_KEYS)[number]
type Scalar = string | number | null
export type WatchDisplay = { [K in DisplayKey]: K extends 'nn' ? WatchNextPreview | null : Scalar }

export type WatchButton = 'start' | 'lap' | 'up' | 'down' | 'menu:done' | 'menu:undo' | 'menu:cancel' | 'menu:endRest'
export type WatchAct = 'start' | 'done' | 'already' | 'reps' | 'nreps' | 'skip' | 'undo' | 'cancel' | 'confirm' | 'hint' | 'none' | 'stale'

const num = (x: unknown): number | null => (typeof x === 'number' ? x : null)

/** display(S) (design §8 step 5): the record of a phone state; `rk` 1. */
export function displayOf(s: WatchStateV4): WatchDisplay {
  const src = s as unknown as Record<string, unknown>
  const out: Record<string, unknown> = {}
  for (const k of DISPLAY_KEYS) out[k] = src[k] ?? null
  out.rk = 1
  return out as WatchDisplay
}

/** key(d) as a comparison (phase, set, sets done). A degraded record (sk -1) matches any set. */
export function sameKey(a: WatchDisplay, b: WatchDisplay): boolean {
  return a.ph === b.ph && a.sd === b.sd && (a.sk === b.sk || a.sk === -1 || b.sk === -1)
}

const EMPTY = Object.fromEntries(DISPLAY_KEYS.map((k) => [k, null])) as WatchDisplay

/**
 * Cycle's start prediction (design §6.4): READY / REST of that set (or sk -1) → WORKING from `pt`.
 * `mm` is kept: the phone shows the memo in READY / REST only before an exercise's first set, and
 * keeps it while that set runs (the GO screen's intro).
 */
function predictStart(d: WatchDisplay, sk: number, pt: number): WatchDisplay {
  if ((d.ph !== 'ready' && d.ph !== 'rest') || !(d.sk === sk || sk === -1)) return d
  const timed = d.nd != null
  return { ...d, ph: 'working', ps: pt, re: null, r: d.nr ?? d.r, k: timed ? 'time' : null, d: timed ? d.nd : null, nd: null, nr: null, nx: null, gn: null, pr: null }
}

/** Cycle's done prediction: WORKING of that set → the REST `nn` previews, DONE, or the degraded REST. */
function predictDone(d: WatchDisplay, sk: number, pt: number): WatchDisplay {
  if (d.ph !== 'working' || !(d.sk === sk || sk === -1)) return d
  const sd = (num(d.sd) ?? 0) + 1
  const n = d.nn
  if (n && 'ph' in n) return { ...EMPTY, ph: 'done', ex: '', sn: 0, sc: 0, en: d.en, ec: d.ec, w: '', r: 0, sd, st: d.st, rk: 1 }
  // A timed set: the time held, as the phone counts it (whole seconds from the start).
  const ps = num(d.ps)
  const held = d.k === 'time' && ps != null ? Math.max(0, Math.round((pt - ps) / 1000)) : null
  const timed = { k: held != null ? 'time' : null, d: held }
  if (!n) return { ...EMPTY, ph: 'rest', sk: -1, ec: d.ec, gn: d.sn, r: d.r, sd, st: d.st, ps: pt, ...timed, rk: 0 }
  return { ...EMPTY, ph: 'rest', sk: n.sk, ex: n.ex, sn: n.sn, sc: n.sc, en: n.en, ec: d.ec, w: n.w, nr: n.nr ?? null, nx: n.nx ?? null, mm: n.mm ?? null, nd: n.nd ?? null, gn: d.sn, r: d.r, sd, st: d.st, ps: pt, re: pt + n.rl * 1000, ...timed, rk: 1 }
}

/** Cycle.apply(d, e): one entry on the record. An undo is never predicted. */
export function applyEntry(d: WatchDisplay, e: WatchEntry): WatchDisplay {
  const [, c, sk, v, pt] = e
  switch (c) {
    case 'start':
      return predictStart(d, sk, pt)
    case 'log':
      if (d.ph === 'working') return predictDone(d, sk, pt)
      // "Already done": start and done at the same time. A timed set only starts (the phone's LOG
      // in a rest starts the hold, V3-CONTRACTS §11).
      if (d.nd != null) return predictStart(d, sk, pt)
      return predictDone(predictStart(d, sk, pt), sk, pt)
    case 'reps':
      return d.ph === 'rest' && d.sk === sk ? { ...d, r: v } : d
    case 'nreps':
      if (d.sk !== sk) return d
      return d.ph === 'rest' ? { ...d, nr: v } : d.ph === 'ready' ? { ...d, r: v } : d
    case 'skip':
      return d.ph === 'rest' && d.sk === sk && num(d.re) != null && (d.re as number) > pt ? { ...d, re: pt } : d
    default:
      return d
  }
}

/** Cycle.replay(base, pending); replaying an entry twice is the same as once. */
export const replayEntries = (base: WatchDisplay, p: readonly WatchEntry[]): WatchDisplay => p.reduce(applyEntry, base)

/** The press table (press-table.md §1, §3) on this record; `pn` the watch's phone-time now. */
export function watchAction(d: WatchDisplay, b: WatchButton, pn: number, v4: boolean): WatchAct {
  const go = d.ph === 'rest' && d.rk === 1 && (d.re == null || pn >= (d.re as number))
  switch (d.ph) {
    case 'ready':
    case 'rest':
      if (b === 'start' || b === 'lap') return 'start'
      if (b === 'up' || b === 'down') return d.ph === 'rest' && !go ? 'reps' : 'nreps'
      if (b === 'menu:done') return 'already'
      if (b === 'menu:undo') return d.ph === 'rest' && d.gn != null ? 'undo' : 'stale'
      if (b === 'menu:endRest') return d.ph === 'rest' && !go ? 'skip' : 'stale'
      return 'stale'
    case 'working':
      if (b === 'start' || b === 'lap') return 'done'
      if (b === 'menu:cancel') return v4 ? 'cancel' : 'stale'
      return b === 'up' || b === 'down' ? 'none' : 'stale'
    case 'done':
      if (b === 'start') return 'confirm'
      if (b === 'lap') return 'hint'
      if (b === 'menu:undo') return 'undo'
      return b === 'up' || b === 'down' ? 'none' : 'stale'
    default:
      return 'none'
  }
}

interface WatchModel {
  v4: boolean
  nextQ: number
  pending: WatchEntry[]
  undoQ: number
  /** 0 none, 1 sent, 2 deferred (design §6.3). */
  undoState: number
  disp: WatchDisplay
  sid: string | null
  lastTp: number
  /**
   * Clock.tight: a state of this run with the echo of its own `t0` (aw = ws, tw, tr) gave both
   * bounds (exact here). Before that the presses go with pt -1: the phone dates them by their age.
   */
  tight: boolean
  rv: number
  /** Legacy expectation (design §6.8): 1 after a start, 2 after a done, 3 after "already done". */
  exp: { kind: 1 | 2 | 3; sk: number; until: number } | null
}

export interface WatchTraceStep {
  b: WatchButton
  at: number
  pt: number
  act: WatchAct
  blocked: boolean
  entry: WatchEntry | WatchCommandMessage | null
  display: WatchDisplay
}

/** Session.press (design §6.5): the guards, then Sync.add and Cycle.apply (v4) or one legacy `cmd`. */
function pressWatch(m: WatchModel, b: WatchButton, at: number, off: number): WatchTraceStep {
  const pt = at + off
  const d = m.disp
  const act = watchAction(d, b, pt, m.v4)
  const step = (blocked: boolean, entry: WatchTraceStep['entry'] = null): WatchTraceStep => ({ b, at, pt, act, blocked, entry, display: m.disp })
  if (act === 'none' || act === 'confirm' || act === 'hint') return step(false)
  if (act === 'stale') return step(true)
  if (m.undoState >= 1 && act !== 'undo' && act !== 'cancel') return step(true)
  const ps = num(d.ps)
  if (act === 'done' && ps != null && pt - ps < WATCH_DONE_GUARD_MS) return step(true)
  if ((act === 'start' || act === 'already') && d.ph === 'rest' && ps != null && pt - ps < WATCH_START_GUARD_MS) return step(true)
  const sk = num(d.sk) ?? -1
  const c: WatchEntryName = act === 'done' || act === 'already' ? 'log' : act === 'cancel' ? 'undo' : act
  const delta = b === 'down' ? -1 : 1
  const v = act === 'reps' ? (num(d.r) ?? 0) + delta : act === 'nreps' ? (num(d.ph === 'rest' ? d.nr : d.r) ?? num(d.r) ?? 0) + delta : 0
  const x = act === 'undo' ? 'l' : act === 'cancel' ? 's' : ''
  // DONE has no set: its undo names the cursor (-1).
  const esk = act === 'undo' && d.ph === 'done' ? -1 : sk
  if (!m.v4) {
    // Legacy (design §6.8): one `cmd` per press, as Proto.cmd / Proto.cmdSk build it. A done whose set
    // the watch does not know (sk -1, after a degraded REST) goes as `finish` with no sk: a 3.0.1 phone
    // drops a `log` with an unknown sk without a word, and ends only a running set on `finish`.
    const wire = act === 'done' && sk === -1 ? 'finish' : c
    const msg: WatchCommandMessage = { t: 'cmd', p: 1, c: wire as WatchCommandMessage['c'], rv: m.rv }
    if (act === 'reps' || act === 'nreps') msg.v = v
    if (act !== 'reps' && act !== 'undo' && wire !== 'finish') msg.sk = sk
    if (c !== 'undo') m.disp = applyEntry(d, [0, c, sk, v, pt, x, at])
    if (act === 'start' || act === 'done' || act === 'already') m.exp = { kind: act === 'start' ? 1 : act === 'done' ? 2 : 3, sk, until: pt + WATCH_EXPECT_MS }
    return step(false, msg)
  }
  // Sync.add: reps / nreps (and hold) replace their pending value under a new q; at most WATCH_CS_MAX.
  if (c === 'reps' || c === 'nreps') m.pending = m.pending.filter((e) => !(e[1] === c && e[2] === esk))
  if (m.pending.length >= WATCH_CS_MAX) return step(true)
  const e: WatchEntry = [m.nextQ++, c, esk, v, pt, x, at]
  m.pending.push(e)
  m.disp = applyEntry(d, e)
  if (c === 'undo') {
    m.undoQ = e[0]
    m.undoState = 1
  }
  return step(false, e)
}

export interface WatchInboxResult {
  ignored: boolean
  override: boolean
  undo: null | 'undone' | 'not undone'
  display: WatchDisplay
}

/** The state carries the echo of this run's own `t0`: the clock's upper bound. */
const hasEcho = (s: WatchStateV4) => s.tp != null && s.aw === WS && s.tw != null && s.tr != null

/** A phone state reaches the watch (design §8; legacy §6.8). `pn`: the watch's phone-time now. */
function receiveState(m: WatchModel, s: WatchStateV4, pn: number): WatchInboxResult {
  const before = m.disp
  const out = (ignored: boolean, override: boolean, undo: WatchInboxResult['undo'] = null): WatchInboxResult => ({ ignored, override, undo, display: m.disp })
  if (s.cy !== 1) {
    const e = m.exp
    if (e && pn < e.until) {
      // sk -1: the press named no set (degraded REST), so it expects any set.
      const sameSet = e.sk === -1 || s.sk === e.sk
      const stale = (e.kind !== 2 && (s.ph === 'ready' || s.ph === 'rest') && sameSet) || (e.kind !== 1 && s.ph === 'working' && sameSet)
      if (stale) return out(true, false)
    }
    m.exp = null
    m.rv = s.rv
    m.disp = displayOf(s)
    return out(false, e != null && pn >= e.until && !sameKey(before, m.disp))
  }
  m.v4 = true
  // 1. Another session: presses made on the old plan are void.
  if (s.sid != null && s.sid !== m.sid) {
    m.sid = s.sid
    m.tight = hasEcho(s) // a new clock
    m.pending = []
    m.undoQ = 0
    m.undoState = 0
    m.lastTp = s.tp ?? -Infinity
    m.rv = s.rv
    m.disp = displayOf(s)
    return out(false, false)
  }
  // 2. Order.
  if (s.tp != null && s.tp < m.lastTp) return out(true, false)
  if (s.tp != null) m.lastTp = s.tp
  // 3. The clock.
  if (hasEcho(s)) m.tight = true
  m.rv = s.rv
  // 4. Ack.
  let acked: WatchEntry[] = []
  let resolved = false
  if (s.aw === WS && s.aq != null) {
    const aq = s.aq
    acked = m.pending.filter((e) => e[0] <= aq)
    m.pending = m.pending.filter((e) => e[0] > aq)
    if (m.undoState >= 1 && s.ad === m.undoQ) m.undoState = 2
    else if (m.undoState >= 1 && aq >= m.undoQ) {
      m.undoState = 0
      resolved = true
    }
  }
  // 5. Base and replay.
  m.disp = replayEntries(displayOf(s), m.pending)
  // 6. A resolved undo answers with its own feedback; otherwise an acknowledged start, done or skip
  // the phone's state contradicts gives the override.
  if (resolved) return out(false, false, sameKey(before, m.disp) ? 'not undone' : 'undone')
  const cycle = acked.some((e) => e[1] === 'start' || e[1] === 'log' || e[1] === 'skip')
  return out(false, cycle && !sameKey(before, m.disp))
}

/* ── The phone side: the machine as the native mirror runs it ── */

type Ms = number

/** The native mirror over the machine: its undo stack holds only what it applied since the last JS snapshot. */
function mirrorHost(base: FocusPlan, start: FocusState, baseline: number) {
  let s = start
  const host: WatchBatchHost = {
    view: () => {
      const c = s.cursor
      return { phase: c.phase, setId: c.phase === 'done' ? null : c.setId, loggedSetId: c.phase === 'rest' ? (c.logged?.setId ?? null) : null, phaseStartedAt: c.phaseStartedAt, lastLogAt: s.lastLogAt ?? null }
    },
    apply: (cmd) => {
      const full = { ...cmd, seq: s.nativeSeq + 1, source: 'watch' } as NativeCommand
      const ev = nativeToEvent(full, s.cursor.phase)
      // An undo of something the last JS snapshot already holds waits for JS (design §5.4: `ad`).
      const blocked = full.c === 'undo' && s.history.length <= baseline
      const next = ev && !blocked ? focusReducer(base, s, ev).state : s
      const changed = next !== s
      s = { ...next, nativeSeq: full.seq }
      return { cmd: full, changed }
    },
  }
  return { host, state: () => s }
}

export interface WatchCaseSpec {
  id: string
  name: string
  plan: BasePlanKey
  /** The phone's history (epoch ms, from `initFocusState(plan, T0)`, the plan started at T0). */
  events: FocusEvent[]
  /** Session ms the phone sent `state` (and got this run's hello); default: the last event. */
  stateAt?: Ms
  /** `state` has no `nn` (the watch missed it): the degraded chain. */
  noNn?: true
  /** Phone events after `state` was sent and before the first batch (card or app presses). */
  phone?: FocusEvent[]
  /** A new session on the phone before the first batch: its plan id, start and history. */
  newSession?: { id: string; startedAt: number; events: FocusEvent[] }
  /** [button, phone session ms]. */
  presses: Array<[WatchButton, Ms]>
  /** The watch's clock error: its offD is OFF + err. */
  err?: number
  /**
   * The messages the phone gets (default: the last one the watch built, 1.5 s after the last press):
   * the one built after press `after` (default the last press), received at `at` (default that press
   * + 1 500); `lost` never arrives; `dup` is the previous message again.
   */
  batches?: Array<{ after?: number; at?: Ms; lost?: true; dup?: true }>
  /** More phone states: built at `at` from the phone's state then, delivered at `to` (default `at`). */
  pushes?: Array<{ at: Ms; to?: Ms; events?: FocusEvent[] }>
  /** The phone's ack before the first batch (default: after this run's hello at `stateAt`). */
  ack?: WatchAck
  /** JS replays the batches and its snapshot reaches the mirror at this session ms. */
  jsAt?: Ms
  /** A 3.0.1 phone: legacy messages; the phone side is `pushes` (with their events). */
  legacy?: true
  /** A hand-written message (the watch side skips the case). */
  msg?: { cs: Array<[c: WatchEntryName, set: string | null, v: number, pt: Ms]>; at: Ms }
  /** The hand-written facts (design §10.2 "key expectations"). */
  expect: WatchCaseExpect
}

export interface WatchCaseExpect {
  /** `c` of each entry the watch's last message carries (legacy: of each `cmd`). */
  sent?: string[]
  blocked?: number[]
  /** The watch's record after the presses: these keys, plus `set` (its sk). */
  display?: Partial<WatchDisplay> & { set?: string | null }
  /** Per batch entry, in order: applied or rejected. */
  applied?: boolean[]
  /** The phone's reply: these keys (ps / re in session ms), plus `set` (its sk). */
  phone?: Partial<WatchStateV4> & { set?: string }
  override?: boolean
  gap?: number
  /** Per inbox state: ok | ignored | override | undone | not undone. */
  inbox?: string[]
}

const pressAt = (spec: WatchCaseSpec, i: number) => spec.presses[i][1]

/** Runs one case: the watch model, the phone (machine + resolveWatchBatch + toWatchState), the channel. */
export function runWatchCase(spec: WatchCaseSpec) {
  let base = atT0(BASE_PLANS[spec.plan])
  const replay = (b: FocusPlan, s: FocusState, evs: readonly FocusEvent[]) => evs.reduce((st, ev) => focusReducer(b, st, ev).state, s)
  let js = replay(base, initFocusState(base, T0), spec.events)
  const stateAt = spec.stateAt ?? Math.max(0, ...spec.events.map((e) => e.at - T0))
  const off = OFF + (spec.err ?? 0)
  const watchMs = (t: Ms) => t - OFF
  const legacy = spec.legacy === true
  const opts = PLAN_OPTIONS
  let ack: WatchAck = spec.ack ? { ...spec.ack } : { ws: WS, lastQ: 0, dq: 0, dseq: 0, lastAt: 0, echoT0: watchMs(stateAt), echoAt: T0 + stateAt }
  const planOf = (b: FocusPlan, s: FocusState) => toSessionPlan(b, s, opts)
  const stateOf = (b: FocusPlan, s: FocusState, at: Ms, withNn = true): WatchStateV4 => {
    const p = planOf(b, s)
    const m = toWatchState(p, toSnapshot(b, s), T0 + at, withNn ? { plan: b, state: s, opts } : undefined)
    return legacy ? (stripWatchV4(m) as WatchStateV4) : withWatchSync(m, p, ack, T0 + at)
  }
  const state = stateOf(base, js, stateAt, !spec.noNn)
  // The phone when the first batch arrives: the mirror starts from JS's last plan and snapshot.
  js = replay(base, js, spec.phone ?? [])
  if (spec.newSession) {
    base = atT0(BASE_PLANS[spec.plan], spec.newSession.id)
    base = { ...base, startedAt: spec.newSession.startedAt }
    js = replay(base, initFocusState(base, spec.newSession.startedAt), spec.newSession.events)
  }
  const startPlan = planOf(base, js)
  const startSnapshot = toSnapshot(base, js)
  const startAck = spec.legacy ? null : { ...ack }
  const startState = js
  let mirror = mirrorHost(base, js, js.history.length)

  const m: WatchModel = { v4: !legacy, nextQ: 1, pending: [], undoQ: 0, undoState: 0, disp: displayOf(state), sid: state.sid ?? null, lastTp: state.tp ?? -Infinity, tight: hasEcho(state), rv: state.rv, exp: null }
  const trace: WatchTraceStep[] = []
  const built = new Map<number, WatchCommandV4Message>()
  const legacySent: WatchCommandMessage[] = []
  const batches: Array<{ receivedAt: number; msg: WatchCommandV4Message; commands: NativeCommand[]; entries: WatchBatchResult['entries']; ack: WatchAck; reply: WatchStateV4 }> = []
  const inbox: Array<{ at: number; state: WatchStateV4 } & WatchInboxResult> = []
  const natSnaps: SessionSnapshot[] = []
  const jsSnaps: SessionSnapshot[] = []
  const allCommands: NativeCommand[] = []
  const jsBox: { v: null | { commands: NativeCommand[]; at: number; plan: SessionPlan; snapshot: SessionSnapshot; ack: WatchAck; push: WatchStateV4 | null } } = { v: null }

  type Ev = { t: Ms; o: number; n: number; run: () => void }
  const queue: Ev[] = []
  let n = 0
  const schedule = (t: Ms, o: number, run: () => void) => queue.push({ t, o, n: n++, run })
  const deliver = (s: WatchStateV4, at: Ms) => schedule(at, 2, () => inbox.push({ at: watchMs(at), state: s, ...receiveState(m, s, watchMs(at) + off) }))

  const receive = (msg: WatchCommandV4Message, at: Ms) => {
    const R = T0 + at
    const res = resolveWatchBatch(startPlan, msg, { ack, receivedAt: R }, mirror.host)
    ack = res.ack
    allCommands.push(...res.commands)
    const nat = mirror.state()
    const reply = stateOf(base, nat, at)
    batches.push({ receivedAt: R, msg, commands: res.commands, entries: res.entries, ack: { ...ack }, reply })
    natSnaps.push(toSnapshot(base, nat))
    const viaJs = focusReducer(base, startState, { type: 'NATIVE', commands: allCommands, at: R }).state
    jsSnaps.push(toSnapshot(base, viaJs))
    deliver(reply, at)
  }

  spec.presses.forEach(([b, t], i) =>
    schedule(t, 0, () => {
      const st = pressWatch(m, b, watchMs(t), off)
      trace.push(st)
      if (st.blocked || st.entry == null) return
      if (!m.v4) legacySent.push(st.entry as WatchCommandMessage)
      // Protocol.cmdV4: the press times only from a tight clock
      else built.set(i, { t: 'cmd', p: 1, ws: WS, t0: watchMs(t), rv: m.rv, sid: m.sid ?? '', cs: m.pending.map((e) => (m.tight ? [...e] : [e[0], e[1], e[2], e[3], -1, e[5], e[6]]) as WatchEntry) })
    }),
  )
  if (!spec.batches && !legacy && !spec.msg && spec.presses.length > 0) {
    // By default the phone gets the last message the watch built, 1.5 s after the last press.
    const at = pressAt(spec, spec.presses.length - 1) + 1_500
    schedule(at, 1, () => {
      const i = Math.max(-1, ...built.keys())
      if (i >= 0) receive(built.get(i)!, at)
    })
  }
  let prev: WatchCommandV4Message | null = null
  for (const b of spec.batches ?? []) {
    const after = b.after ?? spec.presses.length - 1
    const at = b.at ?? pressAt(spec, after) + 1_500
    schedule(at, 1, () => {
      const msg = b.dup ? prev! : built.get(after)!
      prev = msg
      if (!b.lost) receive(msg, at)
    })
  }
  if (spec.msg) {
    const hand = spec.msg
    const msg: WatchCommandV4Message = {
      t: 'cmd',
      p: 1,
      ws: WS,
      t0: watchMs(hand.at),
      rv: state.rv,
      sid: state.sid ?? '',
      cs: hand.cs.map(([c, set, v, pt], k) => {
        const step = set == null ? null : startPlan.steps.find((x) => x.setId === set)
        return [k + 1, c, step ? stepKey(step) : -1, v, pt, '', watchMs(pt)]
      }),
    }
    schedule(hand.at, 1, () => receive(msg, hand.at))
  }
  for (const p of spec.pushes ?? []) {
    schedule(p.at, 1, () => {
      js = replay(base, mirror.state(), p.events ?? [])
      if (p.events?.length) mirror = mirrorHost(base, js, js.history.length)
      deliver(stateOf(base, mirror.state(), p.at), p.to ?? p.at)
    })
  }
  if (spec.jsAt != null) {
    const at = spec.jsAt
    schedule(at, 1, () => {
      const R = T0 + at
      const after = focusReducer(base, startState, { type: 'NATIVE', commands: allCommands, at: R }).state
      const r = watchAckOnSnapshot(ack, after.nativeSeq)
      ack = r.ack
      mirror = mirrorHost(base, after, after.history.length)
      const push = r.push ? stateOf(base, after, at) : null
      jsBox.v = { commands: [...allCommands], at: R, plan: planOf(base, after), snapshot: toSnapshot(base, after), ack: { ...ack }, push }
      if (push) deliver(push, at)
    })
  }
  while (queue.length > 0) {
    queue.sort((a, b) => a.t - b.t || a.o - b.o || a.n - b.n)
    queue.shift()!.run()
  }

  const display = trace.length > 0 ? trace[trace.length - 1].display : displayOf(state)
  const phoneAfter = batches.length > 0 ? batches[batches.length - 1].reply : null
  const gapOf = (k: 'ps' | 're') => (phoneAfter && num(display[k]) != null && phoneAfter[k] != null ? Math.abs((display[k] as number) - (phoneAfter[k] as number)) : 0)
  const lastBuilt = Math.max(-1, ...built.keys())
  const out = {
    id: spec.id,
    name: spec.name,
    ...(legacy ? { legacy: true } : {}),
    ...(spec.msg ? { phoneOnly: true } : {}),
    plan: startPlan,
    snapshot: startSnapshot,
    ack: startAck,
    off,
    ws: WS,
    q0: 1,
    state,
    presses: spec.presses.map(([b, t]) => ({ b, at: watchMs(t) })),
    trace,
    sent: legacy ? legacySent : lastBuilt >= 0 ? built.get(lastBuilt)!.cs : [],
    blocked: trace.flatMap((s, i) => (s.blocked ? [i] : [])),
    display,
    batches,
    phone_after: phoneAfter,
    js: jsBox.v,
    inbox,
    override: inbox.some((x) => x.override),
    gap: Math.max(gapOf('ps'), gapOf('re')),
  }
  return { out, dev: { natSnaps, jsSnaps, base } }
}
export type WatchCaseOut = ReturnType<typeof runWatchCase>['out']

/** Strength plan, warm-up logged at 30 000: REST b1 to 150 000. Session ms below; events in epoch ms. */
const WORKING_B1 = [...W1, TAPS(T0 + 60_000, 'b1', 'watch')]
const C2_WORKING = [...BENCH_DONE, TAPS(T0 + 460_000, 'c1', 'watch'), TAPS(T0 + 500_000, 'c1', 'watch'), TAPS(T0 + 600_000, 'c2', 'watch')]

export const WATCH_CASES: WatchCaseSpec[] = [
  { id: 'WC1', name: 'REST: START starts b1 at the press time', plan: 'strength', events: W1, presses: [['start', 60_000]], expect: { sent: ['start'], display: { ph: 'working', set: 'b1', ps: 60_000 }, applied: [true], phone: { ph: 'working', set: 'b1', ps: 60_000, aq: 1 }, gap: 0, inbox: ['ok'] } },
  { id: 'WC2', name: 'WORKING since 60 000: START at 63 500 is done, the REST of b2 at once', plan: 'strength', events: WORKING_B1, presses: [['start', 63_500]], expect: { sent: ['log'], display: { ph: 'rest', set: 'b2', ps: 63_500, re: 183_500, rk: 1 }, phone: { ph: 'rest', set: 'b2', ps: 63_500, re: 183_500, aq: 1 }, gap: 0 } },
  { id: 'WC3', name: 'WORKING: done 2 999 ms after the start is refused on the watch', plan: 'strength', events: WORKING_B1, presses: [['start', 62_999]], expect: { sent: [], blocked: [0], display: { ph: 'working', set: 'b1' }, applied: [] } },
  { id: 'WC4', name: 'REST: START 1 999 ms after the log is refused, at 2 000 it starts', plan: 'strength', events: W1, presses: [['start', 31_999], ['start', 32_000]], expect: { sent: ['start'], blocked: [0], display: { ph: 'working', ps: 32_000 }, phone: { ph: 'working', ps: 32_000 } } },
  { id: 'WC5', name: 'REST: START twice 300 ms apart: the second is a done inside the 3 s guard', plan: 'strength', events: W1, presses: [['start', 60_000], ['start', 60_300]], expect: { sent: ['start'], blocked: [1], phone: { ph: 'working', set: 'b1', ps: 60_000 } } },
  {
    id: 'WC6',
    name: 'Start and done arrive together 8 s late: both back-dated to their presses',
    plan: 'strength',
    events: W1,
    presses: [['start', 60_000], ['lap', 64_000]],
    batches: [{ after: 0, lost: true }, { after: 1, at: 72_000 }],
    expect: { sent: ['start', 'log'], applied: [true, true], phone: { ph: 'rest', set: 'b2', ps: 64_000, re: 184_000, aq: 2 }, gap: 0 },
  },
  { id: 'WC7', name: 'Last set: done shows DONE at once; START again asks to end (nothing sent)', plan: 'strength', events: C2_WORKING, presses: [['start', 640_000], ['start', 641_000]], expect: { sent: ['log'], blocked: [], display: { ph: 'done' }, phone: { ph: 'done' }, override: false } },
  {
    id: 'WC8',
    name: 'The card started b1 and logged it; the watch, still on WORKING b1, presses done 500 ms later',
    plan: 'strength',
    events: [...W1, TAPS(T0 + 60_000, 'b1', 'notification')],
    phone: [LOG(T0 + 64_000, 'b1', { source: 'notification' })],
    presses: [['start', 64_500]],
    expect: { sent: ['log'], applied: [false], display: { ph: 'rest', set: 'b2', re: 184_500 }, phone: { ph: 'rest', set: 'b2', re: 184_000, aq: 1 }, override: false, gap: 500 },
  },
  { id: 'WC9', name: 'The card started b1 200 ms before the watch did: the card wins, no buzz', plan: 'strength', events: W1, stateAt: 31_000, phone: [TAPS(T0 + 60_000, 'b1', 'notification')], presses: [['start', 60_200]], expect: { applied: [false], display: { ps: 60_200 }, phone: { ph: 'working', set: 'b1', ps: 60_000 }, override: false, gap: 200 } },
  { id: 'WC10', name: 'Two states out of order: the older (lower tp) is ignored', plan: 'strength', events: W1, presses: [], pushes: [{ at: 40_000, to: 41_500 }, { at: 41_000, to: 41_100 }], expect: { inbox: ['ok', 'ignored'] } },
  { id: 'WC11', name: 'A state sent before the phone saw the press (aq 0) keeps the prediction', plan: 'strength', events: W1, presses: [['start', 60_000]], pushes: [{ at: 60_100, to: 60_300 }], expect: { display: { ph: 'working' }, inbox: ['ok', 'ok'], override: false } },
  { id: 'WC12', name: 'The same message twice: applied once, both replies acknowledge q 1', plan: 'strength', events: W1, presses: [['start', 60_000]], batches: [{ after: 0, at: 61_500 }, { dup: true, at: 61_800 }], expect: { applied: [true], phone: { ph: 'working', aq: 1 }, inbox: ['ok', 'ok'] } },
  { id: 'WC13', name: 'The message with q 1 is lost; the next carries q 1 and q 2, applied in order', plan: 'strength', events: W1, presses: [['start', 60_000], ['start', 64_000]], batches: [{ after: 0, lost: true }, { after: 1, at: 65_000 }], expect: { sent: ['start', 'log'], applied: [true, true], phone: { ph: 'rest', set: 'b2', ps: 64_000, aq: 2 } } },
  { id: 'WC14', name: 'REST: UP sets the logged set’s reps (w1: 9)', plan: 'strength', events: W1, presses: [['up', 40_000]], expect: { sent: ['reps'], display: { r: 9 }, phone: { ph: 'rest', r: 9 }, gap: 0 } },
  { id: 'WC15', name: 'REST: menu "Set 1 already done" logs b1 in one step at the press', plan: 'strength', events: W1, presses: [['menu:done', 40_000]], expect: { sent: ['log'], display: { ph: 'rest', set: 'b2', ps: 40_000 }, phone: { ph: 'rest', set: 'b2', ps: 40_000, re: 160_000 } } },
  {
    id: 'WC16',
    name: 'REST: menu Undo while the mirror’s undo stack is empty: deferred (ad), then JS undoes it',
    plan: 'strength',
    events: W1,
    presses: [['menu:undo', 40_000]],
    jsAt: 42_000,
    expect: { sent: ['undo'], applied: [true], display: { ph: 'rest', set: 'b1' }, phone: { ph: 'rest', set: 'b1', aq: 1, ad: 1 }, inbox: ['ok', 'undone'] },
  },
  { id: 'WC17', name: 'WORKING b1: "Cancel set" goes back to the rest with its old end', plan: 'strength', events: W1, presses: [['start', 60_000], ['menu:cancel', 65_000]], expect: { sent: ['start', 'undo'], applied: [true, true], display: { ph: 'working' }, phone: { ph: 'rest', set: 'b1', re: 150_000, aq: 2 }, override: false, inbox: ['undone'] } },
  {
    id: 'WC17b',
    name: 'WORKING b1, started before the last snapshot: "Cancel set" is deferred (ad), then JS undoes the start',
    plan: 'strength',
    events: WORKING_B1,
    presses: [['menu:cancel', 65_000]],
    jsAt: 67_000,
    expect: { sent: ['undo'], applied: [true], display: { ph: 'working', set: 'b1' }, phone: { ph: 'working', set: 'b1', ps: 60_000, aq: 1, ad: 1 }, override: false, inbox: ['ok', 'undone'] },
  },
  { id: 'WC18', name: 'The app skipped b1 before the watch’s START arrived: rejected, the watch buzzes', plan: 'strength', events: W1, stateAt: 31_000, phone: [{ type: 'SKIP_SET', at: T0 + 55_000 }], presses: [['start', 60_000]], expect: { applied: [false], phone: { ph: 'rest', set: 'b2', aq: 1 }, override: true, inbox: ['override'] } },
  {
    id: 'WC19',
    name: 'A new watch run (ws) after the old one reached q 9: the phone starts again from q 1',
    plan: 'strength',
    events: W1,
    ack: { ws: OLD_WS, lastQ: 9, dq: 0, dseq: 0, lastAt: T0 + 30_000, echoT0: 25_000 - OFF, echoAt: T0 + 25_000 },
    presses: [['start', 60_000]],
    expect: { applied: [true], phone: { ph: 'working', set: 'b1', aw: WS, aq: 1 } },
  },
  {
    id: 'WC20',
    name: 'Degraded chain: no nn, done shows the REST without a time; the next start and done go with sk -1',
    plan: 'strength',
    events: WORKING_B1,
    noNn: true,
    presses: [['start', 64_000], ['start', 70_000], ['start', 110_000]],
    expect: { sent: ['log', 'start', 'log'], applied: [true, true, true], display: { ph: 'rest', sk: -1, rk: 0 }, phone: { ph: 'rest', set: 'c1', ps: 110_000, aq: 3 }, override: false },
  },
  {
    id: 'WC20b',
    name: 'Unbound (sk -1): a log in READY is rejected, a start in READY applies to the cursor',
    plan: 'strength',
    events: [],
    presses: [],
    msg: { cs: [['log', null, 0, 1_000], ['start', null, 0, 2_000]], at: 3_500 },
    expect: { applied: [false, true], phone: { ph: 'working', set: 'w1', ps: 2_000, aq: 2 } },
  },
  {
    id: 'WC21',
    name: 'Superset, 0 s rest: done shows GO at once; START 1 999 ms later is refused, at 2 000 sent',
    plan: 'superset',
    events: [TAP(T0)],
    presses: [['start', 20_000], ['start', 21_999], ['start', 22_000]],
    expect: { sent: ['log', 'start'], blocked: [1], display: { ph: 'working', set: 'r1', ps: 22_000 }, phone: { ph: 'working', set: 'r1', ps: 22_000 }, gap: 0 },
  },
  { id: 'WC22', name: 'Timed set: START from REST shows its target seconds', plan: 'timed', events: [TAP(T0), TAP(T0 + 47_000)], presses: [['start', 110_000]], expect: { display: { ph: 'working', set: 'p2', k: 'time', d: 45 }, phone: { ph: 'working', k: 'time', d: 45 }, gap: 0 } },
  { id: 'WC22b', name: 'Timed set: done shows the time held and the next rest', plan: 'timed', events: [TAP(T0)], presses: [['start', 47_000]], expect: { display: { ph: 'rest', set: 'p2', k: 'time', d: 47, re: 107_000 }, phone: { ph: 'rest', set: 'p2', d: 47, re: 107_000 }, gap: 0 } },
  {
    id: 'WC23',
    name: 'A message for another session: every entry rejected and acknowledged; the watch drops its presses',
    plan: 'strength',
    events: W1,
    newSession: { id: 'strength-2', startedAt: T0 + 50_000, events: [] },
    presses: [['start', 60_000]],
    expect: { applied: [false], phone: { ph: 'ready', set: 'w1', aq: 1, sid: 'strength-2' }, override: false, inbox: ['ok'] },
  },
  { id: 'WC24a', name: 'Watch clock 4.5 s ahead: the batch is shifted to its receipt', plan: 'strength', events: W1, err: 4_500, presses: [['start', 60_000]], expect: { display: { ps: 64_500 }, phone: { ps: 61_500 }, gap: 3_000 } },
  {
    id: 'WC24b',
    name: 'Watch clock 3 s behind: the start clamps to the phase start; wg keeps the done 2 s later',
    plan: 'strength',
    events: [],
    err: -3_000,
    presses: [['start', 2_000], ['start', 5_000]],
    expect: { applied: [true, true], display: { ph: 'rest', ps: 2_000 }, phone: { ph: 'rest', set: 'b1', ps: 2_000 }, gap: 0 },
  },
  {
    id: 'WC25',
    name: 'Legacy phone: done sends log {sk}, shows the REST without a time; the stale WORKING is ignored',
    plan: 'strength',
    events: WORKING_B1,
    legacy: true,
    presses: [['start', 63_500]],
    pushes: [{ at: 64_000 }, { at: 64_500, events: [LOG(T0 + 64_500, 'b1', { source: 'watch' })] }],
    expect: { sent: ['log'], display: { ph: 'rest', sk: -1, rk: 0 }, inbox: ['ignored', 'ok'], override: false },
  },
  {
    id: 'WC25b',
    name: 'Legacy phone that never got the done: after 8 s its WORKING is taken, with the override buzz',
    plan: 'strength',
    events: WORKING_B1,
    legacy: true,
    presses: [['start', 63_500]],
    pushes: [{ at: 66_000 }, { at: 72_000 }],
    expect: { sent: ['log'], inbox: ['ignored', 'override'], override: true },
  },
  {
    id: 'WC25c',
    name: 'Legacy phone: START right after a done, before the phone showed the rest; the stale REST is ignored and the done goes as finish',
    plan: 'strength',
    events: WORKING_B1,
    legacy: true,
    presses: [['start', 63_500], ['start', 65_600], ['start', 69_000]],
    pushes: [
      { at: 65_000, to: 66_000, events: [LOG(T0 + 64_500, 'b1', { source: 'watch' })] },
      { at: 71_000, to: 71_500, events: [TAPS(T0 + 66_600, 'b2', 'watch'), { type: 'TAP', at: T0 + 70_500, source: 'watch' }] },
    ],
    expect: { sent: ['log', 'start', 'finish'], display: { ph: 'rest', sk: -1, rk: 0 }, inbox: ['ignored', 'ok'], override: false },
  },
]

/** The fixture's `watch` section (`plan` stored by key, as in `cases`). */
export function buildWatchFixture(planKey: (plan: SessionPlan, name: BasePlanKey) => string) {
  const byId = new Map(WATCH_CASES.map((s) => [s.id, s]))
  return {
    about: 'D38 sync v4 (design §10.2). The shape is documented at the top of liveViewCases.ts.',
    constants: { OFF, WS, WATCH_DONE_GUARD_MS, WATCH_START_GUARD_MS, WATCH_EXPECT_MS, WATCH_CS_MAX, WATCH_TRANSIT_MAX_MS, DISPLAY_KEYS, PREDICTED_KEYS },
    cases: WATCH_CASES.map((s) => runWatchCase(s).out).map((o) => ({ ...o, plan: planKey(o.plan, byId.get(o.id)!.plan) })),
  }
}
