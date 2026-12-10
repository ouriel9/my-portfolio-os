/**
 * The cases of `liveView.json` (V3-WORKOUT-UX §2.1, contract docs/V3-CONTRACTS.md §11.3): every
 * display state and flag of §2.2, each reached through the real machine (events from a fresh
 * focus state) and converted with `toSessionPlan` / `toSnapshot`, so the fixture carries exactly
 * what native receives. `expect` holds the hand-written facts of each case; the JSON file holds
 * the full output, which `WorkoutLiveViewTest` compares key for key.
 *
 * Regenerate after changing a case or the selector:
 *   UPDATE_FIXTURES=1 npx vitest run src/features/focus/liveView.test.ts
 */
import type { ExerciseMemoItem, SessionExercise, WorkoutSet } from '@/core/types'
import type { SessionPlan, SessionSnapshot } from '@/native/workoutSession'
import { LAST10_MS, LATE_MS, LIVE_VIEW_KEYS, liveView, type LiveView } from '../liveView'
import {
  LOG_GUARD_MS,
  SET_GUARD_MS,
  START_GUARD_MS,
  buildPlan,
  focusReducer,
  initFocusState,
  type FocusEvent,
  type FocusPlan,
  type FocusState,
  type FocusValues,
  type LogSource,
  type NativeCommand,
} from '../machine'
import { toSessionPlan, toSnapshot, type SessionPlanOptions, type SnapshotExtras } from '../sessionPlan'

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

const NAMES: Record<string, { he: string; en: string }> = {
  bench: { he: 'לחיצת חזה', en: 'Bench press' },
  curl: { he: 'כפיפת מרפקים', en: 'Curl' },
  press: { he: 'לחיצת כתפיים', en: 'Shoulder press' },
  row: { he: 'חתירה', en: 'Row' },
  fly: { he: 'פרפר', en: 'Fly' },
  dip: { he: 'מקבילים', en: 'Dip' },
  plank: { he: 'פלאנק', en: 'Plank' },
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
      name: x === 'calf' ? { he: 'מתיחת שוק', en: 'Calf stretch' } : { he: 'מתיחת חזה', en: 'Pec stretch' },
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
  { name: "REST: the watch's START logs 2 s after the card's start", plan: 'strength', events: [...W1, TAPS(T0 + 60_000, 'b1', 'notification'), LOG(T0 + 62_000, 'b1', { source: 'watch' })], now: T0 + 63_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1' } },
  { name: "REST: the watch's one-press START from REST", plan: 'strength', events: [...W1, LOG(T0 + 60_000, 'b1', { source: 'watch' })], now: T0 + 61_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1', restLeftMs: 119_000 } },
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
export type Press = Pick<NativeCommand, 'c' | 'at' | 'source'> & Partial<Pick<NativeCommand, 'id' | 'r'>>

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
  { name: "watch: START logs a set in one press from REST", plan: 'strength', events: W1, presses: [P('log', T0 + 60_000, 'b1', 'watch')], now: T0 + 61_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1', restLeftMs: 119_000 } },
  { name: "watch: START logs a set in one press from GO", plan: 'strength', events: W1, presses: [P('log', T0 + 200_000, 'b1', 'watch')], now: T0 + 201_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1' } },
  { name: "watch: LAP starts 300 ms after a log (exempt)", plan: 'strength', events: W1, presses: [P('start', T0 + 30_300, 'b1', 'watch')], now: T0 + 31_000, expect: { state: 'go', started: true, setId: 'b1', goAt: T0 + 30_300 } },
  { name: "watch: START logs 2 s after the card's start (exempt)", plan: 'strength', events: W1, presses: [P('start', T0 + 60_000, 'b1', 'notification'), P('log', T0 + 62_000, 'b1', 'watch')], now: T0 + 63_000, expect: { state: 'rest', setId: 'b2', loggedSetId: 'b1' } },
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
  const presses = PRESS_CASES.map((c) => {
    const base = BASE_PLANS[c.plan]
    const { before, after } = pressState(c)
    const plan = toSessionPlan(base, before, PLAN_OPTIONS)
    const json = JSON.stringify(plan)
    let key = keyOf.get(json)
    if (!key) {
      key = `${c.plan}-${keyOf.size + 1}`
      keyOf.set(json, key)
      plans[key] = plan
    }
    const view = liveView(toSessionPlan(base, after, PLAN_OPTIONS), toSnapshot(base, after), c.now)
    return { name: c.name, plan: key, snapshot: toSnapshot(base, before), commands: c.presses, now: c.now, expect: fixtureView(view) }
  })
  return {
    version: 1,
    about: 'Generated from src/features/focus/__fixtures__/liveViewCases.ts (V3-CONTRACTS §11.3). Do not edit by hand.',
    constants: { LOG_GUARD_MS, START_GUARD_MS, SET_GUARD_MS, LAST10_MS, LATE_MS },
    plans,
    cases,
    presses,
  }
}
