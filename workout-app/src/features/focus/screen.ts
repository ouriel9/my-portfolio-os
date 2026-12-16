/**
 * The v3 focus screen's model (V3-WORKOUT-UX §2.2, §3.1–3.2): the shared display state (`liveView`
 * over the same plan and snapshot the card and the watch get) plus what only the app shows (the
 * sets themselves, the logged set's values, the hold clock, the bar). Pure; unit-tested in
 * screen.test.ts. The components only lay it out.
 *
 *   const sp = toSessionPlan(plan, state, opts); const snap = toSnapshot(plan, state, extras)
 *   const s = focusScreen(plan, state, liveView(sp, snap, now), now)
 */
import type { LiveView } from './liveView'
import { endGuardMs, goValues, START_GUARD_MS, type FocusPlan, type FocusState, type FocusValues, type PlanExercise, type PlanSet } from './machine'

/** What the screen shows: REST (with its variants), GO (with its variants), a timed hold, DONE. */
export type ScreenKind = 'rest' | 'go' | 'hold' | 'done'

export interface FocusScreen {
  kind: ScreenKind
  lv: LiveView
  /** The cursor set: the next set in REST and GO, the hold in progress. Null in DONE. */
  set: PlanSet | null
  exercise: PlanExercise | null
  /** The set just logged (REST, and GO after a 0 s transition or a rest), still logged. */
  logged: PlanSet | null
  loggedExercise: PlanExercise | null
  /** Its values as logged (in rest the machine's pending values are the logged set's). */
  loggedValues: FocusValues | null
  /** The cursor set is a timed hold (its exercise is logged by time). */
  timed: boolean
  /** What LOG logs now (`goValues`), with the hold target for a timed set. */
  go: FocusValues
  /** REST: whole seconds left (ceil). */
  restLeftSec: number
  /** REST: the rest's length in seconds (3.2, D64: the count up and the total read from it). */
  restTotalSec: number
  /** REST: the bar's filled share, 0 → 1 (it fills from the start side and reaches the end at GO). */
  restFill: number
  /** GO · late: whole seconds since the rest ended. GO · started: since the set began. */
  lateSec: number
  startedSec: number
  /** HOLD: seconds held so far, the target (null = none) and the bar's share (0 without a target). */
  holdSec: number
  holdTarget: number | null
  holdFill: number
  /** The cursor set is the last of the workout that is still open. */
  lastOfWorkout: boolean
  /**
   * 3.0.1 (§2.5): GO · started, a reps set under way. The big button logs it ("✓ סט 3 בוצע");
   * outside a set it starts the set ("▶ התחלת סט 3"). The hero is the set's clock, counting up.
   */
  inSet: boolean
  /**
   * 3.0.1 (§2.6): until when (epoch ms) the machine ignores the big button (0 = it does not): a
   * set started less than SET_GUARD_MS ago (`endGuardMs`) is not logged, and a start within START_GUARD_MS of a
   * log is ignored. The screen dims the button until then.
   */
  guardUntil: number
}

const findSet = (plan: FocusPlan, setId: string | null | undefined): PlanSet | null => {
  if (!setId) return null
  for (const ex of plan.exercises) for (const s of ex.sets) if (s.setId === setId) return s
  return null
}

/** `heldSec`: the logged hold's time as the snapshot carries it (`SessionSnapshot.logged.durationSec`). */
export function focusScreen(plan: FocusPlan, state: FocusState, lv: LiveView, now: number, heldSec?: number | null): FocusScreen {
  const c = state.cursor
  const set = c.phase === 'done' ? null : findSet(plan, c.setId)
  const exercise = set ? (plan.exercises[set.exerciseIndex] ?? null) : null
  const timed = exercise?.logType === 'duration'
  const loggedRef = c.phase === 'rest' && c.logged ? findSet(plan, c.logged.setId) : null
  const logged = loggedRef && state.status[loggedRef.setId] === 'done' ? loggedRef : null
  const loggedExercise = logged ? (plan.exercises[logged.exerciseIndex] ?? null) : null
  const loggedValues: FocusValues | null = logged
    ? { weightKg: c.pendingWeight, reps: loggedExercise?.logType === 'duration' ? null : c.pendingReps, durationSec: heldSec ?? logged.draft.durationSec ?? logged.target.durationSec }
    : null

  const g = set ? goValues(state, set) : { reps: null, weightKg: null }
  const go: FocusValues = { reps: timed ? null : g.reps, weightKg: g.weightKg, durationSec: set && timed ? set.target.durationSec : null }

  // The app's own rule for a hold: a timed exercise in `working` (liveView needs a target on the step).
  let kind: ScreenKind = lv.state === 'done' || !set ? 'done' : lv.state === 'rest' ? 'rest' : lv.state === 'working' ? 'hold' : 'go'
  if (kind === 'go' && c.phase === 'working' && timed) kind = 'hold'

  const restSec = c.restSec ?? 0
  const leftMs = lv.restLeftMs ?? 0
  const restLeftSec = kind === 'rest' ? Math.max(0, Math.ceil(leftMs / 1000)) : 0
  const restFill = kind === 'rest' ? (restSec > 0 ? Math.min(1, Math.max(0, 1 - leftMs / (restSec * 1000))) : 1) : kind === 'go' ? 1 : 0

  const holdSec = kind === 'hold' ? Math.max(0, Math.floor((now - c.phaseStartedAt) / 1000)) : 0
  const holdTarget = kind === 'hold' ? (set?.target.durationSec ?? null) : null
  const holdFill = holdTarget != null && holdTarget > 0 ? Math.min(1, holdSec / holdTarget) : 0

  const lateSec = lv.late && lv.lateMs != null ? Math.floor(lv.lateMs / 1000) : 0
  const startedSec = lv.started && lv.goAt != null ? Math.max(0, Math.floor((now - lv.goAt) / 1000)) : 0

  let open = 0
  for (const ex of plan.exercises) for (const s of ex.sets) if (!state.status[s.setId]) open++
  const lastOfWorkout = set != null && open === 1 && !state.status[set.setId]

  const inSet = kind === 'go' && c.phase === 'working'
  const guardUntil =
    kind === 'done' ? 0 : c.phase === 'working' ? c.phaseStartedAt + endGuardMs(plan, set, 'app') : state.lastLogAt != null ? state.lastLogAt + START_GUARD_MS : 0

  const restTotalSec = kind === 'rest' ? restSec : 0
  return { kind, lv, set, exercise, logged, loggedExercise, loggedValues, timed, go, restLeftSec, restTotalSec, restFill, lateSec, startedSec, holdSec, holdTarget, holdFill, lastOfWorkout, inSet, guardUntil }
}

/** "3 % more than last workout A": the volume change in whole percent, or null when there is nothing to compare. */
export function volumeDelta(now: number, before: number | null | undefined): number | null {
  if (before == null || !(before > 0) || !(now > 0)) return null
  const pct = Math.round(((now - before) / before) * 100)
  return pct === 0 ? null : pct
}

/**
 * The shrink level to try next when the column overflows: 0 = none, 1–6 the §3.1 order. Two more
 * steps keep REST · next exercise and GO · intro from overlapping at 360 × 780 when the station card
 * and the logged card both take two lines: 7 hides the station card's setup hint ("פרטים ⌃" stays in
 * the bottom row) and the exercise-done stats line; 8 hides the card's "הבא" header (its name says it).
 * 9, for a short phone (360 × 640): in GO the logged card of the previous set yields (GO · late's
 * wireframe has none; the set stays editable in "פרטים ⌃"). Without it GO · late with a load overflows
 * there: the centred hero spills over the state-label row (the GO pill, the Demo button) and the late
 * line slides under "עוד 30 שנ׳".
 */
export const MAX_SHRINK = 9

/**
 * The exercise loop (V3-WORKOUT-UX §3.13): where the preview picture shows and how big. It adds no
 * level to the shrink order; it follows it, so the ladder keeps its length and its meaning. A
 * transition loop yields only at the very end, after every other step has had its turn: the picture
 * is the point of a transition.
 *   inline     GO and in a set, next to the exercise name: 48 px (tap area 48).
 *   go-intro   GO · the first set of an exercise (not yet started): 88, 72 from level 3 (the hero
 *              drops to 120), the inline 48 from level 5, well before level 9 where the logged card
 *              yields: the picture never costs the screen anything the ladder keeps.
 *   rest-next  REST · next exercise, at the start of the station card: 96 on a wide phone, 88 on a
 *              narrow one (360–399) and from level 3, 64 at level 9 (the card's header went at 8).
 */
export type LoopRole = 'inline' | 'go-intro' | 'rest-next'

export function loopSize(role: LoopRole, shrink: number, narrow = false): number {
  if (role === 'inline') return 48
  if (role === 'go-intro') return shrink < 3 ? 88 : shrink < 5 ? 72 : 48
  return shrink < 3 && !narrow ? 96 : shrink < MAX_SHRINK ? 88 : 64
}

/** Which role the loop plays on this screen, or null when it is not shown (REST on the same exercise, DONE, no loop). */
export function loopRole(s: Pick<FocusScreen, 'kind' | 'inSet' | 'lv'>): LoopRole | null {
  if (s.kind === 'rest') return s.lv.nextExercise ? 'rest-next' : null
  if (s.kind === 'go') return !s.inSet && s.lv.intro ? 'go-intro' : 'inline'
  if (s.kind === 'hold') return 'inline'
  return null
}

/**
 * Spoken length of a rest for the live region ("3 דקות", "1 minute 30 seconds"): whole minutes,
 * then seconds; the join word comes from the strings.
 */
export function spokenRest(sec: number, t: { spokenMin: (n: number) => string; spokenSec: (n: number) => string; spokenJoin: (a: string, b: string) => string }): string {
  const s = Math.max(0, Math.round(sec))
  const m = Math.floor(s / 60)
  const r = s % 60
  if (m === 0) return t.spokenSec(r)
  if (r === 0) return t.spokenMin(m)
  return t.spokenJoin(t.spokenMin(m), t.spokenSec(r))
}
