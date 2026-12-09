/**
 * The display state of the workout (V3-WORKOUT-UX §2.2–2.3): one pure function of the session
 * plan, the snapshot and the clock, shared by the app's focus mode, the card, the rest-end alert
 * and the watch. `WorkoutLiveView.java` mirrors it; both run the cases of
 * `__fixtures__/liveView.json` (generated from `__fixtures__/liveViewCases.ts`, contract in
 * docs/V3-CONTRACTS.md §11.3).
 *
 *   liveView(toSessionPlan(plan, state, opts), toSnapshot(plan, state), Date.now())
 *
 * The machine's phases stay as they are: a rest whose end has passed is phase `rest` and shows as
 * GO; a set counted in reps that was started (LAP on the watch, a v2 watch) is phase `working`
 * and shows as GO · started. Only timed holds (and auto pace) show as WORKING. A paused auto-paced
 * countdown stays REST (`paused`, its time left frozen), never GO.
 */
import type { SessionPlan, SessionPlanStep, SessionSnapshot } from '@/native/workoutSession'
import { LOG_GUARD_MS } from './machine'

/** A LOG this recent is the card's undo offer (§2.2 `undoWindow`). */
export const UNDO_WINDOW_MS = 15_000
/** REST · last 10 (§2.2): the time left at most this. */
export const LAST10_MS = 10_000
/** GO · late (§2.2): this long after the rest's end. */
export const LATE_MS = 1_000

export type LiveState = 'go' | 'rest' | 'working' | 'done'

/** What a LOG would log now (`goValues`, §2.5). */
export interface LiveGo {
  reps: number | null
  weightKg: number | null
}

/** Every key is always present; numbers that do not apply are null. */
export interface LiveView {
  state: LiveState
  /** The cursor set: the NEXT set in REST and GO, the set being done in WORKING. Null in DONE. */
  setId: string | null
  /** The set just logged (a rest, and GO after one). */
  loggedSetId: string | null
  last10: boolean
  late: boolean
  intro: boolean
  nextExercise: boolean
  started: boolean
  lastSet: boolean
  superset: boolean
  drop: boolean
  paused: boolean
  pr: boolean
  undoWindow: boolean
  justLogged: boolean
  go: LiveGo | null
  /** When GO began (epoch ms): the rest's end, or the start of `ready` / the started set. */
  goAt: number | null
  restLeftMs: number | null
  lateMs: number | null
}

export const LIVE_VIEW_KEYS = [
  'state',
  'setId',
  'loggedSetId',
  'last10',
  'late',
  'intro',
  'nextExercise',
  'started',
  'lastSet',
  'superset',
  'drop',
  'paused',
  'pr',
  'undoWindow',
  'justLogged',
  'go',
  'goAt',
  'restLeftMs',
  'lateMs',
] as const satisfies readonly (keyof LiveView)[]

const DONE: LiveView = {
  state: 'done',
  setId: null,
  loggedSetId: null,
  last10: false,
  late: false,
  intro: false,
  nextExercise: false,
  started: false,
  lastSet: false,
  superset: false,
  drop: false,
  paused: false,
  pr: false,
  undoWindow: false,
  justLogged: false,
  go: null,
  goAt: null,
  restLeftMs: null,
  lateMs: null,
}

/** A timed hold (`durationSec` set on the step: the native rule too). */
export const isTimedStep = (step: Pick<SessionPlanStep, 'durationSec'>) => step.durationSec != null

/** Stretch auto pace (`WorkoutMirror.auto`, V3-CONTRACTS §14.1): a timed step whose pace (else the snapshot's) is 'auto'. */
export const isAutoStep = (snap: Pick<SessionSnapshot, 'pace'>, step: Pick<SessionPlanStep, 'durationSec' | 'pace'> | undefined): boolean =>
  !!step && step.durationSec != null && (step.pace ?? snap.pace) === 'auto'

/**
 * `goValues` (§2.5) from the snapshot: in ready / working the pending values; in rest the step's
 * planned values (the machine's `prefill`) with the lifter's `next` over them. Never the pending
 * values in rest: they are the LOGGED set's.
 */
export function snapshotGoValues(step: Pick<SessionPlanStep, 'reps' | 'weightKg'>, snap: Pick<SessionSnapshot, 'phase' | 'pendingReps' | 'pendingWeightKg' | 'next'>): LiveGo {
  if (snap.phase === 'rest') {
    const n = snap.next ?? {}
    return { reps: n.reps !== undefined ? n.reps : step.reps, weightKg: n.weightKg !== undefined ? n.weightKg : step.weightKg }
  }
  return { reps: snap.pendingReps ?? null, weightKg: snap.pendingWeightKg ?? null }
}

/** GO · intro (§2.2): no set of the cursor's exercise logged in this session yet. */
function isIntro(plan: SessionPlan, snap: SessionSnapshot, step: SessionPlanStep): boolean {
  const counts = plan.exerciseSets?.[step.exerciseIndex]
  if (counts) return counts.done === 0
  return step.setIndex === 0 && snap.logged?.exerciseIndex !== step.exerciseIndex
}

export function liveView(plan: SessionPlan, snap: SessionSnapshot, now: number): LiveView {
  const step = snap.phase === 'done' ? undefined : plan.steps[snap.stepIndex]
  if (!step) return { ...DONE }
  const logged = snap.logged ?? null
  const since = snap.lastLogAt != null ? now - snap.lastLogAt : null
  const base: LiveView = {
    ...DONE,
    setId: step.setId,
    loggedSetId: logged?.setId ?? null,
    lastSet: step.kind !== 'warmup' && step.setNo === step.setCount,
    pr: logged?.pr === true,
    undoWindow: logged != null && since != null && since >= 0 && since < UNDO_WINDOW_MS,
    justLogged: since != null && since >= 0 && since < LOG_GUARD_MS,
  }

  if (snap.phase === 'working') {
    if (isTimedStep(step) || snap.pace === 'auto') return { ...base, state: 'working', paused: snap.pausedAt != null }
    return { ...base, state: 'go', started: true, intro: isIntro(plan, snap, step), go: snapshotGoValues(step, snap), goAt: snap.phaseStartedAt }
  }

  const go = snapshotGoValues(step, snap)
  if (snap.phase !== 'rest') return { ...base, state: 'go', intro: isIntro(plan, snap, step), go, goAt: snap.phaseStartedAt }

  // A 0 s transition (superset, drop set), or a rest with no end: GO at once, never late.
  const endsAt = snap.restEndsAt
  if (snap.restSec == null || snap.restSec <= 0 || endsAt == null) {
    const zero = logged != null
    return {
      ...base,
      state: 'go',
      intro: isIntro(plan, snap, step),
      go,
      goAt: endsAt ?? snap.phaseStartedAt,
      // `step.superset` (v3 plans) tells a superset from an exercise whose own rest is 0 s.
      superset: zero && step.kind !== 'drop' && step.superset !== false,
      drop: zero && step.kind === 'drop',
    }
  }
  // Auto pace: a paused countdown stays REST with its time left frozen at the pause (§14.4).
  const pausedRest = isAutoStep(snap, step) && snap.pausedAt != null
  if (now < endsAt || pausedRest) {
    const left = Math.max(0, endsAt - (pausedRest ? Math.min(now, snap.pausedAt!) : now))
    return {
      ...base,
      state: 'rest',
      paused: pausedRest,
      go,
      goAt: endsAt,
      restLeftMs: left,
      last10: left <= LAST10_MS,
      nextExercise: logged?.exerciseIndex != null && logged.exerciseIndex !== step.exerciseIndex,
    }
  }
  const lateMs = now - endsAt
  return { ...base, state: 'go', intro: isIntro(plan, snap, step), go, goAt: endsAt, lateMs, late: lateMs >= LATE_MS }
}
