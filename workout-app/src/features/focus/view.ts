/**
 * Pure view model of the focus main screen (unit-tested in view.test.ts): what the screen shows
 * for a plan + state at time `now`. The components only lay it out.
 */
import {
  currentSet,
  overtimeSec,
  prefill,
  progress,
  restRemainingSec,
  type FocusPhase,
  type FocusPlan,
  type FocusProgress,
  type FocusState,
  type FocusValues,
  type PlanExercise,
  type PlanSet,
} from './machine'

export type DotStatus = 'done' | 'skipped' | 'current' | 'open'

export interface SetDot {
  setId: string
  status: DotStatus
  warmup: boolean
}

export interface Segment {
  done: number
  total: number
  current: boolean
}

export type ButtonKind =
  | { kind: 'start'; number: number; warmup: boolean }
  | { kind: 'finish'; hold: boolean }
  | { kind: 'startNext'; number: number; warmup: boolean; otherExercise: boolean }
  | { kind: 'finishWorkout' }

export interface MainView {
  phase: FocusPhase
  /** Rest only: the countdown is over. */
  overtime: boolean
  /** The exercise the screen is about (in rest: the upcoming set's). */
  exerciseIndex: number
  exercise: PlanExercise | null
  /** The cursor set (in rest: the upcoming one). */
  set: PlanSet | null
  /** Rest only: the set just logged. */
  logged: PlanSet | null
  /** Rest only: the upcoming set belongs to another exercise than the one just logged (exercise intro). */
  nextExercise: boolean
  dots: SetDot[]
  segments: Segment[]
  progress: FocusProgress
  /** ready / working: what a tap logs; rest: the logged set's values. */
  pending: FocusValues
  /** The cursor set's start values (rest: what the next set starts with). */
  target: FocusValues | null
  restRemainingSec: number
  overtimeSec: number
  /** Remaining share of the rest, 1 → 0. */
  restFraction: number
  /** Seconds since the phase began (working: the set timer). */
  phaseSec: number
  button: ButtonKind
}

const NO_VALUES: FocusValues = { weightKg: null, reps: null, durationSec: null }

export function mainView(plan: FocusPlan, state: FocusState, now: number): MainView {
  const c = state.cursor
  const set = currentSet(plan, state)
  const exerciseIndex = set?.exerciseIndex ?? Math.min(c.exerciseIndex, Math.max(0, plan.exercises.length - 1))
  const exercise = plan.exercises[exerciseIndex] ?? null
  const logged = c.phase === 'rest' && c.logged ? (plan.exercises[c.logged.exerciseIndex]?.sets[c.logged.setIndex] ?? null) : null
  const nextExercise = c.phase === 'rest' && !!set && !!logged && logged.exerciseIndex !== set.exerciseIndex

  const dots: SetDot[] = (exercise?.sets ?? []).map((s) => {
    const st = state.status[s.setId]
    const status: DotStatus = st === 'done' ? 'done' : st === 'skipped' ? 'skipped' : set && s.setId === set.setId && c.phase !== 'done' ? 'current' : 'open'
    return { setId: s.setId, status, warmup: s.kind === 'warmup' }
  })

  const segments: Segment[] = plan.exercises.map((ex, i) => {
    let done = 0
    let total = 0
    for (const s of ex.sets) {
      const st = state.status[s.setId]
      if (st === 'skipped') continue
      total++
      if (st === 'done') done++
    }
    return { done, total, current: c.phase !== 'done' && i === exerciseIndex }
  })

  const remaining = restRemainingSec(state, now)
  const over = overtimeSec(state, now)
  const restSec = c.restSec ?? 0
  const overtime = c.phase === 'rest' && c.restEndsAt != null && c.restEndsAt <= now
  const restFraction = c.phase !== 'rest' || overtime || restSec <= 0 || c.restEndsAt == null ? 0 : Math.min(1, Math.max(0, (c.restEndsAt - now) / (restSec * 1000)))

  let button: ButtonKind
  if (c.phase === 'done' || !set) button = { kind: 'finishWorkout' }
  else if (c.phase === 'working') button = { kind: 'finish', hold: exercise?.logType === 'duration' }
  else if (c.phase === 'rest') button = { kind: 'startNext', number: set.number, warmup: set.kind === 'warmup', otherExercise: nextExercise }
  else button = { kind: 'start', number: set.number, warmup: set.kind === 'warmup' }

  return {
    phase: c.phase,
    overtime,
    exerciseIndex,
    exercise,
    set,
    logged,
    nextExercise,
    dots,
    segments,
    progress: progress(plan, state),
    pending: c.phase === 'done' ? NO_VALUES : { weightKg: c.pendingWeight, reps: c.pendingReps, durationSec: logged ? logged.target.durationSec : null },
    target: set ? (c.phase === 'rest' ? prefill(state, set) : set.target) : null,
    restRemainingSec: remaining,
    overtimeSec: over,
    restFraction,
    phaseSec: Math.max(0, Math.floor((now - c.phaseStartedAt) / 1000)),
    button,
  }
}

/* ───────────────────────── Screen split ───────────────────────── */

/** The big button's floor, a share of the screen height (spec §5: the lower ~60 %, with the undo row under it). */
export const BUTTON_SHARE = 0.55
/** The button never gets smaller (a short screen, large system text): whole-width, three fingers tall. */
export const BUTTON_MIN_PX = 120
/** The hero numeral gives way down to this before the button gives way under its share. */
export const HERO_COMFORT_PX = 64

/**
 * The big button's height on the focus screen (spec §5: one big tap target, the lower ~60 % of
 * the screen). `avail`: the height the middle column and the button share; `fixed`: the column's
 * content without the hero numeral; `ratio`: the numeral's line box per px of font size; `cap`:
 * the numeral's largest size; `viewportH`: the screen height.
 *  - The numeral at its cap still leaves the button its share: the button takes all the rest.
 *  - Otherwise the numeral gives way (down to HERO_COMFORT_PX) so the button keeps its share.
 *  - Still short (a short screen, large text, a busy rest): the button gives way, never under
 *    BUTTON_MIN_PX (then the numeral shrinks further, and only then does the column scroll).
 */
export function mainButtonPx(o: { avail: number; fixed: number; ratio: number; cap: number; viewportH: number }): number {
  const floor = o.viewportH * BUTTON_SHARE
  const grow = o.avail - o.fixed - o.cap * o.ratio
  if (grow >= floor) return Math.floor(grow)
  const squeeze = o.avail - o.fixed - Math.min(o.cap, HERO_COMFORT_PX) * o.ratio
  return Math.floor(Math.max(BUTTON_MIN_PX, Math.min(floor, squeeze)))
}

/**
 * The set the last undoable step logged, while it is still logged. In the done state this is the
 * set that ended the workout: it had no rest to be corrected in, so the done screen offers its
 * quick entry. Null after a skip, an undo or an untick.
 */
export function lastLoggedSet(plan: FocusPlan, state: FocusState): PlanSet | null {
  const id = state.history[state.history.length - 1]?.logged[0]
  if (!id || state.status[id] !== 'done') return null
  for (const ex of plan.exercises) for (const s of ex.sets) if (s.setId === id) return s
  return null
}
