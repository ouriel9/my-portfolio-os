/**
 * The guided stretching screen's model (V3-SPEC §9.4–9.6, §10.4 rows 35–40): one pure function of
 * the focus plan, the state and the clock, so the screen, its cues and the tests read one truth.
 *
 *  - ready:  before a hold that waits for a tap (manual pace, or before PREPARE);
 *  - prep:   the get-ready countdown before a NEW item (row 35);
 *  - switch: the countdown between the two sides of one item (row 37);
 *  - again:  the countdown before another hold of the same item on the same side (PNF cycles, rounds);
 *  - hold:   the hold itself (row 36), counting down to its target;
 *  - done.
 *
 * Times freeze at `pausedAt` while paused. `drain` is the share of the time still to go (1 → 0).
 */
import { currentSet, holdTarget, isAutoSet, upcoming, type FocusPlan, type FocusState, type PlanExercise, type PlanSet } from '../machine'

export type StretchKind = 'ready' | 'prep' | 'switch' | 'again' | 'hold' | 'done'
export type Side = 'left' | 'right'

/** A rotating cue changes every this many seconds of a hold. */
export const CUE_ROTATE_SEC = 8

export type StretchNext = { kind: 'side'; side: Side | null; same: boolean } | { kind: 'item'; set: PlanSet; exercise: PlanExercise } | { kind: 'last' }

export interface StretchScreen {
  kind: StretchKind
  /** The cursor set runs at auto pace (it and its countdowns advance by themselves). */
  auto: boolean
  paused: boolean
  set: PlanSet | null
  exercise: PlanExercise | null
  /** 1-based item number and the item count. */
  itemNo: number
  itemCount: number
  side: Side | null
  /**
   * The hold's place among the item's holds on its side ("set 1 of 2" next to the side badge), and
   * whether those holds are PNF cycles (three cycles a side read "cycle 1 of 3", not "set 1 of 6").
   */
  round: { n: number; m: number; pnf: boolean } | null
  /** Countdown / hold: whole seconds to go (a hold without a target: seconds held). */
  leftSec: number
  /** The countdown's or the hold's whole length, seconds (0 when unknown). */
  totalSec: number
  /** Share of the time still to go, 0..1 (the drain bar). */
  drain: number
  /** Hold only: whole seconds held so far. */
  elapsedSec: number
  /** Hold only: what comes after it. */
  next: StretchNext | null
  /** Hold only, a PNF cycle: the push phase, then relax (`cueAt[0]` = the push's length). */
  pnf: { phase: 'push' | 'relax'; leftSec: number } | null
  /** Hold only, a drill with segment cues: "part n of m". */
  segment: { n: number; m: number } | null
  /** Hold only: the rotating cue's index (every CUE_ROTATE_SEC). */
  cueIndex: number
}

const sideOf = (set: PlanSet | null | undefined): Side | null => (set?.side === 'left' || set?.side === 'right' ? set.side : null)

/** The set's place among the sets of its item on the same side (an item without sides: all its sets). */
function roundOf(set: PlanSet | null, exercise: PlanExercise | null): StretchScreen['round'] {
  if (!set || !exercise) return null
  const same = exercise.sets.filter((x) => sideOf(x) === sideOf(set))
  const n = same.findIndex((x) => x.setId === set.setId) + 1
  return n > 0 ? { n, m: same.length, pnf: (exercise.pnfCycles ?? 0) > 0 } : null
}

export function stretchScreen(plan: FocusPlan, state: FocusState, now: number): StretchScreen {
  const c = state.cursor
  const set = currentSet(plan, state)
  const exercise = set ? (plan.exercises[set.exerciseIndex] ?? null) : null
  const base: StretchScreen = {
    kind: 'done',
    auto: isAutoSet(plan, set),
    paused: c.pausedAt != null,
    set,
    exercise,
    itemNo: set ? set.exerciseIndex + 1 : plan.exercises.length,
    itemCount: plan.exercises.length,
    side: sideOf(set),
    round: roundOf(set, exercise),
    leftSec: 0,
    totalSec: 0,
    drain: 0,
    elapsedSec: 0,
    next: null,
    pnf: null,
    segment: null,
    cueIndex: 0,
  }
  if (c.phase === 'done' || !set || !exercise) return base
  const at = c.pausedAt != null ? Math.min(now, c.pausedAt) : now

  if (c.phase === 'ready') {
    const total = Math.max(0, set.target.durationSec ?? 0)
    return {
      ...base,
      kind: 'ready',
      leftSec: total,
      totalSec: total,
      drain: 1,
    }
  }

  if (c.phase === 'rest') {
    const endsAt = c.restEndsAt ?? c.phaseStartedAt
    const leftMs = Math.max(0, endsAt - at)
    const total = c.restSec ?? Math.max(0, Math.round((endsAt - c.phaseStartedAt) / 1000))
    const lg = c.logged ? plan.exercises[c.logged.exerciseIndex]?.sets[c.logged.setIndex] : undefined
    const sameItem = !!lg && lg.exerciseIndex === set.exerciseIndex
    const kind: StretchKind = !sameItem ? 'prep' : sideOf(lg) !== sideOf(set) ? 'switch' : 'again'
    return {
      ...base,
      kind,
      leftSec: Math.ceil(leftMs / 1000),
      totalSec: total,
      drain: total > 0 ? Math.min(1, leftMs / (total * 1000)) : 0,
    }
  }

  // working: the hold
  const elapsedMs = Math.max(0, at - c.phaseStartedAt)
  const elapsedSec = Math.floor(elapsedMs / 1000)
  const target = base.auto ? holdTarget(set, c) : (set.target.durationSec ?? 0)
  const leftMs = target > 0 ? Math.max(0, target * 1000 - elapsedMs) : 0
  const up = upcoming(plan, state)
  const next: StretchNext = !up
    ? { kind: 'last' }
    : up.set.exerciseIndex === set.exerciseIndex
      ? {
          kind: 'side',
          side: sideOf(up.set),
          same: sideOf(up.set) === sideOf(set),
        }
      : {
          kind: 'item',
          set: up.set,
          exercise: plan.exercises[up.set.exerciseIndex],
        }
  const cues = set.cueAt ?? []
  const pnfOn = (exercise.pnfCycles ?? 0) > 0 && cues.length > 0
  const push = cues[0] ?? 0
  return {
    ...base,
    kind: 'hold',
    leftSec: target > 0 ? Math.ceil(leftMs / 1000) : elapsedSec,
    totalSec: target,
    drain: target > 0 ? leftMs / (target * 1000) : 1,
    elapsedSec,
    next,
    pnf: pnfOn
      ? elapsedMs < push * 1000
        ? {
            phase: 'push',
            leftSec: Math.ceil((push * 1000 - elapsedMs) / 1000),
          }
        : { phase: 'relax', leftSec: Math.ceil(leftMs / 1000) }
      : null,
    segment:
      !pnfOn && cues.length > 0
        ? {
            n: cues.filter((x) => x <= elapsedSec).length + 1,
            m: cues.length + 1,
          }
        : null,
    cueIndex: Math.floor(elapsedSec / CUE_ROTATE_SEC),
  }
}

/* ───────────────────────── Cues (V3-SPEC §9.5) ───────────────────────── */

/**
 * holdStart: a hold starts (from a side switch or a tap) · nextItem: the get-ready countdown before
 * a new item ends (the hold starts) · switch: a hold ends and the other side follows · holdEnd: a
 * hold ends otherwise · done: the session is complete.
 */
export type TransitionCue = 'holdStart' | 'nextItem' | 'switch' | 'holdEnd' | 'done'

/** The cue a state change calls for, or null (an edit, a skip, an undo, anything paused). */
export function transitionCue(plan: FocusPlan, prev: FocusState, next: FocusState): TransitionCue | null {
  const a = prev.cursor
  const b = next.cursor
  if (a.phase === b.phase && a.setId === b.setId) return null
  if (b.pausedAt != null) return null
  if (b.phase === 'done') return a.phase === 'done' || !Object.values(next.status).includes('done') ? null : 'done'
  if (b.phase === 'working' && (a.phase === 'rest' || a.phase === 'ready') && a.setId === b.setId) {
    if (a.phase === 'ready') return 'holdStart'
    const lg = a.logged ? plan.exercises[a.logged.exerciseIndex]?.sets[a.logged.setIndex] : undefined
    return !lg || lg.exerciseIndex !== a.exerciseIndex ? 'nextItem' : 'holdStart'
  }
  if (a.phase === 'working' && b.phase === 'rest' && b.logged?.setId === a.setId) {
    const done = plan.exercises[a.exerciseIndex]?.sets[a.setIndex]
    const up = plan.exercises[b.exerciseIndex]?.sets[b.setIndex]
    return done && up && up.exerciseIndex === done.exerciseIndex && sideOf(up) !== sideOf(done) ? 'switch' : 'holdEnd'
  }
  return null
}

/** The seconds-into-the-hold that carry a sub-cue (PNF push → relax, drill segments). */
export function subCueAt(set: PlanSet | null): readonly number[] {
  return set?.cueAt ?? []
}
