/**
 * Focus mode ("מצב מיקוד") — the pure state machine behind the live-workout screen.
 *
 * Contract: docs/V2-CONTRACTS.md §5. Unit-tested in machine.test.ts. No React, no Dexie, no
 * timers, no Date.now(): every event carries its own time (`at`, epoch ms) and every side effect
 * comes back as DATA (`FocusEffect[]`) for the UI controller to perform (DB writes, rest timer).
 * The Android notification service mirrors these exact semantics natively (walking the
 * precomputed `SessionPlan`, see src/native/workoutSession.ts) and queues the commands it
 * handled; JS replays them through this reducer with a `NATIVE` event.
 *
 *   const plan = buildPlan({ session, sets, exercise: lookup, ghosts })
 *   let state = loadedState ? reconcile(plan, loadedState, now) : initFocusState(plan, now)
 *   const { state: next, effects } = focusReducer(plan, state, { type: 'TAP', at: Date.now() })
 *
 * Phases (cursor.phase):
 *  - ready:   before the very first set, and after a user-made exercise change (skip / jump).
 *             TAP → working.
 *  - working: the set is being performed (set timer counts up from phaseStartedAt).
 *             TAP → logs the cursor set with pendingWeight / pendingReps (durationSec = the
 *             measured hold for duration exercises) → rest before the next open set, or done.
 *  - rest:    rest countdown to restEndsAt (overtime after it). The cursor already points at the
 *             UPCOMING set; `cursor.logged` is the set just logged and pendingReps/pendingWeight
 *             are ITS values (quick-entry corrections emit `updateSet`). TAP → working of the
 *             cursor set (its values prefilled by `prefill`).
 *  - done:    every set is logged or skipped (or FINISH). TAP does nothing; FINISH ends it.
 *
 * v3 (docs/V3-WORKOUT-UX.md §2.5–2.7, contract in docs/V3-CONTRACTS.md §10): one action per set.
 *  - LOG {setId?, reps?, source?}: in ready / rest a set counted in reps is started AND logged in one
 *    step (with the GO values, `goValues`); in working it ends the set like TAP; a timed set starts
 *    its hold like TAP. A LOG naming another set than the cursor's, or within LOG_GUARD_MS of the
 *    last log, does nothing (a stale or bouncy surface can do nothing worse than nothing).
 *  - 3.0.1 (§2.6): the phone's card and the app's focus screen work in two taps, start then done
 *    (TAP {setId, source} then LOG {setId, source}). Two guards keep a bouncy double tap on the big
 *    button from doing two steps, both for the card and the app only (`isTapSource`; the watch,
 *    the media button and the auto edges are exempt): a start within START_GUARD_MS of the last log
 *    does nothing, and a set that started less than SET_GUARD_MS ago is not ended (LOG or TAP in
 *    working). Auto pace keeps LOG_GUARD_MS for its Skip (`endGuardMs`): it is not the
 *    start-then-done cycle.
 *  - D38, watch sync v4: the watch's START is the same two taps (start, then done: TAP {setId},
 *    then LOG {setId}); its one-press LOG moved to its menu ("Set N already done"). The watch
 *    measures the 3 s / 2 s guards on its own screen and marks its commands `wg`: a `wg` event
 *    skips START_GUARD_MS, SET_GUARD_MS, LOG_GUARD_MS, the end guard and UNDO_GUARD_MS, and keeps
 *    its set binding and phase checks (those are not guards). UNDO {setId, uk: 'start'} ("Cancel
 *    set N") undoes only the START of that set; END_REST {setId} ends only the rest before that set.
 *  - SET_NEXT {setId?, reps?, weightKg?}: the GO target of the cursor set. In rest it goes to
 *    `cursor.next` (pendingReps / pendingWeight hold the LOGGED set's values there); in ready /
 *    working it edits the pending values. An edit, never an undo step.
 *  - Every log records `startedAt` (`setStartAt`) and `state.lastLogAt`; undo entries carry `at`.
 *  - UNDO {setId}, SET_REPS {setId}, ADJUST_REST {setId}: no-op when the named set is not the one
 *    they would change (and UNDO {setId} within UNDO_GUARD_MS of its log).
 *
 * v3 phase 4 (V3-SPEC §9.4, native side docs/V3-CONTRACTS.md §14): AUTO PACE. Every branch below sits
 * behind `isAutoSet` (the exercise's `pace === 'auto'` on a timed set with a target), so a manual
 * or strength session behaves exactly as before.
 *  - PAUSE {at} / RESUME {at}: a hold or a countdown freezes (`cursor.pausedAt`); RESUME moves
 *    `phaseStartedAt` and `restEndsAt` by the pause. Edits: no undo entry.
 *  - SET_HOLD {setId, holdSec, at}: ABSOLUTE (+10 s twice = +20 s): the hold's target
 *    (`cursor.holdSec`), or the countdown's length. No-op on another set or an equal value.
 *  - AUTO {at, setId, edge}: the hold reached its target ('end': TAP's working → rest branch) or
 *    the countdown reached 0 ('start': TAP's rest → working branch). No-op unless the cursor is
 *    on that set, in the edge's phase and not paused: idempotent, so the controller's timeout, a
 *    watch `ae` / `as` and a native replay can all send it. `at` is clamped to the due time, so a
 *    logged hold equals its target (net of pauses).
 *  - PREPARE {at}: `ready` → the get-ready countdown of the item (its `transitionSec`), so a
 *    guided session starts by itself. No undo entry.
 *  - `nextAfter`: after an auto-paced item the countdown before a NEW item is that item's
 *    `transitionSec`; between sides it stays the slot's `restSec`.
 *  - Auto-paced countdowns are QUIET: `startRest` carries `quiet: true` and the controller never
 *    starts the global rest timer for it (no dock, rest notification or rest-end alert); leaving
 *    one emits no `stopRest`.
 *  - Every transition clears a pause and a +10 s; a hold ended while paused counts up to
 *    `pausedAt`. UNDO in auto pace comes back paused at the moment it undoes (nothing fires at once).
 *  - `autoDue(plan, state)`: the next edge and when (the controller's single timeout).
 */
import type { ExerciseDef, LocalizedText, LogType, Session, SetKind, WorkoutSet } from '@/core/types'

/* ───────────────────────── Plan ───────────────────────── */

export interface FocusValues {
  /** kg; for bodyweight_reps the ADDED load (negative = assistance). */
  weightKg: number | null
  reps: number | null
  durationSec: number | null
}

export interface PlanSet {
  /** WorkoutSet.id — the stable anchor of everything in focus mode. */
  setId: string
  exerciseIndex: number
  /** Index inside `PlanExercise.sets` (0-based; = WorkoutSet.index order). */
  setIndex: number
  kind: SetKind
  /** 1-based number among sets of its class (warm-ups are numbered apart from the rest). */
  number: number
  /** How many sets of that class the exercise has ("set 2 of 4"). */
  of: number
  /**
   * What a TAP logs by default: the value typed on the set row, else the ghost (the progression
   * suggestion / last time, `resolveGhosts`). For a set logged before the plan was built, the
   * logged values.
   */
  target: FocusValues
  /** The values stored on the set row before logging (usually all null); restored by undo. */
  draft: FocusValues
  /** Already logged when the plan was built. */
  done: boolean
  /** v3 (d): the side of a per-side hold (WorkoutSet.side). Absent for every lifting set. */
  side?: 'left' | 'right' | null
  /** v3 (d): sub-cue offsets inside the hold, seconds (a PNF cycle: [5], push → relax). Absent = none. */
  cueAt?: number[]
}

export interface PlanExercise {
  sessionExerciseId: string
  exerciseId: string
  name: LocalizedText
  logType: LogType
  perHand: boolean
  /** Rest after a set of this exercise (the program slot's rest), seconds. */
  restSec: number
  repMin: number
  repMax: number
  supersetGroup: string | null
  sets: PlanSet[]
  /* ── v3 (d), stretching (V3-SPEC §9.4); absent on every lifting exercise ── */
  /** 'auto': its timed holds and the countdowns before them advance by themselves. */
  pace?: 'manual' | 'auto'
  /** The get-ready countdown before this item when it follows another (auto pace), seconds. */
  transitionSec?: number
  /** Held per side (its sets carry `side`). */
  perSide?: boolean
  /** PNF cycles per side (each cycle is one set). */
  pnfCycles?: number
}

export interface FocusPlan {
  sessionId: string
  /** Session.startedAt (elapsed workout time). */
  startedAt: number
  /** Workout label ("A"). */
  title: string
  /** In session order (= program slot order unless reordered in the classic view). */
  exercises: PlanExercise[]
}

/** Inputs of `buildPlan`: the live session, its sets and the targets the classic logger shows. */
export interface PlanSource {
  session: Pick<Session, 'id' | 'startedAt' | 'title' | 'exercises'>
  /** All sets of the session (any order). */
  sets: readonly WorkoutSet[]
  /** Exercise lookup (built-in or custom; `useExerciseLookup` / `unknownExercise`). */
  exercise: (exerciseId: string) => Pick<ExerciseDef, 'name' | 'logType'> & { perHand?: boolean } & Partial<Pick<ExerciseDef, 'perSide' | 'hold'>>
  /**
   * Ghost values per set id: exactly what the classic logger shows as placeholders
   * (features/workout/logic `resolveGhosts` fed by core/progression `suggestNext` + `matchPrevious`,
   * per exercise — see components/ExerciseBlock.tsx). Missing ids fall back to nulls.
   */
  ghosts: ReadonlyMap<string, FocusValues> | Readonly<Record<string, FocusValues>>
}

const NO_VALUES: FocusValues = { weightKg: null, reps: null, durationSec: null }

/**
 * Drills whose time box carries a "change the drill" cue every N seconds (their dose says so:
 * "90 s, a cue to change drill every 30 s").
 */
export const SEGMENT_CUE_SEC: Readonly<Record<string, number>> = { 'raise-court': 30 }

/**
 * The sub-cue offsets of a stretch hold (seconds into it): a PNF cycle's push → relax at the
 * item's `pushSec`; a drill's segment cues; null for a plain hold.
 */
export function cueOffsets(exerciseId: string, def: Partial<Pick<ExerciseDef, 'hold'>>, pnfCycles: number, holdSec: number | null): number[] | null {
  const hold = holdSec ?? def.hold?.defaultSec ?? 0
  const push = def.hold?.pnf?.pushSec
  if (pnfCycles > 0 && push != null && push > 0 && push < hold) return [push]
  const every = SEGMENT_CUE_SEC[exerciseId]
  if (every && hold > every) {
    const out: number[] = []
    for (let t = every; t < hold; t += every) out.push(t)
    return out
  }
  return null
}
const byIndex = (a: WorkoutSet, b: WorkoutSet) => a.index - b.index

function ghostOf(ghosts: PlanSource['ghosts'], id: string): FocusValues {
  const g = ghosts instanceof Map ? ghosts.get(id) : (ghosts as Record<string, FocusValues>)[id]
  return g ?? NO_VALUES
}

/** Builds the focus plan. Pure; call again whenever the session, its sets or the ghosts change. */
export function buildPlan(src: PlanSource): FocusPlan {
  const bySe = new Map<string, WorkoutSet[]>()
  for (const s of src.sets) {
    const list = bySe.get(s.sessionExerciseId)
    if (list) list.push(s)
    else bySe.set(s.sessionExerciseId, [s])
  }
  const exercises = src.session.exercises.map((se, exerciseIndex): PlanExercise => {
    const def = src.exercise(se.exerciseId)
    const rows = [...(bySe.get(se.id) ?? [])].sort(byIndex)
    const stretch = se.pace != null || se.holdSec != null || se.pnfCycles != null
    const pnf = Math.max(0, Math.round(se.pnfCycles ?? 0))
    const warm = rows.filter((r) => r.kind === 'warmup').length
    let w = 0
    let k = 0
    const sets = rows.map((r, setIndex): PlanSet => {
      const isWarm = r.kind === 'warmup'
      const draft: FocusValues = { weightKg: r.weightKg ?? null, reps: r.reps ?? null, durationSec: r.durationSec ?? null }
      const g = ghostOf(src.ghosts, r.id)
      const target: FocusValues = {
        weightKg: draft.weightKg ?? g.weightKg,
        reps: draft.reps ?? g.reps,
        durationSec: draft.durationSec ?? g.durationSec,
      }
      const cues = stretch ? cueOffsets(se.exerciseId, def, pnf, target.durationSec) : null
      return {
        setId: r.id,
        exerciseIndex,
        setIndex,
        kind: r.kind,
        number: isWarm ? ++w : ++k,
        of: isWarm ? warm : rows.length - warm,
        target,
        draft,
        done: r.done,
        // v3 (d): only on sets that have them, so a lifting plan is the v2 plan, key for key.
        ...(r.side !== undefined ? { side: r.side } : {}),
        ...(cues ? { cueAt: cues } : {}),
      }
    })
    return {
      sessionExerciseId: se.id,
      exerciseId: se.exerciseId,
      name: def.name,
      logType: def.logType,
      perHand: !!def.perHand,
      restSec: Math.max(0, se.restSec || 0),
      repMin: se.repMin,
      repMax: se.repMax,
      supersetGroup: se.supersetGroup || null,
      sets,
      ...(se.pace ? { pace: se.pace } : {}),
      ...(se.transitionSec != null ? { transitionSec: Math.max(0, Math.round(se.transitionSec)) } : {}),
      ...(def.perSide ? { perSide: true } : {}),
      ...(pnf > 0 ? { pnfCycles: pnf } : {}),
    }
  })
  return { sessionId: src.session.id, startedAt: src.session.startedAt, title: src.session.title, exercises }
}

/* ───────────────────────── State ───────────────────────── */

export type FocusPhase = 'ready' | 'working' | 'rest' | 'done'
export type SetStatus = 'done' | 'skipped'

/** Where a LOG came from (the app's undo caption names it; the snapshot carries it to native). */
export type LogSource = 'app' | 'notification' | 'watch' | 'media'

/** A second LOG within this time of the last log does nothing (double-tap guard, JS and Java alike). */
export const LOG_GUARD_MS = 2_000
/** 3.0.1: a start (TAP from ready / rest) from the card or the app within this time of the last log does nothing. */
export const START_GUARD_MS = 2_000
/** 3.0.1: a set (or hold) that started less than this long ago is not ended by the card or the app. */
export const SET_GUARD_MS = 3_000
/** UNDO {setId} (the card's undo pill) does nothing within this time of the log it names. */
export const UNDO_GUARD_MS = 2_000
/** A set started from GO began at most this long before it was logged (§2.7). */
export const SET_WINDOW_MAX_SEC = 90
/** A set logged while its rest still counted is estimated to have taken this long (§2.7). */
export const EARLY_SET_EST_SEC = 45

/** Rest only: the lifter's change to the UPCOMING set's target (the GO screen), not logged yet. */
export interface NextTarget {
  reps?: number | null
  weightKg?: number | null
}

/** Where a set sits in the plan. */
export interface SetRef {
  exerciseIndex: number
  setIndex: number
  setId: string
}

export interface FocusCursor {
  exerciseIndex: number
  setIndex: number
  /** The cursor set (null only in 'done'). Anchor for `reconcile`. */
  setId: string | null
  phase: FocusPhase
  /** When the current phase began (ready / working: set timer; rest: rest start). */
  phaseStartedAt: number
  /** Rest only: when the countdown reaches 0 (overtime after it). */
  restEndsAt?: number
  /** Rest only: planned rest length, seconds (0 = straight on: superset partner / drop set). */
  restSec?: number
  /** ready / working: reps the TAP logs. rest: reps of `logged` (editable). */
  pendingReps: number | null
  /** ready / working: load (kg) the TAP logs. rest: load of `logged` (editable). */
  pendingWeight: number | null
  /** Rest only: the set just logged, which the quick entry edits. */
  logged?: SetRef | null
  /**
   * v3, rest only: the GO target of the cursor set as the lifter changed it (SET_NEXT). Dropped on
   * every transition (a new cursor), kept by ±rest and by edits of the logged set.
   */
  next?: NextTarget | null
  /** v3 phase 4, auto pace only: the hold or countdown is paused since then (epoch ms). */
  pausedAt?: number
  /** v3 phase 4, auto pace, working only: the hold's target in seconds with any +10 s (else the set's target). */
  holdSec?: number
}

/** A load the lifter changed from the plan, carried to the next sets that planned the same load. */
export interface Carry {
  exerciseIndex: number
  /** The plan load the change replaced. */
  fromKg: number | null
  weightKg: number | null
}

export interface FocusUndoEntry {
  /** The state before the transition (without its own history). */
  before: Omit<FocusState, 'history'>
  /** Sets logged by the transition (undo restores them). */
  logged: string[]
  /**
   * Each logged set's values from before the log (its plan `draft` at TAP time), which undo writes
   * back. Captured here because once the log lands the plan's draft holds the logged / corrected
   * values. Missing in states saved before it existed: undo then restores empty values.
   */
  drafts?: Record<string, FocusValues>
  /** v3: when the transition happened (the undo button picks the newest of this and the plan undo). */
  at?: number
  /** v3: where the LOG that made this entry came from (only on entries that logged a set). */
  source?: LogSource
  /**
   * D38 (sync v4): the set this transition STARTED (a TAP from ready / rest). UNDO {setId, uk:
   * 'start'} pops only such an entry of that set. Absent on every other entry and in older states.
   */
  start?: string
}

export interface FocusState {
  v: 1
  sessionId: string
  /** +1 on every change (snapshot ordering for the native mirror). */
  rev: number
  cursor: FocusCursor
  /** Sets logged or skipped in this session (logged ones include sets ticked in the classic view). */
  status: Record<string, SetStatus>
  carry: Carry | null
  /** Highest native command `seq` applied (NATIVE replays skip seq ≤ this). */
  nativeSeq: number
  /** Undo stack, newest last (capped at UNDO_LIMIT). Transitions only: edits are not undone. */
  history: FocusUndoEntry[]
  updatedAt: number
  /** v3: when the newest set was logged (LOG, or TAP ending a set): the LOG_GUARD_MS guard. */
  lastLogAt?: number
}

export const UNDO_LIMIT = 30

/* ───────────────────────── Events & effects ───────────────────────── */

/**
 * A command handled by the native side (notification button, music button, watch) while JS may
 * have been paused, queued with its time and a per-session increasing `seq`.
 *  - start:  ready / rest → working (ignored in other phases)
 *  - finish: working → rest / done (ignored in other phases)
 *  - undo, skipSet, skipExercise, end (= FINISH)
 *  - reps:   v = absolute reps (rest: the logged set; ready / working: the cursor set)
 *  - weight: v = absolute kg
 *  - adjustRest: v = ± seconds;  endRest: stop the countdown now (stay in rest, overtime)
 *  - log (v3):  LOG of the set `id` (r = reps to log instead of the GO target)
 *  - next (v3): SET_NEXT of the set `id` (r / w = the GO target's absolute reps / load)
 *  - pause / resume (phase 4, auto pace): PAUSE / RESUME
 *  - setHold (phase 4): SET_HOLD of the set `id`, v = the new total seconds (absolute); `ph` (the
 *    watch's phase key, 'w' hold / 'r' countdown) applies it only in that phase
 *  - autoEnd / autoStart (phase 4): AUTO 'end' / 'start' of the set `id` (the watch's ae / as)
 * v3: `reps`, `adjustRest` and `undo` may name their set with `id` (reps / undo: the logged set;
 * adjustRest: the cursor set); a command naming another set does nothing.
 * D38 (sync v4, from the watch's `cs` list): `endRest` may name the cursor set with `id` (another
 * set: nothing); `undo` with `uk: 'start'` undoes the start of the set `id` (the watch's "Cancel
 * set"); `wg: 1` marks a command whose guards the watch already enforced on its own screen.
 */
export type NativeCommandName =
  | 'start'
  | 'finish'
  | 'undo'
  | 'reps'
  | 'weight'
  | 'adjustRest'
  | 'endRest'
  | 'skipSet'
  | 'skipExercise'
  | 'end'
  | 'log'
  | 'next'
  | 'pause'
  | 'resume'
  | 'setHold'
  | 'autoEnd'
  | 'autoStart'

export interface NativeCommand {
  c: NativeCommandName
  v?: number
  /** When the lifter pressed it (epoch ms). */
  at: number
  /** Per-session increasing sequence number assigned by the native queue. */
  seq: number
  source: 'notification' | 'media' | 'watch'
  /** v3: the set the surface showed (PendingIntent data URI, the watch's `sk`, the media cursor). */
  id?: string
  /** v3 `log`: reps to log instead of the GO target. `next`: the GO target's absolute reps. */
  r?: number
  /** v3 `next`: the GO target's absolute load, kg (null = no load). */
  w?: number | null
  /** `setHold` from the watch: the phase the +10 s was meant for ('w' hold, 'r' countdown; V3-CONTRACTS §14.2). */
  ph?: 'w' | 'r'
  /**
   * D38 (sync v4): the watch measured the 3 s / 2 s guards on its own screen, so the reducer skips
   * START_GUARD_MS, SET_GUARD_MS, LOG_GUARD_MS, the end guard and UNDO_GUARD_MS. The set binding
   * and the phase checks stay. Absent from every other surface and from an older watch.
   */
  wg?: 1
  /** D38 (sync v4) `undo`: 'start' undoes the start of the set `id` only ("Cancel set N"). */
  uk?: 'start'
}

/** 3.0.1: the surfaces the two-tap guards apply to (the phone's card and the app; never the watch). */
export const isTapSource = (source: LogSource | undefined): boolean => source === 'app' || source === 'notification'

/**
 * 3.0.1 (§2.6): a set (or hold) that started less than this long ago is not ended by a press from
 * `source`. The card and the app put "done" where "start" was: SET_GUARD_MS. The watch, the music
 * buttons and an auto-paced hold's Skip (not the start-then-done cycle) keep LOG_GUARD_MS.
 */
export const endGuardMs = (plan: FocusPlan, set: PlanSet | null | undefined, source: LogSource | undefined): number =>
  isTapSource(source) && !isAutoSet(plan, set) ? SET_GUARD_MS : LOG_GUARD_MS

export type FocusEvent =
  /**
   * `setId` / `source` (3.0.1): the set the surface showed (another set: no-op) and where the press
   * came from (the card or the app: START_GUARD_MS and SET_GUARD_MS apply). Both optional.
   */
  | { type: 'TAP'; at: number; setId?: string; source?: LogSource; wg?: 1 }
  /** v3: one action per set (§2.5). `setId`: the set the surface showed (the app may omit it). */
  | { type: 'LOG'; at: number; setId?: string; reps?: number; source?: LogSource; wg?: 1 }
  /** v3: the GO target of the cursor set (absolute values; an edit, never an undo step). */
  | { type: 'SET_NEXT'; at: number; setId?: string; reps?: number | null; weightKg?: number | null }
  /**
   * `setId` (v3): only if the newest undo entry logged that set, and not within UNDO_GUARD_MS.
   * D38: `uk: 'start'` only if the newest entry STARTED that set (and logged nothing); `wg`: no guard.
   */
  | { type: 'UNDO'; at: number; setId?: string; uk?: 'start'; wg?: 1 }
  /** `setId` (v3): the set whose values it edits (rest: the logged set; else the cursor set). */
  | { type: 'SET_REPS'; reps: number | null; at: number; setId?: string }
  | { type: 'SET_WEIGHT'; weightKg: number | null; at: number }
  | { type: 'SKIP_SET'; at: number }
  | { type: 'SKIP_EXERCISE'; at: number }
  | { type: 'JUMP_TO'; exerciseIndex: number; at: number }
  /**
   * v3 (W3-A13): DONE only. "Back to the skipped sets": the skipped set `setId` is open again and the
   * cursor goes to it (`ready`). One undo entry. App-only: no native surface sends it, the native
   * mirror takes the result from the next snapshot.
   */
  | { type: 'REOPEN'; at: number; setId: string }
  /** `setId` (v3): the cursor set the surface showed. */
  | { type: 'ADJUST_REST'; deltaSec: number; at: number; setId?: string }
  /** `setId` (D38): only while the cursor is that set (the watch's End rest names the set it showed). */
  | { type: 'END_REST'; at: number; setId?: string }
  | { type: 'FINISH'; at: number }
  /** Replays queued native commands in order (each with its own time); `at` = drain time. */
  | { type: 'NATIVE'; commands: readonly NativeCommand[]; at: number }
  /* ── phase 4, auto pace (V3-SPEC §9.4); no-ops anywhere else ── */
  | { type: 'PAUSE'; at: number }
  | { type: 'RESUME'; at: number }
  /** Absolute: the hold's (or the countdown's) new total, seconds. No-op unless the cursor is on `setId`. */
  | { type: 'SET_HOLD'; setId: string; holdSec: number; at: number; phase?: 'working' | 'rest' }
  /** The hold reached its target ('end') or the countdown reached 0 ('start'). Idempotent. */
  | { type: 'AUTO'; at: number; setId: string; edge: 'end' | 'start' }
  /** `ready` → the item's get-ready countdown (its transitionSec). */
  | { type: 'PREPARE'; at: number }

/**
 * Side effects for the controller, in order:
 *  - logSet:     mark the set done with `values` at `completedAt` (repo.updateSet / toggleSetDone);
 *                v3 `startedAt` = when the set began (`setStartAt`), stored as WorkoutSet.startedAt
 *  - updateSet:  correct a logged set's values (rest quick entry)
 *  - restoreSet: undo a log: done = false, completedAt = 0, values = the draft from before
 *  - startRest:  (re)start the rest timer so it ends at `endsAt` (`seconds` = whole length left);
 *                `setId` = the upcoming set (timer's "next" line), null when none
 *  - stopRest:   stop / clear the rest timer
 *  - finish:     finish the session (repo.finishSession) and leave focus mode
 * Rests of 0 s (superset partner, drop set) start no timer. v3 phase 4: an auto-paced countdown's
 * startRest carries `quiet: true`: the controller starts no rest timer for it (V3-SPEC §9.4 rule 6).
 */
export type FocusEffect =
  | { type: 'logSet'; setId: string; values: FocusValues; completedAt: number; startedAt?: number }
  | { type: 'updateSet'; setId: string; values: Partial<FocusValues> }
  | { type: 'restoreSet'; setId: string; values: FocusValues }
  | { type: 'startRest'; seconds: number; endsAt: number; setId: string | null; quiet?: true }
  | { type: 'stopRest' }
  | { type: 'finish' }

export interface FocusResult {
  state: FocusState
  effects: FocusEffect[]
}

/* ───────────────────────── Walking the plan ───────────────────────── */

const setAt = (plan: FocusPlan, e: number, s: number): PlanSet | undefined => plan.exercises[e]?.sets[s]
const isOpen = (status: FocusState['status'], set: PlanSet) => !status[set.setId]
const refOf = (set: PlanSet): SetRef => ({ exerciseIndex: set.exerciseIndex, setIndex: set.setIndex, setId: set.setId })

function firstOpenIn(plan: FocusPlan, status: FocusState['status'], e: number, after = -1): PlanSet | null {
  const sets = plan.exercises[e]?.sets ?? []
  return sets.find((s) => s.setIndex > after && isOpen(status, s)) ?? sets.find((s) => isOpen(status, s)) ?? null
}

/** Indices of the superset block containing exercise e (consecutive, same non-empty group, ≥ 2). */
function blockOf(plan: FocusPlan, e: number): number[] {
  const g = plan.exercises[e]?.supersetGroup
  if (!g) return [e]
  let lo = e
  let hi = e
  while (lo > 0 && plan.exercises[lo - 1].supersetGroup === g) lo--
  while (hi < plan.exercises.length - 1 && plan.exercises[hi + 1].supersetGroup === g) hi++
  return hi > lo ? Array.from({ length: hi - lo + 1 }, (_, i) => lo + i) : [e]
}

export interface NextStep {
  set: PlanSet
  /** Rest before it, seconds (0 = straight on). */
  restSec: number
}

/**
 * The set that follows `from` once `from` is closed (logged or skipped) in `status`, and the rest
 * before it. Same order as the classic logger (workout/logic afterTick):
 *  - superset: the next partner with an open set (no rest); after the round's last partner, back
 *    to the first partner with an open set (rest); when the block is finished, onward;
 *  - straight sets: the next open set of the same exercise (rest), else the next exercise with an
 *    open set (rest), else wrap to an earlier exercise with an open set (rest);
 *  - no rest before a drop set.
 */
export function nextAfter(plan: FocusPlan, status: FocusState['status'], from: { exerciseIndex: number; setIndex: number }): NextStep | null {
  const ex = plan.exercises[from.exerciseIndex]
  if (!ex) return null
  const rest = ex.restSec
  // Auto pace (§9.4 rule 4): the countdown before a NEW item is that item's get-ready
  // (transitionSec); between the sides of one item it stays the slot's rest.
  const auto = ex.pace === 'auto'
  const gap = (set: PlanSet, sec: number) =>
    auto && set.exerciseIndex !== from.exerciseIndex ? (plan.exercises[set.exerciseIndex]?.transitionSec ?? ex.transitionSec ?? sec) : sec
  const withRest = (set: PlanSet | null, sec: number): NextStep | null => (set ? { set, restSec: set.kind === 'drop' ? 0 : gap(set, sec) } : null)

  const block = blockOf(plan, from.exerciseIndex)
  let resumeAt = from.exerciseIndex + 1
  if (block.length > 1) {
    const p = block.indexOf(from.exerciseIndex)
    for (let q = p + 1; q < block.length; q++) {
      const open = firstOpenIn(plan, status, block[q])
      if (open) return withRest(open, 0)
    }
    for (const m of block) {
      const open = firstOpenIn(plan, status, m, m === from.exerciseIndex ? from.setIndex : -1)
      if (open) return withRest(open, rest)
    }
    resumeAt = block[block.length - 1] + 1
  } else {
    const same = firstOpenIn(plan, status, from.exerciseIndex, from.setIndex)
    if (same) return withRest(same, rest)
  }
  const n = plan.exercises.length
  for (let i = 0; i < n; i++) {
    const e = (resumeAt + i) % n
    const open = firstOpenIn(plan, status, e)
    if (open) return withRest(open, rest)
  }
  return null
}

/** First open set in plan order (the start of a fresh focus session). */
export function firstOpenSet(plan: FocusPlan, status: FocusState['status']): PlanSet | null {
  for (let e = 0; e < plan.exercises.length; e++) {
    const open = firstOpenIn(plan, status, e)
    if (open) return open
  }
  return null
}

/** Values a set starts with: its target, with a load the lifter changed carried to sets that planned the same load. */
export function prefill(state: Pick<FocusState, 'carry'>, set: PlanSet): FocusValues {
  const c = state.carry
  if (c && c.exerciseIndex === set.exerciseIndex && set.kind !== 'warmup' && set.kind !== 'drop' && sameLoad(c.fromKg, set.target.weightKg))
    return { ...set.target, weightKg: c.weightKg }
  return set.target
}

const sameLoad = (a: number | null, b: number | null) => (a == null && b == null) || (a != null && b != null && Math.abs(a - b) < 0.05)

/**
 * The values a LOG logs and the GO screen shows for `set` (normative, §2.5):
 *  - ready / working: the cursor's pending values (the cursor set's own values, as today);
 *  - rest: the set's prefill with the lifter's GO edit (`cursor.next`) on top. Never the pending
 *    values in rest: those are the LOGGED set's.
 */
export function goValues(state: Pick<FocusState, 'cursor' | 'carry'>, set: PlanSet): { reps: number | null; weightKg: number | null } {
  const c = state.cursor
  if (c.phase !== 'rest') return { reps: c.pendingReps, weightKg: c.pendingWeight }
  const p = prefill(state, set)
  const n = set.setId === c.setId ? c.next : null
  return { reps: n && n.reps !== undefined ? n.reps : p.reps, weightKg: n && n.weightKg !== undefined ? n.weightKg : p.weightKg }
}

/**
 * When a set logged at `at` began (WorkoutSet.startedAt, §2.7):
 *  - explicitly started (working): the working phase's start, exactly;
 *  - logged from GO (ready, or a rest that is over): max(GO time, at − SET_WINDOW_MAX_SEC);
 *  - logged while the rest still counted (rest cut short): max(rest start, at − EARLY_SET_EST_SEC).
 * Never after `at`.
 */
export function setStartAt(state: Pick<FocusState, 'cursor'>, at: number): number {
  const c = state.cursor
  if (c.phase === 'working') return Math.min(at, c.phaseStartedAt)
  if (c.phase === 'rest' && c.restEndsAt != null && at < c.restEndsAt) return Math.min(at, Math.max(c.phaseStartedAt, at - EARLY_SET_EST_SEC * 1000))
  const goAt = c.phase === 'rest' ? (c.restEndsAt ?? c.phaseStartedAt) : c.phaseStartedAt
  return Math.min(at, Math.max(goAt, at - SET_WINDOW_MAX_SEC * 1000))
}

/** The carry after the lifter used `weightKg` on `set` (null = back on plan). */
/** The carried load after `set` was logged (or corrected) at `weightKg`. */
export function carryAfter(prev: Carry | null, set: PlanSet, weightKg: number | null): Carry | null {
  if (set.kind === 'warmup' || set.kind === 'drop') return prev
  if (!sameLoad(weightKg, set.target.weightKg)) return { exerciseIndex: set.exerciseIndex, fromKg: set.target.weightKg, weightKg }
  return prev && prev.exerciseIndex === set.exerciseIndex && sameLoad(prev.fromKg, set.target.weightKg) ? null : prev?.exerciseIndex === set.exerciseIndex ? prev : null
}

/* ───────────────────────── Selectors ───────────────────────── */

/** The cursor set (the one being prepared / performed; in rest the UPCOMING one). */
export function currentSet(plan: FocusPlan, state: FocusState): PlanSet | null {
  const c = state.cursor
  return c.phase === 'done' ? null : (setAt(plan, c.exerciseIndex, c.setIndex) ?? null)
}

/** What comes after the cursor set if it is completed now (working: the preview line). */
export function upcoming(plan: FocusPlan, state: FocusState): NextStep | null {
  const cur = currentSet(plan, state)
  if (!cur) return null
  return nextAfter(plan, { ...state.status, [cur.setId]: 'done' }, cur)
}

export interface FocusProgress {
  /** 1-based exercise number of the cursor / M. */
  exerciseNo: number
  exerciseCount: number
  /** Logged sets / all sets that are not skipped. */
  setsDone: number
  setsTotal: number
}

export function progress(plan: FocusPlan, state: FocusState): FocusProgress {
  let done = 0
  let total = 0
  for (const ex of plan.exercises)
    for (const s of ex.sets) {
      const st = state.status[s.setId]
      if (st === 'skipped') continue
      total++
      if (st === 'done') done++
    }
  const exerciseNo = state.cursor.phase === 'done' ? plan.exercises.length : state.cursor.exerciseIndex + 1
  return { exerciseNo, exerciseCount: plan.exercises.length, setsDone: done, setsTotal: total }
}

/** Whole seconds of rest left (0 in overtime / not resting). */
export function restRemainingSec(state: FocusState, now: number): number {
  const end = state.cursor.phase === 'rest' ? state.cursor.restEndsAt : undefined
  return end == null ? 0 : Math.max(0, Math.ceil((end - now) / 1000))
}

/** Seconds past the end of the rest (0 while counting down / not resting). */
export function overtimeSec(state: FocusState, now: number): number {
  const end = state.cursor.phase === 'rest' ? state.cursor.restEndsAt : undefined
  return end == null ? 0 : Math.max(0, Math.floor((now - end) / 1000))
}

/** The rest timer the state implies at `now` (null = no timer should run). */
export function restTimerAt(state: FocusState, now: number): { seconds: number; endsAt: number; setId: string | null } | null {
  const c = state.cursor
  if (c.phase !== 'rest' || c.restEndsAt == null || c.restEndsAt <= now) return null
  return { seconds: Math.ceil((c.restEndsAt - now) / 1000), endsAt: c.restEndsAt, setId: c.setId }
}

/* ───────────────────────── Auto pace (phase 4) ───────────────────────── */

/** SET_HOLD keeps the target within 1 s … 1 h (the native mirror's HOLD_MAX_SEC). */
export const HOLD_MAX_SEC = 3600
/** PREPARE's countdown when the item names no transitionSec (the research's T2 / T3 get-ready). */
export const AUTO_PREP_SEC = 10

/**
 * The set runs at auto pace: its exercise's `pace` is 'auto' and it is a timed hold with a target
 * (the native rule: an auto step without a hold length is manual).
 */
export function isAutoSet(plan: FocusPlan, set: PlanSet | null | undefined): boolean {
  if (!set) return false
  const ex = plan.exercises[set.exerciseIndex]
  return !!ex && ex.pace === 'auto' && ex.logType === 'duration' && set.target.durationSec != null
}

/** The cursor set runs at auto pace (every phase-4 branch sits behind this). */
export const isAutoNow = (plan: FocusPlan, state: FocusState): boolean => isAutoSet(plan, currentSet(plan, state))

/** The hold's target in seconds: the cursor's (with any +10 s) in working, else the set's planned hold. */
export function holdTarget(set: PlanSet, cursor: Pick<FocusCursor, 'phase' | 'holdSec' | 'setId'>): number {
  if (cursor.phase === 'working' && cursor.setId === set.setId && cursor.holdSec != null) return cursor.holdSec
  return Math.max(0, set.target.durationSec ?? 0)
}

/** An auto-paced countdown: phase rest before an auto-paced set (no rest timer, no rest-end alert). */
export const isQuietRest = (plan: FocusPlan, state: FocusState): boolean => state.cursor.phase === 'rest' && isAutoNow(plan, state)

export interface AutoDue {
  /** When the edge is due (epoch ms): the hold's end, or the countdown's end. */
  at: number
  edge: 'end' | 'start'
  setId: string
}

/**
 * The next auto edge (§9.4 rule 5): the hold ending at its target, or the countdown reaching 0.
 * Null when nothing advances by itself: manual pace, `ready` (it waits for PREPARE or a tap),
 * paused, or done. The controller holds ONE timeout for it and dispatches AUTO with `at = due.at`.
 */
export function autoDue(plan: FocusPlan, state: FocusState): AutoDue | null {
  const c = state.cursor
  const set = currentSet(plan, state)
  if (!set || c.pausedAt != null || !isAutoSet(plan, set)) return null
  if (c.phase === 'working') return { at: c.phaseStartedAt + holdTarget(set, c) * 1000, edge: 'end', setId: set.setId }
  if (c.phase === 'rest') return { at: c.restEndsAt ?? c.phaseStartedAt, edge: 'start', setId: set.setId }
  return null
}

/* ───────────────────────── Init / reconcile ───────────────────────── */

function cursorAt(plan: FocusPlan, state: Pick<FocusState, 'carry'>, set: PlanSet | null, phase: FocusPhase, at: number): FocusCursor {
  if (!set) return { exerciseIndex: plan.exercises.length ? plan.exercises.length - 1 : 0, setIndex: 0, setId: null, phase: 'done', phaseStartedAt: at, pendingReps: null, pendingWeight: null }
  const v = prefill(state, set)
  return { exerciseIndex: set.exerciseIndex, setIndex: set.setIndex, setId: set.setId, phase, phaseStartedAt: at, pendingReps: v.reps, pendingWeight: v.weightKg }
}

function statusFromPlan(plan: FocusPlan): FocusState['status'] {
  const status: FocusState['status'] = {}
  for (const ex of plan.exercises) for (const s of ex.sets) if (s.done) status[s.setId] = 'done'
  return status
}

/** A fresh focus session: `ready` on the first open set (or `done` when nothing is open). */
export function initFocusState(plan: FocusPlan, at: number): FocusState {
  const status = statusFromPlan(plan)
  const base = { carry: null }
  return {
    v: 1,
    sessionId: plan.sessionId,
    rev: 0,
    cursor: cursorAt(plan, base, firstOpenSet(plan, status), 'ready', at),
    status,
    carry: null,
    nativeSeq: 0,
    history: [],
    updatedAt: at,
  }
}

const findSet = (plan: FocusPlan, setId: string | null | undefined): PlanSet | null => {
  if (!setId) return null
  for (const ex of plan.exercises) for (const s of ex.sets) if (s.setId === setId) return s
  return null
}

/**
 * Re-anchors a persisted / older state onto a rebuilt plan (app restart, sets ticked or edited in
 * the classic view, exercises added / removed / reordered):
 *  - status: a set logged in the plan is `done`; one unticked there is open again (except a set
 *    whose logSet write may not have landed yet: `opts.inFlight`, by default every set the undo
 *    history logged); unknown ids drop;
 *  - cursor: follows its setId; if that set is gone or closed, moves to the next open set
 *    (working / ready → ready; rest stays rest); nothing open → done;
 *  - the undo history is dropped when a set it refers to no longer exists.
 * Returns the same object when nothing changed.
 *
 * `opts.inFlight`: the sets whose logSet write has not landed yet. A caller that knows them (the
 * controller lays its unsettled writes over the plan) passes them, so a set unticked elsewhere
 * after its write landed opens again even while its log is still undoable; an empty set on a
 * restore. Without it, every set the undo history logged counts as in flight.
 */
export function reconcile(plan: FocusPlan, state: FocusState, at: number, opts?: { inFlight?: ReadonlySet<string> }): FocusState {
  if (state.sessionId !== plan.sessionId) return initFocusState(plan, at)
  const ids = new Set<string>()
  const status: FocusState['status'] = {}
  // Sets focus mode logged stay done even if this plan does not show it yet: the logSet write may
  // not have landed when the plan was rebuilt.
  const inFlight = opts?.inFlight ?? new Set(state.history.flatMap((h) => h.logged))
  for (const ex of plan.exercises)
    for (const s of ex.sets) {
      ids.add(s.setId)
      const was = state.status[s.setId]
      if (s.done || (was === 'done' && inFlight.has(s.setId))) status[s.setId] = 'done'
      else if (was === 'skipped') status[s.setId] = 'skipped'
    }
  const c = state.cursor
  let cursor = c
  if (c.phase !== 'done' || firstOpenSet(plan, status)) {
    const anchor = findSet(plan, c.setId)
    if (anchor && !status[anchor.setId] && c.phase !== 'done') {
      if (anchor.exerciseIndex !== c.exerciseIndex || anchor.setIndex !== c.setIndex) cursor = { ...c, exerciseIndex: anchor.exerciseIndex, setIndex: anchor.setIndex }
    } else {
      const from = anchor ?? findSet(plan, c.logged?.setId)
      const next = from ? nextAfter(plan, status, from)?.set ?? null : firstOpenSet(plan, status)
      if (!next) cursor = cursorAt(plan, state, null, 'done', at)
      else if (c.phase === 'rest') cursor = { ...withoutNext(c), exerciseIndex: next.exerciseIndex, setIndex: next.setIndex, setId: next.setId }
      else cursor = cursorAt(plan, state, next, 'ready', at)
    }
  }
  if (cursor.phase === 'rest' && cursor.logged) {
    const lg = findSet(plan, cursor.logged.setId)
    if (!lg || status[lg.setId] !== 'done') cursor = { ...cursor, logged: null }
    else if (lg.exerciseIndex !== cursor.logged.exerciseIndex || lg.setIndex !== cursor.logged.setIndex) cursor = { ...cursor, logged: refOf(lg) }
  }
  const sameStatus = Object.keys(status).length === Object.keys(state.status).length && Object.entries(status).every(([k, v]) => state.status[k] === v)
  const historyOk = state.history.every((h) => h.logged.every((id) => ids.has(id)) && (!h.before.cursor.setId || ids.has(h.before.cursor.setId)))
  if (sameStatus && cursor === c && historyOk) return state
  return { ...state, rev: state.rev + 1, status, cursor, history: historyOk ? state.history : [], updatedAt: at }
}

/* ───────────────────────── Reducer ───────────────────────── */

const NOOP = (state: FocusState): FocusResult => ({ state, effects: [] })

/** The cursor without its GO edit (the set it named is no longer the cursor set). */
function withoutNext(c: FocusCursor): FocusCursor {
  if (c.next === undefined) return c
  const { next: _n, ...rest } = c
  void _n
  return rest
}

/** The cursor for a user-made move inside a rest (skip, jump): no GO edit, no pause, no +10 s. */
function moved(c: FocusCursor): FocusCursor {
  const { pausedAt: _p, holdSec: _h, ...rest } = withoutNext(c)
  void _p
  void _h
  return rest
}

/** An edit of the cursor: no undo entry, no effects. */
function edited(state: FocusState, cursor: FocusCursor, at: number): FocusResult {
  return { state: { ...state, cursor, rev: state.rev + 1, updatedAt: at }, effects: [] }
}

function commit(
  prev: FocusState,
  next: Pick<FocusState, 'cursor' | 'status' | 'carry'> & Partial<Pick<FocusState, 'lastLogAt'>>,
  effects: FocusEffect[],
  undo: Omit<FocusUndoEntry, 'before' | 'at'> | null,
  at: number,
): FocusResult {
  const { history: _h, ...before } = prev
  void _h
  const history = undo ? [...prev.history, { before, at, ...undo }].slice(-UNDO_LIMIT) : prev.history
  return {
    state: { ...prev, ...next, rev: prev.rev + 1, history, updatedAt: at },
    effects,
  }
}

function logValues(ex: PlanExercise, c: FocusCursor, at: number): FocusValues {
  // A hold ended while paused counts its time up to the pause (auto pace; RESUME already moved
  // phaseStartedAt by every earlier pause, so this is the time held, net of pauses).
  const to = c.pausedAt != null ? Math.min(at, c.pausedAt) : at
  if (ex.logType === 'duration')
    return { weightKg: c.pendingWeight, reps: null, durationSec: Math.max(0, Math.round((to - c.phaseStartedAt) / 1000)) }
  return { weightKg: c.pendingWeight, reps: c.pendingReps, durationSec: null }
}

function tap(plan: FocusPlan, state: FocusState, at: number): FocusResult {
  const c = state.cursor
  const set = currentSet(plan, state)
  if (c.phase === 'done' || !set) return NOOP(state)

  if (c.phase === 'ready' || c.phase === 'rest') {
    // Start the cursor set. From rest its values are the GO values now: the prefill (a correction
    // made during the rest may have moved the carried load) with the lifter's GO edit on top.
    const v = goValues(state, set)
    const cursor: FocusCursor = {
      exerciseIndex: set.exerciseIndex,
      setIndex: set.setIndex,
      setId: set.setId,
      phase: 'working',
      phaseStartedAt: at,
      pendingReps: v.reps,
      pendingWeight: v.weightKg,
    }
    const quiet = isAutoSet(plan, set)
    return commit(state, { cursor, status: state.status, carry: state.carry }, c.phase === 'rest' && !quiet ? [{ type: 'stopRest' }] : [], { logged: [], start: set.setId }, at)
  }

  // working → log the set → rest / done
  const ex = plan.exercises[set.exerciseIndex]
  return logNow(plan, state, set, logValues(ex, c, at), at, c.phaseStartedAt, null, [])
}

/**
 * TAP as an event (3.0.1, §2.6): the start-then-done cycle of the card and the app. A TAP naming
 * another set than the cursor's does nothing; from the card or the app, a start within
 * START_GUARD_MS of the last log and an end within SET_GUARD_MS of the set's start do nothing.
 * `wg` (D38): the watch enforced the guards on its own screen; the set binding stays.
 * The auto edges call `tap` directly and never pass through here.
 */
function tapEvent(plan: FocusPlan, state: FocusState, ev: Extract<FocusEvent, { type: 'TAP' }>): FocusResult {
  const c = state.cursor
  if (ev.setId != null && ev.setId !== c.setId) return NOOP(state)
  if (isTapSource(ev.source) && !ev.wg) {
    if ((c.phase === 'ready' || c.phase === 'rest') && state.lastLogAt != null && ev.at - state.lastLogAt < START_GUARD_MS) return NOOP(state)
    if (c.phase === 'working' && ev.at - c.phaseStartedAt < endGuardMs(plan, currentSet(plan, state), ev.source)) return NOOP(state)
  }
  return tap(plan, state, ev.at)
}

/**
 * Logs `set` with `values` at `at` (it began at `startedAt`), then the rest before the next open
 * set (a 0 s transition starts no timer), or done. One undo entry. `pre`: effects before the log
 * (stopRest when a rest is cut short).
 */
function logNow(
  plan: FocusPlan,
  state: FocusState,
  set: PlanSet,
  values: FocusValues,
  at: number,
  startedAt: number,
  source: LogSource | null,
  pre: FocusEffect[],
): FocusResult {
  const status = { ...state.status, [set.setId]: 'done' as const }
  const carry = carryAfter(state.carry, set, values.weightKg)
  const effects: FocusEffect[] = [...pre, { type: 'logSet', setId: set.setId, values, completedAt: at, startedAt: Math.min(at, startedAt) }]
  const logged = { logged: [set.setId], drafts: { [set.setId]: set.draft }, ...(source ? { source } : {}) }
  const next = nextAfter(plan, status, set)
  if (!next) {
    const cursor: FocusCursor = { ...cursorAt(plan, { carry }, null, 'done', at), exerciseIndex: set.exerciseIndex, setIndex: set.setIndex }
    return commit(state, { cursor, status, carry, lastLogAt: at }, effects, logged, at)
  }
  const restEndsAt = at + next.restSec * 1000
  const cursor: FocusCursor = {
    exerciseIndex: next.set.exerciseIndex,
    setIndex: next.set.setIndex,
    setId: next.set.setId,
    phase: 'rest',
    phaseStartedAt: at,
    restEndsAt,
    restSec: next.restSec,
    pendingReps: values.reps,
    pendingWeight: values.weightKg,
    logged: refOf(set),
  }
  if (next.restSec > 0)
    effects.push({ type: 'startRest', seconds: next.restSec, endsAt: restEndsAt, setId: next.set.setId, ...(isAutoSet(plan, next.set) ? { quiet: true as const } : {}) })
  return commit(state, { cursor, status, carry, lastLogAt: at }, effects, logged, at)
}

/** LOG (§2.5): the first matching row of the table wins. `wg` (D38) skips the guards (rows 3 and 4). */
function log(plan: FocusPlan, state: FocusState, ev: Extract<FocusEvent, { type: 'LOG' }>): FocusResult {
  const c = state.cursor
  const set = currentSet(plan, state)
  const at = ev.at
  if (c.phase === 'done' || !set) return NOOP(state) // 1
  if (ev.setId != null && ev.setId !== c.setId) return NOOP(state) // 2: a stale surface
  if (!ev.wg && state.lastLogAt != null && at - state.lastLogAt < LOG_GUARD_MS) return NOOP(state) // 3: double tap
  const ex = plan.exercises[set.exerciseIndex]
  const reps = ev.reps != null && Number.isFinite(ev.reps) ? Math.max(0, Math.round(ev.reps)) : null
  if (c.phase === 'working') {
    // 4: ends the set like TAP. No set (or hold) is shorter than the guard: a second press on a
    // surface that showed the same set (the hold's start, then its end) does nothing. The card and
    // the app put "done" where "start" was, so their guard is longer (SET_GUARD_MS; not in auto pace).
    if (!ev.wg && at - c.phaseStartedAt < endGuardMs(plan, set, ev.source)) return NOOP(state)
    const values = logValues(ex, c, at)
    if (reps != null && ex.logType !== 'duration') values.reps = reps
    return logNow(plan, state, set, values, at, c.phaseStartedAt, ev.source ?? null, [])
  }
  // 5: a timed set starts its hold (the only start step left).
  if (ex.logType === 'duration') return tap(plan, state, at)
  // 6: a set counted in reps is started and logged in one step.
  const go = goValues(state, set)
  const values: FocusValues = { weightKg: go.weightKg, reps: reps ?? go.reps, durationSec: null }
  return logNow(plan, state, set, values, at, setStartAt(state, at), ev.source ?? null, c.phase === 'rest' ? [{ type: 'stopRest' }] : [])
}

/** SET_NEXT (§2.5): the GO target of the cursor set. */
function setNext(plan: FocusPlan, state: FocusState, ev: Extract<FocusEvent, { type: 'SET_NEXT' }>): FocusResult {
  const c = state.cursor
  if (c.phase === 'done' || (ev.setId != null && ev.setId !== c.setId)) return NOOP(state)
  const patch: { reps?: number | null; weightKg?: number | null } = {}
  if (ev.reps !== undefined) patch.reps = ev.reps == null ? null : Math.max(0, Math.round(ev.reps))
  if (ev.weightKg !== undefined) patch.weightKg = ev.weightKg
  if (c.phase !== 'rest') return setValue(plan, state, patch, ev.at)
  const next: NextTarget = { ...(c.next ?? {}), ...patch }
  const was = c.next ?? {}
  if (next.reps === was.reps && next.weightKg === was.weightKg) return NOOP(state)
  return { state: { ...state, cursor: { ...c, next }, rev: state.rev + 1, updatedAt: ev.at }, effects: [] }
}

function undo(plan: FocusPlan, state: FocusState, ev: Extract<FocusEvent, { type: 'UNDO' }>): FocusResult {
  const { at, setId } = ev
  const entry = state.history[state.history.length - 1]
  if (!entry) return NOOP(state)
  if (setId != null) {
    // The card's undo names the set it shows as logged: only that log, and not the second tap of
    // a bouncy double tap on ✓ that lands on the undo pill replacing it. D38: the watch's "Cancel
    // set N" names the set it showed running: only the START of that set.
    if (ev.uk === 'start' ? entry.start !== setId || entry.logged.length > 0 : !entry.logged.includes(setId)) return NOOP(state)
    const loggedAt = entry.at ?? state.lastLogAt
    if (!ev.wg && loggedAt != null && at - loggedAt < UNDO_GUARD_MS) return NOOP(state)
  } else if (ev.uk === 'start') return NOOP(state)
  const effects: FocusEffect[] = []
  // The values from before the log, not the plan's current draft: once the log has landed that
  // holds the logged (or corrected) values.
  for (const id of entry.logged) effects.push({ type: 'restoreSet', setId: id, values: entry.drafts?.[id] ?? NO_VALUES })
  const b = entry.before.cursor
  let before = entry.before
  if ((b.phase === 'working' || b.phase === 'rest') && isAutoSet(plan, setAt(plan, b.exerciseIndex, b.setIndex))) {
    // Auto pace: back where it was, PAUSED at the moment the step happened, so the hold (or the
    // countdown) does not run out at once behind the lifter's back; Resume goes on from there.
    const when = Math.min(b.pausedAt ?? entry.at ?? at, at)
    before = { ...before, cursor: { ...b, pausedAt: when } }
  } else if (b.phase === 'rest' && b.restEndsAt != null && b.restEndsAt > at)
    effects.push({ type: 'startRest', seconds: Math.ceil((b.restEndsAt - at) / 1000), endsAt: b.restEndsAt, setId: b.setId })
  else if (state.cursor.phase === 'rest' && !isQuietRest(plan, state)) effects.push({ type: 'stopRest' })
  return {
    state: { ...before, nativeSeq: state.nativeSeq, rev: state.rev + 1, history: state.history.slice(0, -1), updatedAt: at },
    effects,
  }
}

function setValue(plan: FocusPlan, state: FocusState, patch: { reps?: number | null; weightKg?: number | null }, at: number, setId?: string): FocusResult {
  const c = state.cursor
  if (c.phase === 'done') return NOOP(state)
  if (setId != null && setId !== (c.phase === 'rest' ? c.logged?.setId : c.setId)) return NOOP(state)
  const reps = patch.reps !== undefined ? (patch.reps == null ? null : Math.max(0, Math.round(patch.reps))) : c.pendingReps
  const weight = patch.weightKg !== undefined ? patch.weightKg : c.pendingWeight
  if (reps === c.pendingReps && weight === c.pendingWeight) return NOOP(state)
  const cursor = { ...c, pendingReps: reps, pendingWeight: weight }
  const effects: FocusEffect[] = []
  let carry = state.carry
  if (c.phase === 'rest' && c.logged) {
    const values: Partial<FocusValues> = {}
    if (patch.reps !== undefined) values.reps = reps
    if (patch.weightKg !== undefined) values.weightKg = weight
    effects.push({ type: 'updateSet', setId: c.logged.setId, values })
    // A corrected load carries to the next sets that planned the same load.
    const lg = setAt(plan, c.logged.exerciseIndex, c.logged.setIndex)
    if (patch.weightKg !== undefined && lg) carry = carryAfter(state.carry, lg, weight)
  }
  return { state: { ...state, cursor, carry, rev: state.rev + 1, updatedAt: at }, effects }
}

function skip(plan: FocusPlan, state: FocusState, whole: boolean, at: number): FocusResult {
  const c = state.cursor
  const set = currentSet(plan, state)
  if (!set) return NOOP(state)
  const status = { ...state.status }
  const ex = plan.exercises[set.exerciseIndex]
  const closed = whole ? ex.sets.filter((s) => isOpen(status, s)) : [set]
  for (const s of closed) status[s.setId] = 'skipped'
  const last = whole ? ex.sets[ex.sets.length - 1] : set
  const next = nextAfter(plan, status, last)
  const effects: FocusEffect[] = []
  let cursor: FocusCursor
  if (!next) {
    cursor = cursorAt(plan, state, null, 'done', at)
    if (c.phase === 'rest' && !isQuietRest(plan, state)) effects.push({ type: 'stopRest' })
  } else if (c.phase === 'rest') {
    cursor = { ...moved(c), exerciseIndex: next.set.exerciseIndex, setIndex: next.set.setIndex, setId: next.set.setId }
  } else cursor = cursorAt(plan, state, next.set, 'ready', at)
  return commit(state, { cursor, status, carry: state.carry }, effects, { logged: [] }, at)
}

function jump(plan: FocusPlan, state: FocusState, exerciseIndex: number, at: number): FocusResult {
  const c = state.cursor
  const target = firstOpenIn(plan, state.status, exerciseIndex)
  if (!target || (c.phase !== 'done' && c.exerciseIndex === exerciseIndex)) return NOOP(state)
  const cursor: FocusCursor =
    c.phase === 'rest'
      ? { ...moved(c), exerciseIndex: target.exerciseIndex, setIndex: target.setIndex, setId: target.setId }
      : cursorAt(plan, state, target, 'ready', at)
  return commit(state, { cursor, status: state.status, carry: state.carry }, [], { logged: [] }, at)
}

/** REOPEN: from DONE, a skipped set becomes open again and the cursor goes to it. */
function reopen(plan: FocusPlan, state: FocusState, setId: string, at: number): FocusResult {
  const set = findSet(plan, setId)
  if (state.cursor.phase !== 'done' || !set || state.status[setId] !== 'skipped') return NOOP(state)
  const { [setId]: _s, ...status } = state.status
  void _s
  return commit(state, { cursor: cursorAt(plan, state, set, 'ready', at), status, carry: state.carry }, [], { logged: [] }, at)
}

function adjustRest(plan: FocusPlan, state: FocusState, deltaSec: number, at: number, setId?: string): FocusResult {
  const c = state.cursor
  if (c.phase !== 'rest' || !deltaSec || (setId != null && setId !== c.setId)) return NOOP(state)
  const base = Math.max(c.restEndsAt ?? at, at)
  const restEndsAt = Math.max(at, base + deltaSec * 1000)
  const cursor = { ...c, restEndsAt, restSec: Math.max(0, (c.restSec ?? 0) + deltaSec) }
  // An auto-paced countdown is quiet: it never touches the rest timer.
  if (isQuietRest(plan, state)) return edited(state, cursor, at)
  const effects: FocusEffect[] = restEndsAt > at ? [{ type: 'startRest', seconds: Math.ceil((restEndsAt - at) / 1000), endsAt: restEndsAt, setId: c.setId }] : [{ type: 'stopRest' }]
  return { state: { ...state, cursor, rev: state.rev + 1, updatedAt: at }, effects }
}

function endRest(plan: FocusPlan, state: FocusState, at: number, setId?: string): FocusResult {
  const c = state.cursor
  if (c.phase !== 'rest' || (c.restEndsAt ?? 0) <= at || (setId != null && setId !== c.setId)) return NOOP(state)
  return { state: { ...state, cursor: { ...c, restEndsAt: at }, rev: state.rev + 1, updatedAt: at }, effects: isQuietRest(plan, state) ? [] : [{ type: 'stopRest' }] }
}

/* ── phase 4, auto pace (V3-SPEC §9.4; the native mirror applies the same rules, V3-CONTRACTS §14.2) ── */

function pause(plan: FocusPlan, state: FocusState, at: number): FocusResult {
  const c = state.cursor
  if (c.pausedAt != null || (c.phase !== 'working' && c.phase !== 'rest') || !isAutoNow(plan, state)) return NOOP(state)
  return edited(state, { ...c, pausedAt: at }, at)
}

function resume(state: FocusState, at: number): FocusResult {
  const c = state.cursor
  if (c.pausedAt == null) return NOOP(state)
  const shift = Math.max(0, at - c.pausedAt)
  const { pausedAt: _p, ...rest } = c
  void _p
  const cursor: FocusCursor = { ...rest, phaseStartedAt: c.phaseStartedAt + shift }
  if (c.restEndsAt != null) cursor.restEndsAt = c.restEndsAt + shift
  return edited(state, cursor, at)
}

function setHold(plan: FocusPlan, state: FocusState, ev: Extract<FocusEvent, { type: 'SET_HOLD' }>): FocusResult {
  const c = state.cursor
  const set = currentSet(plan, state)
  if (!set || ev.setId !== c.setId || !Number.isFinite(ev.holdSec) || !isAutoSet(plan, set)) return NOOP(state)
  // The watch's +10 s names its phase: one meant for the countdown never lands on the hold the phone started meanwhile.
  if (ev.phase != null && ev.phase !== c.phase) return NOOP(state)
  const sec = Math.max(1, Math.min(HOLD_MAX_SEC, Math.round(ev.holdSec)))
  if (c.phase === 'working') return sec === holdTarget(set, c) ? NOOP(state) : edited(state, { ...c, holdSec: sec }, ev.at)
  if (c.phase === 'rest') {
    const restEndsAt = c.phaseStartedAt + sec * 1000
    return c.restSec === sec && c.restEndsAt === restEndsAt ? NOOP(state) : edited(state, { ...c, restSec: sec, restEndsAt }, ev.at)
  }
  return NOOP(state)
}

function autoEdge(plan: FocusPlan, state: FocusState, ev: Extract<FocusEvent, { type: 'AUTO' }>): FocusResult {
  const c = state.cursor
  const set = currentSet(plan, state)
  if (!set || ev.setId !== c.setId || c.pausedAt != null || !isAutoSet(plan, set)) return NOOP(state)
  // TAP's own branches, at the due time at the latest: a hold logs exactly its target.
  if (ev.edge === 'end' && c.phase === 'working') return tap(plan, state, Math.min(ev.at, c.phaseStartedAt + holdTarget(set, c) * 1000))
  if (ev.edge === 'start' && c.phase === 'rest') return tap(plan, state, Math.min(ev.at, c.restEndsAt ?? c.phaseStartedAt))
  return NOOP(state)
}

function prepare(plan: FocusPlan, state: FocusState, at: number): FocusResult {
  const c = state.cursor
  const set = currentSet(plan, state)
  if (c.phase !== 'ready' || !set || !isAutoSet(plan, set)) return NOOP(state)
  const sec = Math.max(0, Math.round(plan.exercises[set.exerciseIndex].transitionSec ?? AUTO_PREP_SEC))
  const restEndsAt = at + sec * 1000
  const cursor: FocusCursor = {
    exerciseIndex: set.exerciseIndex,
    setIndex: set.setIndex,
    setId: set.setId,
    phase: 'rest',
    phaseStartedAt: at,
    restEndsAt,
    restSec: sec,
    pendingReps: null,
    pendingWeight: null,
    logged: null,
  }
  const effects: FocusEffect[] = sec > 0 ? [{ type: 'startRest', seconds: sec, endsAt: restEndsAt, setId: set.setId, quiet: true }] : []
  return { state: { ...state, cursor, rev: state.rev + 1, updatedAt: at }, effects }
}

function finish(plan: FocusPlan, state: FocusState, at: number): FocusResult {
  const effects: FocusEffect[] = []
  if (state.cursor.phase === 'rest' && !isQuietRest(plan, state)) effects.push({ type: 'stopRest' })
  effects.push({ type: 'finish' })
  const cursor = { ...cursorAt(plan, state, null, 'done', at), exerciseIndex: state.cursor.exerciseIndex, setIndex: state.cursor.setIndex }
  return { state: { ...state, cursor, history: [], rev: state.rev + 1, updatedAt: at }, effects }
}

/** Maps one native command to a reducer event (null = not applicable in this phase). */
export function nativeToEvent(cmd: NativeCommand, phase: FocusPhase): Exclude<FocusEvent, { type: 'NATIVE' }> | null {
  const at = cmd.at
  switch (cmd.c) {
    case 'start':
    case 'finish': {
      if (cmd.c === 'start' ? phase !== 'ready' && phase !== 'rest' : phase !== 'working') return null
      const ev: Extract<FocusEvent, { type: 'TAP' }> = { type: 'TAP', at, source: cmd.source }
      if (cmd.id != null) ev.setId = cmd.id
      if (cmd.wg) ev.wg = 1
      return ev
    }
    case 'undo': {
      const ev: Extract<FocusEvent, { type: 'UNDO' }> = { type: 'UNDO', at }
      if (cmd.id != null) ev.setId = cmd.id
      if (cmd.uk === 'start') ev.uk = 'start'
      if (cmd.wg) ev.wg = 1
      return ev
    }
    case 'reps':
      return cmd.v == null ? null : cmd.id != null ? { type: 'SET_REPS', reps: cmd.v, at, setId: cmd.id } : { type: 'SET_REPS', reps: cmd.v, at }
    case 'weight':
      return cmd.v == null ? null : { type: 'SET_WEIGHT', weightKg: cmd.v, at }
    case 'adjustRest':
      return !cmd.v ? null : cmd.id != null ? { type: 'ADJUST_REST', deltaSec: cmd.v, at, setId: cmd.id } : { type: 'ADJUST_REST', deltaSec: cmd.v, at }
    case 'log': {
      const ev: Extract<FocusEvent, { type: 'LOG' }> = { type: 'LOG', at, source: cmd.source }
      if (cmd.id != null) ev.setId = cmd.id
      if (cmd.r != null) ev.reps = cmd.r
      if (cmd.wg) ev.wg = 1
      return ev
    }
    case 'next': {
      if (cmd.r === undefined && cmd.w === undefined) return null
      const ev: Extract<FocusEvent, { type: 'SET_NEXT' }> = { type: 'SET_NEXT', at }
      if (cmd.id != null) ev.setId = cmd.id
      if (cmd.r !== undefined) ev.reps = cmd.r
      if (cmd.w !== undefined) ev.weightKg = cmd.w
      return ev
    }
    case 'endRest':
      return cmd.id != null ? { type: 'END_REST', at, setId: cmd.id } : { type: 'END_REST', at }
    case 'skipSet':
      return { type: 'SKIP_SET', at }
    case 'skipExercise':
      return { type: 'SKIP_EXERCISE', at }
    case 'end':
      return { type: 'FINISH', at }
    case 'pause':
      return { type: 'PAUSE', at }
    case 'resume':
      return { type: 'RESUME', at }
    case 'setHold':
      if (cmd.v == null || cmd.id == null) return null
      return cmd.ph ? { type: 'SET_HOLD', setId: cmd.id, holdSec: cmd.v, at, phase: cmd.ph === 'w' ? 'working' : 'rest' } : { type: 'SET_HOLD', setId: cmd.id, holdSec: cmd.v, at }
    case 'autoEnd':
      return cmd.id != null ? { type: 'AUTO', at, setId: cmd.id, edge: 'end' } : null
    case 'autoStart':
      return cmd.id != null ? { type: 'AUTO', at, setId: cmd.id, edge: 'start' } : null
  }
}

const isTimer = (e: FocusEffect) => e.type === 'startRest' || e.type === 'stopRest'

function native(plan: FocusPlan, state: FocusState, commands: readonly NativeCommand[], at: number): FocusResult {
  let s = state
  const effects: FocusEffect[] = []
  let applied = false
  for (const cmd of [...commands].sort((a, b) => a.seq - b.seq)) {
    if (cmd.seq <= s.nativeSeq) continue
    const ev = nativeToEvent(cmd, s.cursor.phase)
    const r = ev ? focusReducer(plan, s, ev) : NOOP(s)
    s = { ...r.state, nativeSeq: cmd.seq }
    effects.push(...r.effects)
    applied = true
  }
  if (!applied) return NOOP(state)
  // Timer effects collapse into one that matches the final state at drain time. An auto-paced
  // countdown is quiet (no rest timer), so it neither starts one nor needs one stopped.
  const out: FocusEffect[] = effects.filter((e) => !isTimer(e))
  const loud = effects.filter((e) => isTimer(e) && !(e.type === 'startRest' && e.quiet))
  const timer = isQuietRest(plan, s) ? null : restTimerAt(s, at)
  if (timer) out.splice(out[out.length - 1]?.type === 'finish' ? out.length - 1 : out.length, 0, { type: 'startRest', ...timer })
  else if (loud.length > 0 || (state.cursor.phase === 'rest' && !isQuietRest(plan, state))) {
    const fin = out.findIndex((e) => e.type === 'finish')
    out.splice(fin < 0 ? out.length : fin, 0, { type: 'stopRest' })
  }
  return { state: { ...s, rev: s.rev === state.rev ? s.rev + 1 : s.rev, updatedAt: Math.max(s.updatedAt, at) }, effects: out }
}

/** The focus-mode reducer. Pure: same inputs → same outputs; never mutates its arguments. */
export function focusReducer(plan: FocusPlan, state: FocusState, event: FocusEvent): FocusResult {
  switch (event.type) {
    case 'TAP':
      return tapEvent(plan, state, event)
    case 'LOG':
      return log(plan, state, event)
    case 'SET_NEXT':
      return setNext(plan, state, event)
    case 'UNDO':
      return undo(plan, state, event)
    case 'SET_REPS':
      return setValue(plan, state, { reps: event.reps }, event.at, event.setId)
    case 'SET_WEIGHT':
      return setValue(plan, state, { weightKg: event.weightKg }, event.at)
    case 'SKIP_SET':
      return skip(plan, state, false, event.at)
    case 'SKIP_EXERCISE':
      return skip(plan, state, true, event.at)
    case 'JUMP_TO':
      return jump(plan, state, event.exerciseIndex, event.at)
    case 'REOPEN':
      return reopen(plan, state, event.setId, event.at)
    case 'ADJUST_REST':
      return adjustRest(plan, state, event.deltaSec, event.at, event.setId)
    case 'END_REST':
      return endRest(plan, state, event.at, event.setId)
    case 'FINISH':
      return finish(plan, state, event.at)
    case 'NATIVE':
      return native(plan, state, event.commands, event.at)
    case 'PAUSE':
      return pause(plan, state, event.at)
    case 'RESUME':
      return resume(state, event.at)
    case 'SET_HOLD':
      return setHold(plan, state, event)
    case 'AUTO':
      return autoEdge(plan, state, event)
    case 'PREPARE':
      return prepare(plan, state, event.at)
  }
}
