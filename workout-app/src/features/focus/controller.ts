/**
 * Pure parts of the focus-mode controller (useFocusController.ts), unit-tested in
 * controller.test.ts. No React, no Dexie: inputs in, data out.
 *
 *  - ghosts exactly like the classic logger (ExerciseBlock): suggestNext → matchPrevious →
 *    resolveGhosts, with the same increment / deload-floor / bar / slot-target inputs;
 *  - optimistic set overrides, so a plan rebuilt while a write is in flight already shows it;
 *  - restoring a persisted FocusState, following untouched targets, the undo-chip transition,
 *    the rest-timer meta, timer drift (rest changed from the old notification), the tap guard
 *    and the ordered effect runner.
 */
import { inferIncrementKg, suggestNext, type SessionSets, type Suggestion } from '@/core/progression'
import type { ExerciseDef, Locale, Program, Session, SessionExercise, Units, WorkoutSet } from '@/core/types'
import { stepFor, toDisplay } from '@/core/units'
import type { RestMeta } from '@/features/timer/api'
import { matchPrevious, nextSetText, resolveGhosts, type Values } from '@/features/workout/logic'
import { deloadFloorOf, suggestionIncrementKg } from '@/features/workout/suggest'
import {
  carryAfter,
  currentSet,
  initFocusState,
  nextAfter,
  prefill,
  reconcile,
  type FocusCursor,
  type FocusEffect,
  type FocusEvent,
  type FocusPlan,
  type FocusState,
  type FocusUndoEntry,
  type FocusValues,
  type LogSource,
  type NativeCommand,
  type PlanSet,
} from './machine'
import type { RestoredSession } from '@/native/workoutSession'

/* ───────────────────────── Ghosts (= classic logger) ───────────────────────── */

export interface ExerciseGhostInput {
  se: Pick<SessionExercise, 'id' | 'repMin' | 'repMax'>
  ex: Pick<ExerciseDef, 'logType' | 'incrementKg'> & Partial<Pick<ExerciseDef, 'equipment'>>
  /** This session exercise's sets (live). */
  sets: readonly WorkoutSet[]
  /** Recent finished sessions of the exercise, newest first (getRecentSessionsForExercise(…, 3)). */
  recent: readonly SessionSets[]
  /** The lifter's own weight step (ExercisePrefs.incrementKg). */
  ownIncrementKg?: number | null
  /** The program slot's target weight while the exercise still is the slot's one. */
  targetKg?: number | null
  units: Units
  /** Settings.barKg: barbell deloads stop at the empty bar. */
  barKg: number
  /** Clock for break detection (tests). */
  now?: number
}

export interface ExerciseGhosts {
  ghosts: Map<string, Values>
  /** Last session's set at the same position (the "previous" column). */
  previous: Map<string, WorkoutSet | undefined>
  suggestion: Suggestion | null
  /** Step suggestions use. */
  incrementKg: number
  /** Step the weight steppers use (follows loads ticked today, like the classic keypad). */
  stepKg: number
}

/** The classic logger's ghosts for one exercise (components/ExerciseBlock.tsx, same inputs). */
export function exerciseGhosts(i: ExerciseGhostInput): ExerciseGhosts {
  const { se, ex, units } = i
  const sets = [...i.sets]
  const recent = [...i.recent]
  const incrementKg = suggestionIncrementKg(i.ownIncrementKg, ex.incrementKg, recent[0]?.sets, units)
  const todayLoads = sets.filter((x) => x.done && x.weightKg != null).map((x) => x.weightKg!)
  const stepKg = i.ownIncrementKg != null || !todayLoads.length ? incrementKg : inferIncrementKg(incrementKg, todayLoads, units)
  const bar = ex.equipment === 'barbell' ? i.barKg : undefined
  const suggestion =
    ex.logType === 'duration'
      ? null
      : suggestNext(recent, se.repMin, se.repMax, incrementKg, { units, barKg: bar, deloadFloor: deloadFloorOf(ex), now: i.now })
  const previous = matchPrevious(sets, recent[0]?.sets)
  const ghosts = resolveGhosts({
    sets,
    previous,
    suggestion,
    logType: ex.logType,
    repMin: se.repMin,
    repMax: se.repMax,
    incrementKg,
    units,
    targetKg: ex.logType !== 'duration' ? (i.targetKg ?? null) : null,
  })
  return { ghosts, previous, suggestion, incrementKg, stepKg }
}

/** Program slot targets by session exercise id (only while the exercise still is the slot's one). */
export function slotTargets(
  program: Pick<Program, 'workouts'> | null | undefined,
  session: Pick<Session, 'workoutId' | 'exercises'>,
): Map<string, number> {
  const m = new Map<string, number>()
  const workout = program?.workouts.find((w) => w.id === session.workoutId)
  if (!workout) return m
  for (const se of session.exercises) {
    const slot = se.slotId ? workout.exercises.find((x) => x.id === se.slotId) : undefined
    if (slot && slot.exerciseId === se.exerciseId && slot.targetKg != null) m.set(se.id, slot.targetKg)
  }
  return m
}

/**
 * True when some set is filed under a session exercise the session does not list: the session
 * and its sets come from two live queries, so a write to both (swap, remove) shows up half-done
 * for a moment.
 */
export function isPartialSnapshot(exercises: readonly Pick<SessionExercise, 'id'>[], sets: readonly Pick<WorkoutSet, 'sessionExerciseId'>[]): boolean {
  const ids = new Set(exercises.map((e) => e.id))
  return sets.some((s) => !ids.has(s.sessionExerciseId))
}

/* ───────────────────────── Optimistic overrides ───────────────────────── */

export type SetOverride = Partial<Pick<WorkoutSet, 'done' | 'completedAt' | 'weightKg' | 'reps' | 'durationSec'>>

/** What a DB effect will write, as an override for the plan until the live query shows it. */
export function overrideOf(effect: FocusEffect): [string, SetOverride] | null {
  switch (effect.type) {
    case 'logSet':
      return [effect.setId, { ...effect.values, done: true, completedAt: effect.completedAt }]
    case 'updateSet':
      return [effect.setId, { ...effect.values }]
    case 'restoreSet':
      return [effect.setId, { ...effect.values, done: false, completedAt: 0 }]
    default:
      return null
  }
}

/** Merges an override into the map (later writes win per field). Returns a new map. */
export function addOverride(map: ReadonlyMap<string, SetOverride>, setId: string, o: SetOverride): Map<string, SetOverride> {
  const out = new Map(map)
  out.set(setId, { ...(map.get(setId) ?? {}), ...o })
  return out
}

export function applyOverrides(sets: readonly WorkoutSet[], overrides: ReadonlyMap<string, SetOverride>): WorkoutSet[] {
  if (!overrides.size) return sets as WorkoutSet[]
  return sets.map((s) => {
    const o = overrides.get(s.id)
    return o ? { ...s, ...o } : s
  })
}

const same = (a: unknown, b: unknown) => (a ?? null) === (b ?? null)
const sameVal = (a: number | null, b: number | null) => (a == null && b == null) || (a != null && b != null && Math.abs(a - b) < 1e-6)

/**
 * Drops the overrides the live sets already show (or whose set is gone). Returns the same map
 * when nothing settled.
 */
export function settleOverrides(sets: readonly WorkoutSet[], overrides: ReadonlyMap<string, SetOverride>): ReadonlyMap<string, SetOverride> {
  if (!overrides.size) return overrides
  const byId = new Map(sets.map((s) => [s.id, s]))
  let out: Map<string, SetOverride> | null = null
  for (const [id, o] of overrides) {
    const s = byId.get(id)
    const settled = !s || (Object.keys(o) as (keyof SetOverride)[]).every((k) => same(s[k], o[k]))
    if (settled) {
      out ??= new Map(overrides)
      out.delete(id)
    }
  }
  return out ?? overrides
}

/* ───────────────────────── State restore / follow ───────────────────────── */

const isState = (v: unknown): v is FocusState => {
  const s = v as FocusState | null | undefined
  return !!s && s.v === 1 && typeof s.sessionId === 'string' && !!s.cursor && typeof s.status === 'object' && Array.isArray(s.history)
}

/** The persisted state when it is a valid one of this plan's session, else null. */
export function savedStateOf(plan: Pick<FocusPlan, 'sessionId'>, saved: unknown): FocusState | null {
  return isState(saved) && saved.sessionId === plan.sessionId ? saved : null
}

/**
 * The state to start from: the persisted one re-anchored on the plan, else a fresh one.
 * `opts.inFlight` goes to reconcile: the sets whose log has not landed yet (none on a restore).
 */
export function restoreFocusState(plan: FocusPlan, saved: unknown, now: number, opts?: { inFlight?: ReadonlySet<string> }): FocusState {
  const s = savedStateOf(plan, saved)
  return s ? reconcile(plan, s, now, opts) : initFocusState(plan, now)
}

/** The sets with a logSet write still in flight: unsettled overrides that tick them. */
export function inFlightLogs(overrides: ReadonlyMap<string, SetOverride>): Set<string> {
  const out = new Set<string>()
  for (const [id, o] of overrides) if (o.done === true) out.add(id)
  return out
}

const setRef = (plan: FocusPlan, setId: string): PlanSet | null => {
  for (const ex of plan.exercises) for (const s of ex.sets) if (s.setId === setId) return s
  return null
}

/**
 * Sets logged outside focus mode (ticked in the classic full log) while focus mode was closed, or
 * a rest the classic log started before focus mode first opened. Runs after `reconcile`.
 *
 *  - `prev` is the state focus mode knew (the persisted one; null on a first open). A set ticked
 *    after `prev.updatedAt` was logged elsewhere: focus mode's own logs are never newer than its
 *    state. The newest such set becomes the rest's logged set (quick entry edits it), the cursor
 *    moves to the set after it, and the rest follows the rest timer the classic log started for it
 *    (else completedAt + the planned rest). Only from ready / rest: a set in progress is kept.
 *  - First open (no `prev`): only a rest the timer is still running for a set of this session.
 *  - A rest whose logged set was unticked meanwhile (reconcile dropped `logged`) has nothing left
 *    to rest after: the unticked set itself waits in ready (prefilled), so it is done next and not
 *    left for the end; the undo steps from its log on are dropped (that log is gone).
 * Returns the same object when nothing applies.
 */
export function followOutsideLogs(
  plan: FocusPlan,
  prev: FocusState | null,
  next: FocusState,
  sets: readonly WorkoutSet[],
  timer: TimerSnapshot,
  now: number,
  opts?: { autoStartRest?: boolean },
): FocusState {
  const c = next.cursor
  if (c.phase !== 'rest' && c.phase !== 'ready') return next
  const since = prev ? prev.updatedAt : Number.NEGATIVE_INFINITY
  let latest: WorkoutSet | null = null
  for (const s of sets) {
    if (!s.done || !s.completedAt || s.completedAt <= since || next.status[s.id] !== 'done') continue
    if (!latest || s.completedAt > latest.completedAt) latest = s
  }
  const running = timer.endsAt != null && timer.meta?.sessionId === plan.sessionId
  const timerFor = (id: string) => running && timer.meta?.fromSetId === id
  const from = latest ? setRef(plan, latest.id) : null
  const step = from ? nextAfter(plan, next.status, from) : null
  if (latest && from && step && prev && !timerFor(latest.id) && opts?.autoStartRest === false) {
    // Ticked in the full log with "Start rest after each set" off: no rest was started, so none
    // is made up (no countdown, no rest-end alert on the notification / watch). The next set waits.
    if (c.phase === 'ready' && c.setId === step.set.setId) return next
    const v = prefill(next, step.set)
    const cursor: FocusCursor = { exerciseIndex: step.set.exerciseIndex, setIndex: step.set.setIndex, setId: step.set.setId, phase: 'ready', phaseStartedAt: now, pendingReps: v.reps, pendingWeight: v.weightKg }
    return { ...next, cursor, rev: next.rev + 1, updatedAt: now }
  }
  if (latest && from && step && (prev || (timerFor(latest.id) && timer.endsAt! > now))) {
    const restEndsAt = timerFor(latest.id) ? timer.endsAt! : latest.completedAt + step.restSec * 1000
    const cursor: FocusCursor = {
      exerciseIndex: step.set.exerciseIndex,
      setIndex: step.set.setIndex,
      setId: step.set.setId,
      phase: 'rest',
      phaseStartedAt: latest.completedAt,
      restEndsAt,
      restSec: Math.max(step.restSec, Math.round((restEndsAt - latest.completedAt) / 1000)),
      pendingReps: latest.reps ?? null,
      pendingWeight: latest.weightKg ?? null,
      logged: { exerciseIndex: from.exerciseIndex, setIndex: from.setIndex, setId: from.setId },
    }
    return { ...next, cursor, rev: next.rev + 1, updatedAt: now }
  }
  if (c.phase === 'rest' && !c.logged && prev?.cursor.phase === 'rest' && prev.cursor.logged) {
    const unticked = setRef(plan, prev.cursor.logged.setId)
    const set = unticked && !next.status[unticked.setId] ? unticked : currentSet(plan, next)
    if (!set) return next
    const v = prefill(next, set)
    const cursor: FocusCursor = { exerciseIndex: set.exerciseIndex, setIndex: set.setIndex, setId: set.setId, phase: 'ready', phaseStartedAt: now, pendingReps: v.reps, pendingWeight: v.weightKg }
    const id = prev.cursor.logged.setId
    let cut = -1
    next.history.forEach((h, i) => {
      if (h.logged.includes(id)) cut = i
    })
    const history = cut >= 0 ? next.history.slice(0, cut) : next.history
    return { ...next, cursor, history, rev: next.rev + 1, updatedAt: now }
  }
  return next
}

/**
 * The cursor set now belongs to another exercise (the exercise was replaced while its set was
 * being prepared or performed): the old exercise's load, typed values and running set timer do
 * not carry over. The set waits in ready, prefilled from the new exercise. In a rest (the usual
 * time to replace) the rest and the logged set stay; only the GO edit made for the old exercise
 * (`cursor.next`) and its carried load drop, so GO shows the new exercise's own target. Returns
 * the same object when nothing applies.
 */
export function followSwap(prevPlan: FocusPlan | null, plan: FocusPlan, state: FocusState, now: number): FocusState {
  const c = state.cursor
  if (!prevPlan || !c.setId || (c.phase !== 'ready' && c.phase !== 'working' && c.phase !== 'rest')) return state
  const before = setRef(prevPlan, c.setId)
  const set = setRef(plan, c.setId)
  if (!before || !set) return state
  const was = prevPlan.exercises[before.exerciseIndex]?.exerciseId
  const is = plan.exercises[set.exerciseIndex]?.exerciseId
  if (!was || !is || was === is) return state
  const carry = state.carry && state.carry.exerciseIndex === set.exerciseIndex ? null : state.carry
  if (c.phase === 'rest') {
    if (c.next === undefined && carry === state.carry) return state
    const { next: _n, ...kept } = c
    void _n
    return { ...state, cursor: kept, carry, rev: state.rev + 1, updatedAt: now }
  }
  const v = prefill({ carry }, set)
  const cursor: FocusCursor = { exerciseIndex: set.exerciseIndex, setIndex: set.setIndex, setId: set.setId, phase: 'ready', phaseStartedAt: now, pendingReps: v.reps, pendingWeight: v.weightKg }
  return { ...state, cursor, carry, rev: state.rev + 1, updatedAt: now }
}

/** The overrides without those of `ids` (a write that failed: the plan shows the database again). */
export function dropOverrides(map: ReadonlyMap<string, SetOverride>, ids: Iterable<string>): ReadonlyMap<string, SetOverride> {
  let out: Map<string, SetOverride> | null = null
  for (const id of ids) {
    if (!map.has(id)) continue
    out ??= new Map(map)
    out.delete(id)
  }
  return out ?? map
}

/**
 * The rest's quick entry shows the set just logged (`cursor.pendingReps / pendingWeight`). When
 * that set's row changed elsewhere (corrected in the full log) and focus mode has no write of its
 * own in flight for it, the pending values follow the row, so the next quick-entry press starts
 * from the correction instead of overwriting it. A changed load is carried on like a correction
 * made in the rest. State only (no effects, no undo step). Returns the same object when nothing
 * applies.
 */
export function followLoggedValues(
  plan: FocusPlan,
  state: FocusState,
  sets: readonly WorkoutSet[],
  overrides: ReadonlyMap<string, SetOverride>,
  now: number,
): FocusState {
  const c = state.cursor
  if (c.phase !== 'rest' || !c.logged || overrides.has(c.logged.setId)) return state
  const row = sets.find((s) => s.id === c.logged!.setId)
  if (!row || !row.done) return state
  const reps = row.reps ?? null
  const weight = row.weightKg ?? null
  const repsMoved = !sameVal(c.pendingReps, reps)
  const weightMoved = !sameVal(c.pendingWeight, weight)
  if (!repsMoved && !weightMoved) return state
  const lg = setRef(plan, c.logged.setId)
  let carry = state.carry
  if (weightMoved && lg) {
    // The plan now shows the corrected row as the set's own load: carry from the load it was
    // planned at instead — the one a carry of this exercise replaced, else the load it was
    // logged at (equal to the plan's when nothing was carried).
    const plannedKg = state.carry && state.carry.exerciseIndex === lg.exerciseIndex ? state.carry.fromKg : c.pendingWeight
    carry = carryAfter(state.carry, { ...lg, target: { ...lg.target, weightKg: plannedKg } }, weight)
  }
  return { ...state, cursor: { ...c, pendingReps: reps, pendingWeight: weight }, carry, rev: state.rev + 1, updatedAt: now }
}

/** What the restored rest does with the rest timer (focus mode was closed or the app killed meanwhile). */
export type TimerAction = { type: 'none' } | { type: 'align'; endsAt: number } | { type: 'stop' }

/**
 * Restoring a rest: the rest timer (features/timer, persisted) is the truth for the alarm, so
 *  - the same rest still running (changed from the dock / notification meanwhile): the state
 *    follows the timer;
 *  - another, older rest of this session running: replaced by this one (stopped if this one is over);
 *  - a paused timer is left alone;
 *  - idle although this rest still counts down: if the timer started this rest (or a later one)
 *    and it was skipped meanwhile, the rest ends now; if the timer never had it (store lost), it
 *    is started again.
 */
export function restoreRestTimer(state: FocusState, timer: TimerSnapshot, now: number): { state: FocusState; action: TimerAction } {
  const none = { state, action: { type: 'none' } as TimerAction }
  const c = state.cursor
  if (c.phase !== 'rest' || !c.logged || c.restEndsAt == null) return none
  const ours = timer.meta?.sessionId === state.sessionId
  if (timer.endsAt != null) {
    if (ours && timer.meta?.fromSetId === c.logged.setId) {
      if (Math.abs(timer.endsAt - c.restEndsAt) <= 1000) return none
      const restSec = Math.max(0, (c.restSec ?? 0) + Math.round((timer.endsAt - c.restEndsAt) / 1000))
      return { state: { ...state, cursor: { ...c, restEndsAt: timer.endsAt, restSec }, rev: state.rev + 1, updatedAt: now }, action: { type: 'none' } }
    }
    if (c.restEndsAt > now + 500) return { state, action: { type: 'align', endsAt: c.restEndsAt } }
    return ours ? { state, action: { type: 'stop' } } : none
  }
  if (timer.pausedLeftSec != null || c.restEndsAt <= now + 500) return none
  if (timer.startedAt != null && timer.startedAt >= c.phaseStartedAt - 2000)
    return { state: { ...state, cursor: { ...c, restEndsAt: now }, rev: state.rev + 1, updatedAt: now }, action: { type: 'none' } }
  return { state, action: { type: 'align', endsAt: c.restEndsAt } }
}

/**
 * Keeps the cursor's values on target while the lifter has not changed them: in ready / working
 * the pending reps / weight were prefilled from the cursor set's target; when that target moves
 * (history loaded, a value typed in the classic view, a correction carried from an earlier set)
 * and the pending value still equals the OLD target, it follows. Returns value events (not undo
 * steps) for the reducer.
 */
export function followTargets(prevPlan: FocusPlan | null, plan: FocusPlan, state: FocusState, at: number): FocusEvent[] {
  const c = state.cursor
  if (!prevPlan || (c.phase !== 'ready' && c.phase !== 'working')) return []
  const now = currentSet(plan, state)
  const before = prevPlan.exercises[c.exerciseIndex]?.sets[c.setIndex]
  if (!now || !before || before.setId !== now.setId) return []
  const was = prefill(state, before)
  const is = prefill(state, now)
  const out: FocusEvent[] = []
  if (!sameVal(was.reps, is.reps) && sameVal(c.pendingReps, was.reps)) out.push({ type: 'SET_REPS', reps: is.reps, at })
  if (!sameVal(was.weightKg, is.weightKg) && sameVal(c.pendingWeight, was.weightKg)) out.push({ type: 'SET_WEIGHT', weightKg: is.weightKg, at })
  return out
}

/* ───────────────────────── Undo chip ───────────────────────── */

export type Transition =
  /** `source` (v3): where the LOG came from when it was not the app's own button (the undo caption names it). */
  | { kind: 'logged'; number: number; warmup: boolean; source?: LogSource }
  | { kind: 'started'; number: number; warmup: boolean }
  | { kind: 'skippedSet'; number: number; warmup: boolean }
  | { kind: 'skippedExercise'; exerciseIndex: number }
  | { kind: 'jumped'; exerciseIndex: number }
  /** A step made outside the app's screen: the lock-screen notification, the media buttons or the watch. */
  | { kind: 'native'; source: NativeCommand['source'] }

const setIn = (plan: FocusPlan, e: number, s: number): PlanSet | undefined => plan.exercises[e]?.sets[s]
const findPlanSet = (plan: FocusPlan, id: string): PlanSet | undefined => {
  for (const ex of plan.exercises) for (const x of ex.sets) if (x.setId === id) return x
  return undefined
}

/** What an undoable step did (for "Undo · Set 2 logged"); null when the event pushed no undo entry. */
export function transitionOf(plan: FocusPlan, prev: FocusState, next: FocusState, event: FocusEvent): Transition | null {
  if (next.history.length === 0 || next.history.length < prev.history.length) return null
  if (next.history.length === prev.history.length && next.history[next.history.length - 1] === prev.history[prev.history.length - 1]) return null
  const c = prev.cursor
  const cur = setIn(plan, c.exerciseIndex, c.setIndex)
  switch (event.type) {
    case 'TAP': {
      if (c.phase === 'working' && cur) return { kind: 'logged', number: cur.number, warmup: cur.kind === 'warmup' }
      const started = setIn(plan, next.cursor.exerciseIndex, next.cursor.setIndex)
      return started ? { kind: 'started', number: started.number, warmup: started.kind === 'warmup' } : null
    }
    case 'LOG': {
      // v3: one action. A set counted in reps is logged at once (from ready, a rest or working);
      // a timed set's LOG starts its hold.
      const id = next.history[next.history.length - 1]?.logged[0]
      const lg = id ? findPlanSet(plan, id) : undefined
      if (lg) return { kind: 'logged', number: lg.number, warmup: lg.kind === 'warmup', ...(event.source && event.source !== 'app' ? { source: event.source } : {}) }
      const started = setIn(plan, next.cursor.exerciseIndex, next.cursor.setIndex)
      return started ? { kind: 'started', number: started.number, warmup: started.kind === 'warmup' } : null
    }
    case 'AUTO': {
      // Phase 4: the hold reached its target (a log) or the countdown its end (a start).
      if (event.edge === 'end' && c.phase === 'working' && cur) return { kind: 'logged', number: cur.number, warmup: cur.kind === 'warmup' }
      const started = setIn(plan, next.cursor.exerciseIndex, next.cursor.setIndex)
      return started ? { kind: 'started', number: started.number, warmup: started.kind === 'warmup' } : null
    }
    case 'SKIP_SET':
      return cur ? { kind: 'skippedSet', number: cur.number, warmup: cur.kind === 'warmup' } : null
    case 'SKIP_EXERCISE':
      return { kind: 'skippedExercise', exerciseIndex: c.exerciseIndex }
    case 'JUMP_TO':
      return { kind: 'jumped', exerciseIndex: event.exerciseIndex }
    case 'NATIVE': {
      // The source of the newest command this drain applied.
      const applied = event.commands.filter((x) => x.seq > prev.nativeSeq && x.seq <= next.nativeSeq)
      const last = applied.reduce<NativeCommand | null>((a, x) => (!a || x.seq > a.seq ? x : a), null)
      // v3: a set logged from the card or the watch is named ("Set 3 logged from the notification").
      const entry = next.history[next.history.length - 1]
      const lg = last && (last.c === 'log' || last.c === 'finish') && entry?.logged[0] ? findPlanSet(plan, entry.logged[0]) : undefined
      if (lg && last) return { kind: 'logged', number: lg.number, warmup: lg.kind === 'warmup', source: entry?.source ?? last.source }
      return { kind: 'native', source: last?.source ?? 'notification' }
    }
    default:
      return null
  }
}

/* ───────────────────────── Rest timer ───────────────────────── */

/**
 * The rest timer's text for the rest the state is in: label = the upcoming set's exercise, next =
 * "Set 3 · 80 kg × 8" (never with the name: the dock puts the name on its own line when the rest
 * moves on to another exercise), plus the ids the classic view uses (unticking the set that
 * started the rest takes the rest back).
 */
export function restMetaFor(plan: FocusPlan, state: FocusState, locale: Locale, units: Units): RestMeta {
  const c = state.cursor
  const up = c.phase === 'rest' ? currentSet(plan, state) : null
  const lg = c.logged ? setIn(plan, c.logged.exerciseIndex, c.logged.setIndex) : undefined
  const from = lg ? plan.exercises[lg.exerciseIndex] : undefined
  if (!up) return { label: from?.name[locale] ?? '', sessionId: plan.sessionId, fromSessionExerciseId: from?.sessionExerciseId, fromSetId: lg?.setId }
  const ex = plan.exercises[up.exerciseIndex]
  return {
    label: ex.name[locale],
    next: nextSetText({ locale, units, kind: up.kind, number: up.number, logType: ex.logType, values: prefill(state, up), perHand: ex.perHand }),
    sessionId: plan.sessionId,
    sessionExerciseId: ex.sessionExerciseId,
    nextSetId: up.setId,
    fromSessionExerciseId: from?.sessionExerciseId,
    fromSetId: lg?.setId,
  }
}

export interface TimerSnapshot {
  endsAt: number | null
  pausedLeftSec: number | null
  finishedAt: number | null
  /** When the current / last rest was started (kept after a skip). */
  startedAt?: number | null
  meta: { sessionId?: string; fromSetId?: string } | null
}

/**
 * The rest timer was changed outside focus mode (the rest notification's ±15 / Skip) while the
 * focus rest still counts down: the matching reducer event, else null. Only reacts to THIS rest
 * (same session, started by the same logged set) that WAS running: a rest the app never timed is
 * left alone, and a new rest that replaced it (a set ticked in the full log) is not a change of
 * this one (followOutsideLogs takes that over).
 */
export function timerDrift(state: FocusState, prev: TimerSnapshot, next: TimerSnapshot, sessionId: string, now: number): FocusEvent | null {
  const c = state.cursor
  if (c.phase !== 'rest' || c.restEndsAt == null || c.restEndsAt <= now + 1000) return null
  const ours = (t: TimerSnapshot) => t.meta?.sessionId === sessionId && (t.meta.fromSetId ?? null) === (c.logged?.setId ?? null)
  if (prev.endsAt == null || !ours(prev)) return null
  if (next.endsAt == null) {
    // Skipped (not a natural finish, and not paused).
    if (next.pausedLeftSec != null || next.finishedAt !== prev.finishedAt) return null
    return { type: 'END_REST', at: now }
  }
  if (!ours(next)) return null
  const diff = next.endsAt - c.restEndsAt
  if (Math.abs(diff) < 1500) return null
  return { type: 'ADJUST_REST', deltaSec: Math.round(diff / 1000), at: now }
}

/* ───────────────────────── Effects ───────────────────────── */

export interface EffectDeps {
  /** `startedAt` (v3): when the set began (WorkoutSet.startedAt); absent from states older than v3. */
  logSet(setId: string, values: FocusValues, completedAt: number, startedAt?: number): Promise<void>
  updateSet(setId: string, values: Partial<FocusValues>): Promise<void>
  restoreSet(setId: string, values: FocusValues): Promise<void>
  startRest(effect: Extract<FocusEffect, { type: 'startRest' }>): void
  stopRest(): void
  finish(): Promise<void>
}

/** Performs effects strictly in order (each write awaited before the next). */
export async function runEffects(effects: readonly FocusEffect[], deps: EffectDeps): Promise<void> {
  for (const e of effects) {
    switch (e.type) {
      case 'logSet':
        await deps.logSet(e.setId, e.values, e.completedAt, e.startedAt)
        break
      case 'updateSet':
        await deps.updateSet(e.setId, e.values)
        break
      case 'restoreSet':
        await deps.restoreSet(e.setId, e.values)
        break
      case 'startRest':
        deps.startRest(e)
        break
      case 'stopRest':
        deps.stopRest()
        break
      case 'finish':
        await deps.finish()
        break
    }
  }
}

/* ───────────────────────── Tap guard ───────────────────────── */

/**
 * Rapid double taps: the main button accepts a tap only when the last accepted tap is at least
 * `windowMs` old. Taps during a write are fine: the reducer runs at once on the latest state and
 * the effects queue in order behind the write.
 */
export function createTapGuard(windowMs = 350) {
  let last = Number.NEGATIVE_INFINITY
  return {
    tryTap(now: number): boolean {
      if (now - last < windowMs) return false
      last = now
      return true
    },
  }
}

/* ───────────────────────── v3: one action, guards, plan undo (V3-WORKOUT-UX §3.8–3.9) ───────────────────────── */

/** The primary button ignores taps this long after the page becomes visible (§3.9). */
export const VISIBLE_GUARD_MS = 500

/**
 * The primary button's guard after the page becomes visible: a tap that woke the screen, or a
 * pocket tap as the app comes back, does nothing for VISIBLE_GUARD_MS. Starts accepting.
 */
export function createVisibleGuard(windowMs = VISIBLE_GUARD_MS) {
  let visibleAt = Number.NEGATIVE_INFINITY
  return {
    /** The page became visible at `now` (visibilitychange, resume). */
    visible(now: number) {
      visibleAt = now
    },
    accept(now: number): boolean {
      return now - visibleAt >= windowMs
    },
  }
}

/**
 * The app's LOG (§2.5): always with the set the screen shows, so a press that lands after a
 * native press moved the cursor is a no-op instead of logging the next set. Null in done.
 */
export function logAction(state: FocusState | null): Omit<Extract<FocusEvent, { type: 'LOG' }>, 'at'> | null {
  if (!state || state.cursor.phase === 'done' || !state.cursor.setId) return null
  return { type: 'LOG', setId: state.cursor.setId, source: 'app' }
}

/**
 * 3.0.1: the big button's start (§2.5): TAP of the set on screen from the app, outside a set only
 * (ready or rest). The machine ignores it within START_GUARD_MS of a log.
 */
export function startAction(state: FocusState | null): Omit<Extract<FocusEvent, { type: 'TAP' }>, 'at'> | null {
  const c = state?.cursor
  if (!c || (c.phase !== 'ready' && c.phase !== 'rest') || !c.setId) return null
  return { type: 'TAP', setId: c.setId, source: 'app' }
}

/** Replace and Later are undone by the controller, not the machine (§3.8): at most this many. */
export const PLAN_UNDO_LIMIT = 5

export interface PlanUndoEntry {
  /** When the change was made (epoch ms); compared with the machine's undo entries. */
  at: number
  kind: 'replace' | 'later'
  /** The inverse: a repository write (undoReplaceSessionExercise / restoreSessionExerciseOrder). */
  inverse: () => Promise<unknown>
  /** Later also jumps (`JUMP_TO`): the `at` of that machine entry, undone together with this one. */
  machineAt?: number
}

/** Pushes an entry, keeping the newest PLAN_UNDO_LIMIT. */
export function pushPlanUndo(stack: readonly PlanUndoEntry[], entry: PlanUndoEntry): PlanUndoEntry[] {
  return [...stack, entry].slice(-PLAN_UNDO_LIMIT)
}

export type NextUndo = { from: 'machine'; entry: FocusUndoEntry } | { from: 'plan'; entry: PlanUndoEntry; alsoMachine: boolean } | null

/**
 * What the undo button undoes: the newest entry of the two stacks by `at` (§3.8). A machine entry
 * from before v3 has no `at` and counts as older; on a tie the plan entry wins (Later's own jump
 * carries the same time and goes with it: `alsoMachine`).
 */
export function nextUndo(state: Pick<FocusState, 'history'> | null, planUndo: readonly PlanUndoEntry[]): NextUndo {
  const m = state?.history[state.history.length - 1]
  const p = planUndo[planUndo.length - 1]
  if (!p) return m ? { from: 'machine', entry: m } : null
  const mAt = m?.at ?? Number.NEGATIVE_INFINITY
  if (m && mAt > p.at) return { from: 'machine', entry: m }
  return { from: 'plan', entry: p, alsoMachine: m != null && p.machineAt != null && m.at === p.machineAt }
}

/* ───────────────────────── v3: the pending native save (§4.12) ───────────────────────── */

/**
 * After a native save (the DONE card's Save, its dismissal, 10 min in DONE, the stale alarm), JS
 * replays the queued presses onto its own state, writes the sets and finishes the session, then
 * acknowledges with `stop({ reason: 'save', nativeSeq })`. The events to run, in order, or null
 * when the restore is not a pending save of this session. Commands already applied (seq at or
 * below the state's nativeSeq) are skipped by the reducer itself.
 */
export function pendingSaveEvents(restored: RestoredSession | null, sessionId: string, at: number): FocusEvent[] | null {
  if (!restored?.pendingSave || restored.sessionId !== sessionId) return null
  const events: FocusEvent[] = []
  if (restored.commands.length) events.push({ type: 'NATIVE', commands: restored.commands, at })
  events.push({ type: 'FINISH', at })
  return events
}

/** The `nativeSeq` that acknowledges everything a restore handed over (the newest seq it saw). */
export function ackSeq(state: Pick<FocusState, 'nativeSeq'>, restored: Pick<RestoredSession, 'commands'> | null): number {
  return Math.max(state.nativeSeq, ...(restored?.commands ?? []).map((c) => c.seq))
}

/* ───────────────────────── Native drain ───────────────────────── */

/**
 * The native command drain (on open, on resume, on every bridge 'event'): one drain at a time.
 * A call that arrives while one is in flight (a press made during the drain) is not dropped: the
 * running drain drains once more when it is done, so the screen never waits for the next
 * unrelated event to show that press. A failed read ends the run (native keeps its queue).
 */
export function createDrainer(read: () => Promise<NativeCommand[]>, apply: (commands: NativeCommand[]) => void): () => Promise<void> {
  let running = false
  let again = false
  return async () => {
    if (running) {
      again = true
      return
    }
    running = true
    try {
      do {
        again = false
        const commands = await read()
        if (commands.length) apply(commands)
      } while (again)
    } catch {
      /* nothing queued */
    } finally {
      running = false
      again = false
    }
  }
}

/** What the native push effect sent last (plan JSON, snapshot JSON, the focus state it came from). */
export interface NativePushed {
  plan: string | null
  snap: string | null
  state: unknown
}

/**
 * What the native push sends next: `start` when the session plan changed; `update` when the focus
 * state changed, or when the snapshot changed without it (a stored value: a time held corrected
 * in the details screen during the rest is a DB write only, so the watch gets it at once instead
 * of at the next state change); otherwise nothing.
 */
export function nativePush(last: NativePushed, plan: string, snap: string, state: unknown): 'start' | 'update' | null {
  if (plan !== last.plan) return 'start'
  return state !== last.state || snap !== last.snap ? 'update' : null
}

/* ───────────────────────── Loads ───────────────────────── */

/** Where a weight entry starts when the set has no load yet: the empty bar on a barbell, else 10 kg / 20 lb. */
export function startingLoadKg(ex: Pick<ExerciseDef, 'logType'> & Partial<Pick<ExerciseDef, 'equipment'>>, barKg: number, units: Units): number {
  if (ex.logType === 'bodyweight_reps') return 0
  if (ex.equipment === 'barbell') return barKg
  return units === 'lb' ? 9.071847 : 10
}

/** The weight stepper's step in the display unit. */
export const displayStep = (stepKg: number, units: Units) => stepFor(units, stepKg)

/** kg → the stepper's display value. */
export const displayLoad = (kg: number, units: Units) => Number(toDisplay(kg, units).toFixed(2))

/** A set "needs a weight" when its exercise is loaded by weight and none is known. */
export const needsWeight = (logType: ExerciseDef['logType'], weightKg: number | null) => logType === 'weight_reps' && weightKg == null
