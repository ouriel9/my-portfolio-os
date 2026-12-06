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
  currentSet,
  initFocusState,
  prefill,
  reconcile,
  type FocusEffect,
  type FocusEvent,
  type FocusPlan,
  type FocusState,
  type FocusValues,
  type PlanSet,
} from './machine'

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

/** The state to start from: the persisted one re-anchored on the plan, else a fresh one. */
export function restoreFocusState(plan: FocusPlan, saved: unknown, now: number): FocusState {
  if (isState(saved) && saved.sessionId === plan.sessionId) return reconcile(plan, saved, now)
  return initFocusState(plan, now)
}

const sameVal = (a: number | null, b: number | null) => (a == null && b == null) || (a != null && b != null && Math.abs(a - b) < 1e-6)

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
  | { kind: 'logged'; number: number; warmup: boolean }
  | { kind: 'started'; number: number; warmup: boolean }
  | { kind: 'skippedSet'; number: number; warmup: boolean }
  | { kind: 'skippedExercise'; exerciseIndex: number }
  | { kind: 'jumped'; exerciseIndex: number }
  | { kind: 'native' }

const setIn = (plan: FocusPlan, e: number, s: number): PlanSet | undefined => plan.exercises[e]?.sets[s]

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
    case 'SKIP_SET':
      return cur ? { kind: 'skippedSet', number: cur.number, warmup: cur.kind === 'warmup' } : null
    case 'SKIP_EXERCISE':
      return { kind: 'skippedExercise', exerciseIndex: c.exerciseIndex }
    case 'JUMP_TO':
      return { kind: 'jumped', exerciseIndex: event.exerciseIndex }
    case 'NATIVE':
      return { kind: 'native' }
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
  meta: { sessionId?: string } | null
}

/**
 * The rest timer was changed outside focus mode (the rest notification's ±15 / Skip) while the
 * focus rest still counts down: the matching reducer event, else null. Only reacts to a timer of
 * this session that WAS running, so a rest the app never timed (auto-start off) is left alone.
 */
export function timerDrift(state: FocusState, prev: TimerSnapshot, next: TimerSnapshot, sessionId: string, now: number): FocusEvent | null {
  const c = state.cursor
  if (c.phase !== 'rest' || c.restEndsAt == null || c.restEndsAt <= now + 1000) return null
  if (prev.endsAt == null || prev.meta?.sessionId !== sessionId) return null
  if (next.endsAt == null) {
    // Skipped (not a natural finish, and not paused).
    if (next.pausedLeftSec != null || next.finishedAt !== prev.finishedAt) return null
    return { type: 'END_REST', at: now }
  }
  if (next.meta?.sessionId !== sessionId) return null
  const diff = next.endsAt - c.restEndsAt
  if (Math.abs(diff) < 1500) return null
  return { type: 'ADJUST_REST', deltaSec: Math.round(diff / 1000), at: now }
}

/* ───────────────────────── Effects ───────────────────────── */

export interface EffectDeps {
  logSet(setId: string, values: FocusValues, completedAt: number): Promise<void>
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
        await deps.logSet(e.setId, e.values, e.completedAt)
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
 * Rapid double taps: the main button accepts a tap only when no write is in flight and the last
 * accepted tap is at least `windowMs` old.
 */
export function createTapGuard(windowMs = 350) {
  let last = Number.NEGATIVE_INFINITY
  let busy = 0
  return {
    tryTap(now: number): boolean {
      if (busy > 0 || now - last < windowMs) return false
      last = now
      return true
    },
    begin() {
      busy++
    },
    end() {
      busy = Math.max(0, busy - 1)
    },
    get busy() {
      return busy > 0
    },
  }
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
