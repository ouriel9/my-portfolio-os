import { beforeEach, describe, expect, it, vi } from 'vitest'
import { FormaDB } from '@/core/db'
import * as repo from '@/core/repo'
import type { Program, Session, SessionExercise, SetKind, WorkoutSet } from '@/core/types'
import type { RestoredSession } from '@/native/workoutSession'
import {
  PLAN_UNDO_LIMIT,
  VISIBLE_GUARD_MS,
  ackSeq,
  createVisibleGuard,
  logAction,
  startAction,
  nextUndo,
  pendingSaveEvents,
  pushPlanUndo,
  type NextUndo,
  type PlanUndoEntry,
  addOverride,
  applyOverrides,
  createDrainer,
  createTapGuard,
  displayLoad,
  nativePush,
  exerciseGhosts,
  followLoggedValues,
  followOutsideLogs,
  followSwap,
  dropOverrides,
  followTargets,
  inFlightLogs,
  isPartialSnapshot,
  needsWeight,
  overrideOf,
  restMetaFor,
  restoreFocusState,
  restoreRestTimer,
  runEffects,
  savedStateOf,
  settleOverrides,
  slotTargets,
  startingLoadKg,
  timerDrift,
  transitionOf,
  type TimerSnapshot,
} from './controller'
import {
  SET_GUARD_MS,
  buildPlan,
  focusReducer,
  goValues,
  initFocusState,
  reconcile,
  type FocusEffect,
  type FocusEvent,
  type FocusPlan,
  type FocusState,
  type FocusUndoEntry,
  type FocusValues,
  type NativeCommand,
} from './machine'

/* ───────────────────────── fixtures ───────────────────────── */

const T0 = 1_000_000

function se(id: string, exerciseId: string, restSec = 90, extra: Partial<SessionExercise> = {}): SessionExercise {
  return { id, exerciseId, slotId: null, repMin: 8, repMax: 12, restSec, supersetGroup: null, ...extra }
}

function set(id: string, seId: string, index: number, kind: SetKind = 'normal', extra: Partial<WorkoutSet> = {}): WorkoutSet {
  return {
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
    ...extra,
  }
}

const NAMES: Record<string, { he: string; en: string; fr: string }> = { bench: { he: 'לחיצה', en: 'Bench', fr: 'Bench' }, fly: { he: 'פרפר', en: 'Fly', fr: 'Fly' } }
const lookup = (id: string) => ({ name: NAMES[id] ?? { he: id, en: id, fr: id }, logType: 'weight_reps' as const })

function makePlan(sets: WorkoutSet[], ghosts: Record<string, Partial<FocusValues>>): FocusPlan {
  const exercises = [se('bench', 'bench', 120), se('fly', 'fly', 60)]
  const session: Pick<Session, 'id' | 'startedAt' | 'title' | 'exercises'> = { id: 's', startedAt: T0 - 60_000, title: 'A', exercises }
  const full: Record<string, FocusValues> = {}
  for (const [k, v] of Object.entries(ghosts)) full[k] = { weightKg: null, reps: null, durationSec: null, ...v }
  return buildPlan({ session, sets, exercise: lookup, ghosts: full })
}

const baseSets = () => [set('b1', 'bench', 0), set('b2', 'bench', 1), set('f1', 'fly', 0)]
const baseGhosts = { b1: { weightKg: 80, reps: 8 }, b2: { weightKg: 80, reps: 8 }, f1: { weightKg: 20, reps: 12 } }
const basic = () => makePlan(baseSets(), baseGhosts)

function step(plan: FocusPlan, s: FocusState, ev: FocusEvent) {
  return focusReducer(plan, s, ev)
}

/* ───────────────────────── ghosts ───────────────────────── */

describe('exerciseGhosts (= the classic logger)', () => {
  const ex = { logType: 'weight_reps' as const, incrementKg: 2.5, equipment: 'barbell' as const }

  it('falls back to the program slot target without history', () => {
    const sets = [set('a', 'x', 0), set('b', 'x', 1)]
    const g = exerciseGhosts({ se: { id: 'x', repMin: 6, repMax: 10 }, ex, sets, recent: [], targetKg: 60, units: 'kg', barKg: 20, now: T0 })
    expect(g.ghosts.get('a')?.weightKg).toBe(60)
    expect(g.ghosts.get('b')?.weightKg).toBe(60)
    expect(g.previous.get('a')).toBeUndefined()
    expect(g.stepKg).toBe(2.5)
  })

  it('has no weight at all on a fresh exercise without a target', () => {
    const g = exerciseGhosts({ se: { id: 'x', repMin: 6, repMax: 10 }, ex, sets: [set('a', 'x', 0)], recent: [], units: 'kg', barKg: 20, now: T0 })
    expect(g.ghosts.get('a')?.weightKg).toBeNull()
  })

  it('ignores slot targets for timed exercises and holds the rep floor as seconds', () => {
    const g = exerciseGhosts({
      se: { id: 'x', repMin: 30, repMax: 60 },
      ex: { logType: 'duration', incrementKg: 2.5 },
      sets: [set('a', 'x', 0)],
      recent: [],
      targetKg: 10,
      units: 'kg',
      barKg: 20,
      now: T0,
    })
    expect(g.suggestion).toBeNull()
    expect(g.ghosts.get('a')).toEqual({ weightKg: null, reps: null, durationSec: 30 })
  })

  it('follows the progression suggestion and matches last session set by set', () => {
    const last = [0, 1].map((i) => set(`p${i}`, 'old', i, 'normal', { sessionId: 'old', done: true, weightKg: 80, reps: 10, completedAt: T0 - 3 * 864e5 }))
    const sets = [set('a', 'x', 0), set('b', 'x', 1)]
    const g = exerciseGhosts({
      se: { id: 'x', repMin: 6, repMax: 10 },
      ex,
      sets,
      recent: [{ sessionId: 'old', completedAt: T0 - 3 * 864e5, sets: last }],
      units: 'kg',
      barKg: 20,
      now: T0,
    })
    expect(g.suggestion).not.toBeNull()
    expect(g.previous.get('a')?.id).toBe('p0')
    expect(g.previous.get('b')?.id).toBe('p1')
    // Top of the range last time → the suggestion's load, on every working set.
    expect(g.ghosts.get('a')?.weightKg).toBe(g.suggestion!.weightKg)
    expect(g.ghosts.get('a')!.weightKg!).toBeGreaterThan(80)
  })

  it("uses the lifter's own step for the steppers", () => {
    const g = exerciseGhosts({ se: { id: 'x', repMin: 6, repMax: 10 }, ex, sets: [], recent: [], ownIncrementKg: 5, units: 'kg', barKg: 20 })
    expect(g.incrementKg).toBe(5)
    expect(g.stepKg).toBe(5)
  })
})

describe('slotTargets', () => {
  const program = {
    workouts: [
      {
        id: 'w',
        exercises: [
          { id: 'slot1', exerciseId: 'bench', targetKg: 60 },
          { id: 'slot2', exerciseId: 'fly', targetKg: null },
          { id: 'slot3', exerciseId: 'row', targetKg: 50 },
        ],
      },
    ],
  } as unknown as Pick<Program, 'workouts'>

  it('maps session exercises still on their slot exercise', () => {
    const session = {
      workoutId: 'w',
      exercises: [se('a', 'bench', 90, { slotId: 'slot1' }), se('b', 'fly', 90, { slotId: 'slot2' }), se('c', 'pulldown', 90, { slotId: 'slot3' })],
    }
    expect([...slotTargets(program, session)]).toEqual([['a', 60]])
  })

  it('is empty without the program or the workout', () => {
    expect(slotTargets(null, { workoutId: 'w', exercises: [] }).size).toBe(0)
    expect(slotTargets(program, { workoutId: 'other', exercises: [se('a', 'bench', 90, { slotId: 'slot1' })] }).size).toBe(0)
  })
})

/* ───────────────────────── overrides ───────────────────────── */

describe('optimistic overrides', () => {
  const v: FocusValues = { weightKg: 80, reps: 8, durationSec: null }

  it('turns DB effects into overrides', () => {
    expect(overrideOf({ type: 'logSet', setId: 'b1', values: v, completedAt: 5 })).toEqual(['b1', { ...v, done: true, completedAt: 5 }])
    expect(overrideOf({ type: 'updateSet', setId: 'b1', values: { reps: 9 } })).toEqual(['b1', { reps: 9 }])
    expect(overrideOf({ type: 'restoreSet', setId: 'b1', values: { weightKg: null, reps: null, durationSec: null } })).toEqual([
      'b1',
      { weightKg: null, reps: null, durationSec: null, done: false, completedAt: 0 },
    ])
    expect(overrideOf({ type: 'stopRest' })).toBeNull()
    expect(overrideOf({ type: 'startRest', seconds: 90, endsAt: 1, setId: null })).toBeNull()
  })

  it('merges later writes per field and lays them over the live sets', () => {
    let o = addOverride(new Map(), 'b1', { ...v, done: true, completedAt: 5 })
    o = addOverride(o, 'b1', { reps: 9 })
    expect(o.get('b1')).toEqual({ weightKg: 80, reps: 9, durationSec: null, done: true, completedAt: 5 })
    const sets = baseSets()
    const out = applyOverrides(sets, o)
    expect(out[0]).toMatchObject({ id: 'b1', done: true, reps: 9, weightKg: 80 })
    expect(out[1]).toBe(sets[1])
    expect(applyOverrides(sets, new Map())).toBe(sets)
  })

  it('settles overrides once the live query shows them (or the set is gone)', () => {
    const o = new Map([
      ['b1', { done: true, reps: 8 }],
      ['b2', { reps: 10 }],
      ['gone', { reps: 1 }],
    ])
    const live = [set('b1', 'bench', 0, 'normal', { done: true, reps: 8 }), set('b2', 'bench', 1, 'normal', { reps: 9 })]
    const settled = settleOverrides(live, o)
    expect([...settled.keys()]).toEqual(['b2'])
    const none = new Map([['b2', { reps: 10 }]])
    expect(settleOverrides(live, none)).toBe(none)
  })

  it('treats undefined and null as the same value', () => {
    const live = [set('b1', 'bench', 0, 'normal', { durationSec: undefined })]
    expect(settleOverrides(live, new Map([['b1', { durationSec: null }]])).size).toBe(0)
  })
})

describe('isPartialSnapshot', () => {
  it('spots sets filed under an exercise the session does not list', () => {
    const exercises = [se('bench', 'bench'), se('fly', 'fly')]
    expect(isPartialSnapshot(exercises, baseSets())).toBe(false)
    // A swap moved the open sets to a new session exercise before the session showed it.
    expect(isPartialSnapshot(exercises, [...baseSets(), set('b3', 'pullup-2', 0)])).toBe(true)
    // A removed exercise whose sets are still there.
    expect(isPartialSnapshot([se('bench', 'bench')], baseSets())).toBe(true)
  })
})

/* ───────────────────────── restore / follow ───────────────────────── */

describe('restoreFocusState', () => {
  it('starts fresh from nothing, junk or another session', () => {
    const plan = basic()
    for (const saved of [undefined, null, 42, { v: 2 }, { ...initFocusState(plan, T0), sessionId: 'other' }]) {
      const s = restoreFocusState(plan, saved, T0)
      expect(s.cursor.setId).toBe('b1')
      expect(s.cursor.phase).toBe('ready')
      expect(s.history).toEqual([])
    }
  })

  it('keeps a saved state of this session (app killed mid-rest)', () => {
    const plan = basic()
    let s = initFocusState(plan, T0)
    s = step(plan, s, { type: 'TAP', at: T0 + 1000 }).state
    s = step(plan, s, { type: 'TAP', at: T0 + 40_000 }).state
    // The set write landed before the app was killed.
    const after = makePlan([set('b1', 'bench', 0, 'normal', { done: true, weightKg: 80, reps: 8, completedAt: T0 + 40_000 }), ...baseSets().slice(1)], baseGhosts)
    const restored = restoreFocusState(after, JSON.parse(JSON.stringify(s)), T0 + 100_000)
    expect(restored.cursor.phase).toBe('rest')
    expect(restored.cursor.setId).toBe('b2')
    expect(restored.cursor.restEndsAt).toBe(T0 + 40_000 + 120_000)
    expect(restored.history.length).toBe(2)
  })
})

/** The sets of `basic()` with some of them logged (the live query after the writes). */
function loggedPlan(done: Record<string, Partial<WorkoutSet>>): { plan: FocusPlan; sets: WorkoutSet[] } {
  const sets = baseSets().map((x) => (done[x.id] ? { ...x, done: true, ...done[x.id] } : x))
  return { plan: makePlan(sets, baseGhosts), sets }
}

const idle: TimerSnapshot = { endsAt: null, pausedLeftSec: null, finishedAt: null, startedAt: null, meta: null }
const timerFor = (fromSetId: string, endsAt: number, extra: Partial<TimerSnapshot> = {}): TimerSnapshot => ({
  endsAt,
  pausedLeftSec: null,
  finishedAt: null,
  startedAt: endsAt - 120_000,
  meta: { sessionId: 's', fromSetId },
  ...extra,
})

describe('followOutsideLogs (sets ticked in the full log)', () => {
  // Focus mode logged b1 at T0 + 40 s and the rest ran out; then the full log ticked b2.
  const p0 = basic()
  let focus = initFocusState(p0, T0)
  focus = step(p0, focus, { type: 'TAP', at: T0 + 1000 }).state
  focus = step(p0, focus, { type: 'TAP', at: T0 + 40_000 }).state
  focus = step(p0, focus, { type: 'END_REST', at: T0 + 50_000 }).state
  const b1 = { weightKg: 80, reps: 8, completedAt: T0 + 40_000 }
  const b2 = { weightKg: 82.5, reps: 7, completedAt: T0 + 200_000 }

  it('adopts the newest outside log as the rest, with the rest timer it started', () => {
    const { plan, sets } = loggedPlan({ b1, b2 })
    const at = T0 + 230_000
    const next = followOutsideLogs(plan, focus, reconcile(plan, focus, at), sets, timerFor('b2', T0 + 380_000), at)
    expect(next.cursor).toMatchObject({
      phase: 'rest',
      setId: 'f1',
      logged: { setId: 'b2', exerciseIndex: 0, setIndex: 1 },
      pendingReps: 7,
      pendingWeight: 82.5,
      phaseStartedAt: T0 + 200_000,
      restEndsAt: T0 + 380_000,
    })
    expect(next.status).toMatchObject({ b1: 'done', b2: 'done' })
  })

  it('times the rest from the tick when no timer ran for it', () => {
    const { plan, sets } = loggedPlan({ b1, b2 })
    const at = T0 + 230_000
    for (const timer of [idle, timerFor('b1', T0 + 160_000)]) {
      const next = followOutsideLogs(plan, focus, reconcile(plan, focus, at), sets, timer, at)
      expect(next.cursor.logged?.setId).toBe('b2')
      expect(next.cursor.restEndsAt).toBe(T0 + 200_000 + 120_000)
    }
  })

  it('makes up no rest when "Start rest after each set" is off and no timer runs for the tick', () => {
    const { plan, sets } = loggedPlan({ b1, b2 })
    const at = T0 + 230_000
    const next = followOutsideLogs(plan, focus, reconcile(plan, focus, at), sets, idle, at, { autoStartRest: false })
    expect(next.cursor).toMatchObject({ phase: 'ready', setId: 'f1', pendingWeight: 20, pendingReps: 12 })
    expect(next.cursor.restEndsAt).toBeUndefined()
    // A rest the timer does run for is still followed.
    const timed = followOutsideLogs(plan, focus, reconcile(plan, focus, at), sets, timerFor('b2', T0 + 380_000), at, { autoStartRest: false })
    expect(timed.cursor).toMatchObject({ phase: 'rest', restEndsAt: T0 + 380_000 })
  })

  it('takes over from ready too (the set was started in focus, ticked in the full log)', () => {
    const working = step(p0, initFocusState(p0, T0), { type: 'TAP', at: T0 + 1000 }).state
    const { plan, sets } = loggedPlan({ b1 })
    const at = T0 + 60_000
    const reconciled = reconcile(plan, working, at)
    expect(reconciled.cursor.phase).toBe('ready')
    const next = followOutsideLogs(plan, working, reconciled, sets, timerFor('b1', T0 + 150_000), at)
    expect(next.cursor).toMatchObject({ phase: 'rest', setId: 'b2', logged: { setId: 'b1' }, restEndsAt: T0 + 150_000 })
  })

  it("leaves focus mode's own logs, a set in progress and states without news alone", () => {
    const { plan, sets } = loggedPlan({ b1 })
    const at = T0 + 60_000
    const same = reconcile(plan, focus, at)
    expect(followOutsideLogs(plan, focus, same, sets, idle, at)).toBe(same)
    // Working on b2 while the full log ticked f1: the set in progress stays.
    const working = step(p0, focus, { type: 'TAP', at: T0 + 55_000 }).state
    const withF1 = loggedPlan({ b1, f1: { weightKg: 20, reps: 12, completedAt: T0 + 70_000 } })
    const w = reconcile(withF1.plan, working, T0 + 80_000)
    expect(followOutsideLogs(withF1.plan, working, w, withF1.sets, idle, T0 + 80_000)).toBe(w)
  })

  it('on a first open takes over only a rest the timer still runs for', () => {
    const { plan, sets } = loggedPlan({ b1 })
    const at = T0 + 60_000
    const fresh = initFocusState(plan, at)
    expect(fresh.cursor).toMatchObject({ phase: 'ready', setId: 'b2' })
    const resting = followOutsideLogs(plan, null, fresh, sets, timerFor('b1', T0 + 160_000), at)
    expect(resting.cursor).toMatchObject({ phase: 'rest', setId: 'b2', logged: { setId: 'b1' }, restEndsAt: T0 + 160_000 })
    expect(followOutsideLogs(plan, null, fresh, sets, idle, at)).toBe(fresh)
    expect(followOutsideLogs(plan, null, fresh, sets, timerFor('b1', T0 + 50_000), at)).toBe(fresh)
    expect(followOutsideLogs(plan, null, fresh, sets, { ...timerFor('b1', T0 + 160_000), meta: { sessionId: 'x', fromSetId: 'b1' } }, at)).toBe(fresh)
  })

  it('waits in ready on the set the rest followed when it was unticked', () => {
    const { plan, sets } = loggedPlan({})
    // Not in the undo history any more (e.g. after a reload with a trimmed history).
    const noHistory = { ...focus, history: [] }
    const at = T0 + 90_000
    const reconciled = reconcile(plan, noHistory, at)
    expect(reconciled.cursor).toMatchObject({ phase: 'rest', logged: null })
    const next = followOutsideLogs(plan, noHistory, reconciled, sets, idle, at)
    // The unticked set itself is next (not left for the end).
    expect(next.cursor).toMatchObject({ phase: 'ready', setId: 'b1', pendingWeight: 80, pendingReps: 8, phaseStartedAt: at })
    expect(next.cursor.restEndsAt).toBeUndefined()
    // Skipped meanwhile (not open): the set the rest was leading to.
    const skipped = { ...reconciled, status: { b1: 'skipped' as const } }
    expect(followOutsideLogs(plan, noHistory, skipped, sets, idle, at).cursor).toMatchObject({ phase: 'ready', setId: 'b2' })
  })
})

describe('a set focus logged, unticked in the full log', () => {
  // Focus mode logged b1 (undoable: the history is not empty); its write landed, then the full log
  // unticked it. The controller has no write of its own pending for b1.
  const p0 = basic()
  let focus = initFocusState(p0, T0)
  focus = step(p0, focus, { type: 'TAP', at: T0 + 1000 }).state
  focus = step(p0, focus, { type: 'TAP', at: T0 + 40_000 }).state

  it('counts only unsettled ticks as in flight', () => {
    const o = addOverride(addOverride(new Map(), 'b1', { done: true, completedAt: 1 }), 'b2', { reps: 9 })
    expect([...inFlightLogs(o)]).toEqual(['b1'])
    expect(inFlightLogs(addOverride(o, 'b1', { done: false })).size).toBe(0)
  })

  it('waits in ready on the unticked set itself, and its log is no longer undoable', () => {
    expect(focus.history.length).toBe(2)
    const { plan, sets } = loggedPlan({})
    const at = T0 + 90_000
    const reconciled = reconcile(plan, focus, at, { inFlight: inFlightLogs(new Map()) })
    expect(reconciled.status.b1).toBeUndefined()
    const next = followOutsideLogs(plan, focus, reconciled, sets, idle, at)
    expect(next.cursor).toMatchObject({ phase: 'ready', setId: 'b1', pendingWeight: 80, pendingReps: 8, phaseStartedAt: at })
    expect(next.cursor.restEndsAt).toBeUndefined()
    expect(next.status.b1).toBeUndefined()
    // The steps from b1's log on are gone; starting b1 is still undoable (back to ready on it).
    expect(next.history.length).toBe(1)
    expect(next.history[0].logged).toEqual([])
    // Restore after a reload: the same.
    const restored = followOutsideLogs(plan, focus, restoreFocusState(plan, focus, at, { inFlight: new Set() }), sets, idle, at)
    expect(restored.cursor).toMatchObject({ phase: 'ready', setId: 'b1' })
  })

  it('keeps the set done while its own write is still in flight', () => {
    const { plan, sets } = loggedPlan({})
    const o = addOverride(new Map(), 'b1', { done: true, completedAt: T0 + 40_000, weightKg: 80, reps: 8 })
    const r = reconcile(plan, focus, T0 + 41_000, { inFlight: inFlightLogs(o) })
    expect(r).toBe(focus)
    expect(followOutsideLogs(plan, focus, r, applyOverrides(sets, o), idle, T0 + 41_000)).toBe(focus)
  })
})

describe('followLoggedValues (the rest follows a correction made in the full log)', () => {
  const p0 = basic()
  let rest = initFocusState(p0, T0)
  rest = step(p0, rest, { type: 'TAP', at: T0 + 1000 }).state
  rest = step(p0, rest, { type: 'TAP', at: T0 + 40_000 }).state // logged b1 at 80 × 8
  const at = T0 + 60_000

  it('takes the corrected reps and load of the logged set, carrying the load on', () => {
    const { plan, sets } = loggedPlan({ b1: { weightKg: 82.5, reps: 6, completedAt: T0 + 40_000 } })
    const next = followLoggedValues(plan, rest, sets, new Map(), at)
    expect(next.cursor).toMatchObject({ phase: 'rest', setId: 'b2', pendingReps: 6, pendingWeight: 82.5, logged: { setId: 'b1' } })
    expect(next.rev).toBe(rest.rev + 1)
    expect(next.history).toBe(rest.history)
    // b2 planned 80 kg like b1: it now starts at the corrected load.
    expect(next.carry).toMatchObject({ exerciseIndex: 0, fromKg: 80, weightKg: 82.5 })
    // The next quick-entry press starts from the correction.
    const r = focusReducer(plan, next, { type: 'SET_REPS', reps: 7, at: at + 1 })
    expect(r.effects).toEqual([{ type: 'updateSet', setId: 'b1', values: { reps: 7 } }])
    // Reps only: the carry stays as it was.
    const repsOnly = loggedPlan({ b1: { weightKg: 80, reps: 6, completedAt: T0 + 40_000 } })
    const n2 = followLoggedValues(repsOnly.plan, rest, repsOnly.sets, new Map(), at)
    expect(n2.cursor.pendingReps).toBe(6)
    expect(n2.carry).toBe(rest.carry)
  })

  it("does not revert focus mode's own correction while its write is in flight", () => {
    const corrected = step(p0, rest, { type: 'SET_REPS', reps: 9, at: T0 + 50_000 }).state
    // The live row still shows 8: the write has not landed.
    const { plan, sets } = loggedPlan({ b1: { weightKg: 80, reps: 8, completedAt: T0 + 40_000 } })
    const o = addOverride(new Map(), 'b1', { reps: 9 })
    expect(followLoggedValues(plan, corrected, applyOverrides(sets, o), o, at)).toBe(corrected)
  })

  it('leaves states that match the row, other phases and unlogged rows alone', () => {
    const { plan, sets } = loggedPlan({ b1: { weightKg: 80, reps: 8, completedAt: T0 + 40_000 } })
    expect(followLoggedValues(plan, rest, sets, new Map(), at)).toBe(rest)
    const ready = initFocusState(p0, T0)
    expect(followLoggedValues(plan, ready, sets, new Map(), at)).toBe(ready)
    const open = loggedPlan({})
    expect(followLoggedValues(open.plan, rest, open.sets, new Map(), at)).toBe(rest)
  })
})

describe('restoreRestTimer', () => {
  const plan = loggedPlan({ b1: { weightKg: 80, reps: 8, completedAt: T0 + 40_000 } }).plan
  let rest = initFocusState(basic(), T0)
  rest = step(basic(), rest, { type: 'TAP', at: T0 + 1000 }).state
  rest = step(basic(), rest, { type: 'TAP', at: T0 + 40_000 }).state // ends at T0 + 160 s
  const at = T0 + 60_000

  it('follows the same rest when it was changed from the dock meanwhile', () => {
    expect(restoreRestTimer(rest, timerFor('b1', T0 + 160_500), at)).toEqual({ state: rest, action: { type: 'none' } })
    const r = restoreRestTimer(rest, timerFor('b1', T0 + 175_000), at)
    expect(r.action).toEqual({ type: 'none' })
    expect(r.state.cursor).toMatchObject({ restEndsAt: T0 + 175_000, restSec: 135 })
  })

  it('replaces an older rest, or stops it when this one is over', () => {
    expect(restoreRestTimer(rest, timerFor('x', T0 + 100_000), at).action).toEqual({ type: 'align', endsAt: T0 + 160_000 })
    expect(restoreRestTimer(rest, timerFor('x', T0 + 300_000), T0 + 200_000).action).toEqual({ type: 'stop' })
  })

  it('restarts a lost timer at its absolute end, but not one skipped meanwhile', () => {
    expect(restoreRestTimer(rest, idle, at).action).toEqual({ type: 'align', endsAt: T0 + 160_000 })
    expect(restoreRestTimer(rest, { ...idle, startedAt: T0 - 300_000 }, at).action).toEqual({ type: 'align', endsAt: T0 + 160_000 })
    const skipped = restoreRestTimer(rest, { ...idle, startedAt: T0 + 40_050 }, at)
    expect(skipped.action).toEqual({ type: 'none' })
    expect(skipped.state.cursor.restEndsAt).toBe(at)
  })

  it('leaves paused timers, rests that are over and other phases alone', () => {
    expect(restoreRestTimer(rest, { ...idle, pausedLeftSec: 30, meta: { sessionId: 's', fromSetId: 'b1' } }, at).action).toEqual({ type: 'none' })
    expect(restoreRestTimer(rest, idle, T0 + 170_000).action).toEqual({ type: 'none' })
    expect(restoreRestTimer(initFocusState(plan, T0), idle, at).action).toEqual({ type: 'none' })
  })
})

describe('savedStateOf', () => {
  it('accepts only a valid state of the same session', () => {
    const plan = basic()
    const s = initFocusState(plan, T0)
    expect(savedStateOf(plan, s)).toBe(s)
    expect(savedStateOf(plan, { ...s, sessionId: 'x' })).toBeNull()
    expect(savedStateOf(plan, { v: 2 })).toBeNull()
    expect(savedStateOf(plan, undefined)).toBeNull()
  })
})

describe('followTargets', () => {
  it('moves untouched pending values with their target', () => {
    const p1 = makePlan(baseSets(), { ...baseGhosts, b1: { weightKg: null, reps: 8 } })
    const s = initFocusState(p1, T0)
    expect(s.cursor.pendingWeight).toBeNull()
    const p2 = basic()
    const evs = followTargets(p1, p2, s, T0 + 5)
    expect(evs).toEqual([{ type: 'SET_WEIGHT', weightKg: 80, at: T0 + 5 }])
    const next = evs.reduce((acc, ev) => focusReducer(p2, acc, ev).state, s)
    expect(next.cursor.pendingWeight).toBe(80)
    expect(next.history).toEqual([])
  })

  it('leaves values the lifter changed', () => {
    const p1 = basic()
    let s = initFocusState(p1, T0)
    s = step(p1, s, { type: 'SET_REPS', reps: 6, at: T0 + 1 }).state
    const p2 = makePlan(baseSets(), { ...baseGhosts, b1: { weightKg: 80, reps: 10 } })
    expect(followTargets(p1, p2, s, T0 + 2)).toEqual([])
  })

  it('does nothing in rest, without a previous plan, or when the cursor set changed', () => {
    const p = basic()
    const s = initFocusState(p, T0)
    expect(followTargets(null, p, s, T0)).toEqual([])
    const rest = step(p, step(p, s, { type: 'TAP', at: T0 + 1 }).state, { type: 'TAP', at: T0 + 2 }).state
    expect(followTargets(p, makePlan(baseSets(), { ...baseGhosts, b2: { weightKg: 85, reps: 8 } }), rest, T0 + 3)).toEqual([])
  })
})

/* ───────────────────────── undo chip ───────────────────────── */

describe('transitionOf', () => {
  const plan = basic()
  const s0 = initFocusState(plan, T0)
  const tr = (s: FocusState, ev: FocusEvent) => {
    const r = focusReducer(plan, s, ev)
    return { next: r.state, t: transitionOf(plan, s, r.state, ev) }
  }

  it('names start, log, skips and jumps', () => {
    const a = tr(s0, { type: 'TAP', at: T0 + 1 })
    expect(a.t).toEqual({ kind: 'started', number: 1, warmup: false })
    const b = tr(a.next, { type: 'TAP', at: T0 + 2 })
    expect(b.t).toEqual({ kind: 'logged', number: 1, warmup: false })
    expect(tr(b.next, { type: 'SKIP_SET', at: T0 + 3 }).t).toEqual({ kind: 'skippedSet', number: 2, warmup: false })
    expect(tr(s0, { type: 'SKIP_EXERCISE', at: T0 + 3 }).t).toEqual({ kind: 'skippedExercise', exerciseIndex: 0 })
    expect(tr(s0, { type: 'JUMP_TO', exerciseIndex: 1, at: T0 + 3 }).t).toEqual({ kind: 'jumped', exerciseIndex: 1 })
  })

  it('names where a native step came from (the newest command applied)', () => {
    const cmd = (seq: number, source: NativeCommand['source'], c: NativeCommand['c'] = 'start'): NativeCommand => ({ c, at: T0 + seq, seq, source })
    const ev = (commands: NativeCommand[]): FocusEvent => ({ type: 'NATIVE', commands, at: T0 + 10 })
    expect(tr(s0, ev([cmd(1, 'media')])).t).toEqual({ kind: 'native', source: 'media' })
    // v3: a set logged from the card or the watch is named, with where it came from.
    // (3.0.1: the card's finish counts only SET_GUARD_MS after the start)
    expect(tr(s0, ev([cmd(1, 'watch'), { ...cmd(2, 'notification', 'finish'), at: T0 + 1 + SET_GUARD_MS }])).t).toEqual({ kind: 'logged', number: 1, warmup: false, source: 'notification' })
    // A bounce inside the guard logs nothing, so it is named as a plain native step.
    expect(tr(s0, ev([cmd(1, 'watch'), cmd(2, 'notification', 'finish')])).t).toEqual({ kind: 'native', source: 'notification' })
    // Already applied commands do not count.
    const seen = { ...s0, nativeSeq: 5 }
    expect(tr(seen, ev([cmd(5, 'watch'), cmd(6, 'media')])).t).toEqual({ kind: 'native', source: 'media' })
  })

  it('names a LOG: the set it logged and, from another surface, where it came from (v3)', () => {
    const a = tr(s0, { type: 'LOG', setId: 'b1', source: 'app', at: T0 + 1 })
    expect(a.t).toEqual({ kind: 'logged', number: 1, warmup: false })
    const b = tr(a.next, { type: 'LOG', setId: 'b2', source: 'watch', at: T0 + 5000 })
    expect(b.t).toEqual({ kind: 'logged', number: 2, warmup: false, source: 'watch' })
    // Within the 2 s guard nothing happens, so nothing is named.
    expect(tr(b.next, { type: 'LOG', setId: 'b3', at: T0 + 5500 }).t).toBeNull()
  })

  it('is null for edits, rest changes and undo', () => {
    const a = tr(s0, { type: 'TAP', at: T0 + 1 })
    const b = tr(a.next, { type: 'TAP', at: T0 + 2 })
    expect(tr(b.next, { type: 'SET_REPS', reps: 9, at: T0 + 3 }).t).toBeNull()
    expect(tr(b.next, { type: 'ADJUST_REST', deltaSec: 30, at: T0 + 3 }).t).toBeNull()
    expect(tr(b.next, { type: 'UNDO', at: T0 + 3 }).t).toBeNull()
    expect(tr(s0, { type: 'JUMP_TO', exerciseIndex: 0, at: T0 + 3 }).t).toBeNull()
  })
})

/* ───────────────────────── rest timer ───────────────────────── */

describe('restMetaFor', () => {
  it("names the upcoming set and keeps the classic view's ids", () => {
    const plan = basic()
    let s = initFocusState(plan, T0)
    s = step(plan, s, { type: 'TAP', at: T0 + 1 }).state
    s = step(plan, s, { type: 'TAP', at: T0 + 2 }).state
    const m = restMetaFor(plan, s, 'en', 'kg')
    expect(m).toMatchObject({ label: 'Bench', sessionId: 's', sessionExerciseId: 'bench', nextSetId: 'b2', fromSessionExerciseId: 'bench', fromSetId: 'b1' })
    expect(m.next).toContain('80')
    expect(m.next).not.toContain('Bench')
  })

  it('moves to the next exercise after its last set', () => {
    const plan = basic()
    let s = initFocusState(plan, T0)
    for (let i = 1; i <= 4; i++) s = step(plan, s, { type: 'TAP', at: T0 + i }).state
    const m = restMetaFor(plan, s, 'he', 'kg')
    expect(m.label).toBe('פרפר')
    expect(m.nextSetId).toBe('f1')
    expect(m.fromSetId).toBe('b2')
  })
})

describe('timerDrift', () => {
  const plan = basic()
  let rest = initFocusState(plan, T0)
  rest = step(plan, rest, { type: 'TAP', at: T0 }).state
  rest = step(plan, rest, { type: 'TAP', at: T0 }).state // rest ends at T0 + 120 s
  const ends = rest.cursor.restEndsAt!
  const snap = (endsAt: number | null, extra: Partial<TimerSnapshot> = {}): TimerSnapshot => ({
    endsAt,
    pausedLeftSec: null,
    finishedAt: null,
    meta: { sessionId: 's', fromSetId: 'b1' },
    ...extra,
  })

  it('maps ±15 from the notification to ADJUST_REST', () => {
    expect(timerDrift(rest, snap(ends), snap(ends + 15_000), 's', T0 + 10_000)).toEqual({ type: 'ADJUST_REST', deltaSec: 15, at: T0 + 10_000 })
    expect(timerDrift(rest, snap(ends), snap(ends - 15_000), 's', T0 + 10_000)).toEqual({ type: 'ADJUST_REST', deltaSec: -15, at: T0 + 10_000 })
  })

  it('maps Skip to END_REST, but not a pause or a natural finish', () => {
    expect(timerDrift(rest, snap(ends), snap(null), 's', T0 + 10_000)).toEqual({ type: 'END_REST', at: T0 + 10_000 })
    expect(timerDrift(rest, snap(ends), snap(null, { pausedLeftSec: 100 }), 's', T0 + 10_000)).toBeNull()
    expect(timerDrift(rest, snap(ends), snap(null, { finishedAt: ends }), 's', T0 + 10_000)).toBeNull()
  })

  it('ignores small drift, other sessions, idle timers and states not in rest', () => {
    expect(timerDrift(rest, snap(ends), snap(ends + 900), 's', T0 + 10_000)).toBeNull()
    expect(timerDrift(rest, snap(ends, { meta: { sessionId: 'x' } }), snap(null), 's', T0 + 10_000)).toBeNull()
    // A new rest replaced this one (a set ticked in the full log): not a change of this rest.
    expect(timerDrift(rest, snap(ends), snap(ends + 60_000, { meta: { sessionId: 's', fromSetId: 'b2' } }), 's', T0 + 10_000)).toBeNull()
    expect(timerDrift(rest, snap(ends, { meta: { sessionId: 's', fromSetId: 'b0' } }), snap(null), 's', T0 + 10_000)).toBeNull()
    expect(timerDrift(rest, snap(null), snap(ends + 15_000), 's', T0 + 10_000)).toBeNull()
    expect(timerDrift(initFocusState(plan, T0), snap(ends), snap(null), 's', T0 + 10_000)).toBeNull()
    // The focus countdown is (almost) over: nothing to correct.
    expect(timerDrift(rest, snap(ends), snap(null), 's', ends - 500)).toBeNull()
  })
})

/* ───────────────────────── effects / tap guard ───────────────────────── */

describe('runEffects', () => {
  it('runs every effect in order, awaiting each write', async () => {
    const log: string[] = []
    const slow = (name: string) => () => new Promise<void>((r) => setTimeout(() => (log.push(name), r()), 5))
    const effects: FocusEffect[] = [
      { type: 'restoreSet', setId: 'b2', values: { weightKg: null, reps: null, durationSec: null } },
      { type: 'logSet', setId: 'b1', values: { weightKg: 80, reps: 8, durationSec: null }, completedAt: 1 },
      { type: 'updateSet', setId: 'b1', values: { reps: 9 } },
      { type: 'stopRest' },
      { type: 'startRest', seconds: 90, endsAt: 90_000, setId: 'b2' },
      { type: 'finish' },
    ]
    await runEffects(effects, {
      restoreSet: slow('restore'),
      logSet: slow('log'),
      updateSet: slow('update'),
      stopRest: () => void log.push('stop'),
      startRest: (e) => void log.push(`start:${e.seconds}`),
      finish: slow('finish'),
    })
    expect(log).toEqual(['restore', 'log', 'update', 'stop', 'start:90', 'finish'])
  })

  it('stops at a failing write', async () => {
    const after = vi.fn()
    await expect(
      runEffects(
        [
          { type: 'logSet', setId: 'b1', values: { weightKg: 80, reps: 8, durationSec: null }, completedAt: 1 },
          { type: 'stopRest' },
        ],
        { logSet: () => Promise.reject(new Error('db')), updateSet: after, restoreSet: after, startRest: after, stopRest: after, finish: after },
      ),
    ).rejects.toThrow('db')
    expect(after).not.toHaveBeenCalled()
  })
})

describe('createTapGuard', () => {
  it('ignores a second tap inside the window', () => {
    const g = createTapGuard(350)
    expect(g.tryTap(1000)).toBe(true)
    expect(g.tryTap(1200)).toBe(false)
    expect(g.tryTap(1351)).toBe(true)
  })

  it('only measures time: a tap right after the window passes, whatever is being written', () => {
    const g = createTapGuard(350)
    expect(g.tryTap(5000)).toBe(true)
    expect(g.tryTap(5349)).toBe(false)
    expect(g.tryTap(5350)).toBe(true)
  })
})

describe('createDrainer (native commands)', () => {
  const cmd = (seq: number): NativeCommand => ({ c: 'finish', at: 1000 + seq, seq, source: 'notification' })
  /** A queue the "native side" fills; each read resolves when the test lets it. */
  const nativeQueue = () => {
    const queue: NativeCommand[] = []
    const pending: Array<() => void> = []
    let reads = 0
    const read = () =>
      new Promise<NativeCommand[]>((resolve) => {
        reads++
        pending.push(() => resolve(queue.splice(0)))
      })
    const release = async () => {
      pending.shift()?.()
      await new Promise((r) => setTimeout(r, 0))
    }
    return { queue, read, release, reads: () => reads }
  }

  it('a press that arrives while a drain is in flight is applied by a follow-up drain', async () => {
    const q = nativeQueue()
    const applied: number[][] = []
    const drain = createDrainer(q.read, (c) => applied.push(c.map((x) => x.seq)))
    q.queue.push(cmd(1))
    const first = drain()
    // The watch sends another press while the first read is still on its way: its 'event' calls drain.
    q.queue.push(cmd(2))
    await drain()
    expect(q.reads()).toBe(1)
    await q.release() // the first read returns 1 and 2…
    expect(applied).toEqual([[1, 2]])
    q.queue.push(cmd(3)) // …and the follow-up read (queued by the 'event') picks up 3.
    await q.release()
    await first
    expect(q.reads()).toBe(2)
    expect(applied).toEqual([[1, 2], [3]])
  })

  it('without overlap it reads once per call; empty reads apply nothing', async () => {
    const read = vi.fn(async () => [] as NativeCommand[])
    const apply = vi.fn()
    const drain = createDrainer(read, apply)
    await drain()
    await drain()
    expect(read).toHaveBeenCalledTimes(2)
    expect(apply).not.toHaveBeenCalled()
  })

  it('a failed read ends the run and the next call drains again', async () => {
    let fail = true
    const read = vi.fn(async () => {
      if (fail) throw new Error('bridge gone')
      return [cmd(4)]
    })
    const apply = vi.fn()
    const drain = createDrainer(read, apply)
    await drain()
    expect(apply).not.toHaveBeenCalled()
    fail = false
    await drain()
    expect(apply).toHaveBeenCalledWith([cmd(4)])
  })
})

describe('loads', () => {
  it('starts an empty load at the bar, 10 kg or bodyweight', () => {
    expect(startingLoadKg({ logType: 'weight_reps', equipment: 'barbell' }, 20, 'kg')).toBe(20)
    expect(startingLoadKg({ logType: 'weight_reps', equipment: 'dumbbell' }, 20, 'kg')).toBe(10)
    expect(startingLoadKg({ logType: 'weight_reps', equipment: 'dumbbell' }, 20, 'lb')).toBeCloseTo(9.071847)
    expect(startingLoadKg({ logType: 'bodyweight_reps' }, 20, 'kg')).toBe(0)
  })

  it('needs a weight only for loaded exercises without one', () => {
    expect(needsWeight('weight_reps', null)).toBe(true)
    expect(needsWeight('weight_reps', 0)).toBe(false)
    expect(needsWeight('bodyweight_reps', null)).toBe(false)
    expect(needsWeight('duration', null)).toBe(false)
  })

  it('shows kg in the display unit, rounded for the stepper', () => {
    expect(displayLoad(80, 'kg')).toBe(80)
    expect(displayLoad(9.071847, 'lb')).toBe(20)
  })
})

describe('nativePush (what the native session is sent)', () => {
  const state = { rev: 3 }
  const last = { plan: 'P', snap: 'S', state }
  it('starts on a new session plan, whatever else changed', () => {
    expect(nativePush({ plan: null, snap: null, state: null }, 'P', 'S', state)).toBe('start')
    expect(nativePush(last, 'P2', 'S', state)).toBe('start')
  })
  it('updates on a new focus state', () => {
    expect(nativePush(last, 'P', 'S', { rev: 3 })).toBe('update')
  })
  it('updates when only the snapshot changed (a corrected time held in the rest)', () => {
    expect(nativePush(last, 'P', 'S2', state)).toBe('update')
  })
  it('sends nothing when nothing changed', () => {
    expect(nativePush(last, 'P', 'S', state)).toBeNull()
  })
})

describe('followSwap (the exercise replaced mid-set)', () => {
  const p0 = basic()
  const working = step(p0, initFocusState(p0, T0), { type: 'TAP', at: T0 + 1000 }).state
  const swapped: FocusPlan = {
    ...p0,
    exercises: p0.exercises.map((e, i) => (i === 0 ? { ...e, exerciseId: 'press', sets: e.sets.map((x) => ({ ...x, target: { ...x.target, weightKg: 30 } })) } : e)),
  }

  it("restarts the set in ready with the new exercise's own prefill", () => {
    expect(working.cursor).toMatchObject({ phase: 'working', setId: 'b1', pendingWeight: 80 })
    const next = followSwap(p0, swapped, working, T0 + 5000)
    expect(next.cursor).toMatchObject({ phase: 'ready', setId: 'b1', pendingWeight: 30, phaseStartedAt: T0 + 5000 })
  })

  it('leaves the state alone when the exercise did not change', () => {
    expect(followSwap(p0, p0, working, T0 + 5000)).toBe(working)
    expect(followSwap(null, swapped, working, T0 + 5000)).toBe(working)
  })

  it("in rest: the GO edit and the carried load of the old exercise drop, the rest and the logged set stay", () => {
    const heavier = step(p0, working, { type: 'SET_WEIGHT', weightKg: 85, at: T0 + 30_000 }).state
    const logged = step(p0, heavier, { type: 'LOG', at: T0 + 40_000, setId: 'b1' }).state
    const edited = step(p0, logged, { type: 'SET_NEXT', at: T0 + 50_000, setId: 'b2', weightKg: 90 }).state
    expect(edited.cursor).toMatchObject({ phase: 'rest', setId: 'b2', next: { weightKg: 90 } })
    expect(edited.carry).toMatchObject({ exerciseIndex: 0, weightKg: 85 })
    const out = followSwap(p0, swapped, edited, T0 + 60_000)
    expect(out.cursor.next).toBeUndefined()
    expect(out.carry).toBeNull()
    expect(out.cursor).toMatchObject({ phase: 'rest', setId: 'b2', restEndsAt: edited.cursor.restEndsAt, pendingWeight: edited.cursor.pendingWeight })
    expect(out.cursor.logged).toEqual(edited.cursor.logged)
    expect(goValues(out, swapped.exercises[0].sets[1]).weightKg).toBe(30)
    // Nothing to drop: the same object.
    const plain = step(p0, working, { type: 'TAP', at: T0 + 40_000 }).state
    expect(plain.cursor.phase).toBe('rest')
    expect(followSwap(p0, swapped, { ...plain, carry: null }, T0 + 60_000)).toEqual({ ...plain, carry: null })
  })
})

describe('dropOverrides (a failed write)', () => {
  it('removes the failed batch and keeps the rest', () => {
    const m = addOverride(addOverride(new Map(), 'a', { done: true }), 'b', { reps: 5 })
    const out = dropOverrides(m, ['a'])
    expect([...out.keys()]).toEqual(['b'])
    expect(dropOverrides(m, ['x'])).toBe(m)
  })
})

/* ───────── v3 (V3-WORKOUT-UX §2.5, §3.8, §3.9, §4.12) ───────── */

describe('v3 guards and the app LOG', () => {
  it('ignores the primary button for 500 ms after the page becomes visible', () => {
    const g = createVisibleGuard()
    expect(g.accept(0)).toBe(true) // never hidden: accepts
    g.visible(1_000)
    expect(g.accept(1_499)).toBe(false)
    expect(g.accept(1_500)).toBe(true)
    expect(VISIBLE_GUARD_MS).toBe(500)
  })

  it('the app LOG names the set on screen, nothing once done', () => {
    const plan = buildPlan({
      session: { id: 's', startedAt: 0, title: 'A', exercises: [{ id: 'e', exerciseId: 'e', repMin: 8, repMax: 12, restSec: 60, supersetGroup: null }] },
      sets: [{ id: 'x1', sessionId: 's', sessionExerciseId: 'e', exerciseId: 'e', index: 0, kind: 'normal', weightKg: 50, reps: 8, done: false, completedAt: 0, createdAt: 0 }],
      exercise: () => ({ name: { he: 'א', en: 'A', fr: 'A' }, logType: 'weight_reps' }),
      ghosts: {},
    })
    const s = initFocusState(plan, 1_000)
    expect(logAction(s)).toEqual({ type: 'LOG', setId: 'x1', source: 'app' })
    expect(logAction(null)).toBeNull()
    expect(logAction({ ...s, cursor: { ...s.cursor, phase: 'done' } })).toBeNull()
    // 3.0.1 (§2.5): outside a set the big button starts it (TAP, source 'app'); inside a set it logs.
    expect(startAction(s)).toEqual({ type: 'TAP', setId: 'x1', source: 'app' })
    expect(startAction({ ...s, cursor: { ...s.cursor, phase: 'rest' } })).toEqual({ type: 'TAP', setId: 'x1', source: 'app' })
    expect(startAction({ ...s, cursor: { ...s.cursor, phase: 'working' } })).toBeNull()
    expect(startAction({ ...s, cursor: { ...s.cursor, phase: 'done' } })).toBeNull()
    expect(startAction(null)).toBeNull()
  })
})

describe('plan undo (AC-U14)', () => {
  let d: FormaDB
  let n = 0
  beforeEach(async () => {
    d = new FormaDB(`controller-plan-undo-${n++}`)
    await d.open()
  })
  const program = (): Program => ({
    id: 'p',
    name: 'AB',
    createdAt: 0,
    updatedAt: 0,
    workouts: [
      {
        id: 'A',
        name: 'A',
        exercises: [
          { id: 'slot1', exerciseId: 'barbell-bench-press', sets: 3, repMin: 6, repMax: 10, restSec: 150 },
          { id: 'slot2', exerciseId: 'pec-deck', sets: 2, repMin: 10, repMax: 15, restSec: 90 },
          { id: 'slot3', exerciseId: 'lateral-raise', sets: 2, repMin: 12, repMax: 15, restSec: 60 },
        ],
      },
    ],
  })
  const machineEntry = (at?: number): FocusUndoEntry => ({ before: {} as FocusUndoEntry['before'], logged: [], drafts: {}, ...(at != null ? { at } : {}) })

  it('Replace then undo restores the original exercise id for the unlogged sets', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    const bench = (await repo.getSessionSets(s.id, d)).filter((x) => x.exerciseId === 'barbell-bench-press')
    await repo.toggleSetDone(bench[0].id, { weightKg: 80, reps: 8 }, d)
    const r = await repo.replaceSessionExerciseAt(s.id, 0, 'dumbbell-bench-press', d)
    expect((await d.sets.get(bench[1].id))!.exerciseId).toBe('dumbbell-bench-press')
    let stack: PlanUndoEntry[] = []
    stack = pushPlanUndo(stack, { at: 5_000, kind: 'replace', inverse: () => repo.undoReplaceSessionExercise(r!.undo, d) })
    const next = nextUndo({ history: [machineEntry(4_000)] }, stack)
    expect(next).toMatchObject({ from: 'plan', alsoMachine: false })
    await (next as Extract<NextUndo, { from: 'plan' }>).entry.inverse()
    const after = await repo.getSessionSets(s.id, d)
    for (const x of bench) expect(after.find((y) => y.id === x.id)!.exerciseId).toBe('barbell-bench-press')
    expect((await d.sessions.get(s.id))!.exercises).toEqual(s.exercises)
  })

  it('Later then undo restores the order', async () => {
    const p = program()
    const s = await repo.startSession({ program: p, workout: p.workouts[0] }, d)
    const moved = await repo.moveSessionExerciseToEnd(s.id, 0, d)
    expect(moved!.session.exercises.map((e) => e.exerciseId)).toEqual(['pec-deck', 'lateral-raise', 'barbell-bench-press'])
    const stack = pushPlanUndo([], { at: 7_000, kind: 'later', inverse: () => repo.restoreSessionExerciseOrder(s.id, moved!.order, d), machineAt: 7_000 })
    // Later's own JUMP_TO carries the same time: undone with it.
    const next = nextUndo({ history: [machineEntry(7_000)] }, stack)
    expect(next).toMatchObject({ from: 'plan', alsoMachine: true })
    await (next as Extract<NextUndo, { from: 'plan' }>).entry.inverse()
    expect((await d.sessions.get(s.id))!.exercises.map((e) => e.exerciseId)).toEqual(['barbell-bench-press', 'pec-deck', 'lateral-raise'])
  })

  it('the undo button picks the newest of the two stacks', () => {
    const plan: PlanUndoEntry = { at: 5_000, kind: 'replace', inverse: async () => undefined }
    expect(nextUndo({ history: [machineEntry(6_000)] }, [plan])).toMatchObject({ from: 'machine' })
    expect(nextUndo({ history: [machineEntry(4_000)] }, [plan])).toMatchObject({ from: 'plan', alsoMachine: false })
    expect(nextUndo({ history: [machineEntry()] }, [plan])).toMatchObject({ from: 'plan' }) // a pre-v3 entry is older
    expect(nextUndo({ history: [] }, [plan])).toMatchObject({ from: 'plan', alsoMachine: false })
    expect(nextUndo({ history: [machineEntry(1)] }, [])).toMatchObject({ from: 'machine' })
    expect(nextUndo({ history: [] }, [])).toBeNull()
    expect(nextUndo(null, [])).toBeNull()
  })

  it('keeps the newest five plan undos', () => {
    let stack: PlanUndoEntry[] = []
    for (let i = 0; i < 7; i++) stack = pushPlanUndo(stack, { at: i, kind: 'later', inverse: async () => undefined })
    expect(stack.map((e) => e.at)).toEqual([2, 3, 4, 5, 6])
    expect(PLAN_UNDO_LIMIT).toBe(5)
  })
})

describe('pending native save (§4.12)', () => {
  const restored = (over: Partial<RestoredSession> = {}): RestoredSession => ({
    active: false,
    pendingSave: true,
    sessionId: 's',
    plan: null,
    snapshot: null,
    commands: [
      { c: 'log', id: 'b1', at: 10_000, seq: 4, source: 'notification' },
      { c: 'log', id: 'b2', at: 80_000, seq: 5, source: 'notification' },
    ],
    savedAt: 90_000,
    ...over,
  })

  it('replays the queued presses, then finishes, for this session only', () => {
    expect(pendingSaveEvents(restored(), 's', 99)).toEqual([
      { type: 'NATIVE', commands: restored().commands, at: 99 },
      { type: 'FINISH', at: 99 },
    ])
    expect(pendingSaveEvents(restored({ commands: [] }), 's', 99)).toEqual([{ type: 'FINISH', at: 99 }])
    expect(pendingSaveEvents(restored(), 'other', 99)).toBeNull()
    expect(pendingSaveEvents(restored({ pendingSave: false }), 's', 99)).toBeNull()
    expect(pendingSaveEvents(null, 's', 99)).toBeNull()
  })

  it('acknowledges up to the newest seq it saw', () => {
    expect(ackSeq({ nativeSeq: 3 }, restored())).toBe(5)
    expect(ackSeq({ nativeSeq: 9 }, restored())).toBe(9)
    expect(ackSeq({ nativeSeq: 2 }, null)).toBe(2)
  })

  it('the replay through the reducer logs both sets and ends in done', () => {
    const plan = buildPlan({
      session: {
        id: 's',
        startedAt: 0,
        title: 'A',
        exercises: [{ id: 'e', exerciseId: 'e', repMin: 8, repMax: 12, restSec: 60, supersetGroup: null }],
      },
      sets: ['b1', 'b2'].map((id, index) => ({ id, sessionId: 's', sessionExerciseId: 'e', exerciseId: 'e', index, kind: 'normal' as const, weightKg: 50, reps: 8, done: false, completedAt: 0, createdAt: 0 })),
      exercise: () => ({ name: { he: 'א', en: 'A', fr: 'A' }, logType: 'weight_reps' }),
      ghosts: {},
    })
    let s = initFocusState(plan, 1)
    const effects: FocusEffect[] = []
    for (const ev of pendingSaveEvents(restored(), 's', 99_000)!) {
      const r = focusReducer(plan, s, ev)
      s = r.state
      effects.push(...r.effects)
    }
    expect(effects.filter((e) => e.type === 'logSet').map((e) => (e as Extract<FocusEffect, { type: 'logSet' }>).setId)).toEqual(['b1', 'b2'])
    expect(effects.some((e) => e.type === 'finish')).toBe(true)
    expect(s.cursor.phase).toBe('done')
    expect(ackSeq(s, restored())).toBe(5)
  })
})
