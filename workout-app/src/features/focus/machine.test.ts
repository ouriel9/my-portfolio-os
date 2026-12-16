import { describe, expect, it } from 'vitest'
import type { Session, SessionExercise, SetKind, WorkoutSet } from '@/core/types'
import {
  buildPlan,
  currentSet,
  focusReducer,
  initFocusState,
  overtimeSec,
  progress,
  reconcile,
  restRemainingSec,
  restTimerAt,
  upcoming,
  type FocusEvent,
  type FocusPlan,
  type FocusState,
  type FocusValues,
  type NativeCommand,
} from './machine'

/* ───────────────────────── fixtures ───────────────────────── */

const T0 = 1_000_000

function se(id: string, exerciseId: string, restSec = 90, supersetGroup: string | null = null): SessionExercise {
  return { id, exerciseId, slotId: null, repMin: 8, repMax: 12, restSec, supersetGroup }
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

const NAMES: Record<string, { he: string; en: string; fr: string }> = { bench: { he: 'לחיצה', en: 'Bench', fr: 'Bench' }, fly: { he: 'פרפר', en: 'Fly', fr: 'Fly' }, plank: { he: 'פלאנק', en: 'Plank', fr: 'Plank' } }
const lookup = (id: string) => ({ name: NAMES[id] ?? { he: id, en: id, fr: id }, logType: id === 'plank' ? ('duration' as const) : ('weight_reps' as const), perHand: id === 'curl' })

function makePlan(exercises: SessionExercise[], sets: WorkoutSet[], ghosts: Record<string, Partial<FocusValues>> = {}): FocusPlan {
  const session: Pick<Session, 'id' | 'startedAt' | 'title' | 'exercises'> = { id: 's', startedAt: T0 - 60_000, title: 'A', exercises }
  const full: Record<string, FocusValues> = {}
  for (const [k, v] of Object.entries(ghosts)) full[k] = { weightKg: null, reps: null, durationSec: null, ...v }
  return buildPlan({ session, sets, exercise: lookup, ghosts: full })
}

/** bench: 3 sets @ 80 × 8 (rest 120), fly: 2 sets @ 20 × 12 (rest 60). */
function basic() {
  const exercises = [se('bench', 'bench', 120), se('fly', 'fly', 60)]
  const sets = [set('b1', 'bench', 0), set('b2', 'bench', 1), set('b3', 'bench', 2), set('f1', 'fly', 0), set('f2', 'fly', 1)]
  const ghosts = { b1: { weightKg: 80, reps: 8 }, b2: { weightKg: 80, reps: 8 }, b3: { weightKg: 80, reps: 7 }, f1: { weightKg: 20, reps: 12 }, f2: { weightKg: 20, reps: 12 } }
  return makePlan(exercises, sets, ghosts)
}

function deepFreeze<T>(o: T): T {
  if (o && typeof o === 'object' && !Object.isFrozen(o)) {
    Object.freeze(o)
    for (const v of Object.values(o)) deepFreeze(v)
  }
  return o
}

/** Runs events in order; checks purity on the way. Returns the final state and every effect. */
function run(plan: FocusPlan, state: FocusState, events: FocusEvent[]) {
  const effects = []
  let s = state
  for (const ev of events) {
    const r = focusReducer(deepFreeze(plan), deepFreeze(s), ev)
    effects.push(...r.effects)
    s = r.state
  }
  return { state: s, effects }
}

const tap = (at: number): FocusEvent => ({ type: 'TAP', at })

/* ───────────────────────── tests ───────────────────────── */

describe('buildPlan', () => {
  it('keeps session order, numbers warm-ups apart and takes typed values over ghosts', () => {
    const plan = makePlan(
      [se('bench', 'bench', 120)],
      [set('w1', 'bench', 0, 'warmup'), set('b1', 'bench', 1, 'normal', { weightKg: 85 }), set('b2', 'bench', 2, 'normal', { done: true, weightKg: 80, reps: 9, completedAt: 5 }), set('d1', 'bench', 3, 'drop')],
      { w1: { weightKg: 40, reps: 8 }, b1: { weightKg: 80, reps: 8 }, b2: { weightKg: 80, reps: 8 } },
    )
    const sets = plan.exercises[0].sets
    expect(sets.map((s) => [s.setId, s.number, s.of])).toEqual([
      ['w1', 1, 1],
      ['b1', 1, 3],
      ['b2', 2, 3],
      ['d1', 3, 3],
    ])
    expect(sets[1].target).toEqual({ weightKg: 85, reps: 8, durationSec: null })
    expect(sets[1].draft).toEqual({ weightKg: 85, reps: null, durationSec: null })
    expect(sets[2]).toMatchObject({ done: true, target: { weightKg: 80, reps: 9 } })
    expect(sets[3].target).toEqual({ weightKg: null, reps: null, durationSec: null })
    expect(plan.exercises[0]).toMatchObject({ name: { en: 'Bench' }, restSec: 120, logType: 'weight_reps' })
  })
})

describe('focus reducer — the main loop', () => {
  it('ready → working → rest → working …, logging each set with its values', () => {
    const plan = basic()
    const s0 = initFocusState(plan, T0)
    expect(s0.cursor).toMatchObject({ phase: 'ready', setId: 'b1', exerciseIndex: 0, setIndex: 0, pendingWeight: 80, pendingReps: 8 })

    const r1 = focusReducer(plan, s0, tap(T0 + 1000))
    expect(r1.effects).toEqual([])
    expect(r1.state.cursor).toMatchObject({ phase: 'working', setId: 'b1', phaseStartedAt: T0 + 1000 })

    const r2 = focusReducer(plan, r1.state, tap(T0 + 41_000))
    expect(r2.effects).toEqual([
      { type: 'logSet', setId: 'b1', values: { weightKg: 80, reps: 8, durationSec: null }, completedAt: T0 + 41_000, startedAt: T0 + 1000 },
      { type: 'startRest', seconds: 120, endsAt: T0 + 161_000, setId: 'b2' },
    ])
    expect(r2.state.cursor).toMatchObject({
      phase: 'rest',
      setId: 'b2',
      setIndex: 1,
      restEndsAt: T0 + 161_000,
      restSec: 120,
      logged: { setId: 'b1', exerciseIndex: 0, setIndex: 0 },
      pendingReps: 8,
      pendingWeight: 80,
    })
    expect(restRemainingSec(r2.state, T0 + 100_000)).toBe(61)
    expect(overtimeSec(r2.state, T0 + 171_000)).toBe(10)

    const r3 = focusReducer(plan, r2.state, tap(T0 + 170_000))
    expect(r3.effects).toEqual([{ type: 'stopRest' }])
    expect(r3.state.cursor).toMatchObject({ phase: 'working', setId: 'b2', pendingReps: 8, pendingWeight: 80, phaseStartedAt: T0 + 170_000 })
    expect(r3.state.rev).toBe(3)
  })

  it('after the last set of an exercise the rest leads straight into the next exercise (no ready)', () => {
    const plan = basic()
    const { state, effects } = run(plan, initFocusState(plan, T0), [tap(1), tap(2), tap(3), tap(4), tap(5), tap(6)])
    // b1, b2 logged; working b3 → tap logs b3 → rest before f1 with the bench rest
    expect(state.cursor).toMatchObject({ phase: 'rest', setId: 'f1', exerciseIndex: 1, logged: { setId: 'b3' }, restSec: 120 })
    expect(effects.filter((e) => e.type === 'logSet').map((e) => e.type === 'logSet' && e.setId)).toEqual(['b1', 'b2', 'b3'])
    const next = focusReducer(plan, state, tap(7)).state
    expect(next.cursor).toMatchObject({ phase: 'working', setId: 'f1', pendingWeight: 20, pendingReps: 12 })
    expect(progress(plan, next)).toEqual({ exerciseNo: 2, exerciseCount: 2, setsDone: 3, setsTotal: 5 })
  })

  it('the last set ends in done without a rest; TAP then does nothing', () => {
    const plan = basic()
    const taps = Array.from({ length: 10 }, (_, i) => tap(i + 1)) // start + 5 × finish + 4 × start
    const { state, effects } = run(plan, initFocusState(plan, T0), taps)
    expect(state.cursor.phase).toBe('done')
    expect(effects[effects.length - 1]).toMatchObject({ type: 'logSet', setId: 'f2' })
    expect(effects.filter((e) => e.type === 'startRest')).toHaveLength(4)
    expect(focusReducer(plan, state, tap(99)).state).toBe(state)
    expect(progress(plan, state)).toMatchObject({ setsDone: 5, setsTotal: 5, exerciseNo: 2 })
    expect(currentSet(plan, state)).toBeNull()
  })

  it('a rest-time reps / weight correction updates the logged set and carries the load', () => {
    const plan = basic()
    const { state } = run(plan, initFocusState(plan, T0), [tap(1), tap(2)])
    const r1 = focusReducer(plan, state, { type: 'SET_REPS', reps: 6, at: 3 })
    expect(r1.effects).toEqual([{ type: 'updateSet', setId: 'b1', values: { reps: 6 } }])
    expect(r1.state.cursor.pendingReps).toBe(6)
    const r2 = focusReducer(plan, r1.state, { type: 'SET_WEIGHT', weightKg: 82.5, at: 4 })
    expect(r2.effects).toEqual([{ type: 'updateSet', setId: 'b1', values: { weightKg: 82.5 } }])
    // Next set (planned 80 like b1) starts at the corrected 82.5; reps stay on plan.
    const r3 = focusReducer(plan, r2.state, tap(5))
    expect(r3.state.cursor).toMatchObject({ setId: 'b2', pendingWeight: 82.5, pendingReps: 8 })
    // Corrections are edits, not transitions: undo goes back past the start of b2 to the rest.
    expect(focusReducer(plan, r3.state, { type: 'UNDO', at: 6 }).state.cursor).toMatchObject({ phase: 'rest', setId: 'b2', pendingWeight: 82.5 })
  })

  it('a load changed while working carries to the next set that planned the same load, not to a different one', () => {
    const plan = makePlan(
      [se('bench', 'bench', 120)],
      [set('b1', 'bench', 0), set('b2', 'bench', 1), set('b3', 'bench', 2)],
      { b1: { weightKg: 100, reps: 5 }, b2: { weightKg: 80, reps: 10 }, b3: { weightKg: 80, reps: 10 } },
    )
    const s = run(plan, initFocusState(plan, T0), [tap(1), { type: 'SET_WEIGHT', weightKg: 97.5, at: 2 }, tap(3), tap(4)]).state
    expect(s.cursor).toMatchObject({ setId: 'b2', pendingWeight: 80 }) // back-off set keeps its own plan
    const s2 = run(plan, s, [{ type: 'SET_WEIGHT', weightKg: 75, at: 5 }, tap(6), tap(7)]).state
    expect(s2.cursor).toMatchObject({ setId: 'b3', pendingWeight: 75 })
  })

  it('logs the measured hold for duration exercises', () => {
    const plan = makePlan([se('plank', 'plank', 60)], [set('p1', 'plank', 0), set('p2', 'plank', 1)], { p1: { durationSec: 45 } })
    const r = run(plan, initFocusState(plan, T0), [tap(T0), tap(T0 + 52_400)])
    expect(r.effects[0]).toEqual({ type: 'logSet', setId: 'p1', values: { weightKg: null, reps: null, durationSec: 52 }, completedAt: T0 + 52_400, startedAt: T0 })
  })
})

describe('undo', () => {
  it('reverts the last transition, including the logged set and the rest timer', () => {
    const plan = basic()
    const working = run(plan, initFocusState(plan, T0), [tap(T0 + 1000)]).state
    const resting = focusReducer(plan, working, tap(T0 + 30_000)).state
    const u = focusReducer(plan, resting, { type: 'UNDO', at: T0 + 31_000 })
    expect(u.effects).toEqual([{ type: 'restoreSet', setId: 'b1', values: { weightKg: null, reps: null, durationSec: null } }, { type: 'stopRest' }])
    expect(u.state.cursor).toEqual(working.cursor) // set timer keeps its original start
    expect(u.state.status).toEqual({})
    expect(u.state.rev).toBe(resting.rev + 1)
    // undo of the start → ready again; nothing left to undo after that
    const u2 = focusReducer(plan, u.state, { type: 'UNDO', at: T0 + 32_000 })
    expect(u2.state.cursor.phase).toBe('ready')
    expect(focusReducer(plan, u2.state, { type: 'UNDO', at: T0 + 33_000 }).state).toBe(u2.state)
  })

  it('undo after the log has landed restores the pre-log draft, not the logged / corrected values', () => {
    const exercises = [se('bench', 'bench', 120)]
    const ghosts = { b1: { weightKg: 80, reps: 8 }, b2: { weightKg: 80, reps: 8 } }
    const plan = makePlan(exercises, [set('b1', 'bench', 0), set('b2', 'bench', 1)], ghosts)
    const resting = run(plan, initFocusState(plan, T0), [tap(T0), tap(T0 + 10_000), { type: 'SET_REPS', reps: 6, at: T0 + 12_000 }]).state
    // The log and the correction land: the rebuilt plan's b1 holds 80 × 6.
    const landed = makePlan(exercises, [set('b1', 'bench', 0, 'normal', { weightKg: 80, reps: 6, done: true, completedAt: T0 + 10_000 }), set('b2', 'bench', 1)], ghosts)
    expect(landed.exercises[0].sets[0].draft).toEqual({ weightKg: 80, reps: 6, durationSec: null })
    const u = focusReducer(landed, reconcile(landed, resting, T0 + 13_000), { type: 'UNDO', at: T0 + 14_000 })
    expect(u.effects[0]).toEqual({ type: 'restoreSet', setId: 'b1', values: { weightKg: null, reps: null, durationSec: null } })
    // A value typed before the log (classic view) comes back as typed.
    const typed = makePlan(exercises, [set('b1', 'bench', 0, 'normal', { weightKg: 85 }), set('b2', 'bench', 1)], ghosts)
    const r = run(typed, initFocusState(typed, T0), [tap(T0), tap(T0 + 10_000), { type: 'UNDO', at: T0 + 11_000 }])
    expect(r.effects.find((e) => e.type === 'restoreSet')).toEqual({ type: 'restoreSet', setId: 'b1', values: { weightKg: 85, reps: null, durationSec: null } })
  })

  it('undoing a start from rest resumes the countdown that is left, or none in overtime', () => {
    const plan = basic()
    const resting = run(plan, initFocusState(plan, T0), [tap(T0), tap(T0 + 10_000)]).state // rest ends T0+130s
    const early = run(plan, resting, [tap(T0 + 20_000), { type: 'UNDO', at: T0 + 25_000 }])
    expect(early.effects.at(-1)).toEqual({ type: 'startRest', seconds: 105, endsAt: T0 + 130_000, setId: 'b2' })
    expect(early.state.cursor).toMatchObject({ phase: 'rest', setId: 'b2', restEndsAt: T0 + 130_000 })
    const late = run(plan, resting, [tap(T0 + 200_000), { type: 'UNDO', at: T0 + 201_000 }])
    expect(late.effects.at(-1)).toEqual({ type: 'stopRest' })
    expect(late.state.cursor.phase).toBe('rest')
  })
})

describe('skip, jump, finish, rest controls', () => {
  it('SKIP_SET while working goes to ready on the next set without logging', () => {
    const plan = basic()
    const r = run(plan, initFocusState(plan, T0), [tap(1), { type: 'SKIP_SET', at: 2 }])
    expect(r.effects).toEqual([])
    expect(r.state.cursor).toMatchObject({ phase: 'ready', setId: 'b2' })
    expect(r.state.status).toEqual({ b1: 'skipped' })
    expect(progress(plan, r.state)).toMatchObject({ setsDone: 0, setsTotal: 4 })
  })

  it('SKIP_SET during rest skips the upcoming set and keeps the rest running', () => {
    const plan = basic()
    const resting = run(plan, initFocusState(plan, T0), [tap(1), tap(2)]).state
    const r = focusReducer(plan, resting, { type: 'SKIP_SET', at: 3 })
    expect(r.effects).toEqual([])
    expect(r.state.cursor).toMatchObject({ phase: 'rest', setId: 'b3', restEndsAt: resting.cursor.restEndsAt, logged: { setId: 'b1' } })
  })

  it('SKIP_EXERCISE skips the rest of the exercise; finishing everything else ends in done', () => {
    const plan = basic()
    const r = run(plan, initFocusState(plan, T0), [tap(1), tap(2), { type: 'SKIP_EXERCISE', at: 3 }])
    expect(r.state.cursor).toMatchObject({ phase: 'rest', setId: 'f1', exerciseIndex: 1 })
    expect(r.state.status).toEqual({ b1: 'done', b2: 'skipped', b3: 'skipped' })
    const end = run(plan, r.state, [{ type: 'SKIP_EXERCISE', at: 4 }])
    expect(end.state.cursor.phase).toBe('done')
    expect(end.effects).toEqual([{ type: 'stopRest' }])
  })

  it('JUMP_TO moves to another exercise and the walk comes back to what was left', () => {
    const plan = basic()
    const r = run(plan, initFocusState(plan, T0), [{ type: 'JUMP_TO', exerciseIndex: 1, at: 1 }])
    expect(r.state.cursor).toMatchObject({ phase: 'ready', setId: 'f1', pendingWeight: 20 })
    const r2 = run(plan, r.state, [tap(2), tap(3), tap(4), tap(5)])
    // f1, f2 logged; the walk wraps back to the bench
    expect(r2.state.cursor).toMatchObject({ phase: 'rest', setId: 'b1', exerciseIndex: 0, restSec: 60 })
    expect(focusReducer(plan, r2.state, { type: 'JUMP_TO', exerciseIndex: 1, at: 6 }).state).toBe(r2.state) // nothing open there
  })

  it('ADJUST_REST / END_REST move the countdown', () => {
    const plan = basic()
    const resting = run(plan, initFocusState(plan, T0), [tap(T0), tap(T0)]).state // ends T0+120s
    const plus = focusReducer(plan, resting, { type: 'ADJUST_REST', deltaSec: 30, at: T0 + 10_000 })
    expect(plus.effects).toEqual([{ type: 'startRest', seconds: 140, endsAt: T0 + 150_000, setId: 'b2' }])
    // +30 in overtime counts from now
    const over = focusReducer(plan, resting, { type: 'ADJUST_REST', deltaSec: 30, at: T0 + 200_000 })
    expect(over.state.cursor.restEndsAt).toBe(T0 + 230_000)
    const end = focusReducer(plan, resting, { type: 'END_REST', at: T0 + 50_000 })
    expect(end.effects).toEqual([{ type: 'stopRest' }])
    expect(end.state.cursor).toMatchObject({ phase: 'rest', restEndsAt: T0 + 50_000 })
    expect(restTimerAt(end.state, T0 + 50_000)).toBeNull()
    expect(focusReducer(plan, end.state, { type: 'END_REST', at: T0 + 60_000 }).state).toBe(end.state)
  })

  it('FINISH stops the rest and asks the controller to finish the session', () => {
    const plan = basic()
    const resting = run(plan, initFocusState(plan, T0), [tap(1), tap(2)]).state
    const r = focusReducer(plan, resting, { type: 'FINISH', at: 3 })
    expect(r.effects).toEqual([{ type: 'stopRest' }, { type: 'finish' }])
    expect(r.state.cursor.phase).toBe('done')
    expect(r.state.history).toEqual([])
  })
})

describe('supersets and drop sets', () => {
  it('alternates partners with no rest inside a round and rests after it', () => {
    const plan = makePlan(
      [se('a', 'a', 90, 'g'), se('b', 'b', 75, 'g'), se('c', 'c', 60)],
      [set('a1', 'a', 0), set('a2', 'a', 1), set('b1', 'b', 0), set('b2', 'b', 1), set('c1', 'c', 0)],
    )
    const s = initFocusState(plan, T0)
    const r1 = run(plan, s, [tap(T0), tap(T0 + 1000)])
    expect(r1.state.cursor).toMatchObject({ phase: 'rest', setId: 'b1', restSec: 0, restEndsAt: T0 + 1000 })
    expect(r1.effects.some((e) => e.type === 'startRest')).toBe(false)
    const r2 = run(plan, r1.state, [tap(T0 + 2000), tap(T0 + 3000)])
    expect(r2.state.cursor).toMatchObject({ setId: 'a2', restSec: 75 })
    const r3 = run(plan, r2.state, [tap(1), tap(2), tap(3), tap(4)])
    expect(r3.state.cursor).toMatchObject({ setId: 'c1', restSec: 75 })
  })

  it('goes straight into a drop set', () => {
    const plan = makePlan([se('a', 'a', 90)], [set('a1', 'a', 0), set('d1', 'a', 1, 'drop'), set('a2', 'a', 2)])
    const r = run(plan, initFocusState(plan, T0), [tap(1), tap(2)])
    expect(r.state.cursor).toMatchObject({ setId: 'd1', restSec: 0 })
    const r2 = run(plan, r.state, [tap(3), tap(4)])
    expect(r2.state.cursor).toMatchObject({ setId: 'a2', restSec: 90 })
  })

  it('upcoming() previews what follows the cursor set', () => {
    const plan = basic()
    const working = run(plan, initFocusState(plan, T0), [tap(1)]).state
    expect(upcoming(plan, working)).toMatchObject({ set: { setId: 'b2' }, restSec: 120 })
  })
})

describe('native command replay', () => {
  const cmd = (c: NativeCommand['c'], seq: number, at: number, v?: number): NativeCommand => ({ c, seq, at, v, source: 'notification' })

  it('applies queued commands in seq order with their own times and collapses timer effects', () => {
    const plan = basic()
    const working = run(plan, initFocusState(plan, T0), [tap(T0)]).state
    const r = focusReducer(plan, working, {
      type: 'NATIVE',
      at: T0 + 200_000,
      commands: [cmd('start', 2, T0 + 150_000), cmd('finish', 1, T0 + 30_000), cmd('reps', 3, T0 + 160_000, 9)],
    })
    expect(r.effects).toEqual([
      { type: 'logSet', setId: 'b1', values: { weightKg: 80, reps: 8, durationSec: null }, completedAt: T0 + 30_000, startedAt: T0 },
      { type: 'stopRest' },
    ])
    expect(r.state.cursor).toMatchObject({ phase: 'working', setId: 'b2', phaseStartedAt: T0 + 150_000, pendingReps: 9 })
    expect(r.state.nativeSeq).toBe(3)
    // Re-draining the same queue changes nothing.
    expect(focusReducer(plan, r.state, { type: 'NATIVE', at: T0 + 201_000, commands: [cmd('finish', 1, 0), cmd('start', 2, 0), cmd('reps', 3, 0, 9)] }).state).toBe(r.state)
  })

  it('ignores phase-guarded commands that no longer apply, but still records their seq', () => {
    const plan = basic()
    const ready = initFocusState(plan, T0)
    const r = focusReducer(plan, ready, { type: 'NATIVE', at: T0 + 10, commands: [cmd('finish', 1, T0 + 5)] })
    expect(r.effects).toEqual([])
    expect(r.state.cursor).toEqual(ready.cursor)
    expect(r.state.nativeSeq).toBe(1)
  })

  it('leaves a running rest timer matching the final state', () => {
    const plan = basic()
    const working = run(plan, initFocusState(plan, T0), [tap(T0)]).state
    const r = focusReducer(plan, working, { type: 'NATIVE', at: T0 + 40_000, commands: [cmd('finish', 1, T0 + 30_000), cmd('adjustRest', 2, T0 + 35_000, 30)] })
    expect(r.effects).toEqual([
      { type: 'logSet', setId: 'b1', values: { weightKg: 80, reps: 8, durationSec: null }, completedAt: T0 + 30_000, startedAt: T0 },
      { type: 'startRest', seconds: 140, endsAt: T0 + 180_000, setId: 'b2' },
    ])
  })

  it('end finishes the workout', () => {
    const plan = basic()
    const r = focusReducer(plan, initFocusState(plan, T0), { type: 'NATIVE', at: T0, commands: [cmd('end', 1, T0)] })
    expect(r.effects).toEqual([{ type: 'finish' }])
  })
})

describe('reconcile', () => {
  it('returns the same state when nothing changed', () => {
    const plan = basic()
    const s = run(plan, initFocusState(plan, T0), [tap(1), tap(2)]).state
    expect(reconcile(plan, s, 3)).toBe(s)
  })

  it('follows sets ticked or unticked in the classic view', () => {
    const exercises = [se('bench', 'bench', 120), se('fly', 'fly', 60)]
    const rows = [set('b1', 'bench', 0), set('b2', 'bench', 1), set('f1', 'fly', 0)]
    const plan = makePlan(exercises, rows)
    const ready = initFocusState(plan, T0)
    // b1 ticked in the classic list → cursor moves on, still ready
    const plan2 = makePlan(exercises, [{ ...rows[0], done: true, completedAt: 5 }, rows[1], rows[2]])
    const s2 = reconcile(plan2, ready, T0 + 1)
    expect(s2.status).toEqual({ b1: 'done' })
    expect(s2.cursor).toMatchObject({ phase: 'ready', setId: 'b2' })
    // …and unticked again → open again (the cursor stays where it is)
    const s3 = reconcile(plan, s2, T0 + 2)
    expect(s3.status).toEqual({})
    expect(s3.cursor.setId).toBe('b2')
  })

  it('re-anchors on reorder, drops history when sets vanish, and leaves done when a set is added', () => {
    const a = [se('bench', 'bench', 120), se('fly', 'fly', 60)]
    const rows = [set('b1', 'bench', 0), set('f1', 'fly', 0)]
    const plan = makePlan(a, rows)
    const s = run(plan, initFocusState(plan, T0), [{ type: 'JUMP_TO', exerciseIndex: 1, at: 1 }]).state
    const reordered = makePlan([a[1], a[0]], rows)
    const r = reconcile(reordered, s, 2)
    expect(r.cursor).toMatchObject({ setId: 'f1', exerciseIndex: 0 })
    // b1 deleted: its history entry is unusable → history dropped
    const withHistory = run(plan, initFocusState(plan, T0), [tap(1), tap(2)]).state
    const gone = reconcile(makePlan(a, [rows[1]]), withHistory, 3)
    expect(gone.history).toEqual([])
    // all done, then a set is added → ready on it
    const done = run(plan, initFocusState(plan, T0), [tap(1), tap(2), tap(3), tap(4)]).state
    expect(done.cursor.phase).toBe('done')
    const more = makePlan(a, [{ ...rows[0], done: true }, { ...rows[1], done: true }, set('f2', 'fly', 1)])
    expect(reconcile(more, done, 5).cursor).toMatchObject({ phase: 'ready', setId: 'f2' })
  })

  it('keeps a set focus just logged even if the rebuilt plan does not show it yet', () => {
    const plan = basic()
    const resting = run(plan, initFocusState(plan, T0), [tap(1), tap(2)]).state
    const r = reconcile(plan, resting, 3) // plan still has b1 open (write in flight)
    expect(r).toBe(resting)
    expect(r.cursor.logged).toMatchObject({ setId: 'b1' })
  })

  it('takes the sets in flight from the caller when it knows them', () => {
    const plan = basic()
    const resting = run(plan, initFocusState(plan, T0), [tap(1), tap(2)]).state
    // The controller still has b1's write pending: kept, like the history-derived default.
    expect(reconcile(plan, resting, 3, { inFlight: new Set(['b1']) })).toBe(resting)
    // b1's write landed and the full log unticked it since: open again, although still undoable.
    const r = reconcile(plan, resting, 3, { inFlight: new Set() })
    expect(r.status.b1).toBeUndefined()
    expect(r.cursor).toMatchObject({ phase: 'rest', setId: 'b2', logged: null })
    expect(r.history.length).toBe(2)
  })

  it('a state from another session starts over', () => {
    const plan = basic()
    const other = { ...initFocusState(plan, T0), sessionId: 'x' }
    expect(reconcile(plan, other, 9).cursor).toMatchObject({ phase: 'ready', setId: 'b1' })
  })
})
