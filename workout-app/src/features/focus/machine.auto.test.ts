/**
 * Phase 4, auto pace (V3-SPEC §9.4, native rules V3-CONTRACTS §14.2): PAUSE / RESUME, the absolute
 * SET_HOLD, idempotent AUTO edges, PREPARE, quiet countdowns, `nextAfter` (get-ready before a new
 * item, the slot's gap between sides), undo that comes back paused, `autoDue` and the native
 * command mapping. The v2 / v3 strength behaviour stays covered by machine.test.ts and
 * machine.v3.test.ts; the last block pins that a lifting plan is untouched by every new event.
 */
import { describe, expect, it } from 'vitest'
import type { ExerciseDef, SessionExercise, WorkoutSet } from '@/core/types'
import {
  AUTO_PREP_SEC,
  HOLD_MAX_SEC,
  LOG_GUARD_MS,
  autoDue,
  buildPlan,
  cueOffsets,
  focusReducer,
  holdTarget,
  initFocusState,
  isAutoNow,
  isQuietRest,
  nativeToEvent,
  nextAfter,
  type FocusEffect,
  type FocusEvent,
  type FocusPlan,
  type FocusState,
  type NativeCommand,
} from './machine'

const T0 = 2_000_000_000
const S = 1000

type Slot = Partial<SessionExercise> & { id: string }
const slot = (s: Slot): SessionExercise => ({ exerciseId: s.id, repMin: 30, repMax: 30, restSec: 3, supersetGroup: null, ...s })
const row = (id: string, seId: string, index: number, side?: 'left' | 'right', durationSec = 30): WorkoutSet => ({
  id,
  sessionId: 's',
  sessionExerciseId: seId,
  exerciseId: seId,
  index,
  kind: 'normal',
  weightKg: null,
  reps: null,
  durationSec,
  done: false,
  completedAt: 0,
  createdAt: 0,
  ...(side ? { side } : {}),
})

const DEFS: Record<string, Pick<ExerciseDef, 'name' | 'logType'> & Partial<Pick<ExerciseDef, 'perSide' | 'hold'>>> = {
  calf: { name: { he: 'שוק', en: 'Calf', fr: 'Calf' }, logType: 'duration', perSide: true, hold: { defaultSec: 30 } },
  pec: { name: { he: 'חזה', en: 'Pec', fr: 'Pec' }, logType: 'duration', hold: { defaultSec: 30 } },
  ham: { name: { he: 'ירך אחורית', en: 'Hamstring', fr: 'Hamstring' }, logType: 'duration', perSide: true, hold: { defaultSec: 30, pnf: { pushSec: 5, cue: { he: 'לדחוף', en: 'Push', fr: 'Push' } } } },
  court: { name: { he: 'מגרש', en: 'Court', fr: 'Court' }, logType: 'duration', hold: { defaultSec: 90 } },
  bench: { name: { he: 'לחיצה', en: 'Bench', fr: 'Bench' }, logType: 'weight_reps' },
}
const lookup = (id: string) => DEFS[id] ?? { name: { he: id, en: id, fr: id }, logType: 'weight_reps' as const }

/**
 * A guided routine: calf per side (R, L; 30 s, 3 s between sides, 5 s get-ready), pec (one 30 s
 * hold, 5 s get-ready), hamstring PNF (R, L; 30 s with a push at 5 s).
 */
const plan: FocusPlan = buildPlan({
  session: {
    id: 's',
    startedAt: T0,
    title: 'Cool-down',
    exercises: [
      slot({ id: 'calf', pace: 'auto', holdSec: 30, transitionSec: 5 }),
      slot({ id: 'pec', pace: 'auto', holdSec: 30, transitionSec: 5 }),
      slot({ id: 'ham', pace: 'auto', holdSec: 30, transitionSec: 5, pnfCycles: 1 }),
    ],
  },
  sets: [row('cR', 'calf', 0, 'right'), row('cL', 'calf', 1, 'left'), row('p1', 'pec', 0), row('hR', 'ham', 0, 'right'), row('hL', 'ham', 1, 'left')],
  exercise: lookup,
  ghosts: {},
})

const run = (s: FocusState, ...events: FocusEvent[]) => {
  const effects: FocusEffect[] = []
  for (const ev of events) {
    const r = focusReducer(plan, s, ev)
    s = r.state
    effects.push(...r.effects)
  }
  return { state: s, effects }
}
const logSets = (effects: FocusEffect[]) => effects.filter((e): e is Extract<FocusEffect, { type: 'logSet' }> => e.type === 'logSet')
const AUTO = (at: number, setId: string, edge: 'end' | 'start'): FocusEvent => ({ type: 'AUTO', at, setId, edge })

/** PREPARE at T0: the 5 s get-ready before cR. */
const prepared = () => run(initFocusState(plan, T0), { type: 'PREPARE', at: T0 })
/** The hold of cR started by its countdown at T0 + 5 s. */
const holdingCR = () => run(prepared().state, AUTO(T0 + 5 * S, 'cR', 'start'))

describe('buildPlan (stretch)', () => {
  it('carries pace, get-ready, per side, PNF cycles, side and cue offsets only where present', () => {
    const [calf, pec, ham] = plan.exercises
    expect(calf).toMatchObject({ pace: 'auto', transitionSec: 5, perSide: true, restSec: 3 })
    expect(calf.pnfCycles).toBeUndefined()
    expect(calf.sets.map((s) => s.side)).toEqual(['right', 'left'])
    expect(calf.sets[0].cueAt).toBeUndefined()
    expect(pec.perSide).toBeUndefined()
    expect('side' in pec.sets[0]).toBe(false)
    expect(ham).toMatchObject({ pnfCycles: 1 })
    expect(ham.sets[0].cueAt).toEqual([5])
  })

  it('cue offsets: PNF push → relax, a drill’s segment cues, none for a plain hold', () => {
    expect(cueOffsets('ham', DEFS.ham, 1, 30)).toEqual([5])
    expect(cueOffsets('ham', DEFS.ham, 0, 30)).toBeNull()
    expect(cueOffsets('raise-court', DEFS.court, 0, 90)).toEqual([30, 60])
    expect(cueOffsets('raise-court', DEFS.court, 0, 30)).toBeNull()
    expect(cueOffsets('pec', DEFS.pec, 0, 30)).toBeNull()
  })

  it('a lifting plan has none of the stretch keys (the v2 plan, key for key)', () => {
    const lift = buildPlan({
      session: { id: 'l', startedAt: T0, title: 'A', exercises: [slot({ id: 'bench', restSec: 120 })] },
      sets: [{ ...row('b1', 'bench', 0), durationSec: null }],
      exercise: lookup,
      ghosts: {},
    })
    expect(Object.keys(lift.exercises[0]).sort()).toEqual(['exerciseId', 'logType', 'name', 'perHand', 'repMax', 'repMin', 'restSec', 'sessionExerciseId', 'sets', 'supersetGroup'])
    expect(Object.keys(lift.exercises[0].sets[0]).sort()).toEqual(['done', 'draft', 'exerciseIndex', 'kind', 'number', 'of', 'setId', 'setIndex', 'target'])
  })
})

describe('PREPARE and the quiet countdown', () => {
  it('ready → the item’s get-ready countdown, quiet, no undo entry', () => {
    const { state, effects } = prepared()
    expect(state.cursor).toMatchObject({ phase: 'rest', setId: 'cR', restEndsAt: T0 + 5 * S, restSec: 5, logged: null })
    expect(effects).toEqual([{ type: 'startRest', seconds: 5, endsAt: T0 + 5 * S, setId: 'cR', quiet: true }])
    expect(state.history).toEqual([])
    expect(isQuietRest(plan, state)).toBe(true)
  })

  it('does nothing outside ready, or on a manual / lifting set', () => {
    const s = prepared().state
    expect(focusReducer(plan, s, { type: 'PREPARE', at: T0 + S }).state).toBe(s)
    const manual = buildPlan({ ...planSource(), session: { ...planSource().session, exercises: [slot({ id: 'pec', holdSec: 30 })] } })
    const r = initFocusState(manual, T0)
    expect(focusReducer(manual, r, { type: 'PREPARE', at: T0 }).state).toBe(r)
  })

  it('falls back to AUTO_PREP_SEC when the item names no get-ready', () => {
    const p = buildPlan({ ...planSource(), session: { ...planSource().session, exercises: [slot({ id: 'pec', pace: 'auto', holdSec: 30 })] } })
    const { state } = focusReducer(p, initFocusState(p, T0), { type: 'PREPARE', at: T0 })
    expect(state.cursor.restEndsAt).toBe(T0 + AUTO_PREP_SEC * S)
  })

  it('the countdown reaching 0 starts the hold without stopping a rest timer', () => {
    const { state, effects } = holdingCR()
    expect(state.cursor).toMatchObject({ phase: 'working', setId: 'cR', phaseStartedAt: T0 + 5 * S })
    expect(effects.filter((e) => e.type === 'stopRest')).toEqual([])
  })
})

function planSource() {
  return {
    session: { id: 's', startedAt: T0, title: 'x', exercises: [slot({ id: 'pec', pace: 'auto' as const, holdSec: 30 })] },
    sets: [row('p1', 'pec', 0)],
    exercise: lookup,
    ghosts: {},
  }
}

describe('AUTO edges', () => {
  it("'end' logs the hold at exactly its target, then the gap between sides (quiet)", () => {
    const { state, effects } = run(holdingCR().state, AUTO(T0 + 35 * S + 400, 'cR', 'end'))
    expect(logSets(effects)).toEqual([{ type: 'logSet', setId: 'cR', values: { weightKg: null, reps: null, durationSec: 30 }, completedAt: T0 + 35 * S, startedAt: T0 + 5 * S }])
    expect(effects.find((e) => e.type === 'startRest')).toEqual({ type: 'startRest', seconds: 3, endsAt: T0 + 38 * S, setId: 'cL', quiet: true })
    expect(state.cursor).toMatchObject({ phase: 'rest', setId: 'cL', restSec: 3, logged: { setId: 'cR' } })
  })

  it('the countdown before a NEW item is that item’s get-ready, not the slot’s gap', () => {
    let s = run(holdingCR().state, AUTO(T0 + 35 * S, 'cR', 'end'), AUTO(T0 + 38 * S, 'cL', 'start')).state
    const r = run(s, AUTO(T0 + 68 * S, 'cL', 'end'))
    s = r.state
    expect(s.cursor).toMatchObject({ phase: 'rest', setId: 'p1', restSec: 5, restEndsAt: T0 + 73 * S })
    expect(nextAfter(plan, { ...s.status }, { exerciseIndex: 0, setIndex: 0 })?.restSec).toBe(5)
  })

  it('is idempotent: a stale set, the wrong phase, a repeat or a paused cursor do nothing', () => {
    const h = holdingCR().state
    expect(focusReducer(plan, h, AUTO(T0 + 35 * S, 'cL', 'end')).state).toBe(h)
    expect(focusReducer(plan, h, AUTO(T0 + 35 * S, 'cR', 'start')).state).toBe(h)
    const once = run(h, AUTO(T0 + 35 * S, 'cR', 'end')).state
    expect(focusReducer(plan, once, AUTO(T0 + 35 * S + 50, 'cR', 'end')).state).toBe(once)
    const paused = run(h, { type: 'PAUSE', at: T0 + 10 * S }).state
    expect(focusReducer(plan, paused, AUTO(T0 + 35 * S, 'cR', 'end')).state).toBe(paused)
  })

  it("'start' clamps to the countdown’s end (a late timeout starts the hold on time)", () => {
    const { state } = run(prepared().state, AUTO(T0 + 9 * S, 'cR', 'start'))
    expect(state.cursor.phaseStartedAt).toBe(T0 + 5 * S)
  })

  it('a whole routine runs by itself, logging every hold and ending in done', () => {
    let s = prepared().state
    const logged: string[] = []
    for (let i = 0; i < 20 && s.cursor.phase !== 'done'; i++) {
      const due = autoDue(plan, s)
      expect(due).not.toBeNull()
      const r = focusReducer(plan, s, AUTO(due!.at, due!.setId, due!.edge))
      logged.push(...logSets(r.effects).map((e) => `${e.setId}:${e.values.durationSec}`))
      expect(r.effects.some((e) => e.type === 'stopRest' || (e.type === 'startRest' && !e.quiet))).toBe(false)
      s = r.state
    }
    expect(s.cursor.phase).toBe('done')
    expect(logged).toEqual(['cR:30', 'cL:30', 'p1:30', 'hR:30', 'hL:30'])
  })
})

describe('PAUSE / RESUME', () => {
  it('a paused hold freezes; RESUME moves its start by the pause, so it logs its target net of pauses', () => {
    const h = holdingCR().state
    const paused = run(h, { type: 'PAUSE', at: T0 + 15 * S })
    expect(paused.state.cursor.pausedAt).toBe(T0 + 15 * S)
    expect(paused.effects).toEqual([])
    expect(paused.state.history).toBe(h.history)
    expect(autoDue(plan, paused.state)).toBeNull()
    expect(focusReducer(plan, paused.state, { type: 'PAUSE', at: T0 + 16 * S }).state).toBe(paused.state)

    const resumed = run(paused.state, { type: 'RESUME', at: T0 + 45 * S }).state
    expect(resumed.cursor.pausedAt).toBeUndefined()
    expect(resumed.cursor.phaseStartedAt).toBe(T0 + 35 * S)
    expect(autoDue(plan, resumed)).toEqual({ at: T0 + 65 * S, edge: 'end', setId: 'cR' })
    const ended = run(resumed, AUTO(T0 + 65 * S, 'cR', 'end'))
    expect(logSets(ended.effects)[0].values.durationSec).toBe(30)
  })

  it('a paused countdown moves its end by the pause', () => {
    const s = run(prepared().state, { type: 'PAUSE', at: T0 + 2 * S }, { type: 'RESUME', at: T0 + 12 * S }).state
    expect(s.cursor).toMatchObject({ phase: 'rest', phaseStartedAt: T0 + 10 * S, restEndsAt: T0 + 15 * S })
    expect(autoDue(plan, s)).toEqual({ at: T0 + 15 * S, edge: 'start', setId: 'cR' })
  })

  it('a hold ended while paused counts up to the pause; the transition clears the pause', () => {
    const s = run(holdingCR().state, { type: 'PAUSE', at: T0 + 17 * S }).state
    const r = run(s, { type: 'LOG', at: T0 + 40 * S, setId: 'cR' })
    expect(logSets(r.effects)[0].values.durationSec).toBe(12)
    expect(r.state.cursor.pausedAt).toBeUndefined()
  })

  it('RESUME without a pause, and PAUSE in ready or on a lifting set, do nothing', () => {
    const h = holdingCR().state
    expect(focusReducer(plan, h, { type: 'RESUME', at: T0 + 9 * S }).state).toBe(h)
    const r = initFocusState(plan, T0)
    expect(focusReducer(plan, r, { type: 'PAUSE', at: T0 }).state).toBe(r)
  })
})

describe('SET_HOLD (absolute)', () => {
  it('+10 s twice = +20 s; an equal value is a no-op; another set is a no-op', () => {
    const h = holdingCR().state
    const once = run(h, { type: 'SET_HOLD', setId: 'cR', holdSec: 40, at: T0 + 10 * S })
    expect(once.state.cursor.holdSec).toBe(40)
    expect(once.effects).toEqual([])
    expect(once.state.history).toBe(h.history)
    const twice = run(once.state, { type: 'SET_HOLD', setId: 'cR', holdSec: 50, at: T0 + 11 * S }).state
    expect(holdTarget(plan.exercises[0].sets[0], twice.cursor)).toBe(50)
    expect(focusReducer(plan, twice, { type: 'SET_HOLD', setId: 'cR', holdSec: 50, at: T0 + 12 * S }).state).toBe(twice)
    expect(focusReducer(plan, twice, { type: 'SET_HOLD', setId: 'cL', holdSec: 60, at: T0 + 12 * S }).state).toBe(twice)
    expect(focusReducer(plan, h, { type: 'SET_HOLD', setId: 'cR', holdSec: 30, at: T0 + 12 * S }).state).toBe(h)
    expect(autoDue(plan, twice)).toEqual({ at: T0 + 55 * S, edge: 'end', setId: 'cR' })
    const ended = run(twice, AUTO(T0 + 55 * S, 'cR', 'end'))
    expect(logSets(ended.effects)[0].values.durationSec).toBe(50)
    expect(ended.state.cursor.holdSec).toBeUndefined()
  })

  it('clamps to 1 s … 1 h', () => {
    const h = holdingCR().state
    expect(run(h, { type: 'SET_HOLD', setId: 'cR', holdSec: 99_999, at: T0 + 6 * S }).state.cursor.holdSec).toBe(HOLD_MAX_SEC)
    expect(run(h, { type: 'SET_HOLD', setId: 'cR', holdSec: -4, at: T0 + 6 * S }).state.cursor.holdSec).toBe(1)
  })

  it('the watch’s phase key: a countdown’s +10 s that arrives after the hold started changes nothing (and the other way round)', () => {
    const h = holdingCR().state // the countdown before cR (5 s) ran out and cR's hold started
    const cmd = (c: NativeCommand['c'], more: Partial<NativeCommand> = {}): NativeCommand => ({ c, at: T0, seq: 1, source: 'watch', ...more })
    expect(focusReducer(plan, h, { type: 'SET_HOLD', setId: 'cR', holdSec: 15, at: T0 + 6 * S, phase: 'rest' }).state).toBe(h)
    expect(run(h, { type: 'SET_HOLD', setId: 'cR', holdSec: 40, at: T0 + 6 * S, phase: 'working' }).state.cursor.holdSec).toBe(40)
    const p = prepared().state
    expect(focusReducer(plan, p, { type: 'SET_HOLD', setId: 'cR', holdSec: 40, at: T0 + 2 * S, phase: 'working' }).state).toBe(p)
    // the queued native command carries it as ph (V3-CONTRACTS §14.2); without ph, today's rule
    const replay = (ph?: 'w' | 'r') =>
      focusReducer(plan, h, { type: 'NATIVE', at: T0 + 7 * S, commands: [cmd('setHold', { id: 'cR', v: 40, at: T0 + 6 * S, ...(ph ? { ph } : {}) })] }).state.cursor.holdSec
    expect(replay('r')).toBeUndefined()
    expect(replay('w')).toBe(40)
    expect(replay()).toBe(40)
    expect(nativeToEvent(cmd('setHold', { v: 40, id: 'cR', ph: 'r' }), 'working')).toEqual({ type: 'SET_HOLD', setId: 'cR', holdSec: 40, at: T0, phase: 'rest' })
  })

  it('in a countdown it sets the countdown’s length from its start', () => {
    const s = run(prepared().state, { type: 'SET_HOLD', setId: 'cR', holdSec: 15, at: T0 + 2 * S }).state
    expect(s.cursor).toMatchObject({ phase: 'rest', restSec: 15, restEndsAt: T0 + 15 * S })
    expect(autoDue(plan, s)?.at).toBe(T0 + 15 * S)
  })
})

describe('undo, skip, end in auto pace', () => {
  it('undo of an auto-logged hold comes back paused at that moment (nothing fires at once)', () => {
    const ended = run(holdingCR().state, AUTO(T0 + 35 * S, 'cR', 'end')).state
    const r = run(ended, { type: 'UNDO', at: T0 + 37 * S })
    expect(r.state.cursor).toMatchObject({ phase: 'working', setId: 'cR', pausedAt: T0 + 35 * S, phaseStartedAt: T0 + 5 * S })
    expect(r.effects).toEqual([{ type: 'restoreSet', setId: 'cR', values: { weightKg: null, reps: null, durationSec: 30 } }])
    expect(autoDue(plan, r.state)).toBeNull()
    const back = run(r.state, { type: 'RESUME', at: T0 + 40 * S }).state
    expect(autoDue(plan, back)?.at).toBe(T0 + 40 * S)
  })

  it('skip from the app or the card ends an auto hold after 2 s: auto pace keeps LOG_GUARD_MS, not the 3 s set guard (3.0.1)', () => {
    const h = holdingCR().state
    for (const source of ['app', 'notification'] as const) {
      expect(focusReducer(plan, h, { type: 'LOG', at: T0 + 5 * S + LOG_GUARD_MS - 1, setId: 'cR', source }).state).toBe(h)
      const r = run(h, { type: 'LOG', at: T0 + 5 * S + LOG_GUARD_MS, setId: 'cR', source })
      expect(logSets(r.effects)).toEqual([expect.objectContaining({ setId: 'cR', values: { weightKg: null, reps: null, durationSec: 2 } })])
      expect(r.state.cursor).toMatchObject({ phase: 'rest', setId: 'cL' })
    }
  })

  it('skipping the upcoming item in a countdown keeps it quiet and drops the pause', () => {
    const s = run(prepared().state, { type: 'PAUSE', at: T0 + S }, { type: 'SKIP_EXERCISE', at: T0 + 2 * S })
    expect(s.state.cursor).toMatchObject({ phase: 'rest', setId: 'p1' })
    expect(s.state.cursor.pausedAt).toBeUndefined()
    expect(s.effects).toEqual([])
  })

  it('FINISH from a countdown emits no stopRest', () => {
    const r = run(prepared().state, { type: 'FINISH', at: T0 + S })
    expect(r.effects).toEqual([{ type: 'finish' }])
  })

  it('ADJUST_REST / END_REST on a countdown never touch the rest timer', () => {
    const s = prepared().state
    const plus = run(s, { type: 'ADJUST_REST', deltaSec: 10, at: T0 + S })
    expect(plus.effects).toEqual([])
    expect(plus.state.cursor.restEndsAt).toBe(T0 + 15 * S)
    expect(run(s, { type: 'END_REST', at: T0 + S }).effects).toEqual([])
  })
})

describe('autoDue', () => {
  it('null in ready, done, paused or on a manual / lifting set', () => {
    expect(autoDue(plan, initFocusState(plan, T0))).toBeNull()
    expect(autoDue(plan, run(prepared().state, { type: 'FINISH', at: T0 }).state)).toBeNull()
    expect(isAutoNow(plan, initFocusState(plan, T0))).toBe(true)
  })

  it('a countdown: its end; a hold: start + target', () => {
    expect(autoDue(plan, prepared().state)).toEqual({ at: T0 + 5 * S, edge: 'start', setId: 'cR' })
    expect(autoDue(plan, holdingCR().state)).toEqual({ at: T0 + 35 * S, edge: 'end', setId: 'cR' })
  })
})

describe('native commands', () => {
  const cmd = (c: NativeCommand['c'], more: Partial<NativeCommand> = {}): NativeCommand => ({ c, at: T0, seq: 1, source: 'watch', ...more })

  it('maps pause / resume / setHold / autoEnd / autoStart; drops ones without their set or value', () => {
    expect(nativeToEvent(cmd('pause'), 'working')).toEqual({ type: 'PAUSE', at: T0 })
    expect(nativeToEvent(cmd('resume'), 'rest')).toEqual({ type: 'RESUME', at: T0 })
    expect(nativeToEvent(cmd('setHold', { v: 40, id: 'cR' }), 'working')).toEqual({ type: 'SET_HOLD', setId: 'cR', holdSec: 40, at: T0 })
    expect(nativeToEvent(cmd('setHold', { v: 40 }), 'working')).toBeNull()
    expect(nativeToEvent(cmd('setHold', { id: 'cR' }), 'working')).toBeNull()
    expect(nativeToEvent(cmd('autoEnd', { id: 'cR' }), 'working')).toEqual({ type: 'AUTO', at: T0, setId: 'cR', edge: 'end' })
    expect(nativeToEvent(cmd('autoStart', { id: 'cR' }), 'rest')).toEqual({ type: 'AUTO', at: T0, setId: 'cR', edge: 'start' })
    expect(nativeToEvent(cmd('autoEnd'), 'working')).toBeNull()
  })

  it('a replay of the watch’s edges is deduped by set id and leaves no rest timer', () => {
    const s = prepared().state
    const r = focusReducer(plan, s, {
      type: 'NATIVE',
      at: T0 + 40 * S,
      commands: [
        cmd('autoStart', { id: 'cR', at: T0 + 5 * S, seq: 1 }),
        cmd('autoStart', { id: 'cR', at: T0 + 5 * S + 20, seq: 2 }),
        cmd('autoEnd', { id: 'cR', at: T0 + 35 * S, seq: 3 }),
        cmd('autoEnd', { id: 'cR', at: T0 + 35 * S + 30, seq: 4 }),
      ],
    })
    expect(logSets(r.effects)).toHaveLength(1)
    expect(r.effects.filter((e) => e.type === 'startRest' || e.type === 'stopRest')).toEqual([])
    expect(r.state.cursor).toMatchObject({ phase: 'rest', setId: 'cL' })
    expect(r.state.nativeSeq).toBe(4)
  })
})

describe('a lifting plan is untouched by the new events', () => {
  const lift = buildPlan({
    session: { id: 'l', startedAt: T0, title: 'A', exercises: [slot({ id: 'bench', restSec: 120 }), slot({ id: 'pec', restSec: 60, holdSec: undefined })] },
    sets: [{ ...row('b1', 'bench', 0), durationSec: null }, { ...row('b2', 'bench', 1), durationSec: null }, row('h1', 'pec', 0)],
    exercise: lookup,
    ghosts: { b1: { weightKg: 80, reps: 8, durationSec: null }, b2: { weightKg: 80, reps: 8, durationSec: null } },
  })

  it('PAUSE, RESUME, SET_HOLD, AUTO and PREPARE are no-ops; rests stay loud; autoDue is null', () => {
    const r0 = initFocusState(lift, T0)
    for (const ev of [{ type: 'PAUSE', at: T0 }, { type: 'RESUME', at: T0 }, { type: 'PREPARE', at: T0 }, { type: 'SET_HOLD', setId: 'b1', holdSec: 40, at: T0 }, AUTO(T0, 'b1', 'start')] as FocusEvent[])
      expect(focusReducer(lift, r0, ev).state).toBe(r0)
    const rest = focusReducer(lift, r0, { type: 'LOG', at: T0 + 30 * S, setId: 'b1' })
    expect(rest.effects.find((e) => e.type === 'startRest')).toEqual({ type: 'startRest', seconds: 120, endsAt: T0 + 150 * S, setId: 'b2' })
    expect(isQuietRest(lift, rest.state)).toBe(false)
    expect(autoDue(lift, rest.state)).toBeNull()
    for (const ev of [{ type: 'PAUSE', at: T0 + 31 * S }, AUTO(T0 + 150 * S, 'b2', 'start'), { type: 'SET_HOLD', setId: 'b2', holdSec: 90, at: T0 + 31 * S }] as FocusEvent[])
      expect(focusReducer(lift, rest.state, ev).state).toBe(rest.state)
    // A manual hold (no pace) still logs the measured time and stops the rest timer.
    const started = focusReducer(lift, rest.state, { type: 'TAP', at: T0 + 100 * S })
    expect(started.effects).toEqual([{ type: 'stopRest' }])
  })
})
