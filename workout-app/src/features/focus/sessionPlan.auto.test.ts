/**
 * Phase 4, stretch auto pace on the native contract (V3-CONTRACTS §14.1, §14.3): the step's side,
 * pace and cues, the snapshot's pause and +10 s, the watch keys `au` … `nd` as `WorkoutWatch.state()`
 * sends them, the 2b session keys, and the watch's pause / resume / hold / ae / as commands.
 */
import { describe, expect, it } from 'vitest'
import type { SessionExercise, WorkoutSet } from '@/core/types'
import { stepKey, watchCommandToNative } from '@/native/workoutSession'
import { buildPlan, focusReducer, initFocusState, type FocusEvent, type FocusState } from './machine'
import { liveView } from './liveView'
import { toSessionPlan, toSnapshot, toWatchState } from './sessionPlan'

const T0 = 7_000_000
const S = 1000
const slot = (id: string, more: Partial<SessionExercise> = {}): SessionExercise => ({
  id,
  exerciseId: id,
  repMin: 30,
  repMax: 30,
  restSec: 3,
  supersetGroup: null,
  pace: 'auto',
  holdSec: 30,
  transitionSec: 5,
  ...more,
})
const row = (id: string, seId: string, index: number, side?: 'left' | 'right'): WorkoutSet => ({
  id,
  sessionId: 's',
  sessionExerciseId: seId,
  exerciseId: seId,
  index,
  kind: 'normal',
  weightKg: null,
  reps: null,
  durationSec: 30,
  done: false,
  completedAt: 0,
  createdAt: 0,
  ...(side ? { side } : {}),
})
const NAMES: Record<string, { he: string; en: string; fr: string }> = { ham: { he: 'ירך אחורית', en: 'Hamstring', fr: 'Hamstring' }, pec: { he: 'חזה', en: 'Pec', fr: 'Pec' } }
const plan = buildPlan({
  session: { id: 's', startedAt: T0, title: 'Stretch', exercises: [slot('ham', { pnfCycles: 1 }), slot('pec')] },
  sets: [row('hR', 'ham', 0, 'right'), row('hL', 'ham', 1, 'left'), row('p1', 'pec', 0)],
  exercise: (id) => ({
    name: NAMES[id],
    logType: 'duration',
    perSide: id === 'ham',
    hold: id === 'ham' ? { defaultSec: 30, pnf: { pushSec: 5, cue: { he: 'לדחוף', en: 'Push', fr: 'Push' } } } : { defaultSec: 30 },
  }),
  ghosts: {},
})
const opts = { units: 'kg' as const, locale: 'he' as const, watchLanguage: 'en' as const, mediaControl: false, garmin: true, activityKind: 'stretch' as const, garminRecord: false }
const run = (s: FocusState, ...evs: FocusEvent[]) => evs.reduce((x, ev) => focusReducer(plan, x, ev).state, s)
const AUTO = (at: number, setId: string, edge: 'end' | 'start'): FocusEvent => ({ type: 'AUTO', at, setId, edge })
const watch = (s: FocusState, now: number) => toWatchState(toSessionPlan(plan, s, opts), toSnapshot(plan, s), now)

const prep = () => run(initFocusState(plan, T0), { type: 'PREPARE', at: T0 })
const holdR = () => run(prep(), AUTO(T0 + 5 * S, 'hR', 'start'))

describe('toSessionPlan / toSnapshot (stretch)', () => {
  it('steps carry side, pace and the PNF cue; restAfterSec is the side gap, then the next item’s get-ready', () => {
    const sp = toSessionPlan(plan, prep(), opts)
    expect(sp.activityKind).toBe('stretch')
    expect(sp.garminRecord).toBe(false)
    expect(sp.steps.map((x) => [x.setId, x.side, x.pace, x.cueAt, x.durationSec, x.restAfterSec])).toEqual([
      ['hR', 'right', 'auto', [5], 30, 3],
      ['hL', 'left', 'auto', [5], 30, 5],
      ['p1', undefined, 'auto', undefined, 30, 0],
    ])
    expect('side' in sp.steps[2]).toBe(false)
  })

  it('the snapshot sends the pause and the +10 s, only while they apply', () => {
    let s = run(holdR(), { type: 'SET_HOLD', setId: 'hR', holdSec: 40, at: T0 + 8 * S }, { type: 'PAUSE', at: T0 + 10 * S })
    expect(toSnapshot(plan, s)).toMatchObject({ phase: 'working', holdSec: 40, pausedAt: T0 + 10 * S })
    s = run(s, { type: 'RESUME', at: T0 + 20 * S })
    const snap = toSnapshot(plan, s)
    expect(snap).not.toHaveProperty('pausedAt')
    expect(snap.holdSec).toBe(40)
    s = run(s, AUTO(T0 + 60 * S, 'hR', 'end'))
    const rest = toSnapshot(plan, s)
    expect(rest).not.toHaveProperty('holdSec')
    expect(rest.logged?.durationSec).toBe(40)
  })

  it('a hold ended while paused reports the time up to the pause', () => {
    const s = run(holdR(), { type: 'PAUSE', at: T0 + 17 * S }, { type: 'LOG', at: T0 + 40 * S, setId: 'hR' })
    expect(toSnapshot(plan, s).logged?.durationSec).toBe(12)
  })

  it('a lifting plan has no stretch keys', () => {
    const lift = buildPlan({
      session: { id: 'l', startedAt: T0, title: 'A', exercises: [{ id: 'bench', exerciseId: 'bench', repMin: 8, repMax: 12, restSec: 90, supersetGroup: null }] },
      sets: [{ ...row('b1', 'bench', 0), durationSec: null }],
      exercise: () => ({ name: { he: 'לחיצה', en: 'Bench', fr: 'Bench' }, logType: 'weight_reps' }),
      ghosts: {},
    })
    const st = initFocusState(lift, T0)
    const step = toSessionPlan(lift, st, { ...opts, activityKind: undefined }).steps[0]
    for (const k of ['side', 'pace', 'cueAt']) expect(step).not.toHaveProperty(k)
    const snap = toSnapshot(lift, st)
    for (const k of ['pausedAt', 'holdSec', 'pace']) expect(snap).not.toHaveProperty(k)
    const w = toWatchState(toSessionPlan(lift, st, { ...opts, activityKind: undefined }), snap, T0)
    for (const k of ['au', 'lr', 'cu', 'pz', 'sw', 'nlr', 'nrs', 'nd', 'ak']) expect(w).not.toHaveProperty(k)
  })
})

describe('toWatchState (auto pace, V3-CONTRACTS §14.3)', () => {
  it('a hold: au, its side and cues, the target, the side switch after it and its countdown', () => {
    const w = watch(holdR(), T0 + 9 * S)
    expect(w).toMatchObject({ ph: 'working', au: 1, lr: 'r', cu: [5], k: 'time', d: 30, el: 4, nx: 'Hamstring · 30s', nlr: 'l', sw: 1, nrs: 3, sk: stepKey({ exerciseIndex: 0, setIndex: 0 }) })
    expect(w).not.toHaveProperty('pz')
    expect(w).toMatchObject({ sid: 's', ak: 'stretch' })
    expect(w).not.toHaveProperty('rec')
  })

  it('the last hold of an item: the next item, no side switch, its get-ready', () => {
    const s = run(holdR(), AUTO(T0 + 35 * S, 'hR', 'end'), AUTO(T0 + 38 * S, 'hL', 'start'))
    const w = watch(s, T0 + 40 * S)
    expect(w).toMatchObject({ lr: 'l', nx: 'Pec · 30s', nrs: 5 })
    expect(w).not.toHaveProperty('sw')
    expect(w).not.toHaveProperty('nlr')
  })

  it('the last hold: no nx / nrs (DONE follows)', () => {
    const s = run(holdR(), AUTO(T0 + 35 * S, 'hR', 'end'), AUTO(T0 + 38 * S, 'hL', 'start'), AUTO(T0 + 68 * S, 'hL', 'end'), AUTO(T0 + 73 * S, 'p1', 'start'))
    const w = watch(s, T0 + 80 * S)
    expect(w).toMatchObject({ au: 1, d: 30 })
    expect(w).not.toHaveProperty('nx')
    expect(w).not.toHaveProperty('nrs')
    expect(w).not.toHaveProperty('lr')
  })

  it('a countdown: sw between sides, the next hold’s target; paused, el / rl frozen at the pause', () => {
    const s = run(holdR(), AUTO(T0 + 35 * S, 'hR', 'end'))
    expect(watch(s, T0 + 36 * S)).toMatchObject({ ph: 'rest', au: 1, lr: 'l', sw: 1, nd: 30, rl: 2 })
    const paused = run(s, { type: 'PAUSE', at: T0 + 36 * S })
    const w = watch(paused, T0 + 90 * S)
    expect(w).toMatchObject({ pz: 1, rl: 2, el: 1 })
    // The live view agrees: still REST, paused, 2 s left.
    const lv = liveView(toSessionPlan(plan, paused, opts), toSnapshot(plan, paused), T0 + 90 * S)
    expect(lv).toMatchObject({ state: 'rest', paused: true, restLeftMs: 2 * S })
  })

  it('the get-ready before the first hold is not a side switch', () => {
    const w = watch(prep(), T0 + S)
    expect(w).toMatchObject({ ph: 'rest', au: 1, lr: 'r', nd: 30, rl: 4 })
    expect(w).not.toHaveProperty('sw')
  })

  it('rec when the plan records; hs 0 without the heart-rate stream', () => {
    const sp = { ...toSessionPlan(plan, prep(), opts), garminRecord: true, watchHeartRate: false }
    expect(toWatchState(sp, toSnapshot(plan, prep()), T0)).toMatchObject({ rec: 1, hs: 0 })
  })
})

describe('watchCommandToNative (auto pace)', () => {
  const sp = toSessionPlan(plan, prep(), opts)
  const cmd = (c: 'pause' | 'resume' | 'hold' | 'ae' | 'as', more: { v?: number; sk?: number; ph?: 'w' | 'r' } = {}) => watchCommandToNative({ t: 'cmd', p: 1, c, rv: 3, ...more }, sp)

  it('pause / resume; hold → setHold of the set sk names (absolute, ≥ 1 s); ae / as → the auto edges', () => {
    expect(cmd('pause')).toEqual({ c: 'pause' })
    expect(cmd('resume')).toEqual({ c: 'resume' })
    expect(cmd('hold', { v: 40.4, sk: 0 })).toEqual({ c: 'setHold', id: 'hR', v: 40 })
    expect(cmd('hold', { v: 0, sk: 0 })).toBeNull()
    expect(cmd('hold', { v: 40, sk: 999 })).toBeNull()
    expect(cmd('hold', { sk: 0 })).toBeNull()
    expect(cmd('hold', { v: 40, sk: 0, ph: 'r' })).toEqual({ c: 'setHold', id: 'hR', v: 40, ph: 'r' }) // the phase it was pressed in
    expect(cmd('hold', { v: 40, sk: 0, ph: 'x' as 'w' })).toEqual({ c: 'setHold', id: 'hR', v: 40 })
    expect(cmd('ae', { sk: 1 })).toEqual({ c: 'autoEnd', id: 'hL' })
    expect(cmd('as', { sk: 100 })).toEqual({ c: 'autoStart', id: 'p1' })
    expect(cmd('as', { v: 100 })).toEqual({ c: 'autoStart', id: 'p1' }) // the step key in v (§5.4's table)
    expect(cmd('ae', { sk: 7 })).toBeNull()
  })
})
