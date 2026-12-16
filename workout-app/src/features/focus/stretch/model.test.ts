/**
 * The guided screen's model (V3-SPEC §10.4 rows 35–37): which screen a state is (get-ready, hold,
 * switch, another round), the countdown and its drain, what comes next, the PNF phase, the frozen
 * clock while paused, and the cue each transition plays (§9.5).
 */
import { describe, expect, it } from 'vitest'
import type { ExerciseDef, SessionExercise, WorkoutSet } from '@/core/types'
import { buildPlan, focusReducer, initFocusState, type FocusEvent, type FocusPlan, type FocusState } from '../machine'
import { stretchScreen, transitionCue } from './model'

const T0 = 2_000_000_000
const S = 1000

const slot = (s: Partial<SessionExercise> & { id: string }): SessionExercise => ({ exerciseId: s.id, repMin: 30, repMax: 30, restSec: 3, supersetGroup: null, ...s })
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
const DEFS: Record<string, Pick<ExerciseDef, 'name' | 'logType'> & Partial<Pick<ExerciseDef, 'perSide' | 'hold'>>> = {
  calf: { name: { he: 'שוק', en: 'Calf', fr: 'Calf' }, logType: 'duration', perSide: true, hold: { defaultSec: 30 } },
  pec: { name: { he: 'חזה', en: 'Pec', fr: 'Pec' }, logType: 'duration', hold: { defaultSec: 30 } },
  ham: { name: { he: 'ירך אחורית', en: 'Hamstring', fr: 'Hamstring' }, logType: 'duration', perSide: true, hold: { defaultSec: 30, pnf: { pushSec: 5, cue: { he: 'לדחוף', en: 'Push', fr: 'Push' } } } },
}

/** calf R, L (3 s between sides) · pec twice (3 s between rounds) · hamstring PNF R, L. Get-ready 5 s. */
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
  sets: [row('cR', 'calf', 0, 'right'), row('cL', 'calf', 1, 'left'), row('p1', 'pec', 0), row('p2', 'pec', 1), row('hR', 'ham', 0, 'right'), row('hL', 'ham', 1, 'left')],
  exercise: (id) => DEFS[id],
  ghosts: {},
})

const step = (s: FocusState, ev: FocusEvent) => focusReducer(plan, s, ev).state
const AUTO = (at: number, setId: string, edge: 'end' | 'start'): FocusEvent => ({ type: 'AUTO', at, setId, edge })

const ready = initFocusState(plan, T0)
const prep = step(ready, { type: 'PREPARE', at: T0 })
const holdCR = step(prep, AUTO(T0 + 5 * S, 'cR', 'start'))
const switchL = step(holdCR, AUTO(T0 + 35 * S, 'cR', 'end'))
const holdCL = step(switchL, AUTO(T0 + 38 * S, 'cL', 'start'))
const prepPec = step(holdCL, AUTO(T0 + 68 * S, 'cL', 'end'))
const holdP1 = step(prepPec, AUTO(T0 + 73 * S, 'p1', 'start'))
const againP2 = step(holdP1, AUTO(T0 + 103 * S, 'p1', 'end'))

describe('stretchScreen', () => {
  it('ready, then the get-ready countdown before the first item', () => {
    expect(stretchScreen(plan, ready, T0)).toMatchObject({ kind: 'ready', auto: true, itemNo: 1, itemCount: 3, side: 'right', leftSec: 30 })
    const s = stretchScreen(plan, prep, T0 + 2 * S)
    expect(s).toMatchObject({ kind: 'prep', leftSec: 3, totalSec: 5, side: 'right' })
    expect(s.drain).toBeCloseTo(0.6)
  })

  it('the hold counts down to its target; next: the other side', () => {
    const s = stretchScreen(plan, holdCR, T0 + 15.4 * S)
    expect(s).toMatchObject({ kind: 'hold', leftSec: 20, totalSec: 30, elapsedSec: 10, next: { kind: 'side', side: 'left', same: false }, pnf: null, segment: null })
    expect(s.drain).toBeCloseTo(19.6 / 30)
  })

  it('switch between the sides, another round of the same side, the get-ready before a new item', () => {
    expect(stretchScreen(plan, switchL, T0 + 36 * S)).toMatchObject({ kind: 'switch', side: 'left', leftSec: 2 })
    expect(stretchScreen(plan, prepPec, T0 + 69 * S)).toMatchObject({ kind: 'prep', itemNo: 2, side: null })
    expect(stretchScreen(plan, againP2, T0 + 104 * S)).toMatchObject({ kind: 'again', itemNo: 2 })
    // The last hold of an item says what item comes next.
    const last = stretchScreen(plan, holdCL, T0 + 40 * S)
    expect(last.next).toMatchObject({ kind: 'item', exercise: { exerciseId: 'pec' } })
  })

  it('PNF: the push, then relax', () => {
    let s = againP2
    s = step(s, AUTO(T0 + 106 * S, 'p2', 'start'))
    s = step(s, AUTO(T0 + 136 * S, 'p2', 'end'))
    s = step(s, AUTO(T0 + 141 * S, 'hR', 'start'))
    expect(stretchScreen(plan, s, T0 + 143 * S).pnf).toEqual({ phase: 'push', leftSec: 3 })
    expect(stretchScreen(plan, s, T0 + 150 * S).pnf).toEqual({ phase: 'relax', leftSec: 21 })
  })

  it('counts the holds per side: one a side is no count, two rounds are "set n of 2"', () => {
    expect(stretchScreen(plan, holdCR, T0 + 6 * S).round).toEqual({ n: 1, m: 1, pnf: false })
    expect(stretchScreen(plan, holdCL, T0 + 40 * S).round).toEqual({ n: 1, m: 1, pnf: false })
    expect(stretchScreen(plan, holdP1, T0 + 74 * S).round).toEqual({ n: 1, m: 2, pnf: false })
    expect(stretchScreen(plan, againP2, T0 + 104 * S).round).toEqual({ n: 2, m: 2, pnf: false })
  })

  it('PNF, three cycles a side: "cycle n of 3" on each side, never "set n of 6"', () => {
    const rows = ['R1', 'R2', 'R3', 'L1', 'L2', 'L3'].map((id, i) => row(id, 'ham', i, id[0] === 'R' ? 'right' : 'left'))
    const pnf = (done: number) =>
      buildPlan({
        session: { id: 's', startedAt: T0, title: 'Hamstrings', exercises: [slot({ id: 'ham', pace: 'auto', holdSec: 30, transitionSec: 5, pnfCycles: 3 })] },
        sets: rows.map((r, i) => ({ ...r, done: i < done })),
        exercise: (id) => DEFS[id],
        ghosts: {},
      })
    const at = (done: number) => {
      const p = pnf(done)
      return stretchScreen(p, initFocusState(p, T0), T0)
    }
    expect(at(0)).toMatchObject({ side: 'right', round: { n: 1, m: 3, pnf: true } })
    expect(at(2)).toMatchObject({ side: 'right', round: { n: 3, m: 3, pnf: true } })
    expect(at(3)).toMatchObject({ side: 'left', round: { n: 1, m: 3, pnf: true } })
    expect(at(5)).toMatchObject({ side: 'left', round: { n: 3, m: 3, pnf: true } })
  })

  it('paused: the clock freezes at the pause', () => {
    const paused = step(holdCR, { type: 'PAUSE', at: T0 + 10 * S })
    const a = stretchScreen(plan, paused, T0 + 11 * S)
    const b = stretchScreen(plan, paused, T0 + 99 * S)
    expect(a).toMatchObject({ paused: true, leftSec: 25 })
    expect(b.leftSec).toBe(25)
  })

  it('done', () => {
    expect(stretchScreen(plan, step(holdCR, { type: 'FINISH', at: T0 + 9 * S }), T0 + 9 * S).kind).toBe('done')
  })
})

describe('transitionCue', () => {
  it('hold starts, switch, hold ends into a new item, next item, nothing on a pause', () => {
    expect(transitionCue(plan, ready, prep)).toBeNull()
    expect(transitionCue(plan, prep, holdCR)).toBe('nextItem')
    expect(transitionCue(plan, holdCR, switchL)).toBe('switch')
    expect(transitionCue(plan, switchL, holdCL)).toBe('holdStart')
    expect(transitionCue(plan, holdCL, prepPec)).toBe('holdEnd')
    expect(transitionCue(plan, prepPec, holdP1)).toBe('nextItem')
    expect(transitionCue(plan, holdCR, step(holdCR, { type: 'PAUSE', at: T0 + 9 * S }))).toBeNull()
  })

  it('a manual start from ready is a hold start', () => {
    const tapped = step(ready, { type: 'LOG', at: T0 + S, setId: 'cR', source: 'app' } as FocusEvent)
    expect(tapped.cursor.phase).toBe('working')
    expect(transitionCue(plan, ready, tapped)).toBe('holdStart')
  })
})
