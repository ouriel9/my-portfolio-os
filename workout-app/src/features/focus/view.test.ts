import { describe, expect, it } from 'vitest'
import type { Session, SessionExercise, SetKind, WorkoutSet } from '@/core/types'
import { buildPlan, focusReducer, initFocusState, type FocusEvent, type FocusPlan, type FocusState, type FocusValues } from './machine'
import { lastLoggedSet, mainView } from './view'

const T0 = 1_000_000

const se = (id: string, restSec: number): SessionExercise => ({ id, exerciseId: id, slotId: null, repMin: 8, repMax: 12, restSec, supersetGroup: null })
const set = (id: string, seId: string, index: number, kind: SetKind = 'normal'): WorkoutSet => ({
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
})

/** bench: warm-up + 2 sets @ 80 × 8 (rest 120); plank: 1 hold of 45 s (rest 60). */
function plan(): FocusPlan {
  const session: Pick<Session, 'id' | 'startedAt' | 'title' | 'exercises'> = {
    id: 's',
    startedAt: T0 - 60_000,
    title: 'A',
    exercises: [se('bench', 120), se('plank', 60)],
  }
  const g = (v: Partial<FocusValues>): FocusValues => ({ weightKg: null, reps: null, durationSec: null, ...v })
  return buildPlan({
    session,
    sets: [set('w1', 'bench', 0, 'warmup'), set('b1', 'bench', 1), set('b2', 'bench', 2), set('p1', 'plank', 0)],
    exercise: (id) => ({ name: { he: id, en: id }, logType: id === 'plank' ? 'duration' : 'weight_reps' }),
    ghosts: { w1: g({ weightKg: 40, reps: 10 }), b1: g({ weightKg: 80, reps: 8 }), b2: g({ weightKg: 80, reps: 8 }), p1: g({ durationSec: 45 }) },
  })
}

type Action = FocusEvent extends infer E ? (E extends unknown ? Omit<E, 'at'> : never) : never

function after(p: FocusPlan, events: Action[], start = T0): FocusState {
  let s = initFocusState(p, start)
  let at = start
  for (const e of events) s = focusReducer(p, s, { ...e, at: (at += 1000) } as FocusEvent).state
  return s
}

describe('mainView', () => {
  it('ready: the cursor set, its target and a start button', () => {
    const p = plan()
    const v = mainView(p, initFocusState(p, T0), T0 + 5000)
    expect(v.phase).toBe('ready')
    expect(v.set?.setId).toBe('w1')
    expect(v.exercise?.exerciseId).toBe('bench')
    expect(v.pending).toEqual({ weightKg: 40, reps: 10, durationSec: null })
    expect(v.button).toEqual({ kind: 'start', number: 1, warmup: true })
    expect(v.dots.map((d) => [d.status, d.warmup])).toEqual([
      ['current', true],
      ['open', false],
      ['open', false],
    ])
    expect(v.segments).toEqual([
      { done: 0, total: 3, current: true },
      { done: 0, total: 1, current: false },
    ])
    expect(v.phaseSec).toBe(5)
  })

  it('working: the set timer and a finish button (hold for timed work)', () => {
    const p = plan()
    const s = after(p, [{ type: 'TAP' }])
    const v = mainView(p, s, s.cursor.phaseStartedAt + 12_400)
    expect(v.phase).toBe('working')
    expect(v.phaseSec).toBe(12)
    expect(v.button).toEqual({ kind: 'finish', hold: false })

    const hold = after(p, [{ type: 'JUMP_TO', exerciseIndex: 1 }, { type: 'TAP' }])
    expect(mainView(p, hold, T0 + 10_000).button).toEqual({ kind: 'finish', hold: true })
  })

  it('rest: countdown, the logged values, the next set button', () => {
    const p = plan()
    const s = after(p, [{ type: 'TAP' }, { type: 'TAP' }, { type: 'TAP' }, { type: 'TAP' }]) // warm-up + set 1 logged
    const loggedAt = s.cursor.phaseStartedAt
    const v = mainView(p, s, loggedAt + 30_000)
    expect(v.phase).toBe('rest')
    expect(v.overtime).toBe(false)
    expect(v.logged?.setId).toBe('b1')
    expect(v.set?.setId).toBe('b2')
    expect(v.nextExercise).toBe(false)
    expect(v.pending).toEqual({ weightKg: 80, reps: 8, durationSec: null })
    expect(v.target).toEqual({ weightKg: 80, reps: 8, durationSec: null })
    expect(v.restRemainingSec).toBe(90)
    expect(v.restFraction).toBeCloseTo(0.75)
    expect(v.button).toEqual({ kind: 'startNext', number: 2, warmup: false, otherExercise: false })
    expect(v.dots.map((d) => d.status)).toEqual(['done', 'done', 'current'])
    expect(v.segments[0]).toEqual({ done: 2, total: 3, current: true })
  })

  it('overtime once the countdown is over', () => {
    const p = plan()
    const s = after(p, [{ type: 'TAP' }, { type: 'TAP' }, { type: 'TAP' }, { type: 'TAP' }])
    const v = mainView(p, s, s.cursor.restEndsAt! + 23_000)
    expect(v.overtime).toBe(true)
    expect(v.overtimeSec).toBe(23)
    expect(v.restFraction).toBe(0)
  })

  it('END_REST is overtime at the state\'s own time (FocusMain never renders older than updatedAt)', () => {
    const p = plan()
    const s = after(p, [{ type: 'TAP' }, { type: 'TAP' }, { type: 'END_REST' }])
    expect(s.cursor.restEndsAt).toBe(s.updatedAt)
    const v = mainView(p, s, s.updatedAt)
    expect(v.overtime).toBe(true)
    expect(v.overtimeSec).toBe(0)
    expect(v.restFraction).toBe(0)
  })

  it("introduces the next exercise after an exercise's last set", () => {
    const p = plan()
    const s = after(p, [{ type: 'TAP' }, { type: 'TAP' }, { type: 'TAP' }, { type: 'TAP' }, { type: 'TAP' }, { type: 'TAP' }])
    const v = mainView(p, s, s.cursor.phaseStartedAt + 1000)
    expect(v.phase).toBe('rest')
    expect(v.nextExercise).toBe(true)
    expect(v.exercise?.exerciseId).toBe('plank')
    expect(v.logged?.setId).toBe('b2')
    expect(v.target).toEqual({ weightKg: null, reps: null, durationSec: 45 })
    expect(v.button).toEqual({ kind: 'startNext', number: 1, warmup: false, otherExercise: true })
    expect(v.segments.map((x) => x.current)).toEqual([false, true])
  })

  it('done: every set closed, a finish-workout button', () => {
    const p = plan()
    const s = after(p, [{ type: 'SKIP_EXERCISE' }, { type: 'TAP' }, { type: 'TAP' }])
    const v = mainView(p, s, T0 + 60_000)
    expect(v.phase).toBe('done')
    expect(v.button).toEqual({ kind: 'finishWorkout' })
    expect(v.segments).toEqual([
      { done: 0, total: 0, current: false },
      { done: 1, total: 1, current: false },
    ])
    expect(v.pending).toEqual({ weightKg: null, reps: null, durationSec: null })
  })

  it('marks skipped sets and leaves them out of the totals', () => {
    const p = plan()
    const s = after(p, [{ type: 'SKIP_SET' }])
    const v = mainView(p, s, T0 + 2000)
    expect(v.dots.map((d) => d.status)).toEqual(['skipped', 'current', 'open'])
    expect(v.segments[0]).toEqual({ done: 0, total: 2, current: true })
    expect(v.progress.setsTotal).toBe(3)
  })
})

describe('lastLoggedSet (done: the set that ended the workout can still be corrected)', () => {
  const tap = { type: 'TAP' } as const

  it('is the set the final tap logged', () => {
    const p = plan()
    // Warm-up, both bench sets and the plank hold: start + finish each.
    const s = after(p, [tap, tap, tap, tap, tap, tap, tap, tap])
    expect(s.cursor.phase).toBe('done')
    expect(lastLoggedSet(p, s)?.setId).toBe('p1')
  })

  it('is null when the workout ended with a skip, or the set was undone', () => {
    const p = plan()
    const skipped = after(p, [tap, tap, tap, tap, tap, tap, { type: 'SKIP_EXERCISE' }])
    expect(skipped.cursor.phase).toBe('done')
    expect(lastLoggedSet(p, skipped)).toBeNull()
    const undone = after(p, [tap, tap, tap, tap, tap, tap, tap, tap, { type: 'UNDO' }])
    expect(undone.cursor.phase).toBe('working')
    expect(lastLoggedSet(p, undone)).toBeNull()
    expect(lastLoggedSet(p, initFocusState(p, T0))).toBeNull()
  })

  it('is null once the set is no longer logged (unticked in the full log)', () => {
    const p = plan()
    const s = after(p, [tap, tap, tap, tap, tap, tap, tap, tap])
    const { p1: _p1, ...status } = s.status
    void _p1
    expect(lastLoggedSet(p, { ...s, status })).toBeNull()
  })
})
