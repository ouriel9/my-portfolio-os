import { describe, expect, it } from 'vitest'
import type { SessionExercise, WorkoutSet } from '@/core/types'
import { watchCommandToNative } from '@/native/workoutSession'
import { buildPlan, focusReducer, initFocusState, type FocusState } from './machine'
import { toSessionPlan, toSnapshot, toWatchState, weightLabel } from './sessionPlan'

const T0 = 5_000_000
const se = (id: string, restSec: number, group: string | null = null): SessionExercise => ({ id, exerciseId: id, repMin: 8, repMax: 12, restSec, supersetGroup: group })
const row = (id: string, seId: string, index: number, kind: WorkoutSet['kind'] = 'normal'): WorkoutSet => ({
  id, sessionId: 's', sessionExerciseId: seId, exerciseId: seId, index, kind, weightKg: null, reps: null, done: false, completedAt: 0, createdAt: 0,
})
const names: Record<string, { he: string; en: string }> = { bench: { he: 'לחיצת חזה', en: 'Bench' }, curl: { he: 'כפיפה', en: 'Curl' } }
const plan = buildPlan({
  session: { id: 's', startedAt: T0 - 600_000, title: 'A', exercises: [se('bench', 120), se('curl', 90)] },
  sets: [row('w1', 'bench', 0, 'warmup'), row('b1', 'bench', 1), row('b2', 'bench', 2), row('c1', 'curl', 0)],
  exercise: (id) => ({ name: names[id], logType: 'weight_reps', perHand: id === 'curl' }),
  ghosts: { w1: { weightKg: 40, reps: 8, durationSec: null }, b1: { weightKg: 80, reps: 8, durationSec: null }, b2: { weightKg: 80, reps: 8, durationSec: null }, c1: { weightKg: 12.5, reps: 10, durationSec: null } },
})
const opts = { units: 'kg' as const, locale: 'he' as const, watchLanguage: 'en' as const, mediaControl: false, garmin: true }
const tap = (s: FocusState, at: number) => focusReducer(plan, s, { type: 'TAP', at }).state

describe('weightLabel', () => {
  it('renders loads in both languages', () => {
    expect(weightLabel(80, 'weight_reps', false, 'kg')).toEqual({ he: '80 ק״ג', en: '80 kg' })
    expect(weightLabel(12.5, 'weight_reps', true, 'kg')).toEqual({ he: '12.5 ק״ג לכל יד', en: '12.5 kg/hand' })
    expect(weightLabel(5, 'bodyweight_reps', false, 'kg')).toEqual({ he: '+5 ק״ג', en: '+5 kg' })
    expect(weightLabel(-10, 'bodyweight_reps', false, 'kg').en).toBe('−10 kg')
    expect(weightLabel(0, 'bodyweight_reps', false, 'kg')).toEqual({ he: '', en: '' })
    expect(weightLabel(null, 'weight_reps', false, 'kg')).toEqual({ he: '', en: '' })
    expect(weightLabel(45.36, 'weight_reps', false, 'lb').en).toBe('100 lb')
  })
})

describe('toSessionPlan / toSnapshot', () => {
  it('walks the remaining sets from the cursor with the rest after each', () => {
    const s = initFocusState(plan, T0)
    const p = toSessionPlan(plan, s, opts)
    expect(p.steps.map((x) => [x.setId, x.setNo, x.setCount, x.restAfterSec])).toEqual([
      ['w1', 1, 1, 120],
      ['b1', 1, 2, 120],
      ['b2', 2, 2, 120],
      ['c1', 1, 1, 0],
    ])
    expect(p.steps[3]).toMatchObject({ exercise: names.curl, exerciseNo: 2, exerciseCount: 2, weightLabel: { en: '12.5 kg/hand' }, reps: 10 })
    expect(p).toMatchObject({ setsTotal: 4, exerciseCount: 2, sessionId: 's', title: 'A', watchLanguage: 'en' })
    expect(toSnapshot(plan, s)).toMatchObject({ phase: 'ready', stepIndex: 0, setsDone: 0, setsTotal: 4, exerciseNo: 1, restEndsAt: null, logged: null })
  })

  it('in rest the plan starts at the upcoming set and the snapshot names the logged one', () => {
    const s = tap(tap(initFocusState(plan, T0), T0), T0 + 30_000)
    const p = toSessionPlan(plan, s, opts)
    expect(p.steps[0].setId).toBe('b1')
    const snap = toSnapshot(plan, s)
    expect(snap).toMatchObject({ phase: 'rest', restEndsAt: T0 + 150_000, restSec: 120, logged: { setId: 'w1', setNo: 1, setCount: 1 }, setsDone: 1 })
    const watch = toWatchState(p, snap, T0 + 60_000)
    expect(watch).toMatchObject({ t: 'state', p: 1, ph: 'rest', ex: 'Bench', sn: 1, sc: 2, rl: 90, el: 30, r: 8, nx: 'Bench · 80 kg × 8', sd: 1, st: 4, rv: snap.rev })
    expect(toSnapshot(plan, { ...s, cursor: { ...s.cursor, phase: 'done' } }).stepIndex).toBe(-1)
  })
})

describe('toSessionPlan exerciseSets (native progress segments)', () => {
  it('counts sets per exercise, without skipped ones', () => {
    expect(toSessionPlan(plan, initFocusState(plan, T0), opts).exerciseSets).toEqual([
      { total: 3, done: 0 },
      { total: 1, done: 0 },
    ])
    let s = tap(tap(initFocusState(plan, T0), T0), T0 + 1000) // warm-up logged
    s = focusReducer(plan, s, { type: 'SKIP_SET', at: T0 + 2000 }).state // b1 skipped
    expect(toSessionPlan(plan, s, opts).exerciseSets).toEqual([
      { total: 2, done: 1 },
      { total: 1, done: 0 },
    ])
  })
})

describe('watchCommandToNative', () => {
  it('maps watch buttons to native commands', () => {
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'skip', rv: 1 })).toEqual({ c: 'endRest' })
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'reps', v: 9, rv: 1 })).toEqual({ c: 'reps', v: 9 })
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'reps', rv: 1 })).toBeNull()
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'finish', rv: 1 })).toEqual({ c: 'finish' })
  })
})
