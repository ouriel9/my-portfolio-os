import { describe, expect, it, vi } from 'vitest'
import type { Program, Session, SessionExercise, SetKind, WorkoutSet } from '@/core/types'
import {
  addOverride,
  applyOverrides,
  createTapGuard,
  displayLoad,
  exerciseGhosts,
  followTargets,
  needsWeight,
  overrideOf,
  restMetaFor,
  restoreFocusState,
  runEffects,
  settleOverrides,
  slotTargets,
  startingLoadKg,
  timerDrift,
  transitionOf,
  type TimerSnapshot,
} from './controller'
import { buildPlan, focusReducer, initFocusState, type FocusEffect, type FocusEvent, type FocusPlan, type FocusState, type FocusValues } from './machine'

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

const NAMES: Record<string, { he: string; en: string }> = { bench: { he: 'לחיצה', en: 'Bench' }, fly: { he: 'פרפר', en: 'Fly' } }
const lookup = (id: string) => ({ name: NAMES[id] ?? { he: id, en: id }, logType: 'weight_reps' as const })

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
    meta: { sessionId: 's' },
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

  it('ignores taps while a write is in flight', () => {
    const g = createTapGuard(350)
    g.begin()
    expect(g.busy).toBe(true)
    expect(g.tryTap(5000)).toBe(false)
    g.end()
    expect(g.tryTap(5000)).toBe(true)
    g.end() // never below zero
    expect(g.busy).toBe(false)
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
