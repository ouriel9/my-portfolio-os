/**
 * The V3-SPEC §4.5 "kind" checklist for the paths in src/core: each lifting-only path ignores
 * stretch sessions (and any kind a newer build adds), and activities never reach them.
 * Feature-level paths (Train, schedule, History, Progress) are listed for their lane in
 * docs/V3-CONTRACTS.md §5.
 */
import { describe, expect, it } from 'vitest'
import { activityTypeOf, finishedLifting, isActivityTypeId, isLifting, isLiveActivity, isStretch, liftingOnly } from './kinds'
import { nextWorkout } from './rotation'
import { setsPerMuscle } from './stats'
import { DEFAULT_BODYWEIGHT_KG, deviceActiveKcal, estimateSessionEnergy, linkedWarmupSec } from './energy'
import type { MuscleGroup, Program, Session, SessionKind, WorkoutSet } from './types'

const session = (id: string, patch: Partial<Session> = {}): Session => ({
  id,
  programId: 'p',
  workoutId: 'A',
  title: 'A',
  startedAt: 0,
  endedAt: 1,
  exercises: [],
  ...patch,
})

describe('isLifting', () => {
  it('kind missing, null or empty = lifting; any other kind is not', () => {
    expect(isLifting(session('a'))).toBe(true)
    expect(isLifting({ kind: undefined })).toBe(true)
    expect(isLifting({ kind: null as unknown as SessionKind })).toBe(true)
    expect(isLifting({ kind: '' as SessionKind })).toBe(true)
    expect(isLifting({ kind: 'stretch' })).toBe(false)
    expect(isLifting({ kind: 'yoga' as SessionKind })).toBe(false) // a kind a newer build adds
    expect(isStretch({ kind: 'stretch' })).toBe(true)
    expect(isStretch({})).toBe(false)
  })

  it('liftingOnly / finishedLifting keep the order and drop the rest', () => {
    const list = [session('a'), session('b', { kind: 'stretch' }), session('c', { endedAt: null }), session('d')]
    expect(liftingOnly(list).map((s) => s.id)).toEqual(['a', 'c', 'd'])
    expect(finishedLifting(list).map((s) => s.id)).toEqual(['a', 'd'])
  })
})

describe('activity types', () => {
  it('a known id is kept; an unknown one reads as "other" without rewriting it', () => {
    expect(isActivityTypeId('jump-rope')).toBe(true)
    expect(isActivityTypeId('padel')).toBe(false)
    expect(isActivityTypeId(7)).toBe(false)
    expect(activityTypeOf({ type: 'tennis' })).toBe('tennis')
    const unknown = { type: 'padel' }
    expect(activityTypeOf(unknown)).toBe('other')
    expect(unknown.type).toBe('padel')
    expect(isLiveActivity({ endedAt: null })).toBe(true)
    expect(isLiveActivity({ endedAt: 5 })).toBe(false)
  })
})

describe('rotation.nextWorkout: lifting sessions only', () => {
  const program: Program = {
    id: 'p',
    name: 'AB',
    createdAt: 0,
    updatedAt: 0,
    workouts: [
      { id: 'A', name: 'A', exercises: [] },
      { id: 'B', name: 'B', exercises: [] },
    ],
  }
  it('a stretch session never moves the rotation, even one that carries a workout id', () => {
    const newestFirst = [
      session('stretch', { kind: 'stretch', workoutId: 'A', programId: 'p', startedAt: 9, endedAt: 10 }),
      session('liftA', { workoutId: 'A', startedAt: 1, endedAt: 2 }),
    ]
    expect(nextWorkout(program, newestFirst)?.id).toBe('B')
    // A normal stretch session (programId / workoutId null) is ignored too.
    expect(nextWorkout(program, [session('st', { kind: 'stretch', programId: null, workoutId: null }), session('liftB', { workoutId: 'B' })])?.id).toBe('A')
    // Only stretch sessions: the rotation starts at the first workout.
    expect(nextWorkout(program, [session('st', { kind: 'stretch', workoutId: 'A' })])?.id).toBe('A')
  })
})

describe('stats.setsPerMuscle: strength items only', () => {
  let n = 0
  const hard = (exerciseId: string): WorkoutSet => ({
    id: `x${n++}`, sessionId: 's', sessionExerciseId: 'se', exerciseId, index: 0, kind: 'normal',
    weightKg: null, reps: 1, durationSec: 30, rpe: null, done: true, completedAt: 1, createdAt: 1,
  })
  it('a mobility item with an empty primary adds nothing (no undefined key)', () => {
    // Phase 4 adds the 'mobility' group with no main muscle; an item of a group the table lacks
    // (a newer backup's custom exercise) behaves the same.
    const v = setsPerMuscle([hard('hip-flexor-stretch')], () => ({ primary: [], secondary: [], group: 'mobility' as MuscleGroup }))
    expect(v).toEqual({})
    expect(Object.keys(v)).not.toContain('undefined')
  })
  it('stretch, mobility and drill items never count, even with muscles listed', () => {
    for (const kind of ['stretch', 'mobility', 'drill'] as const) {
      expect(setsPerMuscle([hard('x')], () => ({ primary: ['hamstrings'], secondary: ['glutes'], group: 'legs', kind }))).toEqual({})
    }
    expect(setsPerMuscle([hard('x')], () => ({ primary: ['hamstrings'], secondary: [], group: 'legs', kind: 'strength' }))).toEqual({ hamstrings: 1 })
  })
})

describe('energy: the lifting estimate', () => {
  const MIN = 60_000
  const sets = Array.from({ length: 24 }, () => ({ done: true, kind: 'normal', reps: 10, exerciseId: 'bench' }))
  const base = { startedAt: 0, endedAt: 70 * MIN, sets, groupOf: () => 'chest', bodyweightKg: 80 }

  it('is for lifting sessions only (stretch sessions get their own rule in phase 4)', () => {
    expect(estimateSessionEnergy(base)).not.toBeNull()
    expect(estimateSessionEnergy({ ...base, kind: 'stretch' })).toBeNull()
  })

  it('removes the minutes of a linked warm-up inside the session', () => {
    const lift = { id: 's', startedAt: 0, endedAt: 70 * MIN }
    const warmups = [
      { sessionId: 's', startedAt: 0, endedAt: 10 * MIN, durationSec: 600 }, // inside: 10 min
      { sessionId: 's', startedAt: -15 * MIN, endedAt: -5 * MIN, durationSec: 600 }, // before Start: none
      { sessionId: 's', startedAt: 65 * MIN, endedAt: 80 * MIN, durationSec: 900 }, // overlaps 5 min
      { sessionId: 'other', startedAt: 0, endedAt: 10 * MIN, durationSec: 600 }, // another session's
      { sessionId: null, startedAt: 0, endedAt: 10 * MIN, durationSec: 600 }, // not linked
    ]
    expect(linkedWarmupSec(lift, warmups)).toBe(15 * 60)
    // Capped at the activity's moving time (a paused warm-up).
    expect(linkedWarmupSec(lift, [{ sessionId: 's', startedAt: 0, endedAt: 20 * MIN, durationSec: 300 }])).toBe(300)
    // A live session or warm-up runs to `now`.
    expect(linkedWarmupSec({ id: 's', startedAt: 0, endedAt: null }, [{ sessionId: 's', startedAt: 0, endedAt: null, durationSec: 9999 }], 12 * MIN)).toBe(12 * 60)

    const all = estimateSessionEnergy(base)!
    const net = estimateSessionEnergy({ ...base, excludeSec: 15 * 60 })!
    // 55 lifting minutes instead of 70: fewer minutes, denser work.
    expect(net.met).toBeGreaterThan(all.met)
    expect(net.kcal).toBeLessThan(all.kcal)
    expect(estimateSessionEnergy({ ...base, excludeSec: 0 })).toEqual(all)
    expect(estimateSessionEnergy({ ...base, excludeSec: 70 * 60 })).toBeNull()
  })

  it('deviceActiveKcal: stated active kcal, else the total minus 1 kcal/kg/h', () => {
    expect(deviceActiveKcal({ kcalActive: 410, kcalTotal: 520 }, 80, 3600)).toBe(410)
    expect(deviceActiveKcal({ kcalTotal: 520 }, 80, 3600)).toBe(440)
    expect(deviceActiveKcal({ kcalTotal: 520 }, null, 1800)).toBe(520 - DEFAULT_BODYWEIGHT_KG / 2)
    expect(deviceActiveKcal({ kcalTotal: 20 }, 80, 3600)).toBe(0)
    expect(deviceActiveKcal({}, 80, 3600)).toBeNull()
    expect(deviceActiveKcal(undefined, 80, 3600)).toBeNull()
  })
})
