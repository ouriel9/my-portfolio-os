import { beforeEach, describe, expect, it } from 'vitest'
import { FormaDB } from '@/core/db'
import type { Program, WorkoutSet } from '@/core/types'
import { bestSetOf } from '@/core/stats'
import { countExerciseSets, getLastBests, getRecentExerciseIds, pickBestSet, programExerciseOrder } from './data'

let d: FormaDB
let n = 0
beforeEach(async () => {
  d = new FormaDB(`ex-test-${n++}`)
  await d.open()
})

let seq = 0
function set(p: Partial<WorkoutSet> & { exerciseId: string; completedAt: number }): WorkoutSet {
  seq++
  return {
    id: `s${seq}`,
    sessionId: 'sess',
    sessionExerciseId: `se-${p.exerciseId}`,
    index: 0,
    kind: 'normal',
    weightKg: 50,
    reps: 8,
    done: true,
    createdAt: p.completedAt,
    ...p,
  }
}

describe('getRecentExerciseIds', () => {
  it('returns distinct exercises, most recent first', async () => {
    await d.sets.bulkPut([
      set({ exerciseId: 'bench', completedAt: 1000 }),
      set({ exerciseId: 'bench', completedAt: 1100 }),
      set({ exerciseId: 'row', completedAt: 2000 }),
      set({ exerciseId: 'curl', completedAt: 3000 }),
      set({ exerciseId: 'bench', completedAt: 4000 }),
    ])
    expect(await getRecentExerciseIds(10, d)).toEqual(['bench', 'curl', 'row'])
  })

  it('respects the limit', async () => {
    await d.sets.bulkPut(['a', 'b', 'c', 'd'].map((id, i) => set({ exerciseId: id, completedAt: 100 * (i + 1) })))
    expect(await getRecentExerciseIds(2, d)).toEqual(['d', 'c'])
  })

  it('ignores planned (not done) sets of an active workout', async () => {
    await d.sets.bulkPut([
      set({ exerciseId: 'bench', completedAt: 1000 }),
      set({ exerciseId: 'planned', completedAt: 0, done: false }),
    ])
    expect(await getRecentExerciseIds(5, d)).toEqual(['bench'])
  })

  it('stops scanning at the cap', async () => {
    await d.sets.bulkPut([
      ...Array.from({ length: 50 }, (_, i) => set({ exerciseId: 'bench', completedAt: 10_000 + i })),
      set({ exerciseId: 'old', completedAt: 5 }),
    ])
    expect(await getRecentExerciseIds(5, d, 20)).toEqual(['bench'])
    expect(await getRecentExerciseIds(5, d)).toEqual(['bench', 'old'])
  })

  it('is empty without history', async () => {
    expect(await getRecentExerciseIds(5, d)).toEqual([])
  })
})

describe('pickBestSet', () => {
  it('prefers more reps at a load, and skips warm-ups and empty sets', () => {
    const best = pickBestSet([
      set({ exerciseId: 'x', completedAt: 1, weightKg: 100, reps: 3, kind: 'warmup' }),
      set({ exerciseId: 'x', completedAt: 2, weightKg: 80, reps: 8 }),
      set({ exerciseId: 'x', completedAt: 3, weightKg: 80, reps: 10 }),
      set({ exerciseId: 'x', completedAt: 4, weightKg: 85, reps: null }),
    ])
    expect(best).toMatchObject({ weightKg: 80, reps: 10 })
  })

  it('ranks loaded sets by estimated strength, like the summary and Progress (90 × 10 beats 100 × 3)', () => {
    const sets = [
      set({ exerciseId: 'x', completedAt: 1, weightKg: 100, reps: 3 }),
      set({ exerciseId: 'x', completedAt: 2, weightKg: 90, reps: 10 }),
    ]
    expect(pickBestSet(sets)).toMatchObject({ weightKg: 90, reps: 10 })
    expect(pickBestSet(sets)).toBe(bestSetOf(sets, {}))
  })

  it('ranks bodyweight sets by added load then reps (assistance counts as less)', () => {
    const best = pickBestSet(
      [
        set({ exerciseId: 'p', completedAt: 1, weightKg: -20, reps: 12 }),
        set({ exerciseId: 'p', completedAt: 2, weightKg: null, reps: 9 }),
        set({ exerciseId: 'p', completedAt: 3, weightKg: null, reps: 10 }),
      ],
      'bodyweight_reps',
    )
    expect(best).toMatchObject({ weightKg: null, reps: 10 })
  })

  it('ranks timed sets by duration', () => {
    const best = pickBestSet(
      [
        set({ exerciseId: 'plank', completedAt: 1, weightKg: null, reps: null, durationSec: 45 }),
        set({ exerciseId: 'plank', completedAt: 2, weightKg: null, reps: null, durationSec: 60 }),
      ],
      'duration',
    )
    expect(best?.durationSec).toBe(60)
  })
})

describe('getLastBests', () => {
  it('uses only the most recent session', async () => {
    await d.sets.bulkPut([
      set({ exerciseId: 'bench', sessionId: 'old', completedAt: 100, weightKg: 100, reps: 5 }),
      set({ exerciseId: 'bench', sessionId: 'new', completedAt: 200, weightKg: 80, reps: 8 }),
      set({ exerciseId: 'bench', sessionId: 'new', completedAt: 210, weightKg: 82.5, reps: 6 }),
      set({ exerciseId: 'bench', sessionId: 'new', completedAt: 220, weightKg: 40, reps: 10, kind: 'warmup' }),
    ])
    const r = await getLastBests([{ id: 'bench', logType: 'weight_reps' }, { id: 'never', logType: 'weight_reps' }], d)
    // 80 × 8 (e1RM ≈ 101) outranks 82.5 × 6 (≈ 99); the older 100 × 5 is not considered.
    expect(r.bench).toMatchObject({ weightKg: 80, reps: 8 })
    expect(r.never).toBeUndefined()
  })
})

describe('countExerciseSets', () => {
  it('counts done sets of one exercise', async () => {
    await d.sets.bulkPut([
      set({ exerciseId: 'a', completedAt: 1 }),
      set({ exerciseId: 'a', completedAt: 2 }),
      set({ exerciseId: 'a', completedAt: 0, done: false }),
      set({ exerciseId: 'b', completedAt: 3 }),
    ])
    expect(await countExerciseSets('a', d)).toBe(2)
  })
})

describe('programExerciseOrder', () => {
  it('lists unique exercises in workout order', () => {
    const p: Program = {
      id: 'p',
      name: 'AB',
      createdAt: 0,
      updatedAt: 0,
      workouts: [
        { id: 'A', name: 'A', exercises: [slot('bench'), slot('fly')] },
        { id: 'B', name: 'B', exercises: [slot('row'), slot('bench')] },
      ],
    }
    expect(programExerciseOrder(p)).toEqual([
      { exerciseId: 'bench', workoutIndex: 0, workoutName: 'A' },
      { exerciseId: 'fly', workoutIndex: 0, workoutName: 'A' },
      { exerciseId: 'row', workoutIndex: 1, workoutName: 'B' },
    ])
    expect(programExerciseOrder(null)).toEqual([])
  })
})

function slot(exerciseId: string) {
  return { id: `slot-${exerciseId}-${Math.random()}`, exerciseId, sets: 4, repMin: 8, repMax: 12, restSec: 90 }
}
