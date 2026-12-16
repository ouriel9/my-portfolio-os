import { describe, expect, it } from 'vitest'
import { estimateEnd } from '@/core/endEstimate'
import type { SessionExercise, WorkoutSet } from '@/core/types'
import { etaSets } from './eta'

const ex = (id: string, restSec: number, extra: Partial<SessionExercise> = {}): SessionExercise => ({ id, exerciseId: id, repMin: 8, repMax: 12, restSec, ...extra })
const set = (id: string, sessionExerciseId: string, index: number, extra: Partial<WorkoutSet> = {}): WorkoutSet => ({
  id,
  sessionId: 's',
  sessionExerciseId,
  exerciseId: sessionExerciseId,
  index,
  kind: 'normal',
  weightKg: 50,
  reps: 10,
  done: false,
  completedAt: 0,
  createdAt: 0,
  ...extra,
})

describe('the live workout for the end-time estimate', () => {
  const session = { exercises: [ex('bench', 120), ex('plank', 60, { holdSec: 45 })] }
  // Out of order on purpose: the estimate walks the session's order.
  const sets = [
    set('p1', 'plank', 0),
    set('b2', 'bench', 1),
    set('b1', 'bench', 0, { done: true, startedAt: 1_000, completedAt: 41_000 }),
    set('b3', 'bench', 2, { kind: 'drop' }),
  ]

  it('session order, the rest after each set, a drop set straight on, a hold its own length', () => {
    const out = etaSets(session, sets)
    expect(out.map((s) => [s.done, s.restSec, s.targetSec])).toEqual([
      [true, 120, null],
      // b3 is a drop set: it follows b2 with no rest.
      [false, 0, null],
      [false, 120, null],
      [false, 60, 45],
    ])
    expect(out[0]).toMatchObject({ startedAt: 1_000, completedAt: 41_000 })
  })

  it('focus mode: a skipped set is not counted and the set in progress counts from its start', () => {
    const out = etaSets(session, sets, { skipped: ['b3'], current: { setId: 'b2', startedAt: 100_000 } })
    expect(out[2].skipped).toBe(true)
    expect(out[1].startedAt).toBe(100_000)
    // The skipped drop set no longer cuts b2's rest.
    expect(out[1].restSec).toBe(120)
    // Now 20 s into b2 (typical 40 s from b1): 20 s left of it, its 120 s rest, then the plank's 45 s hold.
    const end = estimateEnd({ now: 120_000, sets: out })
    expect(end).toBe(120_000 + (20 + 120 + 45) * 1000)
  })

  it('an unfinished set never counts a start of its own', () => {
    const out = etaSets(session, [set('b2', 'bench', 1, { startedAt: 5 })])
    expect(out[0].startedAt).toBeNull()
  })
})
