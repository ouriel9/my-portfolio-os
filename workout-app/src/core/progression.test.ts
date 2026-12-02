import { describe, expect, it } from 'vitest'
import { suggestNext, workingLoad, type SessionSets } from './progression'
import type { WorkoutSet } from './types'

let n = 0
const set = (sessionId: string, weightKg: number, reps: number, kind: WorkoutSet['kind'] = 'normal'): WorkoutSet => ({
  id: `s${n++}`, sessionId, sessionExerciseId: 'se', exerciseId: 'ex', index: n, kind,
  weightKg, reps, done: true, completedAt: 1000 + n, createdAt: 1000 + n,
})
const sess = (id: string, sets: WorkoutSet[]): SessionSets => ({ sessionId: id, completedAt: 1, sets })

describe('suggestNext (double progression 8–12)', () => {
  it('new exercise', () => expect(suggestNext([], 8, 12, 2.5)).toEqual({ kind: 'new', weightKg: null, reps: 8 }))
  it('all sets at top → add weight', () => {
    const h = [sess('a', [set('a', 60, 12), set('a', 60, 12), set('a', 60, 13), set('a', 60, 12)])]
    expect(suggestNext(h, 8, 12, 2.5)).toEqual({ kind: 'weight', weightKg: 62.5, reps: 8 })
  })
  it('in range → add a rep to the weakest set', () => {
    const h = [sess('a', [set('a', 60, 11), set('a', 60, 10), set('a', 60, 9)])]
    expect(suggestNext(h, 8, 12, 2.5)).toEqual({ kind: 'reps', weightKg: 60, reps: 10 })
  })
  it('below range once → hold', () => {
    const h = [sess('a', [set('a', 60, 7), set('a', 60, 8)])]
    expect(suggestNext(h, 8, 12, 2.5).kind).toBe('hold')
  })
  it('below range twice at same load → deload ~10%', () => {
    const h = [sess('b', [set('b', 60, 6)]), sess('a', [set('a', 60, 7)])]
    expect(suggestNext(h, 8, 12, 2.5)).toEqual({ kind: 'deload', weightKg: 55, reps: 8 })
  })
  it('ignores warm-up sets when finding the working load', () => {
    expect(workingLoad([set('a', 20, 10, 'warmup'), set('a', 60, 8), set('a', 60, 8)])).toBe(60)
  })
})
