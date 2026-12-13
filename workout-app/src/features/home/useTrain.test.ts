import { describe, expect, it } from 'vitest'
import type { SetKind, WorkoutSet } from '@/core/types'
import { breakRestartKg, previewSuggestions } from './train'
import { summarize } from './useTrain'

const DAY = 864e5
const now = new Date(2026, 11, 3, 18).getTime()
const set = (index: number, weightKg: number, reps: number, kind: SetKind = 'normal', t = now - 30 * DAY): WorkoutSet => ({
  id: `s${index}`,
  sessionId: 'prev',
  sessionExerciseId: 'se',
  exerciseId: 'bench',
  index,
  kind,
  weightKg,
  reps,
  done: true,
  completedAt: t,
  createdAt: t,
})

describe('summarize (Train tab "last time")', () => {
  it('reads the working load the workout reads: drop sets aside', () => {
    // 100 × 10, then two drop sets at 70.
    const sets = [set(0, 20, 10, 'warmup'), set(1, 100, 10), set(2, 70, 8, 'drop'), set(3, 70, 6, 'drop')]
    expect(summarize(sets)).toEqual({ load: 100, reps: 10, durationSec: null })
    // After 30 days off the restart weight is lighter than what was lifted, not "90, was 70".
    const recent = [{ sessionId: 'prev', completedAt: now - 30 * DAY, sets }]
    const sug = previewSuggestions(
      [{ id: 'slot', exerciseId: 'bench', repMin: 8, repMax: 10 }],
      () => ({ logType: 'weight_reps', incrementKg: 2.5 }),
      { bench: { recent } },
      'kg',
      now,
    )
    const restart = breakRestartKg(sug.slot, summarize(sets).load)
    expect(restart).toBe(90)
    expect(restart!).toBeLessThan(summarize(sets).load!)
  })
  it('keeps a drop-only session’s load', () => {
    expect(summarize([set(0, 50, 10, 'drop'), set(1, 40, 8, 'drop'), set(2, 50, 7, 'drop')]).load).toBe(50)
  })
})
