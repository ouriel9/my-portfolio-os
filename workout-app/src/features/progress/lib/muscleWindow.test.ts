/** "Sets per muscle" on a week with no lifting yet falls back to the last seven days (V3-WORKOUT-UX §3.16). */
import { describe, expect, it } from 'vitest'
import type { Session, WorkoutSet } from '@/core/types'
import { lastSevenDays, muscleWindow } from './weeks'

const day = (d: number, h = 18) => new Date(2026, 11, d, h).getTime()
const session = (id: string, at: number): Session => ({ id, title: 'A', startedAt: at, endedAt: at + 3_600_000, exercises: [] }) as unknown as Session
const set = (sessionId: string, at: number): WorkoutSet =>
  ({ id: `${sessionId}-1`, sessionId, sessionExerciseId: 'x', exerciseId: 'barbell-bench-press', index: 0, kind: 'normal', weightKg: 80, reps: 8, done: true, completedAt: at }) as unknown as WorkoutSet

// Sunday 13 Dec 2026, a Sunday-first week: the calendar week is 13–19 Dec.
const NOW = day(13, 9)
const CAL = { start: new Date(2026, 11, 13).getTime(), end: new Date(2026, 11, 20).getTime() }

describe('muscleWindow', () => {
  it('lastSevenDays: six days back from today to tomorrow, at local midnights', () => {
    expect(lastSevenDays(NOW)).toEqual({ start: new Date(2026, 11, 7).getTime(), end: new Date(2026, 11, 14).getTime() })
  })
  it('a Sunday with no lifting yet shows the last seven days', () => {
    const s = [session('a', day(11)), session('old', day(2))]
    const w = muscleWindow(s, [set('a', day(11)), set('old', day(2))], CAL, 0, NOW)
    expect(w).toEqual({ ...lastSevenDays(NOW), rolling: true })
  })
  it('the calendar week once it has lifting', () => {
    const s = [session('a', day(11)), session('b', day(13, 8))]
    expect(muscleWindow(s, [set('a', day(11)), set('b', day(13, 8))], CAL, 0, NOW)).toEqual({ ...CAL, rolling: false })
  })
  it('the calendar week when the last seven days are empty too, and for any past week', () => {
    expect(muscleWindow([], [], CAL, 0, NOW)).toEqual({ ...CAL, rolling: false })
    const s = [session('a', day(11))]
    expect(muscleWindow(s, [set('a', day(11))], CAL, -1, NOW)).toEqual({ ...CAL, rolling: false })
  })
})
