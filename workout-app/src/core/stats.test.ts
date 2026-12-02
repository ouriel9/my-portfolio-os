import { describe, expect, it } from 'vitest'
import { buildPRBook, exerciseSeries, prsForSet, summarizeSession, setsPerMuscle, volumeBand } from './stats'
import { weekStreak, formatClock, startOfWeek } from './dates'
import { nextWorkout } from './rotation'
import type { Program, Session, WorkoutSet } from './types'

let n = 0
const set = (sessionId: string, weightKg: number, reps: number, at: number, kind: WorkoutSet['kind'] = 'normal', rpe: number | null = null, exerciseId = 'ex'): WorkoutSet => ({
  id: `x${n++}`, sessionId, sessionExerciseId: 'se', exerciseId, index: 0, kind,
  weightKg, reps, rpe, done: true, completedAt: at, createdAt: at,
})

describe('exerciseSeries', () => {
  it('groups by session and computes best values', () => {
    const s = exerciseSeries([set('a', 60, 10, 1), set('a', 65, 6, 2), set('b', 70, 5, 10), set('b', 20, 10, 9, 'warmup')])
    expect(s).toHaveLength(2)
    expect(s[0].maxKg).toBe(65)
    expect(s[0].volume).toBe(60 * 10 + 65 * 6)
    expect(s[1].sets).toBe(1)
    expect(s[1].e1rm!).toBeGreaterThan(s[0].e1rm!)
  })
  it('bodyweight exercises use the bodyweight on the date', () => {
    const s = exerciseSeries([set('a', 0, 10, 1), set('b', 10, 5, 2)], { bodyweight: true }, (t) => (t === 1 ? 80 : 82))
    expect(s[0].volume).toBe(800)
    expect(s[1].volume).toBe(92 * 5)
  })
  it('per-hand dumbbells double the volume', () => {
    expect(exerciseSeries([set('a', 20, 10, 1)], { perHand: true })[0].volume).toBe(400)
  })
  it('11–12 rep sets are low-confidence e1RM', () => {
    const s = exerciseSeries([set('a', 50, 12, 1)])
    expect(s[0].e1rmLowConfidence).toBe(true)
  })
})

describe('PRs', () => {
  const history = [set('a', 60, 10, 1), set('a', 70, 5, 2)]
  it('builds a PR book with a rep-max table', () => {
    const b = buildPRBook(history)
    expect(b.weight!.value).toBe(70)
    expect(b.repsAt.get(60)!.value).toBe(10)
    expect(b.repMax.get(5)!.value).toBe(70)
  })
  it('detects a weight + e1RM PR', () => expect(prsForSet(set('c', 75, 5, 3), history)).toEqual(['e1rm', 'weight']))
  it('detects an e1RM PR at a known load', () => expect(prsForSet(set('c', 60, 11, 3), history)).toEqual(['reps']))
  it('no PR on first ever session', () => expect(prsForSet(set('c', 75, 5, 3), [])).toEqual([]))
  it('RPE never mints an e1RM PR', () => {
    const h = [set('a', 100, 5, 1)]
    expect(prsForSet(set('c', 100, 5, 3, 'normal', 6), h)).toEqual([])
  })
  it('assisted pull-ups: more assistance is never a PR, less assistance is', () => {
    const t = { bodyweight: true }
    const h = [set('a', -10, 6, 1)]
    expect(prsForSet(set('c', -20, 12, 3), h, t)).toEqual([])
    expect(prsForSet(set('c', -5, 6, 3), h, t)).toEqual(['assist'])
    expect(prsForSet(set('c', 5, 3, 3), h, t)).toEqual(['weight'])
  })
  it('rep PR when e1RM not beaten', () => {
    const h = [set('a', 100, 5, 1), set('a', 60, 8, 2)]
    expect(prsForSet(set('c', 60, 9, 3), h)).toEqual(['reps'])
  })
  it('tolerates lb↔kg round-trips', () => {
    const h = [set('a', 45.359, 8, 1)]
    expect(prsForSet(set('c', 45.36, 8, 3), h)).toEqual([])
  })
})

describe('weekly sets per muscle', () => {
  it('counts primary 1 and secondary 0.5, only hard sets', () => {
    const lookup = (id: string) => (id === 'bench' ? { primary: ['chest' as const], secondary: ['triceps' as const, 'front-delts' as const] } : undefined)
    const v = setsPerMuscle([
      set('a', 60, 8, 1, 'normal', null, 'bench'),
      set('a', 60, 8, 1, 'normal', 5, 'bench'),
      set('a', 20, 8, 1, 'warmup', null, 'bench'),
    ], lookup)
    expect(v).toEqual({ chest: 1, triceps: 0.5, 'front-delts': 0.5 })
    expect(volumeBand(12)).toBe('productive')
  })
})

describe('summary, dates, rotation', () => {
  it('summarizes a session', () => {
    const sess: Session = { id: 'a', title: 'A', startedAt: 0, endedAt: 3_600_000, exercises: [] }
    const sum = summarizeSession(sess, [set('a', 50, 10, 1), set('a', 20, 10, 1, 'warmup')])
    expect(sum).toMatchObject({ durationMs: 3_600_000, volumeKg: 500, workingSets: 1, totalReps: 10, exercises: 1 })
  })
  it('formats clocks', () => {
    expect(formatClock(65)).toBe('1:05')
    expect(formatClock(3723)).toBe('1:02:03')
  })
  it('counts week streaks', () => {
    const now = new Date(2026, 11, 2, 12).getTime()
    const wk = (w: number) => startOfWeek(now) - w * 7 * 864e5 + 864e5
    expect(weekStreak([wk(0), wk(1), wk(2), wk(4)], now)).toBe(3)
    expect(weekStreak([wk(1), wk(2)], now)).toBe(2)
    expect(weekStreak([wk(3)], now)).toBe(0)
  })
  it('rotates A → B → A', () => {
    const p: Program = { id: 'p', name: 'x', createdAt: 0, updatedAt: 0, workouts: [
      { id: 'A', name: 'A', exercises: [] }, { id: 'B', name: 'B', exercises: [] }] }
    const s = (w: string, t: number): Session => ({ id: w + t, programId: 'p', workoutId: w, title: w, startedAt: t, endedAt: t + 1, exercises: [] })
    expect(nextWorkout(p, [])!.id).toBe('A')
    expect(nextWorkout(p, [s('A', 2)])!.id).toBe('B')
    expect(nextWorkout(p, [s('B', 3), s('A', 2)])!.id).toBe('A')
  })
})
