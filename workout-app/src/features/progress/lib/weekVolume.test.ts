import { describe, expect, it } from 'vitest'
import type { Session, WorkoutSet } from '@/core/types'
import { derivedListsFor } from '@/data/anatomy'
import { getBuiltinExercise } from '@/data/library'
import { deviceEnergy } from '@/features/history/lib/deviceEnergy'
import { weekMuscleRows, workoutKcal } from './weekVolume'

const lookup = (id: string) => getBuiltinExercise(id)
const set = (i: number, exerciseId: string): WorkoutSet => ({
  id: `s${i}`,
  sessionId: 'w',
  sessionExerciseId: 'se',
  exerciseId,
  index: i,
  kind: 'normal',
  weightKg: 100,
  reps: 10,
  done: true,
  completedAt: 1_000 + i,
  createdAt: 0,
})
const sets = [set(0, 'leg-press'), set(1, 'leg-press'), set(2, 'leg-press')]
const muscle = (rows: { muscle: string; sets: number }[], m: string) => rows.find((r) => r.muscle === m)?.sets ?? 0

describe('weekMuscleRows: "Count volume from the work map" (X7, §8.4)', () => {
  it('off: today\'s lists; on: the work map\'s derived lists (the switch changes the rows)', () => {
    const off = weekMuscleRows(sets, lookup, false)
    const on = weekMuscleRows(sets, lookup, true)
    const ex = getBuiltinExercise('leg-press')!
    const derived = derivedListsFor('leg-press')!
    const credit = (l: { primary: readonly string[]; secondary: readonly string[] }, m: string) => (l.primary.includes(m) ? 3 : l.secondary.includes(m) ? 1.5 : 0)
    for (const m of ['glutes', 'quads', 'adductors', 'hamstrings']) {
      expect(muscle(off, m)).toBe(credit(ex, m))
      expect(muscle(on, m)).toBe(credit(derived, m))
    }
    // Leg press: glutes are a primary today and a secondary (half a set) on the map.
    expect(muscle(off, 'glutes')).not.toBe(muscle(on, 'glutes'))
    expect(weekMuscleRows(sets, lookup, undefined)).toEqual(off)
  })
})

describe('workoutKcal: a watch-recorded workout counts Garmin\'s number (decision 17)', () => {
  const session = (over: Partial<Session> = {}): Session => ({
    id: 'w',
    programId: null,
    workoutId: null,
    title: 'A',
    startedAt: 0,
    endedAt: 3_600_000,
    exercises: [],
    ...over,
  })
  const groupOf = () => 'legs'
  const bwAt = () => 80

  it('equals the History row value when the session has metrics.kcalTotal', () => {
    const s = session({ metrics: { source: 'watch', kcalTotal: 500, hrAvg: 120 } })
    // History's page and sheet read it with the bodyweight at the session's start.
    const row = deviceEnergy(s, s.bodyweightKg ?? bwAt())!.active!
    expect(row).toBeGreaterThan(0)
    expect(workoutKcal(s, sets, groupOf, bwAt)).toBe(row)
  })
  it("a linked warm-up inside it counts once: Garmin's number loses its minutes (D73)", () => {
    const s = session({ metrics: { source: 'watch', kcalTotal: 500, hrAvg: 120 } })
    const whole = workoutKcal(s, sets, groupOf, bwAt)
    // 15 minutes on the treadmill, linked to the workout and inside it: a quarter of the hour.
    const warm = { sessionId: 'w', startedAt: 0, endedAt: 900_000, durationSec: 900 }
    expect(workoutKcal(s, sets, groupOf, bwAt, [warm])).toBe(Math.round(whole * 0.75))
    // Another workout's warm-up, or one before the start, changes nothing.
    expect(workoutKcal(s, sets, groupOf, bwAt, [{ ...warm, sessionId: 'x' }])).toBe(whole)
    expect(workoutKcal(s, sets, groupOf, bwAt, [{ ...warm, startedAt: -900_000, endedAt: 0 }])).toBe(whole)
  })
  it('falls back to the estimate without device calories', () => {
    const s = session()
    expect(deviceEnergy(s, null)).toBeNull()
    expect(workoutKcal(s, sets, groupOf, bwAt)).toBeGreaterThan(0)
  })
})
