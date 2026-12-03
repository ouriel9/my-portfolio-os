import { describe, expect, it } from 'vitest'
import { suggestNext } from '@/core/progression'
import type { Program, Session, WorkoutSet } from '@/core/types'
import {
  breakDays,
  breakNote,
  breakRestartKg,
  buildWeek,
  isOverrideLive,
  medianKcal,
  previewSuggestions,
  resolveNext,
  typicalMinutes,
  weekSessionCount,
} from './train'

const program: Program = {
  id: 'p',
  name: 'P',
  createdAt: 0,
  updatedAt: 0,
  workouts: [
    { id: 'a', name: 'A', exercises: [] },
    { id: 'b', name: 'B', exercises: [] },
    { id: 'c', name: 'C', exercises: [] },
  ],
}

const at = (y: number, m: number, d: number, h = 18) => new Date(y, m - 1, d, h).getTime()

const session = (id: string, workoutId: string, startedAt: number, ended = true, programId = 'p'): Session => ({
  id,
  programId,
  workoutId,
  title: workoutId.toUpperCase(),
  startedAt,
  endedAt: ended ? startedAt + 3600_000 : null,
  exercises: [],
})

describe('resolveNext', () => {
  it('follows the rotation without an override', () => {
    const r = resolveNext(program, [session('1', 'a', at(2026, 12, 1))], null)
    expect(r?.workout.id).toBe('b')
    expect(r?.overridden).toBe(false)
  })

  it('starts at the first workout with no history', () => {
    expect(resolveNext(program, [], null)?.workout.id).toBe('a')
  })

  it('ignores sessions of other programs and unfinished ones', () => {
    const r = resolveNext(
      program,
      [session('3', 'b', at(2026, 12, 2), false), session('2', 'x', at(2026, 12, 1), true, 'other'), session('1', 'a', at(2026, 11, 30))],
      null,
    )
    expect(r?.workout.id).toBe('b')
  })

  it('a manual pick wins until a session of the program finishes after it', () => {
    const history = [session('1', 'a', at(2026, 12, 1))]
    const override = { programId: 'p', workoutId: 'c', at: at(2026, 12, 2, 9) }
    const r = resolveNext(program, history, override)
    expect(r?.workout.id).toBe('c')
    expect(r?.rotation.id).toBe('b')
    expect(r?.overridden).toBe(true)

    // C was done after the pick → override expires, rotation continues from C.
    const after = [session('2', 'c', at(2026, 12, 2, 18)), ...history]
    const r2 = resolveNext(program, after, override)
    expect(r2?.workout.id).toBe('a')
    expect(r2?.overridden).toBe(false)
  })

  it('an override equal to the rotation is not reported as overridden', () => {
    const r = resolveNext(program, [], { programId: 'p', workoutId: 'a', at: 1 })
    expect(r?.overridden).toBe(false)
  })

  it('an override for another program or a deleted workout is ignored', () => {
    expect(isOverrideLive({ programId: 'q', workoutId: 'a', at: 1 }, program, null)).toBe(false)
    expect(isOverrideLive({ programId: 'p', workoutId: 'gone', at: 1 }, program, null)).toBe(false)
    expect(isOverrideLive({ programId: 'p', workoutId: 'b', at: 10 }, program, { endedAt: 5 })).toBe(true)
  })

  it('returns null for a program without workouts', () => {
    expect(resolveNext({ ...program, workouts: [] }, [], null)).toBeNull()
  })
})

describe('buildWeek', () => {
  // Wednesday 2 Dec 2026
  const now = at(2026, 12, 2, 12)

  it('is Sunday-first by default and marks today and the future', () => {
    const w = buildWeek([], program, now, 0)
    expect(w).toHaveLength(7)
    expect(new Date(w[0].start).getDay()).toBe(0)
    expect(new Date(w[0].start).getDate()).toBe(29)
    expect(w.findIndex((d) => d.isToday)).toBe(3)
    expect(w.filter((d) => d.isFuture)).toHaveLength(3)
  })

  it('is Monday-first when asked', () => {
    const w = buildWeek([], program, now, 1)
    expect(new Date(w[0].start).getDay()).toBe(1)
    expect(w.findIndex((d) => d.isToday)).toBe(2)
  })

  it('places sessions on their day with the workout colour index', () => {
    const w = buildWeek(
      [
        session('1', 'a', at(2026, 11, 29)),
        session('2', 'b', at(2026, 11, 30)),
        session('3', 'x', at(2026, 11, 30, 20), true, 'other'),
        session('4', 'c', at(2026, 12, 2), false),
        session('0', 'a', at(2026, 11, 28)), // previous week
      ],
      program,
      now,
      0,
    )
    expect(w[0].dots.map((d) => d.colorIndex)).toEqual([0])
    expect(w[1].dots.map((d) => d.colorIndex)).toEqual([1, -1])
    expect(w[3].dots[0]).toMatchObject({ colorIndex: 2, active: true })
    expect(weekSessionCount(w)).toBe(4)
  })
})

describe('breakDays', () => {
  const now = at(2026, 12, 2, 12)
  it('is null under two weeks and counts calendar days like the workout suggestions and date labels', () => {
    expect(breakDays(null, now)).toBeNull()
    expect(breakDays(at(2026, 11, 20), now)).toBeNull()
    expect(breakDays(at(2026, 11, 18, 12), now)).toBe(14)
    // 13.5 × 24 h, but 18 Nov → 2 Dec is 14 calendar days: the same number "Last done on 18 Nov" implies.
    expect(breakDays(at(2026, 11, 18, 23), now)).toBe(14)
    expect(breakDays(at(2026, 11, 19, 1), now)).toBeNull()
    expect(breakDays(at(2026, 10, 1, 12), now)).toBe(62)
  })
})

describe('break mode uses the workout\'s own suggestions', () => {
  const DAY = 864e5
  const now = at(2026, 12, 2, 12)
  const set = (sessionId: string, completedAt: number, weightKg: number, reps: number, index: number): WorkoutSet => ({
    id: `${sessionId}-${index}`,
    sessionId,
    sessionExerciseId: 'se',
    exerciseId: 'bench',
    index,
    kind: 'normal',
    weightKg,
    reps,
    done: true,
    completedAt,
    createdAt: completedAt,
  })
  const sessionAt = (id: string, daysAgo: number) => {
    const t = now - daysAgo * DAY
    return { sessionId: id, completedAt: t, sets: [0, 1, 2].map((i) => set(id, t, 70, 8, i)) }
  }
  const slots = [{ id: 'slot1', exerciseId: 'bench', repMin: 6, repMax: 10 }]
  const lookup = () => ({ logType: 'weight_reps' as const, incrementKg: 2.5 })

  it('suggests the same lighter restart weight as the logger after 3 weeks, and its day count', () => {
    const history = { bench: { recent: [sessionAt('s1', 22.4), sessionAt('s0', 26)] } }
    const sug = previewSuggestions(slots, lookup, history, 'kg', now)
    const direct = suggestNext(history.bench.recent, 6, 10, 2.5, { units: 'kg', now })
    expect(sug.slot1).toEqual(direct)
    expect(sug.slot1).toMatchObject({ kind: 'deload', reason: 'break', gapDays: 22 })
    expect(breakRestartKg(sug.slot1, 70)).toBe(sug.slot1!.weightKg)
    expect(sug.slot1!.weightKg!).toBeLessThan(70)

    // The last session of any kind was more recent (the other workout), but the note
    // repeats the number the workout's hint will show for these exercises.
    const note = breakNote(now - 20.5 * DAY, Object.values(sug), now)
    expect(note).toEqual({ days: 22, ofWorkout: true, lighter: true })
  })

  it('does not promise lighter weights when every restart weight stays (bar, first plate, mixed)', () => {
    const t = now - 30 * DAY
    const at20 = [{ sessionId: 's1', completedAt: t, sets: [0, 1].map((i) => set('s1', t, 20, 8, i)) }]
    const barbell = () => ({ logType: 'weight_reps' as const, incrementKg: 2.5, equipment: 'barbell' as const })
    const sug = previewSuggestions(slots, barbell, { bench: { recent: at20 } }, 'kg', now, 20)
    expect(sug.slot1).toMatchObject({ kind: 'deload', reason: 'break', weightKg: 20, sameLoad: true })
    expect(breakRestartKg(sug.slot1, 20)).toBeNull()
    expect(breakNote(now - 30 * DAY, Object.values(sug), now)).toEqual({ days: 30, ofWorkout: true, lighter: false })
    // lb: the same kg-logged bar is offered as 45 lb (not 44.1 → 42.5), with no "was" restart line.
    const lbSug = previewSuggestions(slots, barbell, { bench: { recent: at20 } }, 'lb', now, 20)
    expect(lbSug.slot1).toMatchObject({ kind: 'deload', reason: 'break', sameLoad: true })
    expect(breakRestartKg(lbSug.slot1, 20)).toBeNull()
    expect(breakNote(now - 30 * DAY, Object.values(lbSug), now)?.lighter).toBe(false)
    // Mixed loads keep every load too.
    const mixed = [{ sessionId: 's1', completedAt: t, sets: [set('s1', t, 60, 8, 0), set('s1', t, 50, 10, 1)] }]
    const m = previewSuggestions(slots, barbell, { bench: { recent: mixed } }, 'kg', now, 20)
    expect(m.slot1).toMatchObject({ kind: 'deload', mixed: true })
    expect(breakNote(now - 30 * DAY, Object.values(m), now)?.lighter).toBe(false)
    // A real drop still says so.
    const at60 = [{ sessionId: 's1', completedAt: t, sets: [0, 1].map((i) => set('s1', t, 60, 8, i)) }]
    const d = previewSuggestions(slots, barbell, { bench: { recent: at60 } }, 'kg', now, 20)
    expect(breakNote(now - 30 * DAY, Object.values(d), now)?.lighter).toBe(true)
  })

  it('pull-ups with added weight restart from bodyweight, not an odd plate', () => {
    const t = now - 30 * DAY
    const recent = [{ sessionId: 's1', completedAt: t, sets: [0, 1].map((i) => set('s1', t, 2.5, 8, i)) }]
    const pullUp = () => ({ logType: 'bodyweight_reps' as const, incrementKg: 2.5, equipment: 'bodyweight' as const })
    expect(previewSuggestions(slots, pullUp, { bench: { recent } }, 'kg', now).slot1).toMatchObject({ kind: 'deload', weightKg: 0 })
  })

  it('never restarts a barbell lift below the empty bar, as the logger does', () => {
    const t = now - 100 * DAY
    const recent = [{ sessionId: 's1', completedAt: t, sets: [0, 1, 2].map((i) => set('s1', t, 22.5, 8, i)) }]
    const barbell = () => ({ logType: 'weight_reps' as const, incrementKg: 2.5, equipment: 'barbell' as const })
    const sug = previewSuggestions(slots, barbell, { bench: { recent } }, 'kg', now, 20)
    expect(sug.slot1).toEqual(suggestNext(recent, 6, 10, 2.5, { units: 'kg', now, barKg: 20 }))
    expect(sug.slot1!.weightKg).toBe(20)
    // Machines and dumbbells have no bar.
    const machine = () => ({ logType: 'weight_reps' as const, incrementKg: 2.5, equipment: 'machine' as const })
    expect(previewSuggestions(slots, machine, { bench: { recent } }, 'kg', now, 20).slot1!.weightKg).toBeLessThan(20)
  })

  it('says the weights repeat when the break only holds them (under 3 weeks)', () => {
    const history = { bench: { recent: [sessionAt('s1', 15.2)] } }
    const sug = previewSuggestions(slots, lookup, history, 'kg', now)
    expect(sug.slot1).toMatchObject({ kind: 'hold', reason: 'break', weightKg: 70 })
    expect(breakRestartKg(sug.slot1, 70)).toBeNull()
    expect(breakNote(now - 15.2 * DAY, Object.values(sug), now)).toEqual({ days: 15, ofWorkout: true, lighter: false })
  })

  it('restarts dumbbells on the rack’s grid, as the workout does (step fitted to last time’s loads)', () => {
    // Seated curl: 17.5 kg dumbbells, exercise default step 2, 30 days off.
    const curl = () => ({ logType: 'weight_reps' as const, incrementKg: 2 })
    const t = now - 30 * DAY
    const recent = [{ sessionId: 's1', completedAt: t, sets: [0, 1, 2].map((i) => set('s1', t, 17.5, 10, i)) }]
    const sug = previewSuggestions(slots, curl, { bench: { recent } }, 'kg', now)
    // What ExerciseBlock suggests: the 2 kg default does not fit 17.5, so it steps by 2.5.
    expect(sug.slot1).toEqual(suggestNext(recent, 6, 10, 2.5, { units: 'kg', now }))
    expect(breakRestartKg(sug.slot1, 17.5)).toBe(15) // not 14, a dumbbell a 2.5 kg rack does not have
    // The lifter's own step still wins.
    expect(previewSuggestions(slots, curl, { bench: { recent, incrementKg: 2 } }, 'kg', now).slot1?.weightKg).toBe(14)
  })

  it('uses the user weight step and falls back to the last session without exercise history', () => {
    const history = { bench: { recent: [sessionAt('s1', 30)], incrementKg: 5 } }
    const sug = previewSuggestions(slots, lookup, history, 'kg', now)
    expect(sug.slot1).toEqual(suggestNext(history.bench.recent, 6, 10, 5, { units: 'kg', now }))
    expect(previewSuggestions(slots, lookup, {}, 'kg', now).slot1).toBeNull()
    expect(breakNote(now - 16 * DAY, [null], now)).toEqual({ days: 16, ofWorkout: false, lighter: false })
    expect(breakNote(now - 3 * DAY, [sug.slot1], now)).toBeNull()
  })
})

describe('typicalMinutes', () => {
  it('uses the median of the last three, rounded to 5', () => {
    expect(typicalMinutes([])).toBeNull()
    expect(typicalMinutes([62 * 60000, 71 * 60000, 58 * 60000, 200 * 60000])).toBe(60)
    expect(typicalMinutes([2 * 60000])).toBeNull()
  })
})

describe('medianKcal', () => {
  it('takes the median of the estimates, ignoring missing ones', () => {
    expect(medianKcal([])).toBeNull()
    expect(medianKcal([null, undefined])).toBeNull()
    expect(medianKcal([380, 420, 300])).toBe(380)
    expect(medianKcal([380, null, 420])).toBe(400)
    expect(medianKcal([355])).toBe(355)
  })
})
