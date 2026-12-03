import { describe, expect, it } from 'vitest'
import { bestSetOf, buildPRBook, exerciseSeries, prsForSet, summarizeSession, setsPerMuscle, volumeBand } from './stats'
import { weekStreak, formatClock, startOfWeek, calendarDaysBetween } from './dates'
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
  it('reps gained at the top of an 8–12 range move the chart e1RM (as a low-confidence point)', () => {
    const wk1 = [set('a', 55, 10, 1), set('a', 55, 10, 2), set('a', 55, 9, 3), set('a', 55, 8, 4)]
    const wk2 = [set('b', 55, 11, 10), set('b', 55, 11, 11), set('b', 55, 10, 12), set('b', 55, 9, 13)]
    const s = exerciseSeries([...wk1, ...wk2])
    expect(s[0].e1rmLowConfidence).toBe(false)
    expect(s[1].e1rm!).toBeGreaterThan(s[0].e1rm!)
    expect(s[1].e1rmLowConfidence).toBe(true)
  })
  it('a ≤ 10-rep estimate that is at least as high stays confident', () => {
    const s = exerciseSeries([set('a', 50, 12, 1), set('a', 70, 6, 2)])
    expect(s[0].e1rmLowConfidence).toBe(false)
  })
})

describe('best set', () => {
  const bw = { bodyweight: true }
  it('bodyweight: never prefers a lower-rep set because of the e1RM cap', () => {
    // Side bends at bodyweight, 82 kg logged: 15, 15, 13, 12 → 15 (not the only ≤ 12-rep set).
    const sets = [set('a', 0, 15, 1), set('a', 0, 15, 2), set('a', 0, 13, 3), set('a', 0, 12, 4)]
    expect(bestSetOf(sets, bw)?.reps).toBe(15)
    expect(exerciseSeries(sets, bw, () => 82)[0].best).toEqual({ weightKg: 0, reps: 15 })
  })
  it('bodyweight: added load first, then reps', () => {
    const sets = [set('a', 0, 10, 1), set('a', 5, 8, 2), set('a', 5, 7, 3), set('a', 0, 12, 4)]
    expect(exerciseSeries(sets, bw, () => 82)[0].best).toEqual({ weightKg: 5, reps: 8 })
  })
  it('assisted: less assistance wins, then reps', () => {
    const sets = [set('a', -20, 10, 1), set('a', -10, 6, 2), set('a', -10, 5, 3)]
    expect(bestSetOf(sets, bw)).toMatchObject({ weightKg: -10, reps: 6 })
  })
  it('loaded: more reps at the same load always rank higher, past the e1RM cap too', () => {
    expect(bestSetOf([set('a', 60, 12, 1), set('a', 60, 15, 2), set('a', 60, 13, 3)])?.reps).toBe(15)
    expect(bestSetOf([set('a', 60, 10, 1), set('a', 60, 13, 2)])?.reps).toBe(13)
  })
  it('loaded: ranks by the reps performed, never by RPE (100 × 8 @ 10 beats 100 × 7 @ 8)', () => {
    const a = set('a', 100, 8, 1, 'normal', 10)
    const b = set('a', 100, 7, 2, 'normal', 8)
    expect(bestSetOf([a, b])).toBe(a)
    expect(exerciseSeries([a, b])[0].best).toEqual({ weightKg: 100, reps: 8 })
    // Across loads too: an RPE rating does not lift 95 × 6 @ 7 over 100 × 6.
    expect(bestSetOf([set('a', 100, 6, 1), set('a', 95, 6, 2, 'normal', 7)])).toMatchObject({ weightKg: 100 })
  })
  it('loaded: estimated strength across loads, warm-ups excluded', () => {
    expect(bestSetOf([set('a', 60, 15, 1), set('a', 100, 5, 2)])).toMatchObject({ weightKg: 100 })
    expect(bestSetOf([set('a', 90, 10, 1), set('a', 100, 3, 2)])).toMatchObject({ weightKg: 90 })
    expect(bestSetOf([set('a', 140, 3, 1, 'warmup'), set('a', 100, 3, 2)])).toMatchObject({ weightKg: 100 })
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
  it('no baseline, no e1RM PR: the first ≤ 10-rep set after 11+ rep sets only sets the baseline', () => {
    // Decision (as for a first session): an e1RM PR needs an earlier e1RM-eligible set to beat.
    // Leg extension 10–15: 40 × 12, 13, then 40 × 14, 12 and a fatigued 40 × 10.
    const h = [set('a', 40, 12, 1), set('a', 40, 13, 2), set('b', 40, 14, 10), set('b', 40, 12, 11)]
    expect(prsForSet(set('b', 40, 10, 12), h)).toEqual([])
    // Other kinds still count: a heavier set is a weight PR.
    expect(prsForSet(set('b', 50, 8, 12), h)).toEqual(['weight'])
    // Once a baseline exists, beating it is an e1RM PR.
    expect(prsForSet(set('c', 40, 10, 20), [...h, set('b', 40, 9, 12)])).toEqual(['e1rm'])
  })
  it('the first strict set after assisted ones is "less assistance" (the 0 kg milestone), once', () => {
    const t = { bodyweight: true }
    const h = [set('a', -5, 6, 1), set('b', -2.5, 6, 2)]
    expect(prsForSet(set('c', 0, 3, 3), h, t)).toEqual(['assist'])
    const after = [...h, set('c', 0, 3, 3)]
    expect(prsForSet(set('d', 0, 4, 4), after, t)).toEqual(['reps'])
    expect(prsForSet(set('d', 0, 3, 4), after, t)).toEqual([])
    // Strict work without assisted history: rep PRs only.
    expect(prsForSet(set('b', 0, 5, 2), [set('a', 0, 4, 1)], t)).toEqual(['reps'])
  })
  it('the PR book drops "least assistance" once strict or weighted sets follow it', () => {
    const t = { bodyweight: true }
    const assisted = [set('a', -5, 6, 1), set('b', -2.5, 6, 2)]
    expect(buildPRBook(assisted, t).assist?.value).toBe(-2.5)
    expect(buildPRBook([...assisted, set('c', 0, 5, 3), set('c', 0, 8, 4)], t).assist).toBeNull()
    expect(buildPRBook([...assisted, set('c', 5, 3, 3)], t).assist).toBeNull()
    // A new least-assistance record after strict work shows again.
    expect(buildPRBook([set('a', -5, 6, 1), set('b', 0, 2, 2), set('c', -2.5, 8, 3)], t).assist?.value).toBe(-2.5)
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

describe('setsPerMuscle: custom exercise without a primary muscle', () => {
  it("counts toward its group's main muscle", () => {
    const v = setsPerMuscle([set('a', 30, 10, 1, 'normal', null, 'landmine'), set('a', 30, 10, 1, 'normal', null, 'landmine')], () => ({
      primary: [],
      secondary: ['triceps'],
      group: 'shoulders',
    }))
    expect(v).toEqual({ 'side-delts': 2, triceps: 1 })
  })
  it('ignores sets of an id with no definition', () => {
    const v = setsPerMuscle([set('a', 30, 10, 1, 'normal', null, 'gone')], () => ({ primary: [], secondary: [], group: 'core', missing: true }))
    expect(v).toEqual({})
  })
})

describe('calendarDaysBetween', () => {
  it('counts calendar days, not 24 h periods', () => {
    const lateEvening = new Date(2026, 10, 10, 20, 17).getTime()
    const earlyMorning = new Date(2026, 11, 3, 3, 11).getTime()
    expect(calendarDaysBetween(lateEvening, earlyMorning)).toBe(23)
    expect(calendarDaysBetween(new Date(2026, 11, 2, 23, 0).getTime(), new Date(2026, 11, 3, 1, 0).getTime())).toBe(1)
    expect(calendarDaysBetween(earlyMorning, earlyMorning + 3600_000)).toBe(0)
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
