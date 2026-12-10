/** Seeding, energy, the cool-down offer, progression and the weekly totals (V3-SPEC §9.2, §9.3). */
import { describe, expect, it } from 'vitest'
import { FormaDB } from '@/core/db'
import { finishSession, updateSettings } from '@/core/repo'
import type { MuscleId, Program, Session, StretchRoutine, WorkoutSet } from '@/core/types'
import { getStretchItem } from '@/data/stretches'
import { STRETCH_TEMPLATES } from '@/data/stretchTemplates'
import { buildStretchSession, startStretchSession } from '../startStretch'
import { MET_STRETCH, MET_WARMUP, stretchEnergy } from './energy'
import { offerCoolDown, overlapScore, routineStretched } from './offer'
import { applyOffer, getTightMarks, markFeltTight, progressionOffers, stretchWeek, clearTight } from './progression'
import { routineFromTemplate, routineIdOf, seedRoutines, syncSleeper, withSleeper } from './seed'
import { weeklyTotals } from './weekly'

let n = 0
const fresh = () => new FormaDB(`stretch-model-${n++}`)
const DAY = 864e5

const program: Program = {
  id: 'p',
  name: 'p',
  createdAt: 1,
  updatedAt: 1,
  workouts: [
    { id: 'wA', name: 'A', exercises: [] },
    { id: 'wB', name: ' b ', exercises: [] },
  ],
}

describe('seedRoutines', () => {
  it('seeds the six bundled routines once, in order, and never touches programs', async () => {
    const d = fresh()
    await d.programs.put(program)
    const before = JSON.stringify(await d.programs.toArray())
    expect(await seedRoutines({ program, now: 1000 }, d)).toHaveLength(6)
    const rows = (await d.routines.toArray()).sort((a, b) => a.createdAt - b.createdAt)
    expect(rows.map((r) => r.templateId)).toEqual(STRETCH_TEMPLATES.map((t) => t.id))
    expect(rows.map((r) => r.id)).toEqual(STRETCH_TEMPLATES.map((t) => routineIdOf(t.id)))
    expect(rows.find((r) => r.templateId === 't1-pre-tennis')!.record).toBe(false)
    expect(rows.find((r) => r.templateId === 't2-a-cooldown')!.offerAfter).toEqual(['wA'])
    expect(rows.find((r) => r.templateId === 't2-b-cooldown')!.offerAfter).toEqual(['wB'])
    expect(rows.find((r) => r.templateId === 't3-mobility')!.offerAfter).toBeUndefined()
    expect(rows.find((r) => r.templateId === 't4-full-40')).toMatchObject({ role: 'mobility', record: true, days: [] })
    expect(rows.find((r) => r.templateId === 't4-full-40')!.offerAfter).toBeUndefined()
    expect(JSON.stringify(await d.programs.toArray())).toBe(before)
  })

  it('is idempotent and never overwrites a lifter\'s edits, days or hidden flag', async () => {
    const d = fresh()
    await seedRoutines({ now: 1 }, d)
    const t3 = (await d.routines.get(routineIdOf('t3-mobility')))!
    await d.routines.put({ ...t3, name: 'My mobility', days: [2, 5], hidden: true, exercises: t3.exercises.slice(0, 2) })
    expect(await seedRoutines({ now: 99 }, d)).toEqual([])
    const after = (await d.routines.get(routineIdOf('t3-mobility')))!
    expect(after).toMatchObject({ name: 'My mobility', days: [2, 5], hidden: true })
    expect(after.exercises).toHaveLength(2)
    expect(await d.routines.count()).toBe(6)
  })

  it('adds only a missing routine (a restored older backup), and two parallel seeds make no duplicates', async () => {
    const d = fresh()
    await Promise.all([seedRoutines({}, d), seedRoutines({}, d)])
    expect(await d.routines.count()).toBe(6)
    await d.routines.delete(routineIdOf('quick-5'))
    expect(await seedRoutines({}, d)).toEqual([routineIdOf('quick-5')])
  })

  it('an update that brings the whole-body routine lists it after the bundled ones, not after the lifter\'s own', async () => {
    const d = fresh()
    // a 3.0 install: the five older routines, then one of the lifter's own a few days later
    await seedRoutines({ now: 1000 }, d)
    await d.routines.delete(routineIdOf('t4-full-40'))
    await d.routines.put({ id: 'mine', name: 'Mine', role: 'mobility', exercises: [], days: [], createdAt: 5 * DAY, updatedAt: 5 * DAY })
    expect(await seedRoutines({ now: 9 * DAY }, d)).toEqual([routineIdOf('t4-full-40')])
    const order = (await d.routines.toArray()).sort((a, b) => a.createdAt - b.createdAt).map((r) => r.id)
    expect(order).toEqual([...STRETCH_TEMPLATES.map((t) => routineIdOf(t.id)), 'mine'])
    expect((await d.routines.get(routineIdOf('t4-full-40')))!.createdAt).toBe((await d.routines.get(routineIdOf('quick-5')))!.createdAt + 1)
  })

  it('seeding reads the sleeper setting from the database, not a not-yet-loaded default: with the sleeper on, an update brings the whole-body routine with it', async () => {
    const d = fresh()
    // a 3.0 install with the sleeper on: T3 already carries it; the whole-body routine is new
    await updateSettings({ stretchSleeper: true }, d)
    await seedRoutines({ now: 1000, sleeper: true }, d)
    await d.routines.delete(routineIdOf('t4-full-40'))
    // the Stretching screen seeds before useSettings has answered (it still reads the default, off),
    // so it passes no sleeper flag: the seed asks the database
    expect(await seedRoutines({ now: 9 * DAY }, d)).toEqual([routineIdOf('t4-full-40')])
    const ids = (await d.routines.get(routineIdOf('t4-full-40')))!.exercises.map((s) => s.exerciseId)
    expect(ids.slice(-2)).toEqual(['supine-twist', 'sleeper-modified'])
    // and a fresh install with the sleeper off gets none
    const e = fresh()
    await seedRoutines({ now: 1000 }, e)
    expect((await e.routines.toArray()).some((r) => r.exercises.some((s) => s.exerciseId === 'sleeper-modified'))).toBe(false)
  })

  it('a program switch leaves the seeded routines working (the ids simply stop matching)', async () => {
    const d = fresh()
    await seedRoutines({ program }, d)
    const a = (await d.routines.get(routineIdOf('t2-a-cooldown')))!
    expect(offerCoolDown([a], { workoutId: 'other-program-workout' }, [], () => ({ primary: [] }))).toBeNull()
  })

  it('the modified sleeper is off by default and opt-in: on adds it to the mobility and whole-body routines, off removes it everywhere', async () => {
    const d = fresh()
    await seedRoutines({}, d)
    const has = async (id: string) => (await d.routines.get(routineIdOf(id)))!.exercises.some((s) => s.exerciseId === 'sleeper-modified')
    expect(await has('t3-mobility')).toBe(false)
    await syncSleeper(true, d)
    expect(await has('t3-mobility')).toBe(true)
    expect(await has('t4-full-40')).toBe(true)
    expect(await has('t2-a-cooldown')).toBe(false)
    expect(await has('quick-5')).toBe(false)
    // the whole-body routine puts the side-lying sleeper in its floor part (after the supine twist),
    // not between the standing items
    const t4 = (await d.routines.get(routineIdOf('t4-full-40')))!
    expect(t4.exercises[t4.exercises.findIndex((s) => s.exerciseId === 'supine-twist') + 1].exerciseId).toBe('sleeper-modified')
    expect(t4.exercises[t4.exercises.findIndex((s) => s.exerciseId === 'cross-body-shoulder') + 1].exerciseId).not.toBe('sleeper-modified')
    const t3 = (await d.routines.get(routineIdOf('t3-mobility')))!
    expect(t3.exercises[t3.exercises.findIndex((s) => s.exerciseId === 'cross-body-shoulder') + 1].exerciseId).toBe('sleeper-modified')
    await syncSleeper(true, d)
    expect(t3.exercises.filter((s) => s.exerciseId === 'sleeper-modified')).toHaveLength(1)
    await syncSleeper(false, d)
    expect(await has('t3-mobility')).toBe(false)
    expect(await has('t4-full-40')).toBe(false)
    expect(withSleeper(routineFromTemplate(STRETCH_TEMPLATES[3], 0), false).exercises).toHaveLength(12)
    // seeded with the sleeper already on, the whole-body routine carries it from the start
    const seeded = routineFromTemplate(STRETCH_TEMPLATES[5], 0, [], true).exercises.map((s) => s.exerciseId)
    expect(seeded.slice(-2)).toEqual(['supine-twist', 'sleeper-modified'])
  })
})

describe('stretchEnergy', () => {
  it('(2.3 - 1) x kg x h with +-35 %, and 4.5 for the warm-up', () => {
    const e = stretchEnergy({ durationSec: 1200, bodyweightKg: 75 })!
    expect(e.met).toBe(MET_STRETCH)
    const active = (2.3 - 1) * 75 * (20 / 60)
    expect(e.kcal).toBe(Math.round(active))
    expect(e.low).toBe(Math.round(active * 0.65))
    expect(e.high).toBe(Math.round(active * 1.35))
    expect(e.kcal).toBeGreaterThanOrEqual(32)
    expect(e.kcal).toBeLessThanOrEqual(33)
    expect(stretchEnergy({ durationSec: 540, bodyweightKg: 75, role: 'warm-up' })!.met).toBe(MET_WARMUP)
    expect(stretchEnergy({ durationSec: 540, bodyweightKg: 75, role: 'warm-up' })!.kcal).toBe(Math.round((4.5 - 1) * 75 * (9 / 60)))
  })
  it('assumes a bodyweight when unknown, and gives nothing for under a minute', () => {
    expect(stretchEnergy({ durationSec: 600 })!.assumedBodyweight).toBe(true)
    expect(stretchEnergy({ durationSec: 600, bodyweightKg: 80 })!.assumedBodyweight).toBe(false)
    expect(stretchEnergy({ durationSec: 30, bodyweightKg: 80 })).toBeNull()
  })
})

describe('offerCoolDown', () => {
  const routines = STRETCH_TEMPLATES.map((t, i) => routineFromTemplate(t, i, t.offerFor === 'A' ? ['wA'] : t.offerFor === 'B' ? ['wB'] : []))
  const defs: Record<string, { primary: MuscleId[] }> = { bench: { primary: ['chest', 'triceps'] }, row: { primary: ['lats', 'upper-back'] }, squat: { primary: ['quads', 'glutes'] }, curl: { primary: ['biceps'] } }
  const lookup = (id: string) => defs[id]
  const set = (exerciseId: string, done = true, kind = 'normal') => ({ exerciseId, done, kind: kind as 'normal' })

  it('offerAfter wins: A gets T2-A, B gets T2-B', () => {
    expect(offerCoolDown(routines, { workoutId: 'wA' }, [], lookup)!.templateId).toBe('t2-a-cooldown')
    expect(offerCoolDown(routines, { workoutId: 'wB' }, [], lookup)!.templateId).toBe('t2-b-cooldown')
  })
  it('without a match, the cool-down whose stretched muscles overlap the session\'s primary muscles most', () => {
    expect(offerCoolDown(routines, { workoutId: 'gone' }, [set('row'), set('row'), set('bench')], lookup)!.templateId).toBe('t2-a-cooldown')
    expect(offerCoolDown(routines, { workoutId: 'gone' }, [set('squat'), set('squat')], lookup)!.templateId).toBe('t2-b-cooldown')
    expect(offerCoolDown(routines, { workoutId: null }, [set('squat')], lookup)!.templateId).toBe('t2-b-cooldown')
  })
  it('no overlap (or no sets done) offers nothing; warm-up sets and undone sets count for nothing', () => {
    expect(offerCoolDown(routines, { workoutId: 'gone' }, [set('curl')], lookup)).toBeNull()
    expect(offerCoolDown(routines, { workoutId: 'gone' }, [set('squat', false), set('squat', true, 'warmup')], lookup)).toBeNull()
    expect(offerCoolDown(routines, { workoutId: 'gone' }, [], lookup)).toBeNull()
  })
  it('never offers a hidden routine, a non-cool-down, or after a stretch session', () => {
    const hidden = routines.map((r) => (r.templateId === 't2-a-cooldown' ? { ...r, hidden: true } : r))
    expect(offerCoolDown(hidden, { workoutId: 'wA' }, [set('row')], lookup)?.templateId).not.toBe('t2-a-cooldown')
    expect(offerCoolDown(routines, { workoutId: 'wA', kind: 'stretch' }, [], lookup)).toBeNull()
    expect(offerCoolDown(routines.filter((r) => r.role !== 'cool-down'), { workoutId: 'wA' }, [set('row')], lookup)).toBeNull()
  })
  it('a tie goes to the routine made first', () => {
    const a = routineFromTemplate(STRETCH_TEMPLATES[1], 5)
    const b = { ...routineFromTemplate(STRETCH_TEMPLATES[1], 6), id: 'dup' }
    expect(offerCoolDown([a, b], { workoutId: 'x' }, [set('row')], lookup)!.id).toBe(a.id)
  })
  it('routineStretched counts items per muscle', () => {
    const t2a = routineFromTemplate(STRETCH_TEMPLATES[1], 0)
    expect(routineStretched(t2a).get('rear-delts')).toBe(1)
    expect(overlapScore(new Map([['lats', 2]]), new Map([['lats', 3]]))).toBe(6)
  })
})

describe('progression', () => {
  const t3 = routineFromTemplate(STRETCH_TEMPLATES[3], 0)
  const now = Date.parse('2026-12-09T10:00:00')

  it('the week counts from the first stretch session', () => {
    expect(stretchWeek(null, now)).toBe(0)
    expect(stretchWeek(now, now)).toBe(1)
    expect(stretchWeek(now - 14 * DAY, now)).toBe(3)
    expect(stretchWeek(now - 41 * DAY, now)).toBe(6)
    expect(stretchWeek(now - 42 * DAY, now)).toBe(7)
  })
  it('offers +15 s or a 3rd PNF cycle only in weeks 3-6 and only for a target marked tight', () => {
    const marks = { 'shoulder-post': [now - DAY], 'hip-flexors': [now - 2 * DAY], 'wrist-flexors': [now - 40 * DAY] }
    expect(progressionOffers([t3], marks, 2, now)).toEqual([])
    expect(progressionOffers([t3], marks, 7, now)).toEqual([])
    const offers = progressionOffers([t3], marks, 4, now)
    expect(offers.map((o) => [o.target, o.kind, o.from, o.to])).toEqual([
      ['shoulder-post', 'hold', 45, 60],
      ['hip-flexors', 'pnf', 2, 3],
    ])
    // A mark older than 21 days is stale (wrist-flexors).
    expect(offers.some((o) => o.target === 'wrist-flexors')).toBe(false)
  })
  it('a hold at 60 s and a PNF at 3 cycles get no further offer; a warm-up never does', () => {
    const maxed: StretchRoutine = { ...t3, exercises: t3.exercises.map((s) => (s.exerciseId === 'cross-body-shoulder' ? { ...s, holdSec: 60 } : s.pnfCycles ? { ...s, pnfCycles: 3 } : s)) }
    expect(progressionOffers([maxed], { 'shoulder-post': [now], 'hip-flexors': [now] }, 4, now)).toEqual([])
    expect(progressionOffers([routineFromTemplate(STRETCH_TEMPLATES[0], 0)], { 'shoulder-post': [now] }, 4, now)).toEqual([])
  })
  it('accepting changes only that slot, once', () => {
    const [hold, pnf] = progressionOffers([t3], { 'shoulder-post': [now], 'hip-flexors': [now] }, 4, now)
    const a = applyOffer(t3, hold)
    expect(a.exercises.find((s) => s.id === hold.slotId)).toMatchObject({ holdSec: 60, repMin: 60, repMax: 60 })
    expect(a.exercises.find((s) => s.id === pnf.slotId)!.pnfCycles).toBe(2)
    const b = applyOffer(a, pnf)
    expect(b.exercises.find((s) => s.id === pnf.slotId)!.pnfCycles).toBe(3)
    // The same offer applied again does nothing (the slot no longer reads `from`).
    expect(applyOffer(b, pnf)).toEqual(b)
  })
  it('felt-tight marks are stored per target, newest last, and cleared on accept', async () => {
    const d = fresh()
    await markFeltTight(['hamstrings', 'soleus'], 1000, d)
    await markFeltTight(['hamstrings'], 2000, d)
    expect(await getTightMarks(d)).toEqual({ hamstrings: [1000, 2000], soleus: [1000] })
    await clearTight('hamstrings', d)
    expect(await getTightMarks(d)).toEqual({ soleus: [1000] })
  })
})

describe('weeklyTotals', () => {
  const s = (id: string, startedAt: number, pnf = false): Session => ({
    id,
    kind: 'stretch',
    title: 'x',
    startedAt,
    endedAt: startedAt + 600000,
    exercises: [
      { id: `${id}-cb`, exerciseId: 'cross-body-shoulder', repMin: 30, repMax: 30, restSec: 5 },
      { id: `${id}-hf`, exerciseId: 'half-kneeling-hip-flexor', repMin: 30, repMax: 30, restSec: 5, ...(pnf ? { pnfCycles: 2 } : {}) },
    ],
  })
  const set = (sessionId: string, ex: 'cb' | 'hf', exerciseId: string, side: 'left' | 'right', sec: number, done = true): Pick<WorkoutSet, 'sessionId' | 'sessionExerciseId' | 'exerciseId' | 'done' | 'side' | 'durationSec'> => ({
    sessionId,
    sessionExerciseId: `${sessionId}-${ex}`,
    exerciseId,
    done,
    side,
    durationSec: sec,
  })
  const from = Date.parse('2026-12-06T00:00:00')
  const range = { from, to: from + 7 * DAY }

  it('adds seconds per target per side, dominant first, PNF counting its stretch only', () => {
    const sessions = [s('a', from + DAY), s('b', from + 2 * DAY, true)]
    const sets = [
      set('a', 'cb', 'cross-body-shoulder', 'right', 30),
      set('a', 'cb', 'cross-body-shoulder', 'left', 30),
      set('a', 'cb', 'cross-body-shoulder', 'right', 30),
      set('b', 'hf', 'half-kneeling-hip-flexor', 'right', 30),
      set('b', 'hf', 'half-kneeling-hip-flexor', 'right', 30),
      set('b', 'hf', 'half-kneeling-hip-flexor', 'left', 30, false),
    ]
    const t = weeklyTotals(sessions, sets, range, 'right')
    expect(t['shoulder-post']).toEqual({ left: 30, right: 60, dominant: 60, other: 30 })
    expect(t['hip-flexors']).toMatchObject({ right: 50, left: 0 })
    expect(weeklyTotals(sessions, sets, range, 'left')['shoulder-post']).toMatchObject({ dominant: 30, other: 60 })
  })
  it('ignores sessions outside the week, lifting sessions and unfinished ones', () => {
    const sessions = [s('old', from - DAY), { ...s('lift', from + DAY), kind: undefined }, { ...s('live', from + DAY), endedAt: null }]
    const sets = ['old', 'lift', 'live'].map((id) => set(id, 'cb', 'cross-body-shoulder', 'right', 30))
    expect(weeklyTotals(sessions as Session[], sets, range)['shoulder-post']).toEqual({ left: 0, right: 0, dominant: 0, other: 0 })
  })
})

describe('startStretchSession', () => {
  const routine = routineFromTemplate(STRETCH_TEMPLATES[1], 0)

  it('builds a stretch session with the slot snapshot and one set per hold, dominant first', () => {
    const { session, sets } = buildStretchSession(routine, { dominant: 'right', title: 'Cool-down after A', now: 5, afterSessionId: 'lift1' })
    expect(session).toMatchObject({ kind: 'stretch', routineId: routine.id, templateId: 't2-a-cooldown', afterSessionId: 'lift1', programId: null, workoutId: null, endedAt: null })
    expect(session.exercises.map((e) => e.exerciseId)).toEqual(routine.exercises.map((e) => e.exerciseId))
    expect(session.exercises[0]).toMatchObject({ pace: 'auto', holdSec: 30, restSec: 5, transitionSec: 10, repMin: 30, repMax: 30 })
    const cb = sets.filter((x) => x.sessionExerciseId === session.exercises[0].id)
    expect(cb.map((x) => x.side)).toEqual(['right', 'left', 'right'])
    expect(sets.every((x) => x.done === false && x.kind === 'normal' && x.sessionId === session.id)).toBe(true)
    // Every set's planned hold is its slot's (thread the needle: 24 s).
    for (const se of session.exercises) expect(sets.filter((x) => x.sessionExerciseId === se.id).every((x) => x.durationSec === se.holdSec)).toBe(true)
    expect(session.exercises[4]).toMatchObject({ exerciseId: 'thread-the-needle', holdSec: 24 })
    expect(sets.filter((x) => x.sessionExerciseId === session.exercises[4].id).map((x) => x.side)).toEqual(['right', 'left'])
  })
  it('a left-handed lifter starts on the left; PNF cycles are separate sets with the cycles snapshotted', () => {
    const t3 = routineFromTemplate(STRETCH_TEMPLATES[3], 0)
    const { session, sets } = buildStretchSession(t3, { dominant: 'left', title: 't', now: 1 })
    const hip = session.exercises.find((e) => e.exerciseId === 'half-kneeling-hip-flexor')!
    expect(hip.pnfCycles).toBe(2)
    expect(sets.filter((x) => x.sessionExerciseId === hip.id).map((x) => x.side)).toEqual(['left', 'left', 'right', 'right'])
  })
  it('the sleeper is skipped while the setting is off', () => {
    const t3 = withSleeper(routineFromTemplate(STRETCH_TEMPLATES[3], 0), true)
    expect(buildStretchSession(t3, { dominant: 'right', title: 't', now: 1 }).session.exercises.some((e) => e.exerciseId === 'sleeper-modified')).toBe(false)
    expect(buildStretchSession(t3, { dominant: 'right', title: 't', now: 1, sleeper: true }).session.exercises.some((e) => e.exerciseId === 'sleeper-modified')).toBe(true)
  })
  it('writes the session once (a second start returns the live one) and finishing it works unchanged', async () => {
    const d = fresh()
    await seedRoutines({}, d)
    const first = await startStretchSession(routineIdOf('t2-a-cooldown'), { now: 10 }, d)
    expect(first).toMatchObject({ ok: true, resumed: false })
    const again = await startStretchSession(routineIdOf('t2-b-cooldown'), {}, d)
    expect(again).toMatchObject({ ok: true, resumed: true })
    if (!first.ok) throw new Error('unreachable')
    expect(again.ok && again.session.id).toBe(first.session.id)
    expect(await d.sessions.count()).toBe(1)
    expect(await d.sets.where('sessionId').equals(first.session.id).count()).toBe(getSetCount())
    // Tick the first hold, finish: the undone ones go, the logged one stays, the programs are untouched.
    const sets = await d.sets.where('sessionId').equals(first.session.id).toArray()
    await d.sets.update(sets[0].id, { done: true, completedAt: 20_000, durationSec: 31 })
    const done = await finishSession(first.session.id, d, 30_000)
    expect(done).toMatchObject({ kind: 'stretch', programId: null })
    expect(await d.sets.count()).toBe(1)
    expect(await d.programs.count()).toBe(0)
  })
  it('an unknown routine or a routine with no known items starts nothing', async () => {
    const d = fresh()
    expect(await startStretchSession('nope', {}, d)).toEqual({ ok: false, reason: 'no-routine' })
    await d.routines.put({ ...routine, id: 'empty', exercises: [{ ...routine.exercises[0], exerciseId: 'not-a-stretch' }] })
    expect(await startStretchSession('empty', {}, d)).toEqual({ ok: false, reason: 'empty' })
    expect(getStretchItem('not-a-stretch')).toBeUndefined()
  })
})

function getSetCount() {
  const { sets } = buildStretchSession(routineFromTemplate(STRETCH_TEMPLATES[1], 0), { dominant: 'right', title: '', now: 0 })
  return sets.length
}
