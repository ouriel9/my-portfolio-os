import { describe, expect, it } from 'vitest'
import { suggestNext, workingLoad, deloadTarget, inferIncrementKg, repTarget, type SessionSets } from './progression'
import { formatWeight, fromDisplay, stepFor, toDisplay } from './units'
import type { WorkoutSet } from './types'

const NOW = new Date(2026, 11, 2).getTime()
const DAY = 864e5
let n = 0
const set = (sessionId: string, weightKg: number, reps: number, kind: WorkoutSet['kind'] = 'normal'): WorkoutSet => ({
  id: `s${n++}`, sessionId, sessionExerciseId: 'se', exerciseId: 'ex', index: n, kind,
  weightKg, reps, done: true, completedAt: NOW - DAY, createdAt: NOW - DAY,
})
const sess = (id: string, sets: WorkoutSet[], daysAgo = 2): SessionSets => ({ sessionId: id, completedAt: NOW - daysAgo * DAY, sets })

describe('suggestNext (double progression 8–12)', () => {
  it('new exercise', () => expect(suggestNext([], 8, 12, 2.5, NOW)).toEqual({ kind: 'new', weightKg: null, reps: 8 }))
  it('all sets at top → add weight when feasible', () => {
    const h = [sess('a', [set('a', 60, 12), set('a', 60, 12), set('a', 60, 13), set('a', 60, 12)])]
    const s = suggestNext(h, 8, 12, 2.5, NOW)
    expect(s.kind).toBe('weight')
    expect(s.weightKg).toBe(62.5)
    expect(s.reps).toBeGreaterThanOrEqual(8)
  })
  it('coarse increment → keep adding reps instead of an infeasible jump', () => {
    const h = [sess('a', [set('a', 10, 12), set('a', 10, 12)])]
    const s = suggestNext(h, 8, 12, 5, NOW) // +50 % jump
    expect(s.kind).toBe('reps')
    expect(s.reason).toBe('increment-too-big')
    expect(s.perSet).toEqual([13, 13])
  })
  it('in range → +1 rep per set below the top', () => {
    const h = [sess('a', [set('a', 60, 11), set('a', 60, 10), set('a', 60, 12)])]
    const s = suggestNext(h, 8, 12, 2.5, NOW)
    expect(s).toMatchObject({ kind: 'reps', weightKg: 60, perSet: [12, 11, 12], reps: 11 })
  })
  it('below range once → hold', () => {
    const h = [sess('a', [set('a', 60, 7), set('a', 60, 8)])]
    expect(suggestNext(h, 8, 12, 2.5, NOW).kind).toBe('hold')
  })
  it('below range twice at same load → deload that actually reduces', () => {
    const h = [sess('b', [set('b', 60, 6)]), sess('a', [set('a', 60, 7)], 5)]
    expect(suggestNext(h, 8, 12, 2.5, NOW)).toMatchObject({ kind: 'deload', weightKg: 52.5 })
    const light = [sess('b', [set('b', 12.5, 6)]), sess('a', [set('a', 12.5, 7)], 5)]
    expect(suggestNext(light, 8, 12, 2.5, NOW).weightKg).toBe(10)
  })
  it('deloadTarget never returns the same load', () => {
    expect(deloadTarget(20, 5)).toBe(15)
    expect(deloadTarget(10, 2)).toBe(8)
    expect(deloadTarget(40, 5)).toBe(35)
  })
  it('break detection', () => {
    const base = [set('a', 100, 10), set('a', 100, 10)]
    expect(suggestNext([sess('a', base, 15)], 8, 12, 2.5, NOW)).toMatchObject({ kind: 'hold', reason: 'break' })
    expect(suggestNext([sess('a', base, 30)], 8, 12, 2.5, NOW)).toMatchObject({ kind: 'deload', weightKg: 90 })
    expect(suggestNext([sess('a', base, 60)], 8, 12, 2.5, NOW)).toMatchObject({ kind: 'deload', weightKg: 80 })
    expect(suggestNext([sess('a', base, 120)], 8, 12, 2.5, NOW)).toMatchObject({ kind: 'deload', weightKg: 70 })
  })
  it('never asks for fewer reps than last time at the same load (sets above the top keep their reps)', () => {
    // Decline press 8–12: 65 × 12, 13, 11, 10 → set 2 stays at 13 (was clamped to 12).
    const h = [sess('a', [set('a', 65, 12), set('a', 65, 13), set('a', 65, 11), set('a', 65, 10)])]
    expect(suggestNext(h, 8, 12, 2.5, NOW)).toMatchObject({ kind: 'reps', weightKg: 65, perSet: [12, 13, 12, 11], reps: 11 })
    // Ab machine 10–15: 40 × 16, 14, 14, 13 → 16, 15, 15, 14.
    const ab = [sess('a', [set('a', 40, 16), set('a', 40, 14), set('a', 40, 14), set('a', 40, 13)])]
    expect(suggestNext(ab, 10, 15, 5, NOW).perSet).toEqual([16, 15, 15, 14])
    // Reps-first (big jump): above the soft cap a set keeps its reps.
    const coarse = [sess('a', [set('a', 10, 12), set('a', 10, 16)])]
    expect(suggestNext(coarse, 8, 12, 5, NOW)).toMatchObject({ kind: 'reps', reason: 'increment-too-big', perSet: [13, 16] })
    // A deload or a break may ask for fewer.
    expect(suggestNext([sess('a', [set('a', 60, 14), set('a', 60, 9)], 30)], 8, 12, 2.5, NOW).perSet).toEqual([8, 8])
  })
  it('mixed loads last time: no load change, every set progresses from its own reps', () => {
    // Pull-ups 5–12: BW × 10, +5 × 8, +5 × 7, +5 × 6, BW × 8, BW × 7, BW × 6, assisted −15 × 8.
    const loads: Array<[number, number]> = [[0, 10], [5, 8], [5, 7], [5, 6], [0, 8], [0, 7], [0, 6], [-15, 8]]
    const h = [sess('a', loads.map(([w, r]) => set('a', w, r)))]
    const s = suggestNext(h, 5, 12, 2.5, NOW)
    expect(s).toMatchObject({ kind: 'reps', mixed: true, weightKg: null, perSet: [11, 9, 8, 7, 9, 8, 7, 9], reps: 7 })
    // Every set at the top: still no load change; the lifter chooses which load to raise.
    const top = [sess('a', [set('a', 100, 5), set('a', 90, 8)])]
    expect(suggestNext(top, 5, 5, 2.5, NOW)).toMatchObject({ kind: 'hold', reason: 'top', mixed: true, perSet: [5, 8] })
    // Below the range: hold at each set's own load, aiming for the bottom of the range.
    const miss = [sess('a', [set('a', 100, 4), set('a', 90, 8)])]
    expect(suggestNext(miss, 5, 8, 2.5, NOW)).toMatchObject({ kind: 'hold', mixed: true, perSet: [5, 8] })
    // Breaks: same loads; a long one trims the reps (never more than last time).
    expect(suggestNext([sess('a', [set('a', 100, 4), set('a', 90, 8)], 15)], 5, 8, 2.5, NOW)).toMatchObject({
      kind: 'hold',
      reason: 'break',
      perSet: [4, 8],
    })
    expect(suggestNext([sess('a', [set('a', 100, 4), set('a', 90, 8)], 40)], 5, 8, 2.5, NOW)).toMatchObject({
      kind: 'deload',
      reason: 'break',
      mixed: true,
      weightKg: null,
      perSet: [4, 5],
    })
  })
  it('drop sets do not make a session "mixed"', () => {
    const h = [sess('a', [set('a', 60, 10), set('a', 60, 9), set('a', 45, 12, 'drop')])]
    expect(suggestNext(h, 8, 12, 2.5, NOW)).toMatchObject({ kind: 'reps', weightKg: 60, perSet: [11, 10] })
  })
  it('repTarget follows the suggestion kind', () => {
    expect(repTarget({ kind: 'reps', weightKg: 60, reps: 9 }, 13, 8, 12)).toBe(13)
    expect(repTarget({ kind: 'reps', weightKg: 60, reps: 9 }, 9, 8, 12)).toBe(10)
    expect(repTarget({ kind: 'hold', weightKg: 60, reps: 8 }, 6, 8, 12)).toBe(8)
    expect(repTarget({ kind: 'weight', weightKg: 62.5, reps: 9 }, 12, 8, 12)).toBe(9)
  })
  it('ignores warm-up sets when finding the working load', () => {
    expect(workingLoad([set('a', 20, 10, 'warmup'), set('a', 60, 8), set('a', 60, 8)])).toBe(60)
  })
})

describe('weight jumps for ranges that top out above 12 reps', () => {
  // The feasibility check reads the performed reps (Epley past 10, up to repsForLoad's 30); the
  // chart's 12-rep e1RM cap used to make every 13+ rep session "infeasible" (reps until repMax + 3).
  it('10–15 at the top → the next weight (leg extension 80 × 15 → 82.5)', () => {
    const h = [sess('a', [set('a', 80, 15), set('a', 80, 15), set('a', 80, 15)])]
    // Reps target predicted from 15 performed reps (≈ 13.6), not the repMin fallback.
    expect(suggestNext(h, 10, 15, 2.5, NOW)).toMatchObject({ kind: 'weight', weightKg: 82.5, reps: 13 })
  })
  it('12–20 at the top with a 1 kg step → 21 kg (lateral raise 20 × 20)', () => {
    const h = [sess('a', [set('a', 20, 20), set('a', 20, 20)])]
    // 20 performed reps predict ≈ 17.6 at +5 %, not the 12 that a 15-rep cap would read.
    expect(suggestNext(h, 12, 20, 1, NOW)).toMatchObject({ kind: 'weight', weightKg: 21, reps: 17 })
  })
  it('15–25 (a custom-exercise preset) at the top → the next weight, not reps until 28', () => {
    // With the estimate capped at 15 reps, no heavier load could ever predict ≥ 15 reps.
    const h = [sess('a', [set('a', 30, 25), set('a', 30, 25)])]
    expect(suggestNext(h, 15, 25, 2.5, NOW)).toMatchObject({ kind: 'weight', weightKg: 32.5, reps: 20 })
    const light = [sess('a', [set('a', 20, 25), set('a', 20, 25)])]
    expect(suggestNext(light, 15, 25, 2.5, NOW)).toMatchObject({ kind: 'weight', weightKg: 22.5, reps: 18 })
    // A jump that costs more than the range (+50 %) still adds reps first.
    const tiny = [sess('a', [set('a', 5, 25), set('a', 5, 25)])]
    expect(suggestNext(tiny, 15, 25, 2.5, NOW)).toMatchObject({ kind: 'reps', reason: 'increment-too-big', perSet: [26, 26] })
  })
  it('8–12 with every set past the top (60 × 13) → 62.5, as at 60 × 12', () => {
    const h = [sess('a', [set('a', 60, 13), set('a', 60, 13), set('a', 60, 13)])]
    expect(suggestNext(h, 8, 12, 2.5, NOW)).toMatchObject({ kind: 'weight', weightKg: 62.5, reps: 11 })
  })
  it('a jump that is still too big keeps adding reps (10–15 at 10 kg × 15, +5 kg)', () => {
    const h = [sess('a', [set('a', 10, 15), set('a', 10, 15)])]
    expect(suggestNext(h, 10, 15, 5, NOW)).toMatchObject({ kind: 'reps', reason: 'increment-too-big', perSet: [16, 16] })
  })
})

describe('barbell deloads never go below the empty bar', () => {
  const bar = { now: NOW, barKg: 20 }
  it('two misses at the empty bar → hold the bar (nothing lighter to load)', () => {
    const h = [sess('b', [set('b', 20, 6), set('b', 20, 5)]), sess('a', [set('a', 20, 7)], 5)]
    expect(suggestNext(h, 8, 12, 2.5, bar)).toMatchObject({ kind: 'hold', weightKg: 20, perSet: [8, 8] })
    // Without a bar (dumbbells, machines, EZ bar) the deload still reduces.
    expect(suggestNext(h, 8, 12, 2.5, NOW)).toMatchObject({ kind: 'deload', reason: 'misses', weightKg: 17.5 })
  })
  it('a deload from just above the bar stops at the bar', () => {
    const h = [sess('b', [set('b', 22.5, 6)]), sess('a', [set('a', 22.5, 7)], 5)]
    expect(suggestNext(h, 8, 12, 2.5, bar)).toMatchObject({ kind: 'deload', reason: 'misses', weightKg: 20 })
  })
  it('after a break: restart no lighter than the bar (OHP 25 kg after 100 days, bench 22.5 kg after 60)', () => {
    expect(suggestNext([sess('a', [set('a', 25, 8)], 100)], 6, 10, 2.5, bar)).toMatchObject({ kind: 'deload', reason: 'break', weightKg: 20, reps: 6 })
    expect(suggestNext([sess('a', [set('a', 22.5, 8)], 60)], 6, 10, 2.5, bar)).toMatchObject({ kind: 'deload', reason: 'break', weightKg: 20 })
    // At the bar the load stays and the reps drop.
    expect(suggestNext([sess('a', [set('a', 20, 10), set('a', 20, 10)], 30)], 6, 10, 2.5, bar)).toMatchObject({
      kind: 'deload',
      reason: 'break',
      weightKg: 20,
      perSet: [6, 6],
    })
    // Heavier loads deload as before.
    expect(suggestNext([sess('a', [set('a', 100, 8)], 30)], 6, 10, 2.5, bar).weightKg).toBe(90)
  })
  it('lb users: the bar is 45 lb', () => {
    const lb = (v: number) => fromDisplay(v, 'lb')
    const at45 = [sess('b', [set('b', lb(45), 5)]), sess('a', [set('a', lb(45), 5)], 5)]
    const s = suggestNext(at45, 6, 10, 2.5, { now: NOW, units: 'lb', barKg: 20 })
    expect(s.kind).toBe('hold')
    expect(Number(formatWeight(s.weightKg, 'lb'))).toBe(45)
    const at55 = [sess('a', [set('a', lb(55), 8)], 100)]
    expect(Number(formatWeight(suggestNext(at55, 6, 10, 2.5, { now: NOW, units: 'lb', barKg: 20 }).weightKg, 'lb'))).toBe(45)
  })
})

describe('lb users get loadable suggestions', () => {
  const lb = (v: number) => fromDisplay(v, 'lb')
  const shown = (kg: number | null) => Number(formatWeight(kg, 'lb'))
  const onGrid = (kg: number | null, step: number) => {
    const v = toDisplay(kg ?? 0, 'lb')
    return Math.abs(v / step - Math.round(v / step)) < 1e-6
  }

  it('135 lb × 10 at the top of 6–10 → 140 lb (not 137.8)', () => {
    const h = [sess('a', [set('a', lb(135), 10), set('a', lb(135), 10), set('a', lb(135), 10)])]
    const s = suggestNext(h, 6, 10, 2.5, { now: NOW, units: 'lb' })
    expect(s.kind).toBe('weight')
    expect(shown(s.weightKg)).toBe(140)
    expect(onGrid(s.weightKg, 5)).toBe(true)
    // kg users keep the kg grid
    expect(suggestNext(h, 6, 10, 2.5, { now: NOW, units: 'kg' }).weightKg).toBe(62.5)
  })

  it('a 1 kg step is a 2.5 lb step; a 5 kg step is 10 lb', () => {
    const h = [sess('a', [set('a', lb(135), 10), set('a', lb(135), 10)])]
    expect(shown(suggestNext(h, 6, 10, 1, { now: NOW, units: 'lb' }).weightKg)).toBe(137.5)
    const m = [sess('a', [set('a', lb(150), 12), set('a', lb(150), 12)])]
    expect(shown(suggestNext(m, 8, 12, 5, { now: NOW, units: 'lb' }).weightKg)).toBe(160)
  })

  it('history logged in kg snaps onto the lb grid', () => {
    const h = [sess('a', [set('a', 60, 12), set('a', 60, 12)])] // 132.3 lb
    const s = suggestNext(h, 8, 12, 2.5, { now: NOW, units: 'lb' })
    expect(shown(s.weightKg)).toBe(135)
  })

  it('deloads land on the lb grid', () => {
    const miss = [sess('b', [set('b', lb(135), 5)]), sess('a', [set('a', lb(135), 5)], 5)]
    const s = suggestNext(miss, 6, 10, 2.5, { now: NOW, units: 'lb' })
    expect(s).toMatchObject({ kind: 'deload', reason: 'misses' })
    expect(shown(s.weightKg)).toBe(120) // not 121.3
    const base = [set('a', lb(225), 5), set('a', lb(225), 5)]
    expect(shown(suggestNext([sess('a', base, 30)], 3, 5, 2.5, { now: NOW, units: 'lb' }).weightKg)).toBe(200)
    expect(shown(deloadTarget(lb(45), 2.5, 0.1, 'lb'))).toBe(40)
    expect(shown(deloadTarget(lb(22.3), 2.5, 0.1, 'lb'))).toBe(15)
  })

  it('suggestNext still accepts a bare clock as the 5th argument', () => {
    const h = [sess('a', [set('a', 60, 12)])]
    expect(suggestNext(h, 8, 12, 2.5, NOW).weightKg).toBe(62.5)
  })
})

describe('inferIncrementKg', () => {
  it('keeps the default while the logged loads sit on its grid', () => {
    expect(inferIncrementKg(2, [12, 14, 16])).toBe(2)
    expect(inferIncrementKg(2.5, [60, 70, 62.5])).toBe(2.5)
    expect(inferIncrementKg(2, [])).toBe(2)
  })
  it('switches to the step nearest the default that holds the loads (12.5 kg dumbbells → 2.5)', () => {
    expect(inferIncrementKg(2, [12.5, 12.5])).toBe(2.5)
    expect(inferIncrementKg(2, [15])).toBe(2.5) // not 5
    expect(inferIncrementKg(2.5, [61.25])).toBe(1.25)
    expect(inferIncrementKg(2.5, [13])).toBe(1)
    // assisted / added bodyweight loads count by size
    expect(inferIncrementKg(2, [-7.5])).toBe(2.5)
  })
  it('works on the lb grid for lb users', () => {
    const lb = (v: number) => fromDisplay(v, 'lb')
    expect(inferIncrementKg(2, [lb(25), lb(30)], 'lb')).toBe(2)
    expect(inferIncrementKg(2, [lb(27.5)], 'lb')).toBe(1)
  })
})

describe('follow-ups: drop sets and light loads', () => {
  const at = (load: number, reps: number, kind: WorkoutSet['kind'] = 'normal', i = 0): WorkoutSet => ({
    id: `s${i}-${load}-${reps}-${kind}`, sessionId: 'x', sessionExerciseId: 'x', exerciseId: 'e', index: i, kind,
    weightKg: load, reps, done: true, completedAt: 1, createdAt: 1,
  })
  const day = 864e5
  const now = Date.UTC(2026, 5, 10, 12)
  const sess = (id: string, daysAgo: number, sets: WorkoutSet[]): SessionSets => ({ sessionId: id, completedAt: now - daysAgo * day, sets })

  it('a second miss deloads even when last-but-one also logged drop sets at another load', () => {
    const miss = () => [at(100, 5, 'normal', 0), at(100, 5, 'normal', 1), at(70, 8, 'drop', 2), at(70, 7, 'drop', 3), at(70, 6, 'drop', 4)]
    const s = suggestNext([sess('b', 2, miss()), sess('a', 5, miss())], 8, 12, 2.5, { now })
    expect(s.kind).toBe('deload')
    expect(s.weightKg).toBe(90)
  })

  it('light lb dumbbells deload on the finest grid, never to zero', () => {
    const lb = (x: number) => fromDisplay(x, 'lb')
    const shown = (kg: number) => Math.round(toDisplay(kg, 'lb') * 100) / 100
    expect(shown(deloadTarget(lb(8), 2, 0.1, 'lb', 'fine'))).toBe(7)
    expect(shown(deloadTarget(lb(5), 2, 0.3, 'lb', 'fine'))).toBe(3)
    expect(deloadTarget(1, 2.5, 0.1, 'kg', 'fine')).toBe(0.5)
    // Nothing lighter to load: it stays.
    expect(shown(deloadTarget(lb(1), 2, 0.1, 'lb', 'fine'))).toBe(1)
    for (let x = 1; x <= 60; x++) expect(deloadTarget(lb(x), 2, 0.3, 'lb', 'fine')).toBeGreaterThan(0)
    for (let x = 0.5; x <= 30; x += 0.5) expect(deloadTarget(x, 2.5, 0.3, 'kg', 'fine')).toBeGreaterThan(0)
  })

  it('a long break on 8 lb dumbbells suggests a lighter pair, not an empty hand', () => {
    const lb = (x: number) => fromDisplay(x, 'lb')
    const s = suggestNext([sess('a', 100, [at(lb(8), 12), at(lb(8), 12)])], 10, 15, 2, { now, units: 'lb', deloadFloor: 'fine' })
    expect(s.kind).toBe('deload')
    expect(s.weightKg).toBeGreaterThan(0)
    expect(Math.round(toDisplay(s.weightKg!, 'lb'))).toBe(5)
  })

  it('added load on a bodyweight exercise deloads back to bodyweight, not to an odd plate', () => {
    const misses = () => [at(2.5, 5, 'normal', 0), at(2.5, 5, 'normal', 1)]
    const kg = suggestNext([sess('b', 2, misses()), sess('a', 5, misses())], 8, 12, 2.5, { now, deloadFloor: 'bodyweight' })
    expect(kg).toMatchObject({ kind: 'deload', reason: 'misses', weightKg: 0 })
    const lb5 = fromDisplay(5, 'lb')
    const lbMiss = () => [at(lb5, 5, 'normal', 0), at(lb5, 5, 'normal', 1)]
    expect(suggestNext([sess('b', 2, lbMiss()), sess('a', 5, lbMiss())], 8, 12, 2.5, { now, units: 'lb', deloadFloor: 'bodyweight' }).weightKg).toBe(0)
    const brk = suggestNext([sess('a', 30, [at(2.5, 10), at(2.5, 10)])], 8, 12, 2.5, { now, deloadFloor: 'bodyweight' })
    expect(brk).toMatchObject({ kind: 'deload', reason: 'break', weightKg: 0 })
    expect(brk.sameLoad).toBeUndefined()
  })

  it('a stack\'s first plate holds on misses and restarts at the same weight after a break', () => {
    const misses = () => [at(2.5, 5, 'normal', 0), at(2.5, 5, 'normal', 1)]
    expect(suggestNext([sess('b', 2, misses()), sess('a', 5, misses())], 8, 12, 2.5, { now }).kind).toBe('hold')
    const brk = suggestNext([sess('a', 30, [at(2.5, 10), at(2.5, 10)])], 8, 12, 2.5, { now })
    expect(brk).toMatchObject({ kind: 'deload', reason: 'break', weightKg: 2.5, reps: 8, sameLoad: true })
    // One step from zero: kg 2.5 / 5 / 10 on their own step, lb 5 / 10 lb on theirs.
    for (const inc of [2.5, 5, 10]) expect(deloadTarget(inc, inc, 0.1, 'kg')).toBe(inc)
    for (const inc of [2.5, 5]) {
      const one = fromDisplay(stepFor('lb', inc), 'lb')
      expect(deloadTarget(one, inc, 0.1, 'lb')).toBe(one)
    }
  })

  it('a barbell at the empty bar restarts at the bar with the reps reset, flagged same-load', () => {
    const brk = suggestNext([sess('a', 30, [at(20, 10), at(20, 10)])], 8, 12, 2.5, { now, barKg: 20 })
    expect(brk).toMatchObject({ kind: 'deload', reason: 'break', weightKg: 20, sameLoad: true })
    const lighter = suggestNext([sess('a', 30, [at(60, 10), at(60, 10)])], 8, 12, 2.5, { now, barKg: 20 })
    expect(lighter.weightKg).toBeLessThan(60)
    expect(lighter.sameLoad).toBeUndefined()
  })

  it('judges "same weight" on the offered load when it was logged in the other unit', () => {
    const lb = (v: number) => fromDisplay(v, 'lb')
    // kg user, empty bar logged as 45 lb (20.41 kg): the 20 kg bar again, reps only — as the hold offers.
    const at45 = (days: number) => [sess('a', days, [at(lb(45), 10), at(lb(45), 10)])]
    expect(suggestNext(at45(30), 8, 12, 2.5, { now, barKg: 20 })).toMatchObject({ kind: 'deload', weightKg: 20, sameLoad: true })
    expect(suggestNext(at45(15), 8, 12, 2.5, { now, barKg: 20 })).toMatchObject({ kind: 'hold', weightKg: 20 })
    // Two misses there have nothing lighter on the bar either: a hold, not a "deload" to 20 kg.
    const miss = [sess('b', 2, [at(lb(45), 6), at(lb(45), 6)]), sess('a', 5, [at(lb(45), 6), at(lb(45), 6)])]
    expect(suggestNext(miss, 8, 12, 2.5, { now, barKg: 20 }).kind).toBe('hold')
    // lb user, a first plate logged as 5 kg on a 10 lb stack: offered 10 lb now and after a break.
    const plate = suggestNext([sess('a', 30, [at(5, 10), at(5, 10)])], 8, 12, 5, { now, units: 'lb', deloadFloor: 'hold' })
    expect(plate).toMatchObject({ kind: 'deload', sameLoad: true })
    expect(Number(formatWeight(plate.weightKg, 'lb'))).toBe(10)
  })

  it('lb users: an empty bar logged in kg is offered as the 45 lb bar, never 42.5', () => {
    const at20 = (days: number) => [sess('a', days, [at(20, 10), at(20, 10)])]
    const opts = { now, units: 'lb' as const, barKg: 20 }
    for (const days of [2, 15, 30]) {
      const s = suggestNext(at20(days), 8, 12, 2.5, opts)
      expect(Number(formatWeight(s.weightKg, 'lb'))).toBe(45)
    }
    expect(suggestNext(at20(30), 8, 12, 2.5, opts)).toMatchObject({ kind: 'deload', sameLoad: true })
    // A load under the bar (a lighter bar of the lifter's own) is not lifted to it.
    const at15 = suggestNext([sess('a', 2, [at(15, 10), at(15, 10)])], 8, 12, 2.5, opts)
    expect(Number(formatWeight(at15.weightKg, 'lb'))).toBeLessThan(45)
  })
})
