import { describe, expect, it } from 'vitest'
import { DEFAULT_SET_SEC, estimateEnd, historySetSec, plannedEnd, roundToMinute, stableEnd, typicalSetSec, type EtaSet } from './endEstimate'

const T0 = new Date(2026, 11, 16, 18, 0, 0).getTime()
const sec = (n: number) => n * 1000
const set = (p: Partial<EtaSet> = {}): EtaSet => ({ done: false, restSec: 90, ...p })
const doneSet = (start: number, lengthSec: number, restSec = 90): EtaSet => ({
  done: true,
  restSec,
  startedAt: start,
  completedAt: start + sec(lengthSec),
})

describe('typicalSetSec', () => {
  it("takes this workout's median once two sets are timed", () => {
    expect(typicalSetSec([doneSet(T0, 30), doneSet(T0 + sec(200), 50), doneSet(T0 + sec(400), 40)])).toBe(40)
    expect(typicalSetSec([doneSet(T0, 30), doneSet(T0 + sec(200), 50)], 90)).toBe(40)
  })
  it('falls back to history, then to one own set, then to the default', () => {
    expect(typicalSetSec([doneSet(T0, 30)], 45)).toBe(45)
    expect(typicalSetSec([doneSet(T0, 30)], null)).toBe(30)
    expect(typicalSetSec([set(), set()], null)).toBe(DEFAULT_SET_SEC)
  })
  it('ignores sets without a start, and implausible lengths', () => {
    const noStart: EtaSet = { done: true, restSec: 90, completedAt: T0 }
    expect(typicalSetSec([noStart, doneSet(T0, 2), doneSet(T0, 900)], null)).toBe(DEFAULT_SET_SEC)
    expect(typicalSetSec([], 1000)).toBe(DEFAULT_SET_SEC)
  })
})

describe('estimateEnd', () => {
  it('is null when nothing is left', () => {
    expect(estimateEnd({ now: T0, sets: [doneSet(T0, 30)] })).toBeNull()
    expect(estimateEnd({ now: T0, sets: [set({ skipped: true })] })).toBeNull()
  })
  it('adds every remaining set and the rests between them (none after the last)', () => {
    // 3 sets × 40 s + 2 rests × 90 s = 300 s.
    expect(estimateEnd({ now: T0, sets: [set(), set(), set()] })).toBe(T0 + sec(300))
  })
  it("uses this workout's pace and each exercise's own rest", () => {
    const sets = [doneSet(T0, 30), doneSet(T0 + sec(150), 50), set({ restSec: 60 }), set({ restSec: 120 })]
    // 2 × 40 s + the 60 s rest after the first remaining set.
    expect(estimateEnd({ now: T0 + sec(300), sets })).toBe(T0 + sec(300) + sec(140))
  })
  it('counts what is left of the rest running now', () => {
    expect(estimateEnd({ now: T0, sets: [set()], restLeftSec: 45 })).toBe(T0 + sec(45 + 40))
  })
  it('counts only what is left of the set being worked now', () => {
    const now = T0 + sec(25)
    expect(estimateEnd({ now, sets: [set({ startedAt: T0 })] })).toBe(now + sec(15))
    // Longer than typical: nothing left of it, never negative.
    expect(estimateEnd({ now: T0 + sec(100), sets: [set({ startedAt: T0 })] })).toBe(T0 + sec(100))
  })
  it("counts a timed set's planned hold", () => {
    expect(estimateEnd({ now: T0, sets: [set({ targetSec: 60 })] })).toBe(T0 + sec(60))
  })
  it('caps a rest typo', () => {
    expect(estimateEnd({ now: T0, sets: [set({ restSec: 5000 }), set()] })).toBe(T0 + sec(40 + 600 + 40))
  })
  it('moves with sets added or removed', () => {
    const before = estimateEnd({ now: T0, sets: [set(), set()] })!
    const after = estimateEnd({ now: T0, sets: [set(), set(), set()] })!
    expect(after - before).toBe(sec(40 + 90))
  })
})

describe('stableEnd', () => {
  const at = (h: number, m: number, s = 0) => new Date(2026, 11, 16, h, m, s).getTime()
  it('rounds to the minute the first time', () => {
    expect(stableEnd(null, at(19, 51, 31))).toBe(at(19, 52))
    expect(stableEnd(null, at(19, 51, 29))).toBe(at(19, 51))
  })
  it('keeps the shown minute while the estimate stays within a minute of it', () => {
    expect(stableEnd(at(19, 52), at(19, 52, 59))).toBe(at(19, 52))
    expect(stableEnd(at(19, 52), at(19, 51, 1))).toBe(at(19, 52))
  })
  it('moves once the estimate is a minute or more away', () => {
    expect(stableEnd(at(19, 52), at(19, 53, 0))).toBe(at(19, 53))
    expect(stableEnd(at(19, 52), at(19, 49, 40))).toBe(at(19, 50))
  })
  it('clears with the estimate', () => {
    expect(stableEnd(at(19, 52), null)).toBeNull()
  })
})

describe('plannedEnd and the history pace', () => {
  it('adds the typical minutes to now, to the minute', () => {
    expect(plannedEnd(T0 + sec(20), 85)).toBe(roundToMinute(T0 + 85 * 60_000))
    expect(plannedEnd(T0, null)).toBeNull()
    expect(plannedEnd(T0, 0)).toBeNull()
  })
  it('needs three timed sets of history', () => {
    expect(historySetSec([doneSet(T0, 30), doneSet(T0, 40)])).toBeNull()
    expect(historySetSec([doneSet(T0, 30), doneSet(T0, 40), doneSet(T0, 60)])).toBe(40)
  })
})
