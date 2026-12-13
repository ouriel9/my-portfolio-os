import { beforeEach, describe, expect, it } from 'vitest'
import { FormaDB } from './db'
import { clampEffort, effortWord, isEffort, sessionLoad, setSessionEffort } from './effort'

describe('session effort 0–10 (CR-10, never the set RPE)', () => {
  it('clamps and rounds; null for nothing', () => {
    expect(clampEffort(7.4)).toBe(7)
    expect(clampEffort(12)).toBe(10)
    expect(clampEffort(-1)).toBe(0)
    expect(clampEffort(null)).toBeNull()
    expect(clampEffort(NaN)).toBeNull()
    expect(clampEffort('5')).toBeNull()
  })
  it('isEffort accepts whole 0–10 only', () => {
    expect([0, 5, 10].every(isEffort)).toBe(true)
    expect([-1, 11, 5.5, null, undefined, '5'].some(isEffort)).toBe(false)
  })
  it('the anchor words, in both languages; none between anchors', () => {
    expect(effortWord(0, 'he')).toBe('מנוחה')
    expect(effortWord(7, 'en')).toBe('very hard')
    expect(effortWord(10, 'he')).toBe('מרבי')
    expect(effortWord(4, 'en')).toBeNull()
    expect(effortWord(null, 'en')).toBeNull()
  })
  it('Foster load = effort × minutes; never imputed', () => {
    expect(sessionLoad(5, 3600)).toBe(300)
    expect(sessionLoad(null, 3600)).toBeNull()
    expect(sessionLoad(5, 0)).toBeNull()
  })
})

describe('setSessionEffort (the lifting finish sheet)', () => {
  let d: FormaDB
  let i = 0
  beforeEach(async () => {
    d = new FormaDB(`effort-${i++}`)
    await d.open()
    await d.sessions.add({ id: 's1', programId: null, workoutId: null, title: 'A', startedAt: 1, endedAt: 2, exercises: [] })
  })
  it('saves a clamped value and clears with null', async () => {
    expect(await setSessionEffort('s1', 8.6, d)).toBe(9)
    expect((await d.sessions.get('s1'))!.effort).toBe(9)
    await setSessionEffort('s1', null, d)
    expect((await d.sessions.get('s1'))!.effort).toBeNull()
  })
})
