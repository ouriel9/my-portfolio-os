/**
 * V3-WORKOUT-UX §3.16: the "+" sheet's remembered "Log | Start now", "Repeat last", and the log
 * form's duration chips.
 */
import { afterEach, describe, expect, it } from 'vitest'
import type { Activity } from '@/core/types'
import { newDraft } from './draft'
import { durationChips, durationPresets, lastRepeatable } from './recent'
import { loadSheetMode, parseSheetMode, saveSheetMode, SHEET_MODE_KEY } from './sheetMode'

const H = 3_600_000
const act = (over: Partial<Activity>): Activity =>
  ({
    id: Math.random().toString(36).slice(2),
    type: 'tennis',
    startedAt: 0,
    endedAt: H,
    durationSec: 3600,
    source: 'manual',
    createdAt: 0,
    updatedAt: 0,
    ...over,
  }) as Activity

describe('lastRepeatable', () => {
  it('is the newest finished stand-alone entry, with its choices and whole-minute duration', () => {
    const list = [
      act({ type: 'run', startedAt: 1 * H, durationSec: 1800 }),
      act({ type: 'tennis', variant: 'singles', mode: 'match', startedAt: 5 * H, durationSec: 5410 }),
      act({ type: 'treadmill', startedAt: 9 * H, durationSec: 600, sessionId: 's1' }), // a linked warm-up
      act({ type: 'run', startedAt: 12 * H, endedAt: null as unknown as number }), // live
    ]
    expect(lastRepeatable(list)).toEqual({ type: 'tennis', label: null, variant: 'singles', mode: 'match', intensity: null, durationSec: 5400 })
  })
  it('keeps the label of an "other" entry', () => {
    expect(lastRepeatable([act({ type: 'other', label: ' Yoga ', intensity: 'moderate' })])).toMatchObject({ type: 'other', label: 'Yoga', intensity: 'moderate' })
  })
  it('is null with nothing finished', () => {
    expect(lastRepeatable([])).toBeNull()
    expect(lastRepeatable([act({ sessionId: 's' })])).toBeNull()
  })
})

describe('durationChips', () => {
  it('the last duration first, then the presets, without repeats', () => {
    expect(durationChips(5400, durationPresets('tennis'))).toEqual([5400, 3600, 7200])
    expect(durationChips(4500, durationPresets('tennis'))).toEqual([4500, 3600, 5400, 7200])
    expect(durationChips(null, durationPresets('tennis'))).toEqual([3600, 5400, 7200])
  })
  it('rounds the last one to whole minutes and skips one under a minute', () => {
    expect(durationChips(2729, durationPresets('run'))).toEqual([2700, 1800, 3600])
    expect(durationChips(30, durationPresets('jump-rope'))).toEqual([300, 600, 900])
  })
})

describe('newDraft with "Repeat last"', () => {
  it('fills the choices and the duration; the start follows the duration back from now', () => {
    const now = Date.UTC(2026, 11, 13, 18)
    const d = newDraft('tennis', { now, repeat: { variant: 'doubles', mode: 'practice', intensity: null, durationSec: 5400 } })
    expect(d).toMatchObject({ variant: 'doubles', mode: 'practice', durationSec: 5400, startedAt: now - 5400 * 1000, startTouched: false })
  })
  it('a missing choice falls back to the last tennis one', () => {
    const recent = [act({ variant: 'singles', mode: 'match', startedAt: 1 })]
    const d = newDraft('tennis', { recent, repeat: { variant: null, mode: null, intensity: null, durationSec: null } })
    expect(d).toMatchObject({ variant: 'singles', mode: 'match', durationSec: null })
  })
})

describe('the remembered "Log | Start now"', () => {
  afterEach(() => localStorage.clear())
  it('opens on Log until Start is picked, then remembers it', () => {
    expect(loadSheetMode()).toBe('log')
    saveSheetMode('start')
    expect(localStorage.getItem(SHEET_MODE_KEY)).toBe('start')
    expect(loadSheetMode()).toBe('start')
    saveSheetMode('log')
    expect(loadSheetMode()).toBe('log')
  })
  it('anything unknown reads as Log', () => {
    expect(parseSheetMode('later')).toBe('log')
    expect(parseSheetMode(null)).toBe('log')
  })
})
