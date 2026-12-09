import { describe, expect, it } from 'vitest'
import type { SessionMetrics } from '@/core/types'
import { hrStrings } from '../hrStrings'
import { recordingOutcome } from './recordingOutcome'

const on = { garminRecord: true }
const off = { garminRecord: false }
const watch = (garmin?: SessionMetrics['garmin']): { metrics: SessionMetrics } => ({ metrics: { source: 'watch', ...(garmin ? { garmin } : {}) } })

describe('recordingOutcome (V3 row 19)', () => {
  it('saved: every segment is in Garmin Connect', () => {
    expect(recordingOutcome(watch({ recorded: true, saved: true, segments: 1, parts: [{ g: 1, st: 'saved' }] }), on)).toEqual({ kind: 'saved' })
  })
  it('parts: the watch restarted its recording', () => {
    expect(recordingOutcome(watch({ recorded: true, saved: true, segments: 2, parts: [{ g: 1, st: 'saved' }, { g: 2, st: 'saved' }] }), on)).toEqual({ kind: 'parts', n: 2 })
  })
  it('failed: a segment failed or was discarded', () => {
    expect(recordingOutcome(watch({ recorded: false, saved: false, segments: 1, parts: [{ g: 1, st: 'failed' }] }), on)).toEqual({ kind: 'failed' })
    expect(recordingOutcome(watch({ recorded: true, saved: false, segments: 2, parts: [{ g: 1, st: 'saved' }, { g: 2, st: 'discarded' }] }), on)).toEqual({ kind: 'failed' })
  })
  it('notRecorded: the watch was there, recording was wanted, nothing was recorded', () => {
    expect(recordingOutcome(watch(), on)).toEqual({ kind: 'notRecorded' })
    expect(recordingOutcome(watch({ recorded: false, saved: null, segments: 0 }), on)).toEqual({ kind: 'notRecorded' })
  })
  it('says nothing without a watch, when recording was switched off, or while a segment is open', () => {
    expect(recordingOutcome({ metrics: undefined }, on)).toBeNull()
    expect(recordingOutcome({ metrics: { source: 'health-connect' } }, on)).toBeNull()
    expect(recordingOutcome(watch(), off)).toBeNull()
    expect(recordingOutcome(watch({ recorded: true, saved: null, segments: 1, parts: [{ g: 1, st: 'started' }] }), on)).toBeNull()
  })
})

describe('recording outcome strings', () => {
  it('has the four lines in both languages (D14: no personal address)', () => {
    expect(hrStrings.he.outcomeSaved).toBe('נשמר ב-Garmin\u00a0Connect')
    expect(hrStrings.he.outcomeParts(2)).toBe('נשמר בשני חלקים')
    expect(hrStrings.he.outcomeParts(3)).toBe('נשמר ב-3 חלקים')
    expect(hrStrings.he.outcomeFailed).toBe('ההקלטה בשעון נכשלה')
    expect(hrStrings.he.outcomeNone).toBe('לא הוקלט בשעון')
    expect(hrStrings.en.outcomeParts(2)).toBe('Saved in 2 parts')
  })
})
