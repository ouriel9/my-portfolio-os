import { afterEach, describe, expect, it } from 'vitest'
import type { SessionMetrics } from '@/core/types'
import type { WatchAppStatus } from '@/native/watchMetrics'
import { doneHrFrom, focusLiveFrom, noteWatchRead, noteWatchUpdate, recState, resetWatchLive, watchLiveValue, watchState, type FocusLiveInput } from './watchLive'

const T = 1_700_000_000_000
const Z = [95, 114, 133, 152, 171, 190]
const app = (o: Partial<WatchAppStatus> = {}): WatchAppStatus => ({ known: true, appOpen: false, watchApp: 'v3', openRequest: null, ...o })
const watchMetrics = (parts: NonNullable<SessionMetrics['garmin']>['parts'], extra: Partial<SessionMetrics> = {}): SessionMetrics => ({
  source: 'watch',
  zones: Z,
  garmin: { recorded: true, saved: null, segments: parts?.length ?? 0, parts },
  ...extra,
})
const base = (o: Partial<FocusLiveInput> = {}): FocusLiveInput => ({
  now: T + 600_000,
  series: null,
  event: null,
  metrics: undefined,
  maxHr: null,
  kg: 80,
  restSet: null,
  expectRecording: true,
  app: null,
  ...o,
})

afterEach(() => resetWatchLive())

describe('the event store', () => {
  it('keeps the newest heart rate; a new segment starts without a recording state; a late older segment is ignored', () => {
    noteWatchUpdate({ sid: 's', g: 1, at: 10, bpm: 120, kcal: 5, rec: 'started' })
    noteWatchUpdate({ sid: 's', g: 1, at: 15, bpm: null, kcal: 6, rec: null })
    expect(watchLiveValue('s')).toEqual({ sid: 's', g: 1, bpm: 120, bpmAt: 10, rec: 'started', recAt: 10 })
    noteWatchUpdate({ sid: 's', g: 2, at: 20, bpm: 130, kcal: 1, rec: null })
    expect(watchLiveValue('s')).toMatchObject({ g: 2, bpm: 130, rec: null })
    noteWatchUpdate({ sid: 's', g: 1, at: 25, bpm: 99, kcal: 1, rec: 'saved' })
    expect(watchLiveValue('s')).toMatchObject({ g: 2, bpm: 130 })
    expect(watchLiveValue('other')).toBeNull()
  })

  it('a read seeds what the store has not seen', () => {
    noteWatchRead({ sid: 's', lines: [], segments: [], latest: { at: 50, g: 1, bpm: 110, kcal: 3 }, rec: { t: 'rec', n: 1, g: 1, st: 'started', at: 40 }, upTo: 0 })
    expect(watchLiveValue('s')).toMatchObject({ bpm: 110, bpmAt: 50, rec: 'started' })
    noteWatchRead({ sid: 's', lines: [], segments: [], latest: { at: 30, g: 1, bpm: 90, kcal: 1 }, rec: null, upTo: 0 })
    expect(watchLiveValue('s')).toMatchObject({ bpm: 110 })
  })
})

describe('the watch strip state', () => {
  it('waiting only while a recording is expected, a watch is known and the app is silent', () => {
    expect(watchState(base({ app: app() }))).toBe('waiting')
    expect(watchState(base({ app: app(), expectRecording: false }))).toBeNull() // option ד: Garmin Strength
    expect(watchState(base({ app: app({ known: false }) }))).toBeNull()
    expect(watchState(base({ app: app({ appOpen: true }) }))).toBeNull()
    expect(watchState(base({ app: app({ appOpen: null }) }))).toBeNull() // an older native build
    expect(watchState(base({ app: null }))).toBeNull()
    // Heart rate streaming means the app is open, whatever the last poll said.
    const now = T + 600_000
    expect(watchState(base({ app: app(), event: { sid: 's', g: 1, bpm: 120, bpmAt: now - 3000, rec: null, recAt: null } }))).toBeNull()
  })

  it('recording after started; failed after failed; nothing once saved', () => {
    expect(watchState(base({ app: app(), metrics: watchMetrics([{ g: 1, st: 'started' }]) }))).toBe('recording')
    expect(watchState(base({ app: app(), metrics: watchMetrics([{ g: 1, st: 'failed' }]) }))).toBe('failed')
    expect(watchState(base({ app: app(), metrics: watchMetrics([{ g: 1, st: 'saved' }]) }))).toBeNull()
    // The event of a newer segment wins; a stored save of the same segment beats an older 'started'.
    expect(recState(watchMetrics([{ g: 1, st: 'saved' }]), { sid: 's', g: 2, bpm: null, bpmAt: null, rec: 'started', recAt: 1 })).toBe('started')
    expect(recState(watchMetrics([{ g: 1, st: 'saved' }]), { sid: 's', g: 1, bpm: null, bpmAt: null, rec: 'started', recAt: 1 })).toBe('saved')
    expect(recState(undefined, { sid: 's', g: 1, bpm: null, bpmAt: null, rec: 'failed', recAt: 1 })).toBe('failed')
  })
})

describe('focusLiveFrom', () => {
  const now = T + 600_000
  // 1 Hz from 5 minutes ago: 140 during the set, then falling.
  const series = { t0: now - 300_000, stepSec: 1, bpm: Array.from({ length: 300 }, (_, i) => (i < 200 ? 100 : i < 240 ? 150 : 150 - (i - 240))) }

  it('the newest heart rate, its zone from the watch, the active kcal', () => {
    const l = focusLiveFrom(base({ series, metrics: watchMetrics([{ g: 1, st: 'started', kc: 100, sec: 1800 }]) }))!
    expect(l).toMatchObject({ hr: 91, hrAt: now - 1000, kcal: 60, watch: 'recording' })
    // 91 is under zone 1 (95): no zone.
    expect(l.zone).toBeNull()
    const l2 = focusLiveFrom(base({ series, event: { sid: 's', g: 1, bpm: 160, bpmAt: now - 500, rec: null, recAt: null }, metrics: watchMetrics([{ g: 1, st: 'started' }]) }))!
    expect(l2).toMatchObject({ hr: 160, hrAt: now - 500, zone: 4 })
    expect(l2.kcal).toBeNull()
  })

  it('profile zones when the watch sent none', () => {
    const l = focusLiveFrom(base({ series, maxHr: 180, metrics: undefined }))!
    expect(l.zone).toBe(1) // 91 of 180 = 51 %
  })

  it('REST: recovery from the set peak to now, and the sparkline', () => {
    const l = focusLiveFrom(base({ series, restSet: { startedAt: now - 100_000, completedAt: now - 60_000 } }))!
    expect(l.recovery).toEqual({ from: 150, to: 91 })
    expect(l.spark!.length).toBeGreaterThan(10)
    // A fresher event replaces the newest reading.
    const l2 = focusLiveFrom(base({ series, restSet: { startedAt: now - 100_000, completedAt: now - 60_000 }, event: { sid: 's', g: 1, bpm: 88, bpmAt: now, rec: null, recAt: null } }))!
    expect(l2.recovery).toEqual({ from: 150, to: 88 })
    expect(focusLiveFrom(base({ series }))!.recovery).toBeNull()
  })

  it('nothing to draw: null', () => {
    expect(focusLiveFrom(base({ expectRecording: false }))).toBeNull()
    expect(focusLiveFrom(base({ app: app() }))).toMatchObject({ watch: 'waiting', hr: null, kcal: null })
  })
})

describe('doneHrFrom', () => {
  it('the watch summary: avg, max, active kcal; nothing for an import or without heart rate', () => {
    expect(doneHrFrom(watchMetrics([{ g: 1, kc: 300, sec: 3600 }], { hrAvg: 121.4, hrMax: 168 }), 80, 'Garmin')).toEqual({ avg: 121, max: 168, kcal: 220, source: 'Garmin' })
    expect(doneHrFrom(watchMetrics([{ g: 1 }], { hrAvg: 121, hrMax: 168 }), 80, 'Garmin')).toMatchObject({ kcal: null })
    expect(doneHrFrom({ source: 'health-connect', hrAvg: 100, hrMax: 150 }, 80, 'x')).toBeNull()
    expect(doneHrFrom(watchMetrics([{ g: 1, kc: 10 }]), 80, 'x')).toBeNull()
  })
})
