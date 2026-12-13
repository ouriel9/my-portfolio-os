import { describe, expect, it } from 'vitest'
import {
  candidateFromHealthConnect,
  combinedHeartRate,
  HC_SEGMENT_PAUSE,
  HC_TYPE,
  hcMovingSec,
  heartRateSummary,
  HR_FILL_GAP_SEC,
  HR_FILL_MAX_SEC,
  hrFillGapSec,
  IMPORT_LABELS,
  mapFitSport,
  mapHealthConnectType,
  resampleHeartRate,
  zoneMaxHr,
  zoneProfile,
  zoneSeconds,
} from './importMap'

describe('Health Connect mapping (§7.5 table)', () => {
  it('maps the table rows', () => {
    expect(mapHealthConnectType(56)).toEqual({ kind: 'activity', type: 'run' })
    expect(mapHealthConnectType(57)).toEqual({ kind: 'activity', type: 'treadmill' })
    expect(mapHealthConnectType(76)).toEqual({ kind: 'activity', type: 'tennis' })
    expect(mapHealthConnectType(0)).toMatchObject({ kind: 'activity', type: null })
    expect(mapHealthConnectType(36)).toMatchObject({ kind: 'activity', type: null, label: IMPORT_LABELS.hiit })
    expect(mapHealthConnectType(71)).toEqual({ kind: 'stretch', type: 'other', label: IMPORT_LABELS.stretching })
    expect(mapHealthConnectType(83)).toEqual({ kind: 'stretch', type: 'other', label: IMPORT_LABELS.yoga })
    expect(mapHealthConnectType(79)).toEqual({ kind: 'walk', type: 'other', label: IMPORT_LABELS.walk })
    expect(mapHealthConnectType(70)).toEqual({ kind: 'strength', type: 'other', label: IMPORT_LABELS.strength })
    expect(mapHealthConnectType(81).kind).toBe('strength')
  })

  it('other Health Connect types are "other" with a label; unknown numbers a generic workout', () => {
    expect(mapHealthConnectType(HC_TYPE.BIKING)).toEqual({ kind: 'activity', type: 'other', label: IMPORT_LABELS.cycling })
    expect(mapHealthConnectType(HC_TYPE.SWIMMING_POOL).label).toEqual(IMPORT_LABELS.pool)
    expect(mapHealthConnectType(9999)).toMatchObject({ kind: 'activity', type: null, label: IMPORT_LABELS.workout })
    expect(IMPORT_LABELS.strength.he).toBe('כוח (Garmin)')
  })
})

describe('FIT sport mapping (§7.1 read backwards)', () => {
  it('maps sport and sub-sport', () => {
    expect(mapFitSport(1, 0)).toEqual({ kind: 'activity', type: 'run' })
    expect(mapFitSport(1, 1)).toEqual({ kind: 'activity', type: 'treadmill' })
    expect(mapFitSport(1, 45)).toMatchObject({ type: 'treadmill' })
    expect(mapFitSport(8, 0)).toEqual({ kind: 'activity', type: 'tennis' })
    expect(mapFitSport(64, 0)).toEqual({ kind: 'activity', type: 'tennis' })
    expect(mapFitSport(64, 85)).toEqual({ kind: 'activity', type: 'other', label: IMPORT_LABELS.padel })
    expect(mapFitSport(84, 0)).toEqual({ kind: 'activity', type: 'jump-rope' })
    expect(mapFitSport(10, 20).kind).toBe('strength')
    expect(mapFitSport(10, 19).kind).toBe('stretch')
    expect(mapFitSport(86, 0).kind).toBe('stretch')
    expect(mapFitSport(11, 0).kind).toBe('walk')
    expect(mapFitSport(10, 26)).toMatchObject({ type: null, label: IMPORT_LABELS.cardio })
    expect(mapFitSport(2, 6)).toEqual({ kind: 'activity', type: 'other', label: IMPORT_LABELS.indoorCycling })
    expect(mapFitSport(254, 0)).toMatchObject({ type: null })
  })
})

describe('moving time and heart rate', () => {
  const S = 1_000_000
  it('pause segments leave the moving time, overlaps counted once, rest segments stay', () => {
    expect(hcMovingSec(S, S + 600_000)).toBe(600)
    const segs = [
      { start: S + 100_000, end: S + 160_000, type: HC_SEGMENT_PAUSE },
      { start: S + 150_000, end: S + 200_000, type: HC_SEGMENT_PAUSE },
      { start: S + 300_000, end: S + 400_000, type: 44 },
      { start: S - 50_000, end: S + 10_000, type: HC_SEGMENT_PAUSE },
    ]
    expect(hcMovingSec(S, S + 600_000, segs)).toBe(600 - 100 - 10)
  })

  it('resampling: 1 Hz, short gaps filled, long gaps and implausible values left empty', () => {
    const hr = resampleHeartRate(
      [
        { t: S, bpm: 100 },
        { t: S + 4000, bpm: 108 },
        { t: S + 30_000, bpm: 140 },
        { t: S + 31_000, bpm: 400 },
        { t: S + 32_000, bpm: 10 },
      ],
      S,
      S + 35_000,
    )!
    expect(hr.t0).toBe(S)
    expect(hr.bpm).toHaveLength(35)
    expect(hr.bpm.slice(0, 5)).toEqual([100, 102, 104, 106, 108])
    expect(hr.bpm.slice(5, 30).every((x) => x === 0)).toBe(true)
    expect(hr.bpm[30]).toBe(140)
    expect(hr.bpm[31]).toBe(0)
    expect(resampleHeartRate([], S, S + 1000)).toBeNull()
    expect(resampleHeartRate([{ t: S, bpm: 300 }], S, S + 1000)).toBeNull()
    expect(heartRateSummary([0, 100, 120, 0])).toEqual({ avg: 110, max: 120 })
    expect(heartRateSummary([0])).toBeNull()
  })

  it('the fill follows the series’ own spacing: 10 s for 1 s readings, 2.5 spacings for a sparser one, at most 60 s', () => {
    const every = (sec: number, n: number) => Array.from({ length: n }, (_, i) => S + i * sec * 1000)
    expect(hrFillGapSec([])).toBe(HR_FILL_GAP_SEC)
    expect(hrFillGapSec([S])).toBe(HR_FILL_GAP_SEC)
    expect(hrFillGapSec(every(1, 60))).toBe(10)
    expect(hrFillGapSec(every(5, 60))).toBe(13)
    expect(hrFillGapSec(every(15, 60))).toBe(38)
    expect(hrFillGapSec(every(30, 60))).toBe(HR_FILL_MAX_SEC)
    // the typical step is the lower median: a few long holes do not stretch it
    expect(hrFillGapSec([S, S + 1000, S + 2000, S + 3000, S + 63_000, S + 123_000])).toBe(10)
    expect(hrFillGapSec([S, S + 4000, S + 30_000])).toBe(10)
  })

  it('resampling a Health Connect series with a reading every 15 s: the steps are filled, a 2-minute hole is not', () => {
    const t = [0, 15, 30, 45, 60, 180, 195].map((s) => S + s * 1000)
    const bpm = [120, 135, 150, 150, 120, 130, 160]
    const hr = resampleHeartRate(
      t.map((x, i) => ({ t: x, bpm: bpm[i] })),
      S,
      S + 200_000,
    )!
    expect(hr.bpm.slice(0, 61).every((x) => x > 0)).toBe(true)
    expect(hr.bpm.slice(13, 18)).toEqual([133, 134, 135, 136, 137])
    expect(hr.bpm.slice(61, 180).every((x) => x === 0)).toBe(true)
    expect(hr.bpm.slice(180, 196).every((x) => x > 0)).toBe(true)
    expect(hr.bpm[196]).toBe(0)
  })

  it('combined view: watch segments first, segment 0 only fills their gaps (X17)', () => {
    const c = combinedHeartRate([
      { segment: 0, t0: S, stepSec: 1, bpm: [90, 91, 92, 93, 94, 95] },
      { segment: 1, t0: S + 1000, stepSec: 1, bpm: [120, 0, 122] },
      { segment: 2, t0: S + 3000, stepSec: 1, bpm: [130] },
    ])!
    expect(c).toEqual({ t0: S, bpm: [90, 120, 92, 130, 94, 95] })
    expect(combinedHeartRate([])).toBeNull()
  })

  it('zones: profile maximum, else Tanaka from the birth year, else none', () => {
    const now = Date.UTC(2026, 11, 9)
    expect(zoneMaxHr({ maxHr: 185 }, now)).toBe(185)
    expect(zoneMaxHr({ birthYear: 1996 }, now)).toBe(Math.round(208 - 0.7 * 30))
    expect(zoneMaxHr({}, now)).toBeNull()
    expect(zoneSeconds([0, 90, 100, 120, 140, 160, 180], 200)).toEqual([1, 1, 1, 1, 1])
  })

  it('W3-A17: both resting and maximum set (the lifter\'s own): reserve zones; an estimated maximum, or no rest, stays on the maximum', () => {
    const now = Date.UTC(2026, 11, 9)
    expect(zoneProfile({ maxHr: 190, restingHr: 60 }, now)).toEqual({ maxHr: 190, restingHr: 60 })
    expect(zoneProfile({ maxHr: 190 }, now)).toEqual({ maxHr: 190, restingHr: null })
    expect(zoneProfile({ birthYear: 1996, restingHr: 60 }, now)).toEqual({ maxHr: 187, restingHr: null })
    expect(zoneProfile({}, now)).toEqual({ maxHr: null, restingHr: null })
    // Garmin's resting value of the day counts when the profile has none, under the same rule
    expect(zoneProfile({ maxHr: 190 }, now, 52)).toEqual({ maxHr: 190, restingHr: 52 })
    expect(zoneProfile({ maxHr: 190, restingHr: 60 }, now, 52)).toEqual({ maxHr: 190, restingHr: 60 })
    expect(zoneProfile({ birthYear: 1996 }, now, 52)).toEqual({ maxHr: 187, restingHr: null })
    expect(zoneProfile({ maxHr: 190 }, now, null)).toEqual({ maxHr: 190, restingHr: null })
    // Bounds 125 / 138 / 151 / 164 / 177 for rest 60, max 190.
    expect(zoneSeconds([100, 125, 140, 160, 170, 185], 190, 60)).toEqual([1, 1, 1, 1, 1])
    expect(zoneSeconds([100, 125, 140, 160, 170, 185], 190)).toEqual([1, 1, 1, 2, 1])
  })
})

describe('a Health Connect session as a candidate', () => {
  const S = Date.UTC(2026, 10, 10, 6, 0)
  it('keys by record id, raw kcal, moving time, heart rate summary', () => {
    const c = candidateFromHealthConnect(
      { id: 'abc-123', start: S, end: S + 1800_000, type: 56, title: ' Morning Run ', segments: [{ start: S + 600_000, end: S + 660_000, type: HC_SEGMENT_PAUSE }] },
      { hr: { t: [S, S + 2000, S + 4000], bpm: [120, 130, 140] }, kcalTotal: 320.4, kcalActive: 250.6, distanceM: 5012.7, speedMps: 2.9 },
    )
    expect(c).toMatchObject({
      key: 'hc:abc-123',
      source: 'health-connect',
      kind: 'activity',
      type: 'run',
      startedAt: S,
      endedAt: S + 1800_000,
      durationSec: 1740,
      distanceM: 5013,
      metrics: { source: 'health-connect', kcalTotal: 320, kcalActive: 251, hrAvg: 130, hrMax: 140, distanceM: 5013 },
      origin: 'hc 56',
      title: 'Morning Run',
    })
    expect(c.hr?.bpm.slice(0, 5)).toEqual([120, 125, 130, 135, 140])
  })

  it('Garmin’s resting heart rate of the day is kept, rounded; an implausible one is not', () => {
    const at = (restingBpm: number) => candidateFromHealthConnect({ id: 'r', start: S, end: S + 600_000, type: 76 }, { restingBpm }).metrics.hrRest
    expect(at(52.4)).toBe(52)
    expect(at(24)).toBeUndefined()
    expect(at(121)).toBeUndefined()
    expect(at(Number.NaN)).toBeUndefined()
  })

  it('no reads: no heart rate, no numbers', () => {
    const c = candidateFromHealthConnect({ id: 'x', start: S, end: S + 600_000, type: 76 })
    expect(c.hr).toBeUndefined()
    expect(c.metrics).toEqual({ source: 'health-connect' })
    expect(c.distanceM).toBeUndefined()
  })
})
