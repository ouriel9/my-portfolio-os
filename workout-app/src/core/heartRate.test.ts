import { describe, expect, it } from 'vitest'
import {
  activeFromParts,
  anchor,
  latest,
  mergeBatches,
  metricsKcal,
  ownerSeries,
  recovery,
  resample,
  sampleAt,
  setHeartRate,
  sparkline,
  stats,
  zoneBounds,
  zoneOf,
  zoneTime,
} from './heartRate'

const T = 1_700_000_000_000

describe('anchor (V3-SPEC §7.3)', () => {
  it('is min(receivedAt − e): the least-delayed batch wins, and a later slow one never moves it', () => {
    let a = anchor(null, T + 10_000, 9_500) // 500 ms late
    expect(a).toBe(T + 500)
    a = anchor(a, T + 20_000, 19_800) // 200 ms late: better
    expect(a).toBe(T + 200)
    a = anchor(a, T + 31_000, 29_000) // 2 s late: ignored
    expect(a).toBe(T + 200)
    expect(anchor(undefined, T, -5)).toBe(T) // a negative e reads as 0
  })
})

describe('mergeBatches', () => {
  it('puts sample i of a batch at offset o + i', () => {
    const s = mergeBatches(null, [{ o: 3, h: [120, 121] }], T)
    expect(s).toEqual({ t0: T, bpm: [0, 0, 0, 120, 121] })
  })

  it('is idempotent: a resend after a rewind changes nothing', () => {
    const b = [{ o: 0, h: [100, 101, 102] }, { o: 3, h: [103, 104] }]
    const once = mergeBatches(null, b, T)
    const twice = mergeBatches(once, b, T)
    expect(twice).toEqual(once)
    expect(mergeBatches(twice, [{ o: 1, h: [101, 102, 103] }], T)).toEqual(once)
  })

  it('a 0 or a glitch never erases a reading; a later batch wins a shared second', () => {
    const s = mergeBatches(null, [{ o: 0, h: [100, 110, 120] }], T)
    expect(mergeBatches(s, [{ o: 0, h: [0, 300, 125] }], T).bpm).toEqual([100, 110, 125])
    expect(mergeBatches(s, [{ o: -2, h: [90] }], T).bpm).toEqual([100, 110, 120]) // a bad offset is dropped
  })

  it('a smaller anchor re-bases the stored samples to the new start', () => {
    const s = mergeBatches(null, [{ o: 0, h: [100, 101] }], T + 2000)
    const m = mergeBatches(s, [{ o: 0, h: [99] }], T)
    // The stored samples keep their wall-clock time: 2 s after the new start.
    expect(m).toEqual({ t0: T, bpm: [99, 0, 100, 101] })
  })

  it('caps a corrupt offset instead of allocating a huge array', () => {
    const m = mergeBatches(null, [{ o: 10_000_000, h: [100] }], T)
    expect(m.bpm.length).toBe(0)
  })
})

describe('stats, latest, sampleAt', () => {
  const s = { t0: T, bpm: [0, 100, 140, 0, 120, 0] }
  it('stats over the readings only, and over a range', () => {
    expect(stats(s)).toEqual({ avg: 120, max: 140, min: 100, count: 3 })
    expect(stats(s, { from: T + 2000, to: T + 5000 })).toEqual({ avg: 130, max: 140, min: 120, count: 2 })
    expect(stats(s, { from: T + 5000, to: T + 9000 })).toBeNull()
    expect(stats(null)).toBeNull()
  })
  it('latest skips the empty tail, and is null when older than the limit', () => {
    expect(latest(s)).toEqual({ bpm: 120, at: T + 4000 })
    expect(latest(s, T + 3000)).toEqual({ bpm: 140, at: T + 2000 })
    expect(latest(s, T + 30_000, 15_000)).toBeNull()
    expect(latest(s, T + 18_000, 15_000)).toEqual({ bpm: 120, at: T + 4000 })
  })
  it('sampleAt finds the nearest reading within the tolerance', () => {
    expect(sampleAt(s, T + 3000, 1)).toBe(140)
    expect(sampleAt(s, T + 3000, 0)).toBeNull()
    expect(sampleAt(s, T + 60_000, 3)).toBeNull()
  })
})

describe('zones', () => {
  it('takes six increasing bounds from the watch, else 50–100 % of the maximum, else none', () => {
    expect(zoneBounds({ watch: [95, 114, 133, 152, 171, 190] })).toEqual([95, 114, 133, 152, 171, 190])
    expect(zoneBounds({ watch: [95, 114, 100, 152, 171, 190], maxHr: 180 })).toEqual([90, 108, 126, 144, 162, 180])
    expect(zoneBounds({ watch: [1, 2, 3], maxHr: null })).toBeNull()
    expect(zoneBounds({ maxHr: 60 })).toBeNull()
    // W3-A17: with the resting heart rate too, zones are percentages of the reserve (rest 60, max 190).
    expect(zoneBounds({ maxHr: 190, restingHr: 60 })).toEqual([125, 138, 151, 164, 177, 190])
    expect(zoneBounds({ maxHr: 190, restingHr: null })).toEqual([95, 114, 133, 152, 171, 190])
    expect(zoneBounds({ watch: [95, 114, 133, 152, 171, 190], maxHr: 190, restingHr: 60 })).toEqual([95, 114, 133, 152, 171, 190])
  })
  it('zoneOf: under zone 1 is 0, each bound is inclusive at the top, above the top is 5', () => {
    const b = [95, 114, 133, 152, 171, 190]
    expect([80, 95, 114, 115, 133, 152, 160, 171, 172, 200].map((x) => zoneOf(x, b))).toEqual([0, 1, 1, 2, 2, 3, 4, 4, 5, 5])
    expect(zoneOf(150, null)).toBe(0)
    expect(zoneOf(0, b)).toBe(0)
  })
  it('zoneTime counts seconds per zone (step aware)', () => {
    const b = [95, 114, 133, 152, 171, 190]
    expect(zoneTime({ t0: T, bpm: [100, 120, 140, 160, 180, 50, 0] }, b)).toEqual([1, 1, 1, 1, 1])
    expect(zoneTime({ t0: T, stepSec: 5, bpm: [100, 100] }, b)).toEqual([10, 0, 0, 0, 0])
    expect(zoneTime(null, b)).toEqual([0, 0, 0, 0, 0])
  })
})

describe('per-set heart rate and recovery', () => {
  // 0–29 s rest at 100, 30–59 s the set rising to 150, then recovery 150 → 110 over 60 s.
  const bpm: number[] = []
  for (let i = 0; i < 30; i++) bpm.push(100)
  for (let i = 0; i < 30; i++) bpm.push(120 + i)
  for (let i = 0; i <= 90; i++) bpm.push(Math.max(110, 149 - Math.round(i * (40 / 60))))
  const s = { t0: T, bpm }
  const set = { startedAt: T + 30_000, completedAt: T + 59_000 }

  it('peak and mean over [startedAt, completedAt], and the reading 60 s into the rest', () => {
    const hr = setHeartRate(s, set)!
    expect(hr.peak).toBe(149)
    expect(hr.peakAt).toBe(T + 59_000)
    expect(hr.mean).toBe(Math.round((120 + 149) / 2))
    expect(hr.after).toBe(bpm[119])
  })

  it('without a start, the 45 s before the end; null without readings', () => {
    expect(setHeartRate(s, { completedAt: T + 59_000 })!.mean).toBe(Math.round(bpm.slice(14, 60).reduce((a, b) => a + b, 0) / 46))
    expect(setHeartRate({ t0: T, bpm: [0, 0] }, { completedAt: T + 1000 })).toBeNull()
  })

  it('a peak just after the last rep still counts (10 s past the end)', () => {
    const late = { t0: T, bpm: [100, 110, 120, 130, 155, 120] }
    expect(setHeartRate(late, { startedAt: T, completedAt: T + 2000 })!.peak).toBe(155)
  })

  it('recovery: the set peak → the newest fresh reading, null when stale', () => {
    expect(recovery(s, set, T + 100_000)).toEqual({ from: 149, to: bpm[100] })
    expect(recovery(s, set, T + 200_000)).toBeNull()
    expect(recovery(s, null, T + 100_000)).toBeNull()
  })

  it('resample and the 3-minute sparkline', () => {
    expect(resample({ t0: T, bpm: [100, 102, 0, 0, 110, 0] }, T, T + 6000, 2)).toEqual([101, 0, 110])
    const sp = sparkline(s, T + 150_000)
    expect(sp.length).toBe(50) // [now − 180 s, now): the 150 s before now hold readings (50 bins); the empty earlier bins are dropped
    expect(sp.every((v) => v >= 100 && v <= 150)).toBe(true)
  })
})

describe('calories (X4, decision 17)', () => {
  it('each part loses kg/3600 per recorded second; the parts add up', () => {
    // 2 parts: 300 kcal over 1 h and 100 kcal over 30 min at 80 kg → 220 + 60.
    expect(activeFromParts([{ kc: 300, sec: 3600 }, { kc: 100, sec: 1800 }], 80)).toEqual({ total: 400, active: 280 })
    expect(activeFromParts([{ kc: 20, sec: 3600 }], 80)).toEqual({ total: 20, active: 0 }) // floored per part
    expect(activeFromParts([{ sec: 60 }], 80)).toBeNull()
    expect(activeFromParts([{ kc: 175, sec: 3600 }], null)).toEqual({ total: 175, active: 100 }) // 75 kg fallback
  })

  it('metricsKcal: watch parts first, else the device rule over the duration', () => {
    expect(
      metricsKcal({ source: 'watch', kcalTotal: 400, garmin: { recorded: true, saved: true, segments: 2, parts: [{ g: 1, kc: 300, sec: 3600 }, { g: 2, kc: 100, sec: 1800 }] } }, 80, 9999),
    ).toEqual({ active: 280, raw: 400, source: 'watch' })
    expect(metricsKcal({ source: 'health-connect', kcalTotal: 500 }, 80, 3600)).toEqual({ active: 420, raw: 500, source: 'health-connect' })
    expect(metricsKcal({ source: 'health-connect', kcalActive: 333, kcalTotal: 500 }, 80, 3600)).toEqual({ active: 333, raw: 500, source: 'health-connect' })
    expect(metricsKcal({ source: 'fit' }, 80, 3600)).toBeNull()
    expect(metricsKcal(undefined, 80, 3600)).toBeNull()
  })
})

describe('ownerSeries', () => {
  it('watch segments first, segment 0 only in their gaps', () => {
    const v = ownerSeries([
      { segment: 0, t0: T, stepSec: 1, bpm: [90, 91, 92, 93] },
      { segment: 1, t0: T + 1000, stepSec: 1, bpm: [120, 0] },
    ])
    expect(v).toEqual({ t0: T, bpm: [90, 120, 92, 93] })
    expect(ownerSeries([])).toBeNull()
  })
})
