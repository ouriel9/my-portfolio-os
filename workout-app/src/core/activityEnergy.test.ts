/**
 * Activity calories (V3-SPEC §6.2, X4, §12.1 "Energy"). Fixtures: an 80 kg man aged 35 ([act §4.9]),
 * MET within ±0.05 and kcal within ±3.
 */
import { describe, expect, it } from 'vitest'
import {
  ENERGY_BANDS,
  activityActiveKcal,
  activityEnergy,
  ageAt,
  intensityFromEffort,
  jumpRopeRow,
  keytelActiveKcalPerMin,
  ropeCadence,
  ropeWorkSec,
  runGradeMet,
  runningMet,
  speedKmhOf,
  tennisRow,
  treadmillSegmentMet,
  treadmillSegmentsOf,
  walkMet,
} from './activityEnergy'
import { deviceActiveKcal, estimateSessionEnergy, linkedWarmupSec } from './energy'
import type { Activity, Profile } from './types'

const T0 = new Date(2026, 11, 8, 18, 0).getTime()
const MAN_35: Profile = { sex: 'male', birthYear: 2026 - 35 }
const ctx = { bodyweightKg: 80, profile: MAN_35 }

const act = (over: Partial<Activity>): Activity => ({
  id: 'a1',
  type: 'run',
  startedAt: T0,
  endedAt: T0 + (over.durationSec ?? 1800) * 1000,
  durationSec: 1800,
  source: 'manual',
  createdAt: T0,
  updatedAt: T0,
  ...over,
})

describe('§6.2 fixtures (80 kg man, 35)', () => {
  it('Run 8.0 km in 45:00: MET 10.26, ≈ 555 kcal (470–640)', () => {
    const e = activityEnergy(act({ type: 'run', distanceM: 8000, durationSec: 45 * 60 }), ctx)
    expect(e.headline!.method).toBe('pace')
    expect(e.headline!.met!).toBeCloseTo(10.26, 1)
    expect(Math.abs(e.headline!.met! - 10.26)).toBeLessThanOrEqual(0.05)
    expect(Math.abs(e.headline!.exact - 555.4)).toBeLessThanOrEqual(3)
    expect(e.headline!.kcal).toBe(555)
    expect([e.headline!.low, e.headline!.high]).toEqual([470, 640])
    expect(e.headline!.codes).toEqual(['12050', '12070'])
    expect(e.headline!.approximate).toBe(false)
  })

  it('the same run with HR 150 and no distance: Keytel ≈ 610', () => {
    const e = activityEnergy(act({ type: 'run', hrAvg: 150, durationSec: 45 * 60 }), ctx)
    expect(e.headline!.method).toBe('heart-rate')
    expect(Math.abs(e.headline!.exact - 612)).toBeLessThanOrEqual(3)
    expect(e.headline!.kcal).toBe(610)
    expect(e.headline!.band).toBe(ENERGY_BANDS.heartRate)
    // The type value (12020) is still offered side by side.
    expect(e.estimates.map((x) => x.method)).toEqual(['heart-rate', 'type'])
  })

  it('Treadmill 30 min at 10 km/h, 2 %: MET 10.29, ≈ 370', () => {
    const e = activityEnergy(act({ type: 'treadmill', durationSec: 1800, segments: [{ durationSec: 1800, speedKmh: 10, inclinePct: 2 }] }), ctx)
    expect(e.headline!.method).toBe('treadmill')
    expect(Math.abs(e.headline!.met! - 10.29)).toBeLessThanOrEqual(0.05)
    expect(Math.abs(e.headline!.exact - 370)).toBeLessThanOrEqual(3)
    expect(e.headline!.band).toBe(ENERGY_BANDS.treadmillGradeOrWalk)
  })

  it('Tennis singles, 60 min: 560 (390–730)', () => {
    const e = activityEnergy(act({ type: 'tennis', variant: 'singles', mode: 'match', durationSec: 3600 }), ctx)
    expect(e.headline!.exact).toBeCloseTo(560, 5)
    expect([e.headline!.low, e.headline!.high]).toEqual([390, 730])
    expect(e.headline!.codes).toEqual(['15690'])
  })

  it('Tennis doubles, 90 min: 600', () => {
    const e = activityEnergy(act({ type: 'tennis', variant: 'doubles', mode: 'match', durationSec: 5400 }), ctx)
    expect(e.headline!.exact).toBeCloseTo(600, 5)
    expect(e.headline!.codes).toEqual(['15680'])
  })

  it('Jump rope, 10 × 1 min with 1,100 skips: ≈ 145', () => {
    const e = activityEnergy(act({ type: 'jump-rope', durationSec: 20 * 60, jumps: { rounds: 10, count: 1100, workSec: 600 } }), ctx)
    expect(e.headline!.codes).toEqual(['15551'])
    expect(Math.abs(e.headline!.exact - 144)).toBeLessThanOrEqual(3)
    expect(e.headline!.kcal).toBe(145)
  })
})

describe('running speed interpolation', () => {
  it('clamps: below 7.32 km/h is 12020 jogging (7.5); above 17.70 stays 16.8', () => {
    expect(runningMet(6).met).toBe(7.5)
    expect(runningMet(6).rows[0].code).toBe('12020')
    expect(runningMet(7.32).met).toBe(7.8)
    expect(runningMet(17.7).met).toBe(16.8)
    expect(runningMet(25).met).toBe(16.8)
    expect(runningMet(25).rows.map((r) => r.code)).toEqual(['12130'])
  })
  it('interpolates linearly between anchors and is monotonic', () => {
    expect(runningMet(9.9).met).toBe(9.3)
    expect(runningMet((9.9 + 11.27) / 2).met).toBeCloseTo((9.3 + 11.0) / 2, 6)
    let prev = 0
    for (let v = 7.32; v <= 17.7; v += 0.1) {
      const m = runningMet(v).met
      expect(m).toBeGreaterThanOrEqual(prev)
      prev = m
    }
  })
  it('speed from distance and moving time', () => {
    expect(speedKmhOf({ distanceM: 8000, durationSec: 2700 })).toBeCloseTo(10.667, 3)
    expect(speedKmhOf({ distanceM: null, durationSec: 2700 })).toBeNull()
    expect(speedKmhOf({ distanceM: 5000, durationSec: 0 })).toBeNull()
  })
  it('a run without speed or HR is 12020 with the ±35 % band', () => {
    const e = activityEnergy(act({ type: 'run', durationSec: 1800 }), ctx)
    expect(e.headline!.method).toBe('type')
    expect(e.headline!.codes).toEqual(['12020'])
    expect(e.headline!.band).toBe(ENERGY_BANDS.otherOrNoSpeed)
  })
  it('with speed and HR, speed leads and Keytel is the cross-check', () => {
    const e = activityEnergy(act({ type: 'run', distanceM: 8000, durationSec: 2700, hrAvg: 150 }), ctx)
    expect(e.estimates.map((x) => x.method)).toEqual(['pace', 'heart-rate'])
  })
})

describe('treadmill grade and walking terms', () => {
  it('grade: ΔMET = 0.9 · v · grade / 3.5 (10 km/h at 2 % → 0.857); a decline adds nothing', () => {
    expect(runGradeMet(10, 2)).toBeCloseTo(0.857, 3)
    expect(runGradeMet(10, 0)).toBe(0)
    expect(runGradeMet(10, -3)).toBe(0)
  })
  it('walking: (0.1 · v + 1.8 · v · grade + 3.5) / 3.5 (5 km/h at 12 % ≈ 8.5 MET)', () => {
    expect(walkMet(5, 12)).toBeCloseTo(8.52, 1)
    expect(walkMet(5, 0)).toBeCloseTo((0.1 * 83.333 + 3.5) / 3.5, 3)
    expect(treadmillSegmentMet({ speedKmh: 5, inclinePct: 12 }, 'walk').met).toBeCloseTo(walkMet(5, 12), 6)
  })
  it('a stored walk variant gets the walking equation and the ±20 % band', () => {
    const e = activityEnergy(act({ type: 'treadmill', variant: 'walk', durationSec: 1800, segments: [{ durationSec: 1800, speedKmh: 5, inclinePct: 12 }] }), ctx)
    expect(e.headline!.met).toBeCloseTo(walkMet(5, 12), 6)
    expect(e.headline!.band).toBe(ENERGY_BANDS.treadmillGradeOrWalk)
  })
  it('segments: kcal is the sum over segments; a flat run has the ±15 % band', () => {
    const a = act({
      type: 'treadmill',
      durationSec: 1200,
      segments: [
        { durationSec: 600, speedKmh: 10, inclinePct: 0 },
        { durationSec: 600, speedKmh: 12.07, inclinePct: 0 },
      ],
    })
    const e = activityEnergy(a, ctx)
    const expected = (runningMet(10).met - 1) * 80 * (600 / 3600) + (11.8 - 1) * 80 * (600 / 3600)
    expect(e.headline!.exact).toBeCloseTo(expected, 6)
    expect(e.headline!.band).toBe(ENERGY_BANDS.runSpeed)
  })
  it('one segment covers the whole entry; no segment falls back to distance / time, then to 12020', () => {
    expect(treadmillSegmentsOf({ durationSec: 1800, segments: [{ durationSec: 0, speedKmh: 10, inclinePct: 1 }] })).toEqual([
      { durationSec: 1800, speedKmh: 10, inclinePct: 1 },
    ])
    expect(treadmillSegmentsOf({ durationSec: 1800, distanceM: 5000 })).toEqual([{ durationSec: 1800, speedKmh: 10, inclinePct: 0 }])
    expect(treadmillSegmentsOf({ durationSec: 1800 })).toEqual([])
    expect(activityEnergy(act({ type: 'treadmill', durationSec: 1800 }), ctx).headline!.codes).toEqual(['12020'])
  })
})

describe('tennis and jump-rope codes', () => {
  it('tennis: singles match 15690, practice 15675, doubles match 15680, doubles light or effort ≤ 3 15685', () => {
    expect(tennisRow({ variant: 'singles', mode: 'match' }).code).toBe('15690')
    expect(tennisRow({ variant: 'singles' }).code).toBe('15690')
    expect(tennisRow({ variant: 'singles', mode: 'practice' }).code).toBe('15675')
    expect(tennisRow({ variant: 'doubles', mode: 'practice' }).code).toBe('15675')
    expect(tennisRow({ variant: 'doubles', mode: 'match' }).code).toBe('15680')
    expect(tennisRow({ variant: 'doubles', mode: 'match', effort: 3 }).code).toBe('15685')
    expect(tennisRow({ variant: 'doubles', intensity: 'light' }).code).toBe('15685')
    expect(tennisRow({ variant: 'doubles', effort: 4 }).code).toBe('15680')
    expect(tennisRow({}).code).toBe('15675')
  })
  it('jump rope by cadence over work time; double-unders win', () => {
    const r = (jumps: Activity['jumps'], durationSec = 600) => jumpRopeRow({ jumps, durationSec }).code
    expect(r({ count: 1300, workSec: 600 })).toBe('15550')
    expect(r({ count: 1200, workSec: 600 })).toBe('15550')
    expect(r({ count: 1190, workSec: 600 })).toBe('15551')
    expect(r({ count: 999, workSec: 600 })).toBe('15552')
    expect(r({})).toBe('15551')
    expect(r({ count: 500, doubleUnders: true })).toBe('15554')
  })
  it('work time defaults to the whole duration and never exceeds it; rest earns nothing', () => {
    expect(ropeWorkSec({ durationSec: 900 })).toBe(900)
    expect(ropeWorkSec({ durationSec: 900, jumps: { workSec: 1200 } })).toBe(900)
    expect(ropeCadence({ durationSec: 900, jumps: { count: 1100, workSec: 600 } })).toBe(110)
    expect(ropeCadence({ durationSec: 900, jumps: {} })).toBeNull()
    const withRest = activityEnergy(act({ type: 'jump-rope', durationSec: 1800, jumps: { workSec: 600 } }), ctx)
    const allWork = activityEnergy(act({ type: 'jump-rope', durationSec: 600, jumps: {} }), ctx)
    expect(withRest.headline!.exact).toBeCloseTo(allWork.headline!.exact, 6)
  })
  it('tennis and jump rope with heart rate: the mean of MET and Keytel, ±30 %', () => {
    const e = activityEnergy(act({ type: 'tennis', variant: 'singles', mode: 'match', durationSec: 3600, hrAvg: 140 }), ctx)
    const keytel = keytelActiveKcalPerMin(140, 80, 35, 'male') * 60
    expect(e.headline!.method).toBe('met-hr')
    expect(e.headline!.exact).toBeCloseTo((560 + keytel) / 2, 6)
    expect(e.headline!.band).toBe(ENERGY_BANDS.tennisOrRope)
    expect(e.estimates.map((x) => x.method)).toEqual(['met-hr', 'type', 'heart-rate'])
  })
})

describe('other', () => {
  it('by intensity (design values, approximate), else from effort, else moderate', () => {
    const kcal = (over: Partial<Activity>) => activityEnergy(act({ type: 'other', label: 'Padel', durationSec: 3600, ...over }), ctx).headline!
    expect(kcal({ intensity: 'light' }).met).toBe(2.5)
    expect(kcal({ intensity: 'vigorous' }).met).toBe(7)
    expect(kcal({ effort: 1 }).met).toBe(2.5)
    expect(kcal({ effort: 6 }).met).toBe(7)
    expect(kcal({}).met).toBe(4.5)
    expect(kcal({}).approximate).toBe(true)
    expect(kcal({}).band).toBe(ENERGY_BANDS.otherOrNoSpeed)
    expect(intensityFromEffort(3)).toBe('moderate')
    expect(intensityFromEffort(null)).toBeNull()
  })
  it('an unknown type from a newer backup is estimated as "other" (moderate)', () => {
    const e = activityEnergy(act({ type: 'padel', durationSec: 3600 }), ctx)
    expect(e.headline!.met).toBe(4.5)
  })
})

describe('Keytel gates', () => {
  const run = (over: Partial<Activity>, c = ctx) => activityEnergy(act({ type: 'run', durationSec: 1800, hrAvg: 150, ...over }), c)
  it('needs sex and birth year', () => {
    expect(run({}, { bodyweightKg: 80, profile: {} }).heartRate).toBe('no-profile')
    expect(run({}, { bodyweightKg: 80, profile: { sex: 'male' } }).heartRate).toBe('no-profile')
    expect(run({}, { bodyweightKg: 80, profile: { birthYear: 1990 } }).heartRate).toBe('no-profile')
    expect(run({}).heartRate).toBe('used')
  })
  it('needs ≥ 10 min of heart rate and an average ≥ 90 bpm', () => {
    expect(run({ durationSec: 9 * 60 }).heartRate).toBe('too-short')
    expect(run({ hrAvg: 89 }).heartRate).toBe('too-low')
    expect(run({ hrAvg: null }).heartRate).toBe('no-hr')
    expect(activityEnergy(act({ type: 'run', durationSec: 1800, hrAvg: 150 }), { ...ctx, hrSeconds: 300 }).heartRate).toBe('too-short')
  })
  it('uses the device average when none was typed', () => {
    expect(run({ hrAvg: null, metrics: { source: 'health-connect', hrAvg: 150 } }).heartRate).toBe('used')
  })
  it('women: the women equation; floored at 0', () => {
    expect(keytelActiveKcalPerMin(150, 60, 30, 'female')).toBeCloseTo((-20.4022 + 0.4472 * 150 - 0.1263 * 60 + 0.074 * 30) / 4.184 - 1, 6)
    expect(keytelActiveKcalPerMin(40, 80, 35, 'male')).toBe(0)
  })
  it('age from the birth year in the activity year; implausible years ignored', () => {
    expect(ageAt(1990, T0)).toBe(36)
    expect(ageAt(null, T0)).toBeNull()
    expect(ageAt(2025, T0)).toBeNull()
    expect(ageAt(1800, T0)).toBeNull()
  })
  it('flags 60+ (the adult table covers 19–59)', () => {
    expect(activityEnergy(act({}), { profile: { birthYear: 2026 - 60 } }).ageNote).toBe(true)
    expect(activityEnergy(act({}), { profile: { birthYear: 2026 - 59 } }).ageNote).toBe(false)
  })
})

describe('typed and device kcal (X4)', () => {
  it('typed wins over everything and shows as typed', () => {
    const e = activityEnergy(act({ type: 'tennis', variant: 'singles', durationSec: 3600, kcal: 432, metrics: { source: 'health-connect', kcalTotal: 900 } }), ctx)
    expect(e.headline).toMatchObject({ method: 'typed', kcal: 432, band: null })
    expect(e.estimates.map((x) => x.method)).toEqual(['typed', 'device', 'type'])
  })
  it('a device total is made active (total − kg × h) and kept raw for the sheet', () => {
    const e = activityEnergy(act({ type: 'tennis', variant: 'singles', durationSec: 3600, metrics: { source: 'health-connect', kcalTotal: 700 } }), ctx)
    expect(e.headline).toMatchObject({ method: 'device', exact: 620, deviceBasis: 'total', rawTotal: 700, band: null })
    expect(deviceActiveKcal({ kcalTotal: 700 }, 80, 3600)).toBe(620)
  })
  it('a device active number is used as it is', () => {
    const e = activityEnergy(act({ type: 'run', durationSec: 3600, metrics: { source: 'health-connect', kcalActive: 500, kcalTotal: 590 } }), ctx)
    expect(e.headline).toMatchObject({ method: 'device', exact: 500, deviceBasis: 'active', rawTotal: 590 })
  })
  it('the active value is what sums use', () => {
    expect(activityActiveKcal(act({ type: 'tennis', variant: 'singles', durationSec: 3600 }), ctx)).toBeCloseTo(560, 6)
  })
})

describe('bodyweight, duration and bands', () => {
  it('the 75 kg default is flagged', () => {
    const e = activityEnergy(act({ type: 'tennis', variant: 'singles', durationSec: 3600 }), { profile: MAN_35 })
    expect(e.bodyweight).toEqual({ kg: 75, assumed: true })
    expect(e.headline!.exact).toBeCloseTo(7 * 75, 6)
  })
  it('under 1 min: no estimate; 1–5 min: no band', () => {
    expect(activityEnergy(act({ durationSec: 59 }), ctx).headline).toBeNull()
    const short = activityEnergy(act({ type: 'jump-rope', durationSec: 180 }), ctx).headline!
    expect([short.band, short.low, short.high]).toEqual([null, null, null])
    expect(short.kcal).toBeGreaterThan(0)
  })
})

describe('lifting estimate minus a linked warm-up (§6.5, no double counting)', () => {
  it('removes the warm-up seconds inside the session from the lifting duration', () => {
    const session = { id: 's1', startedAt: T0, endedAt: T0 + 70 * 60_000 }
    const warmup = { sessionId: 's1', startedAt: T0, endedAt: T0 + 10 * 60_000, durationSec: 600 }
    const sets = Array.from({ length: 18 }, () => ({ done: true, kind: 'working', reps: 8, exerciseId: 'bench' }))
    const exclude = linkedWarmupSec(session, [warmup])
    expect(exclude).toBe(600)
    const all = estimateSessionEnergy({ ...session, sets, groupOf: () => 'chest', bodyweightKg: 80 })!
    const lifting = estimateSessionEnergy({ ...session, sets, groupOf: () => 'chest', bodyweightKg: 80, excludeSec: exclude })!
    expect(lifting.kcal).toBeLessThan(all.kcal)
  })
})
