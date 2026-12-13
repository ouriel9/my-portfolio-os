import { describe, expect, it } from 'vitest'
import { effortWordNear } from './effort'
import {
  ABOVE_MAX_SEC,
  countedEffort,
  cr10FromHrr,
  hrEffortApplies,
  HR_EFFORT_MIN_SEC,
  hrEffort,
  hrrShare,
  type HrEffortOk,
  type HrEffortResult,
} from './hrEffort'

const AT = new Date('2026-12-08T18:00:00').getTime()
const OWN = { maxHr: 190, restingHr: 60 }
const steady = (bpm: number, sec: number) => new Array<number>(sec).fill(bpm)
const ok = (r: HrEffortResult): HrEffortOk => {
  if (r.status !== 'ok') throw new Error(`expected ok, got ${r.reason}`)
  return r
}

describe('cr10FromHrr: the ACSM table on CR-10 words', () => {
  it('passes through its anchors: each ACSM band edge sits half-way between two whole values', () => {
    expect(cr10FromHrr(0)).toBe(0)
    expect(cr10FromHrr(0.3)).toBeCloseTo(1.5)
    expect(cr10FromHrr(0.4)).toBeCloseTo(2.5)
    expect(cr10FromHrr(0.6)).toBeCloseTo(4.5)
    expect(cr10FromHrr(0.9)).toBeCloseTo(7.5)
    expect(cr10FromHrr(1)).toBe(10)
  })
  it('every whole %HRR of an ACSM band rounds to that band’s CR-10 values (research §3.2 table)', () => {
    // very light < 30 % → 0–1; light 30–39 % → 2; moderate 40–59 % → 3–4; vigorous 60–89 % → 5–7; near-maximal ≥ 90 % → 8–10
    const bands: Array<[number, number, number, number]> = [
      [0, 29, 0, 1],
      [30, 39, 2, 2],
      [40, 59, 3, 4],
      [60, 89, 5, 7],
      [90, 100, 8, 10],
    ]
    for (const [lo, hi, min, max] of bands)
      for (let p = lo; p <= hi; p++) {
        const r = Math.round(cr10FromHrr(p / 100))
        expect(r, `${p} %HRR`).toBeGreaterThanOrEqual(min)
        expect(r, `${p} %HRR`).toBeLessThanOrEqual(max)
      }
  })
  it('lands on the right word inside each ACSM band', () => {
    // light 30–39 % → easy (2); moderate 40–59 % → moderate (3–4); vigorous 60–89 % → hard to very hard (5–7)
    expect(effortWordNear(cr10FromHrr(0.35), 'en')).toBe('easy')
    expect(effortWordNear(cr10FromHrr(0.38), 'en')).toBe('easy')
    expect(effortWordNear(cr10FromHrr(0.5), 'en')).toBe('moderate')
    expect(effortWordNear(cr10FromHrr(0.58), 'en')).toBe('moderate')
    expect(effortWordNear(cr10FromHrr(0.65), 'en')).toBe('hard')
    expect(effortWordNear(cr10FromHrr(0.85), 'en')).toBe('very hard')
    expect(effortWordNear(cr10FromHrr(0.94), 'en')).toBe('very hard')
    expect(effortWordNear(cr10FromHrr(0.98), 'en')).toBe('maximal')
  })
  it('is one straight line from 40 % to 90 % (2.5 + (%HRR − 40) / 10)', () => {
    for (const p of [40, 47, 55, 60, 72, 81, 90]) expect(cr10FromHrr(p / 100)).toBeCloseTo(2.5 + (p - 40) / 10, 6)
  })
  it('clamps and never returns NaN', () => {
    expect(cr10FromHrr(-0.3)).toBe(0)
    expect(cr10FromHrr(1.4)).toBe(10)
    expect(cr10FromHrr(Number.NaN)).toBe(0)
  })
  it('never decreases as the intensity rises', () => {
    let prev = -1
    for (let f = 0; f <= 1.0001; f += 0.01) {
      const v = cr10FromHrr(f)
      expect(v).toBeGreaterThanOrEqual(prev)
      prev = v
    }
  })
})

describe('hrrShare', () => {
  it('Karvonen with a resting HR', () => {
    expect(hrrShare(125, 190, 60)).toBeCloseTo(0.5)
    expect(hrrShare(60, 190, 60)).toBe(0)
    expect(hrrShare(200, 190, 60)).toBe(1)
    expect(hrrShare(40, 190, 60)).toBe(0)
  })
  it('without one: (%HRmax − 37) / 0.64, the ACSM table’s own %HRmax ↔ %HRR boundaries', () => {
    expect(hrrShare(0.57 * 200, 200, null)).toBeGreaterThanOrEqual(0.3)
    expect(hrrShare(0.64 * 200, 200, null)).toBeGreaterThanOrEqual(0.4)
    expect(hrrShare(0.77 * 200, 200, null)).toBeGreaterThanOrEqual(0.6)
    expect(hrrShare(0.96 * 200, 200, null)).toBeGreaterThanOrEqual(0.9)
    expect(hrrShare(0.56 * 200, 200, null)).toBeLessThan(0.3)
  })
  it('a resting HR at or above the maximum is ignored; no reading is 0', () => {
    expect(hrrShare(150, 190, 200)).toBeCloseTo((150 / 190 - 0.37) / 0.64)
    expect(hrrShare(0, 190, 60)).toBe(0)
  })
})

describe('hrEffort: when nothing can be worked out', () => {
  it('no readings', () => {
    expect(hrEffort({ bpm: [], durationSec: 3600, profile: OWN, at: AT })).toMatchObject({ status: 'none', reason: 'no-hr', hrSec: 0 })
    expect(hrEffort({ bpm: null, durationSec: 3600, profile: OWN, at: AT })).toMatchObject({ reason: 'no-hr' })
    expect(hrEffort({ bpm: steady(0, 3600), durationSec: 3600, profile: OWN, at: AT })).toMatchObject({ reason: 'no-hr' })
  })
  it('under 10 minutes of readings', () => {
    const r = hrEffort({ bpm: steady(140, HR_EFFORT_MIN_SEC - 1), durationSec: HR_EFFORT_MIN_SEC - 1, profile: OWN, at: AT })
    expect(r).toMatchObject({ status: 'none', reason: 'too-short' })
  })
  it('readings for under half of the moving time', () => {
    const bpm = [...steady(140, 20 * 60), ...steady(0, 40 * 60)]
    const r = hrEffort({ bpm, durationSec: 3600, profile: OWN, at: AT })
    expect(r).toMatchObject({ status: 'none', reason: 'gaps' })
    expect(r.coverage).toBeCloseTo(1 / 3)
  })
  it('no maximum HR and no birth year', () => {
    expect(hrEffort({ bpm: steady(140, 3600), durationSec: 3600, profile: {}, at: AT })).toMatchObject({ reason: 'no-max' })
    expect(hrEffort({ bpm: steady(140, 3600), durationSec: 3600, profile: null, at: AT })).toMatchObject({ reason: 'no-max' })
    // A resting HR alone is not enough.
    expect(hrEffort({ bpm: steady(140, 3600), durationSec: 3600, profile: { restingHr: 55 }, at: AT })).toMatchObject({ reason: 'no-max' })
  })
})

describe('hrEffort: the effort, load and zones', () => {
  it('a steady hour at 54 % of the reserve (moderate) is a 4, load ≈ 3.9 × 60', () => {
    const r = ok(hrEffort({ bpm: steady(130, 3600), durationSec: 3600, profile: OWN, at: AT }))
    const exact = 2.5 + ((70 / 130) * 100 - 40) / 10
    expect(r.exact).toBeCloseTo(exact, 6)
    expect(r.effort).toBe(4)
    expect(effortWordNear(r.effort, 'he')).toBe('בינוני')
    expect(r.load).toBeCloseTo(exact * 60, 6)
    expect(r.basis).toBe('reserve')
    expect(r.maxSource).toBe('profile')
    expect(r.restingHr).toBe(60)
    expect(r.approximate).toBe(false)
    expect(r.notes).toEqual([])
    // Zones of the reserve: 125 / 138 / 151 / 164 / 177, max 190 (the chart's zones).
    expect(r.bounds).toEqual([125, 138, 151, 164, 177, 190])
    expect(r.zoneSec).toEqual([3600, 0, 0, 0, 0])
    expect(r.belowSec).toBe(0)
    expect(r.edwards).toBeCloseTo(60)
    expect(r).toMatchObject({ avg: 130, peak: 130, hrSec: 3600, coverage: 1 })
  })
  it('an intermittent tennis-like trace (120–156 bpm, mean 138; 60 / 185, 62 % of the reserve) is a 5 (hard)', () => {
    const bpm = Array.from({ length: 75 * 60 }, (_, i) => Math.round(138 + 18 * Math.sin(i / 240)))
    const r = ok(hrEffort({ bpm, durationSec: 75 * 60, profile: { maxHr: 185, restingHr: 60 }, at: AT }))
    // The whole trace lies in the straight part (48–77 % of the reserve): the mean of 138 bpm gives 4.74.
    expect(r.exact).toBeCloseTo(2.5 + ((78 / 125) * 100 - 40) / 10, 1)
    expect(r.effort).toBe(5)
    expect(r.load).toBeCloseTo(r.exact * 75)
    expect(r.zoneSec.reduce((a, b) => a + b, 0) + r.belowSec).toBe(r.hrSec)
    // Zones of the reserve 123 / 135 / 148 / 160 / 173: the trace reaches zone 3, never zone 4.
    expect(r.bounds).toEqual([123, 135, 148, 160, 173, 185])
    expect(r.zoneSec[2]).toBeGreaterThan(0)
    expect(r.zoneSec[3]).toBe(0)
    expect(r.belowSec).toBeGreaterThan(0)
  })
  it('the load uses the moving minutes, the effort only the seconds with readings', () => {
    // 50 min of readings in a 60-min entry (83 % coverage: not flagged).
    const bpm = [...steady(130, 50 * 60), ...steady(0, 10 * 60)]
    const r = ok(hrEffort({ bpm, durationSec: 3600, profile: OWN, at: AT }))
    const exact = 2.5 + ((70 / 130) * 100 - 40) / 10
    expect(r.exact).toBeCloseTo(exact, 6)
    expect(r.load).toBeCloseTo(exact * 60, 6)
    expect(r.notes).not.toContain('gaps')
  })
  it('a harder hour scores higher; the extremes are 0 and 10', () => {
    const easy = ok(hrEffort({ bpm: steady(100, 3600), durationSec: 3600, profile: OWN, at: AT }))
    const hard = ok(hrEffort({ bpm: steady(170, 3600), durationSec: 3600, profile: OWN, at: AT }))
    expect(hard.exact).toBeGreaterThan(easy.exact)
    expect(ok(hrEffort({ bpm: steady(190, 3600), durationSec: 3600, profile: OWN, at: AT })).effort).toBe(10)
    const rest = ok(hrEffort({ bpm: steady(61, 3600), durationSec: 3600, profile: OWN, at: AT }))
    expect(rest.effort).toBe(0)
    expect(rest.belowSec).toBe(3600)
    expect(rest.edwards).toBe(0)
  })
})

describe('hrEffort: inputs that make it approximate', () => {
  it('no resting HR: intensity from %HRmax, zones of the maximum', () => {
    const r = ok(hrEffort({ bpm: steady(146, 3600), durationSec: 3600, profile: { maxHr: 190 }, at: AT }))
    expect(r.basis).toBe('max')
    expect(r.restingHr).toBeNull()
    expect(r.notes).toEqual(['no-rest'])
    expect(r.approximate).toBe(true)
    // 146 / 190 = 76.8 % HRmax ≈ 62 % HRR → about 4.7.
    expect(r.exact).toBeCloseTo(2.5 + ((146 / 190 - 0.37) / 0.64 * 100 - 40) / 10, 6)
    expect(r.effort).toBe(5)
    expect(r.bounds).toEqual([95, 114, 133, 152, 171, 190])
  })
  it('Garmin’s resting HR of the day (Health Connect) stands in for a missing profile value, never over a typed one', () => {
    const r = ok(hrEffort({ bpm: steady(130, 3600), durationSec: 3600, profile: { maxHr: 190 }, at: AT, measuredRest: 60 }))
    expect(r).toMatchObject({ basis: 'reserve', restingHr: 60, notes: [], approximate: false, effort: 4 })
    expect(r.bounds).toEqual([125, 138, 151, 164, 177, 190])
    expect(ok(hrEffort({ bpm: steady(130, 3600), durationSec: 3600, profile: OWN, at: AT, measuredRest: 50 })).restingHr).toBe(60)
    // with an estimated maximum it is left out, as a typed one is
    const birthYear = new Date(AT).getFullYear() - 40
    expect(ok(hrEffort({ bpm: steady(140, 3600), durationSec: 3600, profile: { birthYear }, at: AT, measuredRest: 55 })).notes).toEqual(['age-max', 'no-rest'])
  })
  it('an age-based maximum (Tanaka, at the activity’s year), with the typed resting HR left out', () => {
    const birthYear = new Date(AT).getFullYear() - 40
    const r = ok(hrEffort({ bpm: steady(140, 3600), durationSec: 3600, profile: { birthYear, restingHr: 55 }, at: AT }))
    expect(r.maxHr).toBe(180)
    expect(r.maxSource).toBe('age')
    expect(r.restingHr).toBeNull()
    expect(r.notes).toEqual(['age-max', 'no-rest'])
  })
  it('readings for 50–80 % of the moving time', () => {
    const bpm = [...steady(125, 36 * 60), ...steady(0, 24 * 60)]
    const r = ok(hrEffort({ bpm, durationSec: 3600, profile: OWN, at: AT }))
    expect(r.coverage).toBeCloseTo(0.6)
    expect(r.notes).toEqual(['gaps'])
  })
  it('readings above the maximum for 30 s or more: the maximum looks low', () => {
    const bpm = [...steady(150, 3600 - ABOVE_MAX_SEC), ...steady(195, ABOVE_MAX_SEC)]
    const r = ok(hrEffort({ bpm, durationSec: 3600, profile: OWN, at: AT }))
    expect(r.aboveMaxSec).toBe(ABOVE_MAX_SEC)
    expect(r.notes).toEqual(['max-exceeded'])
    expect(r.peak).toBe(195)
    // Under 30 s, or within 2 bpm of the maximum, is not flagged.
    const short = ok(hrEffort({ bpm: [...steady(150, 3600 - 29), ...steady(195, 29)], durationSec: 3600, profile: OWN, at: AT }))
    expect(short.notes).toEqual([])
    const near = ok(hrEffort({ bpm: [...steady(150, 3000), ...steady(192, 600)], durationSec: 3600, profile: OWN, at: AT }))
    expect(near.aboveMaxSec).toBe(0)
  })
})

describe('hrEffort: a sparse series (Health Connect may hold fewer readings than one a second)', () => {
  /** A reading every `step` seconds, 0 between (what the import's 1 s resample leaves for gaps over 10 s). */
  const every = (step: number, bpm: number, sec: number) => Array.from({ length: sec }, (_, i) => (i % step === 0 ? bpm : 0))
  it('a reading every 15 s is filled between readings: an effort, flagged approximate', () => {
    const r = ok(hrEffort({ bpm: every(15, 130, 3600), durationSec: 3600, profile: OWN, at: AT }))
    expect(r.effort).toBe(4)
    expect(r.coverage).toBeGreaterThan(0.99)
    expect(r.notes).toEqual(['sparse'])
    expect(r.approximate).toBe(true)
    expect(r.zoneSec[0]).toBeGreaterThan(3500)
  })
  it('a straight line between two readings, not a step', () => {
    const bpm = [...steady(120, 600), 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 140, ...steady(140, 600)]
    const r = ok(hrEffort({ bpm, durationSec: bpm.length, profile: OWN, at: AT }))
    expect(r.hrSec).toBe(bpm.length)
    expect(r.avg).toBe(130)
    // A few filled seconds in a dense series are not "sparse".
    expect(r.notes).toEqual([])
  })
  it('a gap of more than a minute stays missing', () => {
    const r = hrEffort({ bpm: every(90, 130, 3600), durationSec: 3600, profile: OWN, at: AT })
    expect(r).toMatchObject({ status: 'none', reason: 'too-short' })
  })
})

describe('countedEffort: feel first, heart rate when there is no rating (research §7.4)', () => {
  const hr = ok(hrEffort({ bpm: steady(130, 3600), durationSec: 3600, profile: OWN, at: AT }))
  it('the rating by feel wins when both exist', () => {
    expect(countedEffort(6, hr, 3600)).toEqual({ basis: 'feel', value: 6, load: 360 })
    expect(countedEffort(0, hr, 3600)).toEqual({ basis: 'feel', value: 0, load: 0 })
  })
  it('the heart-rate effort (unrounded) when there is no rating', () => {
    const c = countedEffort(null, hr, 3600)
    expect(c?.basis).toBe('hr')
    expect(c?.value).toBeCloseTo(hr.exact, 9)
    expect(c?.value).not.toBe(hr.effort)
    expect(c?.load).toBeCloseTo(hr.exact * 60, 6)
  })
  it('nothing when neither exists; a non-whole rating is not a rating', () => {
    expect(countedEffort(null, null, 3600)).toBeNull()
    expect(countedEffort(undefined, { status: 'none', reason: 'no-max', hrSec: 3600, coverage: 1 }, 3600)).toBeNull()
    expect(countedEffort(5.5, null, 3600)).toBeNull()
  })
  it('no load without a duration', () => {
    expect(countedEffort(5, null, 0)).toEqual({ basis: 'feel', value: 5, load: null })
  })
})

describe('hrEffortApplies: lifting never takes its effort from heart rate (research §7.2)', () => {
  it('a Garmin Strength import that became an activity (no Spotter session to join) is lifting', () => {
    expect(hrEffortApplies({ type: 'other', label: 'כוח (Garmin)' })).toBe(false)
    expect(hrEffortApplies({ type: 'other', label: 'Strength (Garmin)' })).toBe(false)
  })
  it('tennis, runs and other activities do', () => {
    expect(hrEffortApplies({ type: 'tennis' })).toBe(true)
    expect(hrEffortApplies({ type: 'run' })).toBe(true)
    expect(hrEffortApplies({ type: 'other', label: 'HIIT' })).toBe(true)
    expect(hrEffortApplies({ type: 'other', label: 'Padel' })).toBe(true)
  })
})

describe('effortWordNear', () => {
  it('each anchor’s word holds until the next anchor', () => {
    const en = Array.from({ length: 11 }, (_, v) => effortWordNear(v, 'en'))
    expect(en).toEqual(['rest', 'easy', 'easy', 'moderate', 'moderate', 'hard', 'hard', 'very hard', 'very hard', 'very hard', 'maximal'])
    expect(effortWordNear(5, 'he')).toBe('קשה')
  })
  it('null off the scale', () => {
    expect(effortWordNear(11, 'en')).toBeNull()
    expect(effortWordNear(-1, 'en')).toBeNull()
    expect(effortWordNear(null, 'en')).toBeNull()
    expect(effortWordNear(Number.NaN, 'en')).toBeNull()
  })
})
