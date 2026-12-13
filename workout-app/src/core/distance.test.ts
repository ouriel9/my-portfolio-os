import { describe, expect, it } from 'vitest'
import {
  fillRun,
  formatDistance,
  formatDistanceWithUnit,
  formatPace,
  formatPaceWithUnit,
  formatSpeed,
  formatSpeedWithUnit,
  fromDisplayDistance,
  fromDisplaySpeed,
  kmhFromPace,
  paceFromKmh,
  paceOf,
  parseDuration,
  parsePace,
  parseSpeedOrPace,
  speedUnitFor,
  toDisplayDistance,
  toDisplaySpeed,
} from './distance'

describe('conversions (storage is metres, km/h, seconds)', () => {
  it('distance and speed round-trip in both units', () => {
    expect(toDisplayDistance(8000, 'km')).toBe(8)
    expect(toDisplayDistance(1609.344, 'mi')).toBeCloseTo(1, 10)
    expect(fromDisplayDistance(5, 'mi')).toBeCloseTo(8046.72, 6)
    expect(fromDisplayDistance(toDisplayDistance(12345, 'mi'), 'mi')).toBeCloseTo(12345, 6)
    expect(toDisplaySpeed(16.09344, 'mph')).toBeCloseTo(10, 10)
    expect(fromDisplaySpeed(6, 'mph')).toBeCloseTo(9.656064, 6)
    expect(toDisplaySpeed(10, 'kmh')).toBe(10)
    expect(speedUnitFor('km')).toBe('kmh')
    expect(speedUnitFor('mi')).toBe('mph')
  })

  it('pace ↔ speed (the §6.2 fixture: 8 km in 45:00 is 5:38 /km at 10.67 km/h)', () => {
    expect(paceOf(8000, 2700)).toBe(337.5)
    expect(formatPace(paceOf(8000, 2700))).toBe('5:38')
    expect(kmhFromPace(337.5)).toBeCloseTo(10.667, 3)
    expect(paceFromKmh(10)).toBe(360)
    expect(paceFromKmh(10, 'mi')).toBeCloseTo(579.36, 2) // 9:39 /mi
    expect(kmhFromPace(paceFromKmh(12.3, 'mi')!, 'mi')).toBeCloseTo(12.3, 10)
  })

  it('no pace without distance, time or movement', () => {
    expect(paceOf(null, 2700)).toBeNull()
    expect(paceOf(0, 2700)).toBeNull()
    expect(paceOf(8000, 0)).toBeNull()
    expect(paceFromKmh(0)).toBeNull()
    expect(paceFromKmh(NaN)).toBeNull()
    expect(kmhFromPace(0)).toBeNull()
  })
})

describe('formatting', () => {
  it('distance: 2 decimals under 10 (at least one), one from 10', () => {
    expect(formatDistance(8000, 'km')).toBe('8.0')
    expect(formatDistance(7100, 'km')).toBe('7.1')
    expect(formatDistance(5250, 'km')).toBe('5.25')
    expect(formatDistance(9999, 'km')).toBe('10.0')
    expect(formatDistance(21097.5, 'km')).toBe('21.1')
    expect(formatDistance(8046.72, 'mi')).toBe('5.0')
  })
  it('speed: one decimal; pace: m:ss, h:mm:ss past an hour', () => {
    expect(formatSpeed(10.6667, 'kmh')).toBe('10.7')
    expect(formatSpeed(16.09344, 'mph')).toBe('10.0')
    expect(formatPace(359.6)).toBe('6:00')
    expect(formatPace(65)).toBe('1:05')
    expect(formatPace(3725)).toBe('1:02:05')
    expect(formatPace(null)).toBe('–')
    expect(formatPace(0)).toBe('–')
  })
  it('with units, both locales', () => {
    expect(formatDistanceWithUnit(8000, 'km', 'en')).toBe('8.0 km')
    expect(formatDistanceWithUnit(8000, 'km', 'he')).toBe('8.0 ק״מ')
    expect(formatSpeedWithUnit(10, 'kmh', 'he')).toBe('10.0 קמ״ש')
    expect(formatSpeedWithUnit(16.09344, 'mph', 'en')).toBe('10.0 mph')
    expect(formatPaceWithUnit(338, 'km', 'en')).toBe('5:38 /km')
    expect(formatPaceWithUnit(338, 'km', 'he')).toBe('5:38 /ק״מ')
  })
})

describe('parsing', () => {
  it('pace: "5:38", "5\'38", "5\'38\\"", whole minutes', () => {
    expect(parsePace('5:38')).toBe(338)
    expect(parsePace("5'38")).toBe(338)
    expect(parsePace('5\'38"')).toBe(338)
    expect(parsePace(' 5 : 38 ')).toBe(338)
    expect(parsePace('5')).toBe(300)
    expect(parsePace('5:7')).toBeNull()
    expect(parsePace('5:60')).toBeNull()
    expect(parsePace('0:00')).toBeNull()
    expect(parsePace('abc')).toBeNull()
    expect(parsePace('')).toBeNull()
  })
  it('duration: h:mm:ss, m:ss, whole minutes', () => {
    expect(parseDuration('1:02:03')).toBe(3723)
    expect(parseDuration('45:00')).toBe(2700)
    expect(parseDuration('45')).toBe(2700)
    expect(parseDuration('1:30:00')).toBe(5400)
    expect(parseDuration('90:00')).toBe(5400)
    expect(parseDuration('1:60:00')).toBeNull()
    expect(parseDuration('45:5')).toBeNull()
    expect(parseDuration('1:2:3:4')).toBeNull()
    expect(parseDuration('')).toBeNull()
  })
  it('speed or pace (decision 15): a number is a speed, a clock is a pace', () => {
    expect(parseSpeedOrPace('10.5', 'kmh', 'km')).toEqual({ kmh: 10.5, typed: 'speed' })
    expect(parseSpeedOrPace('10,5', 'kmh', 'km')).toEqual({ kmh: 10.5, typed: 'speed' })
    const mph = parseSpeedOrPace('6', 'mph', 'mi')!
    expect(mph.typed).toBe('speed')
    expect(mph.kmh).toBeCloseTo(9.656, 3)
    const pace = parseSpeedOrPace('6:00', 'kmh', 'km')!
    expect(pace).toEqual({ kmh: 10, typed: 'pace' })
    expect(parseSpeedOrPace('10:00', 'mph', 'mi')!.kmh).toBeCloseTo(9.656, 3)
    expect(parseSpeedOrPace('0', 'kmh', 'km')).toBeNull()
    expect(parseSpeedOrPace('5:99', 'kmh', 'km')).toBeNull()
    expect(parseSpeedOrPace('', 'kmh', 'km')).toBeNull()
  })
})

describe('fillRun: any two of distance, time and pace fill the third', () => {
  it('distance + time → pace', () => {
    const r = fillRun({ distanceM: 8000, durationSec: 2700, paceSecPerKm: null })
    expect(r.derived).toBe('pace')
    expect(r.paceSecPerKm).toBe(337.5)
  })
  it('distance + pace → time', () => {
    const r = fillRun({ distanceM: 5000, durationSec: null, paceSecPerKm: 300 })
    expect(r).toMatchObject({ derived: 'duration', durationSec: 1500 })
  })
  it('time + pace → distance', () => {
    const r = fillRun({ distanceM: null, durationSec: 1800, paceSecPerKm: 360 })
    expect(r).toMatchObject({ derived: 'distance', distanceM: 5000 })
  })
  it('all three known: the field not among the two newest edits is derived', () => {
    const v = { distanceM: 8000, durationSec: 2700, paceSecPerKm: 300 }
    expect(fillRun(v, ['pace', 'distance'])).toMatchObject({ derived: 'duration', durationSec: 2400 })
    expect(fillRun(v, ['pace', 'duration'])).toMatchObject({ derived: 'distance', distanceM: 9000 })
    expect(fillRun(v, ['duration', 'distance'])).toMatchObject({ derived: 'pace', paceSecPerKm: 337.5 })
  })
  it('fewer than two known: nothing derived', () => {
    expect(fillRun({ distanceM: 8000, durationSec: null, paceSecPerKm: null }).derived).toBeNull()
    expect(fillRun({ distanceM: 0, durationSec: 2700, paceSecPerKm: null }).derived).toBeNull()
  })
})
