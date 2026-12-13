import { describe, expect, it } from 'vitest'
import { birthYearOptions, cleanProfile, profileReadyForHeartRate } from './profile'

const NOW = new Date(2026, 11, 9).getTime()

describe('Settings › Profile', () => {
  it('keeps valid values (whole numbers) and drops the rest', () => {
    expect(cleanProfile({ sex: 'female', birthYear: 1990, restingHr: 55.4, maxHr: 186 }, NOW)).toEqual({ sex: 'female', birthYear: 1990, restingHr: 55, maxHr: 186 })
    expect(cleanProfile({ sex: 'x', birthYear: 2020, restingHr: 10, maxHr: 300 }, NOW)).toEqual({})
    expect(cleanProfile({ birthYear: 1900 }, NOW)).toEqual({})
    expect(cleanProfile({ birthYear: '1990' }, NOW)).toEqual({})
    expect(cleanProfile(null, NOW)).toEqual({})
  })
  it('a resting HR at or above the maximum is dropped', () => {
    expect(cleanProfile({ restingHr: 110, maxHr: 105 }, NOW)).toEqual({ maxHr: 105 })
  })
  it('birth-year options: ages 10 to 110, newest first', () => {
    const years = birthYearOptions(NOW)
    expect(years[0]).toBe(2016)
    expect(years[years.length - 1]).toBe(1916)
    expect(years).toHaveLength(101)
  })
  it('the heart-rate formula needs sex and birth year', () => {
    expect(profileReadyForHeartRate({ sex: 'male', birthYear: 1990 })).toBe(true)
    expect(profileReadyForHeartRate({ sex: 'male' })).toBe(false)
    expect(profileReadyForHeartRate(undefined)).toBe(false)
  })
})
