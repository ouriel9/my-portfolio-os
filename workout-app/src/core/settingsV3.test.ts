/** v3 settings (V3-SPEC §4.1): defaults merged on read, nothing migrated. */
import { describe, expect, it } from 'vitest'
import { FormaDB } from './db'
import { DEFAULT_SETTINGS, distanceUnitFor, getSettings, updateSettings, withSettingsDefaults } from './repo'
import type { Settings } from './types'

let i = 0
const fresh = () => new FormaDB(`settings-v3-${i++}`)

describe('v3 settings defaults', () => {
  it('a v2 row reads with every v3 default', async () => {
    const d = fresh()
    // A settings row exactly as Spotter 2.0 stored it (no v3 keys).
    const { distanceUnit, treadmillSpeedUnit, profile, askSessionEffort, volumeFromWorkMap, showReasoningSplits, ...v2Row } = DEFAULT_SETTINGS
    void [distanceUnit, treadmillSpeedUnit, profile, askSessionEffort, volumeFromWorkMap, showReasoningSplits]
    await d.settings.put({ ...v2Row, onboarded: true } as Settings)
    expect(await getSettings(d)).toMatchObject({
      distanceUnit: 'km',
      treadmillSpeedUnit: 'kmh',
      profile: {},
      askSessionEffort: true,
      volumeFromWorkMap: false,
      showReasoningSplits: false,
      onboarded: true,
    })
    d.close()
  })

  it('distanceUnit follows units (kg → km, lb → mi) until the lifter picks one', async () => {
    const d = fresh()
    expect(distanceUnitFor('kg')).toBe('km')
    expect(distanceUnitFor('lb')).toBe('mi')
    expect((await getSettings(d)).distanceUnit).toBe('km')
    await updateSettings({ units: 'lb' }, d)
    expect((await getSettings(d)).distanceUnit).toBe('mi')
    // Other updates do not freeze the derived value.
    await updateSettings({ restSound: false }, d)
    expect(await d.settings.get('app')).not.toHaveProperty('distanceUnit')
    await updateSettings({ units: 'kg' }, d)
    expect((await getSettings(d)).distanceUnit).toBe('km')
    // A choice sticks, whatever the weight unit.
    await updateSettings({ distanceUnit: 'mi' }, d)
    await updateSettings({ units: 'kg' }, d)
    expect((await getSettings(d)).distanceUnit).toBe('mi')
    await updateSettings({ units: 'lb', distanceUnit: 'km' }, d)
    expect((await getSettings(d)).distanceUnit).toBe('km')
    d.close()
  })

  it('a v3 key with a wrong value (a hand-edited or newer backup) reads as its default', () => {
    const s = withSettingsDefaults({
      id: 'app',
      units: 'lb',
      distanceUnit: 'parsec' as never,
      treadmillSpeedUnit: 'knots' as never,
      profile: 'me' as never,
      askSessionEffort: 'yes' as never,
      volumeFromWorkMap: 1 as never,
      showReasoningSplits: null as never,
    })
    expect(s).toMatchObject({ distanceUnit: 'mi', treadmillSpeedUnit: 'kmh', profile: {}, askSessionEffort: true, volumeFromWorkMap: false, showReasoningSplits: false })
    expect(withSettingsDefaults(undefined)).toMatchObject({ distanceUnit: 'km', units: 'kg' })
  })

  it('the profile is saved as given, read as a fresh object, and never shares the default', async () => {
    const d = fresh()
    const a = await getSettings(d)
    a.profile.sex = 'female'
    expect((await getSettings(d)).profile).toEqual({})
    expect(DEFAULT_SETTINGS.profile).toEqual({})
    await updateSettings({ profile: { sex: 'male', birthYear: 1991, restingHr: 52, maxHr: 188 } }, d)
    expect((await getSettings(d)).profile).toEqual({ sex: 'male', birthYear: 1991, restingHr: 52, maxHr: 188 })
    await updateSettings({ askSessionEffort: false, treadmillSpeedUnit: 'mph', volumeFromWorkMap: true, showReasoningSplits: true }, d)
    expect(await getSettings(d)).toMatchObject({ askSessionEffort: false, treadmillSpeedUnit: 'mph', volumeFromWorkMap: true, showReasoningSplits: true })
    d.close()
  })
})
