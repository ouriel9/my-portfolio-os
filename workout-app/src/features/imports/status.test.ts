import { describe, expect, it } from 'vitest'
import { normalizeStatus } from '@/native/healthConnect'
import { hcState, isOldAndroid } from './status'

const status = (o: Record<string, unknown> = {}, native = true) =>
  normalizeStatus({ sdk: 'available', androidSdk: 36, builtIn: true, providerInstalled: true, granted: ['exercise', 'heartRate'], ...o }, native)

describe('Health Connect state for the screens', () => {
  it('reads each state in order', () => {
    expect(hcState(null, { enabled: true })).toBe('checking')
    expect(hcState(status({}, false), { enabled: true })).toBe('web')
    expect(hcState(status({ sdk: 'update-required', androidSdk: 31, builtIn: false }), { enabled: true })).toBe('update')
    expect(hcState(status({ sdk: 'update-required', androidSdk: 31, builtIn: false, providerInstalled: false }), { enabled: true })).toBe('not-installed')
    expect(hcState(status({ sdk: 'unavailable', androidSdk: 27, builtIn: false, providerInstalled: false }), { enabled: true })).toBe('unavailable')
    expect(hcState(status({ sdk: 'unavailable', androidSdk: 36, builtIn: true }), { enabled: true })).toBe('unavailable')
    expect(hcState(status({ granted: ['heartRate'] }), { enabled: true })).toBe('not-connected')
    expect(hcState(status(), { enabled: false })).toBe('off')
    expect(hcState(status(), { enabled: true }, { lastError: 'IO' })).toBe('error')
    expect(hcState(status(), { enabled: true }, { lastError: null })).toBe('connected')
  })

  it('Android 13 or lower gets the file-route line', () => {
    expect(isOldAndroid(status({ androidSdk: 33 }))).toBe(true)
    expect(isOldAndroid(status({ androidSdk: 34 }))).toBe(false)
    expect(isOldAndroid(status({ androidSdk: 33 }, false))).toBe(false)
    expect(isOldAndroid(null)).toBe(false)
  })
})
