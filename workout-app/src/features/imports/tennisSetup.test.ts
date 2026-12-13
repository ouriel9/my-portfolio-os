import { describe, expect, it } from 'vitest'
import { setupSummary, tennisHrChecks, type SetupInput } from './tennisSetup'

const NOW = new Date('2026-12-10T12:00:00').getTime()
const READY: SetupInput = {
  hc: 'connected',
  oldAndroid: false,
  granted: ['exercise', 'heartRate'],
  auto: ['run', 'treadmill', 'tennis'],
  profile: { maxHr: 188, restingHr: 52 },
  lastTennis: { startedAt: NOW - 86_400_000, hasHr: true },
  now: NOW,
}
const byId = (input: SetupInput) => Object.fromEntries(tennisHrChecks(input).map((c) => [c.id, c]))

describe('tennis with heart rate: the setup check (§18.5)', () => {
  it('everything in place: every line ready, nothing missing', () => {
    const checks = tennisHrChecks(READY)
    expect(checks.map((c) => c.id)).toEqual(['sharing', 'hr-read', 'auto', 'last', 'max', 'rest'])
    expect(checks.every((c) => c.state === 'ok')).toBe(true)
    expect(byId(READY).max.value).toBe(188)
    expect(byId(READY).rest.value).toBe(52)
    expect(setupSummary(checks)).toEqual({ missing: 0, approx: false, checking: false })
  })

  it('Health Connect states: each one says what to do; the heart-rate line only once connected', () => {
    expect(byId({ ...READY, hc: 'not-connected' }).sharing).toMatchObject({ state: 'missing', detail: 'not-connected' })
    expect(byId({ ...READY, hc: 'not-connected' })['hr-read']).toBeUndefined()
    expect(byId({ ...READY, hc: 'off' }).sharing.detail).toBe('off')
    expect(byId({ ...READY, hc: 'error' }).sharing.detail).toBe('error')
    expect(byId({ ...READY, hc: 'error' })['hr-read'].state).toBe('ok')
    expect(byId({ ...READY, hc: 'update' }).sharing.detail).toBe('install')
    expect(byId({ ...READY, hc: 'not-installed' }).sharing.detail).toBe('install')
    expect(byId({ ...READY, hc: 'web' }).sharing.detail).toBe('web')
    expect(byId({ ...READY, hc: 'checking' }).sharing.state).toBe('checking')
    // Android 13 or lower: the file route, whatever Health Connect says.
    expect(byId({ ...READY, oldAndroid: true }).sharing).toMatchObject({ state: 'missing', detail: 'old-android' })
  })

  it('the heart-rate read not allowed', () => {
    const c = byId({ ...READY, granted: ['exercise'] })
    expect(c['hr-read']).toMatchObject({ state: 'missing', detail: 'missing' })
  })

  it('tennis not added automatically', () => {
    expect(byId({ ...READY, auto: ['run'] }).auto.state).toBe('missing')
  })

  it('the last tennis: with heart rate, without it, none yet, still reading', () => {
    expect(byId(READY).last).toMatchObject({ state: 'ok', detail: 'with-hr', value: NOW - 86_400_000 })
    expect(byId({ ...READY, lastTennis: { startedAt: 5, hasHr: false } }).last).toMatchObject({ state: 'missing', detail: 'without-hr', value: 5 })
    expect(byId({ ...READY, lastTennis: null }).last).toMatchObject({ state: 'none' })
    expect(byId({ ...READY, lastTennis: undefined }).last.state).toBe('checking')
  })

  it('profile: an age-based maximum is approximate and leaves a typed resting HR out', () => {
    const c = byId({ ...READY, profile: { birthYear: 1986, restingHr: 55 } })
    expect(c.max).toMatchObject({ state: 'approx', detail: 'age', value: Math.round(208 - 0.7 * 40) })
    expect(c.rest).toMatchObject({ state: 'approx', detail: 'ignored', value: 55 })
    expect(setupSummary(tennisHrChecks({ ...READY, profile: { birthYear: 1986 } }))).toEqual({ missing: 0, approx: true, checking: false })
  })

  it('profile: no maximum and no birth year is missing; no resting HR is approximate', () => {
    const c = byId({ ...READY, profile: {} })
    expect(c.max).toMatchObject({ state: 'missing', detail: 'missing' })
    expect(c.rest).toMatchObject({ state: 'approx', detail: 'missing' })
    expect(byId({ ...READY, profile: { maxHr: 190 } }).rest.state).toBe('approx')
  })

  it('profile: a resting HR too close to the lifter’s own maximum does not count, and says so (not "type the maximum")', () => {
    // zoneProfile needs rest < max − 20: a typed maximum is there, so the line must not ask for it.
    const c = byId({ ...READY, profile: { maxHr: 135, restingHr: 118 } })
    expect(c.max).toMatchObject({ state: 'ok', detail: 'own', value: 135 })
    expect(c.rest).toMatchObject({ state: 'approx', detail: 'too-close', value: 118 })
  })

  it('the summary counts every missing line', () => {
    const s = setupSummary(tennisHrChecks({ ...READY, hc: 'off', auto: [], profile: null, lastTennis: null }))
    expect(s.missing).toBe(3)
  })
})
