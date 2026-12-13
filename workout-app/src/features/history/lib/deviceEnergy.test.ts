import { describe, expect, it } from 'vitest'
import { deviceEnergy } from './deviceEnergy'

const T = 1_700_000_000_000

describe('deviceEnergy (decision 17)', () => {
  it("the watch's parts: each loses its resting share; Garmin's own total is kept for the sheet", () => {
    const d = deviceEnergy(
      { startedAt: T, endedAt: T + 3_600_000, metrics: { source: 'watch', hrAvg: 131.4, hrMax: 168, garmin: { recorded: true, saved: true, segments: 2, parts: [{ g: 1, kc: 300, sec: 2700 }, { g: 2, kc: 80, sec: 900 }] } } },
      80,
    )
    expect(d).toEqual({ active: 300 - 60 + (80 - 20), raw: 380, stated: false, source: 'watch', hrAvg: 131, hrMax: 168 })
  })

  it('an import: stated active kcal win; a total loses kg × hours', () => {
    expect(deviceEnergy({ startedAt: T, endedAt: T + 1_800_000, metrics: { source: 'health-connect', kcalTotal: 300, kcalActive: 210 } }, 80)).toMatchObject({ active: 210, raw: 300, stated: true, hrAvg: null })
    expect(deviceEnergy({ startedAt: T, endedAt: T + 1_800_000, metrics: { source: 'fit', kcalTotal: 300 } }, 80)).toMatchObject({ active: 260, raw: 300, stated: false })
  })

  it('heart rate without calories; nothing at all', () => {
    expect(deviceEnergy({ startedAt: T, endedAt: T + 60_000, metrics: { source: 'watch', hrAvg: 120, hrMax: 150 } }, 80)).toMatchObject({ active: null, hrAvg: 120 })
    expect(deviceEnergy({ startedAt: T, endedAt: T + 60_000, metrics: { source: 'watch' } }, 80)).toBeNull()
    expect(deviceEnergy({ startedAt: T, endedAt: T + 60_000 }, 80)).toBeNull()
  })
})
