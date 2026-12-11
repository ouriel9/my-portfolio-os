// @vitest-environment jsdom
/**
 * The Garmin note on the energy sheet: "…so it compares with the estimate" only when there is an
 * estimate to compare with (a device-only sheet has none).
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, describe, expect, it } from 'vitest'
import type { EnergyEstimate } from '@/core/energy'
import { setLocale } from '@/i18n'
import { hrStrings } from '../hrStrings'
import type { DeviceEnergy } from '../lib/deviceEnergy'
import { EnergySheet } from './EnergySheet'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const device: DeviceEnergy = { active: 310, raw: 395, stated: false, source: 'watch', hrAvg: 130, hrMax: 160 }
const estimate: EnergyEstimate = { kcal: 280, low: 240, high: 330, totalKcal: 360, met: 4, assumedBodyweight: false }

let root: Root | null = null
async function show(energy: EnergyEstimate | null) {
  const host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  await act(async () => {
    root!.render(<EnergySheet open onOpenChange={() => undefined} energy={energy} bodyweightKg={80} device={device} />)
  })
  await act(async () => void (await new Promise((r) => setTimeout(r, 20))))
  return document.body.querySelector('[data-garmin-note]')?.textContent ?? null
}

describe('EnergySheet: Garmin note', () => {
  afterEach(async () => {
    await act(async () => root?.unmount())
    root = null
    document.body.innerHTML = ''
  })

  for (const locale of ['en', 'he'] as const) {
    it(`${locale}: a device-only sheet never mentions the estimate`, async () => {
      setLocale(locale)
      const note = await show(null)
      expect(note).toBe(hrStrings[locale].kcalGarminNote)
      expect(note).not.toContain(hrStrings[locale].kcalGarminCompare)
      expect(note).not.toMatch(/estimate|הערכה/i)
    })
    it(`${locale}: with an estimate both sentences show`, async () => {
      setLocale(locale)
      const note = await show(estimate)
      expect(note).toBe(`${hrStrings[locale].kcalGarminNote} ${hrStrings[locale].kcalGarminCompare}`)
    })
  }
})
