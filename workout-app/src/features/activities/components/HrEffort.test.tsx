// @vitest-environment jsdom
/**
 * 3.1.0 (V3-SPEC §18.3): the activity detail's effort group.
 *  - The rating by feel is shown as it was given: its CR-10 word only on an anchor (0, 2, 3, 5, 7, 10),
 *    the way the rating chips show it; the heart-rate effort next to it carries the word of its band.
 *  - The footer says when a sparse heart-rate series was filled between readings.
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, describe, expect, it } from 'vitest'
import { hrEffort, type HrEffortResult } from '@/core/hrEffort'
import type { Activity } from '@/core/types'
import { setLocale } from '@/i18n'
import { hrEffortStrings } from '../hrEffortStrings'
import { EffortGroup } from './HrEffort'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const AT = new Date('2026-12-08T18:00:00').getTime()
const run = (effort: number | null): Activity => ({ id: 'a1', type: 'run', startedAt: AT, endedAt: AT + 3600_000, durationSec: 3600, effort }) as Activity
const OWN = { maxHr: 190, restingHr: 60 }
/** A steady hour at 54 % of the reserve: heart-rate effort 4 ("moderate"). */
const steady = (): HrEffortResult => hrEffort({ bpm: new Array<number>(3600).fill(130), durationSec: 3600, profile: OWN, at: AT })

let root: Root | null = null
async function show(a: Activity, hr: HrEffortResult | null) {
  const host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  await act(async () => {
    root!.render(<EffortGroup activity={a} hr={hr} />)
  })
  return host
}
const rowText = (host: HTMLElement, label: string) =>
  [...host.querySelectorAll('li')].find((li) => li.textContent?.startsWith(label))?.textContent?.slice(label.length) ?? null

describe('EffortGroup', () => {
  afterEach(async () => {
    await act(async () => root?.unmount())
    root = null
    document.body.innerHTML = ''
  })

  for (const locale of ['en', 'he'] as const) {
    it(`${locale}: a rating by feel between anchors shows its number only, as rated`, async () => {
      setLocale(locale)
      const t = hrEffortStrings[locale]
      const host = await show(run(4), steady())
      expect(rowText(host, t.byFeel)).toBe('4')
      // The heart-rate effort carries its band's word.
      expect(host.querySelector('[data-testid="hr-effort"]')?.textContent).toContain(locale === 'en' ? 'moderate' : 'בינוני')
    })
    it(`${locale}: an anchor rating keeps its word`, async () => {
      setLocale(locale)
      const t = hrEffortStrings[locale]
      const host = await show(run(5), steady())
      expect(rowText(host, t.byFeel)).toBe(locale === 'en' ? '5 · hard' : '5 · קשה')
    })
    it(`${locale}: no time in zones 4–5 reads 0 minutes, not "under a minute"`, async () => {
      setLocale(locale)
      const host = await show(run(null), steady())
      const line = host.querySelector('[data-testid="hr-effort"] p')?.textContent ?? ''
      expect(line).not.toContain('<1')
      expect(line).not.toContain(locale === 'en' ? 'under a minute' : 'פחות מדקה')
      expect(line).toMatch(/: ?0(?!\d)/)
    })
    it(`${locale}: a sparse series says it was filled between readings`, async () => {
      setLocale(locale)
      const bpm = Array.from({ length: 3600 }, (_, i) => (i % 15 === 0 ? 130 : 0))
      const host = await show(run(null), hrEffort({ bpm, durationSec: 3600, profile: OWN, at: AT }))
      expect(host.querySelector('section > p')?.textContent).toContain(hrEffortStrings[locale].howSparse)
    })
  }
})
