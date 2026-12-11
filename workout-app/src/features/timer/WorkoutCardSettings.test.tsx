// @vitest-environment jsdom
/**
 * Below Android 16 a stored "Live Update" style (for example restored from a backup made on
 * Android 16) renders as the colour card, so the Settings row says so.
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { setLocale } from '@/i18n'
import { timerStrings } from './strings'
import { effectiveStyle, WorkoutCardRows } from './WorkoutCardSettings'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const state = vi.hoisted(() => ({ style: 'live' as 'auto' | 'card' | 'live' }))
vi.mock('@/app/settings', () => ({
  useSettings: () => ({ notificationStyle: state.style, earbudChime: true, debugForceLive: false, screenAwake: 'smart' }),
  setSettings: async () => undefined,
}))
vi.mock('@/features/focus/liveCard', () => ({ useLiveCard: (f: (x: { liveCard: string }) => unknown) => f({ liveCard: 'none' }) }))

const perms = (promoted: 'unavailable' | 'granted' | 'denied') => ({ platform: 'android', android: { promoted } }) as never

let root: Root | null = null
async function rowDetail(promoted: 'unavailable' | 'granted' | 'denied') {
  const host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  await act(async () => {
    root!.render(<WorkoutCardRows perms={perms(promoted)} />)
  })
  return host.textContent ?? ''
}

describe('effectiveStyle', () => {
  it('live is the card below Android 16, everything else stays', () => {
    expect(effectiveStyle('live', false)).toBe('card')
    expect(effectiveStyle('live', true)).toBe('live')
    expect(effectiveStyle('auto', false)).toBe('auto')
    expect(effectiveStyle('card', false)).toBe('card')
  })
})

describe('the notification style row', () => {
  afterEach(async () => {
    await act(async () => root?.unmount())
    root = null
    document.body.innerHTML = ''
  })
  for (const locale of ['he', 'en'] as const) {
    it(`${locale}: style live on Android below 16 reads the colour-card label, and no Live Update status row shows`, async () => {
      setLocale(locale)
      state.style = 'live'
      const t = timerStrings[locale].settings
      const text = await rowDetail('unavailable')
      expect(text).toContain(t.notifStyles.card)
      expect(text).toContain(t.notifStyleHints.card)
      expect(text).not.toContain(t.notifStyles.live)
      expect(text).not.toContain(t.liveUpdates)
    })
    it(`${locale}: on Android 16 it still reads Live Update`, async () => {
      setLocale(locale)
      state.style = 'live'
      const t = timerStrings[locale].settings
      expect(await rowDetail('granted')).toContain(t.notifStyles.live)
    })
  }
})
