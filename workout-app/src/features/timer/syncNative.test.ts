/**
 * initRestTimerSync() on Android: the native bridge hears about every change of what its alert mode
 * and notification text are made of (sound / vibration settings, alert mode, language).
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { RestTimerBridgeOptions } from '@/native/restTimer'

const bridge = vi.hoisted(() => ({ opts: null as RestTimerBridgeOptions | null }))

vi.mock('./platform', () => ({ timerPlatform: () => 'android', timerUiPlatform: () => 'android' }))
vi.mock('./cue', () => ({ playRestOverCue: vi.fn(), unlockAudio: vi.fn() }))
vi.mock('@/native/restTimer', () => ({
  RestTimer: {},
  initRestTimerBridge: (opts: RestTimerBridgeOptions) => {
    bridge.opts = opts
    return () => {
      bridge.opts = null
    }
  },
}))

import { updateSettings } from '@/core/repo'
import { getLocale, setLocale } from '@/i18n'
import { initRestTimerSync } from './sync'
import { timerStrings } from './strings'
import { useTimerPrefs } from './timerPrefs'

describe('rest timer runtime on Android', () => {
  let dispose: (() => void) | null = null
  const locale = getLocale()

  beforeEach(() => {
    dispose = initRestTimerSync()
  })
  afterEach(() => {
    dispose?.()
    setLocale(locale)
    useTimerPrefs.setState({ alertMode: 'standard' })
  })

  it('tells the bridge when sound/vibration, the alert mode or the language change', async () => {
    const opts = bridge.opts!
    expect(opts.watch).toBeTypeOf('function')
    const changed = vi.fn()
    const unwatch = opts.watch!(changed)

    await updateSettings({ restSound: false }) // Sound switched off mid-rest
    await vi.waitFor(() => expect(changed).toHaveBeenCalledTimes(1))
    expect(opts.alert!()).toEqual({ alertMode: 'vibrate', vibrate: true })

    useTimerPrefs.getState().setAlertMode('alarm')
    expect(changed).toHaveBeenCalledTimes(2)
    useTimerPrefs.getState().markBatteryTipOffered() // unrelated pref: no re-send
    expect(changed).toHaveBeenCalledTimes(2)

    const other = locale === 'he' ? 'en' : 'he'
    setLocale(other)
    expect(changed).toHaveBeenCalledTimes(3)
    expect(opts.strings!(null).skip).toBe(timerStrings[other].notif.skip)

    unwatch()
    setLocale(locale)
    useTimerPrefs.getState().setAlertMode('standard')
    await updateSettings({ restSound: true })
    await new Promise((r) => setTimeout(r, 50))
    expect(changed).toHaveBeenCalledTimes(3)
  })
})
