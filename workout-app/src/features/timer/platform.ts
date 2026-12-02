/**
 * Which rest-timer backend applies here.
 *  - android: the local RestTimer plugin (live notification, buttons, exact alarm)
 *  - ios:     one local notification at endsAt (@capacitor/local-notifications, time-sensitive)
 *  - web:     best effort (Wake Lock, in-page cue, a service-worker notification if hidden at the end)
 *
 * Dev only: `localStorage['forma.dev.timerPlatform'] = 'android'` renders the Android-only
 * settings rows in the browser for screenshot review (no native calls are made).
 */
import { Capacitor } from '@capacitor/core'
import { isRestTimerNative } from '@/native/restTimer'

export type TimerPlatform = 'android' | 'ios' | 'web'

export function timerPlatform(): TimerPlatform {
  try {
    if (isRestTimerNative()) return 'android'
    if (Capacitor.getPlatform() === 'ios') return 'ios'
  } catch {
    /* not in Capacitor */
  }
  return 'web'
}

/** The platform whose UI to show (honours the dev override). */
export function timerUiPlatform(): TimerPlatform {
  if (import.meta.env.DEV) {
    try {
      const o = localStorage.getItem('forma.dev.timerPlatform')
      if (o === 'android' || o === 'ios' || o === 'web') return o
    } catch {
      /* ignore */
    }
  }
  return timerPlatform()
}
