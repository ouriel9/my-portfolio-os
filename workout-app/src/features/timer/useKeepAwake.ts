/**
 * useKeepAwake(active) — keeps the screen on while `active` and settings.keepScreenOn are true.
 * Native: @capacitor-community/keep-awake. Web: Screen Wake Lock (re-acquired after the tab returns).
 * Ref-counted, so the workout screen and the rest dock can both hold it.
 *
 *   useKeepAwake(session != null && session.endedAt == null)   // workout screen
 */
import { useEffect } from 'react'
import { useSettings } from '@/app/settings'
import { acquireKeepAwake } from '@/native/keepAwake'

export function useKeepAwake(active: boolean) {
  const { keepScreenOn } = useSettings()
  const on = active && keepScreenOn
  useEffect(() => {
    if (!on) return
    return acquireKeepAwake()
  }, [on])
}
