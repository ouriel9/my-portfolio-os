/**
 * useKeepAwake(active) — keeps the screen on while `active` and the screen-awake setting is not
 * 'off' (v3 `screenAwake`; the classic rest dock holds it during a rest in 'smart' too).
 * Native: @capacitor-community/keep-awake. Web: Screen Wake Lock (re-acquired after the tab returns).
 * Ref-counted, so the workout screen and the rest dock can both hold it.
 *
 *   useKeepAwake(session != null && session.endedAt == null)   // workout screen
 */
import { useEffect } from 'react'
import { useSettings } from '@/app/settings'
import { acquireKeepAwake } from '@/native/keepAwake'

export function useKeepAwake(active: boolean) {
  const { screenAwake } = useSettings()
  const on = active && screenAwake !== 'off'
  useEffect(() => {
    if (!on) return
    return acquireKeepAwake()
  }, [on])
}
