/**
 * Keep the screen on (design-principles X5: "keep the screen awake during an active workout").
 *
 * Native (Capacitor): @capacitor-community/keep-awake (FLAG_KEEP_SCREEN_ON / idleTimerDisabled).
 * Web: the Screen Wake Lock API (Chrome 84+, Firefox 126+, Safari 16.4+; iOS home-screen apps 18.4+).
 * The browser drops a wake lock whenever the page is hidden, so it is re-acquired on return.
 *
 * Ref-counted: several holders (workout screen, rest dock) can overlap; the screen may sleep
 * again only when the last one releases. Every call is best effort and never throws.
 *
 *   const release = acquireKeepAwake()   // … later: release()
 *   // React: useKeepAwake(active) from '@/features/timer/useKeepAwake' (also honours settings.keepScreenOn)
 */
import { Capacitor } from '@capacitor/core'

const native = (() => {
  try {
    return Capacitor.isNativePlatform()
  } catch {
    return false
  }
})()

let holders = 0
let sentinel: WakeLockSentinel | null = null
let requesting = false
let listening = false

const warn = (e: unknown) => console.debug('[keepAwake]', e)

async function nativeSet(on: boolean) {
  try {
    const { KeepAwake } = await import('@capacitor-community/keep-awake')
    if (on) await KeepAwake.keepAwake()
    else await KeepAwake.allowSleep()
  } catch (e) {
    warn(e)
  }
}

async function webAcquire() {
  if (sentinel || requesting || holders === 0) return
  if (typeof navigator === 'undefined' || !('wakeLock' in navigator)) return
  if (typeof document !== 'undefined' && document.visibilityState !== 'visible') return
  requesting = true
  try {
    const s = await navigator.wakeLock.request('screen')
    if (holders === 0) {
      void s.release().catch(warn) // released while the request was pending
      return
    }
    sentinel = s
    s.addEventListener('release', () => {
      if (sentinel === s) sentinel = null
    })
  } catch (e) {
    warn(e) // NotAllowedError (battery saver, not visible, permissions policy)
  } finally {
    requesting = false
  }
}

function webRelease() {
  const s = sentinel
  sentinel = null
  if (s) void s.release().catch(warn)
}

function onVisibility() {
  if (document.visibilityState === 'visible' && holders > 0) void webAcquire()
}

/** Keep the screen on until the returned function is called (idempotent). */
export function acquireKeepAwake(): () => void {
  holders++
  if (holders === 1) {
    if (native) void nativeSet(true)
    else {
      if (!listening && typeof document !== 'undefined') {
        document.addEventListener('visibilitychange', onVisibility)
        listening = true
      }
      void webAcquire()
    }
  }
  let released = false
  return () => {
    if (released) return
    released = true
    holders = Math.max(0, holders - 1)
    if (holders === 0) {
      if (native) void nativeSet(false)
      else webRelease()
    }
  }
}

/** Is a keep-awake mechanism available here? (Settings can say so honestly.) */
export function keepAwakeSupported(): boolean {
  return native || (typeof navigator !== 'undefined' && 'wakeLock' in navigator)
}
