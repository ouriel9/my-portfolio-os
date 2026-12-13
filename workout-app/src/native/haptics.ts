/**
 * Haptic feedback. Native (Capacitor) → real haptics; web → navigator.vibrate
 * (Android Chrome only); elsewhere a silent no-op. Every call is fire-and-forget
 * and never throws. Always pair a haptic with a visual cue (design-principles X5, M8).
 *
 *   import { haptics } from '@/native/haptics'   // or { tap, select, success, warning, heavy }
 *   haptics.tap()       // key press, set checked
 *   haptics.select()    // stepper repeat, segmented change, chart scrub step (throttled)
 *   haptics.success()   // timer finished, workout saved
 *   haptics.warning()   // invalid input, destructive confirm
 *   haptics.heavy()     // PR moment
 */
import { Capacitor } from '@capacitor/core'
import { Haptics, ImpactStyle, NotificationType } from '@capacitor/haptics'

const native = (() => {
  try {
    return Capacitor.isNativePlatform()
  } catch {
    return false
  }
})()

let enabled = true

/** Global switch (e.g. a future "haptics" setting). */
export function setHapticsEnabled(on: boolean) {
  enabled = on
}

function vibrate(pattern: number | number[]) {
  if (!enabled) return
  try {
    if (typeof navigator !== 'undefined' && typeof navigator.vibrate === 'function') navigator.vibrate(pattern)
  } catch {
    /* unsupported or blocked */
  }
}

function run(nativeCall: () => Promise<void>, webPattern: number | number[]) {
  if (!enabled) return
  if (native) {
    nativeCall().catch(() => undefined)
    return
  }
  vibrate(webPattern)
}

let lastSelect = 0

export function tap() {
  run(() => Haptics.impact({ style: ImpactStyle.Light }), 8)
}

/** Throttled to one tick per 35 ms so auto-repeat and scrubbing don't buzz continuously. */
export function select() {
  const now = performance.now()
  if (now - lastSelect < 35) return
  lastSelect = now
  run(() => Haptics.selectionChanged(), 4)
}

export function success() {
  run(() => Haptics.notification({ type: NotificationType.Success }), [14, 60, 14])
}

export function warning() {
  run(() => Haptics.notification({ type: NotificationType.Warning }), [24, 80, 24])
}

export function heavy() {
  run(() => Haptics.impact({ style: ImpactStyle.Heavy }), 28)
}

export const haptics = { tap, select, success, warning, heavy }
