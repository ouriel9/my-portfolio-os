/**
 * Today's local date ('YYYY-MM-DD') as React state that moves on by itself: at local midnight
 * (a timer, re-armed at least hourly so a clock or time-zone change is caught), when the page
 * becomes visible again (visibilitychange / focus / pageshow) and when the Android app resumes
 * (@capacitor/app 'resume'). The Train tab keys its data on it, so an app left in memory
 * overnight opens on today's plan, not yesterday's.
 *
 * The snapshot is computed from the clock on every read, so a render for any other reason after
 * midnight already sees the new day; the events only make sure a render happens.
 */
import { useSyncExternalStore } from 'react'
import { addDays, dayKey, startOfDay } from '@/core/dates'

/** Longest wait between two checks. */
const MAX_WAIT_MS = 60 * 60_000

export const currentDayKey = () => dayKey(Date.now())

/** Milliseconds until just after the next local midnight (capped at MAX_WAIT_MS). */
export function msToNextDay(now: number): number {
  return Math.max(1000, Math.min(addDays(startOfDay(now), 1) - now + 1000, MAX_WAIT_MS))
}

const listeners = new Set<() => void>()
let stop: (() => void) | null = null
let last = ''

function notify() {
  const key = currentDayKey()
  if (key === last) return
  last = key
  listeners.forEach((fn) => fn())
}

function start(): () => void {
  last = currentDayKey()
  let timer: ReturnType<typeof setTimeout> | undefined
  let closed = false
  const arm = () => {
    clearTimeout(timer)
    timer = setTimeout(() => {
      notify()
      arm()
    }, msToNextDay(Date.now()))
  }
  const wake = () => {
    if (typeof document !== 'undefined' && document.visibilityState === 'hidden') return
    notify()
    // Timers sleep with the device: start counting again from now.
    arm()
  }
  arm()
  document.addEventListener('visibilitychange', wake)
  window.addEventListener('focus', wake)
  window.addEventListener('pageshow', wake)

  let removeResume: (() => void) | null = null
  void import('@capacitor/core')
    .then(({ Capacitor }) => (Capacitor.isNativePlatform() ? import('@capacitor/app') : null))
    .then((m) => m?.App.addListener('resume', wake))
    .then((h) => {
      if (!h) return
      if (closed) void h.remove()
      else removeResume = () => void h.remove()
    })
    .catch(() => undefined)

  return () => {
    closed = true
    clearTimeout(timer)
    document.removeEventListener('visibilitychange', wake)
    window.removeEventListener('focus', wake)
    window.removeEventListener('pageshow', wake)
    removeResume?.()
  }
}

function subscribe(cb: () => void): () => void {
  listeners.add(cb)
  if (listeners.size === 1) stop = start()
  return () => {
    listeners.delete(cb)
    if (!listeners.size) {
      stop?.()
      stop = null
    }
  }
}

/** Today's local 'YYYY-MM-DD', re-rendering when the day changes. */
export function useDayKey(): string {
  return useSyncExternalStore(subscribe, currentDayKey, currentDayKey)
}
