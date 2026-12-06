/**
 * "Not now" on the missed-workout prompt: remembered per device for that day only (a new day
 * with a new missed workout asks again). Reads never throw (private mode, blocked storage).
 */
import { useSyncExternalStore } from 'react'

const KEY = 'forma.train.missedDismissed'
const listeners = new Set<() => void>()

function read(): string | null {
  try {
    return localStorage.getItem(KEY)
  } catch {
    return null
  }
}

let current: string | null = read()

/** Hide the prompt for `day` ('YYYY-MM-DD'). */
export function dismissMissed(day: string) {
  current = day
  try {
    localStorage.setItem(KEY, day)
  } catch {
    /* keep the in-memory value */
  }
  listeners.forEach((fn) => fn())
}

/** The day the prompt was last dismissed. */
export function useMissedDismissed(): string | null {
  return useSyncExternalStore(
    (cb) => {
      listeners.add(cb)
      return () => listeners.delete(cb)
    },
    () => current,
    () => current,
  )
}
