/**
 * The manual "next workout" pick (rotation override). Stored per device in
 * localStorage: it is a short-lived preference that expires by itself as soon
 * as a session of the program finishes (see train.ts isOverrideLive), so it
 * does not belong in backups. Reads never throw (private mode, blocked storage).
 */
import { useSyncExternalStore } from 'react'
import type { NextOverride } from './train'

const KEY = 'forma.train.nextOverride'
const listeners = new Set<() => void>()

function read(): NextOverride | null {
  try {
    const raw = JSON.parse(localStorage.getItem(KEY) || 'null')
    if (raw && typeof raw.programId === 'string' && typeof raw.workoutId === 'string' && typeof raw.at === 'number')
      return raw as NextOverride
  } catch {
    /* storage unavailable or corrupt */
  }
  return null
}

let current: NextOverride | null = read()

export function setNextOverride(value: NextOverride | null) {
  current = value
  try {
    if (value) localStorage.setItem(KEY, JSON.stringify(value))
    else localStorage.removeItem(KEY)
  } catch {
    /* keep the in-memory value */
  }
  listeners.forEach((fn) => fn())
}

export function useNextOverride(): NextOverride | null {
  return useSyncExternalStore(
    (cb) => {
      listeners.add(cb)
      return () => listeners.delete(cb)
    },
    () => current,
    () => current,
  )
}
