/**
 * Shared, cheap access to the user's weight unit. One Dexie live subscription
 * for the whole app (instead of one per <Weight/>), seeded from the
 * localStorage mirror so the first paint already uses the right unit.
 *
 *   const units = useUnits()            // 'kg' | 'lb'
 *   const fmt = useWeightFormatter()    // fmt(82.5) → "82.5 ק״ג"
 */
import { useSyncExternalStore } from 'react'
import { liveQuery } from 'dexie'
import { db } from '@/core/db'
import { formatWeight } from '@/core/units'
import type { Units } from '@/core/types'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'

function readMirror(): Units {
  try {
    const m = JSON.parse(localStorage.getItem('forma.settings.mirror') || '{}')
    return m.units === 'lb' ? 'lb' : 'kg'
  } catch {
    return 'kg'
  }
}

let units: Units = readMirror()
const listeners = new Set<() => void>()
let started = false

function start() {
  if (started) return
  started = true
  try {
    liveQuery(() => db.settings.get('app')).subscribe({
      next: (s) => {
        const u: Units = s?.units === 'lb' ? 'lb' : 'kg'
        if (u !== units) {
          units = u
          listeners.forEach((fn) => fn())
        }
      },
      error: () => undefined,
    })
  } catch {
    /* IndexedDB unavailable: keep the mirror value */
  }
}

function subscribe(cb: () => void) {
  start()
  listeners.add(cb)
  return () => listeners.delete(cb)
}

export function useUnits(): Units {
  return useSyncExternalStore(subscribe, () => units, () => units)
}

/** Localised unit label for the current units ("ק״ג" / "kg" / "ליב׳" / "lb"). */
export function useUnitLabel(): string {
  const t = useStrings(common)
  return useUnits() === 'kg' ? t.kg : t.lb
}

/** Returns a formatter for plain-text contexts (toasts, aria-labels): kg → "82.5 kg". */
export function useWeightFormatter(): (kg: number | null | undefined, withUnit?: boolean) => string {
  const u = useUnits()
  const label = useUnitLabel()
  return (kg, withUnit = true) => (withUnit && kg != null ? `${formatWeight(kg, u)} ${label}` : formatWeight(kg, u))
}
