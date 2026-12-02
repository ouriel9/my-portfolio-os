import { useEffect, useMemo, useState } from 'react'
import { useSettings } from '@/app/settings'
import type { Units } from '@/core/types'
import { resolvePlateSetup, type PlateSetup } from './plates'

/** Bar + plates from Settings, in the user's display unit. */
export function usePlateSetup(): PlateSetup {
  const s = useSettings()
  // Keyed by value: the live query hands out a new platesKg array on every emission.
  const key = `${s.units}|${s.barKg}|${s.platesKg.join(',')}`
  return useMemo(() => resolvePlateSetup(s.units, s.barKg, s.platesKg), [key]) // eslint-disable-line
}

const KEY = 'forma.tools.v1'

function readAll(): Record<string, unknown> {
  try {
    return JSON.parse(localStorage.getItem(KEY) || '{}') ?? {}
  } catch {
    return {}
  }
}

/**
 * Remembers a tool's last inputs on this device (a per-viewer convenience, so
 * reopening the plate calculator shows the last weight). Values are kept with
 * their unit and dropped when the user has switched units since.
 */
export function useToolMemory<T extends Record<string, unknown>>(tool: string, units: Units, initial: T) {
  const [state, setState] = useState<T>(() => {
    const saved = readAll()[tool] as { units?: Units; v?: Partial<T> } | undefined
    return saved?.units === units && saved.v ? { ...initial, ...saved.v } : initial
  })
  useEffect(() => {
    try {
      const all = readAll()
      all[tool] = { units, v: state }
      localStorage.setItem(KEY, JSON.stringify(all))
    } catch {
      /* storage unavailable: the tool still works */
    }
  }, [tool, units, state])
  const patch = (p: Partial<T>) => setState((s) => ({ ...s, ...p }))
  return [state, patch] as const
}
