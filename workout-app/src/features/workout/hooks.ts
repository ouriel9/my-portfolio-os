/**
 * Small hooks shared by the workout screen, the summary and the active-workout bar.
 */
import { useEffect, useMemo, useState } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import type { ExercisePrefs, Session } from '@/core/types'
import { useProgram } from '@/app/hooks'

/** Current time, re-rendering every `intervalMs` while `enabled`. */
export function useNow(intervalMs = 1000, enabled = true): number {
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    if (!enabled) return
    setNow(Date.now())
    // Align ticks to the wall-clock second so several clocks change together.
    let id: ReturnType<typeof setInterval> | undefined
    const first = setTimeout(() => {
      setNow(Date.now())
      id = setInterval(() => setNow(Date.now()), intervalMs)
    }, intervalMs - (Date.now() % intervalMs))
    return () => {
      clearTimeout(first)
      if (id) clearInterval(id)
    }
  }, [intervalMs, enabled])
  return now
}

/** Index of the session's workout inside its program (drives the DayTag colour); 3 = neutral. */
export function useWorkoutIndex(session: Pick<Session, 'programId' | 'workoutId'> | null | undefined): number {
  const program = useProgram(session?.programId ?? null)
  return useMemo(() => {
    if (!program || !session?.workoutId) return 3
    const i = program.workouts.findIndex((w) => w.id === session.workoutId)
    return i < 0 ? 3 : i
  }, [program, session?.workoutId])
}

/** Exercise prefs (note, setup, overrides) for the exercises on screen. */
export function usePrefsMap(exerciseIds: string[]): Map<string, ExercisePrefs> {
  const key = [...new Set(exerciseIds)].sort().join('|')
  const rows = useLiveQuery(async () => (key ? db.exercisePrefs.bulkGet(key.split('|')) : []), [key])
  return useMemo(() => new Map((rows ?? []).filter((r): r is ExercisePrefs => !!r).map((r) => [r.exerciseId, r])), [rows])
}

/**
 * Open/close state for a page-level sheet that keeps its payload while it
 * animates out (so the content doesn't blank mid-exit).
 */
export function useSheetState<T>() {
  const [state, setState] = useState<{ open: boolean; data: T | null }>({ open: false, data: null })
  return useMemo(
    () => ({
      open: state.open,
      data: state.data,
      show: (data: T) => setState({ open: true, data }),
      hide: () => setState((s) => ({ ...s, open: false })),
      onOpenChange: (o: boolean) => {
        if (!o) setState((s) => ({ ...s, open: false }))
      },
    }),
    [state],
  )
}

export const prefersReducedMotion = () =>
  typeof matchMedia !== 'undefined' && matchMedia('(prefers-reduced-motion: reduce)').matches

/**
 * Swallow clicks for a moment after a navigating tap, so the second tap of a double tap does not
 * land on whatever the next screen has in the same spot (Summary "Done" sits where the tab bar
 * appears).
 */
export function guardTapThrough(ms = 400) {
  if (typeof window === 'undefined') return
  const until = performance.now() + ms
  const swallow = (e: Event) => {
    if (performance.now() > until) return
    e.preventDefault()
    e.stopPropagation()
  }
  window.addEventListener('click', swallow, true)
  setTimeout(() => window.removeEventListener('click', swallow, true), ms)
}
