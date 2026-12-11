/**
 * The running hold stopwatch of a timed set (plank, hang…). Like the rest timer,
 * the only state is an ABSOLUTE start time, persisted to localStorage, so the
 * hold survives leaving the logging screen (History tab, the active-workout bar),
 * a reload and the app being killed mid-hold. The workout page derives the
 * running state from it and drops it when its set is gone, done, belongs to
 * another session or now belongs to another exercise.
 */
import { create } from 'zustand'
import { persist } from 'zustand/middleware'

export interface RunningStopwatch {
  sessionId: string
  setId: string
  /** The set's exercise when the hold started ("Replace exercise" re-points the set: the hold is dropped). */
  exerciseId?: string
  /** epoch ms */
  startedAt: number
}

interface StopwatchState {
  running: RunningStopwatch | null
  start: (sw: RunningStopwatch) => void
  /** Clears and returns what was running (null when nothing was). */
  clear: () => RunningStopwatch | null
}

export const useStopwatch = create<StopwatchState>()(
  persist(
    (set, get) => ({
      running: null,
      start: (sw) => set({ running: sw }),
      clear: () => {
        const sw = get().running
        if (sw) set({ running: null })
        return sw
      },
    }),
    { name: 'forma.workout.stopwatch', partialize: (s) => ({ running: s.running }) },
  ),
)

// A hold started in another tab of the same workout shows here too.
if (typeof window !== 'undefined') {
  window.addEventListener('storage', (e) => {
    if (e.key === useStopwatch.persist.getOptions().name) void useStopwatch.persist.rehydrate()
  })
}

/** Whole seconds held so far (at least 1 once stopped, so a tap-tap still logs a value). */
export const heldSeconds = (startedAt: number, now = Date.now()) => Math.max(1, Math.round((now - startedAt) / 1000))
