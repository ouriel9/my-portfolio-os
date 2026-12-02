/**
 * Rest timer state. The single source of truth is an ABSOLUTE end timestamp
 * (`endsAt`, epoch ms) — remaining time is always derived from the clock, never
 * counted down with ticks, so it survives backgrounding, throttled JS, reloads
 * and process death (state is persisted to localStorage).
 */
import { create } from 'zustand'
import { persist } from 'zustand/middleware'

export interface RestMeta {
  /** Exercise name shown in the notification ("Bench press"). */
  label: string
  /** Optional "next: set 3 · 80 kg × 8" line. */
  next?: string
  sessionId?: string
  sessionExerciseId?: string
}

export interface TimerState {
  /** Running: absolute end time. null when idle or paused. */
  endsAt: number | null
  /** Total duration of the current rest (for the progress ring), seconds. */
  totalSec: number
  /** When paused: seconds left. */
  pausedLeftSec: number | null
  meta: RestMeta | null
  /** Bumps every time a rest finishes naturally (for the "rest over" cue). */
  finishedAt: number | null

  start: (seconds: number, meta: RestMeta) => void
  adjust: (deltaSec: number) => void
  skip: () => void
  pause: () => void
  resume: () => void
  /** Called by the ticker / native layer when the end time has passed. */
  markFinished: () => void
}

export const useTimer = create<TimerState>()(
  persist(
    (set, get) => ({
      endsAt: null,
      totalSec: 0,
      pausedLeftSec: null,
      meta: null,
      finishedAt: null,

      start: (seconds, meta) => {
        const s = Math.max(1, Math.round(seconds))
        set({ endsAt: Date.now() + s * 1000, totalSec: s, pausedLeftSec: null, meta, finishedAt: null })
      },
      adjust: (delta) => {
        const { endsAt, pausedLeftSec, totalSec } = get()
        if (pausedLeftSec != null) {
          const left = Math.max(1, pausedLeftSec + delta)
          set({ pausedLeftSec: left, totalSec: Math.max(totalSec + delta, left) })
          return
        }
        if (endsAt == null) return
        const left = (endsAt - Date.now()) / 1000 + delta
        if (left <= 0.5) {
          set({ endsAt: null, pausedLeftSec: null, meta: null })
          return
        }
        set({ endsAt: Date.now() + left * 1000, totalSec: Math.max(totalSec + delta, Math.ceil(left)) })
      },
      skip: () => set({ endsAt: null, pausedLeftSec: null, meta: null }),
      pause: () => {
        const { endsAt } = get()
        if (endsAt == null) return
        set({ pausedLeftSec: Math.max(1, Math.ceil((endsAt - Date.now()) / 1000)), endsAt: null })
      },
      resume: () => {
        const { pausedLeftSec } = get()
        if (pausedLeftSec == null) return
        set({ endsAt: Date.now() + pausedLeftSec * 1000, pausedLeftSec: null })
      },
      markFinished: () => set({ endsAt: null, pausedLeftSec: null, finishedAt: Date.now() }),
    }),
    {
      name: 'forma.timer',
      partialize: (s) => ({ endsAt: s.endsAt, totalSec: s.totalSec, pausedLeftSec: s.pausedLeftSec, meta: s.meta }),
    },
  ),
)

/** Seconds left (fractional) at time `now`; 0 when idle. */
export function remainingSec(s: Pick<TimerState, 'endsAt' | 'pausedLeftSec'>, now = Date.now()): number {
  if (s.pausedLeftSec != null) return s.pausedLeftSec
  if (s.endsAt == null) return 0
  return Math.max(0, (s.endsAt - now) / 1000)
}

export const isTimerActive = (s: Pick<TimerState, 'endsAt' | 'pausedLeftSec'>) =>
  s.endsAt != null || s.pausedLeftSec != null
