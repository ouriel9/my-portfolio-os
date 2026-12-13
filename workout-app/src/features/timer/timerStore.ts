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
  /**
   * Optional, complete and already localized "next" line, e.g. "Next: set 3 · 80 kg × 8".
   * Shown verbatim in the rest dock and the Android notification (wrap nothing: the timer
   * module isolates it for bidi).
   */
  next?: string
  sessionId?: string
  sessionExerciseId?: string
  /** The set the "next" line describes; the workout screen re-derives `next` when that set is edited. */
  nextSetId?: string
  /** Session exercise of the set that started this rest (the dock names the exercise when the rest moves on to another). */
  fromSessionExerciseId?: string
  /** The set whose tick started this rest (unticking it takes the rest back). */
  fromSetId?: string
}

export interface TimerState {
  /** Running: absolute end time. null when idle or paused. */
  endsAt: number | null
  /** Total duration of the current rest (for the progress ring), seconds. */
  totalSec: number
  /** When paused: seconds left. */
  pausedLeftSec: number | null
  meta: RestMeta | null
  /** When the current rest was started (epoch ms); identifies one rest across ±15 / pause. */
  startedAt: number | null
  /** Bumps every time a rest finishes naturally (for the "rest over" cue). */
  finishedAt: number | null

  start: (seconds: number, meta: RestMeta) => void
  adjust: (deltaSec: number) => void
  skip: () => void
  pause: () => void
  resume: () => void
  /** Patch the running (or paused) rest's meta, e.g. a fresh "next" line. No-op when idle. */
  updateMeta: (patch: Partial<RestMeta>) => void
  /**
   * Called by the ticker / native layer when the end time has passed. `at` = when the rest
   * really ended (defaults to now); a late finish passes `endsAt` so the in-app cue doesn't replay.
   */
  markFinished: (at?: number) => void
}

export const useTimer = create<TimerState>()(
  persist(
    (set, get) => ({
      endsAt: null,
      totalSec: 0,
      pausedLeftSec: null,
      meta: null,
      startedAt: null,
      finishedAt: null,

      start: (seconds, meta) => {
        const s = Math.max(1, Math.round(seconds))
        const now = Date.now()
        set({ endsAt: now + s * 1000, totalSec: s, pausedLeftSec: null, meta, startedAt: now, finishedAt: null })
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
      updateMeta: (patch) => {
        const { meta, endsAt, pausedLeftSec } = get()
        if (!meta || (endsAt == null && pausedLeftSec == null)) return
        const next = { ...meta, ...patch }
        const keys = Object.keys(next) as (keyof RestMeta)[]
        if (keys.every((k) => next[k] === meta[k])) return
        set({ meta: next })
      },
      markFinished: (at) => set({ endsAt: null, pausedLeftSec: null, finishedAt: at ?? Date.now() }),
    }),
    {
      name: 'forma.timer',
      partialize: (s) => ({
        endsAt: s.endsAt,
        totalSec: s.totalSec,
        pausedLeftSec: s.pausedLeftSec,
        meta: s.meta,
        startedAt: s.startedAt,
      }),
    },
  ),
)

/**
 * Keep two open tabs (or the installed PWA and a browser tab) on the same rest: another tab's
 * write to the persisted state is picked up here. Idempotent; called from initRestTimerSync().
 */
let crossTab = false
export function syncTimerAcrossTabs() {
  if (crossTab || typeof window === 'undefined') return
  crossTab = true
  window.addEventListener('storage', (e) => {
    if (e.key === useTimer.persist.getOptions().name) void useTimer.persist.rehydrate()
  })
}

/** Seconds left (fractional) at time `now`; 0 when idle. */
export function remainingSec(s: Pick<TimerState, 'endsAt' | 'pausedLeftSec'>, now = Date.now()): number {
  if (s.pausedLeftSec != null) return s.pausedLeftSec
  if (s.endsAt == null) return 0
  return Math.max(0, (s.endsAt - now) / 1000)
}

export const isTimerActive = (s: Pick<TimerState, 'endsAt' | 'pausedLeftSec'>) =>
  s.endsAt != null || s.pausedLeftSec != null
