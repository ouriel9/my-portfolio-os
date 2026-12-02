/**
 * The rest clock for UI: re-derives everything from `endsAt` and the wall clock, re-rendering
 * once per displayed second (a timeout aligned to the next second boundary, not a counter),
 * and immediately when the page becomes visible again.
 */
import { useEffect, useState } from 'react'
import { useShallow } from 'zustand/react/shallow'
import { useTimer, type RestMeta } from './timerStore'

export interface RestClock {
  /** A rest is running or paused. */
  active: boolean
  running: boolean
  paused: boolean
  /** Whole seconds shown on the clock (ceil: 0.2 s left shows 0:01). */
  remainingSec: number
  /** Exact remaining milliseconds (for the bar). */
  remainingMs: number
  totalSec: number
  /** Remaining share of the rest, 1 → 0. */
  fraction: number
  endsAt: number | null
  startedAt: number | null
  meta: RestMeta | null
  finishedAt: number | null
}

/** Pure: the clock at time `now`. */
export function readClock(
  s: { endsAt: number | null; pausedLeftSec: number | null; totalSec: number; meta: RestMeta | null; finishedAt: number | null; startedAt?: number | null },
  now: number,
): RestClock {
  const paused = s.pausedLeftSec != null
  const running = s.endsAt != null
  const remainingMs = paused ? s.pausedLeftSec! * 1000 : running ? Math.max(0, s.endsAt! - now) : 0
  const total = Math.max(1, s.totalSec)
  return {
    active: paused || running,
    running,
    paused,
    remainingSec: Math.max(0, Math.ceil(remainingMs / 1000 - 1e-6)),
    remainingMs,
    totalSec: s.totalSec,
    fraction: Math.min(1, Math.max(0, remainingMs / (total * 1000))),
    endsAt: s.endsAt,
    startedAt: s.startedAt ?? null,
    meta: s.meta,
    finishedAt: s.finishedAt,
  }
}

export function useRestClock(): RestClock {
  const s = useTimer(
    useShallow((x) => ({
      endsAt: x.endsAt,
      pausedLeftSec: x.pausedLeftSec,
      totalSec: x.totalSec,
      meta: x.meta,
      finishedAt: x.finishedAt,
      startedAt: x.startedAt,
    })),
  )
  const [now, setNow] = useState(() => Date.now())

  useEffect(() => {
    setNow(Date.now())
    if (s.endsAt == null) return
    const endsAt = s.endsAt
    let timer: ReturnType<typeof setTimeout>
    const tick = () => {
      const t = Date.now()
      setNow(t)
      const left = endsAt - t
      if (left <= 0) return
      // Wake just after the displayed second changes (ceil boundary).
      const toBoundary = left % 1000 || 1000
      timer = setTimeout(tick, toBoundary + 8)
    }
    tick()
    const onVisible = () => {
      if (document.visibilityState === 'visible') {
        clearTimeout(timer)
        tick()
      }
    }
    document.addEventListener('visibilitychange', onVisible)
    return () => {
      clearTimeout(timer)
      document.removeEventListener('visibilitychange', onVisible)
    }
  }, [s.endsAt])

  return readClock(s, s.endsAt != null ? now : Date.now())
}
