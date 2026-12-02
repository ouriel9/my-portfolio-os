/**
 * After a FRESH finish (the hold is shorter than the 3 s freshness window, so a finish adopted
 * on resume/reload never shows), keep the "rest over" state on screen for a moment so the
 * 240 ms chalk-white flash and the label can be seen.
 * Computed during render (no one-frame gap in which the rest looks "gone"), cleared by a timer.
 * Returns the finishedAt being shown, or null.
 */
import { useEffect, useState } from 'react'

export const FINISHED_HOLD_MS = 2600

export function useFinishFlash(finishedAt: number | null): number | null {
  const [expired, setExpired] = useState<number | null>(null)
  const age = finishedAt == null ? Infinity : Date.now() - finishedAt
  const shown = finishedAt != null && expired !== finishedAt && age >= -1000 && age < FINISHED_HOLD_MS ? finishedAt : null

  useEffect(() => {
    if (shown == null) return
    const t = setTimeout(() => setExpired(shown), Math.max(0, FINISHED_HOLD_MS - (Date.now() - shown)))
    return () => clearTimeout(t)
  }, [shown])

  return shown
}
