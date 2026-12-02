/**
 * After a FRESH finish (finishedAt < 3 s old: never on resume/reload), keep the "rest over"
 * state on screen for a moment so the 240 ms chalk-white flash and the label can be seen.
 * Returns the finishedAt being shown, or null.
 */
import { useEffect, useState } from 'react'
import { isFreshFinish } from './nativeSync'

export const FINISHED_HOLD_MS = 2600

export function useFinishFlash(finishedAt: number | null): number | null {
  const [shown, setShown] = useState<number | null>(null)
  useEffect(() => {
    if (finishedAt == null || !isFreshFinish(finishedAt, Date.now())) {
      setShown(null)
      return
    }
    setShown(finishedAt)
    const left = Math.max(0, FINISHED_HOLD_MS - (Date.now() - finishedAt))
    const t = setTimeout(() => setShown(null), left)
    return () => clearTimeout(t)
  }, [finishedAt])
  return shown
}
