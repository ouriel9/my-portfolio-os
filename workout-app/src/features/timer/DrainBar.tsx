/**
 * Draining rest bar: the remaining share of the rest.
 *
 * Direction rule (design-principles D5, picked once for the whole app): the rest bar is TIME,
 * so it is never mirrored. It is a gauge anchored to the physical left that empties toward the
 * left in both Hebrew and English, exactly like the charts keep time left → right.
 *
 * Motion: one linear Web Animation from the current share to 0 over the remaining time
 * (compositor-driven `transform`, no per-frame JS), recreated only when the rest changes
 * (±15, pause, resume). Paused or reduced motion: a static width that steps once per second.
 * In the last 10 s the fill turns yellow (the plate-code yellow, `bg-day-b`).
 */
import { useLayoutEffect, useRef } from 'react'
import { cn } from '@/ui/cn'
import { useReducedMotion } from '@/ui/motion'
import type { RestClock } from './useRestClock'

export const WARN_SECONDS = 10

export function DrainBar({ clock, className, finished }: { clock: RestClock; className?: string; finished?: boolean }) {
  const fill = useRef<HTMLDivElement>(null)
  const reduced = useReducedMotion()
  const animate = clock.running && !reduced && !finished
  // Live animation: restart only when the rest itself changes. Static: follow the displayed second.
  const key = animate ? `run|${clock.endsAt}|${clock.totalSec}` : `static|${finished ? 0 : clock.fraction.toFixed(4)}`

  useLayoutEffect(() => {
    const el = fill.current
    if (!el) return
    const from = finished ? 0 : clock.fraction
    el.style.transform = `scaleX(${from})`
    if (!animate || typeof el.animate !== 'function' || clock.remainingMs <= 0) return
    const anim = el.animate([{ transform: `scaleX(${from})` }, { transform: 'scaleX(0)' }], {
      duration: clock.remainingMs,
      easing: 'linear',
      fill: 'forwards',
    })
    return () => anim.cancel()
  }, [key]) // `key` captures everything that matters (deliberately not the per-second clock)

  const warn = clock.active && !finished && clock.remainingSec <= WARN_SECONDS
  return (
    <div dir="ltr" aria-hidden className={cn('relative overflow-hidden bg-sunk', className)}>
      <div
        ref={fill}
        className={cn(
          'absolute inset-y-0 start-0 w-full origin-left transition-colors duration-slow',
          warn ? 'bg-day-b' : clock.paused ? 'bg-ink-3' : 'bg-ink',
        )}
      />
    </div>
  )
}
