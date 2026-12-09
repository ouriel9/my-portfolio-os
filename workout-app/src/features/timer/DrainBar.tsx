/**
 * The rest bar: the ELAPSED share of the rest, filling up (v3, V3-WORKOUT-UX §3.11: the same bar as
 * the workout screen's, so both modes read alike: full = time to lift).
 *
 * Direction rule (design-principles D5, picked once for the whole app): the rest bar is TIME,
 * so it is never mirrored. It is anchored to the physical left and fills toward the right in both
 * Hebrew and English, exactly like the charts keep time left → right.
 *
 * Motion: one linear Web Animation from the elapsed share to 1 over the remaining time
 * (compositor-driven `transform`, no per-frame JS), recreated only when the rest changes
 * (±, pause, resume). Paused or reduced motion: a static width that steps once per second.
 * In the last 10 s the bar turns yellow (the plate-code yellow, `bg-day-b`): dark theme, the
 * fill turns yellow on the near-black track; light theme, the yellow is too pale to read as a
 * fill on the light track (≈1.5:1), so the TRACK turns yellow and the fill stays ink (9.5:1).
 * The dock and scoreboard also say it in words ("Almost done"), so colour is never the only cue.
 * The name stays `DrainBar` for its importers.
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
    const from = finished ? 1 : 1 - clock.fraction
    el.style.transform = `scaleX(${from})`
    if (!animate || typeof el.animate !== 'function' || clock.remainingMs <= 0) return
    const anim = el.animate([{ transform: `scaleX(${from})` }, { transform: 'scaleX(1)' }], {
      duration: clock.remainingMs,
      easing: 'linear',
      fill: 'forwards',
    })
    return () => anim.cancel()
  }, [key]) // `key` captures everything that matters (deliberately not the per-second clock)

  const warn = clock.active && !finished && clock.remainingSec <= WARN_SECONDS
  return (
    <div
      dir="ltr"
      aria-hidden
      data-warn={warn || undefined}
      className={cn('relative overflow-hidden transition-colors duration-slow', warn ? 'bg-sunk light:bg-day-b' : 'bg-sunk', className)}
    >
      <div
        ref={fill}
        className={cn(
          'absolute inset-y-0 left-0 w-full origin-left transition-colors duration-slow',
          warn ? 'bg-day-b light:bg-ink' : clock.paused ? 'bg-ink-3' : 'bg-ink',
        )}
      />
    </div>
  )
}
