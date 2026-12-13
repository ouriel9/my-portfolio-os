/**
 * Classic mode's one tap (V3-WORKOUT-UX §3.11): a sticky bottom bar "✓ סט 2 · 70 ק״ג × 10" that
 * ticks the next set, so the full log is also one tap per set. The exercise's name sits on a small
 * line above it: the set it ticks may belong to an exercise scrolled off the screen. It sits above
 * the RestDock (the dock publishes `--rest-dock-h`) and publishes its own height as `--log-bar-h`,
 * so the page's bottom spacer, the scroll padding and the row scrolling keep rows clear of it.
 *
 * Tonal while a rest runs (the rest is the thing to watch), green otherwise (time to lift), the
 * same colours as the workout screen's button. Hidden while the keypad is docked (it has its own
 * "next") and when no set is left.
 */
import { useLayoutEffect, useRef } from 'react'
import { cn } from '@/ui/cn'
import { CheckIcon } from '@/ui/icons'

export function LogBar({
  label,
  exercise,
  action,
  resting,
  onLog,
}: {
  label: string
  /** The exercise the set belongs to. */
  exercise: string
  /** Read after the label ("סימון כבוצע"), so the button's name has a verb. */
  action: string
  resting: boolean
  onLog: () => void
}) {
  const ref = useRef<HTMLDivElement>(null)
  useLayoutEffect(() => {
    const root = document.documentElement
    const el = ref.current
    if (!el) return
    const apply = () => root.style.setProperty('--log-bar-h', `${el.offsetHeight}px`)
    apply()
    const ro = typeof ResizeObserver !== 'undefined' ? new ResizeObserver(apply) : null
    ro?.observe(el)
    return () => {
      ro?.disconnect()
      root.style.setProperty('--log-bar-h', '0px')
    }
  }, [])
  return (
    <div
      ref={ref}
      data-log-bar=""
      className="fixed inset-x-0 z-timer px-4 pt-2 pb-2"
      style={{ bottom: 'max(var(--rest-dock-h, 0px), var(--safe-bottom, 0px))' }}
    >
      <button
        type="button"
        onClick={onLog}
        className={cn(
          'press mx-auto flex min-h-14 w-full max-w-xl items-center justify-center gap-2 rounded-lg px-4 py-1.5 font-semibold shadow-lg active:brightness-95',
          resting ? 'border border-line bg-raised text-ink light:bg-surface' : 'border border-go-edge bg-go text-go-ink',
        )}
      >
        <CheckIcon aria-hidden size={22} weight="bold" className="shrink-0" />
        <span className="flex min-w-0 flex-col items-center">
          <span aria-hidden data-log-bar-exercise="" className="max-w-full truncate text-[14px] leading-tight font-medium opacity-80">
            {exercise}
          </span>
          <bdi className="min-w-0 text-center text-[18px] leading-tight">{label}</bdi>
        </span>
        {/* Heard as "סט 2 · 70 ק״ג × 10, <exercise>, סימון כבוצע": the set first, as on screen. */}
        <span className="sr-only">{`, ${exercise}, ${action}`}</span>
      </button>
    </div>
  )
}
