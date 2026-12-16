/**
 * The rest count on the phone (3.2.0, requests §9, D57, D64): one component for the workout
 * screen's rest dock and its slim strip, the keypad's strip, the expanded scoreboard, focus mode
 * and the workout bar, so every surface reads the rest the same way.
 *
 *  - The time left (default) or, with `Settings.restCountUp`, the time since the rest began.
 *  - With `Settings.restShowTotal`, the rest's length after it: "1:22 / 2:00", the total smaller
 *    and quieter on the digits' baseline. `totalBelow` puts it on a small line of its own instead
 *    ("מתוך 2:00"), where the digits fill the width (the focus hero).
 *  - Past the end it reads the overtime, "+0:26", in both directions and without a total.
 *
 * The ring, the drain bar and the colours keep showing the time left; only the number changes.
 */
import { useSettings } from '@/app/settings'
import { useStrings } from '@/i18n'
import { Num, type NumProps } from '@/ui'
import { cn } from '@/ui/cn'
import { clock, restClock, type RestDisplay } from './restDisplay'
import { timerStrings } from './strings'

/** Num's size tokens, on the wrapper when a total follows (the total is sized from the digits). */
const SIZE = { num: 'text-num', 'num-lg': 'text-num-lg', timer: 'text-num-timer' } as const

/** The owner's two rest-display settings. */
export function useRestDisplay(): RestDisplay {
  const s = useSettings()
  return { restCountUp: s.restCountUp, restShowTotal: s.restShowTotal }
}

/** The overtime: "+0:26" (from the rest's end, in both directions, never with a total). */
export const overtimeText = (overSec: number): string => `+${clock(Math.max(0, overSec))}`

/** The overtime as digits, LTR-isolated so the "+" stays before them in a Hebrew line. */
export function Overtime({ sec, condensed, className }: { sec: number; condensed?: NumProps['condensed']; className?: string }) {
  return (
    <span dir="ltr" className="[unicode-bidi:isolate]">
      <Num value={overtimeText(sec)} condensed={condensed} className={className} />
    </span>
  )
}

/** The count as text for an accessible name or a one-line label ("1:22 / 2:00", "+0:26"). */
export function restCountText(leftSec: number, totalSec: number, d: Partial<RestDisplay>): string {
  const { count, total } = restClock(leftSec, totalSec, d)
  return total ? `${count} / ${total}` : count
}

export function RestCount({
  leftSec,
  totalSec,
  size,
  condensed = 'compressed',
  className,
  totalClassName,
  totalBelow,
}: {
  /** The time left in whole seconds; below 0 the overtime. */
  leftSec: number
  totalSec: number
  size?: NumProps['size']
  condensed?: NumProps['condensed']
  className?: string
  /** The total's own look (default: 45 % of the digits, ink-2). */
  totalClassName?: string
  /** The total on a small line under the digits ("מתוך 2:00"), not after them. */
  totalBelow?: boolean
}) {
  const d = useRestDisplay()
  const t = useStrings(timerStrings)
  const { count, total } = restClock(leftSec, totalSec, d)
  if (!total) return <Num value={count} size={size} condensed={condensed} className={className} />
  const digits = <Num value={count} condensed={condensed} className={className} />
  if (totalBelow)
    return (
      <span className={cn('inline-flex flex-col items-center', size && size !== 'inherit' && SIZE[size])}>
        {digits}
        <span data-rest-total="" className={cn('text-title font-semibold text-ink-2', totalClassName)}>
          {t.ofTotal.split('{total}')[0]}
          <Num value={total} />
          {t.ofTotal.split('{total}')[1]}
        </span>
      </span>
    )
  return (
    // LTR, as the clock: "1:22 / 2:00" never reverses in Hebrew.
    <span dir="ltr" className={cn('inline-flex items-baseline gap-[0.15em] whitespace-nowrap [unicode-bidi:isolate]', size && size !== 'inherit' && SIZE[size])}>
      {digits}
      <span data-rest-total="" className={cn('text-[0.45em] font-semibold text-ink-2', totalClassName)}>
        /&#8201;
        <Num value={total} condensed={condensed} />
      </span>
    </span>
  )
}
