/**
 * PRMark — a personal record: red underline mark under the value + the word "PR"/"שיא".
 * Colour is never the only cue (C6): mark + word + colour. The reveal is the app's one
 * authored moment (slow spring, once); pair it with haptics.heavy() at the call site.
 *
 *   <PRMark><Weight kg={82.5} /></PRMark>          // value with mark + "שיא"
 *   <PRMark animate><Num value={12} /></PRMark>      // reveal once when the set is logged
 *   <PRMark />                                       // the word alone (e.g. history rows)
 */
import type { ReactNode } from 'react'
import { useStrings } from '@/i18n'
import { cn } from './cn'
import { m, spring } from './motion'
import { uiStrings } from './strings'

export interface PRMarkProps {
  children?: ReactNode
  /** Draw the underline in (scaleX from inline-start) on mount. */
  animate?: boolean
  /** Hide the word (e.g. when a column header already says "PR"). */
  hideLabel?: boolean
  className?: string
}

export function PRMark({ children, animate, hideLabel, className }: PRMarkProps) {
  const t = useStrings(uiStrings)
  const word = (
    <span className="text-caption font-bold text-pr" aria-hidden={children != null && hideLabel ? true : undefined}>
      {t.pr}
    </span>
  )
  if (children == null) {
    return (
      <span className={cn('inline-flex flex-col items-start', className)} title={t.prLong}>
        {word}
        <span aria-hidden className="h-[3px] w-full rounded-full bg-pr" />
      </span>
    )
  }
  return (
    <span className={cn('inline-flex items-baseline gap-1.5', className)}>
      <span className="relative inline-block pb-1">
        {children}
        <m.span
          aria-hidden
          initial={animate ? { scaleX: 0 } : false}
          animate={{ scaleX: 1 }}
          transition={spring.slow}
          className="absolute inset-x-0 bottom-0 h-[3px] rounded-full bg-pr ltr:origin-left rtl:origin-right"
        />
      </span>
      {hideLabel ? <span className="sr-only">{t.prLong}</span> : word}
    </span>
  )
}
