/**
 * A signed change with a direction glyph (C6/D7): "↑ +6.5 ק״ג". Never colour-only;
 * stays in ink (colour is reserved for PRs). Vertical arrows are not mirrored.
 */
import type { ReactNode } from 'react'
import { cn } from '@/ui/cn'
import { ArrowDownIcon, ArrowUpIcon, EqualsIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'

export function Delta({
  value,
  text,
  unit,
  suffix,
  className,
}: {
  /** Raw delta (decides the arrow). */
  value: number
  /** Formatted absolute value without sign. */
  text: string
  unit?: ReactNode
  suffix?: ReactNode
  className?: string
}) {
  const flat = Math.abs(value) < 1e-9 || text === '0'
  const Icon = flat ? EqualsIcon : value > 0 ? ArrowUpIcon : ArrowDownIcon
  const sign = flat ? '' : value > 0 ? '+' : '−'
  return (
    // max-w-full: the suffix ("since 24 Sept") truncates first at large text sizes instead
    // of pushing the page sideways; the value itself never shrinks.
    <span className={cn('inline-flex min-w-0 max-w-full items-center gap-1.5', className)}>
      <Icon aria-hidden weight="bold" className="size-4 shrink-0" />
      <Num value={`${sign}${text}`} unit={unit} className="shrink-0 font-semibold text-ink" />
      {suffix && <span className="min-w-0 truncate">{suffix}</span>}
    </span>
  )
}
