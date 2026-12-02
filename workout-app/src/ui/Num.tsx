/**
 * Num — every number on screen goes through this (or <Weight>/<Duration>).
 * Large value + small, lighter unit on the same baseline, tabular digits, wrapped in
 * <bdi dir="ltr"> so "82.5 ק״ג × 8" never reorders inside Hebrew text (W3, D1).
 *
 *   <Num value={8} />                                  // inherits size: inline in a sentence/row
 *   <Num value={82.5} unit="ק״ג" size="num" condensed />  // 32 px set-input numeral
 *   <Num value={delta} sign unit="ק״ג" />                // "+2.5 ק״ג" / "−1 ק״ג"
 *   <Num value={null} />                               // "–"
 *
 * Numbers are formatted with Western digits, trailing ".0" dropped, up to `maxDecimals`.
 */
import type { ReactNode } from 'react'
import { formatNumber } from '@/core/units'
import { cn } from './cn'

export type NumSize = 'inherit' | 'num' | 'num-lg' | 'timer'

export interface NumProps {
  value: number | string | null | undefined
  unit?: ReactNode
  /** inherit (default) | num 32 | num-lg 56 | timer clamp(80–144). */
  size?: NumSize
  /** Scoreboard voice: true = wdth 75, 'compressed' = wdth 62.5 (timer). */
  condensed?: boolean | 'compressed'
  maxDecimals?: number
  /** Prefix "+" for positive values and a true minus sign for negatives (deltas, D7). */
  sign?: boolean
  placeholder?: string
  className?: string
  unitClassName?: string
}

const sizes: Record<NumSize, string> = {
  inherit: '',
  num: 'text-num',
  'num-lg': 'text-num-lg',
  timer: 'text-num-timer',
}

export function formatNum(value: number | string | null | undefined, maxDecimals = 2, sign = false, placeholder = '–') {
  if (value == null || value === '') return placeholder
  if (typeof value === 'string') return value
  if (!Number.isFinite(value)) return placeholder
  const s = formatNumber(Math.abs(value), maxDecimals)
  if (value < 0 && s !== '0') return `−${s}`
  return sign && value > 0 ? `+${s}` : s
}

export function Num({
  value,
  unit,
  size = 'inherit',
  condensed,
  maxDecimals = 2,
  sign,
  placeholder,
  className,
  unitClassName,
}: NumProps) {
  return (
    <bdi
      dir="ltr"
      className={cn(
        'whitespace-nowrap',
        condensed === 'compressed' ? 'num-compressed' : condensed ? 'num-condensed' : 'num',
        sizes[size],
        className,
      )}
    >
      {formatNum(value, maxDecimals, sign, placeholder)}
      {unit != null && unit !== '' && (
        <span
          className={cn(
            'ms-[0.25em] align-baseline font-medium text-ink-2 [font-stretch:100%] [font-variation-settings:normal]',
            size === 'inherit' ? 'text-[max(0.8125em,0.8125rem)]' : 'text-[max(0.8125rem,0.4em)]',
            unitClassName,
          )}
        >
          {unit}
        </span>
      )}
    </bdi>
  )
}
