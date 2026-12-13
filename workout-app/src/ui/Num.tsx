/**
 * Num — every number on screen goes through this (or <Weight>/<Duration>).
 * Large value + small, lighter unit on the same baseline, tabular digits, isolated
 * in a <bdi> so it never reorders the surrounding text (W3, D1).
 * The value itself is always an LTR run ("80 × 8", "−2.5"). With a unit, the
 * isolate takes the reading direction, so Hebrew reads "70 ק״ג" (unit to the
 * left of the number on screen) and English reads "70 kg".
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
import { useLocale } from '@/i18n'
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
  /** false: no thousands separator (a year, "1990"). Default true ("4,240"). */
  grouping?: boolean
  /**
   * The unit follows the number on the right in Hebrew too ("80 ק״ג"), for a value inside an LTR
   * formula such as "80 ק״ג × 10" (LoadText, a scheme in seconds). Without a unit it changes nothing.
   */
  ltr?: boolean
}

const sizes: Record<NumSize, string> = {
  inherit: '',
  num: 'text-num',
  'num-lg': 'text-num-lg',
  timer: 'text-num-timer',
}

export function formatNum(value: number | string | null | undefined, maxDecimals = 2, sign = false, placeholder = '–') {
  if (value == null || value === '') return placeholder
  // Pre-formatted numeric strings (e.g. from <Weight>) get the same thousands grouping.
  if (typeof value === 'string')
    return /^[−+-]?\d{4,}(\.\d+)?$/.test(value)
      ? value.replace(/(\d+)/, (int) => int.replace(/\B(?=(\d{3})+(?!\d))/g, ','))
      : value
  if (!Number.isFinite(value)) return placeholder
  // Thousands separators for big numbers (session volume "4,240"); digits stay Western.
  const s = formatNumber(Math.abs(value), maxDecimals).replace(/^(\d+)/, (int) =>
    int.length > 3 ? int.replace(/\B(?=(\d{3})+(?!\d))/g, ',') : int,
  )
  if (value < 0 && s !== '0') return `−${s}`
  return sign && value > 0 ? `+${s}` : s
}

/**
 * The served font draws U+2212 at hyphen width, so "−2.5" looked lighter than "+2.5". Each minus
 * sits in a box as wide as "+" and its bar is stretched to the plus bar's length (`.num-minus`
 * in styles/index.css). The text stays a real "−" for screen readers and copy.
 */
function withMinus(text: string): ReactNode {
  if (!text.includes('−')) return text
  return text.split('−').flatMap((part, i) =>
    i === 0
      ? [part]
      : [
          <span key={i} className="num-minus">
            <span>−</span>
          </span>,
          part,
        ],
  )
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
  grouping = true,
  ltr = false,
}: NumProps) {
  const hasUnit = unit != null && unit !== ''
  const rtl = useLocale() === 'he' && hasUnit && !ltr
  const text = grouping || value == null || value === '' ? formatNum(value, maxDecimals, sign, placeholder) : String(value)
  return (
    <bdi
      dir={rtl ? 'rtl' : 'ltr'}
      className={cn(
        'whitespace-nowrap',
        condensed === 'compressed' ? 'num-compressed' : condensed ? 'num-condensed' : 'num',
        sizes[size],
        className,
      )}
    >
      {rtl ? <span dir="ltr">{withMinus(text)}</span> : withMinus(text)}
      {hasUnit && (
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
