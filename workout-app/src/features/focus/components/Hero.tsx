/**
 * The hero (V3-WORKOUT-UX §3.1, §3.4): the one thing read in under a second.
 *  - REST: the time left, `--text-num-hero` (164 px at 412 × 915, 140 at 360 × 780), tabular, LTR.
 *  - GO: the target "80 × 8", fitted to the width (`heroFontPx`, at most 112 px), its parts in
 *    reading order (80 on the start side in Hebrew) with 16 px unit captions under them. Tapping it
 *    (or "✎ שינוי") changes THIS set's target (SET_NEXT), never the set just logged.
 *  - HOLD: the hold's clock, counting down to the target (up without one).
 * Nothing 3D is ever drawn behind these numbers.
 */
import { useEffect, useRef, useState } from 'react'
import type { LogType } from '@/core/types'
import { useLocale, useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { formatClock } from '@/ui/Duration'
import { PencilSimpleIcon } from '@/ui/icons'
import { useUnits } from '@/ui/units'
import type { FocusValues } from '../machine'
import { focusStrings } from '../strings'
import { timerStrings } from '@/features/timer/strings'
import { heroFontPx, heroLoadParts } from '../view'

/**
 * The clock digits: m:ss, LTR isolate, tabular. `px` overrides the token size (the shrink order).
 * `text` replaces the m:ss of `sec` (the rest count as the owner chose it, "+0:26"); `total`
 * ("2:00", requests §9) goes on a small line under the digits, which fill the width.
 */
export function ClockHero({
  sec,
  text,
  total,
  px,
  scale = 1,
  tone,
  label,
}: {
  sec: number
  text?: string
  total?: string
  px?: number | null
  scale?: number
  tone: 'ink' | 'last10'
  label: string
}) {
  const t = useStrings(timerStrings)
  const size = px != null ? `${Math.round(px * scale)}px` : scale !== 1 ? `calc(var(--text-num-hero) * ${scale})` : undefined
  return (
    <div className="flex w-full shrink-0 flex-col items-center">
      <span
        role="timer"
        aria-label={label}
        data-hero="clock"
        dir="ltr"
        style={size ? { fontSize: size } : undefined}
        className={cn(
          'num text-num-hero leading-none font-bold tracking-tight [unicode-bidi:isolate]',
          tone === 'last10' ? 'text-rest light:text-ink' : 'text-ink',
        )}
      >
        {text ?? formatClock(sec)}
      </span>
      {total && (
        <span data-rest-total="" className="mt-1 text-[20px] leading-tight font-semibold text-ink-2">
          {t.ofTotal.split('{total}')[0]}
          <span dir="ltr" className="num [unicode-bidi:isolate]">
            {total}
          </span>
          {t.ofTotal.split('{total}')[1]}
        </span>
      )}
    </div>
  )
}

/** Width of an element, re-measured on resize. */
function useWidth<T extends HTMLElement>() {
  const ref = useRef<T>(null)
  const [w, setW] = useState(0)
  useEffect(() => {
    const el = ref.current
    if (!el) return
    setW(el.clientWidth)
    if (typeof ResizeObserver === 'undefined') return
    const ro = new ResizeObserver(([e]) => setW(Math.round(e.contentRect.width)))
    ro.observe(el)
    return () => ro.disconnect()
  }, [])
  return [ref, w] as const
}

/**
 * The GO target. `cap`: the largest size (112; less when the screen is short). Unit captions
 * ("ק״ג", "חזרות") sit under their numbers in 16 px ink-2.
 */
export function LoadHero({
  values,
  logType,
  perHand,
  cap,
  onChange,
}: {
  values: FocusValues
  logType: LogType
  perHand: boolean
  cap: number
  onChange: () => void
}) {
  const t = useStrings(focusStrings)
  const locale = useLocale()
  const units = useUnits()
  const [ref, width] = useWidth<HTMLButtonElement>()
  const p = heroLoadParts(values, { logType, perHand }, units, locale)
  const px = width > 0 ? Math.max(40, heroFontPx(p.fit || '0', width - 16, cap)) : cap
  const caption = 'text-[16px] leading-tight font-medium text-ink-2'
  const repsCaption = p.num != null ? (logType === 'duration' ? '' : t.repsUnit) : p.repsUnit
  return (
    <div className="flex w-full shrink-0 flex-col items-center gap-1">
      <button
        ref={ref}
        type="button"
        onClick={onChange}
        data-hero="load"
        aria-label={t.changeA11y}
        className="press flex w-full items-start justify-center gap-[0.28em] rounded-lg active:bg-press"
        style={{ fontSize: `${px}px` }}
      >
        {p.num != null && (
          <span className="flex flex-col items-center">
            <span dir="ltr" className="num leading-none font-bold text-ink [unicode-bidi:isolate]">
              {p.num}
            </span>
            <span className={caption}>{p.unit}</span>
          </span>
        )}
        {p.num != null && p.reps != null && (
          <span aria-hidden className="leading-none font-bold text-ink-3">
            ×
          </span>
        )}
        {p.reps != null && (
          <span className="flex flex-col items-center">
            <span dir="ltr" className="num leading-none font-bold text-ink [unicode-bidi:isolate]">
              {p.reps}
            </span>
            {repsCaption ? <span className={caption}>{repsCaption}</span> : null}
          </span>
        )}
        {p.num == null && p.reps == null && <span className="text-[28px] leading-tight font-semibold text-ink-2">{t.noWeight}</span>}
      </button>
      <button
        type="button"
        onClick={onChange}
        data-change=""
        className="press inline-flex h-12 items-center gap-1.5 rounded-full px-4 text-[18px] font-medium text-ink-2 active:bg-press"
      >
        <PencilSimpleIcon aria-hidden size={20} weight="bold" />
        {t.change}
      </button>
    </div>
  )
}

