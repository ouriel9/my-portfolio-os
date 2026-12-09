/**
 * The big number of the focus screen and the lines around it:
 *  - ready:   the target ("80 ק״ג × 8"; "הגדרת משקל" when there is no load yet), tap = change it
 *  - working: the set timer counting up (hold timer for timed exercises) + the target line
 *  - rest:    the countdown + bar, then overtime "+0:23" with the "ready" accent pill, and the
 *             next set's meta line
 * Numbers are scoreboard numerals (tabular, condensed / compressed), sized to fit one line.
 */
import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import type { LogType } from '@/core/types'
import { formatWeight } from '@/core/units'
import { useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from '@/ui/cn'
import { formatClock } from '@/ui/Duration'
import { Num } from '@/ui/Num'
import { useUnitLabel, useUnits } from '@/ui/units'
import { tpl } from '@/features/workout/tpl'
import type { FocusValues } from '../machine'
import { focusStrings } from '../strings'
import { Load } from './Load'

/* ───────────────────────── Fit one line ───────────────────────── */

/**
 * One line of big text, scaled down (never up) so it fits the width. `fitKey` changes whenever
 * the text does (timers: only when their length changes; the numerals are tabular).
 */
export function FitLine({
  children,
  max,
  min,
  fitKey,
  hero,
  className,
}: {
  children: ReactNode
  /** px */
  max: number
  min: number
  fitKey: string
  /** The screen's hero numeral (FocusMain sizes it to the free height: `data-hero-num`). */
  hero?: boolean
  className?: string
}) {
  const ref = useRef<HTMLDivElement>(null)
  const inner = useRef<HTMLSpanElement>(null)
  const [size, setSize] = useState(max)
  const [width, setWidth] = useState(0)
  useLayoutEffect(() => {
    const el = ref.current
    const content = inner.current
    if (!el || !content) return
    el.style.fontSize = `${max}px`
    const need = content.getBoundingClientRect().width
    const avail = el.clientWidth
    const next = avail > 0 && need > avail ? Math.max(min, Math.floor((max * avail) / need) - 1) : max
    el.style.fontSize = `${next}px`
    setSize(next)
  }, [fitKey, width, max, min])
  useEffect(() => {
    const el = ref.current
    if (!el || typeof ResizeObserver === 'undefined') return
    const ro = new ResizeObserver(([e]) => setWidth(Math.round(e.contentRect.width)))
    ro.observe(el)
    return () => ro.disconnect()
  }, [])
  return (
    <div
      ref={ref}
      style={{ fontSize: size }}
      data-hero-num={hero ? '' : undefined}
      className={cn('w-full shrink-0 overflow-hidden text-center leading-none whitespace-nowrap', className)}
    >
      <span ref={inner} className="inline-block">
        {children}
      </span>
    </div>
  )
}

const BIG = 'font-bold text-ink'
const UNIT = 'ms-[0.18em] text-[0.3em] font-semibold text-ink-2 [font-stretch:100%] [font-variation-settings:normal]'

/** "80 ק״ג × 8" at hero size: load in big numerals with a small unit, reps after a quiet "×". */
export function BigLoad({ values, logType, perHand }: { values: FocusValues; logType: LogType; perHand: boolean }) {
  const t = useStrings(focusStrings)
  const c = useStrings(common)
  const units = useUnits()
  const unit = useUnitLabel()
  const rtl = useLocale() === 'he'
  const kg = values.weightKg
  const reps = values.reps
  const times = reps != null && <span className="mx-[0.12em] text-[0.55em] font-medium text-ink-3">×</span>
  const repsNum = reps != null && <Num value={reps} condensed className={BIG} />

  if (logType === 'duration') return <Num value={formatClock(values.durationSec ?? 0)} condensed className={BIG} />

  if (logType === 'bodyweight_reps' && (kg == null || kg === 0)) {
    return (
      <bdi dir={rtl ? 'rtl' : 'ltr'}>
        <Num value={reps} condensed className={BIG} />
        <span className={UNIT}>{c.reps}</span>
      </bdi>
    )
  }
  const loadText = logType === 'bodyweight_reps' && kg != null && kg > 0 ? `+${formatWeight(kg, units)}` : formatWeight(Math.abs(kg ?? 0), units)
  return (
    <bdi dir={rtl ? 'rtl' : 'ltr'}>
      <Num value={loadText} condensed className={BIG} />
      <span className={UNIT}>
        {unit}
        {perHand && ` ${c.perHand}`}
        {logType === 'bodyweight_reps' && kg != null && kg < 0 && ` ${t.assisted}`}
      </span>
      {times}
      {repsNum}
    </bdi>
  )
}

/** A clock at hero size ("1:23", "+0:23"). Time is never mirrored. */
export function BigClock({ seconds, sign, className }: { seconds: number; sign?: boolean; className?: string }) {
  const text = `${sign ? '+' : ''}${formatClock(seconds)}`
  return (
    <bdi dir="ltr" className={cn('num-compressed font-bold', className)}>
      {text}
    </bdi>
  )
}

/* ───────────────────────── Meta line ───────────────────────── */

/** "טווח 8–12 · בפעם הקודמת 77.5 ק״ג × 10" (each part optional; timed exercises: "טווח 30–45 שנ׳"). */
export function MetaLine({
  logType,
  perHand,
  repMin,
  repMax,
  last,
  className,
}: {
  logType: LogType
  perHand: boolean
  repMin: number
  repMax: number
  last: FocusValues | null
  className?: string
}) {
  const t = useStrings(focusStrings)
  const parts: ReactNode[] = []
  if (repMax > 0) {
    const range = repMin > 0 && repMin !== repMax ? `${repMin}–${repMax}` : String(repMax)
    parts.push(<span key="r">{tpl(logType === 'duration' ? t.rangeSec : t.range, { range: <Num value={range} /> })}</span>)
  }
  if (last && (last.reps != null || last.durationSec != null || last.weightKg != null))
    parts.push(
      <span key="l">
        {tpl(t.lastTime, { value: <Load values={last} logType={logType} perHand={perHand} /> })}
      </span>,
    )
  if (!parts.length) return null
  return (
    <p className={cn('text-center text-body text-ink-2', className)}>
      {parts.map((p, i) => (
        <span key={i}>
          {i > 0 && <span aria-hidden className="text-ink-3">{' · '}</span>}
          {p}
        </span>
      ))}
    </p>
  )
}
