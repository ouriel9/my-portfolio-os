/**
 * Rest quick entry for the set just logged, side by side so the rest screen keeps its big button:
 * reps (big − value +) and the load by the exercise's step (added load for bodyweight work:
 * "BW" at 0, "+5", "−10" assisted), or the hold seconds for timed exercises. Long-press repeats;
 * every change is written at once (`updateSet` through the reducer; in the done state, directly).
 * A loaded set logged without a weight (a press on the notification or the watch) shows "—", not
 * 0, and its first + puts in the exercise's starting load (`startKg`: the empty bar on a barbell).
 */
import type { KeyboardEvent, ReactNode } from 'react'
import type { LogType } from '@/core/types'
import { formatNumber, fromDisplayClean } from '@/core/units'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { select } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { MinusIcon, PlusIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { uiStrings } from '@/ui/strings'
import { useAutoRepeat } from '@/ui/useAutoRepeat'
import { useUnitLabel, useUnits } from '@/ui/units'
import { tpl, tplText } from '@/features/workout/tpl'
import { displayLoad, displayStep } from '../controller'
import type { FocusValues } from '../machine'
import { focusStrings } from '../strings'

export interface RestPanelProps {
  logType: LogType
  perHand: boolean
  /** The logged set's number / class (label "Set 2 logged"). */
  number: number
  warmup: boolean
  values: FocusValues
  stepKg: number
  /** Where the load starts when the set has none (controller `startingLoadKg`). */
  startKg: number
  onReps: (reps: number) => void
  onWeight: (kg: number) => void
  onDuration: (sec: number) => void
  /** The logged set's exercise, when the screen already shows the next one. */
  exerciseName?: string
  className?: string
}

export function RestPanel({ logType, perHand, number, warmup, values, stepKg, startKg, onReps, onWeight, onDuration, exerciseName, className }: RestPanelProps) {
  const t = useStrings(focusStrings)
  const c = useStrings(common)
  const units = useUnits()
  const unit = useUnitLabel()
  const bw = logType === 'bodyweight_reps'
  const step = displayStep(stepKg, units)
  const kg = values.weightKg
  const showWeight = logType === 'weight_reps' || bw || (logType === 'duration' && kg != null && kg !== 0)
  const title = warmup ? t.loggedWarmup : t.loggedSet

  return (
    <section aria-label={tplText(title, { n: number })} className={cn('flex shrink-0 flex-col gap-1.5', className)}>
      <p className="truncate text-caption text-ink-2">
        {exerciseName && <>{exerciseName} · </>}
        {tpl(title, { n: <Num value={number} /> })}
      </p>
      <div className="flex gap-3">
        {logType === 'duration' ? (
          <QuickStepper
            className="flex-1"
            size="lg"
            label={t.hold}
            caption={`${t.hold} · ${c.sec}`}
            value={values.durationSec ?? 0}
            onChange={onDuration}
            step={5}
            min={0}
            max={3600}
          />
        ) : (
          <QuickStepper className="flex-1" size="lg" label={t.reps} value={values.reps ?? 0} onChange={onReps} step={1} min={0} max={200} />
        )}
        {showWeight && (
          <QuickStepper
            className="flex-[1.2]"
            size="md"
            label={bw ? t.addedWeight : t.weight}
            caption={`${bw ? t.addedWeight : t.weight} · ${perHand ? `${unit} ${c.perHand}` : unit}`}
            // Bodyweight work without a load is "BW" (0 added); a loaded set without one is unknown.
            value={kg == null && !bw ? null : displayLoad(kg ?? 0, units)}
            start={displayLoad(startKg, units)}
            emptyLabel={t.noLoad}
            onChange={(v) => onWeight(fromDisplayClean(v, units) || 0)}
            step={step}
            min={bw ? -200 : 0}
            max={units === 'lb' ? 2000 : 1000}
            format={(v) => (!bw ? formatNumber(v) : v > 0 ? `+${formatNumber(v)}` : v < 0 ? `−${formatNumber(-v)}` : formatNumber(v))}
            zeroLabel={bw ? t.bodyweightShort : undefined}
          />
        )}
      </div>
    </section>
  )
}

/* ───────────────────────── Compact stepper ───────────────────────── */

const decimalsOf = (n: number) => {
  const s = String(n)
  const i = s.indexOf('.')
  return i < 0 ? 0 : s.length - i - 1
}

/**
 * − value + in one row that fits half a phone width (the shared <Stepper> puts the value on its
 * own line below 16rem). Same semantics: group + spinbutton, arrow keys, press-and-hold repeat,
 * a selection haptic per step.
 */
function QuickStepper({
  label,
  caption,
  value: current,
  start,
  emptyLabel,
  onChange,
  step,
  min,
  max,
  format,
  zeroLabel,
  size,
  className,
}: {
  label: string
  caption?: ReactNode
  /** null: no value yet ("—"); + then sets `start`, − does nothing. */
  value: number | null
  start?: number
  /** Spoken for a null value. */
  emptyLabel?: string
  onChange: (v: number) => void
  step: number
  min: number
  max: number
  format?: (v: number) => string
  /** Shown (small) instead of "0", e.g. "BW" for no added load. */
  zeroLabel?: string
  size: 'lg' | 'md'
  className?: string
}) {
  const u = useStrings(uiStrings)
  const empty = current == null
  const value = current ?? start ?? min
  const dp = Math.max(decimalsOf(step), decimalsOf(value))
  const clamp = (v: number) => Math.min(max, Math.max(min, Number(v.toFixed(dp))))
  const valueRef = { current: current }
  const change = (delta: number) => {
    // From "—" the first step up lands on the start value; a step down has nowhere to go.
    const from = valueRef.current
    const next = from == null ? (delta > 0 ? clamp(value) : null) : clamp(from + delta)
    if (next == null || next === from) return
    select()
    valueRef.current = next
    onChange(next)
  }
  const dec = useAutoRepeat(() => change(-step), { disabled: empty || value <= min })
  const inc = useAutoRepeat(() => change(step), { disabled: !empty && value >= max })
  const onKeyDown = (e: KeyboardEvent) => {
    const k = e.key === 'ArrowUp' ? step : e.key === 'ArrowDown' ? -step : e.key === 'PageUp' ? step * 5 : e.key === 'PageDown' ? -step * 5 : 0
    if (!k) return
    e.preventDefault()
    change(k)
  }
  const word = !empty && value === 0 && zeroLabel ? zeroLabel : null
  const text = empty ? '—' : (word ?? (format ? format(value) : formatNumber(value)))
  // The buttons give way (square, never under 44 px) before the value does: two-digit reps at
  // 360 px, or large system text, keep the number clear of the buttons.
  const btn = cn(
    'press grid aspect-square min-w-[44px] shrink place-items-center rounded-md bg-tonal text-ink active:bg-press disabled:opacity-40',
    size === 'lg' ? 'w-14 [&_svg]:size-6' : 'w-12 [&_svg]:size-5',
  )
  return (
    <div role="group" aria-label={label} className={cn('flex min-w-0 flex-col gap-1', className)}>
      <span aria-hidden className="truncate text-caption text-ink-3">
        {caption ?? label}
      </span>
      <div className="flex items-center gap-1.5">
        {/* Empty: the − keeps its place but is not drawn, so "—" never reads as a second minus. */}
        <button type="button" aria-label={`${u.decrease} ${label}`} disabled={empty || value <= min} className={cn(btn, empty && 'invisible')} {...dec}>
          <MinusIcon weight="bold" />
        </button>
        <div
          role="spinbutton"
          tabIndex={0}
          aria-label={label}
          aria-valuenow={empty ? undefined : value}
          aria-valuemin={min}
          aria-valuemax={max}
          aria-valuetext={empty ? (emptyLabel ?? text) : text}
          onKeyDown={onKeyDown}
          className={cn(
            'flex min-w-min flex-1 items-center justify-center rounded-md font-bold text-ink outline-offset-[-2px] select-none',
            size === 'lg' ? 'h-14 text-[1.875rem]' : 'h-12 text-[1.5rem]',
          )}
        >
          {word ? (
            <span className="text-center text-label leading-tight text-ink-2">{word}</span>
          ) : empty ? (
            <span aria-hidden className="text-ink-3">
              {text}
            </span>
          ) : (
            <Num value={text} condensed />
          )}
        </div>
        <button type="button" aria-label={`${u.increase} ${label}`} disabled={!empty && value >= max} className={btn} {...inc}>
          <PlusIcon weight="bold" />
        </button>
      </div>
    </div>
  )
}
