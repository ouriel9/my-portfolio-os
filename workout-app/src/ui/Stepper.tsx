/**
 * Stepper — "− value +" with press-and-hold auto-repeat (X3). The value is a
 * spinbutton (ArrowUp/Down, PageUp/Down = ×5, Home/End = min/max).
 * In RTL the row mirrors (− on the right), digits stay LTR.
 *
 *   <Stepper label="משקל" value={kg} onValueChange={setKg} step={2.5} min={0} unit="ק״ג" />
 *   <Stepper label="חזרות" value={reps} onValueChange={setReps} step={1} min={0} max={100} size="md" />
 *   <Stepper … onValueClick={() => setPadOpen(true)} />   // tap the number to type it on <NumberPad>
 *
 * Steps come from the exercise/equipment increment (2.5 / 1.25 / 5 …, see core/units stepFor()).
 */
import type { KeyboardEvent, ReactNode } from 'react'
import { formatNumber } from '@/core/units'
import { useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { cn } from './cn'
import { MinusIcon, PlusIcon } from './icons'
import { Num } from './Num'
import { uiStrings } from './strings'
import { useAutoRepeat } from './useAutoRepeat'

export interface StepperProps {
  value: number
  onValueChange: (value: number) => void
  /** Accessible name, e.g. "משקל" / "Reps". */
  label: string
  step?: number
  min?: number
  max?: number
  /** Small unit after the value ("ק״ג"). */
  unit?: ReactNode
  /** Custom formatting (default: trailing zeros dropped, Western digits). */
  format?: (value: number) => string
  /** lg = 56 buttons + 32 px numeral (logging); md = 44 buttons + 20 px numeral. */
  size?: 'lg' | 'md'
  /** Makes the value tappable (e.g. to open a NumberPad). */
  onValueClick?: () => void
  disabled?: boolean
  className?: string
}

const decimalsOf = (n: number) => {
  const s = String(n)
  const i = s.indexOf('.')
  return i < 0 ? 0 : s.length - i - 1
}

export function Stepper({
  value,
  onValueChange,
  label,
  step = 1,
  min = 0,
  max = Number.POSITIVE_INFINITY,
  unit,
  format,
  size = 'lg',
  onValueClick,
  disabled,
  className,
}: StepperProps) {
  const t = useStrings(uiStrings)
  const dp = Math.max(decimalsOf(step), decimalsOf(value))
  const clamp = (v: number) => Math.min(max, Math.max(min, Number(v.toFixed(dp))))

  const valueRef = { current: value }
  const change = (delta: number) => {
    const next = clamp(valueRef.current + delta)
    if (next !== valueRef.current) {
      select()
      valueRef.current = next
      onValueChange(next)
    }
  }

  const canDec = !disabled && value > min
  const canInc = !disabled && value < max
  const dec = useAutoRepeat(() => change(-step), { disabled: !canDec })
  const inc = useAutoRepeat(() => change(step), { disabled: !canInc })

  const onKeyDown = (e: KeyboardEvent) => {
    if (disabled) return
    const map: Record<string, number | 'min' | 'max'> = {
      ArrowUp: step,
      ArrowRight: step,
      ArrowDown: -step,
      ArrowLeft: -step,
      PageUp: step * 5,
      PageDown: -step * 5,
      Home: 'min',
      End: 'max',
    }
    let k = map[e.key]
    if (k === undefined) return
    e.preventDefault()
    // Horizontal arrows follow the visual direction of the − / + buttons.
    if ((e.key === 'ArrowRight' || e.key === 'ArrowLeft') && getComputedStyle(e.currentTarget).direction === 'rtl')
      k = -(k as number)
    if (k === 'min') return Number.isFinite(min) && onValueChange(min)
    if (k === 'max') return Number.isFinite(max) && onValueChange(max)
    change(k)
  }

  const text = format ? format(value) : formatNumber(value)
  const btn = cn(
    'press grid shrink-0 place-items-center rounded-md bg-tonal text-ink active:bg-press disabled:opacity-40',
    size === 'lg' ? 'size-14 [&_svg]:size-6' : 'size-11 [&_svg]:size-5',
  )

  return (
    // Container query: on a very narrow row (320 px at 200 % text) the value takes its own line.
    <div role="group" aria-label={label} className={cn('@container', className)}>
      <div className="flex flex-wrap items-center gap-2">
        <button
          type="button"
          aria-label={`${t.decrease} ${label}`}
          disabled={!canDec}
          className={cn(btn, '@max-[16rem]:flex-1')}
          {...dec}
        >
          <MinusIcon weight="bold" />
        </button>
        <div
          role="spinbutton"
          tabIndex={disabled ? -1 : 0}
          aria-label={label}
          aria-valuenow={value}
          aria-valuemin={Number.isFinite(min) ? min : undefined}
          aria-valuemax={Number.isFinite(max) ? max : undefined}
          aria-valuetext={typeof unit === 'string' ? `${text} ${unit}` : text}
          aria-disabled={disabled || undefined}
          onKeyDown={onKeyDown}
          onClick={onValueClick}
          className={cn(
            'flex min-w-0 flex-1 items-center justify-center rounded-md outline-offset-[-2px] select-none',
            '@max-[16rem]:order-first @max-[16rem]:basis-full',
            size === 'lg' ? 'h-14 text-num font-bold' : 'h-11 text-title',
            onValueClick && 'press cursor-pointer active:bg-press',
            disabled && 'opacity-40',
          )}
        >
          <Num value={text} unit={unit} condensed={size === 'lg'} />
        </div>
        <button
          type="button"
          aria-label={`${t.increase} ${label}`}
          disabled={!canInc}
          className={cn(btn, '@max-[16rem]:flex-1')}
          {...inc}
        >
          <PlusIcon weight="bold" />
        </button>
      </div>
    </div>
  )
}
