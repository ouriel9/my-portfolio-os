/**
 * NumberPad — the in-app numeric keypad that replaces the OS keyboard for weight/reps
 * (user-voice: "custom numeric pad with ± step buttons so the OS keyboard never jumps").
 * Generic: string in, string out. The value always uses "." as decimal separator;
 * parse it with core/units parseDecimal().
 *
 *   const [w, setW] = useState('')
 *   <NumberPadDisplay value={w} placeholder="80" unit="ק״ג" label="משקל" active />
 *   <NumberPad value={w} onValueChange={setW} step={2.5} onNext={() => focusReps()} />
 *   <NumberPad value={reps} onValueChange={setReps} allowDecimal={false} step={1} onDone={save} editKey={setId} />
 *
 * Behaviour
 *  - The first key after mount / after `editKey` changes REPLACES the value (select-all on focus).
 *  - ±step keys adjust the current (or placeholder-less 0) value, clamp at `min`, and repeat on hold.
 *  - Hold ⌫ to clear. Every key gives a light haptic tick.
 *  - The grid is always LTR (like every phone keypad, also in Hebrew); labels stay localised.
 *  - `captureKeyboard` also accepts digits / . , / Backspace / Enter from a hardware keyboard.
 *  - Large text: keys stop growing at 56 px (or 7 % of a tall viewport), digits at 36 px and
 *    the ± / Next / Done labels at 20 px, so the pad always fits under the field it edits.
 *    The action key wraps at spaces only (never hyphenates); keep its label to one short word.
 */
import { useEffect, useId, useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { formatPlain, parseDecimal } from '@/core/units'
import { useLocale, useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { cn } from './cn'
import { BackspaceIcon } from './icons'
import { Num } from './Num'
import { uiStrings } from './strings'
import { useAutoRepeat } from './useAutoRepeat'

export interface NumberPadProps {
  value: string
  onValueChange: (value: string) => void
  allowDecimal?: boolean
  maxDecimals?: number
  maxIntegerDigits?: number
  /** Shows −step / +step keys (e.g. 2.5 for weight, 1 for reps). */
  step?: number
  min?: number
  max?: number
  /** Shows a "Next" action key (moves to the next field). Takes precedence over onDone. */
  onNext?: () => void
  /** Shows a "Done" action key. */
  onDone?: () => void
  nextLabel?: string
  doneLabel?: string
  /**
   * The Next key as a commit ("✓ רישום" on the workout's last field): an icon above the label and
   * the GO green, so it reads as the action that logs, not as a move to another field.
   */
  nextIcon?: ReactNode
  nextTone?: 'primary' | 'go'
  /** Face of the decimal key: the language's mark by default (',' in French, D74). The value always uses '.'. */
  decimalKey?: '.' | ','
  /** Change to start a fresh edit (next key replaces the value), e.g. the active field id. */
  editKey?: string | number
  captureKeyboard?: boolean
  disabled?: boolean
  /**
   * Shorter keys for a pad docked under content that must stay visible (workout):
   * 56 px on normal phones, down to 44 px on short screens / large text.
   */
  compact?: boolean
  className?: string
}

export function NumberPad({
  value,
  onValueChange,
  allowDecimal = true,
  maxDecimals = 2,
  maxIntegerDigits = 4,
  step,
  min = 0,
  max = Number.POSITIVE_INFINITY,
  onNext,
  onDone,
  nextLabel,
  doneLabel,
  nextIcon,
  nextTone = 'primary',
  decimalKey,
  editKey,
  captureKeyboard,
  disabled,
  compact,
  className,
}: NumberPadProps) {
  const t = useStrings(uiStrings)
  const locale = useLocale()
  const [fresh, setFresh] = useState(true)
  const [lastKey, setLastKey] = useState(editKey)
  if (lastKey !== editKey) {
    setLastKey(editKey)
    setFresh(true)
  }

  const state = useRef({ value, fresh })
  state.current = { value, fresh }

  const emit = (next: string) => {
    state.current = { value: next, fresh: false }
    setFresh(false)
    if (next !== value) onValueChange(next)
  }

  const typeDigit = (d: string) => {
    tap()
    const cur = state.current.fresh ? '' : state.current.value
    const [int, frac] = cur.split('.')
    if (frac !== undefined) {
      if (frac.length >= maxDecimals) return
      return emit(cur + d)
    }
    if (int === '0') return emit(d)
    if (int.length >= maxIntegerDigits) return
    emit(cur + d)
  }

  const typeDecimal = () => {
    if (!allowDecimal) return
    tap()
    const cur = state.current.fresh ? '' : state.current.value
    if (cur.includes('.')) return
    emit(cur === '' ? '0.' : cur + '.')
  }

  const backspace = () => {
    tap()
    const cur = state.current.value
    emit(state.current.fresh ? '' : cur.slice(0, -1))
  }

  const clear = () => {
    tap()
    emit('')
  }

  const nudge = (dir: 1 | -1) => {
    if (!step) return
    tap()
    const n = parseDecimal(state.current.value) ?? 0
    const dp = Math.max((String(step).split('.')[1] ?? '').length, maxDecimals)
    const next = Math.min(max, Math.max(min, Number((n + dir * step).toFixed(dp))))
    emit(formatPlain(next, maxDecimals))
  }

  const action = onNext
    ? { label: nextLabel ?? t.next, run: onNext, icon: nextIcon, tone: nextTone }
    : onDone
      ? { label: doneLabel ?? t.done, run: onDone, icon: undefined, tone: 'primary' as const }
      : null

  // Hardware keyboard support.
  useEffect(() => {
    if (!captureKeyboard || disabled) return
    const onKey = (e: KeyboardEvent) => {
      if (e.metaKey || e.ctrlKey || e.altKey) return
      if (/^\d$/.test(e.key)) typeDigit(e.key)
      else if (e.key === '.' || e.key === ',') typeDecimal()
      else if (e.key === 'Backspace') backspace()
      else if (e.key === 'Enter' && action) action.run()
      else return
      e.preventDefault()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  })

  const minus = useAutoRepeat(() => nudge(-1), { disabled: disabled || !step })
  const plus = useAutoRepeat(() => nudge(1), { disabled: disabled || !step })
  const back = useLongPress(backspace, clear)

  const keyH = compact ? KEY_H_COMPACT : KEY_H
  const key = cn(keyH, 'press grid place-items-center rounded-md bg-surface text-ink active:bg-press disabled:opacity-40 select-none')
  const digit = cn(key, 'text-[length:min(var(--text-screen-title),36px)] leading-none font-semibold num')
  const small = 'text-[length:min(var(--text-label),20px)] leading-tight font-semibold'

  return (
    <div
      dir="ltr"
      role="group"
      aria-disabled={disabled || undefined}
      className={cn('grid gap-1 rounded-lg bg-sunk p-1', step ? 'grid-cols-4' : 'grid-cols-3', className)}
    >
      {(['1', '2', '3'] as const).map((d) => (
        <PadKey key={d} className={digit} onPress={() => typeDigit(d)} disabled={disabled}>
          {d}
        </PadKey>
      ))}
      {step ? (
        <button type="button" className={cn(key, small)} disabled={disabled} aria-label={`${t.decrease} ${step}`} {...minus}>
          <Num value={-step} />
        </button>
      ) : null}
      {(['4', '5', '6'] as const).map((d) => (
        <PadKey key={d} className={digit} onPress={() => typeDigit(d)} disabled={disabled}>
          {d}
        </PadKey>
      ))}
      {step ? (
        <button type="button" className={cn(key, small)} disabled={disabled} aria-label={`${t.increase} ${step}`} {...plus}>
          <Num value={step} sign />
        </button>
      ) : null}
      {(['7', '8', '9'] as const).map((d) => (
        <PadKey key={d} className={digit} onPress={() => typeDigit(d)} disabled={disabled}>
          {d}
        </PadKey>
      ))}
      {step && action ? (
        <ActionKey label={action.label} icon={action.icon} tone={action.tone} disabled={disabled} className={small} onPress={() => action.run()} />
      ) : step ? (
        <span className="row-span-2" aria-hidden />
      ) : null}
      <PadKey className={digit} onPress={typeDecimal} disabled={disabled || !allowDecimal} label={t.decimal}>
        {allowDecimal ? (decimalKey ?? (locale === 'fr' ? ',' : '.')) : ''}
      </PadKey>
      <PadKey className={digit} onPress={() => typeDigit('0')} disabled={disabled}>
        0
      </PadKey>
      <button type="button" className={key} disabled={disabled} aria-label={t.backspace} {...back}>
        <BackspaceIcon size={26} />
      </button>
      {!step && action && (
        <button
          type="button"
          dir="auto"
          disabled={disabled}
          onClick={() => {
            tap()
            action.run()
          }}
          className={cn(
            keyH,
            'press col-span-3 rounded-md bg-primary px-2 text-[length:min(var(--text-body),22px)] leading-tight font-semibold text-on-primary',
            'active:opacity-90 disabled:opacity-40',
          )}
        >
          {action.label}
        </button>
      )}
    </div>
  )
}

/**
 * The tall action key beside the ± keys. Labels wrap at spaces only (balanced, never hyphenated
 * or broken inside a word); a word that is still wider than the key is scaled down to fit (not
 * below 11 px). Keep labels short ("Next", "Save"): the sheet title already names what is saved.
 */
function ActionKey({
  label,
  icon,
  tone = 'primary',
  disabled,
  className,
  onPress,
}: {
  label: string
  icon?: ReactNode
  tone?: 'primary' | 'go'
  disabled?: boolean
  className: string
  onPress: () => void
}) {
  const ref = useRef<HTMLButtonElement>(null)
  const [fitPx, setFitPx] = useState<number | null>(null)
  useLayoutEffect(() => {
    const el = ref.current
    const text = el?.querySelector<HTMLElement>('[data-key-label]') ?? null
    if (!el || !text || typeof ResizeObserver === 'undefined') return
    const check = () => {
      // Measure at the regular size: the widest word decides.
      const prev = text.style.fontSize
      text.style.fontSize = ''
      const natural = parseFloat(getComputedStyle(text).fontSize)
      const room = el.clientWidth - 8
      const need = text.scrollWidth
      text.style.fontSize = prev
      setFitPx(need > room && room > 0 ? Math.max(11, Math.floor(natural * (room / need) * 10) / 10) : null)
    }
    check()
    const ro = new ResizeObserver(check)
    ro.observe(el)
    return () => ro.disconnect()
  }, [label])
  return (
    <button
      ref={ref}
      type="button"
      dir="auto"
      disabled={disabled}
      onClick={() => {
        tap()
        onPress()
      }}
      className={cn(
        'press row-span-2 flex min-w-0 flex-col items-center justify-center gap-1 overflow-hidden rounded-md px-1 text-center',
        tone === 'go' ? 'border border-go-edge bg-go text-go-ink' : 'bg-primary text-on-primary',
        'active:opacity-90 disabled:opacity-40',
        className,
      )}
    >
      {icon && (
        <span aria-hidden className="grid place-items-center [&_svg]:size-7">
          {icon}
        </span>
      )}
      <span
        data-key-label=""
        className="block max-w-full text-balance break-normal hyphens-none"
        style={fitPx != null ? { fontSize: `${fitPx}px` } : undefined}
      >
        {label}
      </span>
    </button>
  )
}

/** Key height: 56 px, a little taller on tall screens, never scaled up by large text. */
const KEY_H = 'h-[min(3.5rem,max(56px,7dvh))]'
const KEY_H_COMPACT = 'h-[min(3.5rem,max(44px,9dvh))]'

function PadKey({
  children,
  onPress,
  className,
  disabled,
  label,
}: {
  children: ReactNode
  onPress: () => void
  className: string
  disabled?: boolean
  label?: string
}) {
  // Fire on pointerdown for typing speed; keyboard/AT activation goes through click (detail 0).
  return (
    <button
      type="button"
      className={className}
      disabled={disabled}
      aria-label={label}
      onPointerDown={(e) => {
        if (e.pointerType === 'mouse' && e.button !== 0) return
        e.preventDefault()
        onPress()
      }}
      onClick={(e) => {
        if (e.detail === 0) onPress()
      }}
      onContextMenu={(e) => e.preventDefault()}
    >
      {children}
    </button>
  )
}

/** Tap → onTap, hold 500 ms → onLongPress (once). */
function useLongPress(onTap: () => void, onLongPress: () => void) {
  const timer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined)
  const fired = useRef(false)
  const armed = useRef(false)
  useEffect(() => () => clearTimeout(timer.current), [])
  return {
    onPointerDown(e: React.PointerEvent) {
      if (e.pointerType === 'mouse' && e.button !== 0) return
      armed.current = true
      fired.current = false
      clearTimeout(timer.current)
      timer.current = setTimeout(() => {
        fired.current = true
        onLongPress()
      }, 500)
    },
    onPointerUp() {
      clearTimeout(timer.current)
      if (armed.current && !fired.current) onTap()
      armed.current = false
    },
    onPointerCancel() {
      armed.current = false
      clearTimeout(timer.current)
    },
    onClick(e: React.MouseEvent) {
      if (e.detail === 0) onTap()
    },
    onContextMenu(e: React.MouseEvent) {
      e.preventDefault()
    },
  }
}

export interface NumberPadDisplayProps {
  value: string
  /** Ghost value (last session / target) shown while empty, at 4.5:1 (D2). */
  placeholder?: string
  unit?: ReactNode
  /** Accessible name ("משקל", "Reps"). */
  label: string
  /** The field currently receiving NumberPad input. */
  active?: boolean
  invalid?: boolean
  /** Error message for invalid input (rendered below, linked with aria-describedby). */
  error?: ReactNode
  onClick?: () => void
  size?: 'num' | 'md'
  className?: string
  /** false: no thousands separator (a year). */
  grouping?: boolean
}

/**
 * NumberPadDisplay — the read-only "field" a NumberPad types into. Tap to activate.
 * Shows the value in the scoreboard numeral, or the ghost placeholder when empty.
 */
export function NumberPadDisplay({
  value,
  placeholder,
  unit,
  label,
  active,
  invalid,
  error,
  onClick,
  size = 'num',
  className,
  grouping,
}: NumberPadDisplayProps) {
  const errorId = useId()
  const empty = value === ''
  return (
    <div className={cn('flex min-w-0 flex-col gap-1', className)}>
      <button
        type="button"
        aria-invalid={invalid || undefined}
        aria-describedby={invalid && error ? errorId : undefined}
        data-active={active || undefined}
        onClick={onClick}
        className={cn(
          'press flex h-14 min-w-0 items-center justify-center rounded-md border-2 bg-surface px-3',
          active ? 'border-focus' : 'border-transparent light:border-line',
          invalid && 'border-danger',
        )}
      >
        <span className="sr-only">{label} </span>
        <Num
          value={empty ? placeholder || '–' : value}
          unit={unit}
          grouping={grouping}
          condensed
          size={size === 'num' ? 'num' : 'inherit'}
          className={cn(size === 'num' ? 'font-bold' : 'text-title', empty ? 'text-ink-3' : 'text-ink')}
        />
      </button>
      {invalid && error && (
        <p id={errorId} className="text-caption text-danger">
          {error}
        </p>
      )}
    </div>
  )
}
