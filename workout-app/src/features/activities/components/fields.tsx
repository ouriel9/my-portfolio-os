/**
 * v3 log-form controls (§10.1 row 3). The phone's own number keyboard is the fastest way in, so
 * every number is a native input with `inputMode` (the Android keypad has no ":", so a clock is
 * split into its parts: [h]:[mm]:[ss], each a short numeric field, always laid out LTR).
 *
 * Each field keeps the text being typed and follows its value from the outside (a derived pace,
 * a prefilled live end) only when that value no longer matches the text, so "8." stays "8." while
 * typing and a computed value appears as soon as it changes.
 */
import { useEffect, useId, useRef, useState, type ReactNode } from 'react'
import { parseDecimal } from '@/core/units'
import { EFFORT_ANCHORS } from '@/data/activities'
import { useL } from '@/i18n'
import { select } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { fieldClass } from '@/ui/TextField'
import { WarningCircleIcon } from '@/ui/icons'

/** A device's value: no field border, the tonal fill of a read-out, still full contrast (disabled would dim it to 40 %). */
const readOnlyClass = 'border-transparent bg-tonal text-ink focus-visible:border-transparent'

/* ───────────────────────── Text that follows a value ───────────────────────── */

function useSyncedText(value: number | null, format: (v: number) => string, parse: (s: string) => number | null, same = sameNumber) {
  const [text, setText] = useState(() => (value == null ? '' : format(value)))
  const parsed = parse(text)
  // The value moved away from the text (derived, prefilled, cleared): show the value.
  if (!same(parsed, value)) {
    const next = value == null ? '' : format(value)
    if (next !== text) setText(next)
  }
  return [text, setText] as const
}

const sameNumber = (a: number | null, b: number | null) => (a == null || b == null ? a == null && b == null : Math.abs(a - b) < 1e-6)

/* ───────────────────────── Field chrome ───────────────────────── */

export function FieldBlock({
  label,
  htmlFor,
  labelId,
  hint,
  error,
  warning,
  trailing,
  children,
  className,
}: {
  label: ReactNode
  htmlFor?: string
  labelId?: string
  hint?: ReactNode
  error?: ReactNode
  warning?: ReactNode
  trailing?: ReactNode
  children: ReactNode
  className?: string
}) {
  return (
    <div className={cn('flex min-w-0 flex-col gap-1.5', className)}>
      <div className="flex min-h-5 items-baseline justify-between gap-3">
        {htmlFor ? (
          <label htmlFor={htmlFor} id={labelId} className="text-label text-ink-2">
            {label}
          </label>
        ) : (
          <span id={labelId} className="text-label text-ink-2">
            {label}
          </span>
        )}
        {trailing}
      </div>
      {children}
      {error ? (
        <p role="alert" className="text-caption text-danger">
          {error}
        </p>
      ) : null}
      {warning ? <WarningLine>{warning}</WarningLine> : null}
      {hint ? <p className="text-caption text-ink-3">{hint}</p> : null}
    </div>
  )
}

/** A soft warning: an icon and words (never colour alone), never blocking. */
export function WarningLine({ children }: { children: ReactNode }) {
  return (
    <p className="flex items-start gap-1.5 text-caption text-ink-2">
      <WarningCircleIcon aria-hidden size={16} className="mt-0.5 shrink-0 text-ink-2" />
      <span>{children}</span>
    </p>
  )
}

/* ───────────────────────── Decimal field ───────────────────────── */

export function NumberField({
  label,
  value,
  onChange,
  unit,
  decimals = 2,
  integer,
  placeholder,
  hint,
  error,
  warning,
  trailing,
  size = 'lg',
  className,
  name,
  max = 99999,
  min = 0,
  derived,
  readOnly,
}: {
  label: ReactNode
  /** Display units (the caller converts). */
  value: number | null
  onChange: (v: number | null) => void
  unit?: ReactNode
  decimals?: number
  integer?: boolean
  placeholder?: string
  hint?: ReactNode
  error?: ReactNode
  warning?: ReactNode
  trailing?: ReactNode
  size?: 'lg' | 'md'
  className?: string
  /** Accessible name when `label` is not plain text. */
  name?: string
  max?: number
  /** Below 0 lets a leading minus in (a treadmill decline, −3 %). */
  min?: number
  /** The value was filled in from other fields (a run's speed from its pace): a dashed border. */
  derived?: boolean
  /** A device's value (an imported activity): shown, not editable. */
  readOnly?: boolean
}) {
  const id = useId()
  const fmt = (v: number) => (integer ? String(Math.round(v)) : String(Math.round(v * 10 ** decimals) / 10 ** decimals))
  const parse = (s: string) => {
    if (!s.trim()) return null
    const neg = min < 0 && /^\s*[-\u2212]/.test(s)
    const abs = parseDecimal(s.replace(/[-\u2212]/g, ''))
    const v = abs == null ? null : neg ? -abs : abs
    return v != null && v >= min && v <= max ? v : null
  }
  const [text, setText] = useSyncedText(value, fmt, parse)
  return (
    <FieldBlock label={label} htmlFor={id} hint={hint} error={error} warning={warning} trailing={trailing} className={className}>
      <div className="relative">
        {/* No dir="ltr": a number is an LTR run in an RTL field too, and the field keeps the page's start / end for its unit. */}
        <input
          id={id}
          inputMode={integer ? 'numeric' : 'decimal'}
          autoComplete="off"
          enterKeyHint="next"
          aria-label={name}
          aria-invalid={error ? true : undefined}
          readOnly={readOnly}
          aria-readonly={readOnly || undefined}
          value={text}
          placeholder={placeholder}
          onChange={(e) => {
            const typed = e.target.value
            const raw = (min < 0 && /^\s*[-\u2212]/.test(typed) ? '-' : '') + typed.replace(/[^\d.,]/g, '')
            setText(raw)
            onChange(parse(raw))
          }}
          className={cn(fieldClass, 'num text-start', size === 'lg' ? 'min-h-14 px-4 text-title font-normal' : 'min-h-11 px-3', unit && 'pe-[calc(var(--unit-w,3.5rem)+1rem)]', derived && 'border-dashed', readOnly && readOnlyClass)}
        />
        {unit && (
          <span aria-hidden className="pointer-events-none absolute inset-y-0 end-0 flex items-center pe-4 text-body text-ink-2">
            {unit}
          </span>
        )}
      </div>
    </FieldBlock>
  )
}

/* ───────────────────────── Clock field: [h]:[mm]:[ss] ───────────────────────── */

export type ClockPart = 'h' | 'm' | 's'

function split(total: number, parts: readonly ClockPart[]): Record<ClockPart, number> {
  const t = Math.max(0, Math.round(total))
  if (parts[0] === 'h') return { h: Math.floor(t / 3600), m: Math.floor((t % 3600) / 60), s: t % 60 }
  return { h: 0, m: Math.floor(t / 60), s: t % 60 }
}

export function ClockField({
  label,
  value,
  onChange,
  parts,
  partLabels,
  hint,
  error,
  warning,
  trailing,
  suffix,
  derived,
  className,
  readOnly,
}: {
  label: ReactNode
  /** Seconds (a pace: seconds per display unit). */
  value: number | null
  onChange: (sec: number | null) => void
  parts: readonly ClockPart[]
  partLabels: Record<ClockPart, string>
  hint?: ReactNode
  error?: ReactNode
  warning?: ReactNode
  trailing?: ReactNode
  /** Shown after the last part ("/ק״מ"). */
  suffix?: ReactNode
  /** The value was filled in from the other fields (run: any two fill the third). */
  derived?: boolean
  className?: string
  /** A device's value (an imported activity): shown, not editable. */
  readOnly?: boolean
}) {
  const labelId = useId()
  const empty = () => Object.fromEntries(parts.map((p) => [p, ''])) as Record<ClockPart, string>
  const fromValue = (v: number | null) => {
    if (v == null) return empty()
    const s = split(v, parts)
    const out = empty()
    parts.forEach((p, i) => (out[p] = i === 0 ? String(s[p]) : String(s[p]).padStart(2, '0')))
    // A leading zero hour reads better empty ("0:45:00" → "  :45:00").
    if (parts[0] === 'h' && s.h === 0) out.h = ''
    return out
  }
  const total = (t: Record<ClockPart, string>) => {
    if (parts.every((p) => !t[p].trim())) return null
    const n = (p: ClockPart) => (parts.includes(p) && t[p].trim() ? Number(t[p]) : 0)
    const sec = n('h') * 3600 + n('m') * 60 + n('s')
    return Number.isFinite(sec) ? sec : null
  }
  const [text, setText] = useState(() => fromValue(value))
  const cur = total(text)
  if (!sameNumber(cur, value == null ? null : Math.round(value))) {
    const next = fromValue(value)
    if (parts.some((p) => next[p] !== text[p])) setText(next)
  }
  const refs = useRef<Partial<Record<ClockPart, HTMLInputElement | null>>>({})

  return (
    <FieldBlock label={label} labelId={labelId} hint={hint} error={error} warning={warning} trailing={trailing} className={className}>
      {/* The clock reads LTR in both languages; the group itself sits at the start of the line. */}
      <div className="flex">
        <div role="group" aria-labelledby={labelId} dir="ltr" className="inline-flex items-center gap-1">
          {parts.map((p, i) => (
            <div key={p} className="flex items-center gap-1">
              {i > 0 && (
                <span aria-hidden className="num text-title font-normal text-ink-2">
                  :
                </span>
              )}
              <input
                ref={(el) => {
                  refs.current[p] = el
                }}
                inputMode="numeric"
                autoComplete="off"
                enterKeyHint="next"
                aria-label={partLabels[p]}
                aria-invalid={error ? true : undefined}
                readOnly={readOnly}
                aria-readonly={readOnly || undefined}
                placeholder={i === 0 ? '0' : '00'}
                maxLength={p === 'h' ? 2 : p === 'm' && parts[0] === 'm' ? 3 : 2}
                value={text[p]}
                onFocus={(e) => e.currentTarget.select()}
                onChange={(e) => {
                  const raw = e.target.value.replace(/\D/g, '')
                  const next = { ...text, [p]: raw }
                  setText(next)
                  onChange(total(next))
                  // Two digits in a part that holds two: on to the next part.
                  const nextPart = parts[i + 1]
                  if (nextPart && raw.length >= 2 && (p !== 'm' || parts[0] === 'h')) refs.current[nextPart]?.focus()
                }}
                className={cn(
                  fieldClass,
                  'num min-h-14 px-1 text-center text-title font-normal placeholder:text-ink-3/70',
                  p === 'm' && parts[0] === 'm' ? 'w-[4.25rem]!' : 'w-[3.5rem]!',
                  derived && 'border-dashed',
                  readOnly && readOnlyClass,
                )}
              />
            </div>
          ))}
          {/* LTR like the clock: "5:30 /ק״מ", as the pace reads everywhere else (format.tsx Pace). */}
          {suffix && (
            <span dir="ltr" className="ms-1 text-body text-ink-2">
              {suffix}
            </span>
          )}
        </div>
      </div>
    </FieldBlock>
  )
}

/* ───────────────────────── Radio chips ───────────────────────── */

export function ChoiceChips<V extends string>({
  label,
  value,
  options,
  onChange,
  deselectable,
  error,
  hideLabel,
}: {
  label: string
  value: V | null
  options: ReadonlyArray<{ value: V; label: ReactNode }>
  onChange: (v: V | null) => void
  /** Tapping the chosen chip clears the choice (optional fields). */
  deselectable?: boolean
  error?: ReactNode
  hideLabel?: boolean
}) {
  const labelId = useId()
  return (
    <div className="flex min-w-0 flex-col gap-1.5">
      <span id={labelId} className={cn('text-label text-ink-2', hideLabel && 'sr-only')}>
        {label}
      </span>
      <div role="radiogroup" aria-labelledby={labelId} aria-invalid={error ? true : undefined} className="flex flex-wrap gap-2">
        {options.map((o) => {
          const on = o.value === value
          return (
            <button
              key={o.value}
              type="button"
              role="radio"
              aria-checked={on}
              onClick={() => {
                select()
                onChange(on && deselectable ? null : o.value)
              }}
              className={cn(
                'press inline-flex h-11 min-w-[5.5rem] shrink-0 items-center justify-center rounded-full px-4 text-label outline-offset-2 transition-colors duration-fast select-none',
                on ? 'bg-primary text-on-primary' : 'bg-tonal text-ink active:bg-press',
                error && !value && 'ring-1 ring-danger',
              )}
            >
              {o.label}
            </button>
          )
        })}
      </div>
      {error ? (
        <p role="alert" className="text-caption text-danger">
          {error}
        </p>
      ) : null}
    </div>
  )
}

/* ───────────────────────── Session effort 0–10 (CR-10) ───────────────────────── */

/**
 * The 0–10 session effort with the modified CR-10 words under their anchors (§10.1 rows 3 and 10).
 * Never the 6–10 set RPE (X11). Hebrew: two rows (0–5, 6–10). English: three rows of four, because
 * "moderate" and "maximal" do not fit a sixth of 360 px and a word is never broken (W3-A20); every
 * target stays ≥ 44 px wide.
 */
export function EffortScale({
  value,
  onChange,
  label,
  labelId,
  size = 'lg',
}: {
  value: number | null
  onChange: (v: number) => void
  label: string
  labelId?: string
  size?: 'lg' | 'md'
}) {
  const { locale } = useL()
  const word = (v: number) => EFFORT_ANCHORS.find((a) => a.value === v)?.name[locale] ?? null
  const cols = locale === 'en' ? 4 : 6
  const rows = [0, 1, 2].flatMap((r) => {
    const row = Array.from({ length: 11 }, (_, v) => v).slice(r * cols, (r + 1) * cols)
    return row.length ? [row] : []
  })
  return (
    <div role="radiogroup" aria-label={labelId ? undefined : label} aria-labelledby={labelId} className="flex flex-col gap-2">
      {rows.map((row, r) => (
        <div key={r} className={cn('grid gap-2', cols === 4 ? 'grid-cols-4' : 'grid-cols-6')}>
          {row.map((v) => {
            const on = value === v
            const w = word(v)
            return (
              <button
                key={v}
                type="button"
                role="radio"
                aria-checked={on}
                aria-label={w ? `${v}, ${w}` : String(v)}
                onClick={() => {
                  select()
                  onChange(v)
                }}
                className={cn(
                  'press flex min-w-0 flex-col items-center justify-center gap-0.5 rounded-md px-0.5 outline-offset-2 transition-colors duration-fast select-none',
                  size === 'lg' ? 'min-h-14 py-1.5' : 'min-h-11 py-1',
                  on ? 'bg-primary text-on-primary' : 'bg-tonal text-ink active:bg-press',
                )}
              >
                <span className="num text-label leading-none">{v}</span>
                {w && (
                  <span aria-hidden className={cn('w-full text-center text-caption leading-tight hyphens-manual break-normal', on ? 'text-on-primary' : 'text-ink-2')}>
                    {w}
                  </span>
                )}
              </button>
            )
          })}
        </div>
      ))}
    </div>
  )
}

/** Focuses the first invalid control in `root` (after a blocked save). */
export function useFocusFirstError() {
  const root = useRef<HTMLDivElement>(null)
  const [tick, setTick] = useState(0)
  useEffect(() => {
    if (!tick) return
    const el = root.current?.querySelector<HTMLElement>('[aria-invalid="true"], [role="alert"]')
    if (!el) return
    el.scrollIntoView({ block: 'center', behavior: 'smooth' })
    if (el instanceof HTMLInputElement) el.focus({ preventScroll: true })
  }, [tick])
  return { root, focusError: () => setTick((t) => t + 1) }
}
