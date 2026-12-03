/**
 * Labelled text input / textarea for the exercise editors. 44 px control,
 * 16 px text (no iOS zoom), inline error wired with aria-describedby (K9).
 */
import { forwardRef, useId, type InputHTMLAttributes, type TextareaHTMLAttributes } from 'react'
import { cn } from '@/ui/cn'
import { Num } from '@/ui/Num'

export const fieldClass =
  'min-w-0 rounded-md border border-control bg-surface px-3 text-body text-ink ' +
  'placeholder:text-ink-3 focus-visible:border-focus focus-visible:outline-none aria-invalid:border-danger'

export interface TextFieldProps extends Omit<InputHTMLAttributes<HTMLInputElement>, 'onChange'> {
  label: string
  value: string
  onValueChange: (value: string) => void
  error?: string | null
  hideLabel?: boolean
}

/** With `maxLength`, a "72/80" counter appears this close to the limit (and not before). */
const COUNTER_FROM = 15

export const TextField = forwardRef<HTMLInputElement, TextFieldProps>(function TextField(
  { label, value, onValueChange, error, hideLabel, className, id, maxLength, ...rest },
  ref,
) {
  const auto = useId()
  const inputId = id ?? auto
  const errId = `${inputId}-err`
  const countId = `${inputId}-count`
  const counter = maxLength != null && value.length >= maxLength - COUNTER_FROM
  const describedBy = [error ? errId : null, counter ? countId : null].filter(Boolean).join(' ') || undefined
  return (
    <div className={cn('flex min-w-0 flex-col gap-1.5', className)}>
      <div className={cn('flex items-end justify-between gap-3', hideLabel && !counter && 'sr-only')}>
        <label htmlFor={inputId} className={cn('min-w-0 text-label text-ink-2', hideLabel && 'sr-only')}>
          {label}
        </label>
        {counter && (
          <span id={countId} className={cn('shrink-0 text-caption', value.length >= maxLength ? 'text-ink' : 'text-ink-2')}>
            <Num value={`${value.length}/${maxLength}`} />
          </span>
        )}
      </div>
      <input
        ref={ref}
        id={inputId}
        value={value}
        maxLength={maxLength}
        onChange={(e) => onValueChange(e.target.value)}
        aria-invalid={error ? true : undefined}
        aria-describedby={describedBy}
        className={cn(fieldClass, 'h-11 w-full')}
        {...rest}
      />
      {error && (
        <p id={errId} className="text-caption text-danger">
          {error}
        </p>
      )}
    </div>
  )
})

export interface TextAreaFieldProps extends Omit<TextareaHTMLAttributes<HTMLTextAreaElement>, 'onChange'> {
  label: string
  value: string
  onValueChange: (value: string) => void
}

export function TextAreaField({ label, value, onValueChange, className, id, rows = 3, ...rest }: TextAreaFieldProps) {
  const auto = useId()
  const inputId = id ?? auto
  return (
    <div className={cn('flex min-w-0 flex-col gap-1.5', className)}>
      <label htmlFor={inputId} className="text-label text-ink-2">
        {label}
      </label>
      <textarea
        id={inputId}
        rows={rows}
        value={value}
        onChange={(e) => onValueChange(e.target.value)}
        className={cn(fieldClass, 'w-full resize-none py-2.5')}
        {...rest}
      />
    </div>
  )
}
