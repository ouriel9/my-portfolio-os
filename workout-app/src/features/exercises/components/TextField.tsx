/**
 * Labelled text input / textarea for the exercise editors. 44 px control,
 * 16 px text (no iOS zoom), inline error wired with aria-describedby (K9).
 */
import { forwardRef, useId, type InputHTMLAttributes, type TextareaHTMLAttributes } from 'react'
import { cn } from '@/ui/cn'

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

export const TextField = forwardRef<HTMLInputElement, TextFieldProps>(function TextField(
  { label, value, onValueChange, error, hideLabel, className, id, ...rest },
  ref,
) {
  const auto = useId()
  const inputId = id ?? auto
  const errId = `${inputId}-err`
  return (
    <div className={cn('flex min-w-0 flex-col gap-1.5', className)}>
      <label htmlFor={inputId} className={cn('text-label text-ink-2', hideLabel && 'sr-only')}>
        {label}
      </label>
      <input
        ref={ref}
        id={inputId}
        value={value}
        onChange={(e) => onValueChange(e.target.value)}
        aria-invalid={error ? true : undefined}
        aria-describedby={error ? errId : undefined}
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
