/**
 * TextField / TextArea — labelled text inputs for sheets and editors (program,
 * workout and exercise names, notes, setup values). One implementation for the
 * whole app (replaces the per-feature copies).
 *
 *   <TextField label="שם התוכנית" value={name} onValueChange={setName} error={nameError} />
 *   <TextField label="Seat" hideLabel value={v} onChange={(e) => setV(e.target.value)} />
 *   <TextArea label="הערות" hint="מוצג בכל אימון" value={notes} onValueChange={setNotes} />
 *
 *  - 16 px text (no iOS zoom), control border ≥ 3:1, focus ring from tokens.
 *  - One height per context (README "Control heights"): 44 (`md`, the default) for every form
 *    and sheet (names, notes, setup values, search); 56 (`lg`) only on the logging path, next to
 *    56-px logging controls. Heights are minimums, so large text grows the field instead of clipping.
 *  - `hint` and `error` are linked with aria-describedby; `error` sets aria-invalid and the red border.
 *  - Controlled either way: `onValueChange(value)` or the native `onChange`.
 */
import { forwardRef, useId, type InputHTMLAttributes, type ReactNode, type TextareaHTMLAttributes } from 'react'
import { cn } from './cn'

/** Shared look of text controls (also for custom inputs that are not a TextField). */
export const fieldClass =
  'w-full min-w-0 rounded-md border border-control bg-surface text-body text-ink placeholder:text-ink-3 ' +
  'focus-visible:border-focus focus-visible:outline-none aria-invalid:border-danger disabled:opacity-40'

interface FieldChrome {
  label: string
  /** Visually hide the label (it stays the accessible name). */
  hideLabel?: boolean
  /** Helper line under the control (ink-3). */
  hint?: ReactNode
  /** Inline error under the control; marks the field invalid. */
  error?: ReactNode | null
  onValueChange?: (value: string) => void
}

export interface TextFieldProps extends FieldChrome, Omit<InputHTMLAttributes<HTMLInputElement>, 'size'> {
  /** md = 44 (default: forms, sheets) · lg = 56 (logging path only). */
  size?: 'lg' | 'md'
}

export interface TextAreaProps extends FieldChrome, TextareaHTMLAttributes<HTMLTextAreaElement> {}

function useFieldIds(id: string | undefined, hint: ReactNode, error: ReactNode) {
  const auto = useId()
  const fid = id ?? auto
  const hintId = hint ? `${fid}-hint` : undefined
  const errId = error ? `${fid}-err` : undefined
  return { fid, hintId, errId, describedBy: [errId, hintId].filter(Boolean).join(' ') || undefined }
}

function Chrome({
  fid,
  label,
  hideLabel,
  hint,
  hintId,
  error,
  errId,
  className,
  children,
}: {
  fid: string
  label: string
  hideLabel?: boolean
  hint?: ReactNode
  hintId?: string
  error?: ReactNode
  errId?: string
  className?: string
  children: ReactNode
}) {
  return (
    <div className={cn('flex min-w-0 flex-col gap-1.5', className)}>
      <label htmlFor={fid} className={cn('text-label text-ink-2', hideLabel && 'sr-only')}>
        {label}
      </label>
      {children}
      {error ? (
        <p id={errId} className="text-caption text-danger">
          {error}
        </p>
      ) : null}
      {hint ? (
        <p id={hintId} className="text-caption text-ink-3">
          {hint}
        </p>
      ) : null}
    </div>
  )
}

export const TextField = forwardRef<HTMLInputElement, TextFieldProps>(function TextField(
  { label, hideLabel, hint, error, onValueChange, onChange, size = 'md', className, id, type = 'text', ...rest },
  ref,
) {
  const { fid, hintId, errId, describedBy } = useFieldIds(id, hint, error)
  return (
    <Chrome {...{ fid, label, hideLabel, hint, hintId, error, errId, className }}>
      <input
        ref={ref}
        id={fid}
        type={type}
        autoComplete="off"
        aria-invalid={error ? true : undefined}
        aria-describedby={describedBy}
        onChange={(e) => {
          onChange?.(e)
          onValueChange?.(e.target.value)
        }}
        className={cn(fieldClass, size === 'lg' ? 'min-h-14 px-4' : 'min-h-11 px-3')}
        {...rest}
      />
    </Chrome>
  )
})

export const TextArea = forwardRef<HTMLTextAreaElement, TextAreaProps>(function TextArea(
  { label, hideLabel, hint, error, onValueChange, onChange, className, id, rows = 3, ...rest },
  ref,
) {
  const { fid, hintId, errId, describedBy } = useFieldIds(id, hint, error)
  return (
    <Chrome {...{ fid, label, hideLabel, hint, hintId, error, errId, className }}>
      <textarea
        ref={ref}
        id={fid}
        rows={rows}
        aria-invalid={error ? true : undefined}
        aria-describedby={describedBy}
        onChange={(e) => {
          onChange?.(e)
          onValueChange?.(e.target.value)
        }}
        className={cn(fieldClass, 'min-h-11 resize-none px-3 py-2.5')}
        {...rest}
      />
    </Chrome>
  )
})
