/**
 * Labelled text input / textarea for sheets (program and workout names, notes).
 * 56 px control, 16 px text (no iOS zoom), control border, focus ring from tokens.
 */
import { forwardRef, useId, type InputHTMLAttributes, type TextareaHTMLAttributes } from 'react'
import { cn } from '@/ui/cn'

const field =
  'w-full rounded-md border border-control bg-surface px-4 text-body text-ink placeholder:text-ink-3 ' +
  'transition-colors duration-fast focus:border-focus'

interface Common {
  label: string
  hint?: string
}

export const TextField = forwardRef<HTMLInputElement, Common & InputHTMLAttributes<HTMLInputElement>>(function TextField(
  { label, hint, className, id, ...rest },
  ref,
) {
  const auto = useId()
  const fid = id ?? auto
  return (
    <div className={cn('flex flex-col gap-1.5', className)}>
      <label htmlFor={fid} className="text-label text-ink-2">
        {label}
      </label>
      <input
        ref={ref}
        id={fid}
        type="text"
        autoComplete="off"
        aria-describedby={hint ? `${fid}-hint` : undefined}
        className={cn(field, 'h-14')}
        {...rest}
      />
      {hint && (
        <p id={`${fid}-hint`} className="text-caption text-ink-3">
          {hint}
        </p>
      )}
    </div>
  )
})

export const TextArea = forwardRef<HTMLTextAreaElement, Common & TextareaHTMLAttributes<HTMLTextAreaElement>>(
  function TextArea({ label, hint, className, id, rows = 3, ...rest }, ref) {
    const auto = useId()
    const fid = id ?? auto
    return (
      <div className={cn('flex flex-col gap-1.5', className)}>
        <label htmlFor={fid} className="text-label text-ink-2">
          {label}
        </label>
        <textarea
          ref={ref}
          id={fid}
          rows={rows}
          aria-describedby={hint ? `${fid}-hint` : undefined}
          className={cn(field, 'min-h-14 resize-none py-3')}
          {...rest}
        />
        {hint && (
          <p id={`${fid}-hint`} className="text-caption text-ink-3">
            {hint}
          </p>
        )}
      </div>
    )
  },
)
