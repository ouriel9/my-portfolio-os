/**
 * Toggle chip (filters, muscle pickers). 44 px tall (control height), pressed
 * state = chalk primary fill (selection shows as a fill change, not hue alone).
 */
import type { ReactNode } from 'react'
import { select } from '@/native/haptics'
import { cn } from '@/ui/cn'

export interface ChipProps {
  selected: boolean
  onToggle: () => void
  children: ReactNode
  disabled?: boolean
  className?: string
  /** Single-choice groups announce as radios. */
  role?: 'radio' | 'checkbox'
}

export function Chip({ selected, onToggle, children, disabled, className, role }: ChipProps) {
  return (
    <button
      type="button"
      role={role}
      aria-checked={role ? selected : undefined}
      aria-pressed={role ? undefined : selected}
      disabled={disabled}
      onClick={() => {
        select()
        onToggle()
      }}
      className={cn(
        'press inline-flex h-11 max-w-full shrink-0 items-center justify-center rounded-full px-4 text-label',
        'outline-offset-2 transition-colors duration-fast select-none disabled:opacity-40',
        selected ? 'bg-primary text-on-primary' : 'bg-tonal text-ink active:bg-press',
        className,
      )}
    >
      <span className="truncate">{children}</span>
    </button>
  )
}

export function ChipGroup({
  label,
  children,
  single,
  className,
}: {
  label: string
  children: ReactNode
  single?: boolean
  className?: string
}) {
  return (
    <div role={single ? 'radiogroup' : 'group'} aria-label={label} className={cn('flex flex-wrap gap-2', className)}>
      {children}
    </div>
  )
}
