/**
 * EmptyState — says what the thing is and offers ONE action (K5). First use, no results
 * and error are different states with different copy. No icon tile, no illustration.
 *
 *   <EmptyState
 *     title="עוד אין אימונים בהיסטוריה"
 *     description="כל אימון שמסתיים נשמר כאן, עם הסטים והשיאים שלו."
 *     action={{ label: 'התחלת אימון A', onClick: start }}
 *   />
 *   <EmptyState icon={<MagnifyingGlassIcon />} title="לא נמצאו תרגילים" description="אפשר לחפש גם באנגלית." />
 */
import type { ReactNode } from 'react'
import { Button, type ButtonVariant } from './Button'
import { cn } from './cn'

export interface EmptyStateProps {
  title: ReactNode
  description?: ReactNode
  /** Optional plain icon (48, ink-3). Not in a tile. */
  icon?: ReactNode
  action?: { label: ReactNode; onClick: () => void; variant?: ButtonVariant; icon?: ReactNode }
  /** Fill the available height and centre vertically. */
  fill?: boolean
  className?: string
}

export function EmptyState({ title, description, icon, action, fill, className }: EmptyStateProps) {
  return (
    <div
      className={cn(
        'flex flex-col items-center px-8 py-12 text-center',
        fill && 'min-h-[50dvh] justify-center',
        className,
      )}
    >
      {icon && <span className="mb-4 text-ink-3 [&_svg]:size-12">{icon}</span>}
      <h2 className="max-w-[28ch] text-title text-ink">{title}</h2>
      {description && <p className="mt-2 max-w-[36ch] text-body text-ink-2">{description}</p>}
      {action && (
        <Button className="mt-6" variant={action.variant ?? 'primary'} icon={action.icon} onClick={action.onClick}>
          {action.label}
        </Button>
      )}
    </div>
  )
}
