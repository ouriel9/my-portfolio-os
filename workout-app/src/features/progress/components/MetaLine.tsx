/**
 * A wrapping line of short facts separated by "·" ("88 דק׳ · 32 סטים · 14,975 ק״ג").
 * Each separator sticks to the END of its item, so a wrapped line never starts with a dot.
 * Items move to the next line whole; only an item wider than the whole line (very large
 * text) wraps inside itself, so the line never scrolls sideways.
 */
import { Children, type ReactNode } from 'react'
import { cn } from '@/ui/cn'

export function MetaLine({ children, className }: { children: ReactNode; className?: string }) {
  const items = Children.toArray(children).filter((c) => c !== '')
  return (
    <span className={cn('flex flex-wrap items-center gap-x-1.5 gap-y-0.5', className)}>
      {items.map((item, i) => (
        <span key={i} className="inline-flex min-w-0 max-w-full items-center gap-x-1.5">
          {item}
          {i < items.length - 1 && (
            <span aria-hidden className="text-ink-3">
              ·
            </span>
          )}
        </span>
      ))}
    </span>
  )
}
