/**
 * A wrapping line of short facts separated by "·" ("88 דק׳ · 32 סטים · 14,975 ק״ג").
 * Each separator sticks to the END of its item, so a wrapped line never starts with a dot.
 */
import { Children, type ReactNode } from 'react'
import { cn } from '@/ui/cn'

export function MetaLine({ children, className }: { children: ReactNode; className?: string }) {
  const items = Children.toArray(children).filter((c) => c != null && c !== false && c !== '')
  return (
    <span className={cn('flex flex-wrap items-center gap-x-1.5 gap-y-0.5', className)}>
      {items.map((item, i) => (
        <span key={i} className="inline-flex items-center gap-x-1.5 whitespace-nowrap">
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
