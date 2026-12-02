/**
 * A wrapping line of short facts separated by "·" ("88 דק׳ · 32 סטים · 14,975 ק״ג").
 * A wrapped line never starts or ends with a dot: each separator belongs to the item AFTER
 * it, and the row of items is shifted one separator-width toward the inline start inside
 * a box that clips horizontally, so the separator of whichever item opens a line falls
 * outside the box. Items move to the next line whole; only an item wider than the whole
 * line (very large text) wraps inside itself, so the line never scrolls sideways.
 * Logical margins only, so it works in both directions. Vertical overflow stays visible
 * (hit-44 areas of buttons in the line keep their height).
 */
import { Children, type ReactNode } from 'react'
import { cn } from '@/ui/cn'

export function MetaLine({ children, className }: { children: ReactNode; className?: string }) {
  const items = Children.toArray(children).filter((c) => c !== '')
  return (
    <span className={cn('block', className)}>
      {/* The clipping box has no padding of its own, so the hidden separator really is outside it. */}
      <span className="block overflow-x-clip">
        <span className="-ms-[1.125em] flex flex-wrap items-center gap-y-0.5">
          {items.map((item, i) => (
            <span key={i} className="inline-flex min-w-0 max-w-full items-center">
              <span aria-hidden className="w-[1.125em] shrink-0 text-center text-ink-3">
                ·
              </span>
              <span className="min-w-0">{item}</span>
            </span>
          ))}
        </span>
      </span>
    </span>
  )
}
