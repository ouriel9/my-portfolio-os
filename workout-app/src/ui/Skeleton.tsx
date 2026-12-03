/**
 * Skeleton — loading placeholders shaped like the content (K4). Static: no shimmer,
 * no pulse (M7). Wrap a loading region in <SkeletonGroup> so it is announced once.
 *
 *   <SkeletonGroup>
 *     <Skeleton className="h-8 w-40" />
 *     <SkeletonText lines={2} />
 *     <SkeletonRow /> <SkeletonRow />
 *   </SkeletonGroup>
 */
import type { ReactNode } from 'react'
import { useStrings } from '@/i18n'
import { cn } from './cn'
import { uiStrings } from './strings'

export function Skeleton({ className }: { className?: string }) {
  return <span aria-hidden className={cn('block rounded-sm bg-tonal', className)} />
}

/** Lines of body text; the last line is shorter. */
export function SkeletonText({ lines = 3, className }: { lines?: number; className?: string }) {
  return (
    <span aria-hidden className={cn('flex flex-col gap-2.5 py-1', className)}>
      {Array.from({ length: lines }, (_, i) => (
        <Skeleton key={i} className={cn('h-3.5', i === lines - 1 && lines > 1 ? 'w-3/5' : 'w-full')} />
      ))}
    </span>
  )
}

/** A 56-px list row: optional leading square, two lines, trailing value. */
export function SkeletonRow({ leading = true, className }: { leading?: boolean; className?: string }) {
  return (
    <span aria-hidden className={cn('flex min-h-14 items-center gap-3 px-4', className)}>
      {leading && <Skeleton className="size-7 shrink-0" />}
      <span className="flex flex-1 flex-col gap-2">
        <Skeleton className="h-3.5 w-2/5" />
        <Skeleton className="h-3 w-1/4" />
      </span>
      <Skeleton className="h-4 w-12" />
    </span>
  )
}

/** Container that marks its content busy and announces "Loading" once. */
export function SkeletonGroup({ children, className, label }: { children: ReactNode; className?: string; label?: string }) {
  const t = useStrings(uiStrings)
  return (
    <div role="status" aria-busy="true" aria-live="polite" className={className}>
      <span className="sr-only">{label ?? t.loading}</span>
      {children}
    </div>
  )
}
