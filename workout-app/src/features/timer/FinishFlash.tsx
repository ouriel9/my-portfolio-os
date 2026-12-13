/**
 * The "white light": a single 240 ms chalk flash when a rest ends (design-principles §4,
 * Direction A). Opacity only, so it also plays under reduced motion; keyed by finishedAt so it
 * runs exactly once per finish and never on resume (the caller only passes a fresh finish).
 */
import { cn } from '@/ui/cn'
import { m } from '@/ui/motion'

export function FinishFlash({ at, className }: { at: number | null; className?: string }) {
  if (at == null) return null
  return (
    <m.div
      key={at}
      aria-hidden
      className={cn('pointer-events-none absolute inset-0 z-10 bg-primary', className)}
      initial={{ opacity: 0 }}
      animate={{ opacity: [0, 0.9, 0] }}
      // 240 ms = the slow motion tier (M1); keyframes need a tween, so the value is spelled out.
      transition={{ duration: 0.24, times: [0, 0.3, 1], ease: 'easeOut' }}
    />
  )
}
