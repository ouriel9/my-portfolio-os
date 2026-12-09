/**
 * The stretching mark of a week-strip day (V3-SPEC §6.3, §10.4 row 41): a small mobility glyph
 * under the day. Filled weight = a stretch session was finished that day, regular weight and
 * dimmed = a routine is planned that weekday. Never a workout dot, never "missed": a stretching
 * day that passed without stretching shows nothing at all. The cell's accessible name carries it.
 */
import type { StretchDay } from '@/features/schedule/schedule'
import { useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { PersonSimpleTaiChiIcon } from '@/ui/icons'
import { stretchStrings } from '../strings'

/** Decorative glyph; pass the day's `stretch`. Nothing for a past planned day that was not done. */
export function StretchMark({ stretch, isPast, className }: { stretch: StretchDay | undefined; isPast?: boolean; className?: string }) {
  if (!stretch || (!stretch.done && isPast)) return null
  return (
    <span aria-hidden className={cn('flex h-3.5 items-center justify-center text-ink-2', className)} data-stretch={stretch.done ? 'done' : 'planned'}>
      <PersonSimpleTaiChiIcon size={14} weight={stretch.done ? 'bold' : 'regular'} className={stretch.done ? undefined : 'opacity-70'} />
    </span>
  )
}

/** The day's accessible phrase ("stretching done" / "planned stretching"); '' when there is no mark. */
export function useStretchDayLabel() {
  const t = useStrings(stretchStrings)
  return (stretch: StretchDay | undefined, isPast?: boolean) =>
    !stretch || (!stretch.done && isPast) ? '' : stretch.done ? t.markDone : t.markPlanned
}
