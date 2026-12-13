/**
 * A prescription as one LTR formula, reps first, then the sets (core/setText): "10–15 × 4".
 * Timed exercises carry the seconds on the range: "30–45 שנ׳ × 4" / "30–45 sec × 4".
 * Used by Train, the program editor and the workout screen's exercise header.
 */
import { repRangeText, schemeText } from '@/core/setText'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from './cn'
import { Num } from './Num'

export function SchemeText({
  sets,
  repMin,
  repMax,
  duration,
  className,
}: {
  sets: number
  repMin: number
  repMax: number
  /** The range is seconds (logType 'duration'). */
  duration?: boolean
  className?: string
}) {
  const c = useStrings(common)
  if (!duration) return <Num value={schemeText(sets, repMin, repMax)} className={className} />
  return (
    <bdi dir="ltr" className={cn('whitespace-nowrap', className)}>
      <Num value={repRangeText(repMin, repMax)} unit={c.sec} ltr /> × <Num value={sets} />
    </bdi>
  )
}
