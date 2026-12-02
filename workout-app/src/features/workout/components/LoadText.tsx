/**
 * "82.5 ק״ג × 6" as ONE left-to-right island (the unit sits small on the
 * baseline, an LRM keeps "× 6" from flipping after the Hebrew unit).
 * Bodyweight sets show the signed added load ("+10" / "−15"), or just the reps
 * when no load was added; duration sets show a clock.
 */
import type { LogType } from '@/core/types'
import { formatWeight } from '@/core/units'
import { useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { Duration } from '@/ui/Duration'
import { Num } from '@/ui/Num'
import { useUnitLabel, useUnits } from '@/ui/units'
import { LRM } from '../logic'
import { workoutStrings } from '../strings'

export function LoadText({
  kg,
  reps,
  durationSec,
  logType = 'weight_reps',
  className,
}: {
  kg: number | null | undefined
  reps: number | null | undefined
  durationSec?: number | null
  logType?: LogType
  className?: string
}) {
  const t = useStrings(workoutStrings)
  const units = useUnits()
  const unit = useUnitLabel()
  if (logType === 'duration') return <Duration seconds={durationSec ?? 0} className={className} />
  const w = kg ?? 0
  if (logType === 'bodyweight_reps' && w === 0) return <Num value={reps ?? 0} unit={t.repUnit(reps ?? 0)} className={className} />
  const abs = formatWeight(Math.abs(w), units)
  const signed = logType === 'bodyweight_reps' ? `${w < 0 ? '−' : '+'}${abs}` : w < 0 ? `−${abs}` : abs
  return (
    <bdi dir="ltr" className={cn('num whitespace-nowrap', className)}>
      {signed}
      <span className="ms-[0.25em] align-baseline text-[max(0.8125em,0.8125rem)] font-medium text-ink-2 [font-stretch:100%]">
        {unit}
      </span>
      {LRM} × {reps ?? 0}
    </bdi>
  )
}
