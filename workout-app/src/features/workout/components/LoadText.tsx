/**
 * "82.5 kg × 6" as one isolated run that follows the reading direction like
 * <Num> does: English reads left to right; Hebrew reads "82.5 ק״ג × 6" right to
 * left (unit to the left of the number on screen). Bodyweight sets show the
 * signed added load ("+10" / "−15"), or just the reps when no load was added;
 * duration sets show a clock.
 */
import type { LogType } from '@/core/types'
import { formatWeight, toDisplay } from '@/core/units'
import { useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from '@/ui/cn'
import { Duration } from '@/ui/Duration'
import { Num } from '@/ui/Num'
import { useUnitLabel, useUnits } from '@/ui/units'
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
  const rtl = useLocale() === 'he'
  const units = useUnits()
  const unit = useUnitLabel()
  if (logType === 'duration') return <Duration seconds={durationSec ?? 0} className={className} />
  const w = kg ?? 0
  if (logType === 'bodyweight_reps' && w === 0) return <Num value={reps ?? 0} unit={t.repUnit(reps ?? 0)} className={className} />
  const abs = formatWeight(Math.abs(w), units)
  const signed = logType === 'bodyweight_reps' ? `${w < 0 ? '−' : '+'}${abs}` : w < 0 ? `−${abs}` : abs
  return (
    <bdi dir={rtl ? 'rtl' : 'ltr'} className={cn('whitespace-nowrap', className)}>
      <Num value={signed} unit={unit} />
      {' × '}
      <Num value={reps ?? 0} />
    </bdi>
  )
}

/**
 * A large weight total (session volume) in the user's units, rounded and with
 * thousands grouping ("9,945 kg"). <Weight> formats to a string, which <Num>
 * doesn't group, so totals go through here.
 */
export function VolumeText({ kg, className }: { kg: number; className?: string }) {
  const units = useUnits()
  const unit = useUnitLabel()
  return <Num value={Math.round(toDisplay(kg, units))} unit={unit} className={className} />
}

/**
 * A workout's length in whole minutes, the same on the finish sheet and the summary ("62 min");
 * under a minute it reads "<1 min", never "0 min".
 */
export function MinutesText({ seconds, className }: { seconds: number; className?: string }) {
  const c = useStrings(common)
  if (seconds < 60) return <Num value="<1" unit={c.min} className={className} />
  return <Duration seconds={seconds} format="minutes" className={className} />
}
