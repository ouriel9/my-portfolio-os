/**
 * A logged set as text: "62.5 ק״ג × 8", "+10 ק״ג × 6" (added load), "−15 ק״ג × 8"
 * (assistance), "8 חזרות" / "1 rep" (bodyweight only, plural by count) or "45 שנ׳" (timed sets such as the plank),
 * isolated so it never reorders the surrounding text. Without a unit it is a plain LTR
 * formula ("62.5 × 8", like Num); with a unit it follows the reading direction, as Num
 * does ("62.5 ק״ג" reads number-then-unit in Hebrew), so the weight always comes first
 * when read.
 */
import { useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from '@/ui/cn'
import { Duration } from '@/ui/Duration'
import { Num } from '@/ui/Num'
import { Weight } from '@/ui/Weight'
import { progressStrings } from '../strings'

export interface SetValueProps {
  kg: number | null | undefined
  reps: number | null | undefined
  /** Bodyweight exercise: kg is ADDED load (negative = assistance). */
  bodyweight?: boolean
  /** Timed exercise (logType 'duration'): shows the seconds held. */
  timed?: boolean
  durationSec?: number | null
  showUnit?: boolean
  className?: string
}

export function SetValue({ kg, reps, bodyweight, timed, durationSec, showUnit = true, className }: SetValueProps) {
  const c = useStrings(common)
  const p = useStrings(progressStrings)
  const rtl = useLocale() === 'he' && showUnit
  if (timed) {
    const secs = <Duration seconds={durationSec ?? null} format="seconds" />
    // Seconds always carry their unit: a bare "45" would read as reps.
    if (!kg) return <span className={cn('whitespace-nowrap', className)}>{secs}</span>
    return (
      <bdi dir={rtl ? 'rtl' : 'ltr'} className={cn('num whitespace-nowrap', className)}>
        <Weight kg={kg} sign showUnit={showUnit} />
        <span className="mx-[0.3em] text-ink-3">·</span>
        {secs}
      </bdi>
    )
  }
  if (bodyweight && !kg) return <Num value={reps ?? null} unit={showUnit ? (reps != null ? p.repUnit(reps) : c.reps) : undefined} className={className} />
  return (
    <bdi dir={rtl ? 'rtl' : 'ltr'} className={cn('num whitespace-nowrap', className)}>
      <Weight kg={kg} sign={bodyweight} showUnit={showUnit} />
      <span className="mx-[0.3em] text-ink-3">×</span>
      <Num value={reps ?? null} />
    </bdi>
  )
}
