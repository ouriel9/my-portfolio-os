/**
 * A logged set as text: "62.5 ק״ג × 8", "+10 ק״ג × 6" (added load), "−15 ק״ג × 8"
 * (assistance) or "8 חזרות" (bodyweight only). One LTR bidi island so the order never
 * flips inside Hebrew text.
 */
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from '@/ui/cn'
import { Num } from '@/ui/Num'
import { Weight } from '@/ui/Weight'

export interface SetValueProps {
  kg: number | null | undefined
  reps: number | null | undefined
  /** Bodyweight exercise: kg is ADDED load (negative = assistance). */
  bodyweight?: boolean
  showUnit?: boolean
  className?: string
}

export function SetValue({ kg, reps, bodyweight, showUnit = true, className }: SetValueProps) {
  const c = useStrings(common)
  if (bodyweight && !kg) return <Num value={reps ?? null} unit={showUnit ? c.reps : undefined} className={className} />
  return (
    <bdi dir="ltr" className={cn('num whitespace-nowrap', className)}>
      <Weight kg={kg} sign={bodyweight} showUnit={showUnit} />
      <span className="mx-[0.3em] text-ink-3">×</span>
      <Num value={reps ?? null} />
    </bdi>
  )
}
