/**
 * Phase 2b on DONE (V3-WORKOUT-UX §3.2): "דופק ממוצע 131 · מרבי 168 · 380 קק״ל (Garmin)" and the
 * recording status until the save ("● מקליט בשעון"). Draws nothing without data.
 */
import { isRTL, useLocale, useStrings } from '@/i18n'
import { Num } from '@/ui/Num'
import { tpl } from '@/features/workout/tpl'
import { focusStrings } from '../strings'

export interface DoneHr {
  avg: number
  max: number
  /** Garmin's kcal without the resting share (decision 17); null when the watch sent none. */
  kcal: number | null
  /** Where the numbers come from ("Garmin"). */
  source: string
}

export function DoneGarmin({ hr, recording }: { hr: DoneHr | null | undefined; recording: boolean }) {
  const t = useStrings(focusStrings)
  // The source mixes scripts ("Garmin, בלי מנוחה"): isolate it in the locale's direction, not dir=auto.
  const dir = isRTL(useLocale()) ? 'rtl' : 'ltr'
  if (!hr && !recording) return null
  return (
    <div data-done-garmin="" className="flex flex-col gap-1">
      {hr && (
        <p className="text-[16px] leading-snug text-ink-2">
          {hr.kcal != null
            ? tpl(t.doneHr, { avg: <Num value={hr.avg} />, max: <Num value={hr.max} />, kcal: <Num value={Math.round(hr.kcal)} />, source: <bdi dir={dir}>{hr.source}</bdi> })
            : tpl(t.doneHrNoKcal, { avg: <Num value={hr.avg} />, max: <Num value={hr.max} /> })}
        </p>
      )}
      {recording && (
        <p className="flex items-center gap-2 text-[16px] font-medium text-ink">
          <span aria-hidden className="size-2.5 rounded-full bg-danger motion-safe:animate-[focus-pulse_1s_ease-in-out_infinite]" />
          {t.watchRecording}
        </p>
      )}
    </div>
  )
}
