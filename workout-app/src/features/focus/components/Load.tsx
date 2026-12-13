/**
 * A set's load as one bidi-isolated run that follows the reading direction (like the classic
 * LoadText): "80 ק״ג × 8", "12.5 ק״ג לכל יד × 10", "משקל גוף × 8", "+5 ק״ג × 6",
 * "10 ק״ג סיוע × 8" (assisted), "0:45" (holds). Numbers go through <Num> (tabular, LTR islands).
 *
 *   <Load values={{ weightKg: 80, reps: 8, durationSec: null }} logType="weight_reps" />
 *   <Load … reps={null} />            // load only ("80 ק״ג")
 *   <Load … repRange="8–12" />        // "80 ק״ג × 8–12"
 */
import type { LogType } from '@/core/types'
import { formatWeight } from '@/core/units'
import { useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from '@/ui/cn'
import { Duration, formatClock } from '@/ui/Duration'
import { Num } from '@/ui/Num'
import { useUnitLabel, useUnits } from '@/ui/units'
import type { FocusValues } from '../machine'
import { focusStrings } from '../strings'

export interface LoadProps {
  values: FocusValues
  logType: LogType
  perHand?: boolean
  /** Shown instead of the reps (e.g. the slot's range "8–12"). */
  repRange?: string
  /** false: only the load (no "× reps"). */
  showReps?: boolean
  className?: string
  /** Class of the "× reps" part. */
  repsClassName?: string
}

export function Load({ values, logType, perHand, repRange, showReps = true, className, repsClassName }: LoadProps) {
  const t = useStrings(focusStrings)
  const c = useStrings(common)
  const rtl = useLocale() === 'he'
  const units = useUnits()
  const unit = useUnitLabel()

  if (logType === 'duration') {
    const sec = values.durationSec
    return sec == null ? null : <Duration seconds={sec} className={className} />
  }
  const reps = repRange ?? values.reps
  const repsPart =
    showReps && reps != null ? (
      <span className={repsClassName}>
        {' × '}
        <Num value={reps} />
      </span>
    ) : null

  const kg = values.weightKg
  let load: React.ReactNode
  if (logType === 'bodyweight_reps') {
    if (kg == null || kg === 0) load = <span>{t.bodyweight}</span>
    else if (kg < 0)
      load = (
        <>
          <Num value={formatWeight(-kg, units)} unit={unit} /> <span>{t.assisted}</span>
        </>
      )
    else load = <Num value={`+${formatWeight(kg, units)}`} unit={unit} />
  } else if (kg == null) {
    // No load yet (fresh exercise): the reps alone ("8 חזרות"), never "– × 8".
    if (showReps && reps != null)
      return (
        <bdi dir={rtl ? 'rtl' : 'ltr'} className={cn('whitespace-nowrap', className)}>
          <Num value={reps} unit={c.reps} />
        </bdi>
      )
    load = <span>–</span>
  } else {
    load = (
      <>
        <Num value={formatWeight(kg, units)} unit={unit} />
        {perHand && <span className="text-[0.8125em] font-medium text-ink-2"> {c.perHand}</span>}
      </>
    )
  }
  return (
    <bdi dir={rtl ? 'rtl' : 'ltr'} className={cn('whitespace-nowrap', className)}>
      {load}
      {repsPart}
    </bdi>
  )
}

const iso = (s: string) => `\u2066${s}\u2069`

/**
 * The same load as plain text (for places that take a string: the big button's second line,
 * accessible names). Every numeric run is an LTR isolate, so "+5" and "1:30" never flip in Hebrew.
 */
export function useLoadText() {
  const t = useStrings(focusStrings)
  const c = useStrings(common)
  const units = useUnits()
  const unit = useUnitLabel()
  return (values: FocusValues, logType: LogType, perHand?: boolean): string => {
    if (logType === 'duration') return values.durationSec == null ? '' : iso(formatClock(values.durationSec))
    const kg = values.weightKg
    let load: string
    if (logType === 'bodyweight_reps')
      load =
        kg == null || kg === 0
          ? t.bodyweight
          : kg < 0
            ? `${iso(formatWeight(-kg, units))} ${unit} ${t.assisted}`
            : `${iso(`+${formatWeight(kg, units)}`)} ${unit}`
    else if (kg == null) return values.reps != null ? `${iso(String(values.reps))} ${c.reps}` : '–'
    else load = `${iso(formatWeight(kg, units))} ${unit}${perHand ? ` ${c.perHand}` : ''}`
    return values.reps != null ? `${load} × ${iso(String(values.reps))}` : load
  }
}
