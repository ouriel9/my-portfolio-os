/**
 * Duration — seconds as a clock ("1:35", "1:02:05") or rounded minutes ("62 דק׳").
 * Clocks are time: never mirrored, always LTR, tabular.
 *
 *   <Duration seconds={rest} />                          // "2:00"
 *   <Duration seconds={session.length} format="minutes" />  // "62 דק׳" ("פחות מדקה" under a minute)
 *   <Duration seconds={left} size="timer" condensed="compressed" />
 */
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from './cn'
import { Num, type NumProps } from './Num'

/** 95 → "1:35"; 3725 → "1:02:05"; negative values clamp to 0. */
export function formatClock(totalSeconds: number): string {
  const s = Math.max(0, Math.round(totalSeconds))
  const h = Math.floor(s / 3600)
  const m = Math.floor((s % 3600) / 60)
  const sec = s % 60
  const ss = String(sec).padStart(2, '0')
  return h > 0 ? `${h}:${String(m).padStart(2, '0')}:${ss}` : `${m}:${ss}`
}

export interface DurationProps extends Omit<NumProps, 'value' | 'unit' | 'sign'> {
  seconds: number | null | undefined
  /** clock = m:ss / h:mm:ss (default) · minutes = "62 min" · seconds = "45 sec". */
  format?: 'clock' | 'minutes' | 'seconds'
}

export function Duration({ seconds, format = 'clock', ...rest }: DurationProps) {
  const t = useStrings(common)
  if (seconds == null || !Number.isFinite(seconds)) return <Num value={null} {...rest} />
  // Under a minute reads "under a minute" / "פחות מדקה", never "0 min" or "<1 min" (the bare "<"
  // flips to "1>" in Hebrew; the summary, History and session detail agree).
  if (format === 'minutes')
    return seconds < 60 ? (
      <span className={cn('whitespace-nowrap', rest.className)}>{t.underMinute}</span>
    ) : (
      <Num value={Math.round(seconds / 60)} unit={t.min} {...rest} />
    )
  if (format === 'seconds') return <Num value={Math.max(0, Math.round(seconds))} unit={t.sec} {...rest} />
  return <Num value={formatClock(seconds)} {...rest} />
}
