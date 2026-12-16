/**
 * v3 activity numbers on screen (V3-SPEC §10 copy rules): every number is an LTR run inside <Num>
 * (<bdi>), with the units ק״מ, קמ״ש, דק׳, שע׳, קק״ל. Durations of activities read in hours and
 * minutes ("1:30 שע׳", "45 דק׳"); the spoken forms ("שעה ו־30 דק׳") are for accessible names and
 * the week strip's labels.
 */
import type { Locale } from '@/core/types'
import { DISTANCE_UNIT_LABEL, formatDistance, formatPace, formatSpeed, SPEED_UNIT_LABEL, toDisplaySpeed } from '@/core/distance'
import type { DistanceUnit, SpeedUnit } from '@/core/types'
import { useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Num, type NumProps } from '@/ui/Num'
import { M_PER_MI } from '@/core/distance'
import { localizeDecimal } from '@/core/units'

const HOUR_UNIT: Record<Locale, string> = { he: 'שע׳', en: 'h', fr: 'h' }
const MIN_UNIT: Record<Locale, string> = { he: 'דק׳', en: 'min', fr: 'min' }

/** Whole minutes of a duration (at least 1 for anything above 0). */
const wholeMinutes = (sec: number) => (sec > 0 ? Math.max(1, Math.round(sec / 60)) : 0)

/** "1:30" (h:mm) for an hour or more; null below an hour. */
export function hoursClock(sec: number): string | null {
  const m = wholeMinutes(sec)
  if (m < 60) return null
  return `${Math.floor(m / 60)}:${String(m % 60).padStart(2, '0')}`
}

/** French writes an hour or more as "1 h 30" / "2 h", with no unit after (D74). */
function frHours(sec: number): string {
  const m = wholeMinutes(sec)
  const h = Math.floor(m / 60)
  return m % 60 ? `${h}\u00a0h\u00a0${String(m % 60).padStart(2, '0')}` : `${h}\u00a0h`
}

/** "1:30 שע׳" / "1 h 30" / "45 דק׳" (plain text, e.g. for labels). */
export function shortDurationText(sec: number, locale: Locale): string {
  const clock = hoursClock(sec)
  if (clock && locale === 'fr') return frHours(sec)
  return clock ? `${clock} ${HOUR_UNIT[locale]}` : `${wholeMinutes(sec)} ${MIN_UNIT[locale]}`
}

/** "2 שע׳ 10 דק׳" / "2 h 10 min" / "45 דק׳" / "3 שע׳" (the "+ n" clause, row 6). */
export function hoursMinutesText(sec: number, locale: Locale): string {
  const m = wholeMinutes(sec)
  const h = Math.floor(m / 60)
  const rest = m % 60
  if (!h) return `${rest} ${MIN_UNIT[locale]}`
  if (!rest) return `${h} ${HOUR_UNIT[locale]}`
  return `${h} ${HOUR_UNIT[locale]} ${rest} ${MIN_UNIT[locale]}`
}

/** "שעה ו־30 דק׳" / "1 h 30 min" (spoken: accessible names, row 6). */
export function spokenDuration(sec: number, locale: Locale): string {
  const m = wholeMinutes(sec)
  const h = Math.floor(m / 60)
  const rest = m % 60
  if (locale !== 'he') return hoursMinutesText(sec, locale)
  const hours = h === 1 ? 'שעה' : h === 2 ? 'שעתיים' : `${h} שעות`
  if (!h) return `${rest} דק׳`
  if (!rest) return hours
  return `${hours} ו־${rest} דק׳`
}

/** An activity's duration as one number: "1:30 שע׳" / "1 h 30" (an hour or more) or "45 דק׳". */
export function ActivityDuration({ seconds, ...rest }: { seconds: number } & Omit<NumProps, 'value' | 'unit'>) {
  const locale = useLocale()
  const c = useStrings(common)
  const clock = hoursClock(seconds)
  if (clock && locale === 'fr') return <Num value={frHours(seconds)} {...rest} />
  return clock ? <Num value={clock} unit={HOUR_UNIT[locale]} {...rest} /> : <Num value={wholeMinutes(seconds)} unit={c.min} {...rest} />
}

/** "8.0 ק״מ". */
export function Distance({ m, unit, ...rest }: { m: number; unit: DistanceUnit } & Omit<NumProps, 'value' | 'unit'>) {
  const locale = useLocale()
  return <Num value={formatDistance(m, unit)} unit={DISTANCE_UNIT_LABEL[unit][locale]} {...rest} />
}

/** "5:38 /ק״מ" from a pace in seconds per km, shown per the display distance unit. */
export function Pace({ secPerKm, unit, ...rest }: { secPerKm: number; unit: DistanceUnit } & Omit<NumProps, 'value' | 'unit'>) {
  const locale = useLocale()
  return <Num value={formatPace(paceInUnit(secPerKm, unit))} unit={`/${DISTANCE_UNIT_LABEL[unit][locale]}`} {...rest} />
}

/** "10.0 קמ״ש". */
export function Speed({ kmh, unit, ...rest }: { kmh: number; unit: SpeedUnit } & Omit<NumProps, 'value' | 'unit'>) {
  const locale = useLocale()
  return <Num value={formatSpeed(kmh, unit)} unit={SPEED_UNIT_LABEL[unit][locale]} {...rest} />
}

/** Seconds per km → seconds per display unit. */
export const paceInUnit = (secPerKm: number, unit: DistanceUnit): number => (unit === 'mi' ? secPerKm * (M_PER_MI / 1000) : secPerKm)
/** Seconds per display unit → seconds per km. */
export const paceFromUnit = (secPerUnit: number, unit: DistanceUnit): number => (unit === 'mi' ? secPerUnit / (M_PER_MI / 1000) : secPerUnit)

/** Plain "10.0 קמ״ש" (for strings, e.g. a warning). */
export const speedText = (kmh: number, unit: SpeedUnit, locale: Locale) => `${localizeDecimal(toDisplaySpeed(kmh, unit).toFixed(1), locale)} ${SPEED_UNIT_LABEL[unit][locale]}`
