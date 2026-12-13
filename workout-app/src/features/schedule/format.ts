/** Weekday names and "when" phrases for the schedule UI (Intl, in the app language). */
import { addDays } from '@/core/dates'
import type { Locale } from '@/core/types'
import { fmtDate } from '@/i18n'
import type { WeekdayIndex } from './schedule'
import type { scheduleStrings } from './strings'

/** Any Sunday at noon (no DST edge near it). */
const SUNDAY = new Date(2026, 11, 6, 12).getTime()

export function weekdayName(weekday: WeekdayIndex, locale: Locale, style: 'narrow' | 'short' | 'long' = 'long'): string {
  return fmtDate(addDays(SUNDAY, weekday), locale, { weekday: style })
}

/** Label of a day chip: "א׳" in Hebrew, "Mon" in English (the English narrow form repeats T and S). */
export const chipDayName = (weekday: WeekdayIndex, locale: Locale) => weekdayName(weekday, locale, locale === 'he' ? 'narrow' : 'short')

/** "tomorrow" / "on Tuesday" / "next Tuesday" for a training day `daysAway` days ahead. */
export function whenPhrase(daysAway: number, weekday: WeekdayIndex, locale: Locale, t: (typeof scheduleStrings)['en']): string {
  const name = weekdayName(weekday, locale)
  if (daysAway === 1) return t.tomorrow
  if (daysAway >= 7) return t.nextWeekDay(name)
  return t.onDay(name)
}
