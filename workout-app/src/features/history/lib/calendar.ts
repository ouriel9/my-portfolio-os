/** Month-grid maths for the history calendar (local calendar days). */
import { dayKey } from '@/core/dates'

export interface CalendarDay {
  key: string
  t: number
  day: number
  inMonth: boolean
}

/** Full weeks covering `month` (0-based) of `year`, starting on `weekStartsOn`. */
export function monthGrid(year: number, month: number, weekStartsOn: 0 | 1): CalendarDay[][] {
  const first = new Date(year, month, 1)
  const lead = (first.getDay() - weekStartsOn + 7) % 7
  const cursor = new Date(year, month, 1 - lead)
  const weeks: CalendarDay[][] = []
  do {
    const week: CalendarDay[] = []
    for (let i = 0; i < 7; i++) {
      week.push({ key: dayKey(cursor), t: cursor.getTime(), day: cursor.getDate(), inMonth: cursor.getMonth() === month })
      cursor.setDate(cursor.getDate() + 1)
    }
    weeks.push(week)
  } while (cursor.getMonth() === month && weeks.length < 6)
  return weeks
}

export function addMonths(ym: { year: number; month: number }, delta: number) {
  const d = new Date(ym.year, ym.month + delta, 1)
  return { year: d.getFullYear(), month: d.getMonth() }
}

export const monthOf = (t: number) => {
  const d = new Date(t)
  return { year: d.getFullYear(), month: d.getMonth() }
}

/** Weekday numbers (0 = Sunday) in display order. */
export const weekdayOrder = (weekStartsOn: 0 | 1) => Array.from({ length: 7 }, (_, i) => (i + weekStartsOn) % 7)
