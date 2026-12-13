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

/* ── Week strip (V3-WORKOUT-UX §3.16): History opens on one week; "Month" shows the grid. ── */

/** Local midnight of the first day of the week containing `t`. */
export function weekStartOf(t: number, weekStartsOn: 0 | 1): number {
  const d = new Date(t)
  d.setHours(0, 0, 0, 0)
  d.setDate(d.getDate() - ((d.getDay() - weekStartsOn + 7) % 7))
  return d.getTime()
}

/** `t` moved by whole weeks on the calendar (DST-safe: by dates, not by 7 × 24 h). */
export function addWeeks(t: number, delta: number): number {
  const d = new Date(t)
  d.setDate(d.getDate() + delta * 7)
  return d.getTime()
}

/** The seven days of the week containing `t`; every day is shown (`inMonth` true). */
export function weekRow(t: number, weekStartsOn: 0 | 1): CalendarDay[] {
  const cursor = new Date(weekStartOf(t, weekStartsOn))
  const out: CalendarDay[] = []
  for (let i = 0; i < 7; i++) {
    out.push({ key: dayKey(cursor), t: cursor.getTime(), day: cursor.getDate(), inMonth: true })
    cursor.setDate(cursor.getDate() + 1)
  }
  return out
}

export type CalendarView = 'week' | 'month'

export const CALENDAR_VIEW_KEY = 'spotter.history.calendarView'

/** The calendar's view on this phone: the week strip unless "Month" was picked. */
export function loadCalendarView(): CalendarView {
  try {
    return localStorage.getItem(CALENDAR_VIEW_KEY) === 'month' ? 'month' : 'week'
  } catch {
    return 'week'
  }
}

export function saveCalendarView(v: CalendarView): void {
  try {
    localStorage.setItem(CALENDAR_VIEW_KEY, v)
  } catch {
    /* blocked storage: the view lasts for this visit */
  }
}
