import { describe, expect, it } from 'vitest'
import { addMonths, addWeeks, CALENDAR_VIEW_KEY, loadCalendarView, monthGrid, saveCalendarView, weekdayOrder, weekRow, weekStartOf } from './calendar'

describe('month grid', () => {
  it('December 2026, Sunday-first: starts on Sun 29 Nov, full weeks', () => {
    const g = monthGrid(2026, 11, 0)
    expect(g[0][0].key).toBe('2026-11-29')
    expect(g[0][0].inMonth).toBe(false)
    expect(g[0][2].key).toBe('2026-12-01')
    expect(g.every((w) => w.length === 7)).toBe(true)
    expect(g[g.length - 1].some((d) => d.key === '2026-12-31')).toBe(true)
    expect(g.length).toBe(5)
  })
  it('Monday-first shifts the leading days', () => {
    const g = monthGrid(2026, 11, 1)
    expect(g[0][0].key).toBe('2026-11-30')
    expect(new Date(g[0][0].t).getDay()).toBe(1)
  })
  it('February 2026 (starts on Sunday) needs only 4 rows', () => {
    expect(monthGrid(2026, 1, 0)).toHaveLength(4)
  })
  it('month arithmetic wraps years', () => {
    expect(addMonths({ year: 2026, month: 0 }, -1)).toEqual({ year: 2025, month: 11 })
    expect(addMonths({ year: 2026, month: 11 }, 1)).toEqual({ year: 2027, month: 0 })
  })
  it('weekday order', () => {
    expect(weekdayOrder(0)).toEqual([0, 1, 2, 3, 4, 5, 6])
    expect(weekdayOrder(1)).toEqual([1, 2, 3, 4, 5, 6, 0])
  })
})

describe('week strip (V3-WORKOUT-UX §3.16)', () => {
  it('weekRow: the seven days of the week containing the day, Sunday-first or Monday-first', () => {
    const sun = weekRow(new Date(2026, 11, 13, 15).getTime(), 0)
    expect(sun.map((d) => d.key)).toEqual(['2026-12-13', '2026-12-14', '2026-12-15', '2026-12-16', '2026-12-17', '2026-12-18', '2026-12-19'])
    expect(sun.every((d) => d.inMonth)).toBe(true)
    const mon = weekRow(new Date(2026, 11, 13, 15).getTime(), 1)
    expect(mon[0].key).toBe('2026-12-07')
    expect(mon[6].key).toBe('2026-12-13')
  })
  it('a week across a month end keeps every day', () => {
    expect(weekRow(new Date(2026, 11, 31).getTime(), 0).map((d) => d.day)).toEqual([27, 28, 29, 30, 31, 1, 2])
  })
  it('weekStartOf / addWeeks move by calendar weeks (local midnights)', () => {
    const start = weekStartOf(new Date(2026, 11, 16, 23, 30).getTime(), 0)
    expect(new Date(start)).toEqual(new Date(2026, 11, 13))
    expect(new Date(addWeeks(start, -1))).toEqual(new Date(2026, 11, 6))
    expect(new Date(addWeeks(start, 3))).toEqual(new Date(2027, 0, 3))
  })
  it('the view is the week strip until "Month" is picked, and is remembered', () => {
    localStorage.removeItem(CALENDAR_VIEW_KEY)
    expect(loadCalendarView()).toBe('week')
    saveCalendarView('month')
    expect(loadCalendarView()).toBe('month')
    saveCalendarView('week')
    expect(loadCalendarView()).toBe('week')
  })
})
