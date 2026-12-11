import { describe, expect, it } from 'vitest'
import { addMonths, monthGrid, weekdayOrder } from './calendar'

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
