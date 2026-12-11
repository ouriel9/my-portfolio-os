import { describe, expect, it } from 'vitest'
import { formatNum } from './Num'

describe('formatNum', () => {
  it('groups thousands for numbers and numeric strings', () => {
    expect(formatNum(9945)).toBe('9,945')
    expect(formatNum('9945')).toBe('9,945')
    expect(formatNum('12500.5')).toBe('12,500.5')
    expect(formatNum(999)).toBe('999')
    expect(formatNum(82.5)).toBe('82.5')
  })
  it('keeps non-numeric strings and signs', () => {
    expect(formatNum('80 × 8')).toBe('80 × 8')
    expect(formatNum(-2.5)).toBe('−2.5')
    expect(formatNum(2.5, 2, true)).toBe('+2.5')
    expect(formatNum(null)).toBe('–')
  })
})
