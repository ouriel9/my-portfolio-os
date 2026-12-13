// @vitest-environment jsdom
/**
 * Duration: clocks, and whole minutes where a duration under a minute reads "under a minute" /
 * "פחות מדקה" (never "0 min", never "<1 min", whose "<" turns into "1>" in Hebrew).
 */
import { act } from 'react'
import { createRoot } from 'react-dom/client'
import { afterEach, describe, expect, it } from 'vitest'
import { setLocale } from '@/i18n'
import { Duration, formatClock } from './Duration'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
let root: ReturnType<typeof createRoot> | null = null
afterEach(() => {
  act(() => root?.unmount())
  root = null
  document.body.innerHTML = ''
  setLocale('he')
})

function text(node: React.ReactNode) {
  const el = document.createElement('div')
  document.body.append(el)
  root = createRoot(el)
  act(() => root!.render(node))
  return el.textContent
}

describe('Duration', () => {
  it('clock format', () => {
    expect(formatClock(95)).toBe('1:35')
    expect(formatClock(3725)).toBe('1:02:05')
    expect(formatClock(-4)).toBe('0:00')
  })

  it('minutes: under a minute reads "פחות מדקה" in Hebrew', () => {
    setLocale('he')
    expect(text(<Duration seconds={42} format="minutes" />)).toBe('פחות מדקה')
    act(() => root?.unmount())
    expect(text(<Duration seconds={0} format="minutes" />)).toBe('פחות מדקה')
  })

  it('minutes: under a minute reads "under a minute" in English, never "<1"', () => {
    setLocale('en')
    const t = text(<Duration seconds={59} format="minutes" />)
    expect(t).toBe('under a minute')
    expect(t).not.toContain('<')
  })

  it('minutes: a minute or more rounds to whole minutes with the unit', () => {
    setLocale('he')
    expect(text(<Duration seconds={60} format="minutes" />)).toBe('1דק׳')
    act(() => root?.unmount())
    expect(text(<Duration seconds={62 * 60 + 20} format="minutes" />)).toBe('62דק׳')
  })
})
