/**
 * The Train tab's notion of "today" moves on by itself: at local midnight and when the page
 * becomes visible again, not only when the data changes.
 */
import { act } from 'react'
import { createRoot } from 'react-dom/client'
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest'
import { msToNextDay, useDayKey } from './useDayKey'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const env = (globalThis as unknown as { process: { env: Record<string, string | undefined> } }).process.env
const originalTZ = env.TZ
env.TZ = 'Asia/Jerusalem'
afterAll(() => {
  if (originalTZ === undefined) delete env.TZ
  else env.TZ = originalTZ
})

const at = (y: number, m: number, d: number, h = 10, min = 0) => new Date(y, m - 1, d, h, min).getTime()

describe('msToNextDay', () => {
  it('just past the next local midnight, checked at least hourly', () => {
    expect(msToNextDay(at(2026, 12, 8, 23, 30))).toBe(30 * 60_000 + 1000)
    expect(msToNextDay(at(2026, 12, 8, 10))).toBe(60 * 60_000)
    // Never a busy loop at the stroke of midnight.
    expect(msToNextDay(at(2026, 12, 9, 0, 0) - 1)).toBeGreaterThanOrEqual(1000)
  })

  it('a 23-hour day (spring forward, 27 March 2026 in Israel)', () => {
    // 23:30 on Thursday 26 March → midnight is 30 minutes away (the jump is at 02:00 Friday).
    expect(msToNextDay(at(2026, 3, 26, 23, 30))).toBe(30 * 60_000 + 1000)
  })
})

describe('useDayKey', () => {
  afterEach(() => {
    vi.useRealTimers()
    document.body.innerHTML = ''
  })

  function mount() {
    const seen: string[] = []
    function Probe() {
      const day = useDayKey()
      seen.push(day)
      return <span>{day}</span>
    }
    const host = document.createElement('div')
    document.body.appendChild(host)
    const root = createRoot(host)
    act(() => root.render(<Probe />))
    return { host, root, seen }
  }

  it('re-renders at midnight with the new date', () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] })
    vi.setSystemTime(at(2026, 12, 8, 21))
    const { host, root } = mount()
    expect(host.textContent).toBe('2026-12-08')
    act(() => void vi.advanceTimersByTime(3 * 3600_000))
    expect(host.textContent).toBe('2026-12-09')
    act(() => root.unmount())
  })

  it('catches up when the page becomes visible again (timers slept)', () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] })
    vi.setSystemTime(at(2026, 12, 8, 21))
    const { host, root } = mount()
    // The device slept: the clock moved, no timer ran.
    vi.setSystemTime(at(2026, 12, 10, 7, 30))
    expect(host.textContent).toBe('2026-12-08')
    act(() => void document.dispatchEvent(new Event('visibilitychange')))
    expect(host.textContent).toBe('2026-12-10')
    act(() => root.unmount())
  })
})
