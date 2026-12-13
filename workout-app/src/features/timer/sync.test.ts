/**
 * initRestTimerSync(): the finish ticker and the in-app cue (web platform in jsdom).
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

vi.mock('./cue', () => ({ playRestOverCue: vi.fn(), unlockAudio: vi.fn() }))

import { playRestOverCue } from './cue'
import { initRestTimerSync } from './sync'
import { useTimer } from './timerStore'

const T0 = new Date(2026, 0, 1, 10, 0, 0).getTime()

describe('rest timer runtime', () => {
  let dispose: (() => void) | null = null

  beforeEach(() => {
    vi.useFakeTimers()
    vi.setSystemTime(T0)
    vi.mocked(playRestOverCue).mockClear()
    useTimer.setState({ endsAt: null, pausedLeftSec: null, totalSec: 0, meta: null, finishedAt: null, startedAt: null })
    dispose = initRestTimerSync()
  })
  afterEach(() => {
    dispose?.()
    vi.useRealTimers()
  })

  it('finishes the rest at endsAt (stamped with endsAt) and plays the cue once', () => {
    useTimer.getState().start(60, { label: 'Row' })
    vi.advanceTimersByTime(59_000)
    expect(useTimer.getState().endsAt).not.toBeNull()
    vi.advanceTimersByTime(1_100)
    const s = useTimer.getState()
    expect(s.endsAt).toBeNull()
    expect(s.finishedAt).toBe(T0 + 60_000)
    expect(s.meta).toEqual({ label: 'Row' })
    expect(playRestOverCue).toHaveBeenCalledTimes(1)
  })

  it('follows ±15 and pause (no early finish)', () => {
    useTimer.getState().start(30, { label: 'Row' })
    useTimer.getState().adjust(15)
    vi.advanceTimersByTime(31_000)
    expect(useTimer.getState().endsAt).not.toBeNull()
    useTimer.getState().pause()
    vi.advanceTimersByTime(60_000)
    expect(useTimer.getState().pausedLeftSec).toBe(14)
    expect(useTimer.getState().finishedAt).toBeNull()
    useTimer.getState().resume()
    vi.advanceTimersByTime(14_100)
    expect(useTimer.getState().finishedAt).not.toBeNull()
  })

  it('does not replay the cue for a stale finish (rest ended while the app was away)', () => {
    useTimer.getState().start(30, { label: 'Row' })
    // The tab was frozen: no timers ran; time jumped well past the end.
    vi.setSystemTime(T0 + 5 * 60_000)
    document.dispatchEvent(new Event('visibilitychange'))
    expect(useTimer.getState().finishedAt).toBe(T0 + 30_000)
    expect(playRestOverCue).not.toHaveBeenCalled()
  })

  it('init is idempotent', () => {
    expect(initRestTimerSync()).toBe(dispose)
  })
})
