import { beforeEach, describe, expect, it, vi } from 'vitest'
import { useTimer, remainingSec, isTimerActive } from './timerStore'

describe('rest timer store', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date(2026, 0, 1, 10, 0, 0))
    useTimer.getState().skip()
  })

  it('derives remaining time from the absolute end', () => {
    useTimer.getState().start(90, { label: 'Bench' })
    expect(remainingSec(useTimer.getState())).toBe(90)
    vi.advanceTimersByTime(30_000)
    expect(remainingSec(useTimer.getState())).toBe(60)
  })

  it('adjusts by ±15 and stops when adjusted below zero', () => {
    useTimer.getState().start(20, { label: 'x' })
    useTimer.getState().adjust(15)
    expect(remainingSec(useTimer.getState())).toBe(35)
    expect(useTimer.getState().totalSec).toBe(35)
    useTimer.getState().adjust(-40)
    expect(isTimerActive(useTimer.getState())).toBe(false)
  })

  it('updates the running rest meta (the "next" line) without touching its time', () => {
    useTimer.getState().start(90, { label: 'Bench', next: 'Set 2 · 70 kg × 10', nextSetId: 's2' })
    const { endsAt, startedAt } = useTimer.getState()
    vi.advanceTimersByTime(5_000)
    useTimer.getState().updateMeta({ next: 'Set 2 · 72.5 kg × 10' })
    expect(useTimer.getState().meta).toEqual({ label: 'Bench', next: 'Set 2 · 72.5 kg × 10', nextSetId: 's2' })
    expect(useTimer.getState().endsAt).toBe(endsAt)
    expect(useTimer.getState().startedAt).toBe(startedAt)
    // Same values: no store write (no native re-push).
    const before = useTimer.getState().meta
    useTimer.getState().updateMeta({ next: 'Set 2 · 72.5 kg × 10' })
    expect(useTimer.getState().meta).toBe(before)
    // Idle: ignored.
    useTimer.getState().skip()
    useTimer.getState().updateMeta({ next: 'x' })
    expect(useTimer.getState().meta).toBeNull()
  })

  it('pauses and resumes without losing time', () => {
    useTimer.getState().start(60, { label: 'x' })
    vi.advanceTimersByTime(10_000)
    useTimer.getState().pause()
    vi.advanceTimersByTime(100_000)
    expect(remainingSec(useTimer.getState())).toBe(50)
    useTimer.getState().resume()
    vi.advanceTimersByTime(5_000)
    expect(remainingSec(useTimer.getState())).toBe(45)
  })

  it('stamps startedAt on start and keeps it across ±15 / pause', () => {
    useTimer.getState().start(60, { label: 'x' })
    const startedAt = useTimer.getState().startedAt
    expect(startedAt).toBe(Date.now())
    vi.advanceTimersByTime(1000)
    useTimer.getState().adjust(15)
    useTimer.getState().pause()
    useTimer.getState().resume()
    expect(useTimer.getState().startedAt).toBe(startedAt)
  })

  it('marks finished at a given time (late finish keeps the real end)', () => {
    useTimer.getState().start(5, { label: 'x' })
    const endsAt = useTimer.getState().endsAt!
    vi.advanceTimersByTime(60_000)
    useTimer.getState().markFinished(endsAt)
    expect(useTimer.getState().finishedAt).toBe(endsAt)
  })

  it('marks finished', () => {
    useTimer.getState().start(5, { label: 'x' })
    useTimer.getState().markFinished()
    expect(isTimerActive(useTimer.getState())).toBe(false)
    expect(useTimer.getState().finishedAt).not.toBeNull()
  })
})
