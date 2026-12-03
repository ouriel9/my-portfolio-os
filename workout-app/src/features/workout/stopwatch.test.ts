import { beforeEach, describe, expect, it } from 'vitest'
import { heldSeconds, useStopwatch } from './stopwatch'

describe('hold stopwatch store', () => {
  beforeEach(() => {
    useStopwatch.getState().clear()
    localStorage.clear()
  })

  it('keeps an absolute start time and persists it (survives navigation and reload)', () => {
    useStopwatch.getState().start({ sessionId: 'w1', setId: 's1', startedAt: 1_000 })
    expect(useStopwatch.getState().running).toEqual({ sessionId: 'w1', setId: 's1', startedAt: 1_000 })
    const saved = JSON.parse(localStorage.getItem('forma.workout.stopwatch') || '{}')
    expect(saved.state.running).toEqual({ sessionId: 'w1', setId: 's1', startedAt: 1_000 })
  })

  it('clear returns what was running, once', () => {
    useStopwatch.getState().start({ sessionId: 'w1', setId: 's1', startedAt: 1_000 })
    expect(useStopwatch.getState().clear()?.setId).toBe('s1')
    expect(useStopwatch.getState().clear()).toBeNull()
  })

  it('held seconds are whole and at least 1', () => {
    expect(heldSeconds(0, 400)).toBe(1)
    expect(heldSeconds(0, 42_400)).toBe(42)
    expect(heldSeconds(0, 42_600)).toBe(43)
  })
})
