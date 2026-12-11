// @vitest-environment jsdom
/**
 * The rest clock on the render where a rest begins. While no rest runs (idle, paused, or the
 * dock's green "rest is over" state) the hook has no timer, so the moment a new `endsAt` arrives
 * must be measured against the wall clock of that render, not against the last tick. A stale
 * tick showed "0:30 + the overtime" for a frame after "עוד 30 שנ׳" (the e2e read 0:31), and the
 * drain bar, created on that frame, kept the longer duration for the whole rest.
 */
import { act, useLayoutEffect } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { DrainBar } from './DrainBar'
import { useTimer } from './timerStore'
import { useRestClock, type RestClock } from './useRestClock'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const META = { label: 'Bench', next: 'Set 2 · 60 kg × 8' }

/** Every committed clock (what reached the screen), and every drain-bar animation's duration. */
let commits: RestClock[] = []
let bars: number[] = []

function Probe() {
  const clock = useRestClock()
  useLayoutEffect(() => {
    commits.push(clock)
  })
  // Like the dock: the bar is mounted while a rest runs (it is not drawn in the green state).
  return clock.active ? <DrainBar clock={clock} /> : null
}

let root: Root | null = null
let host: HTMLElement | null = null
const store = () => useTimer.getState()
const shown = () => commits.map((c) => c.remainingSec)
/** The distinct values the digits went through, in order (a tick may re-render the same second). */
const frames = () => shown().filter((v, i, a) => i === 0 || a[i - 1] !== v)

beforeEach(() => {
  vi.useFakeTimers()
  vi.setSystemTime(new Date(2026, 0, 1, 10, 0, 0))
  useTimer.setState({ endsAt: null, pausedLeftSec: null, totalSec: 0, meta: null, startedAt: null, finishedAt: null })
  commits = []
  bars = []
  // jsdom has no Web Animations; record what the bar asks for.
  ;(Element.prototype as unknown as { animate: unknown }).animate = function (_k: unknown, o: KeyframeAnimationOptions) {
    bars.push(Number(o.duration))
    return { cancel() {} }
  }
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  act(() => root!.render(<Probe />))
})

afterEach(() => {
  act(() => root?.unmount())
  host?.remove()
  root = host = null
  delete (Element.prototype as unknown as { animate?: unknown }).animate
  vi.useRealTimers()
})

/** A rest of `sec` that runs out, marked finished at its end as the finish ticker does (sync.ts). */
function runRestToTheEnd(sec: number) {
  act(() => store().start(sec, META))
  const endsAt = store().endsAt!
  act(() => vi.advanceTimersByTime(sec * 1000))
  act(() => store().markFinished(endsAt))
  expect(store().endsAt).toBeNull()
  expect(shown().at(-1)).toBe(0)
}

describe('useRestClock: the render that starts a rest', () => {
  it.each([1, 400, 999, 42_400])('"+30" after %i ms of overtime shows 0:30 on its first frame, never 0:31', (overtimeMs) => {
    runRestToTheEnd(90)
    act(() => vi.advanceTimersByTime(overtimeMs)) // the green state: nothing ticks in the hook
    commits = []
    bars = []

    // The dock's green "עוד 30 שנ׳": startRest(30, meta), a fresh 30 s rest (V3-WORKOUT-UX §4, GO → REST).
    act(() => store().start(30, META))

    expect(frames()).toEqual([30])
    expect(commits[0].remainingMs).toBe(30_000)
    expect(commits[0].fraction).toBe(1)
    // The bar fills over the 30 s of the rest, not 30 s + the overtime.
    expect(bars).toEqual([30_000])

    // Boundary: 0:30 for the whole first second, 0:29 once it has passed.
    act(() => vi.advanceTimersByTime(999))
    expect(shown().at(-1)).toBe(30)
    act(() => vi.advanceTimersByTime(9))
    expect(shown().at(-1)).toBe(29)
  })

  it('the first rest after a while on the screen starts at its full length', () => {
    act(() => vi.advanceTimersByTime(20_000)) // the workout screen was open for 20 s, no rest yet
    commits = []
    act(() => store().start(180, META))
    expect(frames()).toEqual([180])
    expect(bars).toEqual([180_000])
  })

  it('resuming after a pause shows what was left, not that plus the pause', () => {
    act(() => store().start(60, META))
    act(() => vi.advanceTimersByTime(10_000))
    act(() => store().pause())
    expect(shown().at(-1)).toBe(50)
    act(() => vi.advanceTimersByTime(60_000))
    commits = []
    bars = []
    act(() => store().resume())
    expect(frames()).toEqual([50])
    expect(bars).toEqual([50_000])
  })

  it('a ±15 / +30 on a running rest moves the digits by exactly that much', () => {
    act(() => store().start(90, META))
    act(() => vi.advanceTimersByTime(30_400)) // 59.6 s left: 1:00
    expect(shown().at(-1)).toBe(60)
    commits = []
    bars = []
    act(() => store().adjust(30))
    expect(frames()).toEqual([90])
    expect(bars).toEqual([89_600])
  })
})
