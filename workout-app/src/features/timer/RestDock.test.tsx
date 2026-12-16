// @vitest-environment jsdom
/**
 * The dock's green "rest is over" state on the frame a finish arrives late (the phone was locked at
 * the end, and the finish ticker stamps it with `endsAt` on return): the late line counts from the
 * real end on that very frame, and a finish older than 30 min never turns the dock green.
 */
import { act, useLayoutEffect } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { RestDock } from './RestDock'
import { useTimer } from './timerStore'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const T0 = new Date(2026, 0, 1, 10, 0, 0).getTime()
const META = { label: 'Bench', next: 'Set 2 · 60 kg × 8', sessionId: 's1' }

const lateText = () => document.querySelector('[data-rest-late] [role="timer"]')?.textContent ?? null
const green = () => document.querySelector('[data-rest-over]') != null

/** What the dock showed on the commit that brought the finish (it re-renders with the dock). */
let first: { late: string | null; green: boolean } | null = null
function FinishFrame() {
  const finishedAt = useTimer((x) => x.finishedAt)
  useLayoutEffect(() => {
    if (finishedAt != null && !first) first = { late: lateText(), green: green() }
  }, [finishedAt])
  return null
}

let root: Root | null = null
let host: HTMLElement | null = null
const store = () => useTimer.getState()

beforeEach(() => {
  vi.useFakeTimers()
  vi.setSystemTime(T0)
  useTimer.setState({ endsAt: null, pausedLeftSec: null, totalSec: 0, meta: null, startedAt: null, finishedAt: null })
  first = null
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  act(() =>
    root!.render(
      <>
        <RestDock sessionId="s1" />
        <FinishFrame />
      </>,
    ),
  )
  act(() => store().start(60, META))
  act(() => vi.advanceTimersByTime(5_000))
})

afterEach(() => {
  act(() => root?.unmount())
  host?.remove()
  root = host = null
  vi.useRealTimers()
})

/** The phone was locked (no timers ran) until `at`; back in the app the end is in the past. */
function finishLate(at: number) {
  const endsAt = store().endsAt!
  vi.setSystemTime(at)
  act(() => store().markFinished(endsAt))
}

describe('RestDock: a finish found late', () => {
  it('counts the late line from the real end on its first frame', () => {
    finishLate(T0 + 5_000 + 9 * 60_000) // the rest ended at T0 + 60 s, 8:05 ago
    expect(first).toEqual({ late: '+8:05', green: true })
    expect(lateText()).toBe('+8:05')
  })

  it('a finish over 30 min old never shows green, not even for a frame', () => {
    finishLate(T0 + 60_000 + 31 * 60_000)
    expect(first).toEqual({ late: null, green: false })
    expect(green()).toBe(false)
  })
})
