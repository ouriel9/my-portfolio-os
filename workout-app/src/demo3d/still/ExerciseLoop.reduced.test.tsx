// @vitest-environment jsdom
/**
 * The exercise loop under `prefers-reduced-motion: reduce` (V3-WORKOUT-UX §3.13): no animation, the
 * middle frame of the rep. Its own file: the reduced-motion hook reads the media query once per page.
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeAll, describe, expect, it } from 'vitest'
import { setLocale } from '@/i18n'
import { ExerciseLoop } from './ExerciseLoop'
import { exerciseLoop, loadLoopUrl, stillFrame } from './exerciseLoops'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

beforeAll(() => {
  setLocale('he')
  Object.defineProperty(window, 'matchMedia', {
    configurable: true,
    writable: true,
    value: (q: string) => ({
      matches: q.includes('prefers-reduced-motion'),
      media: q,
      addEventListener: () => undefined,
      removeEventListener: () => undefined,
      addListener: () => undefined,
      removeListener: () => undefined,
      onchange: null,
      dispatchEvent: () => false,
    }),
  })
})

let root: Root | null = null
let host: HTMLDivElement | null = null
afterEach(() => {
  act(() => root?.unmount())
  host?.remove()
  root = null
  host = null
})

describe('ExerciseLoop with reduced motion', () => {
  it('stands still on the middle frame of the rep, with no animation, and keeps its label', async () => {
    const loop = exerciseLoop('barbell-bench-press')!
    host = document.createElement('div')
    document.body.appendChild(host)
    root = createRoot(host)
    await act(async () => root!.render(<ExerciseLoop clipId="barbell-bench-press" name="לחיצת חזה" size={96} />))
    // the strip's load in flight is one shared promise: the loop has its URL when this resolves
    await act(async () => void (await loadLoopUrl(loop)))
    const box = host.querySelector<HTMLElement>('[data-exercise-loop]')!
    expect(box.dataset.motion).toBe('still')
    expect(box.getAttribute('aria-label')).toBe('לחיצת חזה · הדגמה')
    const img = host.querySelector<HTMLImageElement>('img[data-loop-strip]')!
    expect(img).not.toBeNull()
    expect(img.style.animation).toBe('')
    // frame 5 of 10: half a strip to the left
    expect(stillFrame(loop.frames)).toBe(5)
    expect(img.style.transform).toBe('translateX(-50%)')
  })

  it('renders nothing for an exercise without a loop, under reduced motion too', async () => {
    host = document.createElement('div')
    document.body.appendChild(host)
    root = createRoot(host)
    await act(async () => root!.render(<ExerciseLoop clipId="custom-lift" name="x" />))
    expect(host.innerHTML).toBe('')
  })
})
