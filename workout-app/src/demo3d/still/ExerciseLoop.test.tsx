// @vitest-environment jsdom
/**
 * The exercise loop component (V3-WORKOUT-UX §3.13): nothing for an exercise without a loop, one
 * labelled image otherwise, a stepped CSS animation (one rep per 2.4 s) or, under reduced motion, a
 * still middle frame; the strip is fetched lazily, only for the clip shown.
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest'
import { setLocale } from '@/i18n'
import { ExerciseLoop } from './ExerciseLoop'
import { LOOP_REP_MS, exerciseLoop, loadLoopUrl, peekLoopUrl } from './exerciseLoops'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

/** The reduced-motion query (the hook of motion reads it once: the still frame is tested in ExerciseLoop.reduced.test.tsx). */
function mockMotion(reduce: boolean) {
  Object.defineProperty(window, 'matchMedia', {
    configurable: true,
    writable: true,
    value: (q: string) => ({
      matches: reduce && q.includes('prefers-reduced-motion'),
      media: q,
      addEventListener: () => undefined,
      removeEventListener: () => undefined,
      addListener: () => undefined,
      removeListener: () => undefined,
      onchange: null,
      dispatchEvent: () => false,
    }),
  })
}

let root: Root | null = null
let host: HTMLDivElement | null = null

async function mount(el: React.ReactElement) {
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  await act(async () => root!.render(el))
  return host
}

/**
 * Waits for the strip a mounted loop asked for: the load in flight is one shared promise, and the
 * loop's own callback was attached first, so its URL is set when this resolves. No clock: a slow
 * import (a busy machine) only takes longer.
 */
const stripLoaded = (clipId: string) => act(async () => void (await loadLoopUrl(exerciseLoop(clipId)!)))

beforeAll(() => setLocale('he'))
afterEach(() => {
  act(() => root?.unmount())
  host?.remove()
  document.body.innerHTML = ''
  root = null
  host = null
  vi.resetModules()
})

describe('ExerciseLoop', () => {
  it('renders nothing (no empty box) without a loop: no clip, unknown id, a stretch', async () => {
    mockMotion(false)
    for (const clipId of [null, undefined, '', 'custom-lift', 'idle-stand', 'half-kneeling-hip-flexor']) {
      const h = await mount(<ExerciseLoop clipId={clipId} name="x" />)
      expect(h.innerHTML, String(clipId)).toBe('')
      act(() => root!.unmount())
      h.remove()
    }
  })

  it('is one image for assistive tech, labelled "<name> · הדגמה" in Hebrew and "<name> · demo" in English', async () => {
    mockMotion(false)
    let h = await mount(<ExerciseLoop clipId="barbell-bench-press" name="לחיצת חזה" />)
    await stripLoaded('barbell-bench-press')
    const el = h.querySelector('[role="img"]')!
    expect(el.getAttribute('aria-label')).toBe('לחיצת חזה · הדגמה')
    // the strip itself is decoration: it has no name of its own
    expect(h.querySelector('img')!.getAttribute('alt')).toBe('')
    act(() => root!.unmount())
    h.remove()
    setLocale('en')
    h = await mount(<ExerciseLoop clipId="barbell-bench-press" name="Bench press" />)
    expect(h.querySelector('[role="img"]')!.getAttribute('aria-label')).toBe('Bench press · demo')
    setLocale('he')
  })

  it('plays the strip with a steps() animation, one rep per 2.4 s, in a square of the given size', async () => {
    mockMotion(false)
    const loop = exerciseLoop('barbell-bench-press')!
    const h = await mount(<ExerciseLoop clipId="barbell-bench-press" name="n" size={88} />)
    await stripLoaded('barbell-bench-press')
    const box = h.querySelector<HTMLElement>('[data-exercise-loop]')!
    expect(box.dataset.motion).toBe('play')
    expect([box.style.width, box.style.height]).toEqual(['88px', '88px'])
    // the strip is loaded lazily, after mount
    const img = h.querySelector<HTMLImageElement>('img[data-loop-strip]')!
    expect(img).not.toBeNull()
    expect(img.getAttribute('src')).toMatch(/barbell-bench-press.*\.webp$/)
    expect(img.style.width).toBe(`${loop.frames * 100}%`)
    expect(img.style.animation).toContain('exercise-loop')
    expect(img.style.animation).toContain(`${LOOP_REP_MS}ms`)
    expect(img.style.animation).toContain(`steps(${loop.frames}, end)`)
    expect(img.style.animation).toContain('infinite')
    expect(LOOP_REP_MS).toBe(2400)
    // the box is its own left-to-right frame: the strip is slid in physical pixels, so RTL cannot mirror it
    expect(box.getAttribute('dir')).toBe('ltr')
  })

  it('fetches only the strip of the clip it shows', async () => {
    mockMotion(false)
    const h = await mount(<ExerciseLoop clipId="lat-pulldown" name="n" />)
    await stripLoaded('lat-pulldown')
    expect(h.querySelector('img[data-loop-strip]')!.getAttribute('src')).toMatch(/lat-pulldown/)
    expect(peekLoopUrl(exerciseLoop('lat-pulldown')!)).toMatch(/lat-pulldown/)
    expect(peekLoopUrl(exerciseLoop('face-pull')!)).toBeUndefined()
  })
})
