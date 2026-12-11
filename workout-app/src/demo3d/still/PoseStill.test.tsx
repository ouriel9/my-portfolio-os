// @vitest-environment jsdom
/**
 * PoseStill around a stubbed engine (the real one needs WebGL): skeleton → image + overlays,
 * the accessible name, the no-clip and failure fallbacks (with retry), and that every image it
 * takes from the cache is given back.
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { setLocale } from '@/i18n'
import type { StillShape } from './overlay'
import { PoseStill } from './PoseStill'
import { stillStrings } from './strings'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const engine = vi.hoisted(() => ({
  fail: 0,
  n: 0,
  acquired: [] as string[],
  released: [] as string[],
  specs: [] as unknown[],
}))

vi.mock('./engine', () => {
  const shapes: StillShape[] = [
    { kind: 'level', at: 'shoulder', y: 0.3 },
    { kind: 'angle', joint: 'lElbow', vertex: [0.6, 0.4], arc: [[0.65, 0.4], [0.62, 0.36], [0.6, 0.35]], rays: [[0.7, 0.4], [0.6, 0.3]], label: [0.68, 0.32], degrees: 165 },
    { kind: 'arrow', joint: 'lGrip', dir: 'out', from: [0.7, 0.3], to: [0.82, 0.3] },
    { kind: 'depth', joint: 'chest', dir: 'forward', at: [0.5, 0.35], toward: true },
    { kind: 'ring', name: 'lGrip', at: [0.7, 0.3], hidden: false },
    { kind: 'ring', name: 'rElbow', at: [0.3, 0.4], hidden: true },
  ]
  return {
    stillShapes: () => shapes,
    acquireStill: (spec: unknown) => {
      engine.specs.push(spec)
      const n = ++engine.n
      const key = `k${n}`
      engine.acquired.push(key)
      const promise = engine.fail > 0 ? (engine.fail--, Promise.reject(new Error('no WebGL'))) : Promise.resolve({ url: `blob:still-${n}`, pixels: 480, bytes: 1 })
      return { key, promise, release: () => engine.released.push(key) }
    },
  }
})

const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 10))))

let root: Root
let el: HTMLElement

beforeEach(() => {
  setLocale('en')
  engine.fail = 0
  engine.n = 0
  engine.acquired.length = 0
  engine.released.length = 0
  engine.specs.length = 0
  el = document.body.appendChild(document.createElement('div'))
  root = createRoot(el)
})

afterEach(() => {
  act(() => root.unmount())
  document.body.innerHTML = ''
  vi.restoreAllMocks()
})

describe('PoseStill', () => {
  it('shows the rendered image with its overlays, named for assistive tech', async () => {
    await act(async () =>
      root.render(
        <PoseStill
          exerciseId="cable-reverse-fly"
          phase={0.33}
          view="front"
          highlight={['lGrip', 'rear-delts']}
          overlays={[{ type: 'level', at: 'shoulder' }]}
          size={280}
          label="Stop at a T"
        />,
      ),
    )
    await flush()
    const box = el.querySelector('[data-pose-still]')!
    expect(box.getAttribute('role')).toBe('img')
    expect(box.getAttribute('aria-label')).toBe('Stop at a T')
    expect(box.getAttribute('data-state')).toBe('ready')
    expect(box.getAttribute('aria-busy')).toBeNull()
    const img = box.querySelector('img')!
    expect(img.getAttribute('src')).toBe('blob:still-1')
    expect(img.getAttribute('alt')).toBe('')
    const svg = box.querySelector('svg')!
    expect(svg.getAttribute('aria-hidden')).toBe('true')
    expect(svg.getAttribute('direction')).toBe('ltr')
    for (const kind of ['level', 'angle', 'arrow', 'depth', 'ring']) expect(svg.querySelector(`[data-overlay="${kind}"]`), kind).not.toBeNull()
    expect(svg.querySelector('[data-overlay="ring"][data-hidden="true"] circle:last-child')!.getAttribute('stroke-dasharray')).toBe('3 3')
    expect(svg.textContent).toContain('165°')
    expect(svg.textContent).toContain(stillStrings.en.level.shoulder)
    // the picture only depends on the tinted muscle, not on the ring
    expect(engine.specs[0]).toMatchObject({ clipId: 'cable-reverse-fly', phase: 0.33, view: 'front', muscles: ['rear-delts'], size: 280 })
  })

  it('describes what the overlay shows: angles with values, levels, arrows, marked points', async () => {
    await act(async () => root.render(<PoseStill exerciseId="cable-reverse-fly" phase={0.33} view="front" label="Stop at a T" />))
    await flush()
    const box = el.querySelector('[data-pose-still]')!
    const id = box.getAttribute('aria-describedby')!
    expect(id).toBeTruthy()
    const desc = document.getElementById(id)!
    expect(box.contains(desc)).toBe(true)
    // numbers are LTR-isolated
    expect(desc.textContent).toBe(
      'Left elbow angle \u2066165°\u2069. Line at shoulder height. Arrow out at the left hand. Arrow forward at the chest. Marked: left hand, right elbow.',
    )
    // the name stays the cue text
    expect(box.getAttribute('aria-label')).toBe('Stop at a T')

    setLocale('he')
    await flush()
    const he = document.getElementById(el.querySelector('[data-pose-still]')!.getAttribute('aria-describedby')!)!
    expect(he.textContent).toBe('זווית מרפק שמאל \u2066165°\u2069. קו בגובה הכתפיים. חץ החוצה ביד שמאל. חץ קדימה בחזה. סימון: יד שמאל, מרפק ימין.')
  })

  it('falls back to "<exercise> — demo still" and Hebrew strings', async () => {
    setLocale('he')
    await act(async () => root.render(<PoseStill exerciseId="cable-reverse-fly" phase={0.33} view="back" overlays={[{ type: 'level', at: 'hip' }]} />))
    await flush()
    const box = el.querySelector('[data-pose-still]')!
    expect(box.getAttribute('aria-label')).toMatch(new RegExp(`— ${stillStrings.he.still}$`))
    expect(box.querySelector('svg')!.textContent).toContain(stillStrings.he.level.shoulder)
    expect((box as HTMLElement).style.width).toBe('240px')
  })

  it('an exercise without a clip shows a labelled fallback and never loads the engine', async () => {
    await act(async () => root.render(<PoseStill exerciseId="my-custom-move" phase={0.5} view="side" label="Custom" />))
    await flush()
    const box = el.querySelector('[data-pose-still]')!
    expect(box.getAttribute('data-state')).toBe('no-clip')
    const named = box.querySelector('[role="img"]')!
    expect(named.getAttribute('aria-label')).toBe(`Custom. ${stillStrings.en.noClip}`)
    expect(box.querySelector('button')).toBeNull()
    expect(engine.acquired).toEqual([])
  })

  it('a failed render shows the error with a retry that renders again', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {})
    engine.fail = 1
    await act(async () => root.render(<PoseStill exerciseId="face-pull" phase={0.34} view="front" />))
    await flush()
    let box = el.querySelector('[data-pose-still]')!
    expect(box.getAttribute('data-state')).toBe('error')
    expect(box.querySelector('[role="img"]')!.getAttribute('aria-label')).toContain(stillStrings.en.failed)
    const retry = box.querySelector('button')!
    expect(retry.textContent).toBe(stillStrings.en.retry)
    await act(async () => retry.click())
    await flush()
    box = el.querySelector('[data-pose-still]')!
    expect(box.getAttribute('data-state')).toBe('ready')
    expect(engine.acquired.length).toBe(2)
  })

  it('gives every image back: on a new request (after the next is ready) and on unmount', async () => {
    await act(async () => root.render(<PoseStill exerciseId="face-pull" phase={0.34} view="front" />))
    await flush()
    await act(async () => root.render(<PoseStill exerciseId="face-pull" phase={0.96} view="side" />))
    await flush()
    expect(engine.acquired).toEqual(['k1', 'k2'])
    expect(engine.released).toEqual(['k1'])
    expect(el.querySelector('img')!.getAttribute('src')).toBe('blob:still-2')
    act(() => root.unmount())
    expect(engine.released).toEqual(['k1', 'k2'])
    root = createRoot(el)
  })
})
