// @vitest-environment jsdom
/**
 * Which look the viewer opens in (3.0.1). The exercise page opens on the mode the device remembers (the work
 * map by default); the focus demo sheet and the details viewer pass `openMode="clay"` and always open on
 * the whole figure, without reading or changing what is remembered.
 */
import { act } from 'react'
import { createRoot } from 'react-dom/client'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { LIBRARY } from '@/data/library'
import { hasClip } from '@/demo3d/clip-ids'
import { ANATOMY_MODE_KEY, type ViewerMode } from '../anatomyMode'
import { anatomyStrings } from '../anatomyStrings'
import { TechniqueViewer } from './TechniqueViewer'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

vi.mock('./Viewer3D', async () => {
  const { useEffect } = await import('react')
  return {
    default: function Viewer3D({ onStatus, onReady, anatomy }: { onStatus: (s: 'clip') => void; onReady: () => void; anatomy: string }) {
      useEffect(() => {
        onStatus('clip')
        onReady()
      }, [onStatus, onReady])
      return <div id="engine" data-anatomy-mode={anatomy} />
    },
  }
})

const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 20))))
const exercise = LIBRARY.find((e) => hasClip(e.animation))!
const labels = anatomyStrings.en.modes

async function render(openMode?: ViewerMode) {
  const el = document.body.appendChild(document.createElement('div'))
  const root = createRoot(el)
  await act(async () => root.render(<TechniqueViewer exercise={exercise} openMode={openMode} />))
  await flush()
  await flush()
  return { el, root }
}
const engineMode = (el: HTMLElement) => el.querySelector('#engine')?.getAttribute('data-anatomy-mode')
const modeButton = (el: HTMLElement, mode: ViewerMode) =>
  [...el.querySelectorAll<HTMLElement>('[role="radio"], button')].find((b) => b.textContent?.trim() === labels[mode])

describe('the viewer opening mode', () => {
  beforeEach(() => {
    document.documentElement.lang = 'en'
    localStorage.clear()
  })
  afterEach(() => {
    document.body.innerHTML = ''
  })

  it('opens on the remembered mode when nothing says otherwise (the exercise page)', async () => {
    localStorage.setItem(ANATOMY_MODE_KEY, 'muscles')
    const { el, root } = await render()
    expect(engineMode(el)).toBe('muscles')
    await act(async () => root.unmount())
  })

  it('opens on the work map by default (the exercise page)', async () => {
    const { el, root } = await render()
    expect(engineMode(el)).toBe('work')
    await act(async () => root.unmount())
  })

  it('openMode="clay" opens on the whole figure whatever is remembered, and leaves the memory alone', async () => {
    for (const saved of ['work', 'muscles', 'clay'] as const) {
      localStorage.setItem(ANATOMY_MODE_KEY, saved)
      const { el, root } = await render('clay')
      expect(engineMode(el), `saved ${saved}`).toBe('clay')
      expect(localStorage.getItem(ANATOMY_MODE_KEY), `saved ${saved}`).toBe(saved)
      await act(async () => root.unmount())
      document.body.innerHTML = ''
    }
    localStorage.clear()
    const { el, root } = await render('clay')
    expect(engineMode(el)).toBe('clay')
    expect(localStorage.getItem(ANATOMY_MODE_KEY)).toBeNull()
    await act(async () => root.unmount())
  })

  it('the mode controls stay usable: a mode picked in it shows at once and is not remembered', async () => {
    localStorage.setItem(ANATOMY_MODE_KEY, 'work')
    const { el, root } = await render('clay')
    const muscles = modeButton(el, 'muscles')
    expect(muscles, 'the Muscles control').toBeDefined()
    await act(async () => muscles!.click())
    await flush()
    expect(engineMode(el)).toBe('muscles')
    expect(localStorage.getItem(ANATOMY_MODE_KEY)).toBe('work')
    await act(async () => root.unmount())
  })
})
