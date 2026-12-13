// @vitest-environment jsdom
/**
 * The engine chunk (Viewer3D) is loaded lazily. When that load fails (offline
 * before the chunk was cached, a deploy replaced it), "Load demo again" must
 * import it again: a module-level React.lazy keeps the rejection for good, so
 * Retry would fail forever without reloading the page.
 */
import { act } from 'react'
import { createRoot } from 'react-dom/client'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { LIBRARY } from '@/data/library'
import { hasClip } from '@/demo3d/clip-ids'
import { exStrings } from '../strings'
import { TechniqueViewer } from './TechniqueViewer'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const chunk = vi.hoisted(() => ({ loads: 0, failFirst: true }))

vi.mock('./Viewer3D', async () => {
  chunk.loads++
  if (chunk.failFirst && chunk.loads === 1) throw new TypeError('Failed to fetch dynamically imported module')
  const { useEffect } = await import('react')
  return {
    default: function Viewer3D({ onStatus, onReady }: { onStatus: (s: 'clip') => void; onReady: () => void }) {
      useEffect(() => {
        onStatus('clip')
        onReady()
      }, [onStatus, onReady])
      return <div id="engine" />
    },
  }
})

const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 20))))

describe('TechniqueViewer', () => {
  afterEach(() => {
    document.body.innerHTML = ''
    vi.restoreAllMocks()
  })

  it('"Load demo again" imports the engine chunk again after it failed to load', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
    const exercise = LIBRARY.find((e) => hasClip(e.animation))!
    const el = document.body.appendChild(document.createElement('div'))
    const root = createRoot(el)
    await act(async () => root.render(<TechniqueViewer exercise={exercise} />))
    await flush()
    await flush()

    const retry = [...el.querySelectorAll('button')].find((b) => b.textContent === exStrings.en.retry3d)
    expect(retry, 'the error state with its Retry button').toBeDefined()
    expect(el.querySelector('#engine')).toBeNull()
    expect(chunk.loads).toBe(1)

    await act(async () => retry!.click())
    await flush()
    await flush()
    expect(chunk.loads).toBe(2)
    expect(el.querySelector('#engine')).not.toBeNull()
    expect(el.querySelector('[data-status]')?.getAttribute('data-status')).toBe('clip')
    await act(async () => root.unmount())
  })
})
