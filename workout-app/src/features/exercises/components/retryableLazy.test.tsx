// @vitest-environment jsdom
import { act, Component, Suspense, useMemo, useState, type ReactNode } from 'react'
import { createRoot } from 'react-dom/client'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { retryableLazy } from './retryableLazy'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

class Boundary extends Component<{ children: ReactNode; onError: () => void }, { failed: boolean }> {
  state = { failed: false }
  static getDerivedStateFromError() {
    return { failed: true }
  }
  componentDidCatch() {
    this.props.onError()
  }
  render() {
    return this.state.failed ? null : this.props.children
  }
}

/** TechniqueViewer's pattern: a boundary keyed by the attempt, the lazy component re-read per attempt. */
function harness(getViewer: ReturnType<typeof retryableLazy<() => ReactNode>>) {
  let retry = () => {}
  function Host() {
    const [attempt, setAttempt] = useState(0)
    const [failed, setFailed] = useState(false)
    const Viewer = useMemo(() => getViewer(), [attempt])
    retry = () => {
      setFailed(false)
      setAttempt((n) => n + 1)
    }
    return failed ? (
      <p id="error">error</p>
    ) : (
      <Boundary key={attempt} onError={() => setFailed(true)}>
        <Suspense fallback={null}>
          <Viewer />
        </Suspense>
      </Boundary>
    )
  }
  return { Host, retry: () => retry() }
}

const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 10))))

describe('retryableLazy', () => {
  afterEach(() => {
    document.body.innerHTML = ''
    vi.restoreAllMocks()
  })

  it('Retry imports the chunk again after a failed load', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
    let calls = 0
    const load = vi.fn(async () => {
      calls++
      if (calls === 1) throw new TypeError('Failed to fetch dynamically imported module')
      return { default: () => <span id="viewer">viewer</span> }
    })
    const { Host, retry } = harness(retryableLazy(load))
    const el = document.body.appendChild(document.createElement('div'))
    const root = createRoot(el)
    await act(async () => root.render(<Host />))
    await flush()
    expect(el.querySelector('#error')).not.toBeNull()
    expect(load).toHaveBeenCalledTimes(1)

    await act(async () => retry())
    await flush()
    expect(load).toHaveBeenCalledTimes(2)
    expect(el.querySelector('#viewer')).not.toBeNull()
    await act(async () => root.unmount())
  })

  it('shares one component (and one import) while the chunk loads or once it has loaded', async () => {
    const load = vi.fn(async () => ({ default: () => null }))
    const get = retryableLazy(load)
    expect(get()).toBe(get())
    const { Host } = harness(get)
    const el = document.body.appendChild(document.createElement('div'))
    const root = createRoot(el)
    await act(async () => root.render(<Host />))
    await flush()
    expect(get()).toBe(get())
    expect(load).toHaveBeenCalledTimes(1)
    await act(async () => root.unmount())
  })
})
