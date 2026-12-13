/**
 * AppShell › native session sync: on Android the headless focus controller runs everywhere except
 * focus mode (which runs its own); on the web it is never mounted.
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest'
import { Router } from 'wouter'
import { memoryLocation } from 'wouter/memory-location'
import { setWorkoutSession, webWorkoutSession } from '@/native/workoutSession'
import { AppShell, isFocusRoute } from './AppShell'

vi.mock('@/features/focus/FocusNativeSync', () => ({ FocusNativeSync: () => <span data-testid="native-sync" /> }))
vi.mock('./ActiveWorkoutBar', () => ({ ActiveWorkoutBar: () => null }))

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

let root: Root | null = null
let host: HTMLElement | null = null

beforeAll(() => {
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  } as unknown as typeof ResizeObserver
  window.matchMedia ??= ((query: string) => ({
    matches: false,
    media: query,
    onchange: null,
    addEventListener() {},
    removeEventListener() {},
    addListener() {},
    removeListener() {},
    dispatchEvent: () => false,
  })) as typeof window.matchMedia
})

async function cleanup() {
  await act(async () => root?.unmount())
  host?.remove()
  root = host = null
}

afterEach(async () => {
  await cleanup()
  setWorkoutSession(webWorkoutSession)
})

async function renderAt(path: string) {
  await cleanup()
  const { hook } = memoryLocation({ path })
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  await act(async () => {
    root!.render(
      <Router hook={hook}>
        <AppShell>
          <p>page</p>
        </AppShell>
      </Router>,
    )
  })
  // The lazy chunk resolves on a later tick.
  await act(async () => new Promise((r) => setTimeout(r, 0)))
}

const mounted = () => document.querySelector('[data-testid="native-sync"]') != null

describe('AppShell native session sync', () => {
  it('isFocusRoute: /focus and its sub-routes only', () => {
    expect(isFocusRoute('/focus')).toBe(true)
    expect(isFocusRoute('/focus/details')).toBe(true)
    expect(isFocusRoute('/focused')).toBe(false)
    expect(isFocusRoute('/workout')).toBe(false)
  })

  it('Android: mounted on the full log and the tabs, not in focus mode', async () => {
    setWorkoutSession({ ...webWorkoutSession, available: true })
    await renderAt('/workout')
    await vi.waitFor(() => expect(mounted()).toBe(true))
    await renderAt('/history')
    await vi.waitFor(() => expect(mounted()).toBe(true))
    await renderAt('/focus/details')
    expect(mounted()).toBe(false)
  })

  it('web: never mounted', async () => {
    await renderAt('/workout')
    expect(mounted()).toBe(false)
  })
})
