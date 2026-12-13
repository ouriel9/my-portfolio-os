// @vitest-environment jsdom
import { describe, expect, it, vi } from 'vitest'
import { watchContextRestore } from './ContextRestore'

describe('watchContextRestore', () => {
  it('lets the browser restore a lost context and reports the restore', () => {
    const canvas = document.createElement('canvas')
    const onRestored = vi.fn()
    const stop = watchContextRestore(canvas, onRestored)

    const lost = new Event('webglcontextlost', { cancelable: true })
    canvas.dispatchEvent(lost)
    expect(lost.defaultPrevented).toBe(true)
    expect(onRestored).not.toHaveBeenCalled()

    canvas.dispatchEvent(new Event('webglcontextrestored'))
    expect(onRestored).toHaveBeenCalledTimes(1)

    stop()
    canvas.dispatchEvent(new Event('webglcontextrestored'))
    expect(onRestored).toHaveBeenCalledTimes(1)
  })

  it('gives up on a context still lost after the grace period, counting only visible time', () => {
    vi.useFakeTimers()
    let visibility: DocumentVisibilityState = 'hidden'
    const spy = vi.spyOn(document, 'visibilityState', 'get').mockImplementation(() => visibility)
    try {
      const canvas = document.createElement('canvas')
      const onRestored = vi.fn()
      const onGaveUp = vi.fn()
      const stop = watchContextRestore(canvas, onRestored, onGaveUp, 1000)
      canvas.dispatchEvent(new Event('webglcontextlost', { cancelable: true }))
      // In the background the clock does not run.
      vi.advanceTimersByTime(5000)
      expect(onGaveUp).not.toHaveBeenCalled()
      visibility = 'visible'
      document.dispatchEvent(new Event('visibilitychange'))
      vi.advanceTimersByTime(600)
      visibility = 'hidden'
      document.dispatchEvent(new Event('visibilitychange'))
      vi.advanceTimersByTime(5000)
      expect(onGaveUp).not.toHaveBeenCalled()
      visibility = 'visible'
      document.dispatchEvent(new Event('visibilitychange'))
      vi.advanceTimersByTime(1000)
      expect(onGaveUp).toHaveBeenCalledTimes(1)
      expect(onRestored).not.toHaveBeenCalled()

      // A restore in time cancels it.
      canvas.dispatchEvent(new Event('webglcontextlost', { cancelable: true }))
      vi.advanceTimersByTime(900)
      canvas.dispatchEvent(new Event('webglcontextrestored'))
      vi.advanceTimersByTime(5000)
      expect(onGaveUp).toHaveBeenCalledTimes(1)
      expect(onRestored).toHaveBeenCalledTimes(1)

      // The cleanup cancels a pending give-up.
      canvas.dispatchEvent(new Event('webglcontextlost', { cancelable: true }))
      stop()
      vi.advanceTimersByTime(5000)
      expect(onGaveUp).toHaveBeenCalledTimes(1)
    } finally {
      spy.mockRestore()
      vi.useRealTimers()
    }
  })
})
