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
})
