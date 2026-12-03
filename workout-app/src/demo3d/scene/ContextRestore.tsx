/**
 * Recovery from a lost WebGL context (Android WebView sent to the background,
 * GPU memory pressure). three.js rebuilds its GL state when the context comes
 * back, but every render target returns empty — the captured environment map
 * and the cached contact shadow — and an on-demand loop that is paused never
 * draws again, so the viewer stayed blank, or dark and shadowless, until it
 * was remounted. On restore this calls `onRestored` (the host remounts what
 * renders into targets) and requests a frame.
 */
import { useEffect, useRef } from 'react'
import { useThree } from '@react-three/fiber'

/** Listens for context loss / restore on a canvas. Returns the cleanup. */
export function watchContextRestore(canvas: HTMLCanvasElement, onRestored: () => void): () => void {
  // preventDefault on loss is what allows the browser to restore the context
  const lost = (e: Event) => e.preventDefault()
  const restored = () => onRestored()
  canvas.addEventListener('webglcontextlost', lost)
  canvas.addEventListener('webglcontextrestored', restored)
  return () => {
    canvas.removeEventListener('webglcontextlost', lost)
    canvas.removeEventListener('webglcontextrestored', restored)
  }
}

export function ContextRestore({ onRestored }: { onRestored: () => void }) {
  const gl = useThree((s) => s.gl)
  const invalidate = useThree((s) => s.invalidate)
  const cb = useRef(onRestored)
  cb.current = onRestored
  useEffect(
    () =>
      watchContextRestore(gl.domElement, () => {
        cb.current()
        invalidate()
      }),
    [gl, invalidate],
  )
  return null
}
