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

/** How long a lost context may stay lost while the page is visible before the viewer gives up. */
export const RESTORE_GRACE_MS = 5000

/**
 * Listens for context loss / restore on a canvas. Returns the cleanup. With `onGaveUp`, a context
 * still lost after `graceMs` of the page being visible is reported (some GPUs never restore it, and
 * the viewer would stay blank): the time only runs while the page is visible, since a WebView in
 * the background restores its context when it comes back.
 */
export function watchContextRestore(
  canvas: HTMLCanvasElement,
  onRestored: () => void,
  onGaveUp?: () => void,
  graceMs = RESTORE_GRACE_MS,
): () => void {
  let waiting = false
  let timer: ReturnType<typeof setTimeout> | undefined
  const stopTimer = () => {
    if (timer !== undefined) clearTimeout(timer)
    timer = undefined
  }
  const onVisibility = () => {
    if (document.visibilityState !== 'visible') return stopTimer()
    if (timer === undefined) timer = setTimeout(giveUp, graceMs)
  }
  const stopWaiting = () => {
    waiting = false
    stopTimer()
    document.removeEventListener('visibilitychange', onVisibility)
  }
  const giveUp = () => {
    stopWaiting()
    onGaveUp?.()
  }
  // preventDefault on loss is what allows the browser to restore the context
  const lost = (e: Event) => {
    e.preventDefault()
    if (!onGaveUp || waiting) return
    waiting = true
    document.addEventListener('visibilitychange', onVisibility)
    onVisibility()
  }
  const restored = () => {
    stopWaiting()
    onRestored()
  }
  canvas.addEventListener('webglcontextlost', lost)
  canvas.addEventListener('webglcontextrestored', restored)
  return () => {
    stopWaiting()
    canvas.removeEventListener('webglcontextlost', lost)
    canvas.removeEventListener('webglcontextrestored', restored)
  }
}

export function ContextRestore({ onRestored, onGaveUp }: { onRestored: () => void; onGaveUp?: () => void }) {
  const gl = useThree((s) => s.gl)
  const invalidate = useThree((s) => s.invalidate)
  const cb = useRef(onRestored)
  cb.current = onRestored
  const gaveUp = useRef(onGaveUp)
  gaveUp.current = onGaveUp
  useEffect(
    () =>
      watchContextRestore(
        gl.domElement,
        () => {
          cb.current()
          invalidate()
        },
        () => gaveUp.current?.(),
      ),
    [gl, invalidate],
  )
  return null
}
