/**
 * Keeps the on-demand render loop alive until the scene is visually settled:
 * the generated environment map is in place and has been used for a few
 * frames (PMREM generation happens lazily on the first frames that use it),
 * shaders have compiled and highlight fades are done. Then fires `onSettled`.
 * Without this, a frozen pose (t fixed / paused) could stop after ~4 frames
 * with the environment lighting not yet applied → a darker figure.
 */
import { useEffect, useRef } from 'react'
import { useFrame, useThree } from '@react-three/fiber'

export interface SettleProps {
  active: boolean
  /** Frames to render after the environment map is set. */
  frames?: number
  /** Changing this re-arms the settle loop (e.g. a new clip). */
  settleKey?: unknown
  onSettled?: () => void
}

export function Settle({ active, frames = 8, settleKey, onSettled }: SettleProps) {
  const scene = useThree((s) => s.scene)
  const invalidate = useThree((s) => s.invalidate)
  const st = useRef({ envFrames: 0, total: 0, done: false, fired: false })
  const cb = useRef(onSettled)
  cb.current = onSettled

  useEffect(() => {
    st.current.envFrames = 0
    st.current.total = 0
    st.current.done = false
    if (active) invalidate()
  }, [settleKey, active, invalidate])

  useFrame(() => {
    const s = st.current
    if (s.done || !active) return
    s.total++
    if (scene.environment) s.envFrames++
    // safety valve: never keep the loop alive for more than ~2 s of frames
    if (s.envFrames >= frames || s.total > 120) {
      s.done = true
      if (!s.fired) {
        s.fired = true
        // after this frame has been presented
        requestAnimationFrame(() => cb.current?.())
      }
      return
    }
    invalidate()
  })
  return null
}
