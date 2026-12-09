/**
 * Taps on the figure (V3-SPEC §8.1): a pointer that goes down and up within 8 px and 500 ms is a tap,
 * anything else belongs to the orbit controls. One raycast per tap, never on pointer moves.
 */
import { type RefObject, useEffect, useRef } from 'react'
import * as THREE from 'three'
import { useThree } from '@react-three/fiber'
import type { MannequinView } from '../rig/mannequin-view'
import type { AnatomyHit } from '../anatomy/hit'

export const TAP_MAX_PX = 8
export const TAP_MAX_MS = 500

export function useFigureTap(view: RefObject<MannequinView | null>, onTap: ((hit: AnatomyHit | null) => void) | undefined) {
  const gl = useThree((s) => s.gl)
  const camera = useThree((s) => s.camera)
  const cb = useRef(onTap)
  cb.current = onTap
  const cam = useRef(camera)
  cam.current = camera
  const enabled = !!onTap
  useEffect(() => {
    if (!enabled) return
    const el = gl.domElement
    const ray = new THREE.Raycaster()
    let down: { id: number; x: number; y: number; t: number; multi: boolean } | null = null
    let pointers = 0
    const onDown = (e: PointerEvent) => {
      pointers++
      if (pointers > 1) {
        if (down) down.multi = true
        return
      }
      down = { id: e.pointerId, x: e.clientX, y: e.clientY, t: performance.now(), multi: false }
    }
    const onUp = (e: PointerEvent) => {
      pointers = Math.max(0, pointers - 1)
      const d = down
      if (!d || d.id !== e.pointerId) return
      down = null
      if (d.multi || performance.now() - d.t > TAP_MAX_MS || Math.hypot(e.clientX - d.x, e.clientY - d.y) > TAP_MAX_PX) return
      const v = view.current
      if (!v || !cb.current) return
      const r = el.getBoundingClientRect()
      const ndc = new THREE.Vector2(((e.clientX - r.left) / r.width) * 2 - 1, -((e.clientY - r.top) / r.height) * 2 + 1)
      ray.setFromCamera(ndc, cam.current)
      cb.current(v.pick(ray))
    }
    const onCancel = () => {
      pointers = Math.max(0, pointers - 1)
      down = null
    }
    el.addEventListener('pointerdown', onDown)
    el.addEventListener('pointerup', onUp)
    el.addEventListener('pointercancel', onCancel)
    return () => {
      el.removeEventListener('pointerdown', onDown)
      el.removeEventListener('pointerup', onUp)
      el.removeEventListener('pointercancel', onCancel)
    }
  }, [gl, view, enabled])
}
