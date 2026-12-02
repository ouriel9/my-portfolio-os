/**
 * Orbit controls (rotate with damping, pinch/scroll zoom within limits, no pan)
 * plus animated transitions between camera presets and auto-fit framing.
 */
import { useEffect, useMemo, useRef } from 'react'
import * as THREE from 'three'
import { useFrame, useThree } from '@react-three/fiber'
import { OrbitControls } from '@react-three/drei'
import type { OrbitControls as OrbitControlsImpl } from 'three-stdlib'
import { DEG, type V3 } from '../rig/math'
import type { Bounds } from '../props/types'
import { boundsCenter, fitDistance, viewDir, type ViewAngles } from './fit'

export interface CameraRigProps {
  bounds: Bounds
  /** Desired view; null = leave the camera where the user put it ('free'). */
  view: ViewAngles | null
  /** Explicit target / distance (clip overrides). */
  target?: V3
  distance?: number
  /** Multiply the fitted distance. */
  distanceScale?: number
  /** Snap instead of animating. */
  instant?: boolean
  interactive?: boolean
  /** Changing this re-frames even if `view` is unchanged (e.g. a new clip). */
  frameKey: string
  onTarget?: (t: V3) => void
}

interface Goal {
  target: THREE.Vector3
  az: number
  el: number
  dist: number
}

const wrapDeg = (a: number) => ((((a + 180) % 360) + 360) % 360) - 180

export function CameraRig({
  bounds,
  view,
  target,
  distance,
  distanceScale = 1,
  instant,
  interactive = true,
  frameKey,
  onTarget,
}: CameraRigProps) {
  const controls = useRef<OrbitControlsImpl>(null)
  const camera = useThree((s) => s.camera) as THREE.PerspectiveCamera
  const size = useThree((s) => s.size)
  const invalidate = useThree((s) => s.invalidate)
  const goal = useRef<Goal | null>(null)
  const animating = useRef(false)
  const initialised = useRef(false)
  const fitRef = useRef(4)

  const center = useMemo(() => target ?? boundsCenter(bounds), [bounds, target])
  const aspect = size.width / Math.max(1, size.height)

  // fitted distance for the requested view (or the current one in free mode)
  useEffect(() => {
    const cam = camera
    const t = new THREE.Vector3(center[0], center[1], center[2])
    let az: number
    let el: number
    if (view) {
      az = view.azimuthDeg
      el = view.elevationDeg
    } else {
      const rel = cam.position.clone().sub(controls.current?.target ?? t)
      const r = rel.length() || 1
      az = Math.atan2(rel.x, rel.z) / DEG
      el = Math.asin(Math.max(-1, Math.min(1, rel.y / r))) / DEG
    }
    const dir = viewDir(az, el)
    const fit = distance ?? fitDistance(bounds, dir, cam.fov, aspect, 1.08)
    fitRef.current = fit
    const dist = fit * distanceScale
    goal.current = { target: t, az, el, dist }
    if (instant || !initialised.current) {
      applySpherical(cam, t, az, el, dist)
      if (controls.current) {
        controls.current.target.copy(t)
        controls.current.update()
      }
      initialised.current = true
      animating.current = false
    } else {
      animating.current = true
    }
    if (controls.current) {
      controls.current.minDistance = fit * 0.5
      controls.current.maxDistance = fit * 1.9
    }
    onTarget?.(center)
    invalidate()
  }, [frameKey, view?.azimuthDeg, view?.elevationDeg, bounds, center[0], center[1], center[2], distance, distanceScale, aspect, instant]) // eslint-disable-line react-hooks/exhaustive-deps

  // cancel preset animation when the user grabs the camera
  useEffect(() => {
    const c = controls.current
    if (!c) return
    const stop = () => {
      animating.current = false
    }
    c.addEventListener('start', stop)
    return () => c.removeEventListener('start', stop)
  }, [])

  useFrame((_, dt) => {
    const c = controls.current
    const g = goal.current
    if (!animating.current || !g || !c) return
    const k = 1 - Math.exp(-Math.min(dt, 0.05) * 5.5)
    const rel = camera.position.clone().sub(c.target)
    const r = rel.length() || 1
    let az = Math.atan2(rel.x, rel.z) / DEG
    let el = Math.asin(Math.max(-1, Math.min(1, rel.y / r))) / DEG
    const daz = wrapDeg(g.az - az)
    az += daz * k
    el += (g.el - el) * k
    const dist = r + (g.dist - r) * k
    c.target.lerp(g.target, k)
    applySpherical(camera, c.target, az, el, dist)
    c.update()
    if (Math.abs(daz) < 0.05 && Math.abs(g.el - el) < 0.05 && Math.abs(g.dist - dist) < 0.002 && c.target.distanceTo(g.target) < 0.001) {
      animating.current = false
    }
    invalidate()
  })

  return (
    <OrbitControls
      ref={controls}
      makeDefault
      enabled={interactive}
      enablePan={false}
      enableDamping
      dampingFactor={0.09}
      rotateSpeed={0.75}
      zoomSpeed={0.7}
      minPolarAngle={0.12}
      maxPolarAngle={Math.PI * 0.52}
    />
  )
}

function applySpherical(cam: THREE.Camera, t: THREE.Vector3, az: number, el: number, dist: number) {
  const d = viewDir(az, el)
  cam.position.set(t.x + d[0] * dist, t.y + d[1] * dist, t.z + d[2] * dist)
  cam.lookAt(t)
}
