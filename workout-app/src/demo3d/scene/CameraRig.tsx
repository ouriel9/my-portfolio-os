/**
 * Orbit controls (rotate with damping, pinch/scroll zoom within limits, no pan)
 * plus animated transitions between camera presets and auto-fit framing.
 *
 * Interaction contract:
 *   - `onOrbitStart` fires when the user starts dragging / pinching;
 *   - `onViewChange` reports the camera (azimuth/elevation/distance) at most
 *     once per rendered frame while it moves (`user` tells drags from preset
 *     animations);
 *   - `resetKey`: any change re-frames to the requested view, even when the
 *     view itself is unchanged (e.g. tapping the same preset after orbiting);
 *   - `active=false` stops every invalidation, including damping.
 * The damping tail is cut once the motion becomes imperceptible, so a paused
 * viewer stops rendering ~0.3 s after the finger lifts instead of seconds.
 */
import { useEffect, useMemo, useRef } from 'react'
import * as THREE from 'three'
import { useFrame, useThree } from '@react-three/fiber'
import { OrbitControls } from '@react-three/drei'
import type { OrbitControls as OrbitControlsImpl } from 'three-stdlib'
import { DEG, type V3 } from '../rig/math'
import type { Bounds } from '../props/types'
import { boundsCenter, fitDistance, viewDir, type ViewAngles } from './fit'

export interface ViewChange extends ViewAngles {
  /** Camera distance to the orbit target, metres. */
  distance: number
  /** True when the change comes from the user (drag, pinch, damping after a drag). */
  user: boolean
}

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
  /** Changing this re-frames to `view` (reset after the user orbited away). */
  resetKey?: unknown
  /** false = render nothing: no invalidation, controls disabled. */
  active?: boolean
  onOrbitStart?: () => void
  onOrbitEnd?: () => void
  onViewChange?: (v: ViewChange) => void
  onTarget?: (t: V3) => void
}

interface Goal {
  target: THREE.Vector3
  az: number
  el: number
  dist: number
}

const wrapDeg = (a: number) => ((((a + 180) % 360) + 360) % 360) - 180

function readView(cam: THREE.Camera, target: THREE.Vector3) {
  const rel = cam.position.clone().sub(target)
  const r = rel.length() || 1
  return {
    azimuthDeg: Math.atan2(rel.x, rel.z) / DEG,
    elevationDeg: Math.asin(Math.max(-1, Math.min(1, rel.y / r))) / DEG,
    distance: r,
  }
}

export function CameraRig({
  bounds,
  view,
  target,
  distance,
  distanceScale = 1,
  instant,
  interactive = true,
  frameKey,
  resetKey,
  active = true,
  onOrbitStart,
  onOrbitEnd,
  onViewChange,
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
  const interaction = useRef({ dragging: false, user: false, tail: false, tailStart: 0, still: 0, last: new THREE.Vector3(), viewQueued: false })
  const cbs = useRef({ onOrbitStart, onOrbitEnd, onViewChange })
  cbs.current = { onOrbitStart, onOrbitEnd, onViewChange }
  const activeRef = useRef(active)
  activeRef.current = active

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
      const v = readView(cam, controls.current?.target ?? t)
      az = v.azimuthDeg
      el = v.elevationDeg
    }
    const dir = viewDir(az, el)
    const fit = distance ?? fitDistance(bounds, dir, cam.fov, aspect, 1.0)
    fitRef.current = fit
    const dist = fit * distanceScale
    goal.current = { target: t, az, el, dist }
    interaction.current.user = false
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
    if (activeRef.current) invalidate()
  }, [frameKey, resetKey, view?.azimuthDeg, view?.elevationDeg, bounds, center[0], center[1], center[2], distance, distanceScale, aspect, instant])

  // user interaction events
  useEffect(() => {
    const c = controls.current
    if (!c) return
    const st = interaction.current
    const start = () => {
      animating.current = false
      st.dragging = true
      st.user = true
      st.still = 0
      c.enableDamping = true
      cbs.current.onOrbitStart?.()
    }
    const end = () => {
      st.dragging = false
      st.tail = true
      st.tailStart = performance.now()
      st.still = 0
      cbs.current.onOrbitEnd?.()
    }
    const change = () => {
      if (!cbs.current.onViewChange || st.viewQueued) return
      st.viewQueued = true
      // coalesce to one report per frame, after the frame's camera update
      requestAnimationFrame(() => {
        st.viewQueued = false
        const v = readView(camera, c.target)
        cbs.current.onViewChange?.({ ...v, user: st.user })
      })
    }
    c.addEventListener('start', start)
    c.addEventListener('end', end)
    c.addEventListener('change', change)
    return () => {
      c.removeEventListener('start', start)
      c.removeEventListener('end', end)
      c.removeEventListener('change', change)
    }
  }, [camera])

  // resume once re-activated (a pending preset animation or damping continues)
  useEffect(() => {
    if (active) invalidate()
  }, [active, invalidate])

  useFrame((_, dt) => {
    const c = controls.current
    if (!c || !active) return
    const st = interaction.current

    // cut the damping tail once the motion is imperceptible (runs after drei's update at −1)
    if (st.tail && !st.dragging && !animating.current) {
      // three-stdlib damping is per-frame, so on slow GPUs the tail can last many
      // seconds: stop when the per-frame motion is imperceptible, or after 0.7 s
      // once it is merely small (the residual applied at once is < ~2°).
      const moved = st.last.distanceTo(camera.position) / Math.max(0.1, fitRef.current)
      if (moved < 1.2e-3) st.still++
      else st.still = 0
      const old = performance.now() - st.tailStart > 700
      if (st.still >= 2 || (old && moved < 5e-3)) {
        c.enableDamping = false
        c.update() // applies and clears the residual delta
        c.enableDamping = true
        st.tail = false
        st.still = 0
      }
    }
    st.last.copy(camera.position)

    const g = goal.current
    if (!animating.current || !g) return
    const k = 1 - Math.exp(-Math.min(dt, 0.05) * 5.5)
    const cur = readView(camera, c.target)
    let az = cur.azimuthDeg
    let el = cur.elevationDeg
    const r = cur.distance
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
      enabled={interactive && active}
      enablePan={false}
      enableDamping
      dampingFactor={0.14}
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
