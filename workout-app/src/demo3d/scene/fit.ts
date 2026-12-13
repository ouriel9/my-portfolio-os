/**
 * Camera framing math (pure).
 */
import { DEG, type V3, add, scale } from '../rig/math'
import type { Bounds } from '../props/types'

export type CameraPreset = 'front' | 'side' | 'back' | 'top' | 'three-quarter' | 'free'

export interface ViewAngles {
  azimuthDeg: number
  elevationDeg: number
}

/** Unit vector from the target toward the camera. az 0 = +Z (front), 90 = +X (figure's left). */
export function viewDir(az: number, el: number): V3 {
  const a = az * DEG
  const e = el * DEG
  return [Math.sin(a) * Math.cos(e), Math.sin(e), Math.cos(a) * Math.cos(e)]
}

/** A clip's camera as far as the presets are concerned (see `ClipCamera`). */
export interface PresetCamera extends ViewAngles {
  /** World azimuth of the figure's front (default 0 = +Z). */
  facingDeg?: number
  /** The figure's side the 'side' preset shows (default 'left'). */
  sideView?: 'left' | 'right'
}

const wrap360 = (a: number) => ((a % 360) + 360) % 360

/**
 * View angles for a preset. front / side / back are relative to the figure
 * (its face, its left — or right with `sideView` — and its back), so they show
 * what their labels say even when a clip's set-up does not face +Z; top looks
 * down from the hero azimuth; three-quarter is the hero view.
 */
export function presetAngles(preset: CameraPreset, hero: PresetCamera): ViewAngles | null {
  const facing = hero.facingDeg ?? 0
  switch (preset) {
    case 'front':
      return { azimuthDeg: wrap360(facing), elevationDeg: 8 }
    case 'side':
      return { azimuthDeg: wrap360(facing + (hero.sideView === 'right' ? -90 : 90)), elevationDeg: 8 }
    case 'back':
      return { azimuthDeg: wrap360(facing + 180), elevationDeg: 10 }
    case 'top':
      return { azimuthDeg: hero.azimuthDeg, elevationDeg: 72 }
    case 'three-quarter':
      return { azimuthDeg: hero.azimuthDeg, elevationDeg: hero.elevationDeg }
    case 'free':
      return null
  }
}

export const boundsCenter = (b: Bounds): V3 => scale(add(b.min, b.max), 0.5)

/**
 * Distance at which the box fits the frustum when viewed from `dir` toward its
 * centre (vertical FOV `fovDeg`, aspect w/h), with a relative margin.
 */
export function fitDistance(b: Bounds, dir: V3, fovDeg: number, aspect: number, margin = 1.1): number {
  const c = boundsCenter(b)
  const up: V3 = Math.abs(dir[1]) > 0.98 ? [0, 0, -1] : [0, 1, 0]
  // camera basis
  const back = dir
  const rx = up[1] * back[2] - up[2] * back[1]
  const ry = up[2] * back[0] - up[0] * back[2]
  const rz = up[0] * back[1] - up[1] * back[0]
  const rl = Math.hypot(rx, ry, rz) || 1
  const right: V3 = [rx / rl, ry / rl, rz / rl]
  const camUp: V3 = [
    back[1] * right[2] - back[2] * right[1],
    back[2] * right[0] - back[0] * right[2],
    back[0] * right[1] - back[1] * right[0],
  ]
  const tv = Math.tan((fovDeg * DEG) / 2)
  const th = tv * aspect
  let d = 0
  for (let i = 0; i < 8; i++) {
    const q: V3 = [i & 1 ? b.max[0] : b.min[0], i & 2 ? b.max[1] : b.min[1], i & 4 ? b.max[2] : b.min[2]]
    const rel: V3 = [q[0] - c[0], q[1] - c[1], q[2] - c[2]]
    const x = rel[0] * right[0] + rel[1] * right[1] + rel[2] * right[2]
    const y = rel[0] * camUp[0] + rel[1] * camUp[1] + rel[2] * camUp[2]
    const z = rel[0] * back[0] + rel[1] * back[1] + rel[2] * back[2]
    d = Math.max(d, z + Math.abs(x) / th, z + Math.abs(y) / tv)
  }
  return d * margin
}
