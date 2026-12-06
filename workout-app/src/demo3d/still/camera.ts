/**
 * The camera of a pose still, and the projection the SVG overlays share with the renderer
 * (pure: no three.js, so the maths is unit-tested in node against THREE's own projection).
 *
 * Framing follows the 3D viewer (scene/fit.ts, DemoCanvas + CameraRig): the view angles of the
 * preset ('three-quarter' = the clip's hero camera), aimed at the centre of the bounds the caller
 * passes, at the distance that fits them (`fitDistance`), divided by `clip.camera.zoom`. A still
 * is small and about the body, so the engine passes the FIGURE's bounds over the whole loop (the
 * same scale at every phase of a clip; equipment near the body stays in frame) and a zoom above
 * 1 (tuned to crop the viewer's wider frame) is not applied. The image is square.
 */
import type { PoseView } from '@/core/types'
import type { ClipCamera } from '../clips/types'
import type { Bounds } from '../props/types'
import { DEG, type V3, add, cross, dot, normalize, scale, sub } from '../rig/math'
import { boundsCenter, fitDistance, presetAngles, viewDir } from '../scene/fit'

/** Vertical field of view of the viewer and the stills, degrees. */
export const STILL_FOV = 30
export const STILL_NEAR = 0.05
export const STILL_FAR = 60
/** Room around the fitted bounds, so rings and arrows at the extremities stay inside. */
export const STILL_MARGIN = 1.08

export interface StillCamera {
  eye: V3
  target: V3
  azimuthDeg: number
  elevationDeg: number
  fovDeg: number
  aspect: number
  /** Camera basis (as THREE's lookAt with up = +Y): right, up, and back (target → eye). */
  right: V3
  up: V3
  back: V3
}

/** A projected point: x, y in [0, 1] across the image (y down), depth in metres in front of the eye. */
export interface Projected {
  x: number
  y: number
  depth: number
}

export function stillCamera(cam: ClipCamera, bounds: Bounds, view: PoseView, aspect = 1, margin = STILL_MARGIN): StillCamera {
  const angles = presetAngles(view, cam) ?? { azimuthDeg: cam.azimuthDeg, elevationDeg: cam.elevationDeg }
  const target = boundsCenter(bounds)
  const back = viewDir(angles.azimuthDeg, angles.elevationDeg)
  const dist = fitDistance(bounds, back, STILL_FOV, aspect, margin) / Math.min(cam.zoom ?? 1, 1)
  const eye = add(target, scale(back, dist))
  // THREE.Matrix4.lookAt: x = up × z (z = eye − target), y = z × x
  let right = cross([0, 1, 0], back)
  if (Math.hypot(right[0], right[1], right[2]) < 1e-6) right = [1, 0, 0]
  right = normalize(right)
  const up = cross(back, right)
  return { eye, target, azimuthDeg: angles.azimuthDeg, elevationDeg: angles.elevationDeg, fovDeg: STILL_FOV, aspect, right, up, back }
}

/** Focal length in image heights: a length L at depth d spans L · focal / d of the image height. */
export const focal = (c: StillCamera) => 1 / (2 * Math.tan((c.fovDeg * DEG) / 2))

export function project(c: StillCamera, p: V3): Projected {
  const rel = sub(p, c.eye)
  const depth = -dot(rel, c.back)
  const f = focal(c)
  const d = Math.max(depth, 1e-6)
  return { x: 0.5 + (dot(rel, c.right) * f) / (d * c.aspect), y: 0.5 - (dot(rel, c.up) * f) / d, depth }
}

/** Metres at `depth` that span a fraction `k` of the image height. */
export const metresFor = (c: StillCamera, k: number, depth: number) => (k * depth) / focal(c)
