// @vitest-environment node
/** The stills' pure projection must agree with three.js (the overlays sit on the rendered image). */
import * as THREE from 'three'
import { describe, expect, it } from 'vitest'
import { POSE_VIEWS } from '@/core/types'
import { getClip } from '../clips/registry'
import { clipBounds } from '../clips/evaluate'
import { boundsCenter, fitDistance, presetAngles, viewDir } from '../scene/fit'
import type { V3 } from '../rig/math'
import { STILL_FAR, STILL_FOV, STILL_MARGIN, STILL_NEAR, focal, metresFor, project, stillCamera } from './camera'

function threeCamera(eye: V3, target: V3) {
  const cam = new THREE.PerspectiveCamera(STILL_FOV, 1, STILL_NEAR, STILL_FAR)
  cam.position.set(...eye)
  cam.up.set(0, 1, 0)
  cam.lookAt(...target)
  cam.updateProjectionMatrix()
  cam.updateMatrixWorld()
  return cam
}

const POINTS: V3[] = [
  [0, 1, 0],
  [0.4, 1.6, -0.2],
  [-0.7, 0.1, 0.5],
  [0.2, 2.1, 0.9],
  [-0.05, 0.9, -0.6],
]

describe('still camera', () => {
  for (const id of ['cable-reverse-fly', 'seated-dumbbell-curl', 'barbell-bench-press', 'push-up']) {
    const clip = getClip(id)!
    const bounds = clipBounds(clip, 8, false)
    for (const view of POSE_VIEWS) {
      it(`${id} · ${view}: project() matches THREE's projection`, () => {
        const c = stillCamera(clip.camera, bounds, view)
        const cam = threeCamera(c.eye, c.target)
        for (const p of POINTS) {
          const v = new THREE.Vector3(...p).project(cam)
          const q = project(c, p)
          expect(q.x).toBeCloseTo((v.x + 1) / 2, 6)
          expect(q.y).toBeCloseTo((1 - v.y) / 2, 6)
          // depth = distance in front of the eye along the view axis
          const viewZ = new THREE.Vector3(...p).applyMatrix4(cam.matrixWorldInverse).z
          expect(q.depth).toBeCloseTo(-viewZ, 6)
        }
      })
    }
  }

  it("frames like the viewer's presets: preset angles, bounds centre, fitted distance (zoom ≤ 1 only)", () => {
    const clip = getClip('cable-reverse-fly')!
    const bounds = clipBounds(clip, 8, false)
    for (const zoom of [undefined, 1.05, 0.9]) {
      for (const view of POSE_VIEWS) {
        const c = stillCamera({ ...clip.camera, zoom }, bounds, view)
        const a = presetAngles(view, clip.camera)!
        expect([c.azimuthDeg, c.elevationDeg]).toEqual([a.azimuthDeg, a.elevationDeg])
        const target = boundsCenter(bounds)
        expect(c.target).toEqual(target)
        const dir = viewDir(a.azimuthDeg, a.elevationDeg)
        const dist = fitDistance(bounds, dir, STILL_FOV, 1, STILL_MARGIN) / Math.min(zoom ?? 1, 1)
        const eye = c.eye
        expect(Math.hypot(eye[0] - target[0], eye[1] - target[1], eye[2] - target[2])).toBeCloseTo(dist, 6)
      }
    }
  })

  it("'three-quarter' is the clip's hero camera; front / side / back turn with the figure", () => {
    const clip = getClip('seated-dumbbell-curl')!
    const bounds = clipBounds(clip, 8, false)
    expect(stillCamera(clip.camera, bounds, 'three-quarter').azimuthDeg).toBe(clip.camera.azimuthDeg)
    expect(stillCamera(clip.camera, bounds, 'front').azimuthDeg).toBe((clip.camera.facingDeg ?? 0) % 360)
  })

  it('every corner of the figure bounds is inside the square image', () => {
    const clip = getClip('cable-reverse-fly')!
    const bounds = clipBounds(clip, 8, false)
    for (const view of POSE_VIEWS) {
      const c = stillCamera(clip.camera, bounds, view)
      for (let i = 0; i < 8; i++) {
        const q = project(c, [i & 1 ? bounds.max[0] : bounds.min[0], i & 2 ? bounds.max[1] : bounds.min[1], i & 4 ? bounds.max[2] : bounds.min[2]])
        expect(q.x).toBeGreaterThanOrEqual(-1e-6)
        expect(q.x).toBeLessThanOrEqual(1 + 1e-6)
        expect(q.y).toBeGreaterThanOrEqual(-1e-6)
        expect(q.y).toBeLessThanOrEqual(1 + 1e-6)
      }
    }
  })

  it('metresFor inverts the focal length', () => {
    const clip = getClip('push-up')!
    const c = stillCamera(clip.camera, clipBounds(clip, 8, false), 'side')
    const depth = 3.2
    const m = metresFor(c, 0.1, depth)
    expect((m * focal(c)) / depth).toBeCloseTo(0.1, 9)
  })
})
