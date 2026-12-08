// @vitest-environment node
/**
 * Occluder fading is decided per camera view over the whole loop: with the
 * camera still, equipment never fades out and back in during a rep.
 */
import { describe, expect, it } from 'vitest'
import * as THREE from 'three'
import { getClip } from '../clips/registry'
import { clipBounds, evaluateClip } from '../clips/evaluate'
import type { AnyClip } from '../clips/types'
import type { PropModel } from '../props/types'
import { boundsCenter, fitDistance, presetAngles, viewDir, type CameraPreset } from './fit'
import { type LiveProp, ViewOcclusion, blocksView, collectOccluders, loopOcclusion, occlusionAims } from './occlusion'

function scene(id: string) {
  const clip = getClip(id)!
  const props: LiveProp[] = Object.entries(clip.props).map(([key, m]) => {
    const model = m as PropModel<unknown>
    return { key, model, view: model.build() }
  })
  return { clip, props, occluders: collectOccluders(props) }
}

/** Camera position for a preset, framed as CameraRig does (4:3 viewer). */
function eyeFor(clip: AnyClip, preset: CameraPreset): THREE.Vector3 {
  const bounds = clipBounds(clip, 12, clip.camera.fit !== 'figure')
  const c = clip.camera.target ?? boundsCenter(bounds)
  const v = presetAngles(preset, clip.camera)!
  const d = viewDir(v.azimuthDeg, v.elevationDeg)
  const dist = (clip.camera.distance ?? fitDistance(bounds, d, 30, 4 / 3, 1)) / (clip.camera.zoom ?? 1)
  return new THREE.Vector3(c[0] + d[0] * dist, c[1] + d[1] * dist, c[2] + d[2] * dist)
}

/** The frame on screen at t: evaluated, with the props in its state (as ClipScene does). */
function show(s: ReturnType<typeof scene>, t: number) {
  const e = evaluateClip(s.clip, t)
  for (const p of s.props) p.view.update(e.propStates[p.key])
  return e
}

describe('occluder fading', () => {
  // ray tests against a ~40k-triangle rack: slow under a loaded full run
  it('barbell-back-squat, side view: the rack holds one state for the whole rep', { timeout: 20_000 }, () => {
    const s = scene('barbell-back-squat')
    const rack = s.occluders.findIndex((o) => o.object.name === 'squat-rack')
    expect(rack).toBeGreaterThanOrEqual(0)
    const eye = eyeFor(s.clip, 'side')

    // the scenario: judged pose by pose, the rack blocks only part of the rep
    const perPose = Array.from({ length: 16 }, (_, i) => blocksView(s.occluders[rack], eye, occlusionAims(show(s, i / 16).solved.joints)))
    expect(new Set(perPose).size).toBe(2)

    // one loop sample per frame (the slowest case: a big rack on a slow device)
    const view = new ViewOcclusion(s.clip, s.props, s.occluders, { budgetMs: 0 })
    const seen: boolean[] = []
    for (let f = 0; f < 240; f++) {
      const r = view.update(eye, show(s, (f / 60) % 1)) // four 1-s loops at 60 fps
      seen.push(r.blocked[rack])
      expect(r.settling).toBe(f < 15)
    }
    // clear at first (that pose is clear), faded once a blocked sample comes in, and never back
    const changes = seen.filter((b, i) => i > 0 && b !== seen[i - 1]).length
    expect(changes).toBeLessThanOrEqual(1)
    expect(seen.at(-1)).toBe(true)
  })

  // ray tests against a ~40k-triangle rack: slow under a loaded full run
  it('the decision does not depend on where in the rep the camera stopped', { timeout: 20_000 }, () => {
    const s = scene('barbell-back-squat')
    const eye = eyeFor(s.clip, 'side')
    const final = [0, 0.25, 0.3, 0.5, 0.75].map((t0) => {
      const view = new ViewOcclusion(s.clip, s.props, s.occluders, { budgetMs: 0 })
      let r = view.update(eye, show(s, t0))
      for (let f = 1; r.settling; f++) r = view.update(eye, show(s, (t0 + f / 60) % 1))
      return r.blocked
    })
    for (const b of final) expect(b).toEqual(loopOcclusion(s.clip, s.props, s.occluders, eye))
  })

  // ray tests against a ~40k-triangle rack: slow under a loaded full run
  it('the decision follows the camera: re-judged while it moves, re-decided once it stops', { timeout: 20_000 }, () => {
    const s = scene('barbell-back-squat')
    const ref = scene('barbell-back-squat') // separate views for the expected values
    const side = eyeFor(s.clip, 'side')
    const front = eyeFor(s.clip, 'front')
    const expectSide = loopOcclusion(ref.clip, ref.props, ref.occluders, side)
    const expectFront = loopOcclusion(ref.clip, ref.props, ref.occluders, front)
    expect(expectFront).not.toEqual(expectSide)

    const view = new ViewOcclusion(s.clip, s.props, s.occluders, { budgetMs: Infinity })
    const e = show(s, 0.3)
    expect(view.update(side, e)).toEqual({ blocked: expectSide, settling: false })
    expect(view.update(front, e).settling).toBe(true) // moving: the pose on screen
    expect(view.update(front, e)).toEqual({ blocked: expectFront, settling: false })
    // the props are back in the state of the frame on screen
    show(ref, 0.3)
    s.props.forEach((p, i) => {
      p.view.object3d.updateMatrixWorld(true)
      ref.props[i].view.object3d.updateMatrixWorld(true)
      expect(new THREE.Box3().setFromObject(p.view.object3d)).toEqual(new THREE.Box3().setFromObject(ref.props[i].view.object3d))
    })
  })

  it('pec-deck: the backrest and column fade from behind, and only from behind', () => {
    const s = scene('pec-deck')
    const back = s.occluders.findIndex((o) => o.object.name === 'pec-fly-back')
    expect(back).toBeGreaterThanOrEqual(0)
    const decide = (p: CameraPreset) => loopOcclusion(s.clip, s.props, s.occluders, eyeFor(s.clip, p))[back]
    expect(decide('back')).toBe(true)
    for (const p of ['front', 'side', 'top', 'three-quarter'] as CameraPreset[]) expect(decide(p), p).toBe(false)
  })
})
