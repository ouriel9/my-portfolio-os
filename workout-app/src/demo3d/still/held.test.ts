// @vitest-environment node
/** What a pose still keeps solid: held units and the pads the body rests on, with the real props. */
import { afterAll, describe, expect, it } from 'vitest'
import * as THREE from 'three'
import { getClip } from '../clips/registry'
import { evaluateClip } from '../clips/evaluate'
import { geo } from '../props/kit'
import type { PropModel } from '../props/types'
import type { LiveProp } from '../scene/occlusion'
import { HELD, REST_COVER, equipmentParts, outlined, solidParts, surfaceDistance, type Part, type Solid } from './held'

const built: LiveProp[] = []
afterAll(() => {
  for (const p of built) p.view.dispose()
})

/** The clip's equipment at `t`, as the still renderer builds it, with what stays solid. */
function scene(id: string, t: number) {
  const clip = getClip(id)
  if (!clip) throw new Error(id)
  const e = evaluateClip(clip, t)
  const live: LiveProp[] = Object.entries(clip.props).map(([key, m]) => {
    const model = m as PropModel<unknown>
    const view = model.build()
    view.update(e.propStates[key])
    view.object3d.updateMatrixWorld(true)
    return { key, model, view }
  })
  built.push(...live)
  const parts = equipmentParts(live)
  const solid = solidParts(clip, e, parts)
  /** Parts whose mesh or group name matches. */
  const named = (re: RegExp, prop?: string) => parts.filter((p) => (!prop || p.prop === prop) && re.test(`${p.mesh.parent?.name}/${p.mesh.name}`))
  return { parts, solid, named }
}

const state = (solid: Solid, p: Part) => (solid.held.has(p.mesh) ? 'held' : solid.resting.has(p.mesh) ? 'resting' : 'free')
const states = (solid: Solid, ps: Part[]) => {
  expect(ps.length).toBeGreaterThan(0)
  return [...new Set(ps.map((p) => state(solid, p)))]
}

describe('surface distance', () => {
  it('is measured to the surface, not to the vertices: the middle of a handle', () => {
    const mesh = new THREE.Mesh(geo.rod([-0.075, 1, 0], [0.075, 1, 0], 0.016))
    mesh.updateMatrixWorld(true)
    const grip = new THREE.Vector3(0, 1, 0)
    expect(surfaceDistance(mesh, grip, HELD)).toBeCloseTo(0.016, 3)
    // a point far outside the bounding box is not measured at all
    expect(surfaceDistance(mesh, new THREE.Vector3(0, 2, 0), HELD)).toBe(Infinity)
    mesh.geometry.dispose()
  })

  it('counts a stretched unit cylinder (a rope strand) in world units: the rope runs through the fist', () => {
    const { parts } = scene('face-pull', 0.37)
    const grip = new THREE.Vector3(...evaluateClip(getClip('face-pull')!, 0.37).solved.joints.lGrip)
    const strands = parts.filter((p) => p.cable && p.unit.userData.attachment)
    expect(strands.length).toBeGreaterThan(1)
    expect(Math.min(...strands.map((p) => surfaceDistance(p.mesh, grip, HELD)))).toBeLessThan(0.02)
  })
})

describe('held units stay solid, whole', () => {
  it('seated hammer curl at the top: both dumbbells, heads and handle (the cue is about the grip)', () => {
    const { solid, named } = scene('seated-hammer-curl', 0.29)
    for (const db of ['dbL', 'dbR']) expect(states(solid, named(/dumbbell/, db))).toEqual(['held'])
  })

  it('dumbbell bench press at the bottom, one-arm row: the dumbbells', () => {
    const a = scene('dumbbell-bench-press', 0.69)
    for (const db of ['dbL', 'dbR']) expect(states(a.solid, a.named(/dumbbell/, db))).toEqual(['held'])
    const b = scene('one-arm-dumbbell-row', 0.31)
    expect(states(b.solid, b.named(/dumbbell/, 'db'))).toEqual(['held'])
  })

  it('bent-over row: the bar stays, its plates can still be outlined', () => {
    const { solid, named } = scene('barbell-bent-over-row', 0.37)
    expect(states(solid, named(/^barbell\//))).toEqual(['held'])
    expect(states(solid, named(/^plates-[lr]\//))).toEqual(['free'])
  })

  it('face pull: the rope (strands, knobs, ring) stays, the tower can be outlined', () => {
    const { solid, parts, named } = scene('face-pull', 0.37)
    expect(states(solid, parts.filter((p) => p.unit.userData.attachment))).toEqual(['held'])
    expect(states(solid, named(/tower:frame|stack-top|carriage|pulley/))).toEqual(['free'])
  })

  it('preacher machine: the lever with its handles stays, the frame and the stack can be outlined', () => {
    const { solid, named } = scene('preacher-curl-machine', 0.91)
    expect(states(solid, named(/^lever\//))).toEqual(['held'])
    expect(states(solid, named(/preacher-machine:frame$/))).toEqual(['free'])
    expect(states(solid, named(/^stack/))).toEqual(['free'])
  })

  it('pull-up: the bar is held at the top and at the bottom; the frame it is mounted on never is', () => {
    for (const t of [0.33, 0.92]) {
      const { solid, named } = scene('pull-up', t)
      expect(states(solid, named(/pull-up:chrome$/))).toEqual(['held'])
      expect(states(solid, named(/pull-up:frame$/))).toEqual(['free'])
    }
  })
})

describe('pads the body rests on', () => {
  it('incline press: the seat and back pad (one merged mesh) rest the body; the bench frame does not', () => {
    const { solid, named } = scene('incline-dumbbell-press', 0.69)
    expect(states(solid, named(/bench:upholstery$/))).toEqual(['resting'])
    expect(states(solid, named(/bench:frame$/))).toEqual(['free'])
  })

  it('preacher machine: the arm pad and the seat', () => {
    const { solid, named } = scene('preacher-curl-machine', 0.91)
    expect(states(solid, named(/preacher-machine:upholstery$/))).toEqual(['resting'])
  })

  it('pec deck: the back pad rests the body, the column behind it is free', () => {
    const { solid, named } = scene('pec-deck', 0.39)
    expect(states(solid, named(/pec-fly-back:upholstery$/))).toEqual(['resting'])
    expect(states(solid, named(/pec-fly-back:frame$/))).toEqual(['free'])
  })

  it('leg press: the platform rests the feet, its plates are a part of their own and free', () => {
    const { solid, named } = scene('leg-press', 0.7)
    expect(states(solid, named(/^sled\/sled:frameLight$/))).toEqual(['resting'])
    expect(states(solid, named(/^sled-plates\//))).toEqual(['free'])
  })
})

describe('outlined', () => {
  const m = () => new THREE.Mesh()
  it('never a held mesh; a resting one only when it hides at least REST_COVER of the figure; a free one always', () => {
    const [held, edge, wall, free] = [m(), m(), m(), m()]
    const solid: Solid = { held: new Set([held]), resting: new Set([edge, wall]) }
    const figure = 1000
    const found = new Map([
      [held, 900],
      [edge, Math.floor(REST_COVER * figure) - 1],
      [wall, Math.ceil(REST_COVER * figure)],
      [free, 3],
    ])
    expect(outlined(found, figure, solid)).toEqual([wall, free])
  })
})
