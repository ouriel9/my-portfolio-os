/**
 * A tap on the figure names what is under it (V3-SPEC §10.3 row 29): a real raycast on the posed
 * skinned mesh, and the palette the legend shares with the shader.
 */
import { describe, expect, it } from 'vitest'
import * as THREE from 'three'
import { MannequinView } from '../rig/mannequin-view'
import { REST_POSE } from '../rig/body'
import { UV_MAX, UV_MIN } from './bake'
import { anatomyHitAt } from './hit'
import { WORK_LIGHTNESS, lightnessOf, parseRgb, workRamp } from './palette'

function pick(view: MannequinView, from: [number, number, number], to: [number, number, number]) {
  const o = new THREE.Vector3(...from)
  const dir = new THREE.Vector3(...to).sub(o).normalize()
  return view.pick(new THREE.Raycaster(o, dir, 0, 10))
}

describe('figure taps', () => {
  const view = new MannequinView()
  view.setPose(REST_POSE)
  view.object3d.updateMatrixWorld(true)
  view.mesh.skeleton.update()

  it('a tap on the front of the chest names the pectoralis major, sternocostal part, on the right side', () => {
    // the figure faces +z; its left is +x. A point a little right of the sternum, mid-chest.
    const hit = pick(view, [-0.07, 1.36, 1.5], [-0.07, 1.36, 0])
    expect(hit?.muscle?.id).toBe('pectoralis-major')
    expect(hit?.side).toBe('r')
    expect(hit?.region).toBe('pec-major.sternocostal')
    expect(hit!.u!).toBeGreaterThan(0.3)
    expect(hit!.u!).toBeLessThan(0.85)
  })

  it('just below the clavicle is the clavicular part', () => {
    const hit = pick(view, [0.075, 1.455, 1.5], [0.075, 1.455, 0])
    expect(hit?.muscle?.id).toBe('pectoralis-major')
    expect(hit?.side).toBe('l')
    expect(hit?.region).toBe('pec-major.clavicular')
  })

  it('names the P1 parts: the lateral deltoid, the long head of the triceps, the rectus femoris over the deep vastus intermedius', () => {
    const side = pick(view, [1.5, 1.4, 0], [0, 1.4, 0])
    expect(side?.muscle?.id).toBe('deltoid')
    expect(side?.side).toBe('l')
    expect(side?.region).toBe('deltoid.lateral')
    const back = pick(view, [0.225, 1.25, -1.5], [0.225, 1.25, 0])
    expect(back?.muscle?.id).toBe('triceps-brachii')
    expect(back?.region).toBe('triceps.long')
    // the front of the thigh: the superficial head, never the deep one drawn as an outline under it
    const thigh = pick(view, [0.1, 0.65, 1.5], [0.1, 0.65, 0])
    expect(thigh?.muscle?.id).toBe('quadriceps-femoris')
    expect(thigh?.region).toBe('rectus-femoris')
    expect(thigh?.group).toBe('quads')
  })

  it('names the back: the three parts of the trapezius, the latissimus, and the deep cuff where nothing covers it', () => {
    // from behind (the figure faces +z): the nape, between the shoulder blades, below them
    const at = (x: number, y: number) => pick(view, [x, y, -1.5], [x, y, 0])
    expect(at(0.05, 1.53)?.region).toBe('trapezius.upper')
    expect(at(0.04, 1.42)?.region).toBe('trapezius.middle')
    expect(at(0.03, 1.32)?.region).toBe('trapezius.lower')
    // over the rhomboids the superficial trapezius is named, never the deep muscle drawn as an outline
    const rh = at(0.06, 1.38)
    expect(rh?.muscle?.id).toBe('trapezius')
    expect(rh?.side).toBe('l')
    // the blade below its spine: the infraspinatus (deep in the atlas, nothing superficial drawn over it)
    expect(at(0.13, 1.4)?.region).toBe('infraspinatus')
    // the side of the back, both sides
    const lat = at(0.12, 1.2)
    expect(lat?.muscle?.id).toBe('latissimus-dorsi')
    expect(lat?.region).toBe('lats.middle')
    expect(lat?.side).toBe('l')
    expect(at(-0.12, 1.2)?.side).toBe('r')
    expect(at(0.155, 1.355)?.region).toBe('lats.upper')
  })

  it('names the arm (P5c): the long head of the biceps on the front of the upper arm', () => {
    const arm = pick(view, [0.236, 1.29, 1.5], [0.236, 1.29, 0])
    expect(arm?.muscle?.id).toBe('biceps-brachii')
    expect(arm?.side).toBe('l')
    expect(arm?.region).toBe('biceps.long')
    expect(arm?.group).toBe('biceps')
  })

  it('skin outside every sheet falls back to the v2 group; empty space is null', () => {
    // the sternum between the two pectorals: no sheet there, the v2 chest group
    const sternum = pick(view, [0, 1.34, 1.5], [0, 1.34, 0])
    expect(sternum?.muscle).toBeNull()
    expect(sternum?.group).toBe('chest')
    expect(pick(view, [2, 1, 1.5], [2, 1, 0])).toBeNull()
  })

  it('interpolates a triangle with the slot of the larger weight and ignores weight-0 borrowed slots', () => {
    const attr = (itemSize: number, data: number[]) => new THREE.BufferAttribute(new Float32Array(data), itemSize)
    // the packed layout as three reads it: (u, v) normalised over [UV_MIN, UV_MAX]
    const q = (x: number) => (x - UV_MIN) / (UV_MAX - UV_MIN)
    const hit = anatomyHitAt(
      {
        aAnatId: attr(4, [0, 3, 5, 7, 0, 3, 5, 7, 0, 3, 5, 7]),
        aAnatW: attr(4, [1, 0, 0, 0, 1, 0, 0, 0, 0.5, 0, 0, 0]),
        aAnatUV0: attr(4, [q(0.4), q(0.5), q(0), q(0), q(0.5), q(0.5), q(0), q(0), q(0.6), q(0.6), q(0), q(0)]),
        aAnatUV1: attr(4, new Array(12).fill(q(0))),
        aMusIdx: attr(4, [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
        aMusW: attr(4, [1, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0]),
      },
      [0, 1, 2],
      [1 / 3, 1 / 3, 1 / 3],
      ['chest'],
    )
    expect(hit.anatId).toBe(0)
    expect(hit.side).toBe('l')
    expect(hit.u).toBeCloseTo(0.5, 5)
    expect(hit.v).toBeCloseTo(0.5333, 3)
    expect(hit.region).toBe('pec-major.sternocostal')
    expect(hit.group).toBe('chest')
  })
})

describe('work-map palette', () => {
  it('lightness alone orders the 4 steps for both theme accents (colour-blind safe, no rainbow)', () => {
    for (const accent of ['#eb7c33', '#d35f1e', '#FF6A2B', 'rgb(235, 124, 51)']) {
      const r = workRamp(accent)
      const L = [r.base, r.low, r.moderate, r.high].map(lightnessOf)
      for (let i = 0; i < 4; i++) expect(L[i]).toBeCloseTo(WORK_LIGHTNESS[i], 1)
      for (let i = 1; i < 4; i++) expect(L[i - 1] - L[i]).toBeGreaterThan(0.08)
    }
    expect(parseRgb('nope')).toBeNull()
    expect(workRamp(undefined).high).toBe(workRamp('#FF6A2B').high)
  })
})
