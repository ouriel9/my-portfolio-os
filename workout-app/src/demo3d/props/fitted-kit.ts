/**
 * Shared building blocks for machines FITTED to the mannequin (seat + backrest
 * from a solved seated figure, a selectorised weight-stack tower, rubber side
 * handles). Same geometry and style as the private helpers in `machines.ts`,
 * exported so new machine files can reuse them.
 */
import * as THREE from 'three'
import { type V3, add, addScaled, clamp, cross, dot, normalize, scale, sub } from '../rig/math'
import { type PoseSpec, type SolvedPose, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import { type Materials, PartBuilder, createMaterials, geo } from './kit'

const X: V3 = [1, 0, 0]
const Y: V3 = [0, 1, 0]
const Z: V3 = [0, 0, 1]

/** Seated figure: pelvis at `hip`, reclined by `recline` degrees (pitch −recline), plus optional pose extras. */
export function seatedFigure(hip: V3, recline: number, extra: Omit<PoseSpec, 'root'> = {}): SolvedPose {
  return solvePose({ root: { pos: hip, pitch: -recline }, ...extra })
}

/** Vertical distance from the hip centre down to the seat surface for a given recline. */
export function sitOffset(recline: number): number {
  const f = seatedFigure([0, 1, 0], recline)
  return 1 - landmark(f, 'sitBones')[1]
}

export interface BackPlane {
  /** Point on the plane (midway between the sacrum and the upper back). */
  p: V3
  /** Plane normal, pointing forward (toward the figure's belly). */
  n: V3
  /** Unit direction up the backrest. */
  up: V3
}

/** Backrest plane through the figure's sacrum and upper back. */
export function backPlane(f: SolvedPose): BackPlane {
  const a = landmark(f, 'sacrum')
  const b = landmark(f, 'upperBack')
  const up = normalize(sub(b, a))
  const n = normalize(cross(X, up))
  const nn = dot(n, f.frames.pelvis.z) < 0 ? scale(n, -1) : n
  return { p: scale(add(a, b), 0.5), n: nn, up }
}

/**
 * Seat + backrest built from a fitted figure. Returns the backrest pad centre.
 * `backTo`: builder for the backrest parts (e.g. an occluder group); default `b`.
 */
export function addSeatAndBack(
  b: PartBuilder,
  seatTop: V3,
  bp: BackPlane,
  opts: { seatDepth?: number; backLen?: number; width?: number; backOffset?: number; backTo?: PartBuilder } = {},
): V3 {
  const depth = opts.seatDepth ?? 0.4
  const w = opts.width ?? 0.36
  b.add('upholstery', geo.pad(seatTop, Y, Z, depth, w, 0.075))
  b.add('frame', geo.pad(addScaled(seatTop, Y, -0.08), Y, Z, depth - 0.05, w - 0.12, 0.016))
  const L = opts.backLen ?? 0.6
  const bc = addScaled(bp.p, bp.up, opts.backOffset ?? 0.06)
  const back = opts.backTo ?? b
  back.add('upholstery', geo.pad(bc, bp.n, bp.up, L, w - 0.02, 0.075))
  back.add('frame', geo.pad(addScaled(bc, bp.n, -0.08), bp.n, bp.up, L - 0.05, w - 0.14, 0.016))
  return bc
}

/** Rubber-gripped handle along `axis` centred at c. */
export function addHandle(b: PartBuilder, c: V3, axis: V3, len = 0.14) {
  b.add('rubber', geo.rod(addScaled(c, axis, -len / 2), addScaled(c, axis, len / 2), 0.017, 18))
  b.add('frameLight', geo.disc(addScaled(c, axis, len / 2 + 0.005), axis, 0.02, 0.01, 18))
}

/**
 * Weight-stack tower (guide rods, shrouds, static + moving plates) added to
 * `parent`. With `occluder`, the tower gets its own materials and is flagged
 * so it fades when it hides the figure. Returns setLift(metres).
 */
export function stackTower(parent: THREE.Object3D, shared: Materials, base: V3, height = 1.55, occluder = false) {
  const mats = occluder ? createMaterials() : shared
  const b = new PartBuilder()
  const [x, , z] = base
  for (const sx of [-1, 1]) {
    b.add('frame', geo.beam([x + sx * 0.19, 0.05, z - 0.14], [x + sx * 0.19, height, z - 0.14], 0.055, X))
    b.add('frame', geo.beam([x + sx * 0.19, 0.05, z + 0.14], [x + sx * 0.19, height, z + 0.14], 0.055, X))
    b.add('frameLight', geo.box([x + sx * 0.19, height / 2, z], [0.01, height - 0.15, 0.26], 0.004))
    b.add('steel', geo.rod([x + sx * 0.09, 0.06, z], [x + sx * 0.09, height - 0.06, z], 0.01, 12))
  }
  b.add('frame', geo.tube([x - 0.25, height, z], [x + 0.25, height, z], 0.07, 0.32, Z))
  b.add('frame', geo.tube([x - 0.25, 0.03, z], [x + 0.25, 0.03, z], 0.07, 0.36, Z))
  for (let i = 0; i < 8; i++) b.add('stack', geo.box([x, 0.09 + i * 0.04, z], [0.27, 0.036, 0.12], 0.006))
  const tower = new THREE.Group()
  tower.userData.occluder = occluder
  tower.add(b.build(mats, 'stack'))
  const mb = new PartBuilder()
  for (let i = 8; i < 13; i++) mb.add('stack', geo.box([x, 0.09 + i * 0.04, z], [0.27, 0.036, 0.12], 0.006))
  mb.add('frameLight', geo.box([x, 0.09 + 13 * 0.04, z], [0.28, 0.02, 0.13], 0.005))
  // Selector rod runs DOWN through the stack (as on real machines), so it never pokes
  // out of the top of the tower when the moving plates lift.
  mb.add('steel', geo.rod([x, 0.09 + 13 * 0.04, z], [x, 0.07, z], 0.006, 8))
  const moving = mb.build(mats, 'stack-moving')
  tower.add(moving)
  parent.add(tower)
  return (lift: number) => {
    moving.position.y = clamp(lift, 0, 0.6)
  }
}
