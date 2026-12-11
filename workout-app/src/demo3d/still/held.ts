/**
 * Which equipment a pose still keeps solid, whatever the occlusion probe finds (three.js scene
 * graph, no WebGL: unit-tested in node with the real props).
 *
 *  - Held, always solid: what a hand holds or leans on. A unit is held when the SURFACE of any
 *    of its meshes lies within HELD of a grip or palm point, or of the prop anchor a point
 *    contact ties a hand to. A unit is what was built as one part (the meshes of one PartBuilder
 *    group): a dumbbell's heads with its handle, a bar with its sleeves, a machine's lever with
 *    its handles. A part flagged `userData.occluder` (a tower, a weight stack, a barbell's
 *    plates) is one unit, and so is a cable attachment (`userData.attachment`: a rope with its
 *    knobs, a handle); any other mesh of a prop that is an occluder as a whole is its own unit.
 *    So the bar stays and its plates can still be outlined, the rope stays and the tower can be,
 *    the lever stays and the machine's frame in front of the legs can be.
 *  - Resting, solid unless it hides a lot of the figure: a mesh whose surface lies within
 *    CONTACT_SLACK (beyond the contact's tolerance) of the landmark of one of the clip's surface
 *    contacts: a seat, a back pad, an arm pad, a foot platform. It is outlined only when it
 *    covers at least REST_COVER of the figure (the leg-press platform seen from the feet), not
 *    for the front edge of a seat under the thighs. Per mesh: the pad of a backrest stays, the
 *    column behind it can be outlined.
 *
 * Surface, not vertices: a dumbbell handle is a rod with vertices only at its ends, 7.5 cm from
 * the hand in its middle.
 */
import * as THREE from 'three'
import type { AnyClip, Contact } from '../clips/types'
import type { EvaluatedFrame } from '../clips/evaluate'
import { UNIT_GEOMETRIES } from '../props/kit'
import type { PropModel } from '../props/types'
import { landmark } from '../rig/landmarks'
import type { V3 } from '../rig/math'
import type { JointId } from '../rig/pose'
import type { LiveProp } from '../scene/occlusion'

/**
 * A grip or palm point this close to a mesh's surface holds it (a handle's surface lies 1–2 cm
 * from the grip point; the frame a bar is mounted on, 5 cm).
 */
export const HELD = 0.035
/** A surface-contact landmark this close (beyond the contact's own tolerance) to a mesh rests on it. */
export const CONTACT_SLACK = 0.03

/** A mesh of the equipment and the unit it goes with (see the file comment). */
export interface Part {
  mesh: THREE.Mesh
  unit: THREE.Object3D
  /** The clip's key of the prop it belongs to. */
  prop: string
  /** A cable or rope strand (a stretched unit cylinder): it counts for what is held, but is never outlined. */
  cable: boolean
}

/** Every mesh of the equipment, with its unit. */
export function equipmentParts(live: readonly LiveProp[]): Part[] {
  const parts: Part[] = []
  for (const p of live) {
    const root = p.view.object3d
    root.traverse((c) => {
      const mesh = c as THREE.Mesh
      if (!mesh.isMesh) return
      let unit: THREE.Object3D = p.model.occluder ? mesh : (mesh.parent ?? root)
      for (let x: THREE.Object3D | null = mesh; x && x !== root; x = x.parent)
        if (x.userData.occluder || x.userData.attachment) {
          unit = x
          break
        }
      parts.push({ mesh, unit, prop: p.key, cable: mesh.geometry === UNIT_GEOMETRIES.cylinder })
    })
  }
  return parts
}

const HAND_POINTS: readonly JointId[] = ['lGrip', 'rGrip']
const HAND_LANDMARK = /^[lr](Grip|Palm|Wrist)$/

const _box = new THREE.Box3()
const _tri = new THREE.Triangle()
const _a = new THREE.Vector3()
const _b = new THREE.Vector3()
const _c = new THREE.Vector3()
const _q = new THREE.Vector3()

/**
 * Distance from `p` (world) to the mesh's surface, or Infinity when it is surely farther than
 * `within` (bounding-box test first). Measured in world space, so a stretched cylinder counts.
 */
export function surfaceDistance(mesh: THREE.Mesh, p: THREE.Vector3, within: number): number {
  const geo = mesh.geometry
  if (!geo.boundingBox) geo.computeBoundingBox()
  _box.copy(geo.boundingBox!).applyMatrix4(mesh.matrixWorld)
  if (_box.distanceToPoint(p) >= within) return Infinity
  const m = mesh.matrixWorld
  const pos = geo.getAttribute('position')
  const index = geo.getIndex()
  const n = index ? index.count : pos.count
  let best = Infinity
  for (let i = 0; i + 2 < n; i += 3) {
    const ia = index ? index.getX(i) : i
    const ib = index ? index.getX(i + 1) : i + 1
    const ic = index ? index.getX(i + 2) : i + 2
    _a.fromBufferAttribute(pos, ia).applyMatrix4(m)
    _b.fromBufferAttribute(pos, ib).applyMatrix4(m)
    _c.fromBufferAttribute(pos, ic).applyMatrix4(m)
    _tri.set(_a, _b, _c).closestPointToPoint(p, _q)
    const d = _q.distanceToSquared(p)
    if (d < best) best = d
  }
  return Math.sqrt(best)
}

const active = (k: Contact, t: number) => !k.during || (t >= k.during[0] && t <= k.during[1])
const v3 = (p: V3) => new THREE.Vector3(p[0], p[1], p[2])

/** What a still keeps solid: held units (always), meshes the body rests on (unless they hide a lot of it). */
export interface Solid {
  held: Set<THREE.Mesh>
  resting: Set<THREE.Mesh>
}

/**
 * A mesh the body rests on is still outlined when it covers at least this share of the figure's
 * near half: the leg-press platform seen from the feet, the sled's plates from the side; not the
 * front edge of a seat under the thighs.
 */
export const REST_COVER = 0.06

/**
 * The held meshes (whole units) and the meshes the body rests on in this frame. The props' views
 * must already show the frame (`update` + `updateMatrixWorld`).
 */
export function solidParts(clip: AnyClip, e: EvaluatedFrame, parts: readonly Part[]): Solid {
  const out: Solid = { held: new Set(), resting: new Set() }
  const contacts = (clip.contacts ?? []).filter((k) => active(k, e.t))

  // held units: a hand point (or the prop anchor a hand contact ties it to) on the surface of
  // any of the unit's meshes
  const hands = [
    ...HAND_POINTS.map((j) => v3(e.solved.joints[j])),
    ...(['lPalm', 'rPalm'] as const).map((n) => v3(landmark(e.solved, n))),
  ]
  for (const k of contacts) {
    if ((k.mode ?? 'point') !== 'point' || !HAND_LANDMARK.test(k.landmark)) continue
    const model = clip.props[k.prop] as PropModel<unknown> | undefined
    const a = model?.anchors(e.propStates[k.prop])[k.anchor]
    if (a) hands.push(v3(a.p))
  }
  const held = new Set<THREE.Object3D>()
  for (const u of new Set(parts.map((p) => p.unit)))
    if (parts.some((p) => p.unit === u && hands.some((h) => surfaceDistance(p.mesh, h, HELD) < HELD))) held.add(u)
  for (const p of parts) if (held.has(p.unit)) out.held.add(p.mesh)

  // what the body rests on: per mesh
  const rests = contacts
    .filter((k) => k.mode === 'surface')
    .map((k) => ({ prop: k.prop, at: v3(landmark(e.solved, k.landmark)), reach: (k.tolerance ?? 0.02) + CONTACT_SLACK }))
  for (const p of parts)
    if (!p.cable && !out.held.has(p.mesh) && rests.some((r) => r.prop === p.prop && surfaceDistance(p.mesh, r.at, r.reach) < r.reach)) out.resting.add(p.mesh)
  return out
}

/**
 * The meshes a still draws as an outline: those the probe found (`found`: mesh → figure pixels
 * it covers, of `figure`; a resting mesh measured on its own), but never a held one, and a
 * resting one only when it covers at least REST_COVER of the figure.
 */
export function outlined(found: ReadonlyMap<THREE.Mesh, number>, figure: number, solid: Solid): THREE.Mesh[] {
  const out: THREE.Mesh[] = []
  for (const [m, n] of found) {
    if (solid.held.has(m)) continue
    if (solid.resting.has(m) && n < REST_COVER * figure) continue
    out.push(m)
  }
  return out
}
