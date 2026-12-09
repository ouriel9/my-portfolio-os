/**
 * The mannequin's skin on the CPU: the same linear-blend skinning the GPU does (bone matrix ×
 * inverse bind, four weights per vertex), for poses that rest on the floor or lean on a wall.
 *
 * Pose helpers use it to SETTLE a body part on a surface (the lowest vertex of the shin on the
 * floor, the back of the pelvis and the shoulder blades on the floor when lying) instead of
 * guessing joint heights, and tests use it to prove that no part of the figure sinks into the
 * floor or a wall by more than the soft tissue gives.
 *
 * Vertices are grouped by their dominant bone, so a probe can skin only the parts it asks about.
 * The vertices of the two inactive hand shapes are collapsed onto the wrist by the renderer (rig/body
 * `boneFrames` returns null for them); they are skipped here.
 *
 * Node-safe (three.js maths only, no WebGL). The geometry is built once (rig/body caches it).
 */
import * as THREE from 'three'
import { BONES, type BoneName, boneFrames, buildMannequinGeometry, restBoneInverses } from './body'
import { type V3, frameToMatrixArray } from './math'
import type { SolvedPose } from './pose'

export type { BoneName }

/** A plane: a point on it and its unit normal (the side the body must stay on). */
export interface Plane {
  p: V3
  n: V3
}

export const FLOOR: Plane = { p: [0, 0, 0], n: [0, 1, 0] }

export interface Nearest {
  /** Signed distance of the vertex to the plane (negative = inside the surface). */
  d: number
  /** The vertex (world). */
  at: V3
  bone: BoneName
}

interface Groups {
  pos: Float32Array
  si: ArrayLike<number>
  sw: ArrayLike<number>
  /** Vertex indices per dominant bone. */
  byBone: Map<number, Int32Array>
  inv: THREE.Matrix4[]
}

let groups: Groups | null = null

function load(): Groups {
  if (groups) return groups
  const g = buildMannequinGeometry()
  const pos = g.attributes.position.array as Float32Array
  const si = g.attributes.skinIndex.array as ArrayLike<number>
  const sw = g.attributes.skinWeight.array as ArrayLike<number>
  const n = pos.length / 3
  const lists = new Map<number, number[]>()
  for (let i = 0; i < n; i++) {
    let best = 0
    let bw = -1
    for (let k = 0; k < 4; k++) {
      if (sw[i * 4 + k] > bw) {
        bw = sw[i * 4 + k]
        best = si[i * 4 + k]
      }
    }
    const l = lists.get(best)
    if (l) l.push(i)
    else lists.set(best, [i])
  }
  const byBone = new Map<number, Int32Array>()
  for (const [b, l] of lists) byBone.set(b, Int32Array.from(l))
  groups = { pos, si, sw, byBone, inv: restBoneInverses() }
  return groups
}

/**
 * Bone names matching a filter: exact names, or a prefix-free pattern such as 'Shank' (both sides),
 * 'lShank', 'torso' (pelvis, lumbar, thorax, both girdles), 'head', 'arm:l' (every bone of the left
 * arm and hand), 'leg:r' (thigh, shank and foot of the right leg).
 */
export function bonesOf(...filters: string[]): BoneName[] {
  const out = new Set<BoneName>()
  for (const f of filters) {
    for (const b of BONES) {
      if (f === 'torso' ? ['pelvis', 'lumbar', 'thorax', 'lGirdle', 'rGirdle'].includes(b) : false) out.add(b)
      else if (f.startsWith('arm:')) {
        const s = f[4]
        if (b.startsWith(s) && /(UpperArm|Forearm|Hand)/.test(b)) out.add(b)
      } else if (f.startsWith('leg:')) {
        const s = f[4]
        if (b.startsWith(s) && /(Thigh|Shank|Foot)$/.test(b)) out.add(b)
      } else if (b === f || (/^[A-Z]/.test(f) && b.slice(1) === f)) out.add(b)
    }
  }
  return [...out]
}

/** Skinning matrices of a pose (null for collapsed bones). */
function matrices(pose: SolvedPose, inv: THREE.Matrix4[]): (THREE.Matrix4 | null)[] {
  const frames = boneFrames(pose)
  return BONES.map((_, k) => {
    const f = frames[k]
    return f ? new THREE.Matrix4().fromArray(frameToMatrixArray(f) as number[]).multiply(inv[k]) : null
  })
}

/**
 * Calls `visit` with every skinned vertex of the given bones (all bones when omitted), and the
 * vertex's x in the bind pose (+ = the figure's left side, − = its right). Vertices of an inactive
 * hand shape are skipped.
 */
export function forEachVertex(pose: SolvedPose, bones: readonly BoneName[] | undefined, visit: (x: number, y: number, z: number, bone: BoneName, restX: number) => void): void {
  const G = load()
  const mats = matrices(pose, G.inv)
  const t = new THREE.Vector3()
  const ids = bones ? bones.map((b) => BONES.indexOf(b)) : BONES.map((_, i) => i)
  for (const b of ids) {
    if (!mats[b]) continue
    const list = G.byBone.get(b)
    if (!list) continue
    for (let j = 0; j < list.length; j++) {
      const i = list[j]
      let x = 0
      let y = 0
      let z = 0
      let skip = false
      for (let k = 0; k < 4; k++) {
        const w = G.sw[i * 4 + k]
        if (!w) continue
        const m = mats[G.si[i * 4 + k]]
        if (!m) {
          skip = true
          break
        }
        t.set(G.pos[i * 3], G.pos[i * 3 + 1], G.pos[i * 3 + 2]).applyMatrix4(m)
        x += t.x * w
        y += t.y * w
        z += t.z * w
      }
      if (!skip) visit(x, y, z, BONES[b], G.pos[i * 3])
    }
  }
}

/** The vertex of the given bones nearest to (or deepest into) a plane. */
export function nearest(pose: SolvedPose, plane: Plane, bones?: readonly BoneName[]): Nearest {
  const [px, py, pz] = plane.p
  const [nx, ny, nz] = plane.n
  let best: Nearest = { d: Infinity, at: [0, 0, 0], bone: 'pelvis' }
  forEachVertex(pose, bones, (x, y, z, bone) => {
    const d = (x - px) * nx + (y - py) * ny + (z - pz) * nz
    if (d < best.d) best = { d, at: [x, y, z], bone }
  })
  return best
}

/** Lowest point of the given bones above the floor (y = 0). */
export const lowest = (pose: SolvedPose, bones?: readonly BoneName[]): Nearest => nearest(pose, FLOOR, bones)

/** Count of vertices of the given bones closer than `within` to the plane (a contact patch). */
export function touching(pose: SolvedPose, plane: Plane, within: number, bones?: readonly BoneName[]): number {
  const [px, py, pz] = plane.p
  const [nx, ny, nz] = plane.n
  let n = 0
  forEachVertex(pose, bones, (x, y, z) => {
    if ((x - px) * nx + (y - py) * ny + (z - pz) * nz < within) n++
  })
  return n
}
