/**
 * V3-SPEC §8.7 #1 and #3, automated on the real mannequin.
 *
 * #1, the outline: along every mesh edge where a muscle's drawn area starts or stops (the shader's
 * rule: (u, v) inside [0, 1] and the weight above the cover threshold), the crossing point is
 * projected on the authored sheet and its distance from the sheet's own outline is measured in the
 * sheet. Per muscle, side and border, 95 % of the crossings lie within 1 cm and none beyond 1.2 cm.
 * Excluded, with the reason: the pec's lateral end (v > 0.8), where the drawn sheet stops at the
 * anterior axillary fold on purpose (the tendon runs on under the deltoid on the arm's skin); and the
 * edge where a muscle passes under another over part of its length (`covered` with `v`: the serratus
 * under the latissimus from v 0.5), which is drawn there on purpose, not at the sheet's outline.
 *
 * #3, the seam: every muscle is baked on exactly one skin mesh, so no fibre line ever crosses the
 * torso / arm or torso / leg seam (the offset there is zero by construction). The one exception is a
 * muscle's patch (`MuscleDef.patch`: the gluteus maximus on the top of the leg's skin), which lies under
 * the torso's skin at the bind pose and is drawn where the leg's skin comes out as the hip flexes; its
 * crossings are measured on the patch, but for its two inner edges. What the seam can still
 * do is hide a muscle under the neighbouring mesh, where the arm's dome sinks into the torso. At the
 * bind pose and at the bottom of the bench press, CPU-skinned, the share of each muscle's inside that
 * another mesh covers, and how far from the muscle's outline that reaches, stay at today's values.
 */
import { beforeAll, describe, expect, it } from 'vitest'
import * as THREE from 'three'
import { BONES, REST_POSE, anatomySheetSizes, anatomySheets, boneFrames, buildMannequinGeometry, restBoneInverses } from '../rig/body'
import { frameToMatrixArray, type V3 } from '../rig/math'
import type { SolvedPose } from '../rig/pose'
import { evaluateClip } from '../clips/evaluate'
import { getClip } from '../clips/registry'
import { MUSCLE_DEFS } from '@/data/anatomy/muscles'
import { COVER_FADE, SLOTS, type SlotView, geometrySlots, projectOnSheet } from './bake'
import { defOfId } from './ids'
import { type Sheet, sampleIndex } from './sheet'

let g: THREE.BufferGeometry
let pos: Float32Array
let S: SlotView
let index: ArrayLike<number>

beforeAll(() => {
  g = buildMannequinGeometry()
  pos = g.attributes.position.array as Float32Array
  S = geometrySlots(g.attributes as unknown as Record<string, { array: ArrayLike<number> }>)
  index = g.index!.array
})

const nameOf = (id: number) => `${defOfId(id)?.id}.${id % 2 ? 'r' : 'l'}`
/** Every baked muscle, both sides. */
const SIDES_BAKED = MUSCLE_DEFS.length * 2

/** Distance from p to the segment ab. */
function segDist(p: V3, a: V3, b: V3): number {
  const ab: V3 = [b[0] - a[0], b[1] - a[1], b[2] - a[2]]
  const l2 = ab[0] ** 2 + ab[1] ** 2 + ab[2] ** 2 || 1e-12
  const t = Math.min(1, Math.max(0, ((p[0] - a[0]) * ab[0] + (p[1] - a[1]) * ab[1] + (p[2] - a[2]) * ab[2]) / l2))
  return Math.hypot(a[0] + ab[0] * t - p[0], a[1] + ab[1] * t - p[1], a[2] + ab[2] * t - p[2])
}

/** Distance in the sheet from a point on it to the nearest side of its outline (the boundary polyline). */
function toOutline(s: Sheet, q: V3): number {
  const at = (i: number, j: number): V3 => {
    const o = sampleIndex(s, i, j)
    return [s.pos[o], s.pos[o + 1], s.pos[o + 2]]
  }
  let best = Infinity
  for (let i = 1; i < s.nu; i++) {
    best = Math.min(best, segDist(q, at(i - 1, 0), at(i, 0)), segDist(q, at(i - 1, s.nv - 1), at(i, s.nv - 1)))
  }
  for (let j = 1; j < s.nv; j++) {
    best = Math.min(best, segDist(q, at(0, j - 1), at(0, j)), segDist(q, at(s.nu - 1, j - 1), at(s.nu - 1, j)))
  }
  return best
}

describe('§8.7 #1: the drawn outline against the authored sheet, at the bind pose', () => {
  it('lies within 1 cm for 95 % of the crossings of every muscle, side and border, and never beyond 1.2 cm', () => {
    const sheets = new Map(anatomySheets().map((s) => [s.muscle.id, s]))
    // the skin meshes (connected components); the torso is the largest
    const comp = components(pos.length / 3, index)
    const count = new Map<number, number>()
    for (const c of comp) count.set(c, (count.get(c) ?? 0) + 1)
    const torsoComp = [...count.entries()].sort((x, y) => y[1] - x[1])[0][0]
    // the shader's rule for "drawn" along an edge (shader.ts: inside (u, v), cover above 0.5 at aW 0.225)
    const drawn = (a: number, b: number, s: number, t: number) => {
      const u = S.u(a, s) * (1 - t) + S.u(b, s) * t
      const v = S.v(a, s) * (1 - t) + S.v(b, s) * t
      const w = S.w(a, s) * (1 - t) + S.w(b, s) * t
      return u >= 0 && u <= 1 && v >= 0 && v <= 1 && w > 0.225
    }
    const errs = new Map<string, number[]>()
    const seen = new Set<number>()
    const n = pos.length / 3
    for (let k = 0; k + 2 < index.length; k += 3) {
      for (const [a, b] of [
        [index[k], index[k + 1]],
        [index[k + 1], index[k + 2]],
        [index[k + 2], index[k]],
      ]) {
        const key = Math.min(a, b) * n + Math.max(a, b)
        if (seen.has(key)) continue
        seen.add(key)
        for (let s = 0; s < SLOTS; s++) {
          const id = S.id(a, s)
          if (id !== S.id(b, s) || (S.w(a, s) <= 0 && S.w(b, s) <= 0)) continue
          const d0 = drawn(a, b, s, 0)
          if (d0 === drawn(a, b, s, 1)) continue
          let lo = 0
          let hi = 1
          for (let it = 0; it < 24; it++) {
            const m = (lo + hi) / 2
            if (drawn(a, b, s, m) === d0) lo = m
            else hi = m
          }
          const t = (lo + hi) / 2
          const v = S.v(a, s) * (1 - t) + S.v(b, s) * t
          const sheet = sheets.get(id)!
          if (sheet.muscle.def.id === 'pectoralis-major' && v > 0.8) continue // the axillary end
          // where the muscle goes under a covering one: the weight fades over COVER_FADE about the cover's
          // start, and the drawn edge sits where it falls under the threshold (later where the halo has
          // already lowered it), so within twice that
          if (sheet.muscle.def.covered?.some((c) => c.v && Math.abs(v - c.v[0]) <= 2 * COVER_FADE)) continue
          const lerp = (c: number) => pos[a * 3 + c] * (1 - t) + pos[b * 3 + c] * t
          const p: V3 = [lerp(0), lerp(1), lerp(2)]
          // a crossing on the muscle's patch (`MuscleDef.patch`: the other skin mesh) is measured on the
          // patch; its two inner edges (its u = 0 and v = 0) are not the muscle's outline but where it runs
          // on under the torso's skin, so a crossing there or past them is not measured
          const patch = sheet.patches?.[0]
          const on = patch && (comp[a] === torsoComp) !== (sheet.muscle.def.skin ?? ['torso']).includes('torso') ? patch : sheet
          const pr = projectOnSheet(on, p)!
          if (on !== sheet && (pr.u < 0 || pr.v < 0 || Math.min(pr.u, pr.v) < Math.min(Math.abs(1 - pr.u), Math.abs(1 - pr.v)))) continue
          const e = pr.overshoot > 0 ? pr.overshoot : toOutline(on, pr.q)
          const u = S.u(a, s) * (1 - t) + S.u(b, s) * t
          const border = [
            ['u0', Math.abs(u)],
            ['u1', Math.abs(1 - u)],
            ['v0', Math.abs(v)],
            ['v1', Math.abs(1 - v)],
          ].sort((x, y) => (x[1] as number) - (y[1] as number))[0][0]
          const name = `${nameOf(id)} ${border}`
          const list = errs.get(name) ?? []
          list.push(e)
          errs.set(name, list)
        }
      }
    }
    // every muscle on both sides, each with its borders measured
    expect(new Set([...errs.keys()].map((k) => k.split(' ')[0])).size).toBe(SIDES_BAKED)
    for (const [name, list] of errs) {
      list.sort((x, y) => x - y)
      const p95 = list[Math.min(list.length - 1, Math.floor(0.95 * list.length))]
      expect(p95, `${name} p95`).toBeLessThan(0.01)
      expect(list[list.length - 1], `${name} max`).toBeLessThan(0.012)
    }
  })
})

/* ───────────────────────── the seam ───────────────────────── */

/** Connected components of the index (the separate skin meshes: torso, arms, legs, …). */
function components(n: number, idx: ArrayLike<number>): Int32Array {
  const parent = Int32Array.from({ length: n }, (_, i) => i)
  const find = (x: number): number => {
    while (parent[x] !== x) {
      parent[x] = parent[parent[x]]
      x = parent[x]
    }
    return x
  }
  for (let k = 0; k + 2 < idx.length; k += 3) {
    const a = find(idx[k])
    parent[find(idx[k + 1])] = a
    parent[find(idx[k + 2])] = a
  }
  return Int32Array.from({ length: n }, (_, i) => find(i))
}

/** Linear-blend skinning on the CPU, as the GPU does it (bone matrix × inverse bind). */
function skinned(pose: SolvedPose): Float32Array {
  const si = g.attributes.skinIndex.array as ArrayLike<number>
  const sw = g.attributes.skinWeight.array as ArrayLike<number>
  const inv = restBoneInverses()
  const frames = boneFrames(pose)
  const mats = BONES.map((_, k) => {
    const f = frames[k]
    return f ? new THREE.Matrix4().fromArray(frameToMatrixArray(f) as number[]).multiply(inv[k]) : new THREE.Matrix4().makeScale(0, 0, 0)
  })
  const out = new Float32Array(pos.length)
  const t = new THREE.Vector3()
  for (let i = 0; i < pos.length / 3; i++) {
    for (let k = 0; k < 4; k++) {
      const w = sw[i * 4 + k]
      if (!w) continue
      t.set(pos[i * 3], pos[i * 3 + 1], pos[i * 3 + 2]).applyMatrix4(mats[si[i * 4 + k]])
      out[i * 3] += t.x * w
      out[i * 3 + 1] += t.y * w
      out[i * 3 + 2] += t.z * w
    }
  }
  return out
}

function vertexNormals(p: Float32Array, idx: ArrayLike<number>): Float32Array {
  const nrm = new Float32Array(p.length)
  for (let k = 0; k + 2 < idx.length; k += 3) {
    const [a, b, c] = [idx[k] * 3, idx[k + 1] * 3, idx[k + 2] * 3]
    const u = [p[b] - p[a], p[b + 1] - p[a + 1], p[b + 2] - p[a + 2]]
    const v = [p[c] - p[a], p[c + 1] - p[a + 1], p[c + 2] - p[a + 2]]
    const f = [u[1] * v[2] - u[2] * v[1], u[2] * v[0] - u[0] * v[2], u[0] * v[1] - u[1] * v[0]]
    for (const o of [a, b, c]) for (let d = 0; d < 3; d++) nrm[o + d] += f[d]
  }
  for (let i = 0; i < nrm.length; i += 3) {
    const l = Math.hypot(nrm[i], nrm[i + 1], nrm[i + 2]) || 1
    nrm[i] /= l
    nrm[i + 1] /= l
    nrm[i + 2] /= l
  }
  return nrm
}

describe('§8.7 #3: the torso / arm seam', () => {
  it('bakes every muscle on one skin mesh only: no fibre line crosses a seam', () => {
    const comp = components(pos.length / 3, index)
    const meshOf = new Map<number, Set<number>>()
    for (let i = 0; i < pos.length / 3; i++) {
      for (let s = 0; s < SLOTS; s++) {
        if (S.w(i, s) <= 0) continue
        const set = meshOf.get(S.id(i, s)) ?? new Set<number>()
        set.add(comp[i])
        meshOf.set(S.id(i, s), set)
      }
    }
    expect(meshOf.size).toBe(SIDES_BAKED)
    // a muscle with a patch (`MuscleDef.patch`: the gluteus maximus on the top of the leg's skin, which
    // comes out at the back of the hip only as it flexes) is on two meshes, the patch's own and the sheet's
    for (const [id, set] of meshOf) expect(set.size, nameOf(id)).toBe(defOfId(id)?.patch ? 2 : 1)
  })

  it('lets the neighbouring mesh cover only a small part of a muscle, near its outline (bind pose and bench bottom)', () => {
    const comp = components(pos.length / 3, index)
    const sizes = anatomySheetSizes()
    const clip = getClip('barbell-bench-press')!
    let bottom = 0
    let deepest = -Infinity
    for (let i = 0; i <= 48; i++) {
      const e = evaluateClip(clip, i / 48).solved.angles.lElbow
      if (e > deepest) {
        deepest = e
        bottom = i / 48
      }
    }
    // today's values (vertices inside the outline that another mesh covers by more than 1 mm, and the
    // farthest of them from the outline): the arm's dome sinks into the torso at the shoulder, over
    // the deltoid's and the triceps' origins and the pec's axillary end; the head's mesh sinks into the
    // nape over the trapezius' origin; the arm hanging at the side lies against the chest wall over the
    // serratus' digitations (the muscle shows once the arm is raised: 3 % at the bench bottom) and
    // touches the latissimus at the posterior axillary fold
    const LIMIT: Record<string, { share: number; reach: number }> = {
      deltoid: { share: 0.05, reach: 0.03 },
      'pectoralis-major': { share: 0.06, reach: 0.05 },
      'triceps-brachii': { share: 0.1, reach: 0.03 },
      'quadriceps-femoris': { share: 0, reach: 0 },
      'vastus-intermedius': { share: 0, reach: 0 },
      trapezius: { share: 0.05, reach: 0.03 },
      rhomboids: { share: 0, reach: 0 },
      'rotator-cuff': { share: 0, reach: 0 },
      'teres-major': { share: 0, reach: 0 },
      'latissimus-dorsi': { share: 0.01, reach: 0.012 },
      'serratus-anterior': { share: 0.2, reach: 0.09 },
      // P5b: the trunk and the hip lie on the torso's own mesh and the leg's sheets stop where the leg's
      // skin comes out of the torso, so none is hidden by the seam. At the bind pose the inner thighs
      // touch: the other leg covers half of the adductor longus and of the gracilis below the groin, and
      // the edge of the sartorius where it crosses to the medial side
      'rectus-abdominis': { share: 0, reach: 0 },
      'external-oblique': { share: 0, reach: 0 },
      'internal-oblique': { share: 0, reach: 0 },
      'erector-spinae': { share: 0, reach: 0 },
      'quadratus-lumborum': { share: 0, reach: 0 },
      // the patch on the leg's skin lies under the torso's buttock at the bind pose, by design (it is
      // there for the flexed hip); the sheet on the torso's skin is never hidden
      'gluteus-maximus': { share: 0.16, reach: 0.2 },
      'gluteus-medius': { share: 0, reach: 0 },
      'gluteus-minimus': { share: 0, reach: 0 },
      iliopsoas: { share: 0, reach: 0 },
      'tensor-fasciae-latae': { share: 0, reach: 0 },
      sartorius: { share: 0.02, reach: 0.01 },
      'adductor-longus': { share: 0.55, reach: 0.035 },
      gracilis: { share: 0.53, reach: 0.016 },
      'adductor-magnus': { share: 0, reach: 0 },
      hamstrings: { share: 0, reach: 0 },
      'biceps-femoris-short': { share: 0, reach: 0 },
      gastrocnemius: { share: 0, reach: 0 },
      soleus: { share: 0, reach: 0 },
      'tibialis-anterior': { share: 0, reach: 0 },
      // P5c: the arm's own sheets. At the bind pose the torso's anterior axillary fold lies in front of
      // the upper inner arm, over the short head of the biceps and the inner edge of the brachialis where
      // they run up toward the axilla (the pectoralis major's lower border covers them there in the body
      // too); with the arm out (the bench bottom) nothing covers them
      'biceps-brachii': { share: 0.11, reach: 0.025 },
      brachialis: { share: 0.07, reach: 0.03 },
      brachioradialis: { share: 0, reach: 0 },
      'forearm-flexors': { share: 0, reach: 0 },
      'forearm-extensors': { share: 0, reach: 0 },
    }
    for (const pose of [REST_POSE, evaluateClip(clip, bottom).solved]) {
      const P = skinned(pose)
      const N = vertexNormals(P, index)
      const cell = 0.02
      const key = (x: number, y: number, z: number) => `${Math.floor(x / cell)},${Math.floor(y / cell)},${Math.floor(z / cell)}`
      const grid = new Map<string, number[]>()
      for (let i = 0; i < P.length / 3; i++) {
        const k = key(P[i * 3], P[i * 3 + 1], P[i * 3 + 2])
        const l = grid.get(k)
        if (l) l.push(i)
        else grid.set(k, [i])
      }
      const stats = new Map<number, { inside: number; hidden: number; reach: number }>()
      for (let i = 0; i < P.length / 3; i++) {
        for (let s = 0; s < SLOTS; s++) {
          const u = S.u(i, s)
          const v = S.v(i, s)
          if (S.w(i, s) < 0.99 || u < 0.02 || u > 0.98 || v < 0.02 || v > 0.98) continue
          const id = S.id(i, s)
          const st = stats.get(id) ?? { inside: 0, hidden: 0, reach: 0 }
          stats.set(id, st)
          st.inside++
          const [px, py, pz] = [P[i * 3], P[i * 3 + 1], P[i * 3 + 2]]
          const [nx, ny, nz] = [N[i * 3], N[i * 3 + 1], N[i * 3 + 2]]
          let h = -Infinity
          for (let dx = -1; dx <= 1; dx++)
            for (let dy = -1; dy <= 1; dy++)
              for (let dz = -1; dz <= 1; dz++) {
                for (const j of grid.get(`${Math.floor(px / cell) + dx},${Math.floor(py / cell) + dy},${Math.floor(pz / cell) + dz}`) ?? []) {
                  if (comp[j] === comp[i]) continue
                  const q = [P[j * 3] - px, P[j * 3 + 1] - py, P[j * 3 + 2] - pz]
                  const hh = q[0] * nx + q[1] * ny + q[2] * nz
                  const lateral = Math.sqrt(Math.max(0, q[0] ** 2 + q[1] ** 2 + q[2] ** 2 - hh * hh))
                  if (lateral < 0.008) h = Math.max(h, hh)
                }
              }
          if (h > 0.001) {
            st.hidden++
            const sz = sizes.get(id)!
            st.reach = Math.max(st.reach, Math.min(u * sz.width, (1 - u) * sz.width, v * sz.length, (1 - v) * sz.length))
          }
        }
      }
      expect(stats.size).toBe(SIDES_BAKED)
      for (const [id, st] of stats) {
        const lim = LIMIT[defOfId(id)!.id]
        expect(st.hidden / st.inside, `${nameOf(id)} share`).toBeLessThanOrEqual(lim.share)
        expect(st.reach, `${nameOf(id)} reach`).toBeLessThanOrEqual(lim.reach)
      }
    }
  })
})
