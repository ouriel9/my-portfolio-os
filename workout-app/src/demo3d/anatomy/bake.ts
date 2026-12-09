/**
 * The bind-time bake ([ana §4.2] steps 3–5, V3-SPEC §8.1): every skin vertex over a muscle gets the
 * muscle's (u, v), and the belly profile becomes relief.
 *
 * 1. `candidatesAt` projects one vertex onto each nearby sheet: a coarse 9 × 9 search, a walk on the
 *    sample grid (checked against the whole outline when it stops where the outline converges on
 *    itself), then the exact closest point on the triangles around the best sample. A vertex is
 *    accepted when it lies within `NORMAL_TOL` of the sheet along its normal and faces the same way
 *    (so the front muscle never paints the back). Just outside the outline (`HALO`) a vertex keeps an
 *    extrapolated (u, v) with a weight that falls to 0 over `BAND`, so the shader draws the border
 *    per pixel where the interpolated u or v crosses 0 or 1.
 * 2. `reliefAt` turns the belly profile into a displacement along the normal.
 * 3. `assignSlots` runs once over the whole geometry: each vertex keeps up to four muscles in four
 *    slots (the ones a triangle around it can draw), and a muscle always uses the same slot (an exact
 *    colouring of the muscles needed together), so neighbouring vertices never swap muscles between
 *    slots and interpolation never blends one muscle's (u, v) with another's. Empty slots borrow the
 *    neighbour's muscle with weight 0, and where the halos of two muscles of one slot still meet in a
 *    triangle, its halo corners lose their weight. The slots are packed into 24 bytes per vertex.
 *
 * Pure maths over plain arrays: the geometry builder (`rig/body.ts`) calls it per body part.
 */
import { type V3, cross, dot, sub } from '../rig/math'
import { type AnatSegment, type MuscleDef, type SkinPart, bandsOf } from '@/data/anatomy/muscles'
import { type Sheet, sampleIndex, samplePos } from './sheet'

/** Max distance between the skin and the sheet along the sheet normal (metres). */
export const NORMAL_TOL = 0.045
/**
 * Vertices this far outside the outline still get (u, v), with weight 0 beyond `BAND`: at least the
 * longest skin edge next to a drawn vertex (about 3.5 cm across the back's midline), so the far end of
 * every such edge holds a real extrapolated (u, v) and the border is drawn where u or v crosses 0 or 1,
 * not where a borrowed weight fades.
 */
export const HALO = 0.04
/** Width of the soft weight falloff outside the outline (metres). */
export const BAND = 0.012
/** Minimum cosine between the vertex normal and the sheet normal. */
export const MIN_FACING = 0.2
/** Candidates kept per vertex before the slots are filled (the slots keep the ones needed there). */
export const MAX_CANDIDATES = 6
/** Farthest a sheet sample can be from a vertex that still gets a candidate (tolerances + grid). */
const REACH = Math.hypot(NORMAL_TOL, HALO) + 0.015
/** How far past a patch's inner edge (in the patch's own u or v) its value leaves the muscle's 0 … 1. */
export const PATCH_EDGE = 0.01

/**
 * A patch's u or v (0 … 1 on the patch) in the muscle's range [a, b] (`MuscleDef.patch`). Past an edge
 * that lies inside the muscle (a or b strictly between 0 and 1: where the patch ends under the other
 * skin, not the muscle's outline) the value leaves 0 … 1 within `PATCH_EDGE`, so the shader's
 * anti-aliased outline ends the patch there, instead of a weight fading across whole triangles (blocks
 * along the edge). Past an edge that is the muscle's outline: the plain extrapolation.
 */
export function patchCoord(x: number, range: readonly [number, number]): number {
  const [a, b] = range
  const lin = a + x * (b - a)
  if (x >= 0 && x <= 1) return lin
  const end = x < 0 ? a : b
  if (end <= 0 || end >= 1) return lin
  // the way the value moves going out past this edge, and the bound of 0 … 1 it reaches
  const bound = (x < 0 ? a - b : b - a) > 0 ? 1 : 0
  const out = x < 0 ? -x : x - 1
  return end + ((bound - end) * out) / PATCH_EDGE
}

export interface Candidate {
  id: number
  u: number
  v: number
  /** 1 inside the outline, falling to 0 over `BAND` outside. */
  w: number
  /** 1 inside the outline, falling to 0 within `COVER_EDGE` outside (where a covered muscle reappears). */
  inside: number
  /**
   * 0 … 1: how far this muscle is pressed under its covering muscle here (`MuscleDef.covered` with `by`
   * only): the cover's own belly profile, 0 at the cover's outline and 1 where its belly peaks. It
   * flattens the relief only: the weight stays, and the shader puts the covering muscle on top per
   * pixel inside that muscle's own outline, so the border between them is the cover's anti-aliased
   * outline rather than a weight ramp across whole triangles (a pale, stair-stepped seam).
   */
  under: number
  /**
   * The covering muscle's own relief here (metres): what is left of this muscle's relief lies under it,
   * so the skin runs on smoothly across the cover's outline instead of dropping from one belly to the
   * other's thin border (a crease the lighting picks out as a crack).
   */
  onTop?: number
  /** On a patch of the sheet (`MuscleDef.patch`): drawn, with no relief. */
  flat?: boolean
  /** Signed distance from the sheet along its normal (+ = outside), metres. */
  dn: number
}

/* ───────────────────────── closest point on a triangle ───────────────────────── */

/** Closest point on triangle abc to p (Ericson, Real-Time Collision Detection 5.1.5), as barycentrics. */
export function closestBary(p: V3, a: V3, b: V3, c: V3): [number, number, number] {
  const ab = sub(b, a)
  const ac = sub(c, a)
  const ap = sub(p, a)
  const d1 = dot(ab, ap)
  const d2 = dot(ac, ap)
  if (d1 <= 0 && d2 <= 0) return [1, 0, 0]
  const bp = sub(p, b)
  const d3 = dot(ab, bp)
  const d4 = dot(ac, bp)
  if (d3 >= 0 && d4 <= d3) return [0, 1, 0]
  const vc = d1 * d4 - d3 * d2
  if (vc <= 0 && d1 >= 0 && d3 <= 0) {
    const v = d1 / (d1 - d3)
    return [1 - v, v, 0]
  }
  const cp = sub(p, c)
  const d5 = dot(ab, cp)
  const d6 = dot(ac, cp)
  if (d6 >= 0 && d5 <= d6) return [0, 0, 1]
  const vb = d5 * d2 - d1 * d6
  if (vb <= 0 && d2 >= 0 && d6 <= 0) {
    const w = d2 / (d2 - d6)
    return [1 - w, 0, w]
  }
  const va = d3 * d6 - d5 * d4
  if (va <= 0 && d4 - d3 >= 0 && d5 - d6 >= 0) {
    const w = (d4 - d3) / (d4 - d3 + (d5 - d6))
    return [0, 1 - w, w]
  }
  const denom = 1 / (va + vb + vc)
  const v = vb * denom
  const w = vc * denom
  return [1 - v - w, v, w]
}

/** Scratch output of `closestBaryAt`. */
const BARY = new Float64Array(3)
const setBary = (a: number, b: number, c: number) => {
  BARY[0] = a
  BARY[1] = b
  BARY[2] = c
}
/**
 * `closestBary` on three samples of a flat position array (offsets ka, kb, kc), into `BARY`: the same
 * arithmetic in the same order, without allocating.
 */
function closestBaryAt(px: number, py: number, pz: number, pos: ArrayLike<number>, ka: number, kb: number, kc: number): void {
  const ax = pos[ka]
  const ay = pos[ka + 1]
  const az = pos[ka + 2]
  const bx = pos[kb]
  const by = pos[kb + 1]
  const bz = pos[kb + 2]
  const cx = pos[kc]
  const cy = pos[kc + 1]
  const cz = pos[kc + 2]
  const abx = bx - ax
  const aby = by - ay
  const abz = bz - az
  const acx = cx - ax
  const acy = cy - ay
  const acz = cz - az
  const apx = px - ax
  const apy = py - ay
  const apz = pz - az
  const d1 = abx * apx + aby * apy + abz * apz
  const d2 = acx * apx + acy * apy + acz * apz
  if (d1 <= 0 && d2 <= 0) return setBary(1, 0, 0)
  const bpx = px - bx
  const bpy = py - by
  const bpz = pz - bz
  const d3 = abx * bpx + aby * bpy + abz * bpz
  const d4 = acx * bpx + acy * bpy + acz * bpz
  if (d3 >= 0 && d4 <= d3) return setBary(0, 1, 0)
  const vc = d1 * d4 - d3 * d2
  if (vc <= 0 && d1 >= 0 && d3 <= 0) {
    const v = d1 / (d1 - d3)
    return setBary(1 - v, v, 0)
  }
  const cpx = px - cx
  const cpy = py - cy
  const cpz = pz - cz
  const d5 = abx * cpx + aby * cpy + abz * cpz
  const d6 = acx * cpx + acy * cpy + acz * cpz
  if (d6 >= 0 && d5 <= d6) return setBary(0, 0, 1)
  const vb = d5 * d2 - d1 * d6
  if (vb <= 0 && d2 >= 0 && d6 <= 0) {
    const w = d2 / (d2 - d6)
    return setBary(1 - w, 0, w)
  }
  const va = d3 * d6 - d5 * d4
  if (va <= 0 && d4 - d3 >= 0 && d5 - d6 >= 0) {
    const w = (d4 - d3) / (d4 - d3 + (d5 - d6))
    return setBary(0, 1 - w, w)
  }
  const denom = 1 / (va + vb + vc)
  const v = vb * denom
  const w = vc * denom
  setBary(1 - v - w, v, w)
}

/** Barycentrics of p projected onto the plane of abc (not clamped: may be negative). */
function planeBary(p: V3, a: V3, b: V3, c: V3): [number, number, number] {
  const v0 = sub(b, a)
  const v1 = sub(c, a)
  const v2 = sub(p, a)
  const d00 = dot(v0, v0)
  const d01 = dot(v0, v1)
  const d11 = dot(v1, v1)
  const d20 = dot(v2, v0)
  const d21 = dot(v2, v1)
  const den = d00 * d11 - d01 * d01 || 1e-12
  const v = (d11 * d20 - d01 * d21) / den
  const w = (d00 * d21 - d01 * d20) / den
  return [1 - v - w, v, w]
}

const at = (s: Sheet, i: number, j: number): V3 => {
  const k = sampleIndex(s, i, j)
  return [s.pos[k], s.pos[k + 1], s.pos[k + 2]]
}
const d2 = (s: Sheet, i: number, j: number, p: V3) => {
  const k = sampleIndex(s, i, j)
  const x = s.pos[k] - p[0]
  const y = s.pos[k + 1] - p[1]
  const z = s.pos[k + 2] - p[2]
  return x * x + y * y + z * z
}

export interface Projection {
  u: number
  v: number
  /** Closest point on the sheet and its outward normal. */
  q: V3
  n: V3
  /** |p − q| and the metres outside the outline (0 inside). */
  dist: number
  overshoot: number
}

/** Outline samples less than this share of the outline's median spacing from a neighbour converge. */
const CONVERGED = 0.3
const convergedCache = new WeakMap<Sheet, Uint8Array>()
/**
 * The outline samples (by i · nv + j) in a stretch where the outline converges on itself: a fan's
 * insertion gathered into a point, where a sample sits closer to the next one than `CONVERGED` × the
 * outline's median spacing. Computed once per sheet.
 */
function convergedOutline(s: Sheet): Uint8Array {
  const hit = convergedCache.get(s)
  if (hit) return hit
  const { nu, nv } = s
  const ring: [number, number][] = []
  for (let i = 0; i < nu; i++) ring.push([i, 0])
  for (let j = 1; j < nv; j++) ring.push([nu - 1, j])
  for (let i = nu - 2; i >= 0; i--) ring.push([i, nv - 1])
  for (let j = nv - 2; j > 0; j--) ring.push([0, j])
  const gap = ring.map(([i, j], k) => {
    const [a, b] = ring[(k + 1) % ring.length]
    return Math.sqrt(d2(s, a, b, samplePos(s, i, j)))
  })
  const median = [...gap].sort((x, y) => x - y)[gap.length >> 1]
  const out = new Uint8Array(nu * nv)
  ring.forEach(([i, j], k) => {
    const before = gap[(k - 1 + ring.length) % ring.length]
    if (Math.min(before, gap[k]) < CONVERGED * median) out[i * nv + j] = 1
  })
  convergedCache.set(s, out)
  return out
}

/** The walk's state: the nearest sample so far and its squared distance (module scratch, no closures). */
const W = { bi: 0, bj: 0, best: Infinity }
/** Squared distance from (px, py, pz) to sample (i, j) of a flat position array. */
function sampleD2(pos: ArrayLike<number>, nv: number, i: number, j: number, px: number, py: number, pz: number): number {
  const k = (i * nv + j) * 3
  const x = pos[k] - px
  const y = pos[k + 1] - py
  const z = pos[k + 2] - pz
  return x * x + y * y + z * z
}
/** Take sample (i, j) when it is nearer than the best so far. */
function edgeSample(pos: ArrayLike<number>, nv: number, i: number, j: number, px: number, py: number, pz: number): void {
  const d = sampleD2(pos, nv, i, j, px, py, pz)
  if (d < W.best) {
    W.best = d
    W.bi = i
    W.bj = j
  }
}
/** Greedy descent on the sample grid from `W` to the nearest sample around it. */
function walkGrid(pos: ArrayLike<number>, nu: number, nv: number, px: number, py: number, pz: number): void {
  let { bi, bj, best } = W
  for (let guard = 0; guard < nu + nv; guard++) {
    let ni = bi
    let nj = bj
    for (let di = -1; di <= 1; di++) {
      for (let dj = -1; dj <= 1; dj++) {
        const i = bi + di
        const j = bj + dj
        if ((di === 0 && dj === 0) || i < 0 || j < 0 || i >= nu || j >= nv) continue
        const d = sampleD2(pos, nv, i, j, px, py, pz)
        if (d < best) {
          best = d
          ni = i
          nj = j
        }
      }
    }
    if (ni === bi && nj === bj) break
    bi = ni
    bj = nj
  }
  W.bi = bi
  W.bj = bj
  W.best = best
}
/** Quads tested and samples searched around in one refinement (at most 16 rounds of 4 quads). */
const TESTED = new Int32Array(64)
const VISITED = new Int32Array(16)
const seen = (a: Int32Array, n: number, key: number) => {
  for (let k = 0; k < n; k++) if (a[k] === key) return true
  return false
}

/**
 * Project a point onto the sampled sheet. Extrapolates (u, v) outside the outline. With `maxDist`,
 * returns null early when the nearest sample is farther than that (no exact projection needed).
 */
export function projectOnSheet(s: Sheet, p: V3, maxDist?: number): Projection | null {
  const { nu, nv } = s
  const pos = s.pos
  const [px, py, pz] = p
  // coarse search
  W.bi = 0
  W.bj = 0
  W.best = Infinity
  const su = Math.max(1, Math.round((nu - 1) / 8))
  const sv = Math.max(1, Math.round((nv - 1) / 8))
  for (let i = 0; i < nu; i += su) {
    for (let j = 0; j < nv; j += sv) {
      const d = sampleD2(pos, nv, i, j, px, py, pz)
      if (d < W.best) {
        W.best = d
        W.bi = i
        W.bj = j
      }
    }
  }
  // walk to the nearest sample
  walkGrid(pos, nu, nv, px, py, pz)
  // The walk is a greedy descent. Where a fan's fibres converge on a small insertion (the lower
  // trapezius on the tubercle of the spine of the scapula) the outline folds back on itself, and a walk
  // can stop in that converging end, centimetres from the nearest part of the outline: a point just
  // outside the outline then takes the far end's extrapolated (u, v) and the drawn border steps along
  // the skin's triangles. A walk that stops there is checked against every sample of the outline.
  if ((maxDist === undefined || W.best <= maxDist * maxDist) && convergedOutline(s)[W.bi * nv + W.bj]) {
    const b0 = W.best
    for (let i = 0; i < nu; i++) {
      edgeSample(pos, nv, i, 0, px, py, pz)
      edgeSample(pos, nv, i, nv - 1, px, py, pz)
    }
    for (let j = 1; j < nv - 1; j++) {
      edgeSample(pos, nv, 0, j, px, py, pz)
      edgeSample(pos, nv, nu - 1, j, px, py, pz)
    }
    if (W.best < b0) walkGrid(pos, nu, nv, px, py, pz)
  }
  const { bi, bj, best } = W
  if (maxDist !== undefined && best > maxDist * maxDist) return null
  // exact closest point on the triangles of the four quads around a sample, re-centred on the sample
  // nearest that point until it settles: on a skewed grid (long thin quads where a fan's fibres converge)
  // the nearest sample can sit a few quads away from the closest point of the sheet. A quad already
  // tested is skipped (it cannot beat the best it set), and the maths runs on scratch numbers.
  let bestD = Infinity
  let rq = -1
  let rt = 0
  let b0 = 0
  let b1 = 0
  let b2 = 0
  let qx = 0
  let qy = 0
  let qz = 0
  let nTested = 0
  let nVisited = 0
  let ci = bi
  let cj = bj
  for (let iter = 0; iter < 16; iter++) {
    VISITED[nVisited++] = ci * nv + cj
    for (let qi = ci - 1; qi <= ci; qi++) {
      for (let qj = cj - 1; qj <= cj; qj++) {
        if (qi < 0 || qj < 0 || qi >= nu - 1 || qj >= nv - 1) continue
        const key = qi * nv + qj
        if (seen(TESTED, nTested, key)) continue
        TESTED[nTested++] = key
        for (let t = 0; t < 2; t++) {
          // [qi, qj], [qi + 1, qj], [qi + 1, qj + 1]  or  [qi, qj], [qi + 1, qj + 1], [qi, qj + 1]
          const ka = key * 3
          const kb = t === 0 ? (key + nv) * 3 : (key + nv + 1) * 3
          const kc = t === 0 ? (key + nv + 1) * 3 : (key + 1) * 3
          closestBaryAt(px, py, pz, pos, ka, kb, kc)
          const x = pos[ka] * BARY[0] + pos[kb] * BARY[1] + pos[kc] * BARY[2]
          const y = pos[ka + 1] * BARY[0] + pos[kb + 1] * BARY[1] + pos[kc + 1] * BARY[2]
          const z = pos[ka + 2] * BARY[0] + pos[kb + 2] * BARY[1] + pos[kc + 2] * BARY[2]
          const dd = (x - px) ** 2 + (y - py) ** 2 + (z - pz) ** 2
          if (dd < bestD) {
            bestD = dd
            rq = key
            rt = t
            b0 = BARY[0]
            b1 = BARY[1]
            b2 = BARY[2]
            qx = x
            qy = y
            qz = z
          }
        }
      }
    }
    // the grid index of the closest point so far; stop once its sample has been searched around
    const qi = Math.floor(rq / nv)
    const qj = rq - qi * nv
    let fi = 0
    let fj = 0
    fi += b0 * qi
    fj += b0 * qj
    fi += b1 * (qi + 1)
    fj += b1 * (rt === 0 ? qj : qj + 1)
    fi += b2 * (rt === 0 ? qi + 1 : qi)
    fj += b2 * (qj + 1)
    const ni = Math.round(fi)
    const nj = Math.round(fj)
    if (seen(VISITED, nVisited, ni * nv + nj)) break
    ci = ni
    cj = nj
  }
  const qi0 = Math.floor(rq / nv)
  const qj0 = rq - qi0 * nv
  const tri: [number, number][] =
    rt === 0
      ? [
          [qi0, qj0],
          [qi0 + 1, qj0],
          [qi0 + 1, qj0 + 1],
        ]
      : [
          [qi0, qj0],
          [qi0 + 1, qj0 + 1],
          [qi0, qj0 + 1],
        ]
  const r = { tri, bary: [b0, b1, b2] as [number, number, number], q: [qx, qy, qz] as V3 }
  const uvOf = (b: [number, number, number]) => {
    let u = 0
    let v = 0
    for (let k = 0; k < 3; k++) {
      u += (b[k] * r.tri[k][0]) / (nu - 1)
      v += (b[k] * r.tri[k][1]) / (nv - 1)
    }
    return [u, v] as const
  }
  let [u, v] = uvOf(r.bary)
  // normal at q (barycentric blend of the sample normals)
  const n: [number, number, number] = [0, 0, 0]
  for (let k = 0; k < 3; k++) {
    const o = sampleIndex(s, r.tri[k][0], r.tri[k][1])
    n[0] += s.nrm[o] * r.bary[k]
    n[1] += s.nrm[o + 1] * r.bary[k]
    n[2] += s.nrm[o + 2] * r.bary[k]
  }
  const nl = Math.hypot(n[0], n[1], n[2]) || 1
  const nn: V3 = [n[0] / nl, n[1] / nl, n[2] / nl]
  // outside the outline: extrapolate (u, v) in the boundary triangle's plane
  const eps = 1e-6
  let overshoot = 0
  if (u <= eps || u >= 1 - eps || v <= eps || v >= 1 - eps) {
    const A = at(s, r.tri[0][0], r.tri[0][1])
    const B = at(s, r.tri[1][0], r.tri[1][1])
    const C = at(s, r.tri[2][0], r.tri[2][1])
    const pb = planeBary(p, A, B, C)
    const [eu, ev] = uvOf(pb)
    const pq: V3 = [
      A[0] * pb[0] + B[0] * pb[1] + C[0] * pb[2],
      A[1] * pb[0] + B[1] * pb[1] + C[1] * pb[2],
      A[2] * pb[0] + B[2] * pb[1] + C[2] * pb[2],
    ]
    overshoot = Math.hypot(pq[0] - r.q[0], pq[1] - r.q[1], pq[2] - r.q[2])
    if (overshoot > 1e-5) {
      u = eu
      v = ev
    } else overshoot = 0
  }
  if (overshoot === 0) {
    // inside the outline: (u, v) is in [0, 1] up to rounding
    u = Math.min(1, Math.max(0, u))
    v = Math.min(1, Math.max(0, v))
  }
  return { u, v, q: r.q, n: nn, dist: Math.sqrt(bestD), overshoot }
}

const smooth01 = (x: number) => {
  const t = Math.min(1, Math.max(0, x))
  return t * t * (3 - 2 * t)
}

/** Blend width (in v) where a sheet passes under a covering muscle. */
export const COVER_FADE = 0.03
/** Metres outside a covering muscle's outline over which the covered one comes back. */
export const COVER_EDGE = 0.004

/** Whether the muscle is covered on all of the skin of `part` (`MuscleDef.covered` with `seg`). */
export const coveredOn = (def: MuscleDef, part: AnatSegment | null | undefined): boolean =>
  !!part && !!def.covered?.some((c) => c.seg === part)

/** The skin mesh a geometry pass is (the torso pass has no segment). */
export const skinPartOf = (part: AnatSegment | null | undefined): SkinPart =>
  part === 'UpperArm' ? 'arm' : part === 'Thigh' ? 'leg' : 'torso'

/** Whether the muscle may be baked on this skin mesh (`MuscleDef.skin`). */
export const bakedOn = (def: MuscleDef, part: AnatSegment | null | undefined): boolean =>
  !def.skin || def.skin.includes(skinPartOf(part))

/** 0 … 1: how much of the sheet at `v` runs under another muscle (`MuscleDef.covered` with `v`). */
export function coveredAt(def: MuscleDef, v: number): number {
  let c = 0
  for (const r of def.covered ?? []) {
    if (!r.v) continue
    const [a, b] = r.v
    const lo = a <= 0 ? 1 : smooth01((v - a) / COVER_FADE + 0.5)
    const hi = b >= 1 ? 1 : smooth01((b - v) / COVER_FADE + 0.5)
    c = Math.max(c, Math.min(lo, hi))
  }
  return c
}

/** The muscles over one skin vertex (world position and normal, bind pose), strongest first. */
/** The sheets one skin pass can take and their boxes grown by the tolerances (cached per pass). */
interface PassSheets {
  sheets: Sheet[]
  /** Six numbers per sheet: min x, y, z then max x, y, z, grown by `NORMAL_TOL + HALO`. */
  box: Float64Array
}
const passCache = new WeakMap<readonly Sheet[], Map<string, PassSheets>>()
function passSheets(sheets: readonly Sheet[], part: AnatSegment | null | undefined): PassSheets {
  let byPart = passCache.get(sheets)
  if (!byPart) passCache.set(sheets, (byPart = new Map()))
  const key = part ?? ''
  let hit = byPart.get(key)
  if (!hit) {
    const m = NORMAL_TOL + HALO
    // a sheet's patches (`MuscleDef.patch`) are baked on their own skin, with the muscle's id
    const all = sheets.flatMap((s) => (s.patches ? [s, ...s.patches] : [s]))
    const list = all.filter((s) => !coveredOn(s.muscle.def, part) && bakedOn(s.muscle.def, part))
    const box = new Float64Array(list.length * 6)
    list.forEach((s, k) => {
      for (let a = 0; a < 3; a++) {
        box[k * 6 + a] = s.min[a] - m
        box[k * 6 + 3 + a] = s.max[a] + m
      }
    })
    byPart.set(key, (hit = { sheets: list, box }))
  }
  return hit
}

export function candidatesAt(sheets: readonly Sheet[], p: V3, nrm: V3, part?: AnatSegment | null): Candidate[] {
  const out: Candidate[] = []
  const { sheets: list, box } = passSheets(sheets, part)
  const [px, py, pz] = p
  let defOf: Map<number, MuscleDef> | null = null
  for (let k = 0; k < list.length; k++) {
    const b = k * 6
    if (px < box[b] || px > box[b + 3] || py < box[b + 1] || py > box[b + 4] || pz < box[b + 2] || pz > box[b + 5]) continue
    const s = list[k]
    // the nearest sample is at most half a grid diagonal (~1 cm) farther than the exact closest point
    const pr = projectOnSheet(s, p, REACH)
    if (!pr || pr.overshoot > HALO) continue
    if (dot(nrm, pr.n) < MIN_FACING) continue
    const dn = dot(sub(p, pr.q), pr.n)
    // the normal distance alone (the overshoot is the tangential part)
    const normalDist = Math.sqrt(Math.max(0, pr.dist * pr.dist - pr.overshoot * pr.overshoot))
    if (normalDist > NORMAL_TOL) continue
    let w = pr.overshoot > 0 ? 1 - smooth01(pr.overshoot / BAND) : 1
    // a patch's (u, v) land in the muscle's
    const map = s.uvMap
    const u = map ? patchCoord(pr.u, map.u) : pr.u
    const v = map ? patchCoord(pr.v, map.v) : pr.v
    // weight 0 is kept: the halo's extrapolated (u, v) is what places the anti-aliased outline
    w *= 1 - coveredAt(s.muscle.def, v)
    const inside = pr.overshoot > 0 ? 1 - smooth01(pr.overshoot / COVER_EDGE) : 1
    const c: Candidate = { id: s.muscle.id, u, v, w, inside, under: 0, dn }
    if (map) c.flat = true
    out.push(c)
    ;(defOf ??= new Map()).set(s.muscle.id, s.muscle.def)
  }
  if (!defOf) return out
  // under a covering muscle (a `covered` entry without `v` or `seg`): the relief flattens as the cover's
  // belly rises over it (none left where the cover peaks, all of it at the cover's outline and outside),
  // and the cover's relief stacks on what is left. The weight stays: which of the two is drawn is
  // decided per pixel (`under`).
  for (const c of out) {
    for (const cov of defOf.get(c.id)!.covered ?? []) {
      if (cov.v || cov.seg) continue
      const over = out.find((o) => o.id % 2 === c.id % 2 && defOf!.get(o.id)!.id === cov.by)
      if (!over) continue
      const odef = defOf.get(over.id)!
      const t = !over.flat && over.u >= 0 && over.u <= 1 && over.v >= 0 && over.v <= 1 ? bellyThickness(odef, over.u, over.v) * over.inside : 0
      c.under = Math.max(c.under, Math.min(1, t / peakThickness(odef)))
      c.onTop = Math.max(c.onTop ?? 0, t)
    }
  }
  out.sort((a, b) => b.w - a.w || Math.abs(a.dn) - Math.abs(b.dn))
  return out.slice(0, MAX_CANDIDATES)
}

/* ───────────────────────── relief ───────────────────────── */

/** A smooth bump on [a, b] peaking at `peak` (0 outside, 1 at the peak). */
function bump(x: number, a: number, b: number, peak: number): number {
  if (x <= a || x >= b) return 0
  const p = Math.min(b - 1e-6, Math.max(a + 1e-6, peak))
  const t = x < p ? (x - a) / (p - a) : (b - x) / (b - p)
  return Math.sin((Math.PI / 2) * t)
}

/** Belly profile 0 … 1 at (u, v): zero in the tendon zones and at the borders, 1 at the peak. */
export function bellyProfile(def: MuscleDef, u: number, v: number): number {
  const pv = bump(v, def.tendon.proximal, 1 - def.tendon.distal, def.belly.peakV)
  const pu = bump(u, 0, 1, def.belly.peakU ?? 0.5)
  return Math.pow(pu * pv, 0.6)
}

/** Width (in u) of the blend between two bands' bellies. */
const BAND_BLEND = 0.05

/**
 * Relief thickness in metres at (u, v). A whole-length region with its own `belly` (a head of the
 * quadriceps, a part of the deltoid) shapes its band: the bands blend smoothly into each other and dip
 * a little where they meet (the shallow groove between two heads), while the muscle's outer borders
 * and tendons fall to the skin.
 */
export function bellyThickness(def: MuscleDef, u: number, v: number): number {
  const bands = bandsOf(def).filter((b) => b.belly)
  if (!bands.length) return def.belly.thickness * bellyProfile(def, u, v)
  const outer = bump(u, 0, 1, 0.5)
  if (outer <= 0) return 0
  let sum = 0
  let wsum = 0
  for (const b of bands) {
    const lo = b.u[0] <= 0 ? 1 : smooth01((u - b.u[0]) / BAND_BLEND + 0.5)
    const hi = b.u[1] >= 1 ? 1 : smooth01((b.u[1] - u) / BAND_BLEND + 0.5)
    const w = lo * hi
    if (w <= 0) continue
    const bl = b.belly!
    const ul = (u - b.u[0]) / (b.u[1] - b.u[0])
    const pv = bump(v, def.tendon.proximal, 1 - def.tendon.distal, bl.peakV)
    const pu = 0.62 + 0.38 * bump(Math.min(1, Math.max(0, ul)), 0, 1, bl.peakU ?? 0.5)
    sum += w * bl.thickness * Math.pow(pv, 0.6) * pu
    wsum += w
  }
  return wsum > 0 ? (sum / wsum) * Math.pow(outer, 0.45) : 0
}

/** Relief in metres along the normal for one candidate (under a covering muscle: flattened, the cover on top). */
export function reliefAt(def: MuscleDef, c: Candidate): number {
  if (c.flat || c.u < 0 || c.u > 1 || c.v < 0 || c.v > 1) return 0
  const own = bellyThickness(def, c.u, c.v) * c.w * (1 - (c.under ?? 0))
  // under a cover: what is left of this belly, with the cover lying on it
  return own > 0 && c.onTop ? own + c.onTop : own
}

/** The thickest the muscle's relief gets (its own belly or its thickest band's), metres. */
export function peakThickness(def: MuscleDef): number {
  let t = def.belly.thickness
  for (const b of bandsOf(def)) if (b.belly) t = Math.max(t, b.belly.thickness)
  return t || 1
}

/* ───────────────────────── slots ───────────────────────── */

/** Per-vertex candidate store for the whole geometry (filled part by part). */
export class CandidateStore {
  readonly list: (Candidate[] | null)[] = []
  push(c: Candidate[] | null) {
    this.list.push(c && c.length ? c : null)
  }
  get count() {
    return this.list.length
  }
}

/** Muscle slots per vertex. */
export const SLOTS = 4
/** Range of the packed (u, v): the halo extrapolates past 0 … 1 (a narrow sheet by a lot). */
export const UV_MIN = -2
export const UV_MAX = 3
const UV_SCALE = 65535 / (UV_MAX - UV_MIN)
/** (u or v) → the 16-bit normalised value stored in the vertex attribute. */
export const encodeUV = (x: number): number => Math.round((Math.min(UV_MAX, Math.max(UV_MIN, x)) - UV_MIN) * UV_SCALE)
/** The stored 16-bit value → (u or v), as the vertex shader decodes it. */
export const decodeUV = (q: number): number => UV_MIN + q / UV_SCALE
/** Weight (0 … 1) → the 8-bit normalised value stored; only a full weight (inside the outline) stores 255. */
export const encodeW = (w: number): number => (w >= 1 ? 255 : Math.min(254, Math.round(Math.max(0, w) * 255)))

/**
 * The packed anatomy attributes, four slots per vertex (24 bytes):
 * - `aAnatId`   4 × uint8, the muscle id in each slot (read as a float in the shader);
 * - `aAnatW`    4 × uint8 normalised, the weights;
 * - `aAnatUV0`  4 × uint16 normalised, (u, v) of slots 0 and 1 over [UV_MIN, UV_MAX];
 * - `aAnatUV1`  4 × uint16 normalised, (u, v) of slots 2 and 3.
 */
export interface SlotAttributes {
  id: Uint8Array
  w: Uint8Array
  uv0: Uint16Array
  uv1: Uint16Array
  /** The slot each muscle id always uses. */
  slotOf: Map<number, number>
  /** Muscles that are needed at one vertex but share a slot (no colouring found): the weaker is dropped there. */
  conflicts: [number, number][]
  /** Vertices where more muscles are needed than there are slots. */
  overfull: number
}

/** Read access to the packed slots (tests, the tap pick, the dev overlay). */
export interface SlotView {
  count: number
  id(i: number, s: number): number
  w(i: number, s: number): number
  u(i: number, s: number): number
  v(i: number, s: number): number
}

/** A view of packed slot arrays (the geometry's attribute arrays or `SlotAttributes`). */
export function slotView(a: { id: ArrayLike<number>; w: ArrayLike<number>; uv0: ArrayLike<number>; uv1: ArrayLike<number> }): SlotView {
  const uvAt = (i: number, s: number, k: number) => decodeUV((s < 2 ? a.uv0 : a.uv1)[i * 4 + (s & 1) * 2 + k])
  return {
    count: a.id.length / SLOTS,
    id: (i, s) => a.id[i * SLOTS + s],
    w: (i, s) => a.w[i * SLOTS + s] / 255,
    u: (i, s) => uvAt(i, s, 0),
    v: (i, s) => uvAt(i, s, 1),
  }
}

/** The view of a geometry's anatomy attributes. */
export const geometrySlots = (attrs: Record<string, { array: ArrayLike<number> }>): SlotView =>
  slotView({ id: attrs.aAnatId.array, w: attrs.aAnatW.array, uv0: attrs.aAnatUV0.array, uv1: attrs.aAnatUV1.array })

const NONE: readonly number[] = []

/**
 * Vertex adjacency from a triangle index. With `mask`, only triangles that touch a masked vertex are
 * read (the rest of the body gets no neighbours: the slots only need the skin around the muscles).
 * Flat arrays (two passes: count, then fill) and a stamp for the duplicates: no per-vertex sets.
 */
export function adjacency(count: number, index: ArrayLike<number>, mask?: Uint8Array): (readonly number[])[] {
  const deg = new Uint32Array(count + 1)
  const take = (a: number, b: number, c: number) => !mask || mask[a] || mask[b] || mask[c]
  for (let t = 0; t + 2 < index.length; t += 3) {
    const a = index[t]
    const b = index[t + 1]
    const c = index[t + 2]
    if (!take(a, b, c)) continue
    deg[a] += 2
    deg[b] += 2
    deg[c] += 2
  }
  const start = new Uint32Array(count + 1)
  for (let i = 0; i < count; i++) start[i + 1] = start[i] + deg[i]
  const fill = start.slice(0, count)
  const nb = new Int32Array(start[count])
  for (let t = 0; t + 2 < index.length; t += 3) {
    const a = index[t]
    const b = index[t + 1]
    const c = index[t + 2]
    if (!take(a, b, c)) continue
    nb[fill[a]++] = b
    nb[fill[a]++] = c
    nb[fill[b]++] = a
    nb[fill[b]++] = c
    nb[fill[c]++] = a
    nb[fill[c]++] = b
  }
  const stamp = new Int32Array(count).fill(-1)
  const out: (readonly number[])[] = new Array(count)
  for (let i = 0; i < count; i++) {
    if (start[i] === start[i + 1]) {
      out[i] = NONE
      continue
    }
    const list: number[] = []
    for (let k = start[i]; k < start[i + 1]; k++) {
      const j = nb[k]
      if (stamp[j] === i) continue
      stamp[j] = i
      list.push(j)
    }
    out[i] = list
  }
  return out
}

/** Grow a vertex mask by `rings` triangle rings. */
export function growMask(mask: Uint8Array, index: ArrayLike<number>, rings: number): Uint8Array {
  let cur = mask
  for (let r = 0; r < rings; r++) {
    const next = cur.slice()
    for (let t = 0; t + 2 < index.length; t += 3) {
      const a = index[t]
      const b = index[t + 1]
      const c = index[t + 2]
      if (cur[a] || cur[b] || cur[c]) next[a] = next[b] = next[c] = 1
    }
    cur = next
  }
  return cur
}

/**
 * Colour the muscles that are needed together with at most `k` colours (exact: DSATUR order with
 * backtracking; the graph is a few dozen muscles). Returns null when no colouring exists.
 */
export function colourMuscles(ids: readonly number[], touch: (a: number, b: number) => boolean, k = SLOTS): Map<number, number> | null {
  const nb = new Map<number, number[]>(ids.map((a) => [a, ids.filter((b) => b !== a && touch(a, b))]))
  const colour = new Map<number, number>()
  let budget = 200000
  const pick = (): number | undefined => {
    // the uncoloured muscle with the most differently coloured neighbours, then the most neighbours, then the lowest id
    let best: number | undefined
    let bs = -1
    let bd = -1
    for (const a of ids) {
      if (colour.has(a)) continue
      const sat = new Set(nb.get(a)!.filter((b) => colour.has(b)).map((b) => colour.get(b))).size
      const deg = nb.get(a)!.length
      if (sat > bs || (sat === bs && deg > bd)) {
        best = a
        bs = sat
        bd = deg
      }
    }
    return best
  }
  const solve = (): boolean => {
    if (--budget < 0) return false
    const a = pick()
    if (a === undefined) return true
    const used = new Set(nb.get(a)!.map((b) => colour.get(b)))
    for (let c = 0; c < k; c++) {
      if (used.has(c)) continue
      colour.set(a, c)
      if (solve()) return true
      colour.delete(a)
    }
    return false
  }
  return solve() ? colour : null
}

/**
 * Fill the slots. A muscle is NEEDED at a vertex when the vertex, or a vertex that shares a triangle with
 * it, lies inside the muscle's outline with a weight (only there can a triangle around the vertex draw
 * the muscle, so only there must the slot hold it, with its extrapolated (u, v) just outside the outline
 * for the anti-aliased border). Muscles needed at one vertex must use different slots; each muscle
 * always uses the same slot (an exact colouring of that graph), so neighbouring vertices never swap
 * muscles between slots and interpolation never blends one muscle's (u, v) with another's. Empty slots
 * borrow the neighbour's muscle with weight 0 (two rings).
 */
export function assignSlots(store: CandidateStore, index: ArrayLike<number>): SlotAttributes {
  const n = store.count
  const active = new Uint8Array(n)
  for (let i = 0; i < n; i++) if (store.list[i]) active[i] = 1
  // the dilation reaches two rings out: neighbours are needed up to there
  const grown = growMask(active, index, 2)
  const adj = adjacency(n, index, grown)
  const near: number[] = []
  for (let i = 0; i < n; i++) if (grown[i]) near.push(i)
  // inside the outline, with a weight: the vertices where a muscle is drawn
  const core = (c: Candidate) => c.w > 0 && c.u >= 0 && c.u <= 1 && c.v >= 0 && c.v <= 1
  let maxId = 0
  for (let i = 0; i < n; i++) for (const x of store.list[i] ?? []) maxId = Math.max(maxId, x.id)
  const M = maxId + 1
  const coreAt: (number[] | null)[] = new Array(n).fill(null)
  for (const i of near) {
    const c = store.list[i]
    if (!c) continue
    let ids: number[] | null = null
    for (const x of c) if (core(x)) (ids ??= []).push(x.id)
    coreAt[i] = ids
  }
  // the needed muscles at each vertex (candidates whose core is in the closed one-ring), strongest first;
  // `mark[id] === i + 1` while vertex i is gathered
  const needed: (Candidate[] | null)[] = new Array(n).fill(null)
  const mark = new Int32Array(M)
  for (const i of near) {
    const c = store.list[i]
    if (!c) continue
    const stamp = i + 1
    let any = false
    for (const id of coreAt[i] ?? []) {
      mark[id] = stamp
      any = true
    }
    for (const j of adj[i]) {
      for (const id of coreAt[j] ?? []) {
        mark[id] = stamp
        any = true
      }
    }
    if (!any) continue
    const keep = c.filter((x) => mark[x.id] === stamp)
    if (keep.length) needed[i] = keep
  }
  const touch = new Uint8Array(M * M)
  const present = new Uint8Array(M)
  let overfull = 0
  for (const i of near) {
    const c = needed[i]
    if (!c) continue
    if (c.length > SLOTS) overfull++
    for (const x of c) {
      present[x.id] = 1
      for (const y of c) if (y.id !== x.id) touch[x.id * M + y.id] = 1
    }
  }
  const ids: number[] = []
  for (let id = 0; id < M; id++) if (present[id]) ids.push(id)
  const conflicts: [number, number][] = []
  let colour = colourMuscles(ids, (a, b) => touch[a * M + b] === 1)
  if (!colour) {
    // no exact colouring: greedy in id order, and the clashes are reported
    colour = new Map()
    for (const id of ids) {
      const used = new Set<number>()
      for (const o of ids) if (o !== id && touch[id * M + o] && colour.has(o)) used.add(colour.get(o)!)
      let s = 0
      while (s < SLOTS && used.has(s)) s++
      if (s === SLOTS) {
        s = 0
        for (const o of ids) if (o !== id && touch[id * M + o] && colour.get(o) === 0) conflicts.push([o, id])
      }
      colour.set(id, s)
    }
  }
  const slotOf = colour
  const id = new Uint8Array(n * SLOTS)
  const w = new Uint8Array(n * SLOTS)
  const uv0 = new Uint16Array(n * 4)
  const uv1 = new Uint16Array(n * 4)
  const setUV = (i: number, s: number, u: number, v: number) => {
    const a = s < 2 ? uv0 : uv1
    const o = i * 4 + (s & 1) * 2
    a[o] = encodeUV(u)
    a[o + 1] = encodeUV(v)
  }
  const filled = new Uint8Array(n * SLOTS)
  for (const i of near) {
    for (const c of needed[i] ?? []) {
      const s = slotOf.get(c.id)!
      if (filled[i * SLOTS + s]) continue // a stronger muscle of the same slot is already here
      filled[i * SLOTS + s] = 1
      id[i * SLOTS + s] = c.id
      w[i * SLOTS + s] = encodeW(c.w)
      setUV(i, s, c.u, c.v)
    }
  }
  // dilate: an empty slot next to a filled one borrows that muscle (weight 0), two rings
  for (let ring = 0; ring < 2; ring++) {
    // (vertex, slot, neighbour) triples
    const add: number[] = []
    for (const i of near) {
      for (let s = 0; s < SLOTS; s++) {
        if (filled[i * SLOTS + s]) continue
        for (const j of adj[i]) {
          if (filled[j * SLOTS + s]) {
            add.push(i, s, j)
            break
          }
        }
      }
    }
    for (let k = 0; k < add.length; k += 3) {
      const i = add[k]
      const s = add[k + 1]
      const j = add[k + 2]
      filled[i * SLOTS + s] = 2
      id[i * SLOTS + s] = id[j * SLOTS + s]
      w[i * SLOTS + s] = 0
      const a = s < 2 ? uv0 : uv1
      const o = i * 4 + (s & 1) * 2
      const oj = j * 4 + (s & 1) * 2
      a[o] = a[oj]
      a[o + 1] = a[oj + 1]
    }
  }
  // Two muscles of one slot still meet in a triangle where neither is needed (their halos touch, the
  // quadriceps' origin just under the gluteus maximus' patch): interpolation there blends one muscle's
  // (u, v) with the other's, lands inside 0 … 1, and draws whatever id lies between the two across the
  // triangle (pale blocks). Outside its outline a weight only shapes the anti-aliased border, and a
  // triangle around a vertex inside the outline always holds that muscle at all three corners, so the
  // weight is dropped at the halo corners of such triangles.
  const outside = (i: number, s: number) => {
    const a = s < 2 ? uv0 : uv1
    const o = i * 4 + (s & 1) * 2
    const u = decodeUV(a[o])
    const v = decodeUV(a[o + 1])
    return u < 0 || u > 1 || v < 0 || v > 1
  }
  for (let t = 0; t + 2 < index.length; t += 3) {
    const a = index[t]
    const b = index[t + 1]
    const c = index[t + 2]
    if (!grown[a] && !grown[b] && !grown[c]) continue
    for (let s = 0; s < SLOTS; s++) {
      const ia = id[a * SLOTS + s]
      if (ia === id[b * SLOTS + s] && ia === id[c * SLOTS + s]) continue
      if (outside(a, s)) w[a * SLOTS + s] = 0
      if (outside(b, s)) w[b * SLOTS + s] = 0
      if (outside(c, s)) w[c * SLOTS + s] = 0
    }
  }
  return { id, w, uv0, uv1, slotOf, conflicts, overfull }
}

/** Unit normal of a triangle (for tests and the fibre-direction check). */
export const triNormal = (a: V3, b: V3, c: V3): V3 => {
  const n = cross(sub(b, a), sub(c, a))
  const l = Math.hypot(n[0], n[1], n[2]) || 1
  return [n[0] / l, n[1] / l, n[2] / l]
}
