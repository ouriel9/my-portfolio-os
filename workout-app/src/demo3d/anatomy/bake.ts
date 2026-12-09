/**
 * The bind-time bake ([ana §4.2] steps 3–5, V3-SPEC §8.1): every skin vertex over a muscle gets the
 * muscle's (u, v), and the belly profile becomes relief.
 *
 * 1. `candidatesAt` projects one vertex onto each nearby sheet: a coarse 9 × 9 search, a walk on the
 *    sample grid, then the exact closest point on the 8 triangles around the best sample. A vertex is
 *    accepted when it lies within `NORMAL_TOL` of the sheet along its normal and faces the same way
 *    (so the front muscle never paints the back). Just outside the outline (`HALO`) a vertex keeps an
 *    extrapolated (u, v) with a weight that falls to 0 over `BAND`, so the shader draws the border
 *    per pixel where the interpolated u or v crosses 0 or 1.
 * 2. `reliefAt` turns the belly profile into a displacement along the normal.
 * 3. `assignSlots` runs once over the whole geometry: each vertex keeps two muscles in two slots, and
 *    a muscle always uses the same slot (a two-colouring of the muscles that touch, in id order), so
 *    neighbouring vertices never swap muscles between slots and interpolation never blends one
 *    muscle's (u, v) with another's. Empty slots borrow the neighbour's muscle with weight 0.
 *
 * Pure maths over plain arrays: the geometry builder (`rig/body.ts`) calls it per body part.
 */
import { type V3, cross, dot, sub } from '../rig/math'
import { type AnatSegment, type MuscleDef, type SkinPart, bandsOf } from '@/data/anatomy/muscles'
import { type Sheet, sampleIndex } from './sheet'

/** Max distance between the skin and the sheet along the sheet normal (metres). */
export const NORMAL_TOL = 0.045
/** Vertices this far outside the outline still get (u, v), with weight 0 beyond `BAND`. */
export const HALO = 0.03
/** Width of the soft weight falloff outside the outline (metres). */
export const BAND = 0.012
/** Minimum cosine between the vertex normal and the sheet normal. */
export const MIN_FACING = 0.2
/** Candidates kept per vertex before the slots are filled. */
export const MAX_CANDIDATES = 3
/** Farthest a sheet sample can be from a vertex that still gets a candidate (tolerances + grid). */
const REACH = Math.hypot(NORMAL_TOL, HALO) + 0.015

export interface Candidate {
  id: number
  u: number
  v: number
  /** 1 inside the outline, falling to 0 over `BAND` outside. */
  w: number
  /** 1 inside the outline, falling to 0 within `COVER_EDGE` outside (where a covered muscle reappears). */
  inside: number
  /**
   * 0 … 1: how far this muscle runs under its covering muscle here (`MuscleDef.covered` with `by` only).
   * It removes the relief only: the weight stays, and the shader puts the covering muscle on top per
   * pixel inside that muscle's own outline, so the border between them is the cover's anti-aliased
   * outline rather than a weight ramp across whole triangles (a pale, stair-stepped seam).
   */
  under: number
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

/**
 * Project a point onto the sampled sheet. Extrapolates (u, v) outside the outline. With `maxDist`,
 * returns null early when the nearest sample is farther than that (no exact projection needed).
 */
export function projectOnSheet(s: Sheet, p: V3, maxDist?: number): Projection | null {
  const { nu, nv } = s
  // coarse search
  let bi = 0
  let bj = 0
  let best = Infinity
  const su = Math.max(1, Math.round((nu - 1) / 8))
  const sv = Math.max(1, Math.round((nv - 1) / 8))
  for (let i = 0; i < nu; i += su) {
    for (let j = 0; j < nv; j += sv) {
      const d = d2(s, i, j, p)
      if (d < best) {
        best = d
        bi = i
        bj = j
      }
    }
  }
  // walk to the nearest sample
  for (let guard = 0; guard < nu + nv; guard++) {
    let ni = bi
    let nj = bj
    for (let di = -1; di <= 1; di++) {
      for (let dj = -1; dj <= 1; dj++) {
        const i = bi + di
        const j = bj + dj
        if ((di === 0 && dj === 0) || i < 0 || j < 0 || i >= nu || j >= nv) continue
        const d = d2(s, i, j, p)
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
  if (maxDist !== undefined && best > maxDist * maxDist) return null
  // exact closest point on the triangles of the four quads around the sample
  let bestD = Infinity
  let res: { tri: [number, number][]; bary: [number, number, number]; q: V3 } | null = null
  for (let qi = bi - 1; qi <= bi; qi++) {
    for (let qj = bj - 1; qj <= bj; qj++) {
      if (qi < 0 || qj < 0 || qi >= nu - 1 || qj >= nv - 1) continue
      const quads: [number, number][][] = [
        [
          [qi, qj],
          [qi + 1, qj],
          [qi + 1, qj + 1],
        ],
        [
          [qi, qj],
          [qi + 1, qj + 1],
          [qi, qj + 1],
        ],
      ]
      for (const tri of quads) {
        const A = at(s, tri[0][0], tri[0][1])
        const B = at(s, tri[1][0], tri[1][1])
        const C = at(s, tri[2][0], tri[2][1])
        const bary = closestBary(p, A, B, C)
        const q: V3 = [
          A[0] * bary[0] + B[0] * bary[1] + C[0] * bary[2],
          A[1] * bary[0] + B[1] * bary[1] + C[1] * bary[2],
          A[2] * bary[0] + B[2] * bary[1] + C[2] * bary[2],
        ]
        const dd = (q[0] - p[0]) ** 2 + (q[1] - p[1]) ** 2 + (q[2] - p[2]) ** 2
        if (dd < bestD) {
          bestD = dd
          res = { tri, bary, q }
        }
      }
    }
  }
  const r = res!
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
export function candidatesAt(sheets: readonly Sheet[], p: V3, nrm: V3, part?: AnatSegment | null): Candidate[] {
  const out: Candidate[] = []
  const m = NORMAL_TOL + HALO
  const defOf = new Map<number, MuscleDef>()
  for (const s of sheets) {
    if (coveredOn(s.muscle.def, part) || !bakedOn(s.muscle.def, part)) continue
    if (
      p[0] < s.min[0] - m || p[0] > s.max[0] + m ||
      p[1] < s.min[1] - m || p[1] > s.max[1] + m ||
      p[2] < s.min[2] - m || p[2] > s.max[2] + m
    ) continue
    // the nearest sample is at most half a grid diagonal (~1 cm) farther than the exact closest point
    const pr = projectOnSheet(s, p, REACH)
    if (!pr || pr.overshoot > HALO) continue
    if (dot(nrm, pr.n) < MIN_FACING) continue
    const dn = dot(sub(p, pr.q), pr.n)
    // the normal distance alone (the overshoot is the tangential part)
    const normalDist = Math.sqrt(Math.max(0, pr.dist * pr.dist - pr.overshoot * pr.overshoot))
    if (normalDist > NORMAL_TOL) continue
    let w = pr.overshoot > 0 ? 1 - smooth01(pr.overshoot / BAND) : 1
    // weight 0 is kept: the halo's extrapolated (u, v) is what places the anti-aliased outline
    w *= 1 - coveredAt(s.muscle.def, pr.v)
    const inside = pr.overshoot > 0 ? 1 - smooth01(pr.overshoot / COVER_EDGE) : 1
    out.push({ id: s.muscle.id, u: pr.u, v: pr.v, w, inside, under: 0, dn })
    defOf.set(s.muscle.id, s.muscle.def)
  }
  // under a covering muscle (a `covered` entry without `v` or `seg`): no relief inside the cover's
  // outline, back right outside it (not across the cover's whole halo, which would leave a bare strip).
  // The weight stays: which of the two is drawn is decided per pixel (`under`).
  for (const c of out) {
    for (const cov of defOf.get(c.id)!.covered ?? []) {
      if (cov.v || cov.seg) continue
      const over = out.find((o) => o.id % 2 === c.id % 2 && defOf.get(o.id)!.id === cov.by)
      if (over) c.under = Math.max(c.under, over.inside)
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

/** Relief in metres along the normal for one candidate (none where it runs under a covering muscle). */
export function reliefAt(def: MuscleDef, c: Candidate): number {
  if (c.u < 0 || c.u > 1 || c.v < 0 || c.v > 1) return 0
  return bellyThickness(def, c.u, c.v) * c.w * (1 - (c.under ?? 0))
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

export interface SlotAttributes {
  /** Two muscle ids per vertex (slot 0, slot 1). */
  id: Float32Array
  /** Their weights. */
  w: Float32Array
  /** (u0, v0, u1, v1). */
  uv: Float32Array
  /** The slot each muscle id always uses. */
  slotOf: Map<number, 0 | 1>
  /** Muscles that touch but share a slot (more than two around one spot): the weaker is dropped there. */
  conflicts: [number, number][]
}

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

export function assignSlots(store: CandidateStore, index: ArrayLike<number>): SlotAttributes {
  const n = store.count
  const active = new Uint8Array(n)
  for (let i = 0; i < n; i++) if (store.list[i]) active[i] = 1
  // the dilation reaches two rings out: neighbours are needed up to there
  const grown = growMask(active, index, 2)
  const adj = adjacency(n, index, grown)
  // the vertices the slots and the dilation can touch
  const near: number[] = []
  for (let i = 0; i < n; i++) if (grown[i]) near.push(i)
  // muscles that touch: at one vertex, or across an edge (ids are small: a flat matrix)
  let maxId = 0
  for (let i = 0; i < n; i++) for (const x of store.list[i] ?? []) maxId = Math.max(maxId, x.id)
  const M = maxId + 1
  const touch = new Uint8Array(M * M)
  const present = new Uint8Array(M)
  for (const i of near) {
    const c = store.list[i]
    if (!c) continue
    for (const x of c) {
      present[x.id] = 1
      for (const y of c) touch[x.id * M + y.id] = 1
      for (const j of adj[i]) {
        const cj = store.list[j]
        if (cj) for (const y of cj) touch[x.id * M + y.id] = touch[y.id * M + x.id] = 1
      }
    }
  }
  // greedy two-colouring in id order
  const slotOf = new Map<number, 0 | 1>()
  const conflicts: [number, number][] = []
  for (let id = 0; id < M; id++) {
    if (!present[id]) continue
    const used = new Set<number>()
    for (let o = 0; o < M; o++) if (o !== id && touch[id * M + o] && slotOf.has(o)) used.add(slotOf.get(o)!)
    const s: 0 | 1 = !used.has(0) ? 0 : !used.has(1) ? 1 : 0
    if (used.has(0) && used.has(1)) for (let o = 0; o < M; o++) if (o !== id && touch[id * M + o] && slotOf.get(o) === 0) conflicts.push([o, id])
    slotOf.set(id, s)
  }
  const id = new Float32Array(n * 2)
  const w = new Float32Array(n * 2)
  const uv = new Float32Array(n * 4)
  const filled = new Uint8Array(n * 2)
  for (const i of near) {
    for (const c of store.list[i] ?? []) {
      const s = slotOf.get(c.id)!
      if (filled[i * 2 + s]) continue // a stronger muscle of the same slot is already here
      filled[i * 2 + s] = 1
      id[i * 2 + s] = c.id
      w[i * 2 + s] = c.w
      uv[i * 4 + s * 2] = c.u
      uv[i * 4 + s * 2 + 1] = c.v
    }
  }
  // dilate: an empty slot next to a filled one borrows that muscle (weight 0), two rings
  for (let ring = 0; ring < 2; ring++) {
    const add: [number, number, number][] = []
    for (const i of near) {
      for (let s = 0; s < 2; s++) {
        if (filled[i * 2 + s]) continue
        for (const j of adj[i]) {
          if (filled[j * 2 + s]) {
            add.push([i, s, j])
            break
          }
        }
      }
    }
    for (const [i, s, j] of add) {
      filled[i * 2 + s] = 2
      id[i * 2 + s] = id[j * 2 + s]
      w[i * 2 + s] = 0
      uv[i * 4 + s * 2] = uv[j * 4 + s * 2]
      uv[i * 4 + s * 2 + 1] = uv[j * 4 + s * 2 + 1]
    }
  }
  return { id, w, uv, slotOf, conflicts }
}

/** Unit normal of a triangle (for tests and the fibre-direction check). */
export const triNormal = (a: V3, b: V3, c: V3): V3 => {
  const n = cross(sub(b, a), sub(c, a))
  const l = Math.hypot(n[0], n[1], n[2]) || 1
  return [n[0] / l, n[1] / l, n[2] / l]
}
