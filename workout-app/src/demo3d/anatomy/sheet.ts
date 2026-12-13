/**
 * Muscle sheets: a `MuscleDef` (src/data/anatomy/muscles.ts) resolved for one side and evaluated as a
 * surface S(u, v) in bind-pose world space ([ana §4.2] steps 1–2).
 *
 * For a given u, the fibre path F_u(v) is a centripetal Catmull-Rom curve through
 * origin(u) → via_k(u) → insertion(u), re-parameterised by arc length so v ∈ [0, 1]. The sheet is
 * sampled on a regular (u, v) grid; the bake (bake.ts) projects skin vertices onto that grid.
 *
 * Mirroring: definitions are written for the figure's left. The right side takes the mirror image
 * (x → −x) of every bind-pose point and re-expresses it in the right segment's frame, so the right
 * attachments then follow the right limb's own pose.
 */
import type { Attachment, AnatSegment, MuscleDef, MuscleLine, Vec3, WrapSurface } from '@/data/anatomy/muscles'
import { AXIAL_SEGMENTS, bandsOf } from '@/data/anatomy/muscles'
import type { RegionId } from '@/data/anatomy/regions'
import { type V3, add, cross, dist, dot, normalize, scale, sub, toLocal, toWorld } from '../rig/math'
import type { Side } from '../rig/pose'
import { type AnatSegmentId, type Frames, segFrame } from './scapula'

export type { AnatSegmentId, Frames }

/** The segment of an attachment for one side (a rig segment, or a scapula of the muscle layer). */
export function segmentOf(seg: AnatSegment, side: Side): AnatSegmentId {
  return (AXIAL_SEGMENTS.includes(seg) ? seg : `${side}${seg}`) as AnatSegmentId
}

/** An attachment resolved for one side: points in that side's segment frame (bind pose). */
export interface SideAttachment {
  seg: AnatSegmentId
  pts: V3[]
  /** u of each point, ascending 0 … 1. */
  u: number[]
}

/** Arc-length knots for a polyline. */
function arcKnots(pts: readonly Vec3[]): number[] {
  if (pts.length < 2) return pts.map(() => 0)
  const d = [0]
  for (let i = 1; i < pts.length; i++) d.push(d[i - 1] + dist(pts[i - 1], pts[i]))
  const total = d[d.length - 1] || 1
  return d.map((x) => x / total)
}

export function resolveAttachment(att: Attachment, side: Side, rest: Frames): SideAttachment {
  const u = att.u ? [...att.u] : arcKnots(att.pts)
  if (side === 'l') return { seg: segmentOf(att.seg, 'l'), pts: att.pts.map((p) => [p[0], p[1], p[2]] as V3), u }
  const fl = segFrame(rest, segmentOf(att.seg, 'l'))
  const segR = segmentOf(att.seg, 'r')
  const fr = segFrame(rest, segR)
  const pts = att.pts.map((p) => {
    const w = toWorld(fl, p)
    return toLocal(fr, [-w[0], w[1], w[2]])
  })
  return { seg: segR, pts, u }
}

/** Point on a polyline at parameter u (piecewise linear between the knots). */
export function polylineAt(pts: readonly V3[], knots: readonly number[], u: number): V3 {
  if (pts.length === 1) return pts[0]
  if (u <= knots[0]) return pts[0]
  const n = pts.length - 1
  if (u >= knots[n]) return pts[n]
  let i = 1
  while (knots[i] < u) i++
  const t = (u - knots[i - 1]) / (knots[i] - knots[i - 1] || 1)
  const a = pts[i - 1]
  const b = pts[i]
  return [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t, a[2] + (b[2] - a[2]) * t]
}

/** A line of action resolved for one side. */
export interface SideLine {
  origin: SideAttachment
  via: (SideAttachment & { wrap: boolean })[]
  insertion: SideAttachment
}

/** A wrap obstacle resolved for one side: centre and axis in that side's segment frame. */
export interface SideWrap {
  seg: AnatSegmentId
  kind: 'sphere' | 'cylinder'
  centre: V3
  radius: number
  axis: V3
}

/** A muscle resolved for one side, with its attachments in that side's segment frames. */
export interface SideMuscle extends SideLine {
  def: MuscleDef
  side: Side
  /** Numeric id (vertex attributes, texture tile). */
  id: number
  /** Regions with a line of action of their own (`MuscleRegion.line`). */
  lines: ReadonlyMap<RegionId, SideLine>
  /** Obstacles every computed line of this muscle wraps over (`MuscleDef.wrapSurfaces`). */
  wraps: readonly SideWrap[]
}

function resolveWrap(w: WrapSurface, side: Side, rest: Frames): SideWrap {
  const a = w.axis ?? [0, 1, 0]
  const [c, tip] = resolveAttachment({ seg: w.seg, pts: [w.centre, [w.centre[0] + a[0], w.centre[1] + a[1], w.centre[2] + a[2]]] }, side, rest).pts
  return { seg: segmentOf(w.seg, side), kind: w.kind, centre: c, radius: w.radius, axis: normalize(sub(tip, c)) }
}

function resolveLine(l: MuscleLine, side: Side, rest: Frames): SideLine {
  return {
    origin: resolveAttachment(l.origin, side, rest),
    via: (l.via ?? []).map((v) => ({ ...resolveAttachment(v, side, rest), wrap: v.wrap !== false })),
    insertion: resolveAttachment(l.insertion, side, rest),
  }
}

export function resolveMuscle(def: MuscleDef, side: Side, id: number, rest: Frames): SideMuscle {
  const lines = new Map<RegionId, SideLine>()
  for (const r of def.regions) if (r.line) lines.set(r.id, resolveLine(r.line, side, rest))
  const wraps = (def.wrapSurfaces ?? []).map((w) => resolveWrap(w, side, rest))
  return { def, side, id, ...resolveLine(def, side, rest), lines, wraps }
}

/** World point of a resolved attachment at u, for a set of frames (bind pose or a solved pose). */
export function attachmentAt(a: SideAttachment, frames: Frames, u: number): V3 {
  return toWorld(segFrame(frames, a.seg), polylineAt(a.pts, a.u, u))
}

/** Control points of the fibre at u: origin → via… → insertion (world, for these frames). */
export function fibreControls(m: SideLine, frames: Frames, u: number, wrapOnly = false): V3[] {
  const vias = wrapOnly ? m.via.filter((v) => v.wrap) : m.via
  return [attachmentAt(m.origin, frames, u), ...vias.map((v) => attachmentAt(v, frames, u)), attachmentAt(m.insertion, frames, u)]
}

/* ───────────────────────── centripetal Catmull-Rom ───────────────────────── */

/** Dense polyline through the control points (centripetal Catmull-Rom, alpha 0.5). */
export function catmullRom(ctrl: readonly V3[], perSpan = 24): V3[] {
  if (ctrl.length < 2) return [...ctrl]
  if (ctrl.length === 2) {
    const out: V3[] = []
    for (let i = 0; i <= perSpan; i++) {
      const t = i / perSpan
      out.push([
        ctrl[0][0] + (ctrl[1][0] - ctrl[0][0]) * t,
        ctrl[0][1] + (ctrl[1][1] - ctrl[0][1]) * t,
        ctrl[0][2] + (ctrl[1][2] - ctrl[0][2]) * t,
      ])
    }
    return out
  }
  const n = ctrl.length
  // phantom end points: reflections of the second and second-to-last points
  const p = [sub(scale(ctrl[0], 2), ctrl[1]), ...ctrl, sub(scale(ctrl[n - 1], 2), ctrl[n - 2])]
  const out: V3[] = [ctrl[0]]
  for (let s = 1; s < p.length - 2; s++) {
    const [p0, p1, p2, p3] = [p[s - 1], p[s], p[s + 1], p[s + 2]]
    const t0 = 0
    const t1 = t0 + Math.sqrt(Math.max(dist(p0, p1), 1e-9))
    const t2 = t1 + Math.sqrt(Math.max(dist(p1, p2), 1e-9))
    const t3 = t2 + Math.sqrt(Math.max(dist(p2, p3), 1e-9))
    for (let i = 1; i <= perSpan; i++) {
      const t = t1 + ((t2 - t1) * i) / perSpan
      const lerpT = (a: V3, b: V3, ta: number, tb: number): V3 => {
        const k = (t - ta) / (tb - ta)
        return [a[0] + (b[0] - a[0]) * k, a[1] + (b[1] - a[1]) * k, a[2] + (b[2] - a[2]) * k]
      }
      const a1 = lerpT(p0, p1, t0, t1)
      const a2 = lerpT(p1, p2, t1, t2)
      const a3 = lerpT(p2, p3, t2, t3)
      const b1 = lerpT(a1, a2, t0, t2)
      const b2 = lerpT(a2, a3, t1, t3)
      out.push(lerpT(b1, b2, t1, t2))
    }
  }
  return out
}

/** Resample a dense polyline at `count` points evenly spaced by arc length. Also returns its length. */
export function resampleByArc(line: readonly V3[], count: number): { pts: V3[]; length: number } {
  const cum = [0]
  for (let i = 1; i < line.length; i++) cum.push(cum[i - 1] + dist(line[i - 1], line[i]))
  const total = cum[cum.length - 1]
  const pts: V3[] = []
  let j = 1
  for (let k = 0; k < count; k++) {
    const s = (total * k) / (count - 1)
    while (j < line.length - 1 && cum[j] < s) j++
    const a = line[j - 1]
    const b = line[j]
    const seg = cum[j] - cum[j - 1] || 1
    const t = Math.min(1, Math.max(0, (s - cum[j - 1]) / seg))
    pts.push([a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t, a[2] + (b[2] - a[2]) * t])
  }
  return { pts, length: total }
}

/* ───────────────────────── the sampled sheet ───────────────────────── */

export const SHEET_NU = 33
export const SHEET_NV = 49

export interface Sheet {
  muscle: SideMuscle
  nu: number
  nv: number
  /** nu × nv × 3 world positions; sample (i, j) = u i/(nu−1), v j/(nv−1). */
  pos: Float64Array
  /** Outward unit normals at the samples. */
  nrm: Float64Array
  /** Bind-pose fibre length (mid u) and width (mid v), metres. */
  length: number
  width: number
  min: V3
  max: V3
  /** The pieces of the sheet on another skin mesh (`MuscleDef.patch`), each with its `uvMap`. */
  patches?: readonly Sheet[]
  /** A patch's (u, v) → the muscle's: where the patch's u = 0, 1 and v = 0, 1 land. */
  uvMap?: { u: readonly [number, number]; v: readonly [number, number] }
}

export const sampleIndex = (s: Sheet, i: number, j: number) => (i * s.nv + j) * 3
export const samplePos = (s: Sheet, i: number, j: number): V3 => {
  const k = sampleIndex(s, i, j)
  return [s.pos[k], s.pos[k + 1], s.pos[k + 2]]
}

/** Sample the sheet in bind-pose world space. */
export function buildSheet(m: SideMuscle, rest: Frames, nu = SHEET_NU, nv = SHEET_NV): Sheet {
  const pos = new Float64Array(nu * nv * 3)
  let length = 0
  for (let i = 0; i < nu; i++) {
    const u = i / (nu - 1)
    const { pts, length: L } = resampleByArc(catmullRom(fibreControls(m, rest, u)), nv)
    if (i === (nu - 1) >> 1) length = L
    for (let j = 0; j < nv; j++) pos.set(pts[j], (i * nv + j) * 3)
  }
  const s: Sheet = { muscle: m, nu, nv, pos, nrm: new Float64Array(nu * nv * 3), length, width: 0, min: [0, 0, 0], max: [0, 0, 0] }
  // width across u at mid v
  const jm = (nv - 1) >> 1
  let w = 0
  for (let i = 1; i < nu; i++) w += dist(samplePos(s, i - 1, jm), samplePos(s, i, jm))
  s.width = w
  // outward normals. A sheet on the trunk's skin only: away from the trunk's vertical centre line (through
  // the thorax origin), which is outward everywhere on the trunk and the neck, even where a sheet runs far
  // from the line between its attachment segments (the trapezius on the neck, the teres major). Any other
  // sheet: away from the bone line joining the two attachment segments' origins; when both start at the
  // same joint (girdle → upper arm, thigh → thigh), along the insertion segment's bone
  const trunk = m.def.skin?.length === 1 && m.def.skin[0] === 'torso' ? rest.thorax.o : null
  const a = segFrame(rest, m.origin.seg).o
  let ab = sub(segFrame(rest, m.insertion.seg).o, a)
  if (dot(ab, ab) < 1e-4) ab = scale(segFrame(rest, m.insertion.seg).y, 0.6)
  const abLen2 = Math.max(dot(ab, ab), 1e-9)
  const min: [number, number, number] = [Infinity, Infinity, Infinity]
  const max: [number, number, number] = [-Infinity, -Infinity, -Infinity]
  for (let i = 0; i < nu; i++) {
    for (let j = 0; j < nv; j++) {
      const p = samplePos(s, i, j)
      const du = sub(samplePos(s, Math.min(nu - 1, i + 1), j), samplePos(s, Math.max(0, i - 1), j))
      const dv = sub(samplePos(s, i, Math.min(nv - 1, j + 1)), samplePos(s, i, Math.max(0, j - 1)))
      let n = normalize(cross(du, dv))
      let out: V3
      if (trunk) out = [p[0] - trunk[0], 0, p[2] - trunk[2]]
      else {
        const t = Math.min(1, Math.max(0, dot(sub(p, a), ab) / abLen2))
        out = sub(p, add(a, scale(ab, t)))
      }
      if (dot(n, out) < 0) n = [-n[0], -n[1], -n[2]]
      s.nrm.set(n, sampleIndex(s, i, j))
      for (let k = 0; k < 3; k++) {
        if (p[k] < min[k]) min[k] = p[k]
        if (p[k] > max[k]) max[k] = p[k]
      }
    }
  }
  s.min = min
  s.max = max
  return s
}

/**
 * The right side's sheet as the mirror image of the left one's (x → −x). The bind pose is symmetric
 * and the right attachments are the mirror images of the left ones (`resolveAttachment`), so this is
 * the sheet `buildSheet` would sample for the right side, in half the time.
 */
export function mirrorSheet(left: Sheet, right: SideMuscle): Sheet {
  const pos = left.pos.slice()
  const nrm = left.nrm.slice()
  for (let k = 0; k < pos.length; k += 3) {
    pos[k] = -pos[k]
    nrm[k] = -nrm[k]
  }
  return {
    ...left,
    muscle: right,
    pos,
    nrm,
    min: [-left.max[0], left.min[1], left.min[2]],
    max: [-left.min[0], left.max[1], left.max[2]],
  }
}

/**
 * The patch's definition (`MuscleDef.patch`) as a muscle of its own: the patch's attachments and skin,
 * everything else the muscle's (one object per definition, so both sides share it).
 */
const patchDefs = new WeakMap<MuscleDef, MuscleDef>()
export function patchDef(def: MuscleDef): MuscleDef | null {
  const p = def.patch
  if (!p) return null
  let d = patchDefs.get(def)
  if (!d) {
    d = { ...def, skin: [p.skin], origin: p.origin, via: p.via, insertion: p.insertion, patch: undefined }
    patchDefs.set(def, d)
  }
  return d
}

/** Sample every side muscle's sheet (the right side mirrored from the left where both exist), with its patch. */
export function buildSheets(muscles: readonly SideMuscle[], rest: Frames): Sheet[] {
  const left = new Map<MuscleDef, Sheet>()
  return muscles.map((m) => {
    const l = m.side === 'r' ? left.get(m.def) : undefined
    const sh = l ? mirrorSheet(l, m) : buildSheet(m, rest)
    const pd = patchDef(m.def)
    if (pd) {
      const pm = resolveMuscle(pd, m.side, m.id, rest)
      const lp = l?.patches?.[0]
      const ps = lp ? mirrorSheet(lp, pm) : buildSheet(pm, rest)
      ps.uvMap = { u: m.def.patch!.u, v: m.def.patch!.v }
      sh.patches = [ps]
    } else sh.patches = undefined
    if (m.side === 'l') left.set(m.def, sh)
    return sh
  })
}

/** Bilinear position of the sampled sheet at (u, v) ∈ [0, 1]². */
export function sheetAt(s: Sheet, u: number, v: number): V3 {
  const fu = Math.min(Math.max(u, 0), 1) * (s.nu - 1)
  const fv = Math.min(Math.max(v, 0), 1) * (s.nv - 1)
  const i = Math.min(s.nu - 2, Math.floor(fu))
  const j = Math.min(s.nv - 2, Math.floor(fv))
  const a = fu - i
  const b = fv - j
  const p00 = samplePos(s, i, j)
  const p10 = samplePos(s, i + 1, j)
  const p01 = samplePos(s, i, j + 1)
  const p11 = samplePos(s, i + 1, j + 1)
  const out: [number, number, number] = [0, 0, 0]
  for (let k = 0; k < 3; k++) out[k] = (1 - a) * (1 - b) * p00[k] + a * (1 - b) * p10[k] + (1 - a) * b * p01[k] + a * b * p11[k]
  return out
}

/** Unit fibre direction (toward the insertion) of the sheet at (u, v). */
export function sheetFibreDir(s: Sheet, u: number, v: number): V3 {
  const h = 0.5 / (s.nv - 1)
  return normalize(sub(sheetAt(s, u, Math.min(1, v + h)), sheetAt(s, u, Math.max(0, v - h))))
}

/** Fibre length at u and width across [u0, u1] at v (bind pose, metres), by arc length on the samples. */
function arcAlongV(s: Sheet, u: number): number {
  let L = 0
  const n = 64
  let prev = sheetAt(s, u, 0)
  for (let k = 1; k <= n; k++) {
    const p = sheetAt(s, u, k / n)
    L += dist(prev, p)
    prev = p
  }
  return L
}
function arcAcrossU(s: Sheet, u0: number, u1: number, v: number): number {
  let W = 0
  const n = 32
  let prev = sheetAt(s, u0, v)
  for (let k = 1; k <= n; k++) {
    const p = sheetAt(s, u0 + ((u1 - u0) * k) / n, v)
    W += dist(prev, p)
    prev = p
  }
  return W
}

/**
 * The sheet's size for the fibre pattern: the whole sheet (mid fibre, width at mid v), and each band
 * (`bandsOf`) at its own middle, so a pennation angle is drawn at its angle where the band is (a short
 * medial fibre of the vastus medialis would otherwise lean twice as far as the long middle ones).
 */
export function sheetSize(s: Sheet): { length: number; width: number; bands: { length: number; width: number }[] } {
  return {
    length: s.length,
    width: s.width,
    bands: bandsOf(s.muscle.def).map((b) => ({ length: arcAlongV(s, (b.u[0] + b.u[1]) / 2), width: arcAcrossU(s, b.u[0], b.u[1], 0.5) })),
  }
}
