/**
 * Authoring helpers for clips: grips, paths, and "settle the body onto a
 * surface" utilities that derive placement from the anatomy instead of magic
 * numbers. Re-exports the vector helpers clip authors need.
 */
import {
  type V3,
  add,
  addScaled,
  clamp,
  cross,
  dist,
  dot,
  lerp,
  mid,
  normalize,
  rejectFrom,
  scale,
  sub,
  rotateAxis,
  mix,
  DEG,
} from '../rig/math'
import { type ArmSpec, type GripArmSpec, type PoseSpec, type Side, solvePose } from '../rig/pose'
import { type Landmark, landmark } from '../rig/landmarks'
import type { Anchor } from '../props/types'

export { add, addScaled, clamp, cross, dist, dot, lerp, mid, mix, normalize, rejectFrom, scale, sub, rotateAxis, DEG }
export type { V3 }

/* ───────────────────────── Grips ───────────────────────── */

/**
 * Thumb direction on a bar whose axis points to the figure's LEFT:
 *  - 'in'  — thumbs point toward the middle of the bar (overhand / pronated grip on a horizontal bar)
 *  - 'out' — thumbs point toward the plates (underhand / supinated grip)
 */
export function thumbOnBar(axisToLeft: V3, side: Side, dir: 'in' | 'out'): V3 {
  const a = normalize(axisToLeft)
  const inward = side === 'l' ? scale(a, -1) : a
  return dir === 'in' ? inward : scale(inward, -1)
}

/**
 * Hold an anchor. The thumb lies along the anchor's axis; `thumb` picks the
 * sign ('in'/'out' relative to the body midline for bars, or an explicit
 * direction to agree with).
 */
export function hold(
  a: Anchor,
  side: Side,
  opts: { thumb?: 'in' | 'out' | V3; pole?: V3; poleSpace?: 'world' | 'body'; poleTarget?: V3; wristFlex?: number } = {},
): GripArmSpec {
  let thumb: V3 = a.axis ?? [0, 1, 0]
  if (opts.thumb === 'in' || opts.thumb === 'out') thumb = thumbOnBar(a.axis ?? [1, 0, 0], side, opts.thumb)
  else if (opts.thumb) thumb = dot(opts.thumb, thumb) >= 0 ? thumb : scale(thumb, -1)
  return {
    grip: a.p,
    thumb: normalize(thumb),
    pole: opts.pole,
    poleSpace: opts.poleSpace,
    poleTarget: opts.poleTarget,
    wristFlex: opts.wristFlex,
  }
}

/* ───────────────────────── Paths ───────────────────────── */

/** Quadratic Bézier from a to b through control c. */
export function bezier2(a: V3, c: V3, b: V3, t: number): V3 {
  const u = 1 - t
  return [
    u * u * a[0] + 2 * u * t * c[0] + t * t * b[0],
    u * u * a[1] + 2 * u * t * c[1] + t * t * b[1],
    u * u * a[2] + 2 * u * t * c[2] + t * t * b[2],
  ]
}

/** Point on a circle: rotate `from` about the axis through `center` by `deg`. */
export function arc(center: V3, axis: V3, from: V3, deg: number): V3 {
  return add(center, rotateAxis(sub(from, center), normalize(axis), deg * DEG))
}

/* ───────────────────────── Placement solvers ───────────────────────── */

/** Signed distance of a point above a plane. */
export function aboveplane(p: V3, planeP: V3, n: V3): number {
  return dot(sub(p, planeP), normalize(n))
}

/**
 * Translate the pose's root along the plane normal so the LOWEST of the given
 * landmarks rests exactly on the plane (minus `sink` metres of soft-tissue /
 * padding compression).
 */
export function restOn(pose: PoseSpec, marks: Landmark[], planeP: V3, n: V3, sink = 0.004): PoseSpec {
  const s = solvePose(pose)
  let minD = Infinity
  for (const m of marks) minD = Math.min(minD, aboveplane(landmark(s, m), planeP, n))
  const shift = scale(normalize(n), -(minD + sink))
  return { ...pose, root: { ...pose.root, pos: add(pose.root.pos, shift) } }
}

/** 1-D bisection: find x in [lo, hi] with f(x) = 0 (f monotonic). */
export function solve1d(f: (x: number) => number, lo: number, hi: number, iters = 40): number {
  let a = lo
  let b = hi
  let fa = f(a)
  for (let i = 0; i < iters; i++) {
    const m = (a + b) / 2
    const fm = f(m)
    if (fa * fm <= 0) b = m
    else {
      a = m
      fa = fm
    }
  }
  return (a + b) / 2
}

/** Convenience: solve a pose and read a landmark. */
export function where(pose: PoseSpec, m: Landmark): V3 {
  return landmark(solvePose(pose), m)
}

/** Merge per-side arm specs. */
export function arms(l: ArmSpec, r: ArmSpec) {
  return { l, r }
}
