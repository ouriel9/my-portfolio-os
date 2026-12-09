/**
 * Points on the mannequin's own skin, for writing muscle definitions (`muscles.ts`) the way an atlas
 * describes them: "on the lateral side of the arm, 15 cm below the shoulder joint" rather than as raw
 * frame coordinates.
 *
 * A limb point is (y, angle):
 * - `y`: metres along the bone from the proximal joint centre (the shoulder or the hip); negative values
 *   climb the dome above the joint;
 * - `angle`: degrees around the limb seen from above, 0 = front, +90 = the limb's lateral side,
 *   180 = back, −90 (or 270) = medial;
 * and lands on the same limb profile the geometry is lathed from (`rig/proportions.ts`), optionally
 * `out` metres above it. Everything is written for the figure's LEFT side (+x), as `muscles.ts` is.
 *
 * The bind pose (`rig/body.ts` `REST_POSE`) stands with the arms 10° and the legs 1.5° out, straight
 * elbows and knees; the conversions below re-express a limb point in the neighbouring segment's frame at
 * that pose. `src/demo3d/anatomy/surface.test.ts` checks them against the solved bind pose.
 *
 * Pure numbers: no three.js, no rendering.
 */
import {
  ARM_PROFILE,
  HIP_HEIGHT,
  HIP_SOCKET,
  LEG_PROFILE,
  LUMBAR_LENGTH,
  LUMBAR_ORIGIN,
  SHOULDER_SOCKET,
  THIGH,
  UPPER_ARM,
  sampleLimb,
  sampleTorso,
} from '@/demo3d/rig/proportions'

type P3 = [number, number, number]

/** Arm abduction and leg abduction of the bind pose (degrees). */
export const BIND_ARM_ABDUCT = 10
export const BIND_LEG_ABDUCT = 1.5
/** Height of the lathe dome above the shoulder and the hip joint (`body.ts` `limbGeometry`). */
export const ARM_DOME = 0.052
export const LEG_DOME = 0.075

export type Limb = 'arm' | 'leg'

/**
 * A point on the limb's skin in its proximal segment's frame (upper arm or thigh: y down the bone,
 * z anterior, x medial for the left limb).
 */
export function limbPoint(limb: Limb, y: number, angleDeg: number, out = 0): P3 {
  const profile = limb === 'arm' ? ARM_PROFILE : LEG_PROFILE
  const dome = limb === 'arm' ? ARM_DOME : LEG_DOME
  const a = (angleDeg * Math.PI) / 180
  let rl: number
  let rap: number
  let ap = 0
  if (y < 0) {
    const k = Math.sqrt(Math.max(0, 1 - (y / dome) ** 2))
    rl = profile[0].rl * k
    rap = profile[0].rap * k
  } else {
    const s = sampleLimb(profile, y)
    rl = s.rl
    rap = s.rap
    ap = s.ap ?? 0
  }
  return [-Math.sin(a) * (rl + out), y, ap + Math.cos(a) * (rap + out)]
}

const sinA = Math.sin((BIND_ARM_ABDUCT * Math.PI) / 180)
const cosA = Math.cos((BIND_ARM_ABDUCT * Math.PI) / 180)
const sinL = Math.sin((BIND_LEG_ABDUCT * Math.PI) / 180)
const cosL = Math.cos((BIND_LEG_ABDUCT * Math.PI) / 180)

/** Upper-arm frame → shoulder-girdle frame (thorax axes at the shoulder joint), bind pose. */
export const armToGirdle = ([x, y, z]: P3): P3 => [-cosA * x + sinA * y, -sinA * x - cosA * y, z]

/** Upper-arm frame → forearm frame (origin at the elbow, same axes with the elbow straight). */
export const armToForearm = ([x, y, z]: P3): P3 => [x, y - UPPER_ARM, z]

/** Thigh frame → shank frame (origin at the knee, same axes with the knee straight). */
export const thighToShank = ([x, y, z]: P3): P3 => [x, y - THIGH, z]

/** Thigh frame → pelvis frame (origin between the hip joints, x to the figure's left), bind pose. */
export const thighToPelvis = ([x, y, z]: P3): P3 => [HIP_SOCKET[0] - cosL * x + sinL * y, -sinL * x - cosL * y, z]

/** Points on the arm's skin: [y, angle] or [y, angle, out] each. */
export const armSkin = (pts: readonly (readonly number[])[]): P3[] => pts.map(([y, a, o]) => limbPoint('arm', y, a, o ?? 0))
/** Points on the leg's skin: [y, angle] or [y, angle, out] each. */
export const legSkin = (pts: readonly (readonly number[])[]): P3[] => pts.map(([y, a, o]) => limbPoint('leg', y, a, o ?? 0))

/* ───────────────────────── the torso ─────────────────────────
 *
 * A torso point is (r, angle): `r` in metres above the hip-joint line (the stations of
 * `rig/proportions.ts` `TORSO_STATIONS`, the same superellipse sections the torso loft is built from),
 * `angle` in degrees around the body seen from above, measured from the section's centre: 0 = front,
 * +90 = the figure's left side, 180 = back. It lands on the bind-pose skin (before the relief), `out`
 * metres outside it (negative = under the skin), and is returned in the THORAX frame (origin at
 * T12/L1, thorax axes): `torsoPoint` for points on the trunk, `torsoToGirdle` to re-express one in the
 * shoulder-girdle (and scapula) frame, whose bind-pose origin is the shoulder joint with thorax axes.
 */

/** Height of the thorax frame's origin (T12/L1) above the hip-joint line at the bind pose. */
export const THORAX_R = LUMBAR_ORIGIN[1] + LUMBAR_LENGTH
/** World z of the thorax frame's origin at the bind pose (the pelvis origin is at z = 0). */
export const THORAX_Z = LUMBAR_ORIGIN[2]

/** The torso section at height r as (half-width, centre z, front depth, back depth, exponent). */
function section(r: number) {
  const s = sampleTorso(r)
  const zc = (s.front + s.back) / 2
  return { hw: Math.max(s.hw, 1e-3), zc, front: Math.max(s.front - zc, 1e-3), back: Math.max(zc - s.back, 1e-3), n: s.n }
}

/** A point on the bind-pose torso skin, thorax frame (left side: +x). */
export function torsoPoint(r: number, angleDeg: number, out = 0): P3 {
  const s = section(r)
  const a = (angleDeg * Math.PI) / 180
  const sa = Math.sin(a)
  const ca = Math.cos(a)
  const d = ca >= 0 ? s.front : s.back
  const rho = Math.pow(Math.pow(Math.abs(sa) / s.hw, s.n) + Math.pow(Math.abs(ca) / d, s.n), -1 / s.n)
  const x = rho * sa
  const z = rho * ca
  // outward normal of the section (gradient of |x/hw|^n + |z/d|^n), horizontal
  const gx = (Math.sign(x) * Math.pow(Math.abs(x) / s.hw, s.n - 1)) / s.hw
  const gz = (Math.sign(z) * Math.pow(Math.abs(z) / d, s.n - 1)) / d
  const gl = Math.hypot(gx, gz) || 1
  return [x + (out * gx) / gl, r - THORAX_R, s.zc + z + (out * gz) / gl - THORAX_Z]
}

/**
 * The neck above the torso loft: (r, centre z, radius) rings as `rig/body.ts` `torsoGeometry` lofts
 * them (an ellipse 8 % wider than deep); between the loft's last station and the first ring the two
 * blend. Copied here so the data stays free of three.js; `scapula.test.ts` checks them on the mesh.
 */
export const NECK_RINGS: readonly (readonly [r: number, zc: number, radius: number])[] = [
  [0.606, -0.032, 0.0655],
  [0.628, -0.03, 0.063],
  [0.65, -0.029, 0.061],
  [0.675, -0.028, 0.06],
  [0.7, -0.03, 0.058],
  [0.725, -0.034, 0.05],
]
const TORSO_TOP = 0.592

/** A point on the bind-pose neck or torso skin at height r and angle (as `torsoPoint`), thorax frame. */
export function bodyPoint(r: number, angleDeg: number, out = 0): P3 {
  if (r <= TORSO_TOP) return torsoPoint(r, angleDeg, out)
  const ring = (rr: number): P3 => {
    const k = NECK_RINGS.findIndex((x) => x[0] >= rr)
    const [r0, z0, a0] = k <= 0 ? NECK_RINGS[0] : NECK_RINGS[k - 1]
    const [r1, z1, a1] = k < 0 ? NECK_RINGS[NECK_RINGS.length - 1] : NECK_RINGS[k]
    const t = r1 > r0 ? Math.min(1, Math.max(0, (rr - r0) / (r1 - r0))) : 0
    const zc = z0 + (z1 - z0) * t
    const rad = a0 + (a1 - a0) * t
    const a = (angleDeg * Math.PI) / 180
    // outward normal of the ellipse (x radius 1.08 rad, z radius rad)
    const nx = Math.sin(a) / 1.08
    const nz = Math.cos(a)
    const nl = Math.hypot(nx, nz) || 1
    return [Math.sin(a) * rad * 1.08 + (out * nx) / nl, rr - THORAX_R, zc + Math.cos(a) * rad + (out * nz) / nl - THORAX_Z]
  }
  if (r >= NECK_RINGS[0][0]) return ring(r)
  // between the loft's top and the first neck ring
  const t = (r - TORSO_TOP) / (NECK_RINGS[0][0] - TORSO_TOP)
  const a = torsoPoint(TORSO_TOP, angleDeg, out)
  const b = ring(NECK_RINGS[0][0])
  return [a[0] + (b[0] - a[0]) * t, r - THORAX_R, a[2] + (b[2] - a[2]) * t]
}

/**
 * How far a thorax-frame point is from the bind-pose torso skin, as the section's own radial measure:
 * 0 on the skin, > 0 outside, < 0 inside (about metres / the section's radius there).
 */
export function torsoRadial(p: readonly [number, number, number]): number {
  const s = section(p[1] + THORAX_R)
  const x = p[0]
  const z = p[2] + THORAX_Z - s.zc
  const d = z >= 0 ? s.front : s.back
  return Math.pow(Math.pow(Math.abs(x) / s.hw, s.n) + Math.pow(Math.abs(z) / d, s.n), 1 / s.n) - 1
}

/**
 * The bind-pose torso skin point at height r that lies `x` metres to the figure's left of the midline
 * (0 ≤ x < the section's half-width), on the back (default) or the front, `out` metres outside the
 * skin (negative = under it); thorax frame. For muscles written by their distance from the spine.
 */
export function torsoAtX(r: number, x: number, face: 'back' | 'front' = 'back', out = 0): P3 {
  // x falls monotonically from the side (90°) to the midline (0° front, 180° back)
  let lo = 90
  let hi = face === 'back' ? 180 : 0
  for (let k = 0; k < 48; k++) {
    const m = (lo + hi) / 2
    if (torsoPoint(r, m)[0] > x) lo = m
    else hi = m
  }
  return torsoPoint(r, (lo + hi) / 2, out)
}

/** Height above the hip-joint line (`torsoPoint`'s r) of a world height at the bind pose. */
export const torsoR = (worldY: number) => worldY - HIP_HEIGHT

/** Thorax frame → shoulder-girdle / scapula frame (left side), bind pose: the origin moves to the shoulder joint. */
export const torsoToGirdle = ([x, y, z]: P3): P3 => [x - SHOULDER_SOCKET[0], y - SHOULDER_SOCKET[1], z - SHOULDER_SOCKET[2]]

/** A bind-pose world point re-expressed in the thorax frame (thorax origin at T12/L1). */
export const worldToThorax = ([x, y, z]: P3): P3 => [x, y - HIP_HEIGHT - THORAX_R, z - THORAX_Z]

/** Round to 0.1 mm (stable numbers in the dev overlay and test messages). */
export const r4 = (p: P3): P3 => [Math.round(p[0] * 1e4) / 1e4, Math.round(p[1] * 1e4) / 1e4, Math.round(p[2] * 1e4) / 1e4]
