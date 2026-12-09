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
import { ARM_PROFILE, HIP_SOCKET, LEG_PROFILE, THIGH, UPPER_ARM, sampleLimb } from '@/demo3d/rig/proportions'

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

/** Round to 0.1 mm (stable numbers in the dev overlay and test messages). */
export const r4 = (p: P3): P3 => [Math.round(p[0] * 1e4) / 1e4, Math.round(p[1] * 1e4) / 1e4, Math.round(p[2] * 1e4) / 1e4]
