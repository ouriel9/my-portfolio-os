/**
 * Range-of-motion measurement on a solved pose, for the clip-accuracy audit
 * (V3-SPEC §8.8). Every angle is an anatomical angle from the neutral standing
 * position, in degrees, measured from the solved joint centres and segment
 * frames (what the viewer draws), never read back from the clip's PoseSpec:
 *
 * | joint                 | definition                                                                  |
 * | --------------------- | --------------------------------------------------------------------------- |
 * | `hipFlex`             | thigh (hip → knee) in the pelvis frame, sagittal projection; + flexion      |
 * | `hipAbduct`           | thigh out of the pelvis sagittal plane; + abduction                         |
 * | `kneeFlex`            | the solver's knee flexion; 0 = straight                                     |
 * | `ankleDorsi`          | shank vs foot; + dorsiflexion, − plantar flexion; 0 = foot ⟂ shank          |
 * | `shoulderElev`        | humerus (shoulder → elbow) vs the thorax's down axis; 0 hanging, 180 overhead |
 * | `shoulderFlex`        | humerus in the thorax frame, sagittal projection; + flexion, − extension    |
 * | `shoulderAbduct`      | humerus in the thorax frame, frontal projection; + abduction                |
 * | `shoulderHoriz`       | humerus in the thorax transverse plane; 0 = straight ahead, 90 = out to the side, < 0 = across the midline |
 * | `elbowFlex`           | the solver's elbow flexion; 0 = straight                                    |
 * | `shoulderRotation`    | humeral rotation (swing–twist from the hanging arm); + external, − internal; NaN when the elbow is under 30° or the arm is within 15° of straight overhead |
 * | `upperArmIncline`     | humerus vs world straight-down; 0 hanging, 90 horizontal, 180 straight up    |
 * | `forearmIncline`      | forearm (elbow → wrist) vs the world vertical line; 0 vertical (up or down), 90 horizontal |
 * | `forearmFrontal`      | the same, seen from the front (or from the feet when lying): projected on the plane of world-up and the thorax left–right axis |
 * | `forearmSagittal`     | the same, seen from the side: projected on the plane of world-up and the horizontal heading ⟂ the thorax left–right axis |
 * | `thighIncline`        | thigh (hip → knee) vs world straight-down; 0 vertical, 90 horizontal (parallel) |
 * | `trunkThigh`          | 180° − the included trunk–thigh angle (the 2-D video convention), signed in the pelvis sagittal plane; 0 = straight body, + flexion |
 * | `trunkIncline`        | mid-hip → thorax at shoulder level, vs world vertical; 0 upright, 90 horizontal |
 * | `spineFlex`           | thorax vs pelvis, sagittal; + flexion (rounding), − extension               |
 * | `spineLateral`        | thorax vs pelvis, frontal; + bend toward the figure's left                  |
 * | `clavicleProtraction` | glenohumeral centre about a fixed sternoclavicular point, transverse plane, vs rest; + protraction, − retraction |
 *
 * Projections are wrapped to (−120°, 240°] so an arm overhead reads ~180, not −180.
 * Arm and leg angles take a side (`'l'` | `'r'`); for the right side "outward" is −x, so the
 * numbers are mirror-symmetric.
 */
import { type V3, RAD, angleBetween, cross, dirToLocal, dot, normalize, rejectFrom, rotateAxis, scale, sub, toLocal, toWorld } from './math'
import type { Side, SolvedPose } from './pose'
import { SHOULDER_SOCKET } from './proportions'

export type RomJoint =
  | 'hipFlex'
  | 'hipAbduct'
  | 'kneeFlex'
  | 'ankleDorsi'
  | 'shoulderElev'
  | 'shoulderFlex'
  | 'shoulderAbduct'
  | 'shoulderHoriz'
  | 'shoulderRotation'
  | 'upperArmIncline'
  | 'forearmIncline'
  | 'forearmFrontal'
  | 'forearmSagittal'
  | 'elbowFlex'
  | 'thighIncline'
  | 'trunkThigh'
  | 'trunkIncline'
  | 'spineFlex'
  | 'spineLateral'
  | 'clavicleProtraction'

export const ROM_JOINTS: readonly RomJoint[] = [
  'hipFlex',
  'hipAbduct',
  'kneeFlex',
  'ankleDorsi',
  'shoulderElev',
  'shoulderFlex',
  'shoulderAbduct',
  'shoulderHoriz',
  'shoulderRotation',
  'upperArmIncline',
  'forearmIncline',
  'forearmFrontal',
  'forearmSagittal',
  'elbowFlex',
  'thighIncline',
  'trunkThigh',
  'trunkIncline',
  'spineFlex',
  'spineLateral',
  'clavicleProtraction',
]

/** Joints that are measured per side. */
export const SIDED_JOINTS: ReadonlySet<RomJoint> = new Set<RomJoint>([
  'hipFlex',
  'hipAbduct',
  'kneeFlex',
  'ankleDorsi',
  'shoulderElev',
  'shoulderFlex',
  'shoulderAbduct',
  'shoulderHoriz',
  'shoulderRotation',
  'upperArmIncline',
  'forearmIncline',
  'forearmFrontal',
  'forearmSagittal',
  'elbowFlex',
  'thighIncline',
  'trunkThigh',
  'clavicleProtraction',
])

/**
 * Sternoclavicular joint in the thorax frame (x by side): near the midline at the top of the
 * sternum, in front of the shoulder socket. With the rig's scapular travel (proportions.ts) a full
 * protraction moves the clavicle about +17° and a full retraction about −15° about this point.
 */
const SC_JOINT: V3 = [0.02, SHOULDER_SOCKET[1], 0.09]

const wrap = (deg: number) => (deg <= -120 ? deg + 360 : deg)
const deg = (rad: number) => rad * RAD
const DOWN: V3 = [0, -1, 0]

/** The thorax point at shoulder level on the midline (unaffected by scapular travel). */
function trunkTop(s: SolvedPose): V3 {
  return toWorld(s.frames.thorax, [0, SHOULDER_SOCKET[1], SHOULDER_SOCKET[2]])
}

/** `v` in the thorax frame, mirrored for the right side so +x is outward for both arms. */
function armLocal(s: SolvedPose, v: V3, sx: number): V3 {
  const d = dirToLocal(s.frames.thorax, v)
  return [sx * d[0], d[1], d[2]]
}

/**
 * Humeral rotation by a swing–twist split: the forward axis is carried from the hanging arm to
 * the current humerus by the shortest rotation, and the forearm's angle about the humerus from that
 * carried axis is the rotation (+ external). At 90° of abduction this is the clinical 90/90 scale
 * (forearm forward 0, pointing up +90).
 */
function humeralRotation(s: SolvedPose, side: Side): number {
  const sx = side === 'l' ? 1 : -1
  if (s.angles[`${side}Elbow`] < 30) return Number.NaN
  const u = normalize(armLocal(s, sub(s.joints[`${side}Elbow`], s.joints[`${side}Shoulder`]), sx))
  const f = normalize(armLocal(s, sub(s.joints[`${side}Wrist`], s.joints[`${side}Elbow`]), sx))
  const swing = Math.acos(Math.max(-1, Math.min(1, dot(DOWN, u))))
  if (swing > (165 * Math.PI) / 180) return Number.NaN
  const axis = swing < 1e-6 ? ([1, 0, 0] as V3) : normalize(cross(DOWN, u))
  const ref = rotateAxis([0, 0, 1], axis, swing)
  const a = normalize(rejectFrom(ref, u))
  const b = normalize(rejectFrom(f, u))
  const n = scale(u, -1)
  return deg(Math.atan2(dot(cross(a, b), n), dot(a, b)))
}

/** One joint angle of a solved pose, degrees. */
export function measureJoint(s: SolvedPose, joint: RomJoint, side: Side = 'l'): number {
  const sx = side === 'l' ? 1 : -1
  switch (joint) {
    case 'hipFlex':
    case 'hipAbduct': {
      const d = dirToLocal(s.frames.pelvis, normalize(sub(s.joints[`${side}Knee`], s.joints[`${side}Hip`])))
      if (joint === 'hipFlex') return wrap(deg(Math.atan2(d[2], -d[1])))
      return deg(Math.asin(Math.max(-1, Math.min(1, sx * d[0]))))
    }
    case 'kneeFlex':
      return s.angles[`${side}Knee`]
    case 'ankleDorsi':
      return s.angles[`${side}Ankle`]
    case 'elbowFlex':
      return s.angles[`${side}Elbow`]
    case 'shoulderElev':
    case 'shoulderFlex':
    case 'shoulderAbduct':
    case 'shoulderHoriz': {
      const u = dirToLocal(s.frames.thorax, normalize(sub(s.joints[`${side}Elbow`], s.joints[`${side}Shoulder`])))
      const out = sx * u[0]
      if (joint === 'shoulderElev') return deg(Math.acos(Math.max(-1, Math.min(1, -u[1]))))
      if (joint === 'shoulderFlex') return wrap(deg(Math.atan2(u[2], -u[1])))
      if (joint === 'shoulderAbduct') return wrap(deg(Math.atan2(out, -u[1])))
      return deg(Math.atan2(out, u[2]))
    }
    case 'shoulderRotation':
      return humeralRotation(s, side)
    case 'upperArmIncline':
      return deg(angleBetween(sub(s.joints[`${side}Elbow`], s.joints[`${side}Shoulder`]), DOWN))
    case 'forearmIncline': {
      const a = deg(angleBetween(sub(s.joints[`${side}Wrist`], s.joints[`${side}Elbow`]), DOWN))
      return Math.min(a, 180 - a)
    }
    case 'forearmFrontal':
    case 'forearmSagittal': {
      const fa = sub(s.joints[`${side}Wrist`], s.joints[`${side}Elbow`])
      const lr = normalize([s.frames.thorax.x[0], 0, s.frames.thorax.x[2]], [1, 0, 0])
      const fwd: V3 = [-lr[2], 0, lr[0]]
      const h = dot(fa, joint === 'forearmFrontal' ? lr : fwd)
      const a = deg(Math.atan2(Math.abs(h), Math.abs(fa[1])))
      return a
    }
    case 'thighIncline':
      return deg(angleBetween(sub(s.joints[`${side}Knee`], s.joints[`${side}Hip`]), DOWN))
    case 'trunkThigh': {
      const down = normalize(sub(s.joints[`${side}Hip`], trunkTop(s)))
      const thigh = normalize(sub(s.joints[`${side}Knee`], s.joints[`${side}Hip`]))
      const x = s.frames.pelvis.x
      return wrap(-deg(Math.atan2(dot(cross(rejectFrom(down, x), rejectFrom(thigh, x)), x), dot(rejectFrom(down, x), rejectFrom(thigh, x)))))
    }
    case 'trunkIncline':
      return deg(angleBetween(sub(trunkTop(s), s.joints.pelvis), [0, 1, 0]))
    case 'spineFlex':
    case 'spineLateral': {
      const ty = dirToLocal(s.frames.pelvis, s.frames.thorax.y)
      return joint === 'spineFlex' ? deg(Math.atan2(ty[2], ty[1])) : deg(Math.atan2(ty[0], ty[1]))
    }
    case 'clavicleProtraction': {
      const p = toLocal(s.frames.thorax, s.joints[`${side}Shoulder`])
      const now = Math.atan2(p[2] - SC_JOINT[2], sx * p[0] - SC_JOINT[0])
      const rest = Math.atan2(SHOULDER_SOCKET[2] - SC_JOINT[2], SHOULDER_SOCKET[0] - SC_JOINT[0])
      return deg(now - rest)
    }
  }
}

/** Fore-aft offset (m) of a world point from the mid-foot, along the feet's mean heading; + = toward the toes. */
export function offsetFromMidfoot(s: SolvedPose, p: V3): number {
  const mid = (a: V3, b: V3): V3 => [(a[0] + b[0]) / 2, (a[1] + b[1]) / 2, (a[2] + b[2]) / 2]
  const footMid = mid(mid(s.joints.lHeel, s.joints.lToe), mid(s.joints.rHeel, s.joints.rToe))
  const fz = mid(s.frames.lFoot.z, s.frames.rFoot.z)
  const h = normalize([fz[0], 0, fz[2]])
  return (p[0] - footMid[0]) * h[0] + (p[2] - footMid[2]) * h[2]
}
