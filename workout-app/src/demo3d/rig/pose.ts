/**
 * PoseSpec → SolvedPose.
 *
 * Clip authors describe a pose in intent-level terms (pelvis placement, spine
 * angles, "left hand grips this handle with the thumb pointing that way, elbow
 * pointing back", "right foot planted here, toes this way") and `solvePose`
 * turns it into world-space joint positions and segment frames using FK for the
 * axial skeleton and analytic two-bone IK for the limbs.
 *
 * Conventions (body frame, used by `poleSpace: 'body'` and all angle specs):
 *   x = the figure's LEFT, y = up the spine, z = forward (belly side).
 * Angles are in DEGREES.
 */
import {
  type Frame,
  type V3,
  DEG,
  RAD,
  add,
  addScaled,
  angleBetween,
  clamp,
  cross,
  dirToLocal,
  dirToWorld,
  dist,
  dot,
  frameFromQuat,
  frameFromYZ,
  isFiniteV,
  len,
  lerp,
  mix,
  normalize,
  offsetLocal,
  quatFromFrame,
  quatSlerp,
  rejectFrom,
  rotateAxis,
  rotateLocal,
  scale,
  smoothstep,
  sub,
  toWorld,
} from './math'
import {
  ANKLE_HEIGHT,
  BALL_OF_FOOT,
  FOREARM,
  GRIP_OFFSET,
  HIP_HEIGHT,
  HIP_SOCKET,
  LIMITS,
  LUMBAR_LENGTH,
  LUMBAR_ORIGIN,
  NECK_LENGTH,
  NECK_ORIGIN,
  SCAPULA_DEPRESSION,
  SCAPULA_ELEVATION,
  SCAPULA_PROTRACTION,
  SCAPULA_RETRACTION,
  SHANK,
  SHOULDER_SOCKET,
  THIGH,
  UPPER_ARM,
} from './proportions'

export type Side = 'l' | 'r'
export const SIDES: readonly Side[] = ['l', 'r']

/* ───────────────────────── Spec types ───────────────────────── */

export interface RootSpec {
  /** Pelvis centre (midpoint of the two hip joints), world. */
  pos: V3
  /** Yaw about world Y. 0 = facing +Z, +90 = facing +X (the figure turns to its left). */
  yaw?: number
  /** Pitch about the body's left-right axis. + = tip forward, − = lean back (−90 = lying on the back). */
  pitch?: number
  /** Roll about the body's forward axis. + = head tilts toward the figure's left. */
  roll?: number
  /** Alternative to the angles: the direction the belly faces (world). Requires `up`. */
  forward?: V3
  /** Alternative to the angles: the head-ward direction of the pelvis (world). Requires `forward`. */
  up?: V3
}

export interface JointAngles {
  /** + flexion (bend forward / chin down), − extension (arch / look up). */
  flex?: number
  /** + bend toward the figure's left side. */
  lateral?: number
  /** + rotate the upper part toward the figure's left. */
  twist?: number
}

export interface SpineSpec extends JointAngles {
  /** Extra angles applied at L5/S1 (added to the distributed share of the totals). */
  lumbar?: JointAngles
  /** Extra angles applied at T12/L1 (added to the distributed share of the totals). */
  thorax?: JointAngles
}

export interface ScapulaSpec {
  /** −1 = fully depressed … +1 = full shrug. */
  elevation?: number
  /** −1 = fully retracted (squeezed back) … +1 = fully protracted (reached forward). */
  protraction?: number
}

export type HandShape = 'grip' | 'relaxed' | 'flat'

interface LimbPole {
  /**
   * Direction the elbow (olecranon) / knee (kneecap) should point toward.
   * World space unless `poleSpace: 'body'`.
   */
  pole?: V3
  /**
   * 'body' interprets `pole` as [outward, up, forward] in the thorax (arms) or
   * pelvis (legs) frame — outward is +x for BOTH sides, so the same vector can
   * be used for the left and right limb.
   */
  poleSpace?: 'world' | 'body'
  /** World point the elbow / knee should point toward (overrides `pole`). */
  poleTarget?: V3
}

/** Hand closes around a handle. */
export interface GripArmSpec extends LimbPole {
  /** World centre of the handle inside the fist. */
  grip: V3
  /** Direction the thumb points along the handle (decides pronated / supinated / neutral). */
  thumb: V3
  /** + palm flexion, − extension (bench press ≈ −15). */
  wristFlex?: number
  hand?: HandShape
}
/** Free hand: wrist position + optional palm orientation. */
export interface ReachArmSpec extends LimbPole {
  wrist: V3
  /** Desired palm-normal direction (world). Default: neutral (palm faces the body midline). */
  palm?: V3
  wristFlex?: number
  /** + ulnar deviation (fingers turn toward the little-finger side), − radial, degrees. */
  wristDev?: number
  hand?: HandShape
}
/** Forward kinematics relative to the thorax. */
export interface FkArmSpec extends LimbPole {
  fk: {
    /** Shoulder flexion: arm raised forward. */
    flex?: number
    /** Shoulder abduction: arm raised out to the side. */
    abduct?: number
    /** + internal rotation (elbow swings out/back, forearm in). */
    rotate?: number
    /** Elbow flexion 0..150. */
    elbow?: number
  }
  /** Forearm rotation: + pronation (palm turns back/down), − supination. */
  pronation?: number
  wristFlex?: number
  hand?: HandShape
}
export type ArmSpec = GripArmSpec | ReachArmSpec | FkArmSpec

/** Foot flat on a support surface. */
export interface PlantedLegSpec extends LimbPole {
  /** Point on the support surface directly below the ankle joint. */
  plant: V3
  /** Toe direction (projected onto the surface). Default: pelvis forward. */
  toe?: V3
  /** Support-surface normal. Default +Y (floor). */
  normal?: V3
  /** Calf raise: rotate the foot about the ball of the foot, degrees (+ = heel up). */
  heelLift?: number
}
/** Free foot: ankle position + ankle angle relative to the shin. */
export interface FreeLegSpec extends LimbPole {
  ankle: V3
  /** + dorsiflexion (toes toward shin), − plantar flexion (pointed). */
  ankleFlex?: number
  /** Toe-out about the shin axis, degrees. */
  toeOut?: number
}
export interface FkLegSpec extends LimbPole {
  fk: { flex?: number; abduct?: number; rotate?: number; knee?: number }
  ankleFlex?: number
  toeOut?: number
}
export type LegSpec = PlantedLegSpec | FreeLegSpec | FkLegSpec

export interface PoseSpec {
  root: RootSpec
  spine?: SpineSpec
  neck?: JointAngles
  head?: JointAngles
  scapula?: { l?: ScapulaSpec; r?: ScapulaSpec }
  arms?: { l?: ArmSpec; r?: ArmSpec }
  legs?: { l?: LegSpec; r?: LegSpec }
}

/* ───────────────────────── Output types ───────────────────────── */

export type SegmentId =
  | 'pelvis'
  | 'lumbar'
  | 'thorax'
  | 'neck'
  | 'head'
  | `${Side}Girdle`
  | `${Side}UpperArm`
  | `${Side}Forearm`
  | `${Side}ForearmTwist`
  | `${Side}Hand`
  | `${Side}Thigh`
  | `${Side}Shank`
  | `${Side}Foot`

export type JointId =
  | 'pelvis'
  | 'lumbar'
  | 'thorax'
  | 'neckBase'
  | 'headPivot'
  | `${Side}Shoulder`
  | `${Side}Elbow`
  | `${Side}Wrist`
  | `${Side}Grip`
  | `${Side}Hip`
  | `${Side}Knee`
  | `${Side}Ankle`
  | `${Side}Heel`
  | `${Side}Toe`

export interface PoseDiagnostics {
  /** Distance (m) between the requested and reached wrist/grip or ankle/plant. */
  reachErrors: { lHand: number; rHand: number; lFoot: number; rFoot: number }
  /** Joints that hit an anatomical limit, e.g. "lElbow>150". */
  clamped: string[]
  /** Soft problems, e.g. a pole parallel to the limb or an extreme wrist angle. */
  warnings: string[]
}

export interface SolvedPose {
  frames: Record<SegmentId, Frame>
  joints: Record<JointId, V3>
  /** Hinge axis of each elbow / knee (for flip detection). */
  hinges: { lElbow: V3; rElbow: V3; lKnee: V3; rKnee: V3 }
  angles: {
    lElbow: number
    rElbow: number
    lKnee: number
    rKnee: number
    /** Forearm twist from neutral (thumb forward when the arm hangs), degrees. + = pronation. */
    lForearmTwist: number
    rForearmTwist: number
    /** Radial/ulnar deviation magnitude at the wrist, degrees. */
    lWristDev: number
    rWristDev: number
    lWristFlex: number
    rWristFlex: number
    /** + dorsiflexion. */
    lAnkle: number
    rAnkle: number
  }
  hands: { l: HandShape; r: HandShape }
  diagnostics: PoseDiagnostics
}

/* ───────────────────────── Root & spine ───────────────────────── */

/** Pelvis frame from a RootSpec. */
export function rootFrame(root: RootSpec): Frame {
  if (root.forward && root.up) {
    return frameFromYZ(root.pos, root.up, root.forward)
  }
  let f: Frame = { o: root.pos, x: [1, 0, 0], y: [0, 1, 0], z: [0, 0, 1] }
  f = rotateLocal(f, 'y', (root.yaw ?? 0) * DEG)
  f = rotateLocal(f, 'x', (root.pitch ?? 0) * DEG)
  f = rotateLocal(f, 'z', -(root.roll ?? 0) * DEG)
  return f
}

function applyAngles(f: Frame, a: JointAngles | undefined, k = 1): Frame {
  if (!a) return f
  let r = f
  r = rotateLocal(r, 'x', (a.flex ?? 0) * k * DEG)
  r = rotateLocal(r, 'z', -(a.lateral ?? 0) * k * DEG)
  r = rotateLocal(r, 'y', (a.twist ?? 0) * k * DEG)
  return r
}

const SPINE_SHARE = { lumbar: { flex: 0.45, lateral: 0.5, twist: 0.35 } }

function spineAngles(spine: SpineSpec | undefined, part: 'lumbar' | 'thorax'): JointAngles {
  const s = spine ?? {}
  const k = (key: keyof JointAngles) => (part === 'lumbar' ? SPINE_SHARE.lumbar[key] : 1 - SPINE_SHARE.lumbar[key])
  const extra = (part === 'lumbar' ? s.lumbar : s.thorax) ?? {}
  return {
    flex: (s.flex ?? 0) * k('flex') + (extra.flex ?? 0),
    lateral: (s.lateral ?? 0) * k('lateral') + (extra.lateral ?? 0),
    twist: (s.twist ?? 0) * k('twist') + (extra.twist ?? 0),
  }
}

/** Convert a body-space [outward, up, forward] vector to world for the given side. */
export function bodyToWorld(frame: Frame, side: Side, v: V3): V3 {
  const sx = side === 'l' ? 1 : -1
  return dirToWorld(frame, [v[0] * sx, v[1], v[2]])
}

/* ───────────────────────── Two-bone IK ───────────────────────── */

interface TwoBoneResult {
  mid: V3
  end: V3
  /** unit hinge axis = normalize(u × poleDir) */
  hinge: V3
  flexDeg: number
  reachError: number
  clampedHigh: boolean
  poleDegenerate: boolean
}

/**
 * Analytic two-bone IK. `pole` is a unit world direction; the middle joint is
 * displaced toward it. Flexion is limited to [0, maxFlexDeg].
 */
export function solveTwoBone(
  root: V3,
  target: V3,
  l1: number,
  l2: number,
  pole: V3,
  maxFlexDeg: number,
  fallbackPole: V3,
): TwoBoneResult {
  const toT = sub(target, root)
  const dRaw = len(toT)
  const u = normalize(toT, [0, -1, 0])
  let p = rejectFrom(pole, u)
  let poleDegenerate = false
  if (len(p) < 0.15) {
    poleDegenerate = len(p) < 0.05
    // Blend in the fallback so the hinge never flips through the singularity.
    const fb = rejectFrom(fallbackPole, u)
    const w = smoothstep(1 - len(p) / 0.15)
    p = add(scale(normalize(p, normalize(fb)), 1 - w), scale(normalize(fb), w))
  }
  p = normalize(p, normalize(rejectFrom([0, 0, 1], u), [1, 0, 0]))
  const maxFlex = maxFlexDeg * DEG
  const dMax = l1 + l2
  const dMin = Math.sqrt(l1 * l1 + l2 * l2 + 2 * l1 * l2 * Math.cos(maxFlex))
  const d = clamp(dRaw, dMin, dMax - 1e-7)
  const reachError = dRaw > dMax ? dRaw - dMax : dRaw < dMin ? dMin - dRaw : 0
  const cosA = clamp((l1 * l1 + d * d - l2 * l2) / (2 * l1 * d), -1, 1)
  const sinA = Math.sqrt(1 - cosA * cosA)
  const mid = add(root, add(scale(u, l1 * cosA), scale(p, l1 * sinA)))
  const end = addScaled(root, u, d)
  const cosFlex = clamp((d * d - l1 * l1 - l2 * l2) / (2 * l1 * l2), -1, 1)
  return {
    mid,
    end,
    hinge: normalize(cross(u, p)),
    flexDeg: Math.acos(cosFlex) * RAD,
    reachError,
    clampedHigh: dRaw < dMin - 0.002,
    poleDegenerate,
  }
}

/* ───────────────────────── Helpers ───────────────────────── */

const DEFAULT_ARM_POLE: V3 = [0.35, -0.3, -1] // body space: out, down, back
const DEFAULT_LEG_POLE: V3 = [0.12, 0, 1] // body space: forward, slightly out

function isGripArm(a: ArmSpec): a is GripArmSpec {
  return (a as GripArmSpec).grip !== undefined
}
function isReachArm(a: ArmSpec): a is ReachArmSpec {
  return (a as ReachArmSpec).wrist !== undefined
}
function isPlantedLeg(l: LegSpec): l is PlantedLegSpec {
  return (l as PlantedLegSpec).plant !== undefined
}
function isFreeLeg(l: LegSpec): l is FreeLegSpec {
  return (l as FreeLegSpec).ankle !== undefined
}

function resolvePole(spec: LimbPole, base: V3, parent: Frame, side: Side, def: V3): V3 {
  if (spec.poleTarget) return normalize(sub(spec.poleTarget, base))
  if (spec.pole) return normalize(spec.poleSpace === 'body' ? bodyToWorld(parent, side, spec.pole) : spec.pole)
  return normalize(bodyToWorld(parent, side, def))
}

/** Hand frame from finger and thumb directions with the correct chirality. */
function handFrame(o: V3, fingers: V3, thumb: V3, side: Side): Frame {
  const F = normalize(fingers)
  const T = normalize(rejectFrom(thumb, F), normalize(rejectFrom([1, 0, 0], F)))
  // left: thumb = N × F → N = F × T ; right: thumb = F × N → N = T × F
  const N = side === 'l' ? cross(F, T) : cross(T, F)
  return { o, y: F, z: N, x: cross(F, N) }
}

/** World thumb direction of a solved hand frame. */
export function thumbDir(hand: Frame, side: Side): V3 {
  return side === 'l' ? scale(hand.x, -1) : hand.x
}

function signedAngleAbout(from: V3, to: V3, axis: V3): number {
  const a = normalize(rejectFrom(from, axis))
  const b = normalize(rejectFrom(to, axis))
  return Math.atan2(dot(cross(a, b), axis), dot(a, b)) * RAD
}

/* ───────────────────────── Solver ───────────────────────── */

interface ArmSolve {
  shoulder: V3
  elbow: V3
  wrist: V3
  hand: Frame
  hinge: V3
  elbowFlex: number
  reachError: number
  clamped: string[]
  warnings: string[]
  shape: HandShape
  wristFlex: number
}

function solveArm(side: Side, spec: ArmSpec | undefined, thorax: Frame, shoulder: V3): ArmSolve {
  const tag = `${side}Elbow`
  const clampedList: string[] = []
  const warnings: string[] = []
  const fallback = normalize(bodyToWorld(thorax, side, DEFAULT_ARM_POLE))
  const a: ArmSpec = spec ?? { fk: { flex: 0, abduct: 9, elbow: 12 }, hand: 'relaxed', pronation: 0 }
  const sx = side === 'l' ? 1 : -1

  // ── FK arms: convert to a wrist target + pole, then use the same IK path.
  let wristTarget: V3
  let pole: V3
  let fkPalm: V3 | undefined
  if (!isGripArm(a) && !isReachArm(a)) {
    const fk = a.fk
    const flex = (fk.flex ?? 0) * DEG
    const abd = (fk.abduct ?? 0) * DEG
    // upper-arm direction in body space (x outward)
    let d: V3 = [0, -1, 0]
    d = rotateAxis(d, [1, 0, 0], -flex)
    d = rotateAxis(d, [0, 0, 1], abd)
    // elbow points back by default; rotate it with the arm
    let back: V3 = [0, 0, -1]
    back = rotateAxis(back, [1, 0, 0], -flex)
    back = rotateAxis(back, [0, 0, 1], abd)
    back = rotateAxis(back, d, (fk.rotate ?? 0) * DEG)
    const elbowFlex = clamp(fk.elbow ?? 0, 0, LIMITS.elbowFlex[1]) * DEG
    // forearm folds away from the pole
    const fore = rotateAxis(d, normalize(cross(back, d)), elbowFlex)
    const dW = bodyToWorld(thorax, side, d)
    const foreW = bodyToWorld(thorax, side, fore)
    const elbowP = addScaled(shoulder, dW, UPPER_ARM)
    wristTarget = addScaled(elbowP, foreW, FOREARM)
    pole = a.pole || a.poleTarget ? resolvePole(a, shoulder, thorax, side, DEFAULT_ARM_POLE) : bodyToWorld(thorax, side, back)
    // neutral palm faces medially; pronation rotates it about the forearm
    const medial = bodyToWorld(thorax, side, [-1, 0, 0])
    const palm0 = normalize(rejectFrom(medial, foreW), normalize(cross(bodyToWorld(thorax, side, back), foreW)))
    fkPalm = rotateAxis(palm0, foreW, sx * (a.pronation ?? 0) * DEG)
  } else {
    pole = resolvePole(a, shoulder, thorax, side, DEFAULT_ARM_POLE)
    wristTarget = isGripArm(a) ? a.grip : a.wrist
  }

  const wristFlex = a.wristFlex ?? 0
  let ik = solveTwoBone(shoulder, wristTarget, UPPER_ARM, FOREARM, pole, LIMITS.elbowFlex[1], fallback)
  let hand: Frame
  let reachError: number

  if (isGripArm(a)) {
    const T = normalize(a.thumb)
    // iterate: hand alignment depends on the forearm, which depends on the wrist
    let F = normalize(rejectFrom(sub(a.grip, shoulder), T), normalize(rejectFrom(thorax.z, T)))
    let wrist = a.grip
    for (let it = 0; it < 4; it++) {
      const Xh = side === 'l' ? scale(T, -1) : T
      const Fflex = rotateAxis(F, Xh, wristFlex * DEG)
      hand = handFrame([0, 0, 0], Fflex, T, side)
      wrist = sub(a.grip, add(scale(hand.y, GRIP_OFFSET[1]), scale(hand.z, GRIP_OFFSET[2])))
      ik = solveTwoBone(shoulder, wrist, UPPER_ARM, FOREARM, pole, LIMITS.elbowFlex[1], fallback)
      const D = normalize(sub(ik.end, ik.mid))
      F = normalize(rejectFrom(D, T), F)
    }
    const Xh = side === 'l' ? scale(T, -1) : T
    hand = handFrame(ik.end, rotateAxis(F, Xh, wristFlex * DEG), T, side)
    const grip = add(ik.end, add(scale(hand.y, GRIP_OFFSET[1]), scale(hand.z, GRIP_OFFSET[2])))
    reachError = dist(grip, a.grip)
  } else {
    const D = normalize(sub(ik.end, ik.mid))
    let palm: V3
    if (isReachArm(a) && a.palm) palm = normalize(rejectFrom(a.palm, D))
    else if (fkPalm) palm = normalize(rejectFrom(fkPalm, D))
    else {
      const medial = bodyToWorld(thorax, side, [-1, 0, 0])
      palm = normalize(rejectFrom(medial, D), normalize(cross(ik.hinge, D)))
    }
    // thumb from palm & fingers (chirality): left T = N × F, right T = F × N
    const T0 = side === 'l' ? cross(palm, D) : cross(D, palm)
    // ulnar deviation turns the fingers away from the thumb, in the plane of the palm
    const dev = (isReachArm(a) ? (a.wristDev ?? 0) : 0) * DEG
    const Fd = add(scale(D, Math.cos(dev)), scale(T0, -Math.sin(dev)))
    const T = add(scale(T0, Math.cos(dev)), scale(D, Math.sin(dev)))
    const Xh = side === 'l' ? scale(T, -1) : T
    hand = handFrame(ik.end, rotateAxis(Fd, Xh, wristFlex * DEG), T, side)
    reachError = dist(ik.end, wristTarget)
  }

  if (ik.clampedHigh) clampedList.push(`${tag}>${LIMITS.elbowFlex[1]}`)
  if (ik.poleDegenerate) warnings.push(`${tag}: pole parallel to the arm`)
  return {
    shoulder,
    elbow: ik.mid,
    wrist: ik.end,
    hand: hand!,
    hinge: ik.hinge,
    elbowFlex: ik.flexDeg,
    reachError,
    clamped: clampedList,
    warnings,
    shape: a.hand ?? (isGripArm(a) ? 'grip' : 'relaxed'),
    wristFlex,
  }
}

interface LegSolve {
  hip: V3
  knee: V3
  ankle: V3
  foot: Frame
  hinge: V3
  kneeFlex: number
  reachError: number
  clamped: string[]
  warnings: string[]
}

function solveLeg(side: Side, spec: LegSpec | undefined, pelvis: Frame, hip: V3): LegSolve {
  const tag = `${side}Knee`
  const clampedList: string[] = []
  const warnings: string[] = []
  const fallback = normalize(bodyToWorld(pelvis, side, DEFAULT_LEG_POLE))
  const l: LegSpec = spec ?? { fk: { flex: 0, abduct: 3, knee: 2 } }
  let ankleTarget: V3
  let pole: V3
  let plantedFoot: Frame | undefined
  let fkToeOut = 0
  let ankleFlex = 0

  if (isPlantedLeg(l)) {
    const n = normalize(l.normal ?? [0, 1, 0])
    const toeHint = l.toe ?? pelvis.z
    let foot = frameFromYZ(l.plant, n, rejectFrom(toeHint, n))
    foot = { ...foot, o: addScaled(l.plant, n, ANKLE_HEIGHT) }
    const lift = (l.heelLift ?? 0) * DEG
    if (lift !== 0) {
      // pivot between the ball and the toe tip: the shoe is rigid, so this keeps the toes on the floor
      const ball = toWorld(foot, [0, -ANKLE_HEIGHT, BALL_OF_FOOT + 0.035])
      const r = (v: V3) => rotateAxis(v, foot.x, lift)
      foot = { o: add(ball, r(sub(foot.o, ball))), x: foot.x, y: r(foot.y), z: r(foot.z) }
    }
    plantedFoot = foot
    ankleTarget = foot.o
    const defPole = normalize(add(normalize(bodyToWorld(pelvis, side, DEFAULT_LEG_POLE)), normalize(rejectFrom(foot.z, n))))
    pole = l.pole || l.poleTarget ? resolvePole(l, hip, pelvis, side, DEFAULT_LEG_POLE) : defPole
  } else if (isFreeLeg(l)) {
    ankleTarget = l.ankle
    pole = resolvePole(l, hip, pelvis, side, DEFAULT_LEG_POLE)
    ankleFlex = l.ankleFlex ?? 0
    fkToeOut = l.toeOut ?? 0
  } else {
    const fk = l.fk
    const flex = (fk.flex ?? 0) * DEG
    const abd = (fk.abduct ?? 0) * DEG
    let d: V3 = [0, -1, 0]
    d = rotateAxis(d, [1, 0, 0], -flex)
    d = rotateAxis(d, [0, 0, 1], abd)
    let fwd: V3 = [0, 0, 1]
    fwd = rotateAxis(fwd, [1, 0, 0], -flex)
    fwd = rotateAxis(fwd, [0, 0, 1], abd)
    fwd = rotateAxis(fwd, d, (fk.rotate ?? 0) * DEG)
    const kneeFlex = clamp(fk.knee ?? 0, 0, LIMITS.kneeFlex[1]) * DEG
    // shank folds backward (away from the kneecap)
    const shank = rotateAxis(d, normalize(cross(fwd, d)), kneeFlex)
    const dW = bodyToWorld(pelvis, side, d)
    const sW = bodyToWorld(pelvis, side, shank)
    ankleTarget = addScaled(addScaled(hip, dW, THIGH), sW, SHANK)
    pole = l.pole || l.poleTarget ? resolvePole(l, hip, pelvis, side, DEFAULT_LEG_POLE) : bodyToWorld(pelvis, side, fwd)
    ankleFlex = l.ankleFlex ?? 0
    fkToeOut = l.toeOut ?? 0
  }

  const ik = solveTwoBone(hip, ankleTarget, THIGH, SHANK, pole, LIMITS.kneeFlex[1], fallback)
  if (ik.clampedHigh) clampedList.push(`${tag}>${LIMITS.kneeFlex[1]}`)
  if (ik.poleDegenerate) warnings.push(`${tag}: pole parallel to the leg`)

  let foot: Frame
  if (plantedFoot) {
    foot = plantedFoot
  } else {
    // foot from the shin: neutral = toes along the kneecap direction, sole ⟂ shin
    const shinDown = normalize(sub(ik.end, ik.mid))
    const kneeFwd = normalize(cross(ik.hinge, shinDown)) // anterior of the shin
    let f = frameFromYZ(ik.end, scale(shinDown, -1), kneeFwd)
    f = rotateLocal(f, 'y', (side === 'l' ? 1 : -1) * fkToeOut * DEG)
    f = rotateLocal(f, 'x', -ankleFlex * DEG)
    foot = f
  }
  return {
    hip,
    knee: ik.mid,
    ankle: ik.end,
    foot,
    hinge: ik.hinge,
    kneeFlex: ik.flexDeg,
    reachError: dist(ik.end, ankleTarget),
    clamped: clampedList,
    warnings,
  }
}

/** Solve a PoseSpec into world-space joints and segment frames. */
export function solvePose(spec: PoseSpec): SolvedPose {
  const clamped: string[] = []
  const warnings: string[] = []

  const pelvis = rootFrame(spec.root)
  const lumbar = applyAngles(offsetLocal(pelvis, LUMBAR_ORIGIN), spineAngles(spec.spine, 'lumbar'))
  const thorax = applyAngles(offsetLocal(lumbar, [0, LUMBAR_LENGTH, 0]), spineAngles(spec.spine, 'thorax'))
  const neck = applyAngles(offsetLocal(thorax, NECK_ORIGIN), spec.neck)
  const head = applyAngles(offsetLocal(neck, [0, NECK_LENGTH, 0]), spec.head)

  const frames = {} as Record<SegmentId, Frame>
  const joints = {} as Record<JointId, V3>
  frames.pelvis = pelvis
  frames.lumbar = lumbar
  frames.thorax = thorax
  frames.neck = neck
  frames.head = head
  joints.pelvis = pelvis.o
  joints.lumbar = lumbar.o
  joints.thorax = thorax.o
  joints.neckBase = neck.o
  joints.headPivot = head.o

  const reach = { lHand: 0, rHand: 0, lFoot: 0, rFoot: 0 }
  const hinges = { lElbow: [1, 0, 0] as V3, rElbow: [1, 0, 0] as V3, lKnee: [1, 0, 0] as V3, rKnee: [1, 0, 0] as V3 }
  const angles = {
    lElbow: 0,
    rElbow: 0,
    lKnee: 0,
    rKnee: 0,
    lForearmTwist: 0,
    rForearmTwist: 0,
    lWristDev: 0,
    rWristDev: 0,
    lWristFlex: 0,
    rWristFlex: 0,
    lAnkle: 0,
    rAnkle: 0,
  }
  const hands = { l: 'relaxed' as HandShape, r: 'relaxed' as HandShape }

  for (const side of SIDES) {
    const sx = side === 'l' ? 1 : -1
    // ── shoulder socket with scapular offsets + automatic scapulohumeral rhythm
    const sc = spec.scapula?.[side] ?? {}
    const el = clamp(sc.elevation ?? 0, -1, 1)
    const pr = clamp(sc.protraction ?? 0, -1, 1)
    let socket: V3 = [SHOULDER_SOCKET[0], SHOULDER_SOCKET[1], SHOULDER_SOCKET[2]]
    socket = [socket[0], socket[1] + (el >= 0 ? el * SCAPULA_ELEVATION : el * SCAPULA_DEPRESSION), socket[2]]
    const pv = pr >= 0 ? SCAPULA_PROTRACTION : SCAPULA_RETRACTION
    const pk = Math.abs(pr)
    socket = [socket[0] + pv[0] * pk, socket[1] + pv[1] * pk, socket[2] + pv[2] * pk]
    const armSpec = spec.arms?.[side]
    // rhythm: estimate humeral elevation from the target direction
    let estDir: V3 | undefined
    const restShoulder = toWorld(thorax, [socket[0] * sx, socket[1], socket[2]])
    if (armSpec && isGripArm(armSpec)) estDir = sub(armSpec.grip, restShoulder)
    else if (armSpec && isReachArm(armSpec)) estDir = sub(armSpec.wrist, restShoulder)
    else if (armSpec) {
      const fk = (armSpec as FkArmSpec).fk
      let d: V3 = [0, -1, 0]
      d = rotateAxis(d, [1, 0, 0], -(fk.flex ?? 0) * DEG)
      d = rotateAxis(d, [0, 0, 1], (fk.abduct ?? 0) * DEG)
      estDir = bodyToWorld(thorax, side, d)
    }
    if (estDir) {
      const elev = angleBetween(scale(thorax.y, -1), estDir) * RAD
      const k = smoothstep((elev - 80) / 90)
      socket = [socket[0] - 0.008 * k, socket[1] + 0.028 * k, socket[2]]
    }
    const shoulder = toWorld(thorax, [socket[0] * sx, socket[1], socket[2]])
    const girdle: Frame = { ...thorax, o: shoulder }
    frames[`${side}Girdle`] = girdle

    const arm = solveArm(side, armSpec, thorax, shoulder)
    clamped.push(...arm.clamped)
    warnings.push(...arm.warnings)
    reach[side === 'l' ? 'lHand' : 'rHand'] = arm.reachError
    hinges[side === 'l' ? 'lElbow' : 'rElbow'] = arm.hinge
    angles[side === 'l' ? 'lElbow' : 'rElbow'] = arm.elbowFlex
    hands[side] = arm.shape
    joints[`${side}Shoulder`] = shoulder
    joints[`${side}Elbow`] = arm.elbow
    joints[`${side}Wrist`] = arm.wrist
    joints[`${side}Grip`] = toWorld(arm.hand, GRIP_OFFSET)

    // upper arm: Y down the bone, Z anterior (away from the olecranon)
    const uaY = normalize(sub(arm.elbow, shoulder))
    const uaZ = normalize(cross(uaY, arm.hinge))
    frames[`${side}UpperArm`] = { o: shoulder, y: uaY, z: uaZ, x: cross(uaY, uaZ) }
    const faY = normalize(sub(arm.wrist, arm.elbow))
    const faZ = normalize(cross(faY, arm.hinge))
    const forearm: Frame = { o: arm.elbow, y: faY, z: faZ, x: cross(faY, faZ) }
    frames[`${side}Forearm`] = forearm
    // forearm twist: thumb direction vs. the anterior axis of the hinge frame
    const T = thumbDir(arm.hand, side)
    const twist = signedAngleAbout(faZ, T, faY) // + = toward forearm X
    // pronation sign: for the left arm X points medially → rotating the thumb toward X = pronation
    const pron = twist * (side === 'l' ? 1 : -1)
    angles[side === 'l' ? 'lForearmTwist' : 'rForearmTwist'] = pron
    frames[`${side}ForearmTwist`] = rotateLocal(forearm, 'y', twist * DEG)
    frames[`${side}Hand`] = arm.hand
    const dev = 90 - angleBetween(faY, T) * RAD
    angles[side === 'l' ? 'lWristDev' : 'rWristDev'] = Math.abs(dev)
    angles[side === 'l' ? 'lWristFlex' : 'rWristFlex'] = arm.wristFlex
    if (Math.abs(pron) > 100) warnings.push(`${side}Forearm: twisted ${pron.toFixed(0)}° (check thumb direction)`)
    if (Math.abs(dev) > 40) warnings.push(`${side}Wrist: deviation ${dev.toFixed(0)}° (handle axis not across the palm)`)

    // ── legs
    const hip = toWorld(pelvis, [HIP_SOCKET[0] * sx, HIP_SOCKET[1], HIP_SOCKET[2]])
    const leg = solveLeg(side, spec.legs?.[side], pelvis, hip)
    clamped.push(...leg.clamped)
    warnings.push(...leg.warnings)
    reach[side === 'l' ? 'lFoot' : 'rFoot'] = leg.reachError
    hinges[side === 'l' ? 'lKnee' : 'rKnee'] = leg.hinge
    angles[side === 'l' ? 'lKnee' : 'rKnee'] = leg.kneeFlex
    joints[`${side}Hip`] = hip
    joints[`${side}Knee`] = leg.knee
    joints[`${side}Ankle`] = leg.ankle
    // thigh/shank: Y down the bone, Z toward the kneecap
    const thY = normalize(sub(leg.knee, hip))
    const thZ = normalize(cross(leg.hinge, thY))
    frames[`${side}Thigh`] = { o: hip, y: thY, z: thZ, x: cross(thY, thZ) }
    const shY = normalize(sub(leg.ankle, leg.knee))
    const shZ = normalize(cross(leg.hinge, shY))
    frames[`${side}Shank`] = { o: leg.knee, y: shY, z: shZ, x: cross(shY, shZ) }
    frames[`${side}Foot`] = leg.foot
    joints[`${side}Heel`] = toWorld(leg.foot, [0, -ANKLE_HEIGHT, -0.05])
    joints[`${side}Toe`] = toWorld(leg.foot, [0, -ANKLE_HEIGHT, 0.2])
    // ankle angle: + dorsiflexion
    const ank = 90 - angleBetween(scale(shY, -1), leg.foot.z) * RAD
    angles[side === 'l' ? 'lAnkle' : 'rAnkle'] = ank
    if (ank > LIMITS.ankleFlex[1] + 8) clamped.push(`${side}Ankle dorsiflexion ${ank.toFixed(0)}°`)
    if (ank < LIMITS.ankleFlex[0] - 5) clamped.push(`${side}Ankle plantarflexion ${ank.toFixed(0)}°`)
  }

  // sanity: NaN guard
  for (const [k, v] of Object.entries(joints)) {
    if (!isFiniteV(v)) warnings.push(`NaN at ${k}`)
  }

  return { frames, joints, hinges, angles, hands, diagnostics: { reachErrors: reach, clamped, warnings } }
}

/* ───────────────────────── Authoring helpers ───────────────────────── */

/** RootSpec from angles. */
export function rootFromAngles(pos: V3, yaw = 0, pitch = 0, roll = 0): RootSpec {
  return { pos, yaw, pitch, roll }
}

/** RootSpec from the belly direction and the head-ward direction. */
export function rootFromVectors(pos: V3, forward: V3, up: V3): RootSpec {
  return { pos, forward, up }
}

/** The neutral standing pose (feet under the hips, arms relaxed). */
export function standingPose(x = 0, z = 0, yaw = 0): PoseSpec {
  const f = rootFrame({ pos: [x, HIP_HEIGHT, z], yaw })
  const footL = toWorld(f, [0.11, -HIP_HEIGHT, 0.0])
  const footR = toWorld(f, [-0.11, -HIP_HEIGHT, 0.0])
  const toeL = dirToWorld(f, [0.12, 0, 1])
  const toeR = dirToWorld(f, [-0.12, 0, 1])
  return {
    root: { pos: [x, HIP_HEIGHT - 0.004, z], yaw },
    legs: { l: { plant: [footL[0], 0, footL[2]], toe: toeL }, r: { plant: [footR[0], 0, footR[2]], toe: toeR } },
  }
}

/* ───────────────────────── Pose interpolation ───────────────────────── */

function lerpAngles(a: JointAngles | undefined, b: JointAngles | undefined, t: number): JointAngles | undefined {
  if (!a && !b) return undefined
  const A = a ?? {}
  const B = b ?? {}
  return {
    flex: mix(A.flex ?? 0, B.flex ?? 0, t),
    lateral: mix(A.lateral ?? 0, B.lateral ?? 0, t),
    twist: mix(A.twist ?? 0, B.twist ?? 0, t),
  }
}

function lerpDir(a: V3 | undefined, b: V3 | undefined, t: number): V3 | undefined {
  if (!a || !b) return t < 0.5 ? a : b
  return normalize(lerp(normalize(a), normalize(b), t), normalize(b))
}
function lerpPt(a: V3 | undefined, b: V3 | undefined, t: number): V3 | undefined {
  if (!a || !b) return t < 0.5 ? a : b
  return lerp(a, b, t)
}
const lerpNum = (a: number | undefined, b: number | undefined, t: number) =>
  a === undefined && b === undefined ? undefined : mix(a ?? 0, b ?? 0, t)

function lerpRoot(a: RootSpec, b: RootSpec, t: number): RootSpec {
  const pos = lerp(a.pos, b.pos, t)
  if (!a.forward && !b.forward) {
    return { pos, yaw: lerpNum(a.yaw, b.yaw, t), pitch: lerpNum(a.pitch, b.pitch, t), roll: lerpNum(a.roll, b.roll, t) }
  }
  const q = quatSlerp(quatFromFrame(rootFrame(a)), quatFromFrame(rootFrame(b)), t)
  const f = frameFromQuat(pos, q)
  return { pos, forward: f.z, up: f.y }
}

function lerpPole<T extends LimbPole>(a: T, b: T, t: number): LimbPole {
  return {
    pole: lerpDir(a.pole, b.pole, t),
    poleSpace: t < 0.5 ? a.poleSpace : b.poleSpace,
    poleTarget: lerpPt(a.poleTarget, b.poleTarget, t),
  }
}

function lerpArm(a: ArmSpec | undefined, b: ArmSpec | undefined, t: number): ArmSpec | undefined {
  if (!a || !b) return t < 0.5 ? a : b
  if (isGripArm(a) && isGripArm(b)) {
    return {
      ...lerpPole(a, b, t),
      grip: lerp(a.grip, b.grip, t),
      thumb: lerpDir(a.thumb, b.thumb, t)!,
      wristFlex: lerpNum(a.wristFlex, b.wristFlex, t),
      hand: t < 0.5 ? a.hand : b.hand,
    }
  }
  if (isReachArm(a) && isReachArm(b)) {
    return {
      ...lerpPole(a, b, t),
      wrist: lerp(a.wrist, b.wrist, t),
      palm: lerpDir(a.palm, b.palm, t),
      wristFlex: lerpNum(a.wristFlex, b.wristFlex, t),
      wristDev: lerpNum(a.wristDev, b.wristDev, t),
      hand: t < 0.5 ? a.hand : b.hand,
    }
  }
  if (!isGripArm(a) && !isReachArm(a) && !isGripArm(b) && !isReachArm(b)) {
    return {
      ...lerpPole(a, b, t),
      fk: {
        flex: lerpNum(a.fk.flex, b.fk.flex, t),
        abduct: lerpNum(a.fk.abduct, b.fk.abduct, t),
        rotate: lerpNum(a.fk.rotate, b.fk.rotate, t),
        elbow: lerpNum(a.fk.elbow, b.fk.elbow, t),
      },
      pronation: lerpNum(a.pronation, b.pronation, t),
      wristFlex: lerpNum(a.wristFlex, b.wristFlex, t),
      hand: t < 0.5 ? a.hand : b.hand,
    }
  }
  return t < 0.5 ? a : b
}

function lerpLeg(a: LegSpec | undefined, b: LegSpec | undefined, t: number): LegSpec | undefined {
  if (!a || !b) return t < 0.5 ? a : b
  if (isPlantedLeg(a) && isPlantedLeg(b)) {
    return {
      ...lerpPole(a, b, t),
      plant: lerp(a.plant, b.plant, t),
      toe: lerpDir(a.toe, b.toe, t),
      normal: lerpDir(a.normal, b.normal, t),
      heelLift: lerpNum(a.heelLift, b.heelLift, t),
    }
  }
  if (isFreeLeg(a) && isFreeLeg(b)) {
    return {
      ...lerpPole(a, b, t),
      ankle: lerp(a.ankle, b.ankle, t),
      ankleFlex: lerpNum(a.ankleFlex, b.ankleFlex, t),
      toeOut: lerpNum(a.toeOut, b.toeOut, t),
    }
  }
  if (!isPlantedLeg(a) && !isFreeLeg(a) && !isPlantedLeg(b) && !isFreeLeg(b)) {
    return {
      ...lerpPole(a, b, t),
      fk: {
        flex: lerpNum(a.fk.flex, b.fk.flex, t),
        abduct: lerpNum(a.fk.abduct, b.fk.abduct, t),
        rotate: lerpNum(a.fk.rotate, b.fk.rotate, t),
        knee: lerpNum(a.fk.knee, b.fk.knee, t),
      },
      ankleFlex: lerpNum(a.ankleFlex, b.ankleFlex, t),
      toeOut: lerpNum(a.toeOut, b.toeOut, t),
    }
  }
  return t < 0.5 ? a : b
}

/**
 * Interpolate two PoseSpecs of the same shape (same limb modes). Positions are
 * lerped, directions are normalised-lerped, the root orientation is slerped.
 * Mismatched limb modes switch at t = 0.5 — avoid that; it pops.
 */
export function lerpPose(a: PoseSpec, b: PoseSpec, t: number): PoseSpec {
  const sideMap = <S, R>(x: { l?: S; r?: S } | undefined, y: { l?: S; r?: S } | undefined, f: (p?: S, q?: S) => R | undefined) =>
    x || y ? { l: f(x?.l, y?.l), r: f(x?.r, y?.r) } : undefined
  return {
    root: lerpRoot(a.root, b.root, t),
    spine: a.spine || b.spine
      ? {
          ...lerpAngles(a.spine, b.spine, t),
          lumbar: lerpAngles(a.spine?.lumbar, b.spine?.lumbar, t),
          thorax: lerpAngles(a.spine?.thorax, b.spine?.thorax, t),
        }
      : undefined,
    neck: lerpAngles(a.neck, b.neck, t),
    head: lerpAngles(a.head, b.head, t),
    scapula: sideMap(a.scapula, b.scapula, (p, q) =>
      p || q
        ? { elevation: mix(p?.elevation ?? 0, q?.elevation ?? 0, t), protraction: mix(p?.protraction ?? 0, q?.protraction ?? 0, t) }
        : undefined,
    ),
    arms: sideMap(a.arms, b.arms, (p, q) => lerpArm(p, q, t)),
    legs: sideMap(a.legs, b.legs, (p, q) => lerpLeg(p, q, t)),
  }
}

/** Convenience: dirToLocal re-export for clip helpers. */
export { dirToLocal }
