/**
 * Body-surface landmarks computed from a SolvedPose with the same anthropometry
 * the mannequin geometry is built from. Clip contacts and the validator use
 * these to check that hands are on handles, the seat is under the sit-bones,
 * the back is on the pad, shins are on rollers, etc.
 */
import { type Frame, type V3, toWorld } from './math'
import {
  ANKLE_HEIGHT,
  ARM_PROFILE,
  FOREARM,
  GRIP_OFFSET,
  LEG_PROFILE,
  LUMBAR_ORIGIN,
  LUMBAR_LENGTH,
  type LimbStation,
  PALM_CENTER,
  SHANK,
  SIT_DEPTH,
  THIGH,
  TOE_FRONT,
  HEEL_BACK,
  BALL_OF_FOOT,
  UPPER_ARM,
  sampleLimb,
  sampleTorso,
} from './proportions'
import type { JointId, Side, SolvedPose } from './pose'

export type SideLandmark =
  | 'Grip'
  | 'Palm'
  | 'Wrist'
  | 'Sole'
  | 'Heel'
  | 'Toe'
  | 'Ball'
  | 'ShinFront'
  | 'CalfBack'
  | 'KneeFront'
  | 'ThighFront'
  | 'UpperThigh'
  | 'ThighBack'
  | 'UpperArmBack'
  | 'ElbowBack'
  | 'ForearmBack'

export type Landmark =
  | `${Side}${SideLandmark}`
  | 'sitBones'
  | 'sacrum'
  | 'lowerBack'
  | 'upperBack'
  | 'chest'
  | 'sternum'
  | 'belly'
  | 'hipFront'
  | 'headBack'

export const LANDMARK_DOC: Record<string, string> = {
  Grip: 'centre of the handle inside the fist',
  Palm: 'centre of the palm surface',
  Wrist: 'wrist joint centre',
  Sole: 'sole point under the ankle',
  Heel: 'bottom of the heel',
  Toe: 'bottom of the toe tip',
  Ball: 'bottom of the ball of the foot',
  ShinFront: 'front of the shin, 82% down from the knee (roller-pad contact)',
  CalfBack: 'back of the lower leg, 85% down (leg-curl pad contact)',
  KneeFront: 'front of the kneecap',
  ThighFront: 'front of the thigh, 75% down (leg-curl / seated thigh pad)',
  UpperThigh: 'front of the thigh just below the hip crease (back-extension pad)',
  ThighBack: 'back of the thigh at mid-length (seat contact)',
  UpperArmBack: 'back of the upper arm, 70% down (preacher pad)',
  ElbowBack: 'olecranon',
  ForearmBack: 'back of the forearm at mid-length',
  sitBones: 'ischial tuberosities (seat contact)',
  sacrum: 'back of the pelvis (lying on a pad)',
  lowerBack: 'lumbar back surface',
  upperBack: 'upper back between the shoulder blades (lying on a pad)',
  chest: 'front of the chest at the nipple line (bar touch point)',
  sternum: 'lower sternum',
  belly: 'front of the abdomen',
  hipFront: 'front of the hip crease (hyperextension pad)',
  headBack: 'back of the skull',
}

const torsoBack = (r: number) => sampleTorso(r).back
const torsoFront = (r: number) => sampleTorso(r).front

/** Rest-space (x, r, z) torso point → world via the rigid segment that owns that height. */
function torsoPoint(p: SolvedPose, r: number, z: number): V3 {
  // pelvis owns r < 0.03, lumbar 0.15–0.19, thorax 0.31–0.5 (see body.ts skin weights)
  if (r < 0.08) return toWorld(p.frames.pelvis, [0, r, z])
  const lumbarR = LUMBAR_ORIGIN[1]
  if (r < 0.25) return toWorld(p.frames.lumbar, [0, r - lumbarR, z - LUMBAR_ORIGIN[2]])
  const thoraxR = lumbarR + LUMBAR_LENGTH
  return toWorld(p.frames.thorax, [0, r - thoraxR, z - LUMBAR_ORIGIN[2]])
}

/** Point on the anterior (dir 1) / posterior (dir −1) surface at local y of a segment whose profile starts at yOffset. */
function limbSurface(f: Frame, profile: LimbStation[], yOffset: number, y: number, dir: 1 | -1): V3 {
  const s = sampleLimb(profile, yOffset + y)
  return toWorld(f, [0, y, (s.ap ?? 0) + dir * s.rap])
}

/** World position of a named body landmark. */
export function landmark(p: SolvedPose, name: Landmark): V3 {
  switch (name) {
    case 'sitBones':
      return toWorld(p.frames.pelvis, [0, -SIT_DEPTH, -0.035])
    case 'sacrum':
      return torsoPoint(p, 0.02, torsoBack(0.02))
    case 'lowerBack':
      return torsoPoint(p, 0.17, torsoBack(0.17))
    case 'upperBack':
      return torsoPoint(p, 0.4, torsoBack(0.4))
    case 'chest':
      return torsoPoint(p, 0.36, torsoFront(0.36))
    case 'sternum':
      return torsoPoint(p, 0.33, torsoFront(0.33))
    case 'belly':
      return torsoPoint(p, 0.17, torsoFront(0.17))
    case 'hipFront':
      return toWorld(p.frames.pelvis, [0, -0.02, torsoFront(-0.02)])
    case 'headBack':
      return toWorld(p.frames.head, [0, 0.085, 0.022 - 0.098 * 1.04])
  }
  const side = name[0] as Side
  const what = name.slice(1) as SideLandmark
  const F = p.frames
  switch (what) {
    case 'Grip':
      return toWorld(F[`${side}Hand`], GRIP_OFFSET)
    case 'Palm':
      return toWorld(F[`${side}Hand`], [PALM_CENTER[0], PALM_CENTER[1], 0.017])
    case 'Wrist':
      return F[`${side}Hand`].o
    case 'Sole':
      return toWorld(F[`${side}Foot`], [0, -ANKLE_HEIGHT, 0])
    case 'Heel':
      return toWorld(F[`${side}Foot`], [0, -ANKLE_HEIGHT, -HEEL_BACK + 0.012])
    case 'Toe':
      return toWorld(F[`${side}Foot`], [0, -ANKLE_HEIGHT, TOE_FRONT - 0.015])
    case 'Ball':
      return toWorld(F[`${side}Foot`], [0, -ANKLE_HEIGHT, BALL_OF_FOOT])
    case 'ShinFront':
      return limbSurface(F[`${side}Shank`], LEG_PROFILE, THIGH, 0.82 * SHANK, 1)
    case 'CalfBack':
      return limbSurface(F[`${side}Shank`], LEG_PROFILE, THIGH, 0.85 * SHANK, -1)
    case 'KneeFront':
      return toWorld(F[`${side}Thigh`], [0, THIGH - 0.005, 0.066])
    case 'ThighFront':
      return limbSurface(F[`${side}Thigh`], LEG_PROFILE, 0, 0.75 * THIGH, 1)
    case 'UpperThigh':
      return limbSurface(F[`${side}Thigh`], LEG_PROFILE, 0, 0.16 * THIGH, 1)
    case 'ThighBack':
      return limbSurface(F[`${side}Thigh`], LEG_PROFILE, 0, 0.5 * THIGH, -1)
    case 'UpperArmBack':
      return limbSurface(F[`${side}UpperArm`], ARM_PROFILE, 0, 0.7 * UPPER_ARM, -1)
    case 'ElbowBack':
      return toWorld(F[`${side}Forearm`], [0, 0, -0.044])
    case 'ForearmBack':
      return limbSurface(F[`${side}Forearm`], ARM_PROFILE, UPPER_ARM, 0.5 * FOREARM, -1)
  }
  throw new Error(`unknown landmark ${name}`)
}

/* ───────────────────────── Names valid in v2 cue diagrams ───────────────────────── */
// docs/V2-CONTRACTS.md §3. A JSON copy lives in docs/research/cues/_pose-names.json for
// scripts/build-exercises.mjs; src/data/exercises.cues.test.ts keeps the two in sync.

/** Every solved joint (SolvedPose.joints). l = the lifter's left, r = right. */
export const POSE_JOINTS = [
  'pelvis',
  'lumbar',
  'thorax',
  'neckBase',
  'headPivot',
  'lShoulder',
  'rShoulder',
  'lElbow',
  'rElbow',
  'lWrist',
  'rWrist',
  'lGrip',
  'rGrip',
  'lHip',
  'rHip',
  'lKnee',
  'rKnee',
  'lAnkle',
  'rAnkle',
  'lHeel',
  'rHeel',
  'lToe',
  'rToe',
] as const satisfies readonly JointId[]

/** Every body-surface landmark (`landmark()`), minus names already in POSE_JOINTS. */
export const POSE_LANDMARKS = [
  'sitBones',
  'sacrum',
  'lowerBack',
  'upperBack',
  'chest',
  'sternum',
  'belly',
  'hipFront',
  'headBack',
  'lPalm',
  'rPalm',
  'lSole',
  'rSole',
  'lBall',
  'rBall',
  'lShinFront',
  'rShinFront',
  'lCalfBack',
  'rCalfBack',
  'lKneeFront',
  'rKneeFront',
  'lThighFront',
  'rThighFront',
  'lUpperThigh',
  'rUpperThigh',
  'lThighBack',
  'rThighBack',
  'lUpperArmBack',
  'rUpperArmBack',
  'lElbowBack',
  'rElbowBack',
  'lForearmBack',
  'rForearmBack',
] as const satisfies readonly Landmark[]

/** Names a pose diagram may `highlight` or point an `arrow` overlay at (muscle ids are valid highlights too). */
export const POSE_TARGETS: readonly string[] = [...POSE_JOINTS, ...POSE_LANDMARKS]

/**
 * Joints an `angle` overlay can measure: the interior angle between the two segments that meet
 * there (180° = straight). Shoulder: thorax axis ↔ upper arm; elbow: upper arm ↔ forearm;
 * wrist: forearm ↔ hand; hip: thorax/pelvis axis ↔ thigh; knee: thigh ↔ shank; ankle: shank ↔ foot.
 */
export const ANGLE_JOINTS = [
  'lShoulder',
  'rShoulder',
  'lElbow',
  'rElbow',
  'lWrist',
  'rWrist',
  'lHip',
  'rHip',
  'lKnee',
  'rKnee',
  'lAnkle',
  'rAnkle',
] as const satisfies readonly JointId[]

// Compile-time: every JointId and every Landmark is listed.
type _MissingJoint = Exclude<JointId, (typeof POSE_JOINTS)[number]>
type _MissingLandmark = Exclude<Landmark, (typeof POSE_LANDMARKS)[number] | (typeof POSE_JOINTS)[number]>
const _allListed: [_MissingJoint, _MissingLandmark] extends [never, never] ? true : never = true
void _allListed
