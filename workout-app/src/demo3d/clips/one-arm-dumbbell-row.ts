/**
 * One-arm dumbbell row (right arm), left knee and left hand on a flat bench.
 *
 * Setup (derived at module load from the bench and the anatomy):
 *   - the left shin lies flat along the seat end of the pad (shin-front
 *     landmark ~3 cm before the end, the relaxed foot hanging off the end), the
 *     knee joint just ahead of the hip (hip flexion ≈ 95°, knee ≈ 105°),
 *   - pelvis height is the compromise between the kneeling thigh and the right
 *     foot, which is planted beside the bench (out to the side and back, clear
 *     of the bench's front foot) with a soft ~14° knee; hips level,
 *   - the torso is a straight, neutral line facing the floor, 12° head-up (with
 *     this anatomy and a 43 cm bench a flatter back would need the support hand
 *     beyond the end of the pad); the left arm is straight (soft elbow), palm
 *     flat on the pad a little ahead of the shoulder, fingertips ~1 cm from the end,
 *   - the right arm hangs straight under the shoulder with the shoulder blade
 *     dropped toward the floor, neutral grip (handle parallel to the bench).
 *
 * Movement: the right elbow travels up and back along the side of the body
 * (abduction ≤ 15°) while the shoulder blade retracts; the forearm stays about
 * vertical ("the hand is a hook") so the dumbbell arcs up and back toward the
 * hip, finishing beside the lower ribs with the elbow above the back. Torso,
 * hips, head, the supporting knee / hand and the right foot stay fixed (the
 * trunk does not turn open, so the straight support arm stays still). ~1 s stretch at the bottom, ~1 s squeeze at the top,
 * 2 s lowering. The finish keeps the dumbbell's rear head ~1 cm in front of
 * the standing thigh.
 */
import { Bench, Dumbbell } from '../props'
import { type ArmSpec, type PoseSpec, solvePose, thumbDir } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import { FOREARM, HAND, HIP_HALF_WIDTH, SHANK, THIGH, UPPER_ARM } from '../rig/proportions'
import { type V3, DEG, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const bench = new Bench({ position: [0, 0, 0] })
const db = new Dumbbell()
const PAD = Bench.PAD_TOP

const timing = rep({
  first: 'concentric',
  concentric: 1.05,
  bottomPause: 0.8,
  eccentric: 2.0,
  topPause: 0.75,
  labels: { concentric: 'pull', eccentric: 'down', bottom: 'squeeze', top: 'stretch' },
})

// ── torso: facing the floor, head toward −Z (so the figure's right / working side is +X), slightly head-up
const SLOPE = 12
const UPV: V3 = [0, Math.sin(SLOPE * DEG), -Math.cos(SLOPE * DEG)]
const FWD: V3 = [0, -Math.cos(SLOPE * DEG), -Math.sin(SLOPE * DEG)]

const SCAP_L = { elevation: 0.05, protraction: 0.2 }
const scapR = (p: number) => ({ elevation: mix(0.05, -0.2, p), protraction: mix(0.6, -0.85, p) })

// ── support arm: straight with a soft elbow, palm flat on the pad ahead of the shoulder
const SUPPORT_ELBOW = 10
const REACH = Math.sqrt(UPPER_ARM ** 2 + FOREARM ** 2 + 2 * UPPER_ARM * FOREARM * Math.cos(SUPPORT_ELBOW * DEG))
const WRIST_Y = PAD + 0.019
function supportArm(wrist: V3, forearmFromVertical: number): ArmSpec {
  return {
    wrist,
    palm: [0, 0, 1], // ⟂ forearm toward the feet → after the wrist extension the palm faces the pad
    wristFlex: -(90 - forearmFromVertical),
    pole: [0.3, -1, -0.15],
    poleSpace: 'body',
    hand: 'flat',
  }
}

const HIP_Y = 0.895
const KNEE_Y = PAD + 0.05 // knee joint over the pad: the tibial tuberosity rests on it
/** Kneeling thigh: knee a little ahead of the hip (hip flexion ≈ 95°), long enough to reach the pad. */
const KNEE_AHEAD = Math.sqrt(THIGH * THIGH - (HIP_Y - KNEE_Y) ** 2)
/** Shin flat on the pad toward the end of the bench (the shin front tapers toward the ankle). */
const SHIN_DIR: V3 = [0, -0.042, 1]
/** Where the shin-front landmark (82 % down the shin) rests: just before the end of the seat pad. */
const SHIN_ON_PAD_Z = bench.padPoint(-0.315)[2]

function layout(kneeZ: number) {
  const knee: V3 = [-0.005, KNEE_Y, kneeZ]
  const hipZ = kneeZ + KNEE_AHEAD
  const pelvis: V3 = [knee[0] + HIP_HALF_WIDTH, HIP_Y, hipZ]
  const sl = Math.hypot(...SHIN_DIR)
  const ankle: V3 = [knee[0], knee[1] + (SHANK * SHIN_DIR[1]) / sl, knee[2] + (SHANK * SHIN_DIR[2]) / sl]
  const trunk: PoseSpec = {
    root: { pos: pelvis, forward: FWD, up: UPV },
    spine: { flex: 0 },
    neck: { flex: -6 },
    legs: {
      // foot relaxed, hanging off the end of the bench
      l: { ankle, pole: [0, -0.4, -1], ankleFlex: -40 },
      // standing leg: foot beside the bench, out to the side and back, toes turned out toward the head end
      r: { plant: [pelvis[0] + HIP_HALF_WIDTH + 0.15, 0, hipZ + 0.22], toe: [0.45, 0, -1], pole: [0.45, 0.05, -1] },
    },
  }
  // iterate: shoulder → wrist on the pad → shoulder (scapulohumeral rhythm moves it a little)
  let wrist: V3 = [-0.1, WRIST_Y, hipZ - 0.7]
  let foreAng = 20
  for (let i = 0; i < 4; i++) {
    const s = solvePose({ ...trunk, scapula: { l: SCAP_L, r: scapR(0) }, arms: { l: supportArm(wrist, foreAng) } })
    const sh = s.joints.lShoulder
    const dy = sh[1] - WRIST_Y
    wrist = [sh[0] + 0.015, WRIST_Y, sh[2] - Math.sqrt(Math.max(0, REACH * REACH - dy * dy))]
    foreAng = Math.acos(Math.min(1, -s.frames.lForearm.y[1])) / DEG
  }
  const s = solvePose({ ...trunk, scapula: { l: SCAP_L, r: scapR(0) }, arms: { l: supportArm(wrist, foreAng) } })
  const tips = s.frames.lHand.o[2] + s.frames.lHand.y[2] * HAND
  return { knee, pelvis, trunk, support: supportArm(wrist, foreAng), wrist, foreAng, tips, shin: landmark(s, 'lShinFront') }
}
// slide the set-up along the bench so the shin lies on the seat pad up to its end
const L0 = layout(0)
const L = layout(SHIN_ON_PAD_Z - L0.shin[2])
const TRUNK = L.trunk
const SUPPORT = L.support

// ── rowing arm (FK, thorax-relative): hanging straight → elbow up and back along the ribs
const HANG = 90 - SLOPE + 2 // shoulder flexion that hangs the arm straight down (just ahead of vertical)
function rowArm(p: number): ArmSpec {
  // the elbow bends at the same rate the upper arm swings back → the forearm stays ~vertical
  return {
    fk: { flex: mix(HANG, -24, p), abduct: mix(8, 15, p), rotate: mix(0, 6, p), elbow: mix(4, 111, p) },
    pronation: mix(0, 6, p),
    wristFlex: 0,
    hand: 'grip',
  }
}

export const oneArmDumbbellRow = defineClip({
  id: 'one-arm-dumbbell-row',
  expect: [
    { joint: 'trunkIncline', at: 'all', min: 75, max: 90, source: ['cues'], note: 'back close to parallel with the floor, head end slightly higher' },
    { joint: 'elbowFlex', side: 'l', at: 'all', min: 0, max: 15, source: ['cues'], note: 'support arm straight, a pillar' },
    { joint: 'elbowFlex', side: 'r', at: 'start', min: 0, max: 10, source: ['cues'], note: 'bottom: the working arm hangs straight' },
    { joint: 'forearmIncline', side: 'r', at: 'all', min: 0, max: 10, source: ['cues'], note: 'forearm roughly vertical through the whole pull' },
    { joint: 'shoulderFlex', side: 'r', at: 'end', min: -60, max: -20, source: ['cues', 'aaos1965'], note: 'top: elbow past the torso, within the 60° extension norm' },
    { joint: 'clavicleProtraction', side: 'r', at: 'start', min: 5, max: 20, source: ['cues', 'scJoint'], note: 'bottom: the shoulder blade glides down toward the floor' },
  ],
  title: 'One-arm dumbbell row',
  durationSec: timing.durationSec,
  // set up facing −Z (head toward −Z, left at −X); 'side' shows the working (right) side
  camera: { azimuthDeg: 112, elevationDeg: 14, zoom: 1.05, facingDeg: 180, sideView: 'right' },
  phases: timing.phases,
  muscles: { primary: ['lats', 'upper-back'], secondary: ['rear-delts', 'traps', 'biceps', 'brachialis', 'forearms'] },
  props: { bench, db },
  contacts: [
    { landmark: 'lPalm', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'lShinFront', prop: 'bench', anchor: 'seatPad', mode: 'surface' },
    { landmark: 'rGrip', prop: 'db', anchor: 'grip' },
  ],
  frame(t) {
    const p = timing.progress(t)
    const pose: PoseSpec = {
      ...TRUNK,
      // square hips and shoulders: no twist (a twist also moves the left shoulder and would bend the locked support arm)
      spine: { flex: 0 },
      scapula: { l: SCAP_L, r: scapR(p) },
      arms: { l: SUPPORT, r: rowArm(p) },
    }
    const s = solvePose(pose)
    return {
      pose,
      props: { db: { center: s.joints.rGrip, axis: thumbDir(s.frames.rHand, 'r') as V3 } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for tests / docs. */
export const rowSetup = { knee: L.knee, pelvis: L.pelvis, wrist: L.wrist, forearmFromVertical: L.foreAng, fingertipsZ: L.tips, shinFront: L.shin }
