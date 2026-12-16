/**
 * Push-up on a gym mat.
 *
 * The body is one rigid board from head to heels, balanced on the toes (feet
 * hip-width apart) and pivoting about them; the palms are flat on the mat,
 * slightly wider than the shoulders, fingers forward. The clip drives the
 * board angle; the arms are solved by IK from the fixed hands:
 *   top    — ~17° incline, arms straight (elbows ~7°: locked out, not
 *            hyperextended), hands in line with the lower chest (~16 cm
 *            toward the feet from under the shoulders, arms ~15° off
 *            vertical), then the shoulder blades spread around the ribs
 *            (serratus finish),
 *   bottom — body almost horizontal with the chest ~5 cm off the mat,
 *            elbows travelling back at ~40° from the torso (arrow, not T),
 *            hands beside the lower chest, wrists under the elbows (forearms
 *            within ~9° of vertical from the front, ~11° from the side),
 *            shoulder blades drawn together.
 * The wrists are fixed points on the mat (reach IK, palms flat): a grip on a
 * virtual handle could not hold a straight arm on target.
 * Head stays in line with the spine, eyes on the mat just ahead of the hands.
 */
import { ExerciseMat } from '../props/exercise-mat'
import { type PoseSpec, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import { SHANK, THIGH } from '../rig/proportions'
import { type V3, add, addScaled, mix, scale, solve1d } from './helpers'
import { smoothstep } from '../rig/math'
import { boardAxes, flatReachHands, onToes } from './b4-floor'
import { rep } from './timing'
import { defineClip } from './types'

// wide enough for the hands (centres 70 cm apart, outer edges ~80 cm): a 66 cm mat would leave them hanging over its edges
const mat = new ExerciseMat({ position: [0, 0, 0.35], width: 0.9 })
const SURF = mat.topY

const FOOT_X = 0.1 // feet hip-width apart
const HAND_X = 0.35 // hand centres ~70 cm apart: as wide as the elbows at the bottom (40° flare), so the forearms stand near vertical
const TOE_Z = -0.5 // toe tips on the mat
const LIFT = 72 // heel lift: foot ~72° to the mat; the ankle closes as the body lowers
const KNEE = 3 // straight legs, unlocked
const LEG = Math.sqrt(THIGH * THIGH + SHANK * SHANK + 2 * THIGH * SHANK * Math.cos((KNEE * Math.PI) / 180))
const ELBOW_POLE: V3 = [0.62, -0.8, -1] // elbows out ~40° from the torso, back toward the feet, and up

const timing = rep({
  first: 'eccentric',
  eccentric: 2.0,
  bottomPause: 0.6,
  concentric: 1.05,
  topPause: 0.3,
  labels: { eccentric: 'down', concentric: 'push', bottom: 'hold', top: 'hold' },
})

/** The board (no arms) at body angle beta; prot = scapular protraction. */
function board(beta: number, prot: number): PoseSpec {
  const l = onToes(FOOT_X, SURF, TOE_Z, LIFT)
  const r = onToes(-FOOT_X, SURF, TOE_Z, LIFT)
  const { up, forward } = boardAxes(beta)
  const ankleMid = scale(add(l.ankle, r.ankle), 0.5)
  const hip = addScaled(ankleMid, up, Math.sqrt(LEG * LEG - 0.01 * 0.01))
  const sc = { elevation: -0.2, protraction: prot }
  return {
    root: { pos: hip, up, forward },
    spine: { flex: 1 },
    neck: { flex: -12 },
    scapula: { l: sc, r: sc },
    legs: { l: l.leg, r: r.leg },
  }
}
const PROT_TOP = 0.55
const PROT_BOTTOM = -0.6

// ── top: arms straight (elbows ~7°), the wrists HAND_BEHIND toward the feet from the shoulder joints (in line with
//    the lower chest at the top, so they end beside the lower chest, under the elbows, at the bottom).
const HAND_BEHIND = 0.16
const TOP_ELBOW = 7
const shoulderZ = (beta: number) => {
  const s = solvePose(board(beta, PROT_TOP))
  return (s.joints.lShoulder[2] + s.joints.rShoulder[2]) / 2
}
const WRIST_Y = SURF + 0.021 // palm on the mat
let HAND_Z = 0.8
let BETA_TOP = 19
for (let i = 0; i < 4; i++) {
  BETA_TOP = solve1d((b) => {
    const base = board(b, PROT_TOP)
    const w = { l: [HAND_X, WRIST_Y, HAND_Z] as V3, r: [-HAND_X, WRIST_Y, HAND_Z] as V3 }
    return solvePose({ ...base, arms: flatReachHands(base, w, ELBOW_POLE) }).angles.lElbow - TOP_ELBOW
  }, 8, 32)
  HAND_Z = shoulderZ(BETA_TOP) - HAND_BEHIND
}
const WRISTS = { l: [HAND_X, WRIST_Y, HAND_Z] as V3, r: [-HAND_X, WRIST_Y, HAND_Z] as V3 }
// ── bottom: chest ~5 cm above the mat (spec 3–8 cm: "chest a few cm off the floor")
const BETA_BOTTOM = solve1d((b) => landmark(solvePose(board(b, PROT_BOTTOM)), 'chest')[1] - (SURF + 0.05), -4, 10)

export const pushUp = defineClip({
  id: 'push-up',
  expect: [
    { joint: 'elbowFlex', at: 'start', min: 0, max: 10, source: ['cues'], note: 'top: arms straight' },
    { joint: 'shoulderAbduct', at: 'end', min: 30, max: 45, source: ['cues'], note: 'elbows 30–45° from the body at the bottom' },
    { joint: 'forearmSagittal', at: 'end', min: 0, max: 15, source: ['cues'], note: 'bottom: hands beside the lower chest, roughly under the elbows' },
    { joint: 'trunkThigh', at: 'all', min: -5, max: 5, source: ['cues'], note: 'a rigid board: ears, shoulders, hips, knees and ankles in one line' },
  ],
  title: 'Push-up',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 66, elevationDeg: 14, zoom: 1.08 },
  phases: timing.phases,
  muscles: { primary: ['chest'], secondary: ['front-delts', 'triceps', 'abs'] },
  props: { mat },
  contacts: [
    { landmark: 'lPalm', prop: 'mat', anchor: 'top', mode: 'surface', tolerance: 0.012 },
    { landmark: 'rPalm', prop: 'mat', anchor: 'top', mode: 'surface', tolerance: 0.012 },
    { landmark: 'lToe', prop: 'mat', anchor: 'top', mode: 'surface', tolerance: 0.008 },
    { landmark: 'rToe', prop: 'mat', anchor: 'top', mode: 'surface', tolerance: 0.008 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = top (arms straight), 1 = bottom (chest near the mat)
    // the blades leave the protracted top (serratus finish) gradually, so the straight arms stay on target as the body tips
    const base = board(mix(BETA_TOP, BETA_BOTTOM, p), mix(PROT_TOP, PROT_BOTTOM, smoothstep(p)))
    return { pose: { ...base, arms: flatReachHands(base, WRISTS, ELBOW_POLE) }, effort: timing.effort(t) }
  },
})

/** Exposed for tests / tuning. */
export const pushUpSetup = { BETA_TOP, BETA_BOTTOM, HAND_Z, board, WRISTS, ELBOW_POLE }
