/**
 * Push-up on a gym mat.
 *
 * The body is one rigid board from head to heels, balanced on the toes (feet
 * hip-width apart) and pivoting about them; the palms are flat on the mat,
 * slightly wider than the shoulders, fingers forward. The clip drives the
 * board angle; the arms are solved by IK from the fixed hands:
 *   top    — ~17° incline, arms straight (elbows ~7°: locked out, not
 *            hyperextended) with the hands under the front of the shoulders,
 *            then the shoulder blades spread around the ribs (serratus finish),
 *   bottom — body almost horizontal with the chest about a fist off the mat,
 *            elbows travelling back at ~40° from the torso (arrow, not T),
 *            hands beside the lower chest, wrists close to under the elbows
 *            (forearms near vertical), shoulder blades drawn together.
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

const mat = new ExerciseMat({ position: [0, 0, 0.35] })
const SURF = mat.topY

const FOOT_X = 0.1 // feet hip-width apart
const HAND_X = 0.32 // hand centres ~64 cm apart: wider than the shoulders, so the wrists sit near under the elbows at the bottom
const TOE_Z = -0.5 // toe tips on the mat
const LIFT = 72 // heel lift: foot ~72° to the mat; the ankle closes as the body lowers
const KNEE = 3 // straight legs, unlocked
const LEG = Math.sqrt(THIGH * THIGH + SHANK * SHANK + 2 * THIGH * SHANK * Math.cos((KNEE * Math.PI) / 180))
const ELBOW_POLE: V3 = [0.62, -0.5, -1] // elbows out ~40° from the torso, back toward the feet, and up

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

// ── top: arms straight (elbows ~7°), the wrists HAND_BEHIND toward the feet from the shoulder joints (hands under
//    the front of the shoulders at the top, beside the lower chest at the bottom).
const HAND_BEHIND = 0.13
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
// ── bottom: chest about a fist (~8.5 cm) above the mat
const BETA_BOTTOM = solve1d((b) => landmark(solvePose(board(b, PROT_BOTTOM)), 'chest')[1] - (SURF + 0.085), -4, 10)

export const pushUp = defineClip({
  id: 'push-up',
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
