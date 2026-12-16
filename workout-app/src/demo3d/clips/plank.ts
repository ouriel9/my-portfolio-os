/**
 * Forearm plank — an isometric hold on a gym mat, shown as a slow breathing loop.
 *
 * Elbows directly under the shoulders (upper arms vertical, elbows ~90°),
 * forearms flat and parallel, palms down; legs straight on the toes, feet hip
 * width. One straight line from head to heels (no sag, no pike), shoulders a
 * little higher than the ankles, head in line with the spine, eyes between the
 * hands. The pelvis is tucked ~7° (posterior tilt: tailbone down, glutes
 * squeezed) and the lower back flat — the lumbar curve flattens by the same
 * amount, so the chest stays on the head-to-heels line. Nothing moves except a calm breath: the ribcage rises ≤ 1 cm and the
 * shoulder blades push the floor away a touch more on the exhale.
 */
import { ExerciseMat } from '../props/exercise-mat'
import { type PoseSpec, solvePose } from '../rig/pose'
import { SHANK, THIGH, UPPER_ARM } from '../rig/proportions'
import { type V3, add, addScaled, mix, scale, solve1d } from './helpers'
import { boardAxes, flatHands, onToes } from './b4-floor'
import { pingPong } from './timing'
import { defineClip } from './types'

// 2 m mat, placed so both the toe tips (z ≈ −0.52) and the fingertips (z ≈ 1.30) rest on it with ~6 cm to spare
const mat = new ExerciseMat({ position: [0, 0, 0.36], length: 2.0 })
const SURF = mat.topY

const FOOT_X = 0.1 // feet hip-width apart
const TOE_Z = -0.52
const LIFT = 70 // foot ~70° to the mat (on the toes)
const KNEE = 2
const LEG = Math.sqrt(THIGH * THIGH + SHANK * SHANK + 2 * THIGH * SHANK * Math.cos((KNEE * Math.PI) / 180))
const ELBOW_H = 0.044 // elbow joint centre above the mat (resting on the back of the forearm)
const WRIST_H = 0.03 // wrist centre above the mat (forearm flat, palm side down)
const FINGERS: V3 = [0, -Math.sin((4 * Math.PI) / 180), Math.cos((4 * Math.PI) / 180)] // fingertips on the mat
const PROT = 0.35 // shoulder blades pushed apart: "push the floor away"
const TUCK = 7 // posterior pelvic tilt, degrees (spec 5–10°): the main abs cue

function board(beta: number, breath: number): PoseSpec {
  const l = onToes(FOOT_X, SURF, TOE_Z, LIFT)
  const r = onToes(-FOOT_X, SURF, TOE_Z, LIFT)
  const board = boardAxes(beta)
  // posterior tilt: the top of the pelvis turns toward the ceiling (the tailbone tucks toward the floor)
  const k = (TUCK * Math.PI) / 180
  const up = add(scale(board.up, Math.cos(k)), scale(board.forward, -Math.sin(k)))
  const forward = add(scale(board.forward, Math.cos(k)), scale(board.up, Math.sin(k)))
  const ankleMid = scale(add(l.ankle, r.ankle), 0.5)
  const hip = addScaled(ankleMid, board.up, Math.sqrt(LEG * LEG - 0.01 * 0.01)) // the legs stay on the line
  // the shoulder blades glide forward as the ribcage lifts, so the shoulders (and elbows) stay put
  const sc = { elevation: -0.15, protraction: PROT + 0.09 * breath }
  return {
    root: { pos: hip, up, forward },
    // ribs down; the lumbar spine flattens by the tuck so the chest stays on the line; a hair of lift on the inhale
    spine: { flex: 1.5, lumbar: { flex: TUCK - 0.3 * breath }, thorax: { flex: -0.8 * breath } },
    neck: { flex: -4 + 0.6 * breath },
    scapula: { l: sc, r: sc },
    legs: { l: l.leg, r: r.leg },
  }
}

// body angle that puts the shoulders exactly one upper arm above the elbows (upper arms vertical)
const shoulders = (beta: number) => {
  const s = solvePose(board(beta, 0))
  return scale(add(s.joints.lShoulder, s.joints.rShoulder), 0.5)
}
const BETA = solve1d((b) => shoulders(b)[1] - (SURF + ELBOW_H + UPPER_ARM), 0, 20)
const SH = solvePose(board(BETA, 0)).joints
const ELBOWS = {
  l: [SH.lShoulder[0], SURF + ELBOW_H, SH.lShoulder[2]] as V3,
  r: [SH.rShoulder[0], SURF + ELBOW_H, SH.rShoulder[2]] as V3,
}
const FA = 0.26 // forearm length (elbow → wrist)
const slope = Math.asin((ELBOW_H - WRIST_H) / FA)
const WRISTS = {
  l: add(ELBOWS.l, [0, -(ELBOW_H - WRIST_H), FA * Math.cos(slope)]),
  r: add(ELBOWS.r, [0, -(ELBOW_H - WRIST_H), FA * Math.cos(slope)]),
}

const DURATION = 4.2 // one calm breath

export const plank = defineClip({
  id: 'plank',
  expect: [
    { joint: 'elbowFlex', at: 'all', min: 85, max: 95, source: ['cues'], note: 'forearms on the floor, elbows bent about 90°' },
    { joint: 'upperArmIncline', at: 'all', min: 0, max: 10, source: ['cues'], note: 'elbows under the shoulders' },
    { joint: 'trunkThigh', at: 'all', min: -5, max: 10, source: ['cues'], note: 'a straight line from head to heels, hips neither sagging nor piked' },
    { joint: 'kneeFlex', at: 'all', min: 0, max: 10, source: ['cues'], note: 'legs straight' },
  ],
  title: 'Forearm plank',
  durationSec: DURATION,
  camera: { azimuthDeg: 72, elevationDeg: 14, zoom: 1.08 },
  phases: [{ at: 0, key: 'hold', kind: 'pause' }],
  muscles: { primary: ['abs'], secondary: ['obliques', 'glutes', 'front-delts', 'quads'] },
  props: { mat },
  contacts: [
    { landmark: 'lElbowBack', prop: 'mat', anchor: 'top', mode: 'surface', tolerance: 0.012 },
    { landmark: 'rElbowBack', prop: 'mat', anchor: 'top', mode: 'surface', tolerance: 0.012 },
    { landmark: 'lPalm', prop: 'mat', anchor: 'top', mode: 'surface', tolerance: 0.015 },
    { landmark: 'rPalm', prop: 'mat', anchor: 'top', mode: 'surface', tolerance: 0.015 },
    { landmark: 'lToe', prop: 'mat', anchor: 'top', mode: 'surface', tolerance: 0.008 },
    { landmark: 'rToe', prop: 'mat', anchor: 'top', mode: 'surface', tolerance: 0.008 },
  ],
  frame(t) {
    // inhale over ~45 % of the breath, exhale over the rest
    const u = t < 0.45 ? 0.5 - 0.5 * Math.cos((Math.PI * t) / 0.45) : 0.5 + 0.5 * Math.cos((Math.PI * (t - 0.45)) / 0.55)
    const base = board(BETA, u)
    return {
      pose: { ...base, arms: flatHands(base, WRISTS, { targets: ELBOWS }, FINGERS) },
      effort: mix(0.72, 0.78, pingPong(t)),
    }
  },
})

/** Exposed for tests / tuning. */
export const plankSetup = { BETA, ELBOWS, WRISTS }
