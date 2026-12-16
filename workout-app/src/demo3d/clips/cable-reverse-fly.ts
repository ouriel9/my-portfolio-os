/**
 * Cable reverse fly (crossover, two towers, cables crossed, pulleys a hand's
 * width above shoulder height).
 *
 * Standing centred between the towers, feet hip-width, knees soft, torso
 * tall. The LEFT hand holds the RIGHT tower's D-handle and the RIGHT hand the
 * LEFT tower's, so the cables cross in front of the chest. Both pulleys sit
 * 13 cm above the shoulder-joint centres, i.e. ≈ 8–9 cm above the acromion
 * line (the top of the shoulder, ~4–5 cm above the joint centre; spec §1.4
 * asks for 8–10 cm), so each cable drops a few degrees from its pulley to the
 * hand. The pulley line is a short step (45 cm) in front of the chest so the
 * crossed cables clear the face at the start and still run in front of the
 * body at the T (that is what keeps tension at the end of the sweep).
 *
 * Start: arms straight forward at shoulder height, hands crossed (~17°
 * horizontal adduction, the right wrist just over the left), elbows ~12°.
 * Sweep: each hand travels a horizontal circular arc around its shoulder
 * (fixed radius = fixed elbow angle) at constant shoulder height, out to a T
 * until the upper arms reach the frontal plane (a T, in line with the torso,
 * not behind it; the hands ride ~6 cm in front of it because of the elbow
 * bend). Elbows, wrists, torso and head stay fixed, and so do the shoulder
 * blades: spread forward (protracted) and a little down for the whole set,
 * the T and the hold included (D65), so the rear delts move the arm around a
 * still shoulder blade. Neutral grip (thumbs up), leading with the backs of
 * the hands.
 */
import { OccludingCableCrossover } from '../props/occluding-crossover'
import { type GripArmSpec, type PoseSpec, type Side, solvePose, thumbDir } from '../rig/pose'
import { clamp01, smoothstep } from '../rig/math'
import { type V3, DEG, add, mix, normalize, scale, solve1d } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const timing = rep({
  first: 'concentric',
  concentric: 1.2,
  bottomPause: 0.45,
  eccentric: 2.3,
  topPause: 0.3,
  labels: { concentric: 'out', eccentric: 'in', bottom: 'squeeze', top: 'stretch' },
})

/** Shoulder blades spread forward and a little down for the whole set: no squeeze at the T (D65). */
export const REVERSE_FLY_SCAPULA = { elevation: -0.15, protraction: 0.35 }

function body(): PoseSpec {
  const sc = REVERSE_FLY_SCAPULA
  return {
    root: { pos: [0, 0.928, 0], pitch: 2 },
    spine: { flex: 0 },
    neck: { flex: 3 },
    scapula: { l: sc, r: sc },
    legs: {
      l: { plant: [0.12, 0, 0.02], toe: [0.14, 0, 1] },
      r: { plant: [-0.12, 0, 0.02], toe: [-0.14, 0, 1] },
    },
  }
}

const THETA0 = -26 // start: across the midline (upper arms ~17° past it)
const THETA1 = 81 // finish: the upper arms in the frontal plane (the hands, past the soft elbows, ~6 cm in front of it)

/**
 * Hand direction from the shoulder: horizontal, `theta` from straight ahead
 * toward the side. Near the crossing the right hand rides ~3 cm above the
 * left so the wrists pass over each other instead of through each other.
 */
function dirOf(theta: number, side: Side): V3 {
  const sx = side === 'l' ? 1 : -1
  const a = theta * DEG
  const lift = (side === 'r' ? 1 : -1) * 0.05 * (1 - smoothstep(clamp01((theta - THETA0) / 45)))
  return normalize([sx * Math.sin(a), lift, Math.cos(a)])
}

function armAt(theta: number, side: Side, shoulder: V3, radius: number): GripArmSpec {
  const a = theta * DEG
  return {
    grip: add(shoulder, scale(dirOf(theta, side), radius)),
    thumb: [0, 1, 0],
    // olecranon: out when the arm points forward, back at the T
    pole: [Math.cos(a), -0.1, -Math.sin(a)],
    poleSpace: 'body',
    wristFlex: 0,
  }
}

/** Shoulder → grip radius that keeps the elbows ~12° bent through the arc. */
const R = (() => {
  const base = body()
  const sh = solvePose(base).joints.lShoulder
  return solve1d((r) => solvePose({ ...base, arms: { l: armAt(45, 'l', sh, r) } }).angles.lElbow - 12, 0.5, 0.69)
})()

function arm(p: number, side: Side, shoulder: V3): GripArmSpec {
  return armAt(mix(THETA0, THETA1, p), side, shoulder, R)
}

const S_MID = solvePose(body())
/**
 * Pulley height above the shoulder-joint centres: 13 cm ≈ 8–9 cm above the acromion (which sits
 * ~4–5 cm above the joint centre), "slightly above shoulder height", 8–10 cm above the acromion line
 * (spec §0 / §1.4; contract above-shoulder band: 5–12 cm above the acromion).
 */
export const PULLEY_ABOVE_SHOULDER = 0.13
const crossover = new OccludingCableCrossover({
  position: [0, 0, 0.45],
  halfSpan: 1.55,
  pulleyHeight: S_MID.joints.lShoulder[1] + PULLEY_ABOVE_SHOULDER,
  attachment: 'd-handle',
  restCable: 1.25,
})

export const cableReverseFly = defineClip({
  id: 'cable-reverse-fly',
  expect: [
    { joint: 'elbowFlex', at: 'all', min: 10, max: 15, source: ['cues'], note: 'a slight elbow bend, 10–15°, that never changes' },
    { joint: 'upperArmIncline', at: 'all', min: 75, max: 95, source: ['cues'], note: 'hands stay at shoulder height while the arms sweep' },
    { joint: 'shoulderHoriz', at: 'start', min: -30, max: 0, source: ['cues'], note: 'start: hands crossed in front of the chest' },
    { joint: 'shoulderHoriz', at: 'end', min: 85, max: 90, source: ['cues'], note: 'finish: upper arms out to the sides in line with the torso, not behind it' },
    { joint: 'clavicleProtraction', at: 'all', min: 3, max: 20, source: ['cues', 'scJoint'], note: 'shoulder blades spread forward (protracted) for the whole set, the T included (D65)' },
    { joint: 'clavicleProtraction', at: 'range', min: 0, max: 1, source: ['cues'], note: 'the gap between the shoulder blades does not change during the rep (D65)' },
  ],
  title: 'Cable reverse fly',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 24, elevationDeg: 24, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['rear-delts'], secondary: ['upper-back', 'traps'] },
  props: { cross: crossover },
  contacts: [
    // crossed cables: left hand ↔ RIGHT tower handle, right hand ↔ LEFT tower handle
    { landmark: 'lGrip', prop: 'cross', anchor: 'gripR' },
    { landmark: 'rGrip', prop: 'cross', anchor: 'gripL' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = hands crossed in front, 1 = arms in a T
    const base = body()
    const b = solvePose(base)
    const arms = { l: arm(p, 'l', b.joints.lShoulder), r: arm(p, 'r', b.joints.rShoulder) }
    const s = solvePose({ ...base, arms })
    const state = {
      left: { grip: arms.r.grip, axis: thumbDir(s.frames.rHand, 'r') as V3 },
      right: { grip: arms.l.grip, axis: thumbDir(s.frames.lHand, 'l') as V3 },
    }
    return { pose: { ...base, arms }, props: { cross: state }, effort: timing.effort(t) }
  },
})
