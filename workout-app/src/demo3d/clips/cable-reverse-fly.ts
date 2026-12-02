/**
 * Cable reverse fly (crossover, pulleys at shoulder height, cables crossed).
 *
 * Standing centred between the towers, feet hip-width, knees soft, torso
 * tall. The LEFT hand holds the RIGHT tower's D-handle and the RIGHT hand the
 * LEFT tower's, so the cables cross in front of the chest. The pulley line is
 * a short step in front of the chest so the crossed cables clear it at the T.
 *
 * Start: arms straight forward at shoulder height, hands crossed (~18°
 * horizontal adduction; the left wrist just under the right), elbows ~12°.
 * Sweep: a horizontal arc at constant shoulder height (FK: abduction 90°,
 * the arm rotating about the vertical through the shoulder) out to a T in
 * the frontal plane. Elbow angle, wrists, torso and head stay fixed; the
 * shoulder blades retract slightly near the end. Neutral grip (thumbs up),
 * leading with the backs of the hands.
 */
import { OccludingCableCrossover } from '../props/occluding-crossover'
import { type ArmSpec, type PoseSpec, type Side, solvePose, thumbDir } from '../rig/pose'
import { clamp01, smoothstep } from '../rig/math'
import { type V3, mix } from './helpers'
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

function body(p: number): PoseSpec {
  const sc = { elevation: -0.15, protraction: mix(0.25, -0.35, smoothstep(clamp01((p - 0.4) / 0.6))) }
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

/**
 * FK arm, horizontal: abduct ≈ 90° and `flex` sweeps the arm about the
 * vertical (flex 90 = straight forward, 0 = out to the side, > 90 = across).
 * The crossed hands are staggered vertically (right over left) by ±3 cm
 * (with flex > 90 a smaller abduction raises the hand).
 */
function arm(p: number, side: Side): ArmSpec {
  const over = side === 'r' ? 1 : -1
  return {
    fk: { flex: mix(107, -2, p), abduct: mix(90 - 3.5 * over, 89, p), rotate: 0, elbow: 12 },
    pronation: 0,
    wristFlex: 0,
    hand: 'grip',
  }
}

// pulleys at the height of the hands, ~45 cm in front of the shoulders
const HAND_Y = solvePose({ ...body(0.5), arms: { l: arm(0.5, 'l'), r: arm(0.5, 'r') } }).joints.lGrip[1]
const crossover = new OccludingCableCrossover({ position: [0, 0, 0.45], halfSpan: 1.55, pulleyHeight: HAND_Y, attachment: 'd-handle', restCable: 1.25 })

export const cableReverseFly = defineClip({
  id: 'cable-reverse-fly',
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
    const pose: PoseSpec = { ...body(p), arms: { l: arm(p, 'l'), r: arm(p, 'r') } }
    const s = solvePose(pose)
    const state = {
      left: { grip: s.joints.rGrip, axis: thumbDir(s.frames.rHand, 'r') as V3 },
      right: { grip: s.joints.lGrip, axis: thumbDir(s.frames.lHand, 'l') as V3 },
    }
    return { pose, props: { cross: state }, effort: timing.effort(t) }
  },
})
