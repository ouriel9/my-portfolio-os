/**
 * Bilateral cable lateral raise (crossover, both pulleys LOW, cables crossed).
 *
 * The figure stands centred between the two low pulleys. The RIGHT hand holds
 * the LEFT tower's D-handle and the LEFT hand holds the RIGHT tower's, so the
 * two cables form an X in front of the hips and always run across the FRONT
 * of the body. That cross-routing is what keeps tension at the bottom: the
 * cable pulls each hand back across the midline instead of out to the side.
 *
 * The arms drive the handles (FK relative to the thorax): shoulder abduction
 * from slight adduction (hands crossed in front of the hips, the right wrist
 * in front of the left) to ~85° in the scapular plane (~25° forward of the
 * frontal plane), elbows fixed at ~18°, no shrug, torso still.
 */
import { OccludingCableCrossover } from '../props/occluding-crossover'
import { type ArmSpec, type PoseSpec, type Side, solvePose, thumbDir } from '../rig/pose'
import { type V3, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const crossover = new OccludingCableCrossover({ position: [0, 0, -0.02], halfSpan: 1.55, pulleyHeight: 0.14, attachment: 'd-handle', restCable: 1.45 })

const timing = rep({
  first: 'concentric',
  concentric: 1.2,
  bottomPause: 0.35,
  eccentric: 2.4,
  topPause: 0.3,
  labels: { concentric: 'up', eccentric: 'down', bottom: 'hold', top: 'stretch' },
})

const BODY: PoseSpec = {
  root: { pos: [0, 0.932, 0], pitch: 5 },
  spine: { flex: 1 },
  neck: { flex: 2 },
  scapula: { l: { elevation: -0.15, protraction: 0.05 }, r: { elevation: -0.15, protraction: 0.05 } },
  legs: {
    l: { plant: [0.12, 0, 0.02], toe: [0.14, 0, 1] },
    r: { plant: [-0.12, 0, 0.02], toe: [-0.14, 0, 1] },
  },
}

/**
 * FK arm. Start: slight adduction across the body with ~22° flexion (hands in
 * front of the hips, just across the midline). Top: ~85° abduction in the
 * scapular plane. `stagger` puts the hands front/back so the wrists cross
 * cleanly (the right arm passes in front).
 */
function arm(p: number, side: Side): ArmSpec {
  const stagger = side === 'r' ? 1 : -1
  return {
    fk: {
      flex: mix(22 + 3.5 * stagger, 24, p),
      abduct: mix(-21, 88, p),
      rotate: mix(8, 10, p),
      elbow: 18,
    },
    // palms face the body at the bottom and turn to face the FLOOR at the top (thumbs level,
    // pointing forward-in): with less pronation the rig's scapular-plane abduction ends thumbs-up
    pronation: mix(40, 80, p),
    wristFlex: 0,
    hand: 'grip',
  }
}

export const cableLateralRaiseBilateral = defineClip({
  id: 'cable-lateral-raise-bilateral',
  expect: [
    { joint: 'upperArmIncline', at: 'end', min: 80, max: 95, source: ['cues'], note: 'stop when the upper arms reach shoulder height' },
    { joint: 'shoulderHoriz', at: 'end', min: 60, max: 65, source: ['cues'], note: 'arms about 25–30° forward of the body line (scapular plane)' },
    { joint: 'elbowFlex', at: 'all', min: 15, max: 20, source: ['cues'], note: 'a fixed slight elbow bend, about 15–20°' },
    { joint: 'trunkIncline', at: 'all', min: 0, max: 10, source: ['cues'], note: 'upright or leaning forward up to about 10°' },
  ],
  title: 'Bilateral cable lateral raise',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 28, elevationDeg: 12, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['side-delts'], secondary: ['front-delts', 'traps'] },
  props: { cross: crossover },
  contacts: [
    // crossed cables: right hand ↔ LEFT tower handle, left hand ↔ RIGHT tower handle
    { landmark: 'rGrip', prop: 'cross', anchor: 'gripL' },
    { landmark: 'lGrip', prop: 'cross', anchor: 'gripR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = hands crossed in front of the hips, 1 = arms at shoulder height
    const pose: PoseSpec = { ...BODY, arms: { l: arm(p, 'l'), r: arm(p, 'r') } }
    const s = solvePose(pose)
    const state = {
      left: { grip: s.joints.rGrip, axis: thumbDir(s.frames.rHand, 'r') as V3 },
      right: { grip: s.joints.lGrip, axis: thumbDir(s.frames.lHand, 'l') as V3 },
    }
    return { pose, props: { cross: state }, effort: timing.effort(t) }
  },
})
