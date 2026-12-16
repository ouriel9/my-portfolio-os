/**
 * Overhead cable triceps extension (rope, back to the stack).
 *
 * Standing with the back to a cable tower, pulley at chest height (1.25 m for
 * this 1.78 m figure, D65), staggered stance, torso hinged ~30° forward with
 * a braced neutral spine. From chest height the cable leaves the hands back
 * and DOWN at the deep stretch, across the forearms, so it still resists the
 * elbow there; from head height it ran along the forearms and the stretch
 * was unloaded. The cable is shortest at the stretch and lengthens all the
 * way to lockout. The upper arms sit beside the ears, elbows pointing forward and
 * about shoulder-width apart, and stay FIXED: only the elbows move.
 *
 * The arms drive the attachment: the arms are posed with FK relative to the
 * thorax (upper arm pinned, elbow 140° → 6°), the fists feed the rope state
 * and the cable runs from the fists, over the head, back to the pulley.
 *
 * Rope contacts use the PALM landmark: the rope model draws each strand as a
 * straight line through the fist, but here the strands run back over the head
 * (along the forearm line), so a real rope bends at the fist (it crosses the
 * palm and leaves at the thumb side). The grip-axis check would demand a
 * thumb pointing down the forearm, so the hand keeps the anatomical neutral
 * grip and the contact is checked on the palm (≤ 3.5 cm = fist on the rope).
 * The `BentRopeTower` re-aims each rope tail + end knob along the fist's grip
 * axis, out of the little-finger side (`exitL/R` = −thumb), instead of
 * running straight on along the strand through the knuckles.
 */
import { BentRopeTower } from '../props/bent-rope-tower'
import { type ArmSpec, type PoseSpec, solvePose, thumbDir } from '../rig/pose'
import { type V3, mix, scale } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

// Tower BEHIND the figure: local +Z (the pulley side) faces the figure's back. Pulley at chest height;
// the rest length leaves the stack ~3 cm up at the deep stretch (the shortest cable of the rep).
const tower = new BentRopeTower({ position: [0, 0, -0.92], yaw: 0, pulleyHeight: 1.25, restCable: 0.72 })

const timing = rep({
  first: 'concentric',
  concentric: 1.1,
  bottomPause: 0.4,
  eccentric: 2.2,
  topPause: 0.45,
  labels: { concentric: 'extend', bottom: 'squeeze', eccentric: 'back', top: 'stretch' },
})

/** Staggered stance: left foot ~65 cm ahead of the right, rear heel up. */
const LEGS = {
  l: { plant: [0.12, 0, 0.36] as V3, toe: [0.12, 0, 1] as V3 },
  r: { plant: [-0.13, 0, -0.32] as V3, toe: [-0.16, 0, 1] as V3, heelLift: 9 },
}

const LEAN = 30
/** Body: hip hinge, braced neutral spine, head in line with the trunk. */
const BODY: PoseSpec = {
  root: { pos: [0, 0.874, 0.08], pitch: LEAN },
  spine: { flex: 2 },
  neck: { flex: 4 },
  scapula: { l: { elevation: 0.3, protraction: 0.05 }, r: { elevation: 0.3, protraction: 0.05 } },
  legs: LEGS,
}

/** FK arm: upper arm pinned beside the ear, only the elbow moves. Neutral grip. */
function arm(p: number): ArmSpec {
  return {
    fk: { flex: 168, abduct: 5, rotate: mix(14, 4, p), elbow: mix(140, 6, p) },
    pronation: mix(0, -6, p),
    wristFlex: mix(-8, 6, p),
    hand: 'grip',
  }
}

export const overheadCableTricepsExtension = defineClip({
  id: 'overhead-cable-triceps-extension',
  expect: [
    { joint: 'trunkIncline', at: 'all', min: 25, max: 35, source: ['cues'], note: 'torso leaning about 30° forward, fixed' },
    { joint: 'shoulderElev', at: 'all', min: 150, max: 180, source: ['cues', 'maeo2023'], note: 'upper arms overhead beside the head (Maeo: shoulder about 180°)' },
    { joint: 'elbowFlex', at: 'start', min: 90, max: 150, source: ['maeo2023', 'aaos1965'], note: 'stretch: at least the 90–0° studied range, within the 150° elbow limit' },
    { joint: 'elbowFlex', at: 'end', min: 0, max: 5, source: ['cues', 'maeo2023'], note: 'arms straight at lockout' },
  ],
  title: 'Overhead cable triceps extension',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 72, elevationDeg: 10, fit: 'figure', zoom: 0.95 },
  phases: timing.phases,
  muscles: { primary: ['triceps'], secondary: [] },
  props: { tower },
  contacts: [
    { landmark: 'lPalm', prop: 'tower', anchor: 'gripL', tolerance: 0.035 },
    { landmark: 'rPalm', prop: 'tower', anchor: 'gripR', tolerance: 0.035 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = stretch (hands behind the head), 1 = arms extended
    const pose: PoseSpec = { ...BODY, arms: { l: arm(p), r: arm(p) } }
    const s = solvePose(pose)
    return {
      pose,
      props: {
        tower: {
          left: s.joints.lGrip,
          right: s.joints.rGrip,
          exitL: scale(thumbDir(s.frames.lHand, 'l'), -1),
          exitR: scale(thumbDir(s.frames.rHand, 'r'), -1),
        },
      },
      effort: timing.effort(t),
    }
  },
})
