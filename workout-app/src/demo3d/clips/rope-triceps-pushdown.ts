/**
 * REFERENCE CLIP — Rope triceps pushdown (pulley on the top hole).
 *
 * The pulley sits on the tower's highest hole (2.09 m: `setupCard.pulley`
 * 'top', spec §2), so the cable hangs almost straight down to the hands.
 *
 * Template for standing cable work where the ARMS drive the attachment:
 *   1. pose the arms with FK relative to the thorax (upper arms pinned to the
 *      sides, only the elbow moves) → read where the fists end up,
 *   2. hand those fist positions to the rope as its state (the cable + the
 *      carabiner are solved physically from them),
 *   3. re-pose the arms with exact grips on the rope anchors, elbows aimed
 *      where the FK pass put them. The THUMB comes from the FK hand, not from
 *      the strand: a real rope bends at the fist (it enters at the index
 *      finger and crosses the palm), while the rope model draws a straight
 *      strand. Forcing the thumb along the strand twists the wrist ~45° as
 *      soon as the hands are where they belong (in front of the thighs).
 *      `BentRopeTower` draws the rope tails + end knobs leaving the fists on
 *      the little-finger side (`exitL/R` = −thumb).
 * Upper arms hang vertically (flexion relative to the leaning trunk ≈ the
 * lean), so the hands finish in front of the thighs and the cable stays in
 * front of the body. The rope ends spread a little at the bottom (external
 * rotation + pronation).
 */
import { BentRopeTower } from '../props/bent-rope-tower'
import { type ArmSpec, type PoseSpec, type Side, solvePose, thumbDir } from '../rig/pose'
import { HIP_HEIGHT } from '../rig/proportions'
import { type V3, add, mid, mix, scale, sub } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

/** The tower's top adjustment hole (holes at 0.25 + 0.08·i m, i = 0…23; see props/cable.ts). */
const TOP_HOLE = 0.25 + 23 * 0.08
// restCable grows with the pulley so the stack lifts as much as it did from the old 1.95 m hole
const tower = new BentRopeTower({ position: [0, 0, 0.8], yaw: 180, pulleyHeight: TOP_HOLE, restCable: 0.75 + (TOP_HOLE - 1.95) })

const timing = rep({
  first: 'concentric',
  concentric: 1.05,
  bottomPause: 0.45,
  eccentric: 1.9,
  topPause: 0.3,
  labels: { concentric: 'down', eccentric: 'up', bottom: 'squeeze' },
})

const STANCE = 0.13
const LEGS = {
  l: { plant: [STANCE, 0, 0.0] as V3, toe: [0.16, 0, 1] as V3 },
  r: { plant: [-STANCE, 0, 0.0] as V3, toe: [-0.16, 0, 1] as V3 },
}

/** Body: slight hip hinge, braced neutral spine, eyes on the rope. */
function body(p: number): PoseSpec {
  return {
    root: { pos: [0, HIP_HEIGHT - 0.017, -0.04], pitch: 10 },
    spine: { flex: 3 + p * 2 },
    neck: { flex: 8 },
    scapula: { l: { elevation: -0.3, protraction: -0.15 }, r: { elevation: -0.3, protraction: -0.15 } },
    legs: LEGS,
  }
}

/**
 * FK arms. The upper arm hangs VERTICALLY in the world (flexion relative to the
 * leaning trunk ≈ the lean), elbows at the sides of the ribs; only the elbow
 * moves (~100° → locked). Top: forearms angled in so the fists are ~17 cm
 * apart on the rope. Bottom: hands in front of the thighs, rope spread ~30 cm.
 */
function fkArm(p: number): ArmSpec {
  return {
    fk: { flex: mix(15, 18, p), abduct: mix(1.5, -2, p), rotate: mix(15, -8, p * p), elbow: mix(100, 1, p) },
    pronation: mix(-5, 38, p * p),
  }
}

export const ropeTricepsPushdown = defineClip({
  id: 'rope-triceps-pushdown',
  expect: [
    { joint: 'elbowFlex', at: 'start', min: 90, max: 105, source: ['cues', 'maeo2023'], note: 'start with the forearms just above parallel: elbows a bit tighter than 90°' },
    { joint: 'elbowFlex', at: 'end', min: 0, max: 5, source: ['cues', 'maeo2023'], note: 'arms straight at the bottom' },
    { joint: 'upperArmIncline', at: 'all', min: 0, max: 10, source: ['cues'], note: 'upper arms stay pinned at the sides' },
    { joint: 'trunkIncline', at: 'all', min: 10, max: 15, source: ['cues'], note: 'hips hinged about 10–15° forward' },
  ],
  title: 'Rope triceps pushdown',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 122, elevationDeg: 10, fit: 'figure', zoom: 0.92 },
  phases: timing.phases,
  muscles: { primary: ['triceps'], secondary: [] },
  props: { tower },
  contacts: [
    // palm landmark: the fist sits on the rope end, but the strand leaves it at an
    // angle (the rope bends at the fist), so the grip-axis check does not apply
    { landmark: 'lPalm', prop: 'tower', anchor: 'gripL', tolerance: 0.035 },
    { landmark: 'rPalm', prop: 'tower', anchor: 'gripR', tolerance: 0.035 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = hands at the chest, 1 = arms extended
    const base = body(p)
    // pass 1: FK arms → fist positions + where the elbows are
    const fk = solvePose({ ...base, arms: { l: fkArm(p), r: fkArm(p) } })
    const thumbL = thumbDir(fk.frames.lHand, 'l')
    const thumbR = thumbDir(fk.frames.rHand, 'r')
    // rope ends on the fists; tails + knobs leave on the little-finger side (−thumb)
    const rope = { left: fk.joints.lGrip, right: fk.joints.rGrip, exitL: scale(thumbL, -1), exitR: scale(thumbR, -1) }
    const a = tower.anchors(rope)
    // pass 2: exact grips on the rope ends; thumbs from the FK hands (the rope bends
    // at the fist), elbows kept exactly where FK put them (pole pushed out along the bend)
    const arm = (side: Side): ArmSpec => {
      const J = fk.joints
      const [sh, el, gr] = side === 'l' ? [J.lShoulder, J.lElbow, J.lGrip] : [J.rShoulder, J.rElbow, J.rGrip]
      return {
        grip: (side === 'l' ? a.gripL : a.gripR).p,
        thumb: side === 'l' ? thumbL : thumbR,
        // (+ a little "behind" so the pole never collapses onto the arm at lockout)
        poleTarget: add(add(el, scale(sub(el, mid(sh, gr)), 1.5)), scale(fk.frames.thorax.z, -0.08)),
        wristFlex: 0, // wrists neutral, in line with the forearms (bending them back is a listed mistake)
      }
    }
    return {
      pose: { ...base, arms: { l: arm('l'), r: arm('r') } },
      props: { tower: rope },
      effort: timing.effort(t),
    }
  },
})
