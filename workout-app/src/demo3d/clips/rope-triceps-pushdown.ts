/**
 * REFERENCE CLIP — Rope triceps pushdown (high pulley).
 *
 * Template for standing cable work where the ARMS drive the attachment:
 *   1. pose the arms with FK relative to the thorax (upper arms pinned to the
 *      sides, only the elbow moves) → read where the fists end up,
 *   2. hand those fist positions to the rope as its state (the cable + the
 *      carabiner are solved physically from them),
 *   3. re-pose the arms with exact grips on the rope anchors (thumbs along
 *      the strands), elbows aimed where the FK pass put them.
 * The rope ends spread apart at the bottom (external rotation + pronation).
 */
import { CableTower } from '../props'
import { type ArmSpec, type PoseSpec, type Side, solvePose } from '../rig/pose'
import { HIP_HEIGHT } from '../rig/proportions'
import { type V3, add, hold, mix, scale } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const tower = new CableTower({ position: [0, 0, 0.64], yaw: 180, pulleyHeight: 1.95, attachment: 'rope', restCable: 0.75 })

const timing = rep({
  first: 'concentric',
  concentric: 1.05,
  bottomPause: 0.45,
  eccentric: 1.9,
  topPause: 0.3,
  labels: { concentric: 'down', eccentric: 'up', bottom: 'squeeze' },
})

const STANCE = 0.13
const PUSH_FLEX = Number(process.env.PF ?? 15)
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
 * moves (~100° → ~5°). Top: forearms angled in so the fists are ~15 cm apart
 * on the rope. Bottom: hands in front of the thighs, rope spread ~40 cm.
 */
function fkArm(p: number): ArmSpec {
  return {
    fk: { flex: mix(PUSH_FLEX, PUSH_FLEX - 2, p), abduct: mix(4, 5, p), rotate: mix(24, -8, p * p), elbow: mix(100, 5, p) },
    pronation: mix(-5, 38, p * p),
  }
}

export const ropeTricepsPushdown = defineClip({
  id: 'rope-triceps-pushdown',
  title: 'Rope triceps pushdown',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 122, elevationDeg: 10, fit: 'figure', zoom: 0.92 },
  phases: timing.phases,
  muscles: { primary: ['triceps'], secondary: ['forearms'] },
  props: { tower },
  contacts: [
    { landmark: 'lGrip', prop: 'tower', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'tower', anchor: 'gripR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = hands at the chest, 1 = arms extended
    const base = body(p)
    // pass 1: FK arms → fist positions + where the elbows are
    const fk = solvePose({ ...base, arms: { l: fkArm(p), r: fkArm(p) } })
    const rope = { left: fk.joints.lGrip, right: fk.joints.rGrip }
    const a = tower.anchors(rope)
    // pass 2: exact grips on the rope, elbows kept where FK put them (pointing back)
    const back = scale(fk.frames.thorax.z, -0.25)
    const arm = (side: Side) =>
      hold(side === 'l' ? a.gripL : a.gripR, side, {
        poleTarget: add(side === 'l' ? fk.joints.lElbow : fk.joints.rElbow, back),
        wristFlex: mix(0, -8, p),
      })
    return {
      pose: { ...base, arms: { l: arm('l'), r: arm('r') } },
      props: { tower: rope },
      effort: timing.effort(t),
    }
  },
})
