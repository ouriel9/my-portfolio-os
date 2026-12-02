/**
 * Overhead cable triceps extension (rope, back to the stack).
 *
 * Standing with the back to a cable tower (pulley a few notches below the
 * top), staggered stance, torso hinged ~33° forward with a braced neutral
 * spine. The upper arms sit beside the ears, elbows pointing forward and
 * shoulder-width apart, and stay FIXED: only the elbows move.
 *
 * Same "arms drive the attachment" pattern as the pushdown reference:
 *   1. FK arms relative to the thorax → fist positions,
 *   2. fists → rope state (carabiner solved physically, cable runs over the head),
 *   3. exact grips on the rope ends, elbows aimed where the FK pass put them.
 * Stretch: elbows ~140°, hands behind the head at the base of the skull.
 * Lockout: elbows ~6°, hands forward and above the head, rope ends spread.
 */
import { CableTower } from '../props'
import { type ArmSpec, type GripArmSpec, type PoseSpec, type Side, solvePose } from '../rig/pose'
import { type V3, add, cross, dot, hold, mix, normalize, rotateAxis, scale, DEG } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

// Tower BEHIND the figure: local +Z (the pulley side) faces the figure's back.
const tower = new CableTower({ position: [0, 0, -1.02], yaw: 0, pulleyHeight: 1.8, attachment: 'rope', restCable: 0.78 })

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
  l: { plant: [0.12, 0, 0.31] as V3, toe: [0.12, 0, 1] as V3 },
  r: { plant: [-0.13, 0, -0.34] as V3, toe: [-0.16, 0, 1] as V3, heelLift: 16 },
}

/** Body: ~33° hip hinge, braced neutral spine, head in line with the trunk. */
const BODY: PoseSpec = {
  root: { pos: [0, 0.885, -0.015], pitch: 31 },
  spine: { flex: 2 },
  neck: { flex: -6 },
  scapula: { l: { elevation: 0.3, protraction: 0.05 }, r: { elevation: 0.3, protraction: 0.05 } },
  legs: LEGS,
}

/** FK arm: upper arm pinned beside the ear (≈163° flexion vs the trunk), only the elbow moves. */
function fkArm(p: number): ArmSpec {
  return {
    fk: { flex: 163, abduct: 4, rotate: mix(-12, -4, p), elbow: mix(140, 6, p) },
    pronation: mix(8, -10, p),
  }
}

/**
 * Grip on a rope end. The thumb lies along the strand toward the carabiner;
 * it is tilted (≤ 18°) toward the trunk's "up" so the strand crosses the palm
 * instead of running down the forearm (the rope bends at the fist in reality).
 */
function ropeGrip(a: { p: V3; axis?: V3 }, side: Side, fore: V3, poleTarget: V3, p: number): GripArmSpec {
  const g = hold(a, side, { poleTarget, wristFlex: mix(-6, 4, p) })
  const s = normalize(a.axis!)
  // rotate the thumb away from the forearm line, about the axis ⟂ to both
  const ax = normalize(cross(fore, s))
  const along = dot(fore, s)
  const tilt = along > 0 ? 18 : -18 // turn the thumb away from (anti)parallel with the forearm
  return { ...g, thumb: normalize(rotateAxis(s, ax, tilt * DEG)) }
}

export const overheadCableTricepsExtension = defineClip({
  id: 'overhead-cable-triceps-extension',
  title: 'Overhead cable triceps extension',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 72, elevationDeg: 10, fit: 'figure', zoom: 0.95 },
  phases: timing.phases,
  muscles: { primary: ['triceps'], secondary: [] },
  props: { tower },
  contacts: [
    { landmark: 'lGrip', prop: 'tower', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'tower', anchor: 'gripR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = stretch (hands behind the head), 1 = arms extended
    // pass 1: FK arms → fists + elbows
    const fk = solvePose({ ...BODY, arms: { l: fkArm(p), r: fkArm(p) } })
    const rope = { left: fk.joints.lGrip, right: fk.joints.rGrip }
    const a = tower.anchors(rope)
    // pass 2: exact grips on the rope; the olecranon keeps pointing forward (thorax +z)
    const fwd = scale(fk.frames.thorax.z, 0.25)
    const arm = (side: Side) => {
      const el = side === 'l' ? fk.joints.lElbow : fk.joints.rElbow
      const wr = side === 'l' ? fk.joints.lWrist : fk.joints.rWrist
      const fore = normalize([wr[0] - el[0], wr[1] - el[1], wr[2] - el[2]])
      return ropeGrip(side === 'l' ? a.gripL : a.gripR, side, fore, add(el, fwd), p)
    }
    return {
      pose: { ...BODY, arms: { l: arm('l'), r: arm('r') } },
      props: { tower: rope },
      effort: timing.effort(t),
    }
  },
})
