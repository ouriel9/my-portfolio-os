/**
 * Face pull (rope, single tower, pulley just above head height).
 *
 * Standing tall facing the tower, feet hip-width, knees soft. Overhand grip
 * on the rope (palms down, knuckles up, thumbs pointing in toward the
 * carabiner). Start: arms long toward the pulley, shoulder blades reaching
 * forward. Pull: the hands first travel straight back along the cable line
 * toward the face, then spread apart and rotate up and back (external
 * rotation) so they finish beside the temples, ABOVE the elbows, elbows high
 * and wide at shoulder height, shoulder blades squeezed — the "double biceps"
 * finish, with the rope's midpoint just in front of the forehead.
 *
 * The hands drive the attachment: the rope ends follow the hand path, the
 * arms reach them with IK and an outward (elbows-wide) pole.
 *
 * Rope contacts use the PALM landmark: in a face pull the strands run along
 * the line of pull, i.e. along the forearms, and a real rope bends at the
 * fist (it crosses the palm and leaves between thumb and index). The rope
 * model draws a straight strand through the fist, so the grip-axis check
 * would force the thumb down the forearm; the hand keeps an anatomical
 * overhand grip instead and the contact is checked on the palm (≤ 3.5 cm).
 */
import { CableTower } from '../props'
import { type GripArmSpec, type PoseSpec, type Side, solvePose } from '../rig/pose'
import { clamp01, smoothstep } from '../rig/math'
import { type V3, add, addScaled, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

// Tower in front of the figure, pulley facing it (yaw 180), set just above head height.
const tower = new CableTower({ position: [0, 0, 1.5], yaw: 180, pulleyHeight: 1.8, attachment: 'rope', restCable: 0.55 })

const timing = rep({
  first: 'concentric',
  concentric: 1.15,
  bottomPause: 0.7,
  eccentric: 2.2,
  topPause: 0.35,
  labels: { concentric: 'pull', bottom: 'squeeze', eccentric: 'forward', top: 'stretch' },
})

/** Torso stays tall; only the shoulder blades travel (reach → squeeze, no shrug). */
function body(p: number): PoseSpec {
  const sc = { elevation: mix(0.05, -0.2, p), protraction: mix(0.55, -0.85, smoothstep(clamp01((p - 0.1) / 0.9))) }
  return {
    root: { pos: [0, 0.928, -0.02], pitch: -3 },
    spine: { flex: mix(1, -2, p) },
    neck: { flex: 2 },
    scapula: { l: sc, r: sc },
    legs: {
      l: { plant: [0.12, 0, 0.03], toe: [0.14, 0, 1] },
      r: { plant: [-0.12, 0, 0.03], toe: [-0.14, 0, 1] },
    },
  }
}

const head1 = solvePose(body(1)).frames.head

/** Hand path (left hand; mirror x for the right). */
const START: V3 = [0.15, 1.58, 0.6]
// finish: beside the temple, in front of the ear, rope pulled apart
const END: V3 = addScaled(add(head1.o, [0.29, 0.11, 0]), head1.z, 0.085)

function handL(p: number): V3 {
  const back = smoothstep(clamp01(p / 0.85)) // straight back along the cable line first …
  const spread = smoothstep(clamp01((p - 0.45) / 0.55)) // … then apart, up and back
  return [mix(START[0], END[0], spread), mix(START[1], END[1], 0.35 * back + 0.65 * spread), mix(START[2], END[2], back)]
}

/** Overhand grip: thumbs in (toward the carabiner side), elbows out. */
function grip(at: V3, side: Side, p: number): GripArmSpec {
  const sx = side === 'l' ? 1 : -1
  return {
    grip: at,
    thumb: [-sx, 0, 0.45],
    pole: [1, mix(-0.5, -0.45, p), mix(0.05, -0.3, p)],
    poleSpace: 'body',
    wristFlex: mix(2, -8, p),
  }
}

export const facePull = defineClip({
  id: 'face-pull',
  title: 'Face pull',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 48, elevationDeg: 14, fit: 'figure', zoom: 0.95 },
  phases: timing.phases,
  muscles: { primary: ['rear-delts', 'upper-back'], secondary: ['traps', 'side-delts'] },
  props: { tower },
  contacts: [
    { landmark: 'lPalm', prop: 'tower', anchor: 'gripL', tolerance: 0.035 },
    { landmark: 'rPalm', prop: 'tower', anchor: 'gripR', tolerance: 0.035 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = arms long toward the pulley, 1 = hands beside the temples
    const L = handL(p)
    const R: V3 = [-L[0], L[1], L[2]]
    return {
      pose: { ...body(p), arms: { l: grip(L, 'l', p), r: grip(R, 'r', p) } },
      props: { tower: { left: L, right: R } },
      effort: timing.effort(t),
    }
  },
})
