/**
 * Face pull (rope, single tower, pulley at forehead / eye height).
 *
 * Pulley at ~1.69 m for this 1.78 m figure (≈ 0.95 × stature): forehead /
 * eye level when standing tall, clearly above the shoulders (spec §2). The
 * start hand path (eye / nose level) then rises only a few degrees to the
 * pulley — the intended line of pull; much higher would turn it into a
 * pull-down, much lower into a row.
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
 * fist (it enters between thumb and index and crosses the palm). The rope
 * model draws a straight strand into the fist, so the grip-axis check would
 * force the thumb down the forearm; the hand keeps an anatomical overhand
 * grip instead and the contact is checked on the palm (≤ 3.5 cm). The
 * `BentRopeTower` re-aims each rope tail + end knob along the fist's grip
 * axis, out of the little-finger side (`exitL/R` = −thumb), instead of
 * letting it continue straight along the strand into the wrist.
 */
import { BentRopeTower } from '../props/bent-rope-tower'
import { type GripArmSpec, type PoseSpec, type Side, solvePose } from '../rig/pose'
import { clamp01, smoothstep } from '../rig/math'
import { type V3, add, addScaled, cross, mix, normalize, scale } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

// Tower in front of the figure, pulley facing it (yaw 180), set at forehead height.
const tower = new BentRopeTower({ position: [0, 0, 1.5], yaw: 180, pulleyHeight: 1.69, restCable: 0.55 })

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
const START: V3 = [0.14, 1.58, 0.646]
// finish: beside the temple, in front of the ear, rope pulled apart
const END: V3 = addScaled(add(head1.o, [0.285, 0.12, 0]), head1.z, 0.1)

function handL(p: number): V3 {
  // straight back along the cable line first, then (last ~20 cm) apart, up and back
  const spread = smoothstep(clamp01((p - 0.55) / 0.45))
  return [mix(START[0], END[0], spread), mix(START[1], END[1], 0.3 * p + 0.7 * spread), mix(START[2], END[2], p)]
}

/** Thumb that gives palm normal `n` with fingers along `f` (left: n = f × t, right: n = t × f). */
function thumbFor(f: V3, n: V3, side: Side): V3 {
  return normalize(side === 'l' ? cross(n, f) : cross(f, n))
}

/**
 * Overhand grip, elbows out. The palm faces down while the arms reach and
 * turns to face forward as the shoulders rotate externally at the finish.
 */
function grip(at: V3, side: Side, p: number, fore: V3 | null): GripArmSpec {
  const sx = side === 'l' ? 1 : -1
  const spread = smoothstep(clamp01((p - 0.5) / 0.5))
  const palm = normalize([0, mix(-1, -0.1, spread), mix(0.15, 1, spread)])
  return {
    grip: at,
    thumb: fore ? thumbFor(fore, palm, side) : [-sx, 0, 0.2],
    pole: [1, mix(-0.5, -0.4, p), mix(0.05, -0.25, p)],
    poleSpace: 'body',
    wristFlex: mix(2, -6, p),
  }
}

export const facePull = defineClip({
  id: 'face-pull',
  expect: [
    { joint: 'elbowFlex', at: 'start', min: 0, max: 15, source: ['cues'], note: 'arms straight toward the pulley at the start' },
    { joint: 'trunkIncline', at: 'all', min: 0, max: 10, source: ['cues'], note: 'torso upright, no more than 10° of lean back' },
    { joint: 'upperArmIncline', at: 'end', min: 80, max: 95, source: ['cues'], note: 'finish: upper arms almost parallel to the floor' },
    { joint: 'shoulderHoriz', at: 'end', min: 80, max: 100, source: ['cues'], note: 'finish: upper arms in line with the shoulders' },
    { joint: 'shoulderRotation', at: 'end', min: 80, max: 100, source: ['cues'], note: 'finish: fists beside the ears above the elbows (double-biceps pose), forearms about vertical = about 90° of external rotation' },
    { joint: 'clavicleProtraction', at: 'start', min: 5, max: 20, source: ['cues', 'scJoint'], note: 'stretch: arms straight and the shoulder blades open slightly (protraction, of about 15–20° available)' },
    { joint: 'clavicleProtraction', at: 'end', min: -20, max: -10, source: ['cues', 'scJoint'], note: 'finish: shoulder blades pulled back (retraction, of about 15–20° available)' },
  ],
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
    const base = body(p)
    // pass 1 finds the forearms; pass 2 sets the thumbs for the wanted palm direction
    const s1 = solvePose({ ...base, arms: { l: grip(L, 'l', p, null), r: grip(R, 'r', p, null) } })
    const armL = grip(L, 'l', p, s1.frames.lForearm.y)
    const armR = grip(R, 'r', p, s1.frames.rForearm.y)
    return {
      pose: { ...base, arms: { l: armL, r: armR } },
      // rope ends leave the fists on the little-finger side
      props: { tower: { left: L, right: R, exitL: scale(armL.thumb, -1), exitR: scale(armR.thumb, -1) } },
      effort: timing.effort(t),
    }
  },
})
