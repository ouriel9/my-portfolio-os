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
 * carabiner), hands ~18 cm apart. Start: arms long toward the pulley, the
 * shoulder blades spread forward around the ribcage (protracted). They STAY
 * there for the whole set, the finish and the hold included (D65): the rear
 * delts move the arm around a still shoulder blade, the muscles between the
 * blades only hold it. Pull: the hands first travel straight back along the
 * cable line toward the face, then spread apart and rotate up and back
 * (external rotation) so they finish beside the temples, ABOVE the elbows,
 * ~56 cm apart; the elbows stop at shoulder height IN the line of the torso
 * (seen from above), not behind it — the "double biceps" finish, with the
 * rope's midpoint just in front of the forehead. With the hands beside the
 * temples and the elbows out in the frontal plane, the forearms lean in
 * (elbows ~125°); seen from the side they stand about vertical.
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
import { clamp01, dirToLocal, smoothstep } from '../rig/math'
import { type V3, cross, lerp, mix, normalize, rejectFrom, scale, solve1d, sub } from './helpers'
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

/** Shoulder blades protracted and a little down for the whole set (no squeeze, no shrug). */
export const FACE_PULL_SCAPULA = { elevation: -0.1, protraction: 0.5 }

/** Torso, pelvis, legs, head and shoulder blades stay still; only the arms move. */
function body(): PoseSpec {
  const sc = FACE_PULL_SCAPULA
  return {
    root: { pos: [0, 0.928, -0.02], pitch: -3 },
    spine: { flex: -1 },
    neck: { flex: 2 },
    scapula: { l: sc, r: sc },
    legs: {
      l: { plant: [0.12, 0, 0.03], toe: [0.14, 0, 1] },
      r: { plant: [-0.12, 0, 0.03], toe: [-0.14, 0, 1] },
    },
  }
}

/**
 * Finish, set by the joints: upper arm out to the side in the frontal plane of the (protracted)
 * shoulders and about horizontal, ~80° of external rotation, elbow ~125° so the fist sits beside the
 * temple (hands ~56 cm apart). The fist's position becomes the path's end and the elbow's plane the
 * end pole, so the grip IK lands on the same arm.
 */
const FIN = solvePose({ ...body(), arms: { l: { fk: { flex: 3, abduct: 92, rotate: -80, elbow: 128 }, pronation: 0, hand: 'grip' } } })
const END: V3 = FIN.joints.lGrip
const POLE_END: V3 = (() => {
  const sh = FIN.joints.lShoulder
  const w = normalize(rejectFrom(sub(FIN.joints.lElbow, sh), normalize(sub(END, sh))))
  return normalize(dirToLocal(FIN.frames.thorax, w))
})()

/**
 * Both arms at left-hand target `L`: pass 1 finds the forearms, pass 2 sets the thumbs for the
 * wanted palm direction (the grip offset moves the wrist with the thumb, so the elbow needs both).
 */
function armsAt(L: V3, p: number) {
  const R: V3 = [-L[0], L[1], L[2]]
  const base = body()
  const s1 = solvePose({ ...base, arms: { l: grip(L, 'l', p, null), r: grip(R, 'r', p, null) } })
  const l = grip(L, 'l', p, s1.frames.lForearm.y)
  const r = grip(R, 'r', p, s1.frames.rForearm.y)
  return { l, r, R, pose: { ...base, arms: { l, r } } as PoseSpec }
}

/**
 * Hand path (left hand; mirror x for the right). Start: hands ~18 cm apart at eye height, the depth
 * solved for elbows ~8° short of straight.
 */
const START: V3 = (() => {
  const at = (z: number): V3 => [0.09, 1.58, z]
  return at(solve1d((z) => solvePose(armsAt(at(z), 0).pose).angles.lElbow - 8, 0.45, 0.75))
})()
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
    pole: normalize(lerp([1, -0.5, 0.05], POLE_END, p)),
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
    { joint: 'shoulderHoriz', at: 'end', min: 80, max: 90, source: ['cues'], note: 'finish: upper arms in line with the shoulders, not behind the torso' },
    { joint: 'shoulderRotation', at: 'end', min: 80, max: 100, source: ['cues'], note: 'finish: fists beside the ears above the elbows (double-biceps pose), forearms about vertical = about 90° of external rotation' },
    { joint: 'clavicleProtraction', at: 'start', min: 5, max: 20, source: ['cues', 'scJoint'], note: 'stretch: arms straight and the shoulder blades spread forward (protraction, of about 15–20° available)' },
    { joint: 'clavicleProtraction', at: 'end', min: 5, max: 20, source: ['cues', 'scJoint'], note: 'finish: the shoulder blades still forward, not squeezed together (D65)' },
    { joint: 'clavicleProtraction', at: 'range', min: 0, max: 1, source: ['cues'], note: 'the gap between the shoulder blades does not change during the rep (D65)' },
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
    const { l: armL, r: armR, R, pose } = armsAt(L, p)
    return {
      pose,
      // rope ends leave the fists on the little-finger side
      props: { tower: { left: L, right: R, exitL: scale(armL.thumb, -1), exitR: scale(armR.thumb, -1) } },
      effort: timing.effort(t),
    }
  },
})
