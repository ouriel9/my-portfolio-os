/**
 * Cable crossover, high-to-low (crossover station, both pulleys high).
 *
 * Split stance ~45 cm, knees soft, torso leaning ~17° forward from the hips,
 * chest up. Start: arms out to the sides in line with the cables, hands a
 * little above shoulder height and behind the chest line, elbows ~25°, palms
 * forward-down — a stretch across the chest. "Hug a tree": the hands sweep
 * down, forward and in on a great-circle arc around each shoulder (fixed
 * radius = fixed elbow angle, plane tilted ~45° below horizontal) until they
 * meet ~35 cm in front of the lower abdomen / hips, palms facing each other.
 * Squeeze, then a slow return along the same arc. The shoulder blades stay
 * back and down the whole time: sternum up, collarbones wide, no rounding
 * forward at the squeeze.
 *
 * The hands drive the D-handles: the grip path is computed from the shoulder,
 * the handle axis follows the solved thumb.
 */
import { OccludingCableCrossover } from '../props/occluding-crossover'
import { type GripArmSpec, type PoseSpec, type Side, solvePose, thumbDir } from '../rig/pose'
import { type V3, DEG, add, cross, dist, dot, mix, normalize, rotateAxis, scale } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const crossover = new OccludingCableCrossover({ position: [0, 0, -0.32], halfSpan: 1.5, pulleyHeight: 1.95, attachment: 'd-handle', restCable: 1.0 })

const timing = rep({
  first: 'concentric',
  concentric: 1.1,
  bottomPause: 0.8,
  eccentric: 2.6,
  topPause: 0.3,
  labels: { concentric: 'in', eccentric: 'out', bottom: 'squeeze', top: 'stretch' },
})

/**
 * Shoulder blades back and down for the whole set, the squeeze included: the chest is worked by
 * moving the arm, the shoulders never round forward as the hands meet (spec: no protraction).
 */
export const CROSSOVER_SCAPULA = { elevation: -0.2, protraction: -0.45 }

function body(): PoseSpec {
  const sc = CROSSOVER_SCAPULA
  return {
    root: { pos: [0, 0.903, -0.025], pitch: 15 },
    spine: { flex: 2 },
    neck: { flex: -6 },
    scapula: { l: sc, r: sc },
    legs: {
      l: { plant: [0.13, 0, 0.2], toe: [0.13, 0, 1] },
      r: { plant: [-0.14, 0, -0.25], toe: [-0.18, 0, 1], heelLift: 4 },
    },
  }
}

/** Fixed shoulder → grip radius for ~25° elbows (measured once with FK). */
const R = (() => {
  const s = solvePose({ ...body(), arms: { l: { fk: { flex: 30, abduct: 40, elbow: 29 }, hand: 'grip' } } })
  return dist(s.joints.lShoulder, s.joints.lGrip)
})()

const S0 = solvePose(body())
const S1 = solvePose(body())
const TH = S0.frames.thorax
/** Left-arm start direction (world): out to the side, ~13° up toward the cable, ~11° behind the chest line. */
const U0 = normalize(add(add(TH.x, scale(TH.y, 0.24)), scale(TH.z, -0.2)))
/** Left-arm end: hands meet in front of the lower abdomen / hips. */
const END_L: V3 = [0.036, 0.985, 0]
const U1 = (() => {
  const sh = S1.joints.lShoulder
  const dy = END_L[1] - sh[1]
  const dx = END_L[0] - sh[0]
  const dz = Math.sqrt(Math.max(0, R * R - dx * dx - dy * dy))
  return normalize([dx, dy, dz])
})()
const ARC_AXIS = normalize(cross(U0, U1))
const ARC_DEG = Math.acos(dot(U0, U1)) / DEG

/** Great-circle arc of the left hand direction; mirror for the right. */
function dirOf(p: number, side: Side): V3 {
  const d = rotateAxis(U0, ARC_AXIS, p * ARC_DEG * DEG)
  return side === 'l' ? d : [-d[0], d[1], d[2]]
}

function thumbFor(f: V3, n: V3, side: Side): V3 {
  return normalize(side === 'l' ? cross(n, f) : cross(f, n))
}

function arm(p: number, side: Side, shoulder: V3, fore: V3 | null): GripArmSpec {
  const sx = side === 'l' ? 1 : -1
  const g = add(shoulder, scale(dirOf(p, side), R))
  // palm: forward-down at the stretch → facing the other hand at the squeeze
  const palm = normalize([mix(0, -sx, p), mix(-0.55, -0.15, p), mix(1, 0.25, p)])
  return {
    grip: g,
    thumb: fore ? thumbFor(fore, palm, side) : [0, 1, 0],
    pole: [mix(0.4, 1, p), mix(-0.35, 0.2, p), -1],
    poleSpace: 'body',
    wristFlex: 0,
  }
}

export const cableCrossover = defineClip({
  id: 'cable-crossover',
  expect: [
    { joint: 'elbowFlex', at: 'all', min: 20, max: 30, source: ['cues'], note: 'elbows bent about 25° and locked for the set' },
    { joint: 'trunkIncline', at: 'all', min: 10, max: 20, source: ['cues'], note: 'torso leaning about 15° forward from the hips' },
    { joint: 'shoulderHoriz', at: 'start', min: 90, max: 120, source: ['cues', 'aaos1965'], note: 'start: hands just behind the chest line; with the elbows bent the upper arm is 0–30° behind the frontal plane, inside the 45° horizontal-abduction norm' },
    { joint: 'shoulderHoriz', at: 'end', min: -10, max: 15, source: ['cues'], note: 'finish: hands meet in front of the hips' },
    { joint: 'clavicleProtraction', at: 'all', min: -15, max: -5, source: ['cues', 'scJoint'], note: 'shoulder blades back and down for the whole set: no rounding forward as the hands meet' },
  ],
  title: 'Cable crossover (high to low)',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 34, elevationDeg: 12, zoom: 1.0 },
  phases: timing.phases,
  muscles: { primary: ['chest'], secondary: ['front-delts'] },
  props: { cross: crossover },
  contacts: [
    { landmark: 'lGrip', prop: 'cross', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'cross', anchor: 'gripR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = arms out (stretch), 1 = hands together in front of the hips
    const base = body()
    const b = solvePose(base)
    const pass1 = solvePose({ ...base, arms: { l: arm(p, 'l', b.joints.lShoulder, null), r: arm(p, 'r', b.joints.rShoulder, null) } })
    const arms = {
      l: arm(p, 'l', b.joints.lShoulder, pass1.frames.lForearm.y),
      r: arm(p, 'r', b.joints.rShoulder, pass1.frames.rForearm.y),
    }
    const s = solvePose({ ...base, arms })
    const state = {
      left: { grip: arms.l.grip, axis: thumbDir(s.frames.lHand, 'l') as V3 },
      right: { grip: arms.r.grip, axis: thumbDir(s.frames.rHand, 'r') as V3 },
    }
    return { pose: { ...base, arms }, props: { cross: state }, effort: timing.effort(t) }
  },
})
