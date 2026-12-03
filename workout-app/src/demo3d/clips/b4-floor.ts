/**
 * Batch-4 helpers for prone floor work (push-up, forearm plank): the body is a
 * rigid "board" balanced on the toes, and the palms lie flat on the mat.
 *
 * Toes: the shoe is rigid, so "on the toes" is a planted foot with the heel
 * lifted about the toe pivot (pose.ts `heelLift`). `onToes` places the plant so
 * the toe tip (not a point inside the shoe) rests on the surface and returns
 * the resulting ankle position.
 *
 * Flat palms: the hand frame is always the forearm direction rotated about the
 * thumb axis by `wristFlex`. With the thumb axis across the body (±X) the
 * fingers stay in the sagittal plane whatever the forearm does, so a first IK
 * pass (free wrist) gives the forearm, and the wrist extension that turns the
 * fingers flat on the mat follows exactly. The second pass grips a virtual
 * handle under the palm with that wrist angle and `hand: 'flat'`.
 */
import { type GripArmSpec, type PlantedLegSpec, type PoseSpec, type Side, solvePose } from '../rig/pose'
import { ANKLE_HEIGHT, BALL_OF_FOOT, GRIP_OFFSET, TOE_FRONT } from '../rig/proportions'
import { RAD } from '../rig/math'
import { type V3, add, addScaled, cross, normalize, rejectFrom, scale, sub, thumbOnBar } from './helpers'

const PIVOT = BALL_OF_FOOT + 0.035 // heel-lift pivot along the sole (see pose.ts)
const TIP = TOE_FRONT - 0.015 // the Toe landmark along the sole
const X: V3 = [1, 0, 0]

/**
 * A foot on its toes on a horizontal surface at height `y`, toes pointing +Z,
 * toe tip at (x, y, zTip), heel lifted `lift` degrees.
 */
export function onToes(x: number, y: number, zTip: number, lift: number): { leg: PlantedLegSpec; ankle: V3 } {
  const a = (lift * Math.PI) / 180
  const tipOff = TIP - PIVOT
  const plant: V3 = [x, y + tipOff * Math.sin(a), zTip - PIVOT - tipOff * Math.cos(a)]
  const ball: V3 = [x, plant[1], plant[2] + PIVOT]
  const ankle: V3 = [x, ball[1] + ANKLE_HEIGHT * Math.cos(a) + PIVOT * Math.sin(a), ball[2] + ANKLE_HEIGHT * Math.sin(a) - PIVOT * Math.cos(a)]
  return { leg: { plant, toe: [0, 0, 1], heelLift: lift }, ankle }
}

/** Signed angle of a vector in the (y, z) plane, degrees. */
const yzAngle = (v: V3) => Math.atan2(v[2], v[1]) * RAD

/** How to aim the elbows: a body-space pole, or a world point per side. */
export type ElbowAim = { pole: V3 } | { targets: { l: V3; r: V3 } }

/**
 * Flat palms at the given wrist centres, fingers along `fingers` (a unit vector
 * in the YZ plane; default +Z).
 */
export function flatHands(base: PoseSpec, wrist: { l: V3; r: V3 }, aim: ElbowAim, fingers: V3 = [0, 0, 1], refine = 1): { l: GripArmSpec; r: GripArmSpec } {
  const elbowAim = (side: Side) => ('pole' in aim ? { pole: aim.pole, poleSpace: 'body' as const } : { poleTarget: aim.targets[side] })
  const spec = (side: Side, elbow: V3): GripArmSpec => {
    const w = side === 'l' ? wrist.l : wrist.r
    const D = normalize(rejectFrom(normalize(sub(w, elbow)), X))
    let wf = yzAngle(fingers) - yzAngle(D)
    wf = ((((wf + 180) % 360) + 360) % 360) - 180
    const T = thumbOnBar(X, side, 'in')
    const N = side === 'l' ? cross(fingers, T) : cross(T, fingers)
    const grip = add(addScaled(w, fingers, GRIP_OFFSET[1]), scale(N, GRIP_OFFSET[2]))
    return { grip, thumb: T, wristFlex: wf, hand: 'flat', ...elbowAim(side) }
  }
  // pass 1: free wrists → forearm directions; then refine with the gripping solve itself
  let s = solvePose({ ...base, arms: { l: { wrist: wrist.l, ...elbowAim('l') }, r: { wrist: wrist.r, ...elbowAim('r') } } })
  let arms = { l: spec('l', s.joints.lElbow), r: spec('r', s.joints.rElbow) }
  for (let i = 0; i < refine; i++) {
    s = solvePose({ ...base, arms })
    arms = { l: spec('l', s.joints.lElbow), r: spec('r', s.joints.rElbow) }
  }
  return arms
}

/** Unit body line (feet → head) rising at `beta` degrees toward +Z, and the prone belly direction. */
export function boardAxes(beta: number): { up: V3; forward: V3 } {
  const b = (beta * Math.PI) / 180
  return { up: [0, Math.sin(b), Math.cos(b)], forward: [0, -Math.cos(b), Math.sin(b)] }
}

