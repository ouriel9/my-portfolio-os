/**
 * Hanging leg raise — straight legs, from a pull-up bar.
 *
 * Overhand grip about shoulder width, arms straight overhead, active shoulders
 * (pulled down, long neck) held the same from the first frame to the last.
 * The pelvis is already tucked ~5° (lower back flat) before the legs move.
 * The legs stay straight and together with pointed toes and swing up as one
 * piece:
 *   first two thirds — hip flexion,
 *   last third       — the pelvis curls back (posterior tilt) and the lower
 *                      spine rounds ~15°: "curl the pelvis up, don't just lift
 *                      the legs",
 *   top              — legs a little above horizontal, trunk leaning ~10° back
 *                      as a counter-balance.
 * No swing: the body is placed so its centre of mass stays under the bar the
 * whole time (the hands are fixed, the shoulders drift back as the legs come
 * forward). Slow 3 s lowering that stops with the legs vertical (1 s dead stop).
 */
import { PullUpBar } from '../props'
import { type GripArmSpec, type PoseSpec, type Side, type SolvedPose, solvePose } from '../rig/pose'
import { smoothstep } from '../rig/math'
import { type V3, add, hold, lerp, mix, scale, solve1d, sub } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

/** Pull-up station whose uprights fade when they hide the lifter (side views). */
class PullUpStation extends PullUpBar {
  readonly occluder = true
}

const BAR_H = 2.37 // pointed toes ~10 cm off the floor in the hang
const GRIP_HW = 0.24 // ~48 cm between the hands, about shoulder width
const bar = new PullUpStation({ height: BAR_H, gripHalfWidth: GRIP_HW })
const A = bar.anchors({})

const timing = rep({
  first: 'concentric',
  concentric: 1,
  bottomPause: 1,
  eccentric: 3,
  topPause: 1,
  labels: { concentric: 'up', eccentric: 'down', bottom: 'squeeze', top: 'hold' },
})

const arm = (side: Side): GripArmSpec => hold(side === 'l' ? A.gripL : A.gripR, side, { thumb: 'in', pole: [1, -0.2, -0.45], poleSpace: 'body' })

interface State {
  /** pelvis pitch (− = tilted back / posterior tilt) */
  pelvis: number
  /** lumbar flexion (the curl) */
  curl: number
  /** hip flexion */
  hip: number
  elev: number
  prot: number
}

/** Active hang: shoulders pulled down (away from the ears) for the whole set. */
const ACTIVE = { elevation: 0.1, protraction: -0.08 }

/** Rep progress → body state. */
function stateAt(p: number): State {
  const lift = smoothstep(p / 0.9) // legs come up through most of the rep
  const curl = smoothstep((p - 0.4) / 0.6) // pelvis curls in the last part
  return {
    pelvis: -(5 + 20 * curl), // tucked ~5° from the start, ~25° at the top
    curl: 5 + 10 * curl, // the lumbar spine flattens by the tuck, so the trunk hangs vertical
    hip: -3 + 75 * lift - 2 * curl, // against the tucked pelvis: the legs hang ~2° in front of vertical
    elev: ACTIVE.elevation,
    prot: ACTIVE.protraction,
  }
}

function pose(s: State, pos: V3): PoseSpec {
  const sc = { elevation: s.elev, protraction: s.prot }
  const leg = { fk: { flex: s.hip, abduct: -2.2, knee: 3 }, ankleFlex: -30 }
  return {
    root: { pos, pitch: s.pelvis },
    spine: { lumbar: { flex: s.curl } },
    neck: { flex: 4 + 0.4 * s.curl }, // head neutral, eyes forward
    scapula: { l: sc, r: sc },
    arms: { l: arm('l'), r: arm('r') },
    legs: { l: leg, r: leg },
  }
}

const shoulderMid = (s: SolvedPose): V3 => scale(add(s.joints.lShoulder, s.joints.rShoulder), 0.5)
function placed(s: State, S: V3): PoseSpec {
  let pos: V3 = sub(S, [0, 0.55, 0])
  for (let i = 0; i < 4; i++) pos = add(pos, sub(S, shoulderMid(solvePose(pose(s, pos)))))
  return pose(s, pos)
}

/** Rough whole-body centre of mass (Winter segment fractions) — only z matters here. */
function comZ(s: SolvedPose): number {
  const J = s.joints
  const at = (a: V3, b: V3, k: number) => a[2] + (b[2] - a[2]) * k
  let z = at(J.neckBase, J.headPivot, 1.6) * 0.081 + at(J.pelvis, J.neckBase, 0.42) * 0.497
  for (const sd of ['l', 'r'] as const) {
    z += at(J[`${sd}Shoulder`], J[`${sd}Elbow`], 0.44) * 0.028 + at(J[`${sd}Elbow`], J[`${sd}Wrist`], 0.43) * 0.016 + J[`${sd}Grip`][2] * 0.006
    z += at(J[`${sd}Hip`], J[`${sd}Knee`], 0.43) * 0.1 + at(J[`${sd}Knee`], J[`${sd}Ankle`], 0.43) * 0.0465 + at(J[`${sd}Heel`], J[`${sd}Toe`], 0.5) * 0.0145
  }
  return z / 0.9998
}

// arms straight (elbows ~5° soft): the shoulder joints stay on a sphere around the grips
const DX = GRIP_HW - 0.19
const REACH = solve1d((d) => solvePose(placed(stateAt(0), [0, BAR_H - Math.sqrt(d * d - DX * DX), 0])).angles.lElbow - 5, 0.6, 0.68)
const shoulderAt = (z: number): V3 => [0, BAR_H - Math.sqrt(REACH * REACH - DX * DX - z * z), z]

// pre-solved path: the shoulders drift back just enough to keep the centre of mass under the bar
const N = 48
const TABLE = Array.from({ length: N + 1 }, (_, i) => {
  const s = stateAt(i / N)
  const z = solve1d((zz) => comZ(solvePose(placed(s, shoulderAt(zz)))), -0.3, 0.1, 24)
  return { s, pos: placed(s, shoulderAt(z)).root.pos }
})
const lerpState = (a: State, b: State, k: number): State => ({
  pelvis: mix(a.pelvis, b.pelvis, k),
  curl: mix(a.curl, b.curl, k),
  hip: mix(a.hip, b.hip, k),
  elev: mix(a.elev, b.elev, k),
  prot: mix(a.prot, b.prot, k),
})
function poseAt(p: number): PoseSpec {
  const x = Math.min(Math.max(p, 0), 1) * N
  const i = Math.min(Math.floor(x), N - 1)
  const k = x - i
  return pose(lerpState(TABLE[i].s, TABLE[i + 1].s, k), lerp(TABLE[i].pos, TABLE[i + 1].pos, k))
}

export const hangingLegRaise = defineClip({
  id: 'hanging-leg-raise',
  expect: [
    { joint: 'elbowFlex', at: 'all', min: 0, max: 10, source: ['cues'], note: 'active hang: arms straight' },
    { joint: 'kneeFlex', at: 'all', min: 0, max: 10, source: ['cues'], note: 'knees straight, legs together' },
    { joint: 'thighIncline', at: 'start', min: 0, max: 5, source: ['cues'], note: 'the legs hang vertical and still under the bar' },
    { joint: 'hipFlex', at: 'start', min: -5, max: 0, source: ['cues'], note: 'the pelvis is tucked ~5° before the legs move (hip slightly extended against it)' },
    { joint: 'thighIncline', at: 'end', min: 90, max: 120, source: ['cues'], note: 'raise the legs at least to parallel with the floor' },
    { joint: 'spineFlex', at: 'end', min: 10, max: 30, source: ['cues'], note: 'from parallel upward the pelvis curls' },
  ],
  title: 'Hanging leg raise',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 62, elevationDeg: 6, zoom: 1.02 },
  phases: timing.phases,
  muscles: { primary: ['abs', 'hip-flexors'], secondary: ['obliques', 'forearms', 'lats'] },
  props: { bar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
  ],
  frame(t) {
    return { pose: poseAt(timing.progress(t)), effort: timing.effort(t) }
  },
})

/** Exposed for tests / tuning. */
export const hangingLegRaiseSetup = { poseAt, comZ, REACH }
