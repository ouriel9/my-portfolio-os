/**
 * Parallel-bar dip (chest version) on a dip station.
 *
 * Neutral grip on the bars (palms facing in), hands fixed; the whole body
 * moves. The rep drives the elbow bend (via the shoulder-to-bar distance) and
 * the forward lean (~15° → ~34°); the inclination of the arms is solved at
 * every step so the body's centre of mass stays over the hands, and the pelvis
 * is placed under the shoulders; the arms are solved by IK from the bars:
 *   top    — arms straight (elbows ~7° soft), shoulders pushed down (no shrug),
 *            shoulders slightly ahead of the hands to balance the forward lean,
 *   bottom — elbows ~100°, travelling back and a little out (flare ~25°), forearms
 *            within ~13° of vertical (hands roughly under the elbows), upper arms
 *            about parallel to the floor, chest proud.
 * The lean grows early in the descent (eased) to ~34° at the bottom (the cue's
 * "about 30°"), and the knees bend ~90° with the feet together behind: both keep
 * the centre of mass back, so the shoulders travel forward over the hands and the
 * forearms stay near vertical. Legs still.
 */
import { DipStation } from '../props'
import { type GripArmSpec, type PoseSpec, type Side, type SolvedPose, solvePose } from '../rig/pose'
import { type V3, add, hold, lerp, mix, scale, solve1d, sub } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const dip = new DipStation({ position: [0, 0, 0] })
const D = dip.anchors({})
const HAND_Y = D.handleL.p[1]
const HAND_Z = D.handleL.p[2]

const timing = rep({
  first: 'eccentric',
  eccentric: 2.0,
  bottomPause: 0.6,
  concentric: 1.1,
  topPause: 0.35,
  labels: { eccentric: 'down', concentric: 'push', bottom: 'hold', top: 'hold' },
})

/** Neutral grip (thumbs forward along the bar); elbows point straight back, barely out. */
const arm = (side: Side): GripArmSpec =>
  hold(side === 'l' ? D.handleL : D.handleR, side, { thumb: [0, 0, 1], pole: [0.34, -0.15, -1], poleSpace: 'body', wristFlex: -8 })

/** Knees bent ~90°, thighs a little forward of the trunk line, feet together behind the body, slightly pointed. */
const LEGS = {
  l: { fk: { flex: 12, abduct: -2.5, rotate: -6, knee: 90 }, ankleFlex: -22 },
  r: { fk: { flex: 12, abduct: -2.5, rotate: -6, knee: 90 }, ankleFlex: -22 },
}

interface Trunk {
  /** forward lean (root pitch) */
  lean: number
  elev: number
  prot: number
}
const TOP: Trunk = { lean: 15, elev: -0.55, prot: -0.1 }
const BOTTOM: Trunk = { lean: 35, elev: 0.05, prot: -0.4 }
const lerpTrunk = (a: Trunk, b: Trunk, k: number): Trunk => ({ lean: mix(a.lean, b.lean, k), elev: mix(a.elev, b.elev, k), prot: mix(a.prot, b.prot, k) })

function pose(b: Trunk, pos: V3): PoseSpec {
  const sc = { elevation: b.elev, protraction: b.prot }
  return {
    root: { pos, pitch: b.lean },
    spine: { flex: 2, thorax: { flex: -4 } }, // braced, chest proud
    neck: { flex: -8 }, // head in line, eyes forward-down
    scapula: { l: sc, r: sc },
    arms: { l: arm('l'), r: arm('r') },
    legs: LEGS,
  }
}
const shoulderMid = (s: SolvedPose): V3 => scale(add(s.joints.lShoulder, s.joints.rShoulder), 0.5)
/** Pelvis placed so the shoulder-joint midpoint lands on S. */
function placed(b: Trunk, S: V3): PoseSpec {
  let pos: V3 = sub(S, [0, 0.5, -0.12])
  for (let i = 0; i < 4; i++) pos = add(pos, sub(S, shoulderMid(solvePose(pose(b, pos)))))
  return pose(b, pos)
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

/** Shoulder-joint midpoint at sagittal distance r from the bars, inclined psi (rad) forward of vertical. */
const shoulderAt = (r: number, psi: number): V3 => [0, HAND_Y + r * Math.cos(psi), HAND_Z + r * Math.sin(psi)]
// lockout: elbows ~7° short of locked; bottom: elbows ~100° (upper arms ≈ parallel to the floor, forearms near vertical).
// The elbow angle for a given distance depends a little on the inclination → alternate the two solves.
const balanceIncl = (trunk: Trunk, r: number) => solve1d((psi) => comZ(solvePose(placed(trunk, shoulderAt(r, psi)))) - HAND_Z, -0.2, 1.3, 22)
function distanceFor(trunk: Trunk, elbow: number, r0: number, lo: number, hi: number) {
  let r = r0
  let psi = 0
  for (let i = 0; i < 3; i++) {
    psi = balanceIncl(trunk, r)
    r = solve1d((x) => elbow - solvePose(placed(trunk, shoulderAt(x, psi))).angles.lElbow, lo, hi, 30)
  }
  return r
}
const R_TOP = distanceFor(TOP, 7, 0.66, 0.5, 0.75)
const R_BOT = distanceFor(BOTTOM, 100, 0.45, 0.3, 0.6)
const balance = balanceIncl

// pre-solved path: elbow bend (via the shoulder distance) and lean follow the rep; the inclination balances the body
const N = 40
const TABLE = Array.from({ length: N + 1 }, (_, i) => {
  const p = i / N
  const trunk = lerpTrunk(TOP, BOTTOM, Math.sin((p * Math.PI) / 2)) // the lean comes early: forearms stay near vertical mid-rep
  const r = mix(R_TOP, R_BOT, p)
  return { trunk, pos: placed(trunk, shoulderAt(r, balance(trunk, r))).root.pos }
})
function poseAt(p: number): PoseSpec {
  const x = Math.min(Math.max(p, 0), 1) * N
  const i = Math.min(Math.floor(x), N - 1)
  const k = x - i
  return pose(lerpTrunk(TABLE[i].trunk, TABLE[i + 1].trunk, k), lerp(TABLE[i].pos, TABLE[i + 1].pos, k))
}

export const parallelBarDip = defineClip({
  id: 'parallel-bar-dip',
  expect: [
    { joint: 'elbowFlex', at: 'start', min: 0, max: 10, source: ['cues'], note: 'top: straight-arm support' },
    { joint: 'trunkIncline', at: 'start', min: 10, max: 20, source: ['cues'], note: 'lean about 15° at the top' },
    { joint: 'trunkIncline', at: 'end', min: 25, max: 35, source: ['cues'], note: 'lean about 30° at the bottom' },
    { joint: 'upperArmIncline', at: 'end', min: 80, max: 95, source: ['cues'], note: 'lower until the upper arms are about parallel to the floor' },
    { joint: 'shoulderHoriz', at: 'end', min: 150, max: 160, source: ['cues'], note: 'elbows flared 20–30° from the body, not wide (180 = straight back)' },
    { joint: 'forearmSagittal', at: 'all', min: 0, max: 10, source: ['cues'], note: 'forearms close to vertical, hands roughly under the elbows' },
    { joint: 'shoulderFlex', at: 'end', min: -80, max: -50, source: ['mckenzie2022', 'aaos1965'], note: 'bottom shoulder extension between the clinical norm (60°) and the bar-dip mean (78 ± 10°)' },
  ],
  title: 'Parallel-bar dip',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 62, elevationDeg: 8, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['chest', 'triceps'], secondary: ['front-delts', 'abs'] },
  props: { dip },
  contacts: [
    { landmark: 'lGrip', prop: 'dip', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'dip', anchor: 'handleR' },
  ],
  frame(t) {
    return { pose: poseAt(timing.progress(t)), effort: timing.effort(t) }
  },
})

/** Exposed for tests / tuning. */
export const dipSetup = { R_TOP, R_BOT, poseAt, comZ }
