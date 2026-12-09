/**
 * Pull-up — overhand grip ~1.45× shoulder width on a free-standing bar.
 *
 * The hands never move on the bar: the WHOLE BODY translates. The clip
 * describes where the shoulder joints go (straight under the bar in the dead
 * hang → just behind and below the bar with the chin over it at the top), the
 * trunk lean, the upper-back extension and the scapular set; the pelvis is
 * placed so the shoulder joints land on that path and the arms are solved by
 * IK from the fixed grips. Phases follow the coaching:
 *   1. dead hang, arms straight (elbows ~5°), shoulders up but not slumped,
 *   2. scapular set: shoulder blades down & back with straight arms → the body
 *      rises ~3–4 cm before the elbows bend,
 *   3. pull: elbows drive down beside the ribs, trunk leans back ~8° with mild
 *      thoracic extension so the chest (not the face) comes to the bar; chin
 *      clears the bar, head neutral; wrists extend a little over the bar,
 *   4. slow lowering along the same path back to a full hang.
 * Legs stay quiet: hips and knees keep the same small bend all rep.
 */
import { PullUpBar } from '../props'
import { type GripArmSpec, type PoseSpec, type Side, type SolvedPose, solvePose } from '../rig/pose'
import { smoothstep } from '../rig/math'
import { type V3, add, bezier2, hold, lerp, mix, scale, solve1d, sub } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

/** Pull-up station whose uprights fade when they hide the lifter (side views). */
class PullUpStation extends PullUpBar {
  readonly occluder = true
}

const BAR_H = 2.37 // high enough that the pointed toes clear the floor by ~10 cm in the dead hang
const GRIP_HW = 0.29 // 58 cm between the hands ≈ 1.45× the shoulder-joint width
const bar = new PullUpStation({ height: BAR_H, gripHalfWidth: GRIP_HW })
const A = bar.anchors({})

const timing = rep({
  first: 'concentric',
  concentric: 1.35,
  bottomPause: 0.7,
  eccentric: 2.3,
  topPause: 0.85,
  labels: { concentric: 'pull', eccentric: 'down', bottom: 'squeeze', top: 'hold' },
})

/** Quiet legs: together, slightly in front of the body, soft knees, relaxed pointed feet. */
const LEG = { fk: { flex: 7, abduct: -2.2, knee: 8 }, ankleFlex: -24 }
const LEGS = { l: LEG, r: LEG }

/**
 * Overhand, thumbs wrapped toward the middle. Elbow pole: out & back in the hang,
 * swinging down (and a touch forward, scapular plane) as the elbows drive to the ribs.
 * The wrists extend ~30° by the top (knuckles over the bar), which lets the chest
 * come closer to the bar for the same elbow bend.
 */
const arm = (side: Side, q: number): GripArmSpec => {
  const k = 1 - (1 - q) * (1 - q)
  return hold(side === 'l' ? A.gripL : A.gripR, side, { thumb: 'in', pole: [mix(1, 0.25, k), mix(-0.2, -1, k), mix(-0.4, 0.22, k)], poleSpace: 'body', wristFlex: -30 * q })
}

interface Trunk {
  /** root pitch (− = lean back) */
  pitch: number
  /** thoracic extension (deg) */
  ext: number
  neck: number
  elev: number
  prot: number
  /** pull progress for the elbow pole */
  q: number
}

function pose(b: Trunk, pos: V3): PoseSpec {
  const sc = { elevation: b.elev, protraction: b.prot }
  return {
    root: { pos, pitch: b.pitch },
    spine: { flex: -b.ext * 0.35, thorax: { flex: -b.ext * 0.65 } },
    neck: { flex: b.neck },
    scapula: { l: sc, r: sc },
    arms: { l: arm('l', b.q), r: arm('r', b.q) },
    legs: LEGS,
  }
}

const shoulderMid = (s: SolvedPose): V3 => scale(add(s.joints.lShoulder, s.joints.rShoulder), 0.5)

/** Pelvis placed so the shoulder-joint midpoint lands on S (the shoulder rhythm depends on the arms → iterate). */
function placed(b: Trunk, S: V3): PoseSpec {
  let pos: V3 = sub(S, [0, 0.57, 0])
  for (let i = 0; i < 4; i++) pos = add(pos, sub(S, shoulderMid(solvePose(pose(b, pos)))))
  return pose(b, pos)
}

/* ── key trunk states ── */
const HANG: Trunk = { pitch: 0, ext: 0, neck: 0, elev: 0.6, prot: 0.1, q: 0 }
const SET: Trunk = { pitch: -1, ext: 1, neck: 1, elev: -0.25, prot: -0.2, q: 0.05 }
const TOP: Trunk = { pitch: -8, ext: 5, neck: 5, elev: -0.85, prot: -0.85, q: 1 }

/** Chin (front-lower jaw) in the head frame. */
const CHIN_LOCAL: V3 = [0, -0.028, 0.072]
const chinOf = (s: SolvedPose): V3 => {
  const h = s.frames.head
  return add(h.o, add(add(scale(h.x, CHIN_LOCAL[0]), scale(h.y, CHIN_LOCAL[1])), scale(h.z, CHIN_LOCAL[2])))
}

// ── dead hang: shoulders straight under the bar, elbows ~5° short of locked
const HANG_Z = -0.025 // legs slightly in front → shoulders a touch behind the bar keeps the CoM under it
const HANG_Y = solve1d((y) => solvePose(placed(HANG, [0, y, HANG_Z])).angles.lElbow - 5, BAR_H - 0.75, BAR_H - 0.5)
const S_HANG: V3 = [0, HANG_Y, HANG_Z]

// ── top: shoulders ~14 cm behind the bar (bar ~10 cm in front of the throat); height such that the chin clears
//    the top of the bar by 1.5 cm. Elbows end at ~144°, close to the solver's 150° limit.
const TOP_Z = -0.14
const CHIN_CLEAR = BAR_H + PullUpBar.BAR_RADIUS + 0.015
const TOP_Y = solve1d((y) => chinOf(solvePose(placed(TOP, [0, y, TOP_Z])))[1] - CHIN_CLEAR, BAR_H - 0.3, BAR_H + 0.05)
const S_TOP: V3 = [0, TOP_Y, TOP_Z]
// the shoulders rise mostly vertically first, then drift back as the trunk leans away
const S_CTRL: V3 = [0, mix(HANG_Y, TOP_Y, 0.55), mix(HANG_Z, TOP_Z, 0.2)]

const lerpTrunk = (a: Trunk, b: Trunk, k: number): Trunk => ({
  pitch: mix(a.pitch, b.pitch, k),
  ext: mix(a.ext, b.ext, k),
  neck: mix(a.neck, b.neck, k),
  elev: mix(a.elev, b.elev, k),
  prot: mix(a.prot, b.prot, k),
  q: mix(a.q, b.q, k),
})

/** Trunk state + shoulder target at rep progress p (0 = dead hang, 1 = chin over the bar). */
function stateAt(p: number): { trunk: Trunk; S: V3 } {
  const set = smoothstep(p / 0.17) // scapular depression with straight arms
  const pull = smoothstep((p - 0.1) / 0.9) // elbows bend
  // trunk lean / extension come in a little ahead of the vertical rise
  const trunk = lerpTrunk(lerpTrunk(HANG, SET, set), TOP, pull * (2 - pull) * 0.35 + pull * 0.65)
  // the shoulder joints stay put during the set (the body rises), then follow the pull path
  return { trunk, S: bezier2(S_HANG, S_CTRL, S_TOP, pull) }
}

// Pre-solve the pelvis placement once (iterative); frames interpolate the table.
const N = 96
const TABLE = Array.from({ length: N + 1 }, (_, i) => {
  const { trunk, S } = stateAt(i / N)
  return { trunk, pos: placed(trunk, S).root.pos }
})
function poseAt(p: number): PoseSpec {
  const x = Math.min(Math.max(p, 0), 1) * N
  const i = Math.min(Math.floor(x), N - 1)
  const k = x - i
  const a = TABLE[i]
  const b = TABLE[i + 1]
  return pose(lerpTrunk(a.trunk, b.trunk, k), lerp(a.pos, b.pos, k))
}

export const pullUp = defineClip({
  id: 'pull-up',
  expect: [
    { joint: 'elbowFlex', at: 'start', min: 0, max: 5, source: ['cues'], note: 'full hang, elbows straight' },
    { joint: 'shoulderElev', at: 'start', min: 160, max: 180, source: ['cues', 'aaos1965'], note: 'hang: arms overhead' },
    { joint: 'trunkIncline', at: 'end', min: 10, max: 15, source: ['cues'], note: 'top: chest lifted, lean back about 10–15°' },
    { joint: 'elbowFlex', at: 'all', min: 0, max: 150, source: ['aaos1965'], note: 'within the 150° elbow-flexion norm' },
  ],
  title: 'Pull-up',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 38, elevationDeg: 8, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['lats'], secondary: ['upper-back', 'biceps', 'brachialis', 'rear-delts', 'traps', 'forearms', 'abs'] },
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
export const pullUpSetup = { S_HANG, S_TOP, CHIN_CLEAR, chinOf, poseAt, placed, TOP }
