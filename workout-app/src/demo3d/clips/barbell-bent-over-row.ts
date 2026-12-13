/**
 * Barbell bent-over row (overhand, torso ~35° above horizontal).
 *
 * Legs, hips and torso are locked for the whole set (no rising / dipping):
 *   - soft knees, shins about vertical, hips pushed back, flat braced spine,
 *   - the pelvis position is solved from the knee angle and the hip set-back,
 *   - the bar path is a straight, near-vertical line (slanting ~10° toward the
 *     body) from arm's length (just in front of the knees) up to the upper
 *     abdomen between the lower ribs and the navel, where it touches the torso
 *     (the touch point is read off the torso surface); it stays over the foot,
 *   - the shoulder blades spread at the bottom and squeeze at the top; the
 *     elbows drive back and up, ~40° out from the body.
 */
import { Barbell } from '../props'
import { type PoseSpec, type Side, solvePose } from '../rig/pose'
import { DEG, toWorld } from '../rig/math'
import { sampleTorso } from '../rig/proportions'
import { type V3, hold, lerp, mix, solve1d } from './helpers'
import { armResidual, legResidual } from './conventional-deadlift'
import { rep } from './timing'
import { defineClip } from './types'

const STANCE_X = 0.12 // feet hip width
const TOE_OUT = 8
const toe = (sx: number): V3 => [sx * Math.sin(TOE_OUT * DEG), 0, Math.cos(TOE_OUT * DEG)]
const LEGS = {
  l: { plant: [STANCE_X, 0, 0] as V3, toe: toe(1), pole: toe(1.2) },
  r: { plant: [-STANCE_X, 0, 0] as V3, toe: toe(-1), pole: toe(-1.2) },
}
const GRIP_HW = 0.27 // overhand, a little wider than the shoulders
const bar = new Barbell({ plates: [20, 20], gripHalfWidth: GRIP_HW })

const PITCH = 58 // thorax ≈ 55° from vertical: torso ~35° above horizontal
const KNEE = 26
const HIP_Z = -0.23 // hips pushed back (shins ≈ vertical)
const SPINE = -2.5 // braced, flat back

function body(p: number, y: number): PoseSpec {
  return {
    root: { pos: [0, y, HIP_Z], pitch: PITCH },
    spine: { flex: SPINE },
    neck: { flex: -8 }, // head in line, eyes on the floor ~1 m ahead
    scapula: {
      l: { protraction: mix(0.55, -0.9, p), elevation: mix(0.05, -0.12, p) }, // spread → squeezed, never shrugged
      r: { protraction: mix(0.55, -0.9, p), elevation: mix(0.05, -0.12, p) },
    },
    legs: LEGS,
  }
}
const HIP_Y = solve1d((y) => legResidual(solvePose(body(0, y)), 'l', LEGS.l.plant, KNEE), 0.6, 0.95)

/** Torso surface between the lower ribs and the navel (upper abdomen), plus the bar radius. */
const TOUCH_R = 0.22
const touchLocal: V3 = [0, TOUCH_R - 0.25, sampleTorso(TOUCH_R).front + 0.04 + Barbell.SHAFT_RADIUS + 0.004]
const BAR_TOP: V3 = toWorld(solvePose(body(1, HIP_Y)).frames.thorax, touchLocal)

// arm's length: elbows ~6°, the bar 8.5 cm ahead of its top position: a near-vertical path that ends on the
// belly, arms hanging ~8° off vertical (lats pulling the bar in), the bar just in front of the knees
const ELBOW = 6
const pose0 = body(0, HIP_Y)
const BAR_Z0 = BAR_TOP[2] + 0.085
const BAR_Y0 = solve1d((by) => {
  const c: V3 = [0, by, BAR_Z0]
  const a = bar.anchors({ center: c })
  const s = solvePose({ ...pose0, arms: { l: arm('l', a, 0), r: arm('r', a, 0) } })
  return armResidual(s, 'l', a.gripL.p, ELBOW)
}, 0.3, 0.9)
const BAR_BOTTOM: V3 = [0, BAR_Y0, BAR_Z0]

function arm(side: Side, a: ReturnType<Barbell['anchors']>, p: number) {
  // elbows out ~45° and back: they point out-back when hanging, up-back-out at the top
  return hold(side === 'l' ? a.gripL : a.gripR, side, { thumb: 'in', pole: [0.62, mix(-0.05, -0.45, p), -0.72], poleSpace: 'body', wristFlex: mix(0, 8, p) })
}

const timing = rep({
  first: 'concentric',
  concentric: 1.0,
  bottomPause: 0.45,
  eccentric: 2.0,
  topPause: 0.35,
  labels: { concentric: 'pull', eccentric: 'down', bottom: 'squeeze', top: 'stretch' },
})

export const barbellBentOverRow = defineClip({
  id: 'barbell-bent-over-row',
  expect: [
    { joint: 'trunkIncline', at: 'all', min: 45, max: 60, source: ['cues'], note: 'torso leaning forward about 45–60° from vertical' },
    { joint: 'kneeFlex', at: 'all', min: 15, max: 30, source: ['cues'], note: 'knees slightly unlocked, shins nearly vertical' },
    { joint: 'elbowFlex', at: 'start', min: 0, max: 10, source: ['cues'], note: 'bottom: straight arms, shoulder blades spread' },
    { joint: 'shoulderAbduct', at: 'end', min: 35, max: 55, source: ['cues'], note: 'elbows about 45° out from the body' },
    { joint: 'forearmIncline', at: 'start', min: 0, max: 10, source: ['cues'], note: 'bar hanging under the shoulders: the arms hang straight down and the pull starts along the forearms' },
    { joint: 'forearmIncline', at: 'end', min: 0, max: 10, source: ['cues'], note: 'bar at the upper belly: the forearms stay nearly vertical', waive: 'Not reachable by a human of normal proportions at the cued torso angle, so the clip follows the touch point and the bar path instead [winter2009]: with a 33 cm upper arm and a 26 cm forearm, the point a forearm length above the bar on the upper belly lies 15–20 cm from the shoulder joint when the torso leans 45–60°. The rig computes 35° at best over the whole elbow circle; touching at the navel with the torso at 60° gives 18° but moves the bar 11–14 cm behind the mid-foot, against the bar-path cue. The forearms are vertical through the pull and tilt only as the elbows pass the torso; the cue text is asked to say so (docs/v3-requests/ana.md).' },
    { path: 'midfoot', prop: 'bar', anchor: 'center', max: 0.05, source: ['cues'], note: 'near-vertical bar line over the mid-foot' },
  ],
  title: 'Barbell bent-over row',
  durationSec: timing.durationSec,
  // a little higher and more frontal than a pure side view: the far plate no longer sits over the head and both elbows stay visible
  camera: { azimuthDeg: 48, elevationDeg: 20, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['lats', 'upper-back'], secondary: ['rear-delts', 'traps', 'biceps', 'brachialis', 'lower-back', 'forearms'] },
  props: { bar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = arms long, 1 = bar at the lower ribs
    const c = lerp(BAR_BOTTOM, BAR_TOP, p)
    const a = bar.anchors({ center: c })
    return {
      pose: { ...body(p, HIP_Y), arms: { l: arm('l', a, p), r: arm('r', a, p) } },
      props: { bar: { center: c } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for tests / docs. */
export const rowSetup = { HIP_Y, BAR_TOP, BAR_BOTTOM }
