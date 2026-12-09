/**
 * Lat pulldown (wide overhand bar, high pulley, thighs under the rollers).
 *
 * Seated with the feet flat and the thighs locked under the rollers, torso
 * leaning back ~14° (hips + a little thoracic extension, chest up) and held
 * there. Overhand grip ~68 cm wide (thumbs in). Start: arms straight
 * overhead, shoulders shrugged up by the load (full lat stretch). Pull: the
 * shoulder blades drop first, then the elbows drive down and back toward
 * the ribs while the bar travels a near-vertical path in front of the face
 * to the upper chest (collarbone level, ~4 cm in front of it). Squeeze, then
 * a slow return to straight arms; the cable stays taut.
 *
 * Uses the fitted `LatPulldown` station (props/lat-pulldown.ts): the pelvis
 * sits at `machine.hip`, the legs are the machine's fitted `legs`.
 */
import { LatPulldown } from '../props/lat-pulldown'
import { type PoseSpec, type Side, solvePose } from '../rig/pose'
import { clamp01, smoothstep } from '../rig/math'
import { landmark } from '../rig/landmarks'
import { SIT_DEPTH } from '../rig/proportions'
import { type V3, DEG, add, dist, hold, mix, scale } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const SEAT_H = 0.46
const PITCH = -9 // pelvis leans back …
const EXT = -5 // … plus a little thoracic extension: chest up, ~14° behind vertical in all
const HW = 0.35 // grip half-width (~70 cm between the hands)

const timing = rep({
  first: 'concentric',
  concentric: 1.15,
  bottomPause: 0.5,
  eccentric: 2.6,
  topPause: 0.45,
  labels: { concentric: 'pull', bottom: 'squeeze', eccentric: 'up', top: 'stretch' },
})

/** Scapulae: shrugged up at the stretch, drop first, then down & back at the bottom. */
function scap(p: number) {
  const drop = smoothstep(clamp01(p / 0.32))
  return { elevation: mix(0.65, -0.55, drop), protraction: mix(0.15, -0.5, smoothstep(clamp01((p - 0.2) / 0.8))) }
}

/** Pelvis centre with the sit bones on the seat (the pelvis rolls back over them). */
function rootAt(seatY: number, pitch: number): V3 {
  const a = pitch * DEG
  const dy = -SIT_DEPTH * Math.cos(a) + 0.035 * Math.sin(a)
  return [0, seatY - dy - 0.003, 0]
}

function body(p: number, legs?: PoseSpec['legs']): PoseSpec {
  const sc = scap(p)
  return {
    root: { pos: rootAt(SEAT_H, PITCH), pitch: PITCH },
    spine: { flex: EXT, thorax: { flex: mix(0, -3, p) } },
    neck: { flex: mix(-6, 4, p) }, // eyes on the bar, then neutral
    scapula: { l: sc, r: sc },
    legs,
  }
}

// ── bar path, derived from the figure: bottom at the upper chest, top at arm's reach
const B1 = solvePose(body(1))
const TH1 = B1.frames.thorax
const BOTTOM: V3 = add(add(landmark(B1, 'chest'), scale(TH1.y, 0.05)), scale(TH1.z, 0.045))
const B0 = solvePose({ ...body(0), arms: { l: { fk: { flex: 170, abduct: 20 } }, r: { fk: { flex: 170, abduct: 20 } } } })
const SH0 = B0.joints.lShoulder
const REACH = 0.67 // shoulder → grip with the elbows ~8° short of locked
const TOP_Z = BOTTOM[2] - 0.035 // in front of the face all the way down
const TOP: V3 = [0, SH0[1] + Math.sqrt(REACH * REACH - (HW - SH0[0]) ** 2 - (TOP_Z - SH0[2]) ** 2), TOP_Z]

const machine = new LatPulldown({ seatHeight: SEAT_H, pulleyForward: TOP_Z + 0.02, gripHalfWidth: HW })
const LEGS = machine.legs

/** Bar travel 0..1: a few cm while the shoulder blades drop, then the elbows pull. */
function travel(p: number): number {
  return 0.09 * smoothstep(clamp01(p / 0.3)) + 0.91 * smoothstep(clamp01((p - 0.15) / 0.85))
}

export const latPulldown = defineClip({
  id: 'lat-pulldown',
  expect: [
    { joint: 'elbowFlex', at: 'start', min: 0, max: 15, source: ['cues'], note: 'top: straight arms' },
    { joint: 'trunkIncline', at: 'all', min: 10, max: 20, source: ['cues'], note: 'lean back about 10–20° and hold that angle' },
    { joint: 'forearmFrontal', at: 'end', min: 0, max: 10, source: ['cues'], note: 'bar at the chest: forearms nearly vertical seen from the front' },
    { joint: 'kneeFlex', at: 'all', min: 80, max: 100, source: ['cues'], note: 'feet flat, knees at about 90°' },
  ],
  title: 'Lat pulldown',
  durationSec: timing.durationSec,
  // frame the lifter and the bar, not the whole 2.3 m tower (which would shrink the figure to ~45 % of the view)
  camera: { azimuthDeg: 48, elevationDeg: 10, fit: 'figure', zoom: 0.9 },
  phases: timing.phases,
  muscles: { primary: ['lats'], secondary: ['upper-back', 'biceps', 'brachialis', 'rear-delts', 'forearms'] },
  props: { machine },
  contacts: [
    { landmark: 'lGrip', prop: 'machine', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'machine', anchor: 'gripR' },
    { landmark: 'sitBones', prop: 'machine', anchor: 'seat', mode: 'surface' },
    { landmark: 'lThighFront', prop: 'machine', anchor: 'thighPadL', mode: 'surface' },
    { landmark: 'rThighFront', prop: 'machine', anchor: 'thighPadR', mode: 'surface' },
    { landmark: 'lSole', prop: 'machine', anchor: 'plantL' },
    { landmark: 'rSole', prop: 'machine', anchor: 'plantR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = arms straight overhead, 1 = bar at the upper chest
    const center: V3 = [0, mix(TOP[1], BOTTOM[1], travel(p)), mix(TOP[2], BOTTOM[2], travel(p))]
    const a = machine.anchors({ center })
    const arm = (side: Side) =>
      hold(side === 'l' ? a.gripL : a.gripR, side, { thumb: 'in', pole: [mix(0.55, 0.35, p), -1, mix(0.15, -0.35, p)], poleSpace: 'body', wristFlex: -6 })
    return {
      pose: { ...body(p, LEGS), arms: { l: arm('l'), r: arm('r') } },
      props: { machine: { center } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for docs / tests. */
export const latPulldownSetup = { TOP, BOTTOM, travel: dist(TOP, BOTTOM) }
