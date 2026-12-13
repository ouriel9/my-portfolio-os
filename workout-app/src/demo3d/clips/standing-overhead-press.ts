/**
 * Standing barbell overhead press (strict).
 *
 *   - feet hip-width, knees and hips locked, glutes tight, ribs down,
 *   - grip just outside the shoulders, overhand; the bar starts in front of
 *     the collarbones with the elbows a little in front of the bar and the
 *     forearms near vertical; the bar sits low in the palm over the forearm
 *     bones, the wrists bent back only slightly (~30°),
 *   - the bar travels in a VERTICAL line over the mid-foot; the head pulls
 *     back (chin tuck) while the bar passes the face, then moves "through"
 *     so the bar finishes over the shoulders, the back of the head and the
 *     mid-foot, with a small shrug at lockout,
 *   - the torso starts with a slight (~5°) lean back from the hips and is
 *     vertical at the top — no excessive layback.
 */
import { Barbell } from '../props'
import { type PoseSpec, type Side, solvePose } from '../rig/pose'
import { HIP_HEIGHT } from '../rig/proportions'
import { type V3, add, lerp, mix, scale, solve1d, thumbOnBar } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const BAR_AXIS: V3 = [1, 0, 0]
/** 0 below a, 1 above b, smooth in between. */
const smoothstepRange = (x: number, a: number, b: number) => {
  const u = Math.min(1, Math.max(0, (x - a) / (b - a)))
  return u * u * (3 - 2 * u)
}
const GRIP_HW = 0.28 // hands just outside the delts (~56 cm apart)
// 10 + 5 kg a side (50 kg): the 33 cm plates leave the head and the bar path readable in the
// side view, where 45 cm 20 kg plates (the far one sits right behind the head) hid both
const bar = new Barbell({ plates: [10, 5], gripHalfWidth: GRIP_HW })

const STANCE = 0.11
const LEGS = {
  l: { plant: [STANCE, 0, 0] as V3, toe: [0.13, 0, 1] as V3 },
  r: { plant: [-STANCE, 0, 0] as V3, toe: [-0.13, 0, 1] as V3 },
}
const MID_FOOT_Z = 0.055 // ankle + ~5 cm: the bar's vertical line

/**
 * Body for progress p (0 = lockout, 1 = bar at the collarbones) and a head
 * retraction amount (0..1) while the bar passes the face.
 */
function body(p: number, rootZ: number, retract: number): PoseSpec {
  const shrug = 1 - p
  return {
    root: { pos: [0, HIP_HEIGHT - 0.0015, rootZ], pitch: mix(1, -5, p) },
    spine: { flex: mix(0, -2, p) },
    // chin tuck = neck back + head forward; at lockout the head comes "through" (slightly forward)
    neck: { flex: mix(8, 0, p) - 12 * retract },
    head: { flex: mix(-6, 0, p) + 11 * retract },
    scapula: {
      l: { elevation: mix(0.55, 0.05, p), protraction: mix(0.05, -0.3, p) * (1 - 0.3 * shrug) },
      r: { elevation: mix(0.55, 0.05, p), protraction: mix(0.05, -0.3, p) * (1 - 0.3 * shrug) },
    },
    legs: LEGS,
  }
}
const shoulderMid = (s: ReturnType<typeof solvePose>) => scale(add(s.joints.lShoulder, s.joints.rShoulder), 0.5)

// ── root (hip) placement: bottom — hips slightly forward under the lean, the bar
//    ~13.5 cm in front of the shoulder joints (room for the forearms to stand under it
//    with only ~30° of wrist extension); top — shoulders under the bar.
const BOTTOM_SH_TO_BAR = 0.135
const ROOT_Z_BOTTOM = solve1d((z) => shoulderMid(solvePose(body(1, z, 0)))[2] + BOTTOM_SH_TO_BAR - MID_FOOT_Z, -0.1, 0.15)
const ROOT_Z_TOP = solve1d((z) => shoulderMid(solvePose(body(0, z, 0)))[2] + 0.008 - MID_FOOT_Z, -0.1, 0.15)
const rootZ = (p: number) => mix(ROOT_Z_TOP, ROOT_Z_BOTTOM, p)

/**
 * Wrist flex setting in the rack (deg, − = bent back). The solved forearm ↔ hand angle comes out
 * at ~30° of extension (the hand also follows the bar): enough to keep the bar low in the palm,
 * stacked over the forearm bones, instead of the hand folding back under the load.
 */
const WRIST_RACK = -25

function armSpec(side: Side, c: V3, p: number): NonNullable<NonNullable<PoseSpec['arms']>['l']> {
  const sx = side === 'l' ? 1 : -1
  const grip = add(c, scale(BAR_AXIS, sx * GRIP_HW))
  // elbow direction: forward-down in the rack → out to the sides (scapular plane) mid-press
  // → out/back as the arms straighten overhead
  const lo: V3 = [sx * 0.28, -0.6, 0.48] // elbows under the hands and a little in front of the bar: forearms vertical from the front and the side
  const mid: V3 = [sx * 0.38, -0.38, 0.52]
  const hi: V3 = [sx * 0.6, 0, -0.25]
  const off = p > 0.5 ? lerp(mid, lo, smoothstepRange(p, 0.5, 1)) : lerp(hi, mid, smoothstepRange(p, 0, 0.5))
  return { grip, thumb: thumbOnBar(BAR_AXIS, side, 'in'), wristFlex: mix(-12, WRIST_RACK, p), poleTarget: add(grip, off) }
}

// ── bar heights: bottom just above the collarbones, top = arms locked (elbows ~7°)
const shB = shoulderMid(solvePose(body(1, ROOT_Z_BOTTOM, 0)))
const BOTTOM_Y = shB[1] + 0.04
const TOP_Y = solve1d((y) => {
  const c: V3 = [0, y, MID_FOOT_Z]
  return solvePose({ ...body(0, ROOT_Z_TOP, 0), arms: { l: armSpec('l', c, 0), r: armSpec('r', c, 0) } }).angles.lElbow - 7
}, 1.8, 2.3)

const timing = rep({ first: 'concentric', concentric: 1.15, bottomPause: 0.5, eccentric: 2.0, topPause: 0.45, labels: { concentric: 'push', eccentric: 'down' } })

export const standingOverheadPress = defineClip({
  id: 'standing-overhead-press',
  expect: [
    { joint: 'forearmFrontal', at: 'start', min: 0, max: 10, source: ['cues'], note: 'grip a thumb or two outside the shoulders, so from the front the forearms are vertical' },
    { joint: 'forearmSagittal', at: 'start', min: 0, max: 10, source: ['cues'], note: 'from the side each forearm points straight up into the bar' },
    { joint: 'trunkIncline', at: 'all', min: 0, max: 5, source: ['cues'], note: 'torso stacked: 0–5° of lean back (20° is the fault)' },
    { joint: 'shoulderElev', at: 'end', min: 160, max: 180, source: ['cues', 'aaos1965'], note: 'lockout: bar, shoulders, hips and mid-foot in one vertical line' },
    { joint: 'elbowFlex', at: 'end', min: 0, max: 10, source: ['cues'], note: 'lockout: arms straight' },
    { path: 'midfoot', prop: 'bar', anchor: 'center', max: 0.05, source: ['cues'], note: 'the bar travels in an almost vertical line, finishing over the mid-foot' },
  ],
  title: 'Standing overhead press',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 62, elevationDeg: 8, zoom: 1.0 },
  phases: timing.phases,
  muscles: { primary: ['front-delts'], secondary: ['side-delts', 'triceps', 'upper-chest', 'traps', 'abs'] },
  props: { bar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
  ],
  frame(t) {
    // rep() progress: 0 = start (bar at the collarbones) → 1 = lockout; convert to p (1 = bottom)
    const p = 1 - timing.progress(t)
    const y = mix(TOP_Y, BOTTOM_Y, p)
    const c: V3 = [0, y, MID_FOOT_Z]
    // chin tucks back while the bar is between the chin and the forehead
    const rel = y - shB[1]
    const retract = smoothstepRange(rel, 0.02, 0.12) * (1 - smoothstepRange(rel, 0.26, 0.36))
    return {
      pose: { ...body(p, rootZ(p), retract), arms: { l: armSpec('l', c, p), r: armSpec('r', c, p) } },
      props: { bar: { center: c, axis: BAR_AXIS } },
      effort: timing.effort(t),
    }
  },
})
