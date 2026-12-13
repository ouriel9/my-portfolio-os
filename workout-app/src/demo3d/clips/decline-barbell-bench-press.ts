/**
 * Decline barbell bench press — the improvised set-up: a FLAT bench whose
 * foot/seat end stands on a stack of six 20 kg plates (≈13°, the steepest the
 * Bench prop allows), head end on the floor under the J-hooks.
 *
 *   - torso settled on the sloped pad (head ≈ 25 cm below the hips), shoulder
 *     blades pinned, moderate arch; head resting on the pad,
 *   - feet planted wide on either side of the bench on a second plate stack per
 *     foot, as high as the one under the bench, knees bent ~85°, pushing the body
 *     up the slope (anchored). Raised feet keep the hip near neutral; feet on the
 *     bare floor would extend the hip about 45° (docs/v3-requests/ana.md),
 *   - grip solved so the forearms are vertical (to the FLOOR) at the bottom,
 *   - bar path: a near-vertical line from the bottom of the pecs, drifting a
 *     few cm toward the head only near lockout, finishing over the shoulders.
 */
import { Barbell, Bench, BenchRack, PlateStack } from '../props'
import { type Side, solvePose } from '../rig/pose'
import { measureJoint } from '../rig/rom'
import { type V3, add, addScaled, bezier2, lerp, scale, solve1d, thumbOnBar } from './helpers'
import { settleSupine, solveForearmVerticalGrip, torsoSurface } from './b1-bench-body'
import { rep } from './timing'
import { defineClip } from './types'

const bench = new Bench({ position: [0, 0, 0], raisePlates: 6 })
const BAR_AXIS: V3 = [1, 0, 0]

// ── 1. body on the sloped pad: pelvis at the high end, head toward the rack
const { BASE, solved: baseSolved, N } = settleSupine(bench, { tilt: 6, hipAlong: -0.13 })
const SHOULDER_MID = scale(add(baseSolved.joints.lShoulder, baseSolved.joints.rShoulder), 0.5)

// ── 2. bar positions: touch at the bottom of the pecs (lower sternum) — a little
//    LOWER on the chest than the flat bench (nipple line ≈ r 0.36, flat touch ≈ 0.325)
const TOUCH = torsoSurface(baseSolved, 0.32, 1)
const BOTTOM: V3 = addScaled(TOUCH, N, Barbell.SHAFT_RADIUS + 0.004)

function armSpec(side: Side, barC: V3, hw: number) {
  const sx = side === 'l' ? 1 : -1
  const grip = add(barC, scale(BAR_AXIS, sx * hw))
  return {
    grip,
    thumb: thumbOnBar(BAR_AXIS, side, 'in'),
    wristFlex: -14,
    // elbows tucked ~60–65° from the torso. With the torso tilted head-down, a pole
    // straight below the bar would swing the elbows toward the head (~78°, flared);
    // aiming it toward the feet keeps the tuck with the forearms within ~10° of vertical.
    poleTarget: add(grip, [sx * 0.03, -0.55, 0.12]) as V3,
  }
}
// forearms near-vertical at the bottom, capped at ~84 cm between the hands (spec: 75–85 cm, ≈1.5× shoulders)
const GRIP_HW = Math.min(0.42, solveForearmVerticalGrip(BASE, BOTTOM, armSpec))
const bar = new Barbell({ plates: [20, 10], gripHalfWidth: GRIP_HW })

// ── 3. lockout: arms vertical to the floor, bar over the shoulders, elbows ~10° short of locked.
// The bar stays a touch (≈4.5 cm) toward the feet of dead-centre so the path is near-vertical.
const TOP_Z = SHOULDER_MID[2] + 0.045
const TOP: V3 = [
  0,
  solve1d((y) => solvePose({ ...BASE, arms: { l: armSpec('l', [0, y, TOP_Z], GRIP_HW), r: armSpec('r', [0, y, TOP_Z], GRIP_HW) } }).angles.lElbow - 10, 0.9, 1.3),
  TOP_Z,
]
// near-vertical path that drifts toward the head only in the last third
const CTRL: V3 = [0, lerp(BOTTOM, TOP, 0.55)[1], BOTTOM[2] - 0.004]

const rack = new BenchRack({ position: [0, 0, TOP[2] - 0.16], hookHeight: TOP[1] - 0.08 })

// ── 4. feet: wide on either side of the bench, each on a second stack of six plates (as high as the one
//    under the bench's foot end), toes out, knees over the toes, knees bent ~85°
const hip = baseSolved.joints.pelvis
const FOOT_X = 0.42
const TOE_OUT: V3 = [0.45, 0, 1]
const STEP_PLATES = 6
const stepHeight = new PlateStack({ plates: STEP_PLATES }).height
const feetAt = (dz: number) => ({
  l: { plant: [FOOT_X, stepHeight, hip[2] + dz] as V3, toe: TOE_OUT },
  r: { plant: [-FOOT_X, stepHeight, hip[2] + dz] as V3, toe: [-TOE_OUT[0], 0, TOE_OUT[2]] as V3 },
})
// how far toward the foot end the feet go: the distance that bends the knees 85°
const FOOT_DZ = solve1d((dz) => measureJoint(solvePose({ ...BASE, legs: feetAt(dz) }), 'kneeFlex', 'l') - 85, 0.25, 0.5)
const FEET = feetAt(FOOT_DZ)
// each stack under the middle of its foot (the plant is under the ankle; the toes point out and forward)
const stepAt = (sx: number) => new PlateStack({ plates: STEP_PLATES, position: [sx * (FOOT_X + 0.07), 0, hip[2] + FOOT_DZ + 0.07] })
const stepL = stepAt(1)
const stepR = stepAt(-1)

const timing = rep({ first: 'eccentric', eccentric: 2.1, bottomPause: 0.3, concentric: 1.1, topPause: 0.6 })

export const declineBarbellBenchPress = defineClip({
  id: 'decline-barbell-bench-press',
  expect: [
    { joint: 'trunkIncline', at: 'all', min: 100, max: 110, source: ['cues'], note: 'bench at about 15° (10–20°), head lower than the hips' },
    { joint: 'elbowFlex', at: 'start', min: 0, max: 15, source: ['cues'], note: 'lockout: arms straight' },
    { joint: 'shoulderAbduct', at: 'end', min: 45, max: 70, source: ['cues', 'benchGrip'], note: 'elbows 45–70° from the torso at the chest: an arrow, not a T' },
    { joint: 'forearmFrontal', at: 'end', min: 0, max: 10, source: ['cues'], note: 'bar on the chest: forearms vertical seen from the feet' },
    { joint: 'kneeFlex', at: 'all', min: 80, max: 90, source: ['cues'], note: 'feet planted wide on a step or a second plate stack beside the bench, knees bent about 80–90°' },
    { joint: 'hipFlex', at: 'all', min: -30, max: 125, source: ['aaos1965', 'roach1991'], note: 'hip within its normal limits: extension ≤ 30° (AAOS; about 19° in Roach), flexion ≤ 120–125°. The raised feet keep it near neutral' },
  ],
  title: 'Decline barbell bench press (bench on plates)',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 62, elevationDeg: 14, zoom: 1.1 },
  phases: timing.phases,
  muscles: { primary: ['chest'], secondary: ['triceps', 'front-delts'] },
  props: { bench, rack, bar, stepL, stepR },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
    { landmark: 'upperBack', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'sacrum', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'headBack', prop: 'bench', anchor: 'backPad', mode: 'surface', tolerance: 0.025 },
    { landmark: 'lHeel', prop: 'stepL', anchor: 'top', mode: 'surface' },
    { landmark: 'lToe', prop: 'stepL', anchor: 'top', mode: 'surface' },
    { landmark: 'rHeel', prop: 'stepR', anchor: 'top', mode: 'surface' },
    { landmark: 'rToe', prop: 'stepR', anchor: 'top', mode: 'surface' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = lockout, 1 = bar on the lower chest
    const c = bezier2(TOP, CTRL, BOTTOM, p)
    return {
      pose: {
        ...BASE,
        arms: { l: armSpec('l', c, GRIP_HW), r: armSpec('r', c, GRIP_HW) },
        legs: FEET,
      },
      props: { bar: { center: c, axis: BAR_AXIS } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for tests / docs. */
export const declineSetup = { GRIP_HW, TOP, BOTTOM, tiltDeg: (bench.tilt * 180) / Math.PI, stepHeight, FOOT_DZ }
