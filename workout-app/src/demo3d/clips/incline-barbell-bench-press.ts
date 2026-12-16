/**
 * Incline barbell bench press — adjustable bench at 30°, seat tilted up a
 * notch, bench uprights behind the head.
 *
 *   - glutes deep in the seat crease (sit bones on the seat, sacrum and upper
 *     back on the back pad), small arch, head on the pad, blades pinned,
 *   - feet flat on the floor about shoulder-width, knees ~90°,
 *   - grip ~1.4× shoulder width, solved so the forearms are vertical at the bottom,
 *   - bar touches the upper chest ~6 cm under the collarbones and presses up
 *     and slightly back to finish over the shoulders (near-vertical path).
 */
import { Barbell, Bench, BenchRack } from '../props'
import { type Side, solvePose } from '../rig/pose'
import { type V3, add, addScaled, bezier2, lerp, scale, solve1d, thumbOnBar } from './helpers'
import { settleSupine, solveForearmVerticalGrip, torsoSurface } from './b1-bench-body'
import { rep } from './timing'
import { defineClip } from './types'

const bench = new Bench({ position: [0, 0, 0], angle: 30, seatAngle: 12 })
const BAR_AXIS: V3 = [1, 0, 0]

// ── 1. body: settled into the seat crease and onto the 30° back pad
const { BASE, solved: baseSolved, N } = settleSupine(bench, { tilt: 7, seat: true })
const SHOULDER_MID = scale(add(baseSolved.joints.lShoulder, baseSolved.joints.rShoulder), 0.5)

// ── 2. bottom: bar on the upper chest, ~6 cm below the collarbones
const TOUCH = torsoSurface(baseSolved, 0.455, 1)
const BOTTOM: V3 = addScaled(TOUCH, N, Barbell.SHAFT_RADIUS + 0.004)

function armSpec(side: Side, barC: V3, hw: number) {
  const sx = side === 'l' ? 1 : -1
  const grip = add(barC, scale(BAR_AXIS, sx * hw))
  return {
    grip,
    thumb: thumbOnBar(BAR_AXIS, side, 'in'),
    wristFlex: -14,
    // elbows under the wrists, ~50–60° from the torso
    poleTarget: add(grip, [sx * 0.03, -0.55, 0.05]) as V3,
  }
}
const GRIP_HW = Math.min(0.4, solveForearmVerticalGrip(BASE, BOTTOM, armSpec, 0.3, 0.5))
const bar = new Barbell({ plates: [20, 10], gripHalfWidth: GRIP_HW })

// ── 3. lockout over the shoulders (a few cm toward the feet keeps the path near-vertical), elbows ~10°
const TOP_Z = SHOULDER_MID[2] + 0.035
const TOP: V3 = [
  0,
  solve1d((y) => solvePose({ ...BASE, arms: { l: armSpec('l', [0, y, TOP_Z], GRIP_HW), r: armSpec('r', [0, y, TOP_Z], GRIP_HW) } }).angles.lElbow - 10, 1.1, 1.6),
  TOP_Z,
]
// vertical out of the chest, the small drift toward the face happens near lockout
const CTRL: V3 = [0, lerp(BOTTOM, TOP, 0.55)[1], BOTTOM[2] - 0.006]

const rack = new BenchRack({ position: [0, 0, TOP[2] - 0.2], hookHeight: TOP[1] - 0.08 })

// ── 4. feet flat, about shoulder width, shins near vertical
const hip = baseSolved.joints.pelvis
const FEET = {
  l: { plant: [0.21, 0, hip[2] + 0.4] as V3, toe: [0.3, 0, 1] as V3 },
  r: { plant: [-0.21, 0, hip[2] + 0.4] as V3, toe: [-0.3, 0, 1] as V3 },
}

const timing = rep({ first: 'eccentric', eccentric: 2.1, bottomPause: 0.3, concentric: 1.1, topPause: 0.6 })

export const inclineBarbellBenchPress = defineClip({
  id: 'incline-barbell-bench-press',
  expect: [
    { joint: 'trunkIncline', at: 'all', min: 45, max: 65, source: ['cues'], note: 'backrest 30° above flat (30–45° acceptable, never steeper): trunk 45–65° from vertical' },
    { joint: 'elbowFlex', at: 'start', min: 0, max: 15, source: ['cues'], note: 'lockout: arms straight' },
    { joint: 'shoulderAbduct', at: 'end', min: 45, max: 60, source: ['cues', 'benchGrip'], note: 'elbows about 45–60° from the body at the chest' },
    { joint: 'forearmFrontal', at: 'end', min: 0, max: 10, source: ['cues'], note: 'bar on the upper chest: forearms vertical seen from the front' },
    { joint: 'kneeFlex', at: 'all', min: 80, max: 100, source: ['cues'], note: 'feet flat, knees bent about 90°' },
  ],
  title: 'Incline barbell bench press (30°)',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 60, elevationDeg: 12, zoom: 1.08 },
  phases: timing.phases,
  muscles: { primary: ['upper-chest'], secondary: ['chest', 'front-delts', 'triceps'] },
  props: { bench, rack, bar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
    { landmark: 'upperBack', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'sacrum', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'sitBones', prop: 'bench', anchor: 'seatPad', mode: 'surface' },
    { landmark: 'headBack', prop: 'bench', anchor: 'backPad', mode: 'surface', tolerance: 0.025 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = lockout, 1 = bar on the upper chest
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
export const inclineSetup = { GRIP_HW, TOP, BOTTOM }
