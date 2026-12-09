/**
 * REFERENCE CLIP — Barbell bench press (flat).
 *
 * Template for lying exercises with a barbell. Everything is derived from the
 * equipment anchors and the anatomy at module load:
 *   1. the arched torso is settled onto the pad (glutes + upper back touch),
 *   2. the head rests on the pad (neck angle solved),
 *   3. the grip width is solved so the FOREARMS ARE VERTICAL at the bottom,
 *   4. lockout height is the arm's reach over the shoulders (elbows soft),
 *   5. the bar path is a slight J: bar on the lower chest → over the shoulders.
 */
import { Barbell, Bench, BenchRack } from '../props'
import { type PoseSpec, type Side, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import { FOREARM, UPPER_ARM } from '../rig/proportions'
import { type V3, add, addScaled, bezier2, dist, lerp, restOn, scale, solve1d, sub, thumbOnBar } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const bench = new Bench({ position: [0, 0, 0] })
const PAD = bench.padPoint(0.3)
const N = bench.padNormal(1) // pad normal (up)
const HEAD = bench.headward // along the pad toward the head end (−Z)
const BAR_AXIS: V3 = [1, 0, 0] // toward the lifter's left

// ── 1. torso: supine with a moderate arch (pelvis tilted, spine extended back down)
const TILT = 9 // pelvis head-ward axis lifted off the pad (deg)
const tiltRad = (TILT * Math.PI) / 180
const UPV = add(scale(HEAD, Math.cos(tiltRad)), scale(N, Math.sin(tiltRad)))
const FWD = add(scale(N, Math.cos(tiltRad)), scale(HEAD, -Math.sin(tiltRad)))
const HIP_ALONG = -0.06 // pelvis centre relative to the hinge, along the pad (− = toward the seat)
const SCAP = { elevation: -0.45, protraction: -0.75 } // shoulder blades down & back

function torso(spineExt: number, neckFlex: number): PoseSpec {
  return {
    root: { pos: addScaled(bench.padPoint(HIP_ALONG), N, 0.12), forward: FWD, up: UPV },
    spine: { flex: -spineExt, thorax: { flex: 0 } },
    neck: { flex: neckFlex },
    scapula: { l: SCAP, r: SCAP },
  }
}
// spine extension such that glutes and upper back touch the pad together
const EXT = solve1d((e) => {
  const s = solvePose(torso(e, 0))
  const d = (m: 'sacrum' | 'upperBack') => {
    const p = landmark(s, m)
    return (p[0] - PAD[0]) * N[0] + (p[1] - PAD[1]) * N[1] + (p[2] - PAD[2]) * N[2]
  }
  return d('upperBack') - d('sacrum')
}, 0, 40)
// head resting on the pad
const NECK = solve1d((nf) => {
  const s = solvePose(restOn(torso(EXT, nf), ['sacrum', 'upperBack'], PAD, N))
  const h = landmark(s, 'headBack')
  return (h[1] - PAD[1]) * N[1] - 0.004
}, -30, 40)
const BASE = restOn(torso(EXT, NECK), ['sacrum', 'upperBack'], PAD, N, 0.006)
const baseSolved = solvePose(BASE)
const SHOULDER_MID = scale(add(baseSolved.joints.lShoulder, baseSolved.joints.rShoulder), 0.5)

// ── 2. bar positions
const BOTTOM: V3 = addScaled(addScaled(landmark(baseSolved, 'chest'), HEAD, -0.035), N, Barbell.SHAFT_RADIUS + 0.004)

/** Arms for a bar centre; elbows aimed at a point under each hand (vertical forearms at the bottom). */
function armSpec(side: Side, barC: V3, hw: number) {
  const sx = side === 'l' ? 1 : -1
  const grip = add(barC, scale(BAR_AXIS, sx * hw))
  return {
    grip,
    thumb: thumbOnBar(BAR_AXIS, side, 'in'),
    wristFlex: -14,
    poleTarget: add(grip, [sx * 0.02, -0.55, 0.06]),
  }
}

// ── 3. grip width: elbow directly under the wrist at the bottom
const GRIP_HW = solve1d((hw) => {
  const s = solvePose({ ...BASE, arms: { l: armSpec('l', BOTTOM, hw), r: armSpec('r', BOTTOM, hw) } })
  const want = sub(s.joints.lWrist, [0, FOREARM, 0])
  return dist(s.joints.lShoulder, want) - UPPER_ARM
}, 0.3, 0.55)

const bar = new Barbell({ plates: [20, 10], gripHalfWidth: GRIP_HW })

// ── 4. lockout: over the shoulders, elbows ~8° short of locked
const REACH = 0.669
const lat = GRIP_HW - Math.abs(baseSolved.joints.lShoulder[0])
const TOP: V3 = add(SHOULDER_MID, [0, Math.sqrt(REACH * REACH - lat * lat), 0])
const CTRL: V3 = [0, (BOTTOM[1] + TOP[1]) / 2 - 0.02, lerp(BOTTOM, TOP, 0.82)[2]]

const rack = new BenchRack({ position: [0, 0, TOP[2] - 0.15], hookHeight: TOP[1] - 0.07 })

// ── 5. feet flat on the floor ~52 cm apart (a little wider than the shoulders), slightly
//    BEHIND the knees (shins ~5° back, knees ~90°) so the legs can drive; knees over the toes
const hipPt = baseSolved.joints.pelvis
const FEET = {
  l: { plant: [0.26, 0, hipPt[2] + 0.36] as V3, toe: [0.3, 0, 1] as V3 },
  r: { plant: [-0.26, 0, hipPt[2] + 0.36] as V3, toe: [-0.3, 0, 1] as V3 },
}

const timing = rep({ first: 'eccentric', eccentric: 2.0, bottomPause: 0.35, concentric: 1.1, topPause: 0.6 })

export const barbellBenchPress = defineClip({
  id: 'barbell-bench-press',
  expect: [
    { joint: 'elbowFlex', at: 'start', min: 0, max: 15, source: ['cues'], note: 'lockout: arms straight over the shoulders' },
    { joint: 'shoulderAbduct', at: 'end', min: 45, max: 70, source: ['cues', 'benchGrip'], note: 'elbows 45–70° from the torso at the chest: an arrow, not a T' },
    { joint: 'forearmFrontal', at: 'end', min: 0, max: 10, source: ['cues'], note: 'bar on the chest: forearms vertical seen from the feet' },
  ],
  title: 'Barbell bench press',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 52, elevationDeg: 16, zoom: 1.12 },
  phases: timing.phases,
  muscles: { primary: ['chest'], secondary: ['upper-chest', 'front-delts', 'triceps'] },
  props: { bench, rack, bar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
    { landmark: 'upperBack', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'sacrum', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'headBack', prop: 'bench', anchor: 'backPad', mode: 'surface', tolerance: 0.025 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = lockout, 1 = bar on the chest
    const c = bezier2(TOP, CTRL, BOTTOM, p)
    // scapulae stay pinned; a touch more upper-back tightness at the bottom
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
export const benchPressSetup = { EXT, NECK, GRIP_HW, TOP, BOTTOM }
