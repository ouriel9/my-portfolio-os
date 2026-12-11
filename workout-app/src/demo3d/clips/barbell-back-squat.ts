/**
 * Barbell back squat (high bar) in a power rack.
 *
 * Everything is derived from the anatomy at module load:
 *   1. the bar is fixed on the upper traps (thorax-local), hands just outside
 *      the shoulders, elbows down and slightly back,
 *   2. the trunk follows a pitch schedule that does most of its leaning in the
 *      top half (torso angle ~constant out of the hole),
 *   3. for every frame the pelvis is slid fore/aft so the BAR STAYS OVER THE
 *      MID-FOOT (vertical bar path),
 *   4. the standing height is solved for soft knees (~4°), the bottom height
 *      for the hip joint ~2.5 cm below the knee joint (hip crease below the
 *      top of the knee: at least parallel),
 *   5. feet are planted shoulder-width, toes out ~22°; the knee poles follow
 *      the feet so the knees travel out over the toes.
 */
import { Barbell, SquatRack } from '../props'
import { type PoseSpec, type Side, solvePose } from '../rig/pose'
import { DEG, toWorld } from '../rig/math'
import { type V3, hold, mix, solve1d } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

/* ── stance ── */
const STANCE_X = 0.2 // ankle joints ±x: heels about shoulder width
const TOE_OUT = 22 // deg
const FOOT_Z = 0
/** Middle of the foot (heel → toe tip ≈ 7.2 cm ahead of the ankle), world z. */
const MIDFOOT_Z = FOOT_Z + 0.072 * Math.cos(TOE_OUT * DEG)
const toe = (sx: number): V3 => [sx * Math.sin(TOE_OUT * DEG), 0, Math.cos(TOE_OUT * DEG)]
/** Knees point along the feet (the default pole splits pelvis-forward and toe, which lets them drift in). */
const LEGS = {
  l: { plant: [STANCE_X, 0, FOOT_Z] as V3, toe: toe(1), pole: toe(1.15) },
  r: { plant: [-STANCE_X, 0, FOOT_Z] as V3, toe: toe(-1), pole: toe(-1.15) },
}

/* ── bar on the back ── */
/** High-bar shelf: on the upper traps just below C7, thorax-local. */
const BAR_LOCAL: V3 = [0, 0.28, -0.072]
const GRIP_HW = 0.35 // hands just outside the shoulders
const bar = new Barbell({ plates: [20, 20], gripHalfWidth: GRIP_HW })

/* ── trunk schedule ── */
const PITCH_BOTTOM = 47
/** Most of the forward lean happens early; out of the hole the torso angle barely changes. */
const lean = (p: number) => 1 - Math.pow(1 - p, 2.2)
const SCAP = { protraction: -0.8, elevation: 0.12 } // shoulder blades squeezed: a shelf for the bar

/**
 * Lumbar share of the lean at the bottom (deg): the pelvis tilts back this much relative to the
 * thorax as the lordosis flattens, so the femur-on-pelvis flexion stays inside the normal hip range
 * (about 120–125°) while the thorax keeps the same angle. The back still looks flat and braced.
 */
const LUMBAR_BOTTOM = 18
function trunkAt(pitch: number, k: number, y: number, z: number): PoseSpec {
  return {
    root: { pos: [0, y, z], pitch: pitch - LUMBAR_BOTTOM * k },
    spine: { flex: mix(-2, -5, k), lumbar: { flex: mix(0, -2, k) + LUMBAR_BOTTOM * k } }, // braced, neutral (no rounding)
    neck: { flex: mix(2, -6, k) }, // head in line with the torso, eyes ~1.5 m ahead on the floor
    scapula: { l: SCAP, r: SCAP },
  }
}
/** Bar centre for a trunk pose. */
function barOf(pose: PoseSpec): V3 {
  return toWorld(solvePose(pose).frames.thorax, BAR_LOCAL)
}
/**
 * Standing tall the hips sit ~11 cm ahead of the ankles (just in front of the
 * mid-foot); the trunk leans (~7°) just enough to bring the bar on the traps
 * over the mid-foot, so the hips finish practically locked out (~5° short).
 */
const HIP_AHEAD_TOP = 0.11
const PITCH_TOP = solve1d((pt) => MIDFOOT_Z - barOf(trunkAt(pt, 0, 0, 0))[2] - (FOOT_Z + HIP_AHEAD_TOP), 0, 25)
const trunk = (p: number, y: number, z: number) => trunkAt(mix(PITCH_TOP, PITCH_BOTTOM, lean(p)), lean(p), y, z)
/** Pelvis z that puts the bar over the mid-foot (only depends on the trunk angles). */
function pelvisZ(p: number): number {
  return MIDFOOT_Z - barOf(trunk(p, 0, 0))[2]
}
function legsOnly(p: number, y: number) {
  return solvePose({ ...trunk(p, y, pelvisZ(p)), legs: LEGS })
}

// standing: knees ~4° soft
const Y_TOP = solve1d((y) => legsOnly(0, y).angles.lKnee - 4, 0.85, 0.94)
// bottom: hip joint 2.5 cm below the knee joint (thighs just below parallel)
const DEPTH = 0.025
const Y_BOTTOM = solve1d((y) => {
  const s = legsOnly(1, y)
  return s.joints.lHip[1] - (s.joints.lKnee[1] - DEPTH)
}, 0.3, 0.7)

const BAR_TOP = barOf(trunk(0, Y_TOP, pelvisZ(0)))
const BAR_BOTTOM = barOf(trunk(1, Y_BOTTOM, pelvisZ(1)))

/* ── rack: lifter has walked the bar out ~20 cm from the J-hooks; safeties just below the bottom ── */
const rack = new SquatRack({
  position: [0, 0, 0],
  hookHeight: BAR_TOP[1] - 0.09,
  frontZ: BAR_TOP[2] + 0.27,
  safetyHeight: BAR_BOTTOM[1] - 0.075,
})

const timing = rep({ first: 'eccentric', eccentric: 2.5, bottomPause: 0.15, concentric: 1.25, topPause: 0.7 })

function arm(side: Side, a: ReturnType<Barbell['anchors']>) {
  return hold(side === 'l' ? a.gripL : a.gripR, side, { thumb: 'in', pole: [0.3, -1, -0.45], poleSpace: 'body', wristFlex: -6 })
}

export const barbellBackSquat = defineClip({
  id: 'barbell-back-squat',
  expect: [
    { joint: 'kneeFlex', at: 'start', min: 0, max: 10, source: ['cues'], note: 'top: standing tall' },
    { joint: 'thighIncline', at: 'end', min: 88, max: 100, source: ['cues', 'decision29', 'squatDepth'], note: 'parallel (decision 29): hip crease level with or slightly below the top of the knee' },
    { joint: 'kneeFlex', at: 'end', min: 100, max: 125, source: ['squatDepth', 'escamilla2001'], note: 'knee flexion at parallel, 100–125° depending on the definition' },
    { joint: 'trunkIncline', at: 'end', min: 30, max: 50, source: ['glassbrook2017'], note: 'high-bar trunk lean at parallel, about 35–45° from vertical' },
    { joint: 'hipFlex', at: 'all', min: -10, max: 125, source: ['aaos1965', 'roach1991'], note: 'hip (femur on pelvis) within the 120–125° flexion norm' },
    { path: 'midfoot', prop: 'bar', anchor: 'center', max: 0.05, source: ['cues'], note: 'the bar travels in a vertical line over the mid-foot' },
  ],
  title: 'Barbell back squat',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 32, elevationDeg: 12, zoom: 1.05 }, // front three-quarter: depth, knees over toes, bar on the back (a pure side view hides the body behind the plates)
  phases: timing.phases,
  muscles: { primary: ['quads', 'glutes'], secondary: ['adductors', 'hamstrings', 'lower-back', 'abs'] },
  props: { rack, bar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = standing, 1 = bottom
    const base = trunk(p, mix(Y_TOP, Y_BOTTOM, p), pelvisZ(p))
    const c = barOf(base)
    const a = bar.anchors({ center: c })
    return {
      pose: { ...base, legs: LEGS, arms: { l: arm('l', a), r: arm('r', a) } },
      props: { bar: { center: c } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for tests / docs. */
export const backSquatSetup = { PITCH_TOP, Y_TOP, Y_BOTTOM, BAR_TOP, BAR_BOTTOM, MIDFOOT_Z }
