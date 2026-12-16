/**
 * Bulgarian split squat with dumbbells — LEFT leg working (left foot in
 * front, right foot laces-down on a flat bench behind).
 *
 * Set-up is solved at module load:
 *   - the rear shoe lies with its laces flat on the bench pad; its world
 *     orientation is fixed and the ankle angle is re-solved every frame from
 *     the shin, so the foot rolls on the pad instead of sliding,
 *   - the stride (front foot to bench) and the bottom position are solved
 *     together: front thigh about parallel, front shin ~18° forward (the
 *     default stance, about one leg length from the bench), rear knee ~5 cm
 *     above the floor,
 *   - the body drops almost vertically, the torso leans a little more at the
 *     bottom, the front knee tracks over the toes and the heel stays down,
 *   - the arms hang straight (FK, vertical in the world) and the dumbbells
 *     simply follow the fists, palms facing the body.
 */
import { Bench, Dumbbell } from '../props'
import { type ArmSpec, type PoseSpec, type Side, type SolvedPose, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import { DEG, signedAngle, toWorld } from '../rig/math'
import { LEG_PROFILE, THIGH, sampleLimb } from '../rig/proportions'
import { type V3, add, mix, scale, solve1d } from './helpers'
import { legResidual, newton } from './conventional-deadlift'
import { rep } from './timing'
import { defineClip } from './types'

/* ── rear foot on the bench ── */
const FOOT_X = 0.09 // feet ~18 cm apart side to side (not on a tightrope)
const PAD_TOP = Bench.PAD_TOP
/**
 * Laces-down shoe: the laces line of the shoe (foot-local z 0.07 → 0.18) is
 * ~14.8° off the sole, so with the laces flat on the pad the toes point back
 * and 14.8° down. The foot rolls about the toe end of the laces (PIVOT): flat
 * on the pad at the bottom, ankle lifted a little at the top (where the shin
 * is near horizontal) so the ankle never over-points.
 */
const PSI = Math.atan2(0.029, 0.11)
const PIVOT_LOCAL: V3 = [0, -0.042, 0.205]
function rearFoot(pivotZ: number, beta: number): { ankle: V3; toe: V3 } {
  const a = PSI + beta * DEG
  const zf: V3 = [0, -Math.sin(a), -Math.cos(a)] // toes: back and down
  const yf: V3 = [0, -Math.cos(a), Math.sin(a)] // sole normal: the sole faces up
  const P: V3 = [-FOOT_X, PAD_TOP - 0.003, pivotZ] // 3 mm into the padding
  return { ankle: add(add(P, scale(yf, -PIVOT_LOCAL[1])), scale(zf, -PIVOT_LOCAL[2])), toe: zf }
}

/* ── front foot ── */
const FRONT_TOE_OUT = 6
const FRONT_TOE: V3 = [Math.sin(FRONT_TOE_OUT * DEG), 0, Math.cos(FRONT_TOE_OUT * DEG)]
const FRONT_PLANT: V3 = [FOOT_X, 0, 0]

/* ── trunk ── */
const PITCH_TOP = 9
const PITCH_BOTTOM = 21 // slight forward lean at the bottom
const REAR_POLE: V3 = [0, -1, 0.25] // rear knee drops toward the floor

function trunk(p: number, y: number, z: number): PoseSpec {
  return {
    root: { pos: [0, y, z], pitch: mix(PITCH_TOP, PITCH_BOTTOM, p) },
    spine: { flex: -2 },
    neck: { flex: mix(-4, -10, p) }, // head in line, eyes ahead
    scapula: { l: { elevation: -0.25, protraction: -0.2 }, r: { elevation: -0.25, protraction: -0.2 } }, // dumbbells pull down, shoulders set
  }
}

function legs(rearAnkle: V3, rearFlex: number) {
  return {
    l: { plant: FRONT_PLANT, toe: FRONT_TOE, pole: [Math.sin(FRONT_TOE_OUT * 1.6 * DEG), 0, 1] as V3 },
    r: { ankle: rearAnkle, ankleFlex: rearFlex, pole: REAR_POLE },
  }
}

/** Pose with the rear shoe oriented on the pad (ankle angle re-solved from the shin). */
function legPose(p: number, y: number, z: number, pivotZ: number, beta: number): { pose: PoseSpec; s: SolvedPose } {
  const foot = rearFoot(pivotZ, beta)
  const f = solvePose({ ...trunk(p, y, z), legs: legs(foot.ankle, 0) }).frames.rFoot
  const flex = -signedAngle(f.z, foot.toe, f.x) / DEG
  const pose = { ...trunk(p, y, z), legs: legs(foot.ankle, flex) }
  return { pose, s: solvePose(pose) }
}

/** Lowest point of the rear knee / upper shin surface. */
function rearKneeLow(s: SolvedPose): number {
  let lo = landmark(s, 'rKneeFront')[1]
  for (let y = 0; y <= 0.16; y += 0.02) {
    const st = sampleLimb(LEG_PROFILE, THIGH + y)
    lo = Math.min(lo, toWorld(s.frames.rShank, [0, y, (st.ap ?? 0) + st.rap])[1])
  }
  return lo
}

// ── bottom + stride: front thigh ~parallel (hip 3 cm above the knee), front shin 18° forward,
//    rear knee 5 cm off the floor. Unknowns: pelvis y, pelvis z, rear-foot position on the pad.
const BOTTOM = (() => {
  const [y, z, pz] = newton(
    ([y, z, pz]) => {
      const { s } = legPose(1, y, z, pz, 0)
      const J = s.joints
      const shinFwd = Math.atan2(J.lKnee[2] - J.lAnkle[2], J.lKnee[1] - J.lAnkle[1]) / DEG
      return [J.lHip[1] - J.lKnee[1] - 0.03, rearKneeLow(s) - 0.05, (shinFwd - 18) * 0.01]
    },
    [0.5, -0.3, -0.85],
    40,
  )
  return { y, z, pivotZ: pz }
})()
// top: front knee ~8°, the body rises almost straight up (hips drift back 2 cm)
const TOP_Z = BOTTOM.z - 0.02
const TOP_Y = solve1d((y) => legResidual(legPose(0, y, TOP_Z, BOTTOM.pivotZ, 0).s, 'l', FRONT_PLANT, 8), 0.7, 0.95)
// at the top the rear shin is near horizontal: lift the ankle (roll on the toes) to keep it at ~50° plantar flexion
const BETA_TOP = solve1d((b) => legPose(0, TOP_Y, TOP_Z, BOTTOM.pivotZ, b).s.angles.rAnkle + 50, 0, 40)
/** Rear-foot roll: ankle lifted at the top, laces flat on the pad from mid-descent to the bottom. */
const betaAt = (p: number) => BETA_TOP * (1 - p) * (1 - p)

/* ── bench: seat end toward the lifter; the pad ends under the laces, the ankle hangs just past it ── */
const bench = new Bench({ position: [-FOOT_X, 0, BOTTOM.pivotZ + 0.15 - 0.342] })

/* ── dumbbells: arms hang straight down (FK, compensating the torso lean), palms in ── */
const dbL = new Dumbbell()
const dbR = new Dumbbell()
function hangingArm(lean: number): ArmSpec {
  return { fk: { flex: lean, abduct: 9, rotate: 0, elbow: 6 }, pronation: 0, hand: 'grip' }
}

const timing = rep({ first: 'eccentric', eccentric: 2.5, bottomPause: 0.7, concentric: 1.1, topPause: 0.4 })

export const bulgarianSplitSquat = defineClip({
  id: 'bulgarian-split-squat',
  expect: [
    { joint: 'trunkIncline', at: 'start', min: 5, max: 15, source: ['cues'], note: 'a light lean of about 10° at the top' },
    { joint: 'trunkIncline', at: 'end', min: 15, max: 25, source: ['cues'], note: 'the lean grows to about 20° at the bottom' },
    { joint: 'thighIncline', at: 'end', min: 85, max: 100, source: ['cues'], note: 'front thigh about parallel to the floor at the bottom' },
    { joint: 'kneeFlex', at: 'start', min: 0, max: 10, source: ['cues'], note: 'top: front leg straight' },
  ],
  title: 'Bulgarian split squat (left leg)',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 58, elevationDeg: 10, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['quads', 'glutes'], secondary: ['adductors', 'abductors', 'hamstrings'] },
  props: { bench, dbL, dbR },
  contacts: [
    { landmark: 'lGrip', prop: 'dbL', anchor: 'grip' },
    { landmark: 'rGrip', prop: 'dbR', anchor: 'grip' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = top, 1 = bottom
    const { pose: lp, s: ls } = legPose(p, mix(TOP_Y, BOTTOM.y, p), mix(TOP_Z, BOTTOM.z, p), BOTTOM.pivotZ, betaAt(p))
    const th = ls.frames.thorax.y
    const lean = Math.atan2(th[2], th[1]) / DEG
    const pose: PoseSpec = { ...lp, arms: { l: hangingArm(lean), r: hangingArm(lean) } }
    const s = solvePose(pose)
    const thumb = (side: Side) => (side === 'l' ? scale(s.frames.lHand.x, -1) : s.frames.rHand.x)
    return {
      pose,
      props: { dbL: { center: s.joints.lGrip, axis: thumb('l') }, dbR: { center: s.joints.rGrip, axis: thumb('r') } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for tests / docs. */
export const splitSquatSetup = { BOTTOM, TOP_Y, TOP_Z, BETA_TOP }
