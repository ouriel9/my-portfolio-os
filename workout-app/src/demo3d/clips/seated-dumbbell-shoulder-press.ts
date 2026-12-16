/**
 * Seated dumbbell shoulder press — adjustable bench with the back set
 * near-upright (85°), flat seat.
 *
 *   - glutes against the base of the backrest, upper back and head on the
 *     pad, no lumbar arch (ribs down), feet flat and wider than the hips,
 *   - bottom: upper arms ~28° below horizontal and ~25° forward of the
 *     shoulder line (scapular plane), elbows ~115°, forearms vertical,
 *     palms forward, handles in one left-right line at about ear height
 *     (with vertical forearms, a horizontal upper arm would leave the
 *     dumbbells above the head — a shortened rep),
 *   - press up and slightly in along an arc to soft lockout with the
 *     dumbbells over the shoulder joints, ~10 cm apart; slow return,
 *   - shoulder blades: set (down and relaxed, not pinned) at the bottom; as
 *     the arms go overhead they rotate upward and rise a little with the
 *     arms (no bench-press pinch at lockout, no shrug to the ears).
 */
import { Bench, Dumbbell } from '../props'
import { type GripArmSpec, type Side, solvePose } from '../rig/pose'
import { FOREARM, GRIP_OFFSET, UPPER_ARM } from '../rig/proportions'
import { clamp01, dirToWorld, smoothstep } from '../rig/math'
import { type V3, add, addScaled, bezier2, lerp, mix, solve1d } from './helpers'
import { settleSupine } from './b1-bench-body'
import { rep } from './timing'
import { defineClip } from './types'

const bench = new Bench({ position: [0, 0, 0], angle: 85, seatAngle: 0 })
const dbL = new Dumbbell()
const dbR = new Dumbbell()

// ── body: seated in the crease, back and head on the pad, no arch
/** Bottom: shoulder blades set, down and relaxed, not pinned back. */
const SCAP_BOTTOM = { elevation: -0.1, protraction: -0.1 }
/**
 * Lockout: upward rotation with the arms overhead; the rig adds ~2.8 cm of rise for the rotation
 * itself, this adds the slight reach (~1.5 cm) and lets the blades come off the pinch (protraction 0).
 */
const SCAP_TOP = { elevation: 0.3, protraction: 0 }
/** p: 1 = dumbbells at ear height, 0 = lockout; the blades move in the upper half of the press. */
function scapAt(p: number) {
  const k = smoothstep(clamp01((0.75 - p) / 0.65))
  const sc = { elevation: mix(SCAP_BOTTOM.elevation, SCAP_TOP.elevation, k), protraction: mix(SCAP_BOTTOM.protraction, SCAP_TOP.protraction, k) }
  return { l: sc, r: sc }
}
const { BASE, solved } = settleSupine(bench, { tilt: 0, seat: true, scap: SCAP_BOTTOM })
const TH = solved.frames.thorax

// ── bottom: elbow from the scapular-plane upper arm, forearm vertical, palm forward
const ABD = 62 * (Math.PI / 180) // from arm-down: upper arm ~28° below horizontal, dumbbells about ear height
const FWD = 25 * (Math.PI / 180) // forward of the frontal plane
function bottomGrip(side: Side): V3 {
  const sx = side === 'l' ? 1 : -1
  const sh = side === 'l' ? solved.joints.lShoulder : solved.joints.rShoulder
  const dLocal: V3 = [sx * Math.sin(ABD) * Math.cos(FWD), -Math.cos(ABD), Math.sin(ABD) * Math.sin(FWD)]
  const elbow = addScaled(sh, dirToWorld(TH, dLocal), UPPER_ARM)
  const up: V3 = [0, 1, 0]
  const wrist = addScaled(elbow, up, FOREARM)
  // fingers up, palm facing forward (world +Z)
  return add(wrist, [0, GRIP_OFFSET[1], GRIP_OFFSET[2]])
}
const B_L = bottomGrip('l')

// ── top: over the shoulder joints, inner heads ~10 cm apart, elbows ~8°
const TOP_X = 0.05 + 0.134
const shL = solved.joints.lShoulder
const THUMB_L: V3 = [-1, 0, 0] // palms forward: thumbs point to the midline
const THUMB_R: V3 = [1, 0, 0]

function arm(side: Side, g: V3, p: number): GripArmSpec {
  const sx = side === 'l' ? 1 : -1
  // elbow below the hand at the bottom → out/back as the arm straightens overhead
  const off = lerp([sx * 0.55, -0.05, -0.2], [sx * 0.04, -0.5, -0.02], Math.pow(p, 0.8))
  return { grip: g, thumb: side === 'l' ? THUMB_L : THUMB_R, wristFlex: mix(-4, -10, p), poleTarget: add(g, off) }
}
const mirror = (v: V3): V3 => [-v[0], v[1], v[2]]
const TOP_Z = shL[2] + 0.015
const TOP_Y = solve1d((y) => {
  const g: V3 = [TOP_X, y, TOP_Z]
  return solvePose({ ...BASE, scapula: scapAt(0), arms: { l: arm('l', g, 0), r: arm('r', mirror(g), 0) } }).angles.lElbow - 8
}, shL[1] + 0.3, shL[1] + 0.8)
const T_L: V3 = [TOP_X, TOP_Y, TOP_Z]
// arc: rise mostly vertically first, converge over the head near lockout
const C_L: V3 = [B_L[0] - 0.02, mix(B_L[1], TOP_Y, 0.7), mix(B_L[2], TOP_Z, 0.5)]

const hip = solved.joints.pelvis
const FEET = {
  l: { plant: [0.25, 0, hip[2] + 0.46] as V3, toe: [0.4, 0, 1] as V3 },
  r: { plant: [-0.25, 0, hip[2] + 0.46] as V3, toe: [-0.4, 0, 1] as V3 },
}

const timing = rep({ first: 'concentric', concentric: 1.1, bottomPause: 0.35, eccentric: 2.4, topPause: 0.35, labels: { concentric: 'push', eccentric: 'down' } })

export const seatedDumbbellShoulderPress = defineClip({
  id: 'seated-dumbbell-shoulder-press',
  expect: [
    { joint: 'trunkIncline', at: 'all', min: 0, max: 15, source: ['cues'], note: 'backrest almost upright, 75–90° from flat' },
    { joint: 'forearmFrontal', at: 'start', min: 0, max: 10, source: ['cues'], note: 'bottom: forearms vertical, each dumbbell right above its elbow' },
    { joint: 'forearmSagittal', at: 'start', min: 0, max: 10, source: ['cues'], note: 'bottom: forearms vertical, each dumbbell right above its elbow' },
    { joint: 'shoulderHoriz', at: 'start', min: 60, max: 70, source: ['cues'], note: 'elbows about 20–30° forward of the shoulder line' },
    { joint: 'shoulderElev', at: 'end', min: 160, max: 180, source: ['cues', 'aaos1965'], note: 'top: arms straight overhead (shoulder elevation norm 180°)' },
    { joint: 'elbowFlex', at: 'end', min: 0, max: 15, source: ['cues'], note: 'top: arms straight' },
    { joint: 'clavicleProtraction', at: 'end', min: -5, max: 5, source: ['cues', 'scJoint'], note: 'top: the shoulder blades rotate up with the arms, not held pinched back' },
  ],
  title: 'Seated dumbbell shoulder press',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 32, elevationDeg: 8, zoom: 0.97 }, // 1.05 cropped the feet in the front preset
  phases: timing.phases,
  muscles: { primary: ['front-delts'], secondary: ['side-delts', 'triceps', 'upper-chest', 'traps'] },
  props: { bench, dbL, dbR },
  contacts: [
    { landmark: 'lGrip', prop: 'dbL', anchor: 'grip' },
    { landmark: 'rGrip', prop: 'dbR', anchor: 'grip' },
    { landmark: 'sitBones', prop: 'bench', anchor: 'seatPad', mode: 'surface' },
    { landmark: 'upperBack', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'headBack', prop: 'bench', anchor: 'backPad', mode: 'surface', tolerance: 0.025 },
  ],
  frame(t) {
    const p = 1 - timing.progress(t) // 1 = dumbbells at ear height, 0 = lockout
    const gl = bezier2(T_L, C_L, B_L, p)
    const gr = mirror(gl)
    return {
      pose: { ...BASE, scapula: scapAt(p), arms: { l: arm('l', gl, p), r: arm('r', gr, p) }, legs: FEET },
      props: { dbL: { center: gl, axis: THUMB_L }, dbR: { center: gr, axis: THUMB_R } },
      effort: timing.effort(t),
    }
  },
})

