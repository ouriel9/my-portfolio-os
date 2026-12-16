/**
 * Dumbbell lateral raise (standing, scapular plane).
 *
 * Setup: feet hip-width, knees soft (~7°), a slight hip hinge (~10° forward
 * lean) with a neutral spine, shoulders down. Dumbbells hang beside / just in
 * front of the thighs (clear of them), palms facing in, elbows bent ~15°.
 *
 * Movement: the shoulders only. The arms rise in the scapular plane (30°
 * forward of a pure side raise) until the upper arms are parallel to the
 * floor; the elbow bend stays fixed, the elbows lead (the hands end ~3 cm
 * under the elbows), palms end facing down with the handles level — front and
 * back ends at one height, never "pouring": in the 30° plane with the 10° lean
 * that takes ~12° of external rotation (ROT_TOP). 1 s pause at the top, 2 s lowering, no rest at the sides.
 *
 * Arms: pass 1 solves FK arms (elevation in a fixed plane → shoulder flex /
 * abduction) for the elbow and wrist; pass 2 re-poses them as reach arms with
 * an explicit palm that rotates WITH the humerus (FK's own palm is defined
 * relative to the body midline, which is ill-posed once the arm is abducted).
 * The dumbbells follow the fists (body drives the props).
 */
import { Dumbbell } from '../props'
import { type ArmSpec, type PoseSpec, type Side, bodyToWorld, solvePose, thumbDir } from '../rig/pose'
import { type V3, DEG, cross, mix, rotateAxis, solve1d } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const dbL = new Dumbbell()
const dbR = new Dumbbell()

const timing = rep({
  first: 'concentric',
  concentric: 1.05,
  bottomPause: 0.9,
  eccentric: 2.1,
  labels: { concentric: 'up', eccentric: 'down', bottom: 'hold' },
})

const LEAN = 10 // hip hinge, degrees
const PLANE = 30 // scapular plane, degrees forward of the frontal plane
const ELBOW = 15 // fixed elbow bend
const E0 = 15 // start elevation (hands just clear of the thighs)
const ROT_TOP = -12 // a little external rotation at the top keeps the dumbbell level (front and back ends at one height) in the 30° plane with the 10° lean

const BODY: PoseSpec = {
  root: { pos: [0, 0.94, -0.035], pitch: LEAN },
  spine: { flex: 0 },
  neck: { flex: -4 },
  legs: {
    l: { plant: [0.12, 0, 0.0], toe: [0.16, 0, 1] },
    r: { plant: [-0.12, 0, 0.0], toe: [-0.16, 0, 1] },
  },
}

/** Elevation `e` in a plane `plane`° forward of the frontal plane → FK flex / abduct. */
function planeToFk(e: number, plane: number) {
  const se = Math.sin(e * DEG)
  const flex = Math.asin(se * Math.sin(plane * DEG)) / DEG
  const abduct = Math.atan2(se * Math.cos(plane * DEG), Math.cos(e * DEG)) / DEG
  return { flex, abduct }
}

/** Upper-arm direction and olecranon ("back") direction in FK body space (x = outward). */
function humerus(flex: number, abduct: number, rotate: number) {
  let d: V3 = [0, -1, 0]
  d = rotateAxis(d, [1, 0, 0], -flex * DEG)
  d = rotateAxis(d, [0, 0, 1], abduct * DEG)
  let back: V3 = [0, 0, -1]
  back = rotateAxis(back, [1, 0, 0], -flex * DEG)
  back = rotateAxis(back, [0, 0, 1], abduct * DEG)
  back = rotateAxis(back, d, rotate * DEG)
  return { d, back }
}

function scapula(p: number) {
  return { elevation: mix(-0.2, -0.05, p), protraction: mix(0.05, -0.05, p) }
}

function fkArm(e: number, rotate: number): ArmSpec {
  const { flex, abduct } = planeToFk(e, PLANE)
  return { fk: { flex, abduct, rotate, elbow: ELBOW }, hand: 'grip' }
}

// top elevation: upper arms parallel to the floor (elbow level with the shoulder)
const E1 = solve1d((e) => {
  const s = solvePose({ ...BODY, scapula: { l: scapula(1), r: scapula(1) }, arms: { l: fkArm(e, ROT_TOP), r: fkArm(e, ROT_TOP) } })
  return s.joints.lElbow[1] - s.joints.lShoulder[1]
}, 60, 110)

export const dumbbellLateralRaise = defineClip({
  id: 'dumbbell-lateral-raise',
  expect: [
    { joint: 'upperArmIncline', at: 'end', min: 80, max: 95, source: ['cues'], note: 'stop when the upper arms are parallel to the floor' },
    { joint: 'shoulderHoriz', at: 'end', min: 60, max: 70, source: ['cues'], note: 'arms about 20–30° forward of the body line' },
    { joint: 'elbowFlex', at: 'all', min: 10, max: 20, source: ['cues'], note: 'a fixed elbow bend of about 15°' },
    { joint: 'trunkIncline', at: 'all', min: 5, max: 15, source: ['cues'], note: 'a slight forward hinge, about 10°' },
  ],
  title: 'Dumbbell lateral raise',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 28, elevationDeg: 16, fit: 'figure', zoom: 1.0 },
  phases: timing.phases,
  muscles: { primary: ['side-delts'], secondary: ['front-delts', 'traps'] },
  props: { dbL, dbR },
  contacts: [
    { landmark: 'lGrip', prop: 'dbL', anchor: 'grip' },
    { landmark: 'rGrip', prop: 'dbR', anchor: 'grip' },
  ],
  frame(t) {
    const p = timing.progress(t)
    const e = mix(E0, E1, p)
    const rotate = mix(0, ROT_TOP, p * p)
    const base: PoseSpec = { ...BODY, scapula: { l: scapula(p), r: scapula(p) } }
    // pass 1: FK for the elbow / wrist positions
    const fk = solvePose({ ...base, arms: { l: fkArm(e, rotate), r: fkArm(e, rotate) } })
    const { flex, abduct } = planeToFk(e, PLANE)
    const h = humerus(flex, abduct, rotate)
    // pass 2: same wrist, palm carried with the humerus (medial at the sides → down at the top)
    const arm = (side: Side): ArmSpec => ({
      wrist: side === 'l' ? fk.joints.lWrist : fk.joints.rWrist,
      palm: bodyToWorld(fk.frames.thorax, side, cross(h.back, h.d)),
      pole: bodyToWorld(fk.frames.thorax, side, h.back),
      hand: 'grip',
    })
    const pose: PoseSpec = { ...base, arms: { l: arm('l'), r: arm('r') } }
    const s = solvePose(pose)
    const db = (side: Side) => ({
      center: side === 'l' ? s.joints.lGrip : s.joints.rGrip,
      axis: thumbDir(side === 'l' ? s.frames.lHand : s.frames.rHand, side) as V3,
    })
    return { pose, props: { dbL: db('l'), dbR: db('r') }, effort: timing.effort(t) }
  },
})

/** Exposed for tests / docs. */
export const lateralRaiseSetup = { E0, E1, PLANE, ELBOW, LEAN }
