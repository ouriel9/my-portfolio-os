/**
 * Seated cable row (V-handle, low-row station).
 *
 * Seated facing the stack, feet on the inclined plates, knees softly bent and
 * fixed. Neutral close grip on the V-handle (palms facing, thumbs up).
 * Start (stretch): arms long along the cable, shoulder blades reaching
 * forward, trunk hinged ~12° forward from the hips with a neutral spine.
 * Pull: the trunk comes back to upright about the hips (~15°, finished early),
 * the shoulder blades retract and depress, the elbows travel close to the
 * sides and finish behind the trunk with the handle at the upper abdomen.
 * Squeeze, then a controlled return with a slight forward reach — the hinge is
 * at the hips, the spine never rounds.
 *
 * The handle path is a straight line at constant height (upper abdomen, ~28 cm
 * above the seat; the cable rises a few degrees from the low pulley); the
 * pelvis rolls over the sit bones (root height solved so they stay on the seat).
 * At the stretch the elbows are ~7° short of locked; at the finish the handle
 * is ~3 cm off the upper abdomen (the fists touch it), the elbows sit behind
 * the back line (~107° flexion, ~19° abduction) and the forearms hug the sides
 * of the trunk with ~0.5 cm of clearance (wrists curled ~15° around the grips).
 */
import { SeatedRowStation } from '../props/seated-row-station'
import { type GripArmSpec, type PoseSpec } from '../rig/pose'
import { clamp01, smoothstep } from '../rig/math'
import { SIT_DEPTH } from '../rig/proportions'
import { type V3, DEG, mix, normalize } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const row = new SeatedRowStation({ attachment: 'v-handle' })

const timing = rep({
  first: 'concentric',
  concentric: 1.05,
  bottomPause: 0.8,
  eccentric: 2.0,
  topPause: 0.7,
  labels: { concentric: 'pull', bottom: 'squeeze', eccentric: 'forward', top: 'stretch' },
})

const SEAT = row.anchors({}).seat.p
/** The lifter sits ~4.5 cm behind the fitted hip so the knees stay only softly bent. */
const HIP = row.w(row.hipLocal)
const HIP_Z = HIP[2] - 0.045

/** Pelvis centre for a trunk pitch: the sit bones stay on the seat as the pelvis rolls. */
function rootAt(pitch: number): V3 {
  const a = pitch * DEG
  // sit-bone point in the pelvis frame: (0, −SIT_DEPTH, −0.035), rotated by the pitch about x
  const dy = -SIT_DEPTH * Math.cos(a) + 0.035 * Math.sin(a)
  return [HIP[0], SEAT[1] - dy - 0.003, HIP_Z]
}

const UP_PLATE = row.plateUp
const N_PLATE = row.wd(row.plateNormal)
const LEGS = {
  l: { plant: row.footPlant(0.12, 0.0), normal: N_PLATE, toe: UP_PLATE },
  r: { plant: row.footPlant(-0.12, 0.0), normal: N_PLATE, toe: UP_PLATE },
}

// handle path: straight, at constant height — the upper abdomen (≈ 28 cm above the seat)
const Y_HANDLE = row.pulley[1] + 0.08
const Z_START = HIP_Z + 0.75 // arms long: elbows ~7° short of locked
const Z_END = HIP_Z + 0.12 // handle centre ~3 cm off the abdomen: the fists touch it
/** Handle tilt: thumbs up and slightly forward at the stretch, upright at the abdomen. */
const handleUp = (p: number): V3 => normalize([0, 1, mix(0.35, 0.05, p)])
// the cable is already taut at the stretch: the stack hangs ~2.5 cm above its pins and rises through the whole pull
row.tautAt({ center: [0, Y_HANDLE, Z_START], up: handleUp(0) })

function body(p: number): PoseSpec {
  const trunk = smoothstep(clamp01(p / 0.6)) // the hinge finishes early in the pull …
  const blades = smoothstep(clamp01((p - 0.1) / 0.9)) // … the shoulder blades squeeze through the end
  const pitch = mix(12, -3, trunk)
  const sc = { protraction: mix(0.75, -0.9, blades), elevation: mix(0.05, -0.4, blades) }
  return {
    root: { pos: rootAt(pitch), pitch },
    spine: { flex: mix(2, -3, trunk) },
    neck: { flex: mix(4, 0, trunk) },
    scapula: { l: sc, r: sc },
    legs: LEGS,
  }
}

function grip(a: { p: V3; axis?: V3 }, p: number): GripArmSpec {
  return {
    grip: a.p,
    thumb: a.axis!,
    // elbows a little out at the finish so the forearms pass around the trunk, not through it
    pole: [mix(0.35, 0.8, p), -0.6, -1],
    poleSpace: 'body',
    wristFlex: mix(2, 15, p),
  }
}

export const seatedCableRow = defineClip({
  id: 'seated-cable-row',
  expect: [
    { joint: 'kneeFlex', at: 'all', min: 20, max: 30, source: ['cues'], note: 'knees bent 20–30° and fixed for the set' },
    { joint: 'trunkThigh', at: 'range', min: 10, max: 20, source: ['cues'], note: 'the torso moves about 15° at the hips, not 45°' },
    { joint: 'trunkIncline', at: 'end', min: 0, max: 10, source: ['cues'], note: 'end of the pull: torso upright or just past vertical' },
    { joint: 'elbowFlex', at: 'start', min: 0, max: 15, source: ['cues'], note: 'stretch: arms straight' },
    { joint: 'shoulderFlex', at: 'end', min: -60, max: -10, source: ['cues', 'aaos1965'], note: 'end of the pull: elbows past the torso, within the 60° extension norm' },
    { joint: 'clavicleProtraction', at: 'start', min: 5, max: 20, source: ['cues', 'scJoint'], note: 'stretch: shoulder blades glide forward' },
    { joint: 'clavicleProtraction', at: 'end', min: -20, max: -10, source: ['cues', 'scJoint'], note: 'end of the pull: shoulder blades squeezed back' },
  ],
  title: 'Seated cable row',
  durationSec: timing.durationSec,
  // frame the lifter, handle and cable (the tall stack tower would otherwise shrink the figure to ~45 % of the view)
  camera: { azimuthDeg: 66, elevationDeg: 14, fit: 'figure', zoom: 0.92 },
  phases: timing.phases,
  muscles: { primary: ['lats', 'upper-back'], secondary: ['rear-delts', 'traps', 'biceps', 'brachialis', 'forearms', 'lower-back'] },
  props: { row },
  contacts: [
    { landmark: 'lGrip', prop: 'row', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'row', anchor: 'gripR' },
    { landmark: 'sitBones', prop: 'row', anchor: 'seat', mode: 'surface' },
    { landmark: 'lSole', prop: 'row', anchor: 'footPlate', mode: 'surface' },
    { landmark: 'rSole', prop: 'row', anchor: 'footPlate', mode: 'surface' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = stretched forward, 1 = handle at the abdomen
    const center: V3 = [0, Y_HANDLE, mix(Z_START, Z_END, p)]
    // the grips tilt a little with the forearms (thumbs up and slightly forward at the stretch)
    const up = handleUp(p)
    const a = row.anchors({ center, up })
    return {
      pose: { ...body(p), arms: { l: grip(a.gripL, p), r: grip(a.gripR, p) } },
      props: { row: { center, up } },
      effort: timing.effort(t),
    }
  },
})
