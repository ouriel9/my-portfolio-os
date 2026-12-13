/**
 * Barbell hip thrust — flat bench used sideways, padded bar across the hips.
 *
 *   - the lower tips of the shoulder blades rest on the bench's long edge and
 *     the torso PIVOTS about that edge (the bench never moves),
 *   - feet flat, ~shoulder width, toes out ~15°, placed so the shins are
 *     vertical at lockout; knees track the toes,
 *   - top: torso and thighs in one line, ~parallel to the floor, knees ~90°,
 *     ribs down / pelvis slightly tucked, chin tucked (gaze toward the knees),
 *   - bottom: hips ~30 cm lower, the 45 cm plates just off the floor,
 *   - the bar (in a foam pad) sits in the hip crease and rises with the hips;
 *     the hands steady it just outside the hips.
 */
import { Barbell } from '../props'
import { BarPad, ThrustBench } from '../props/hip-thrust'
import { type PoseSpec, type Side, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import { ANKLE_HEIGHT, SHANK, THIGH } from '../rig/proportions'
import { type V3, add, addScaled, dot, mix, normalize, scale, solve1d, sub, thumbOnBar } from './helpers'
import { torsoSurface } from './b1-bench-body'
import { rep } from './timing'
import { defineClip } from './types'

// bench along world X, its user-facing long edge toward +Z; lifter centred on the back pad
const bench = new ThrustBench({ position: [0.45, 0, -0.36], yaw: 90, edgeAlong: -0.45 })
const EDGE = bench.edgeCenter()
const bar = new Barbell({ plates: [20], gripHalfWidth: 0.27 })
const pad = new BarPad()
const BAR_AXIS: V3 = [1, 0, 0]
const PLATE_R = bar.plateRadius

const SCAP_R = 0.375 // back point on the edge: lower tips of the shoulder blades
const SINK = 0.006

/** Torso pitched `a` degrees (head end up, toward the bench) with the blade tips on the edge. */
function torso(a: number, tuck: number): PoseSpec {
  const r = (a * Math.PI) / 180
  const up: V3 = [0, Math.sin(r), -Math.cos(r)]
  const fwd: V3 = [0, Math.cos(r), Math.sin(r)]
  const spec: PoseSpec = {
    root: { pos: [0, 0, 0], forward: fwd, up },
    // ribs down + slight posterior pelvic tilt at lockout (no lumbar arch)
    spine: { flex: 3 + 4 * tuck, lumbar: { flex: 2 * tuck } },
    neck: { flex: 30 }, // chin tucked: gaze toward the knees
    scapula: { l: { elevation: 0.05, protraction: -0.25 }, r: { elevation: 0.05, protraction: -0.25 } },
  }
  const s0 = solvePose(spec)
  const back = torsoSurface(s0, SCAP_R, -1)
  // contact: back surface point sits on the rounded edge (radius) along the body's forward axis
  const want = addScaled(EDGE, s0.frames.thorax.z, ThrustBench.EDGE_R - SINK)
  const shift = sub(want, back)
  return { ...spec, root: { ...spec.root, pos: add(spec.root.pos, shift) } }
}

/** Bar centre for a torso pose: in the hip crease, on top of the foam pad. */
function barCenter(s: ReturnType<typeof solvePose>): V3 {
  return addScaled(landmark(s, 'hipFront'), s.frames.pelvis.z, pad.radius - 0.008)
}

// ── top: torso-thigh line straight with the shins vertical → solve the torso angle and foot spot
const STANCE = 0.17
const TOE_OUT = 15 * (Math.PI / 180)
function feetFor(top: PoseSpec): number {
  const s = solvePose(top)
  const hip = s.joints.lHip
  const dx = STANCE - hip[0]
  const dy = hip[1] - (ANKLE_HEIGHT + SHANK)
  return hip[2] + Math.sqrt(Math.max(0, THIGH * THIGH - dx * dx - dy * dy))
}
function hipExtensionAt(a: number): number {
  const top = torso(a, 1)
  const zf = feetFor(top)
  const s = solvePose(top)
  const knee: V3 = [STANCE, ANKLE_HEIGHT + SHANK, zf]
  const thigh = normalize(sub(knee, s.joints.lHip))
  // angle between the thigh and the pelvis' "down" axis, + = extension (thigh toward the back side)
  const down = scale(s.frames.pelvis.y, -1)
  return (Math.atan2(dot(thigh, scale(s.frames.pelvis.z, -1)), dot(thigh, down)) * 180) / Math.PI
}
const A_TOP = solve1d((a) => hipExtensionAt(a) - 2, -10, 25) // ~2° extension: a straight line, glutes squeezed
const FOOT_Z = feetFor(torso(A_TOP, 1))

// ── bottom: hips lowered until the plates are ~1.5 cm off the floor
const A_BOT = solve1d((a) => barCenter(solvePose(torso(a, 0)))[1] - (PLATE_R + 0.05), A_TOP, 60)

const LEGS = {
  l: { plant: [STANCE, 0, FOOT_Z] as V3, toe: [Math.sin(TOE_OUT), 0, Math.cos(TOE_OUT)] as V3 },
  r: { plant: [-STANCE, 0, FOOT_Z] as V3, toe: [-Math.sin(TOE_OUT), 0, Math.cos(TOE_OUT)] as V3 },
}

function armSpec(side: Side, c: V3) {
  const sx = side === 'l' ? 1 : -1
  return {
    grip: add(c, scale(BAR_AXIS, sx * bar.gripHalfWidth)),
    thumb: thumbOnBar(BAR_AXIS, side, 'in'),
    wristFlex: 10,
    pole: [0.75, 0.1, -1] as V3, // elbows out and down toward the floor
    poleSpace: 'body' as const,
  }
}

const timing = rep({
  first: 'concentric',
  concentric: 1.0,
  bottomPause: 1.8, // ~2 s squeeze at lockout
  eccentric: 2.0,
  topPause: 0.3,
  labels: { concentric: 'up', eccentric: 'down', bottom: 'squeeze' },
})

export const barbellHipThrust = defineClip({
  id: 'barbell-hip-thrust',
  expect: [
    { joint: 'trunkThigh', at: 'end', min: -5, max: 5, source: ['cues'], note: 'top: shoulders, hips and knees in one straight line, never past it' },
    { joint: 'trunkIncline', at: 'end', min: 80, max: 100, source: ['cues'], note: 'top: the line shoulders–hips–knees about parallel to the floor' },
    { joint: 'kneeFlex', at: 'end', min: 80, max: 100, source: ['cues'], note: 'top: shins about vertical, knees bent about 90°' },
  ],
  title: 'Barbell hip thrust',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 78, elevationDeg: 10, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['glutes'], secondary: ['hamstrings', 'quads', 'adductors'] },
  props: { bench, bar, pad },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
    { landmark: 'hipFront', prop: 'pad', anchor: 'under', tolerance: 0.02 },
    { landmark: 'upperBack', prop: 'bench', anchor: 'edge', tolerance: 0.045 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = hips down, 1 = lockout
    const a = mix(A_BOT, A_TOP, p)
    const base = torso(a, p)
    const s = solvePose(base)
    const c = barCenter(s)
    const toward = scale(s.frames.pelvis.z, -1)
    return {
      pose: { ...base, legs: LEGS, arms: { l: armSpec('l', c), r: armSpec('r', c) } },
      props: { bar: { center: c, axis: BAR_AXIS }, pad: { center: c, axis: BAR_AXIS, toward } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for tests / docs. */
export const hipThrustSetup = { A_TOP, A_BOT, FOOT_Z, EDGE }
