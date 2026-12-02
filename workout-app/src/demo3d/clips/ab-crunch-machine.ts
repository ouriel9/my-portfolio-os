/**
 * Ab crunch machine (seated, handles beside the head, shins against the foot
 * rollers).
 *
 * The pelvis stays on the seat; the crunch is SPINAL flexion: the ribcage
 * curls down toward the pelvis (~42° of combined lumbar + thoracic flexion),
 * the head stays in line with the torso with the chin slightly tucked, and
 * the arms only hold on: the handles ride with the upper torso
 * (`machine.handles(flex)`), so the arms are fixed relative to the trunk.
 * The lower legs press forward into the rollers, feet flat.
 */
import { AbCrunch } from '../props'
import { type Side, solvePose } from '../rig/pose'
import { HIP_HALF_WIDTH, LEG_PROFILE, SHANK, THIGH, sampleLimb } from '../rig/proportions'
import { toWorld } from '../rig/math'
import { type V3, dist, hold, mix, solve1d } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const machine = new AbCrunch({ position: [0, 0, 0], seatHeight: 0.48 })

const timing = rep({
  first: 'concentric',
  concentric: 1.3,
  bottomPause: 1.0,
  eccentric: 2.3,
  topPause: 0.45,
  labels: { concentric: 'curl', eccentric: 'up', bottom: 'squeeze', top: 'stretch' },
})

const FLEX_TOP = 0 // upright, neutral spine
const FLEX_BOTTOM = 42 // ribs to hips

// ── feet: flat on the floor, lower shins resting against the front rollers
const ROLLER = { y: 0.22, z: 0.6, r: 0.045 } // AbCrunch roller axis (local)
const FOOT_X = HIP_HALF_WIDTH + 0.02
const hip = machine.hip
const feet = (z: number) => ({
  l: { plant: machine.w([FOOT_X, 0, z]), toe: machine.wd([0.12, 0, 1]) },
  r: { plant: machine.w([-FOOT_X, 0, z]), toe: machine.wd([-0.12, 0, 1]) },
})
/** Clearance between the front of the left shin and the roller surface. */
function shinGap(z: number): number {
  const s = solvePose({ root: { pos: hip }, legs: feet(z) })
  const roller = machine.w([FOOT_X, ROLLER.y, ROLLER.z])
  let best = Infinity
  for (let f = 0.3; f <= 0.95; f += 0.01) {
    const st = sampleLimb(LEG_PROFILE, THIGH + f * SHANK)
    const front = toWorld(s.frames.lShank, [0, f * SHANK, (st.ap ?? 0) + st.rap])
    best = Math.min(best, dist(front, roller) - ROLLER.r)
  }
  return best
}
const FOOT_Z = solve1d((z) => shinGap(z) - 0.002, 0.42, 0.6)
const LEGS = feet(FOOT_Z)

export const abCrunchMachine = defineClip({
  id: 'ab-crunch-machine',
  title: 'Ab crunch machine',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 66, elevationDeg: 12, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['abs'], secondary: ['obliques', 'hip-flexors'] },
  props: { machine },
  contacts: [
    { landmark: 'lGrip', prop: 'machine', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'machine', anchor: 'handleR' },
    { landmark: 'sitBones', prop: 'machine', anchor: 'seat', mode: 'surface' },
    { landmark: 'sacrum', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'upperBack', prop: 'machine', anchor: 'backrest', mode: 'surface', during: [0.95, 1] },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = upright, 1 = fully curled
    const flex = mix(FLEX_TOP, FLEX_BOTTOM, p)
    const h = machine.handles(flex)
    // elbows forward and down, a little out; the arms just hold on
    const arm = (side: Side) => hold(h[side], side, { pole: [0.35, -0.55, 0.75], poleSpace: 'body' })
    return {
      pose: {
        root: { pos: hip },
        spine: { flex },
        neck: { flex: mix(8, 12, p) },
        scapula: { l: { elevation: 0.05, protraction: mix(0.1, 0.3, p) }, r: { elevation: 0.05, protraction: mix(0.1, 0.3, p) } },
        arms: { l: arm('l'), r: arm('r') },
        legs: LEGS,
      },
      props: { machine: { flex } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for tests / docs. */
export const abCrunchSetup = { FOOT_Z }
