/**
 * Pec deck (machine fly, vertical handles).
 *
 * Seated upright with the back and head on the pad, shoulder blades gently
 * set back and down. The machine's vertical pivots sit right above the
 * shoulder joints, so each hand travels a horizontal circle about its
 * shoulder at mid-chest height: only the shoulders move (horizontal
 * adduction), the elbow keeps a fixed ~18° bend, the wrists stay neutral
 * (palms forward, thumbs up) and the torso, head and legs do not move.
 *   - open (stretch): upper arms just behind the frontal plane, hands in line
 *     with the chest,
 *   - closed (squeeze): handles meet in front of the sternum, 1 s hold.
 */
import { PecFly } from '../props/pec-fly'
import { type PoseSpec, type Side, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import { type V3, aboveplane, mix, solve1d } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const SCAP = { elevation: -0.25, protraction: -0.35 } // blades gently back and down, held for the set
const machine = new PecFly({ position: [0, 0, 0], seatHeight: 0.48, recline: 6, scapula: SCAP, handleDrop: 0.115, elbowFlex: 18 })

const timing = rep({
  first: 'concentric',
  concentric: 1.2,
  bottomPause: 1.0,
  eccentric: 2.4,
  topPause: 0.35,
  labels: { concentric: 'in', eccentric: 'out', bottom: 'squeeze', top: 'stretch' },
})

const ANGLE_OPEN = 4 // upper arms ~5° behind the frontal plane: deep but safe stretch, hands in line with the chest
const ANGLE_CLOSED = 103 // handles meet in front of the sternum

const back = machine.anchors({ angle: 0 }).backrest
const hip = machine.hip

function torso(neckFlex: number): PoseSpec {
  return {
    root: { pos: hip, pitch: -machine.recline },
    neck: { flex: neckFlex },
    scapula: { l: SCAP, r: SCAP },
  }
}
// head resting on the tall back pad
const NECK = solve1d((nf) => aboveplane(landmark(solvePose(torso(nf)), 'headBack'), back.p, back.normal!) - 0.003, -25, 30)
const BODY = torso(NECK)

// feet flat, a little wider than the hips, knees ~90° over the toes
const LEGS = {
  l: { plant: [0.17, 0, hip[2] + 0.41] as V3, toe: [0.22, 0, 1] as V3 },
  r: { plant: [-0.17, 0, hip[2] + 0.41] as V3, toe: [-0.22, 0, 1] as V3 },
}

export const pecDeck = defineClip({
  id: 'pec-deck',
  expect: [
    { joint: 'elbowFlex', at: 'all', min: 15, max: 20, source: ['cues'], note: 'a slight elbow bend, about 15–20°, kept for the set' },
    { joint: 'upperArmIncline', at: 'all', min: 75, max: 90, source: ['cues'], note: 'upper arms nearly parallel to the floor, elbows a little below the shoulders' },
    { joint: 'shoulderHoriz', at: 'start', min: 80, max: 110, source: ['cues', 'aaos1965'], note: 'stretch: arms about in line with the shoulders, inside the 45° horizontal-abduction norm' },
    { joint: 'shoulderHoriz', at: 'end', min: -10, max: 10, source: ['cues'], note: 'handles meet in front of the chest' },
  ],
  title: 'Pec deck',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 32, elevationDeg: 22, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['chest'], secondary: ['front-delts'] },
  props: { machine },
  contacts: [
    { landmark: 'lGrip', prop: 'machine', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'machine', anchor: 'handleR' },
    { landmark: 'sitBones', prop: 'machine', anchor: 'seat', mode: 'surface' },
    { landmark: 'upperBack', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'sacrum', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'headBack', prop: 'machine', anchor: 'backrest', mode: 'surface' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = open, 1 = handles together
    const angle = mix(ANGLE_OPEN, ANGLE_CLOSED, p)
    const h = machine.handlePositions(angle)
    const arm = (side: Side) => ({
      grip: h[side],
      thumb: [0, 1, 0] as V3,
      pole: machine.elbowPole(side, angle),
    })
    return {
      pose: { ...BODY, arms: { l: arm('l'), r: arm('r') }, legs: LEGS },
      props: { machine: { angle } },
      effort: timing.effort(t),
    }
  },
})
