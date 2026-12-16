/**
 * 45° leg press (plate-loaded sled).
 *
 * Reclined on the backrest with the pelvis and back on the pad, head in line, and the
 * hands on the side handles. Feet flat in the middle of the platform, a bit
 * wider than the hips, toes turned out ~25°. The sled runs straight down the
 * 45° rails to the pelvis limit — hip flexion ~125°, the point where the
 * pelvis would start to roll off the pad, reached at ~82° of knee flexion on
 * this backrest, before the 90° the cue names (its "whichever comes first") —
 * with the pelvis still on the seat, heels down and the knees tracking over
 * the toes, pauses, then is pressed back up
 * to soft knees (~12° short of lockout). Only hips, knees and ankles move; the
 * feet never move on the plate. The sled stroke is solved from those knee
 * angles.
 */
import { LegPress } from '../props'
import { type PoseSpec, type Side, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import { measureJoint } from '../rig/rom'
import { DEG, aboveplane, hold, mix, rotateAxis, solve1d } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

// backrest 35° from the floor (the reclined end of the usual 35-45°: the most hip room). With the feet in the
// middle of the plate and toes out 25° (knees following them), the hips reach ~125° of flexion — the edge of
// the normal hip range, where the pelvis would start to roll off the pad — at ~82° of knee flexion, so the
// pelvis limit ends the descent (the cue's bottom: 90–100° of knee flexion or the pelvis limit, whichever
// comes first). Lower feet open the hips more but push the ankles past the rig's dorsiflexion limit (~38°).
const machine = new LegPress({ position: [0, 0, 0], railAngle: 45, recline: 55 })

const timing = rep({
  first: 'eccentric',
  eccentric: 2.6,
  bottomPause: 0.7,
  concentric: 1.15,
  topPause: 0.45,
  labels: { eccentric: 'down', concentric: 'push', bottom: 'hold', top: 'hold' },
})

const FOOT_X = 0.15 // heels ~27 cm apart: hip- to shoulder-width
const FOOT_UP = 0 // the middle of the plate
const TOE_OUT = 25 // degrees (the cue allows 10–30°): the knees follow the toes out

const hip = machine.hip
const handles = machine.anchors({ travel: 1 })
const back = handles.backrest

function legs(travel: number): PoseSpec['legs'] {
  const plate = machine.footPlate(travel)
  const leg = (sx: number) => ({
    plant: machine.plant(travel, sx * FOOT_X, FOOT_UP),
    normal: plate.normal,
    toe: rotateAxis(plate.axis!, plate.normal!, sx * TOE_OUT * DEG),
  })
  return { l: leg(1), r: leg(-1) }
}

function torso(neckFlex: number): PoseSpec {
  return {
    root: { pos: hip, pitch: -machine.recline },
    neck: { flex: neckFlex },
    scapula: { l: { elevation: -0.15, protraction: -0.2 }, r: { elevation: -0.15, protraction: -0.2 } },
  }
}
// head in line with the torso: the back of the skull on the backrest plane (the pad ends just below it)
const NECK = solve1d((nf) => aboveplane(landmark(solvePose(torso(nf)), 'headBack'), back.p, back.normal!) - 0.004, -10, 45)
const BODY = torso(NECK)

const kneeAt = (travel: number) => solvePose({ ...BODY, legs: legs(travel) }).angles.lKnee
// sled stroke from the knee angles the coaching asks for
const TRAVEL_TOP = solve1d((tr) => kneeAt(tr) - 12, -0.05, 1.05) // soft knees, never locked
// the bottom: the pelvis limit (hip flexion ~125°), which this backrest reaches before 90° of knee flexion
const hipAt = (travel: number) => measureJoint(solvePose({ ...BODY, legs: legs(travel) }), 'hipFlex', 'l')
const TRAVEL_BOTTOM = solve1d((tr) => hipAt(tr) - 125, -0.05, 1.05)

const arm = (side: Side) =>
  hold(side === 'l' ? handles.handleL : handles.handleR, side, { pole: [0.6, 0, -1], poleSpace: 'body' })
const ARMS = { l: arm('l'), r: arm('r') }

export const legPress = defineClip({
  id: 'leg-press',
  expect: [
    { joint: 'kneeFlex', at: 'start', min: 5, max: 15, source: ['cues'], note: 'top: legs almost straight, just short of lockout' },
    { joint: 'kneeFlex', at: 'end', min: 80, max: 110, source: ['cues', 'escamilla2001'], note: 'bottom: knees bent about 90°, or less where the pelvis limit comes first' },
    { joint: 'hipFlex', at: 'all', min: -10, max: 125, source: ['cues', 'aaos1965', 'roach1991'], note: 'the bottom is where the pelvis would start to roll off the pad: hip flexion within the 120–125° norm' },
    { joint: 'hipFlex', at: 'end', min: 115, max: 125, source: ['cues', 'aaos1965', 'roach1991'], note: 'the descent ends at the pelvis limit (hip ~115–125°), not past it' },
  ],
  title: 'Leg press',
  durationSec: timing.durationSec,
  // behind-left, above the shoulder: feet on the platform, knee path and depth are all in view (from the
  // side, the 45 cm plates on the sled horns hide the feet and, at the bottom, the knees)
  camera: { azimuthDeg: 125, elevationDeg: 22, zoom: 1.15 },
  phases: timing.phases,
  muscles: { primary: ['quads', 'glutes'], secondary: ['adductors'] },
  props: { machine },
  contacts: [
    { landmark: 'sitBones', prop: 'machine', anchor: 'seat', mode: 'surface' },
    { landmark: 'sacrum', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'upperBack', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'lSole', prop: 'machine', anchor: 'footPlate', mode: 'surface' },
    { landmark: 'rSole', prop: 'machine', anchor: 'footPlate', mode: 'surface' },
    { landmark: 'lHeel', prop: 'machine', anchor: 'footPlate', mode: 'surface' },
    { landmark: 'rHeel', prop: 'machine', anchor: 'footPlate', mode: 'surface' },
    { landmark: 'lGrip', prop: 'machine', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'machine', anchor: 'handleR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = top (soft knees), 1 = bottom
    const travel = mix(TRAVEL_TOP, TRAVEL_BOTTOM, p)
    return {
      pose: { ...BODY, arms: ARMS, legs: legs(travel) },
      props: { machine: { travel } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for tests / docs. */
export const legPressSetup = { NECK, TRAVEL_TOP, TRAVEL_BOTTOM }
