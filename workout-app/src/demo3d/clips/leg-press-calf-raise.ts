/**
 * Calf raise on the 45° leg press.
 *
 * Same seat position as the leg press: pelvis and back on the pad, head in line,
 * hands on the side handles. Only the balls of the feet are on the LOWER edge
 * of the platform (feet hip-width, toes straight up the plate) and the heels
 * hang off below it. The knees are held almost straight (~10° flexion) and
 * never change; only the ankles move. Rocking the rigid foot about its
 * forefoot contact pushes the sled up the rails: from a deep calf stretch
 * (~16° dorsiflexion, 1.5 s pause) up onto the balls of the feet (~32°
 * plantar flexion, 1 s squeeze) and slowly back down. The sled position is
 * solved every frame so the knee angle stays constant.
 */
import { LongStrokeLegPress } from '../props/leg-press-long'
import { type PoseSpec, type Side, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import { BALL_OF_FOOT } from '../rig/proportions'
import { aboveplane, hold, mix, solve1d } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

// the leg press with the sled allowed past its top stop (feet on the lower edge need a high sled)
const machine = new LongStrokeLegPress({ position: [0, 0, 0], railAngle: 45, recline: 52, maxTravel: 1.6 })

const timing = rep({
  first: 'concentric',
  concentric: 1.0,
  bottomPause: 1.0,
  eccentric: 2.0,
  topPause: 1.5,
  labels: { concentric: 'up', eccentric: 'down', bottom: 'squeeze', top: 'stretch' },
})

const FOOT_X = 0.11 // hip-width
const EDGE_UP = -0.3 // the plate's lower edge (plate centre → edge along the plate)
const PIVOT = BALL_OF_FOOT + 0.035 // the foot rocks about the forefoot just ahead of the ball (solver's heel-lift pivot)
const KNEE = 10 // fixed, almost straight

const hip = machine.hip
const handles = machine.anchors({ travel: 1 })
const back = handles.backrest

/** Legs for a sled travel and a foot rotation (heel lift, + = up on the toes, − = heel dropped below the plate). */
function legs(travel: number, lift: number): PoseSpec['legs'] {
  const plate = machine.footPlate(travel)
  const leg = (sx: number) => ({
    plant: machine.plant(travel, sx * FOOT_X, EDGE_UP - PIVOT),
    normal: plate.normal,
    toe: plate.axis,
    heelLift: lift,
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

/** Sled travel that keeps the knees at KNEE for a foot rotation. */
const travelFor = (lift: number) => solve1d((tr) => solvePose({ ...BODY, legs: legs(tr, lift) }).angles.lKnee - KNEE, -0.05, machine.maxTravel)
const ankleAt = (lift: number) => solvePose({ ...BODY, legs: legs(travelFor(lift), lift) }).angles.lAnkle
const LIFT_STRETCH = solve1d((l) => ankleAt(l) - 16, -40, 70) // deep stretch, heels below the edge
const LIFT_TOP = solve1d((l) => ankleAt(l) + 32, -40, 70) // up on the balls of the feet

// travel lookup over the rep (cheap per frame)
const N = 32
const TABLE = Array.from({ length: N + 1 }, (_, i) => travelFor(mix(LIFT_STRETCH, LIFT_TOP, i / N)))
function travelAt(p: number): number {
  const x = Math.min(Math.max(p, 0), 1) * N
  const i = Math.min(Math.floor(x), N - 1)
  return mix(TABLE[i], TABLE[i + 1], x - i)
}

const arm = (side: Side) =>
  hold(side === 'l' ? handles.handleL : handles.handleR, side, { pole: [0.6, 0, -1], poleSpace: 'body' })
const ARMS = { l: arm('l'), r: arm('r') }

export const legPressCalfRaise = defineClip({
  id: 'leg-press-calf-raise',
  title: 'Leg press calf raise',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 78, elevationDeg: 10, zoom: 1.0 },
  phases: timing.phases,
  muscles: { primary: ['calves'], secondary: [] },
  props: { machine },
  contacts: [
    { landmark: 'sitBones', prop: 'machine', anchor: 'seat', mode: 'surface' },
    { landmark: 'sacrum', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'upperBack', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'lToe', prop: 'machine', anchor: 'footPlate', mode: 'surface' },
    { landmark: 'rToe', prop: 'machine', anchor: 'footPlate', mode: 'surface' },
    { landmark: 'lGrip', prop: 'machine', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'machine', anchor: 'handleR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = stretch, 1 = up on the toes
    const lift = mix(LIFT_STRETCH, LIFT_TOP, p)
    const travel = travelAt(p)
    return {
      pose: { ...BODY, arms: ARMS, legs: legs(travel, lift) },
      props: { machine: { travel } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for tests / docs. */
export const calfSetup = { NECK, LIFT_STRETCH, LIFT_TOP, TRAVEL_STRETCH: TABLE[0], TRAVEL_TOP: TABLE[N] }
