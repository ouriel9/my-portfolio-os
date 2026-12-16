/**
 * Incline dumbbell press — adjustable bench at 30°, seat tilted up a notch.
 *
 *   - glutes in the seat crease, upper back and head on the pad, blades
 *     pinned, small arch, feet flat about shoulder-width,
 *   - handles turned ~20° in from pronated,
 *   - bottom: dumbbells beside the UPPER chest, forearms vertical, elbows
 *     ~55° from the torso and a little below the bench plane,
 *   - press up and slightly in to straight (soft) arms vertical to the floor
 *     over the shoulder joints (over the collarbones), dumbbells a few cm
 *     apart.
 */
import { Bench, Dumbbell } from '../props'
import { makeDumbbellPress, settleSupine } from './b1-bench-body'
import { rep } from './timing'
import { defineClip } from './types'
import type { V3 } from './helpers'

const bench = new Bench({ position: [0, 0, 0], angle: 30, seatAngle: 12 })
const dbL = new Dumbbell()
const dbR = new Dumbbell()

const setup = settleSupine(bench, { tilt: 7, seat: true })
const press = makeDumbbellPress(setup, {
  touchR: 0.44, // upper chest
  topToward: 1, // arms vertical to the floor over the shoulder joints (over the collarbones)
  handleTurn: 20,
  bottomDrop: 0, // handles level with the upper chest (spec: level to ~5 cm below)
  bow: 0.08,
})

const hip = setup.solved.joints.pelvis
const FEET = {
  l: { plant: [0.21, 0, hip[2] + 0.4] as V3, toe: [0.3, 0, 1] as V3 },
  r: { plant: [-0.21, 0, hip[2] + 0.4] as V3, toe: [-0.3, 0, 1] as V3 },
}

const timing = rep({ first: 'eccentric', eccentric: 2.4, bottomPause: 0.35, concentric: 1.1, topPause: 0.5 })

export const inclineDumbbellPress = defineClip({
  id: 'incline-dumbbell-press',
  expect: [
    { joint: 'trunkIncline', at: 'all', min: 45, max: 65, source: ['cues'], note: 'backrest 30° above flat (30–45° acceptable, never steeper)' },
    { joint: 'elbowFlex', at: 'start', min: 0, max: 15, source: ['cues'], note: 'lockout: arms straight' },
    { joint: 'shoulderAbduct', at: 'end', min: 45, max: 60, source: ['cues'], note: 'elbows about 45–60° from the ribs' },
    { joint: 'forearmFrontal', at: 'end', min: 0, max: 10, source: ['cues'], note: 'each dumbbell stacked over its elbow at the bottom' },
    { joint: 'kneeFlex', at: 'all', min: 80, max: 100, source: ['cues'], note: 'knees bent about 90°' },
  ],
  title: 'Incline dumbbell press (30°)',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 45, elevationDeg: 12, zoom: 0.97 },
  phases: timing.phases,
  muscles: { primary: ['upper-chest'], secondary: ['chest', 'front-delts', 'triceps'] },
  props: { bench, dbL, dbR },
  contacts: [
    { landmark: 'lGrip', prop: 'dbL', anchor: 'grip' },
    { landmark: 'rGrip', prop: 'dbR', anchor: 'grip' },
    { landmark: 'upperBack', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'sacrum', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'sitBones', prop: 'bench', anchor: 'seatPad', mode: 'surface' },
    { landmark: 'headBack', prop: 'bench', anchor: 'backPad', mode: 'surface', tolerance: 0.025 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = arms extended, 1 = dumbbells beside the upper chest
    const f = press.at(p)
    return {
      pose: { ...setup.BASE, arms: f.arms, legs: FEET },
      props: { dbL: f.dbL, dbR: f.dbR },
      effort: timing.effort(t),
    }
  },
})
