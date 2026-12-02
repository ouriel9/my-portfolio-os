/**
 * Dumbbell bench press (flat).
 *
 *   - lying on a flat bench like the barbell press: blades pinned, small arch,
 *     head on the pad, feet planted wide,
 *   - grip between pronated and neutral (handles turned ~25° in),
 *   - bottom: dumbbells beside the chest at the nipple line, forearms
 *     vertical, elbows ~60° from the torso and just below the bench top,
 *   - press up and slightly in along a gentle arc, finishing with straight
 *     (soft) arms over the chest, the dumbbells a few cm apart.
 */
import { Bench, Dumbbell } from '../props'
import { makeDumbbellPress, settleSupine } from './b1-bench-body'
import { rep } from './timing'
import { defineClip } from './types'
import type { V3 } from './helpers'

const bench = new Bench({ position: [0, 0, 0] })
const dbL = new Dumbbell()
const dbR = new Dumbbell()

const setup = settleSupine(bench, { tilt: 7, hipAlong: -0.06 })
const press = makeDumbbellPress(setup, {
  touchR: 0.36, // nipple line
  topToward: 0.45, // top: between the nipple line (0) and over the shoulder joints (1)
  handleTurn: 25,
  bow: 0.08, // hands stay wide longer, converge near lockout
})

const hip = setup.solved.joints.pelvis
const FEET = {
  l: { plant: [0.34, 0, hip[2] + 0.43] as V3, toe: [0.42, 0, 1] as V3 },
  r: { plant: [-0.34, 0, hip[2] + 0.43] as V3, toe: [-0.42, 0, 1] as V3 },
}

const timing = rep({ first: 'eccentric', eccentric: 2.4, bottomPause: 0.35, concentric: 1.1, topPause: 0.5 })

export const dumbbellBenchPress = defineClip({
  id: 'dumbbell-bench-press',
  title: 'Dumbbell bench press',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 40, elevationDeg: 18, zoom: 0.98 },
  phases: timing.phases,
  muscles: { primary: ['chest'], secondary: ['front-delts', 'triceps', 'upper-chest'] },
  props: { bench, dbL, dbR },
  contacts: [
    { landmark: 'lGrip', prop: 'dbL', anchor: 'grip' },
    { landmark: 'rGrip', prop: 'dbR', anchor: 'grip' },
    { landmark: 'upperBack', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'sacrum', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'headBack', prop: 'bench', anchor: 'backPad', mode: 'surface', tolerance: 0.025 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = arms extended, 1 = dumbbells beside the chest
    const f = press.at(p)
    return {
      pose: { ...setup.BASE, arms: f.arms, legs: FEET },
      props: { dbL: f.dbL, dbR: f.dbR },
      effort: timing.effort(t),
    }
  },
})
