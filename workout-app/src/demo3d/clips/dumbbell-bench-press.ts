/**
 * Dumbbell bench press (flat).
 *
 *   - lying on a flat bench like the barbell press: blades pinned, small arch,
 *     head on the pad, feet planted wide,
 *   - grip between pronated and neutral (handles turned ~30° in),
 *   - bottom: dumbbells beside the lower chest, a few cm under the nipple
 *     line, forearms vertical, upper arms ~55–60° from the torso (elbows
 *     tucked, not flared to a T), elbows below the bench top,
 *   - press up and slightly in (and a little toward the head) along a gentle
 *     arc, finishing with straight (soft) arms vertical over the shoulder
 *     joints, the dumbbells a few cm apart.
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
  // lower chest, ~8 cm under the nipple line (r 0.36): with vertical forearms this keeps the
  // upper arms ~59° from the torso (r 0.32 gave ~67°, the nipple line ~74°)
  touchR: 0.28,
  topToward: 1, // top: arms vertical over the shoulder joints (not tilted toward the feet)
  handleTurn: 30, // handles turned ~30° in from pronated: helps the elbow tuck
  poleOut: 0, // elbows straight under the handles, not pushed outward
  bow: 0.08, // hands stay wide longer, converge near lockout
})

// feet flat ~52 cm apart, slightly behind the knees (knees ~90°), as on the barbell bench
const hip = setup.solved.joints.pelvis
const FEET = {
  l: { plant: [0.26, 0, hip[2] + 0.36] as V3, toe: [0.3, 0, 1] as V3 },
  r: { plant: [-0.26, 0, hip[2] + 0.36] as V3, toe: [-0.3, 0, 1] as V3 },
}

const timing = rep({ first: 'eccentric', eccentric: 2.4, bottomPause: 0.35, concentric: 1.1, topPause: 0.5 })

export const dumbbellBenchPress = defineClip({
  id: 'dumbbell-bench-press',
  expect: [
    { joint: 'elbowFlex', at: 'start', min: 0, max: 15, source: ['cues'], note: 'lockout: arms straight' },
    { joint: 'shoulderAbduct', at: 'end', min: 45, max: 60, source: ['cues'], note: 'elbows about 45–60° from the ribs: an arrow, not a T' },
    { joint: 'forearmFrontal', at: 'end', min: 0, max: 10, source: ['cues'], note: 'each dumbbell stacked over its elbow at the bottom' },
    { joint: 'kneeFlex', at: 'all', min: 80, max: 100, source: ['cues'], note: 'knees at about 90°' },
  ],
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
