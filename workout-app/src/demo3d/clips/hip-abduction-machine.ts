/**
 * Hip abduction machine (seated, pads on the OUTSIDE of the knees).
 *
 * Seated upright against the backrest (12° recline), hips and knees at ~90°,
 * feet on the footrests that swing with the leg arms, hands on the side
 * handles. Both thighs rotate outward together in the horizontal plane about
 * the hip joints (the machine's vertical pivots): from nearly together
 * (knees ~10 cm apart) to ~40° per side (knees ~75 cm apart), hold 1 s, then
 * a controlled ~2.2 s return that stops short of the stack. Pelvis, trunk,
 * hip-flexion and knee angles stay fixed; the shins and feet travel with the
 * thighs.
 */
import { HipMachine } from '../props'
import type { Side } from '../rig/pose'
import { add, hold, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

// seat 51 cm: with the shins vertical the soles land ON the footrests (top at 10 cm) instead of sinking through them
const machine = new HipMachine({ position: [0, 0, 0], mode: 'abduction', seatHeight: 0.511 })

const timing = rep({
  first: 'concentric',
  concentric: 1.0,
  bottomPause: 1.0,
  eccentric: 2.2,
  topPause: 0.3,
  labels: { concentric: 'out', eccentric: 'in', bottom: 'hold', top: 'hold' },
})

const SPREAD_START = 2 // thighs nearly parallel, knees ~10 cm apart
const SPREAD_END = 40 // each thigh ~40° from the midline

const handles = machine.anchors({ spread: 0 })

export const hipAbductionMachine = defineClip({
  id: 'hip-abduction-machine',
  expect: [
    { joint: 'hipAbduct', at: 'start', min: 0, max: 5, source: ['cues'], note: 'start: knees together' },
    { joint: 'hipAbduct', at: 'end', min: 35, max: 45, source: ['cues', 'aaos1965'], note: 'most people reach about 35–45° per side (norm 45°)' },
    { joint: 'hipFlex', at: 'all', min: 80, max: 95, source: ['cues'], note: 'sit deep and tall: hips at about 90°' },
    { joint: 'kneeFlex', at: 'all', min: 80, max: 100, source: ['cues'], note: 'knees at about 90°' },
  ],
  title: 'Hip abduction machine',
  durationSec: timing.durationSec,
  // the seat back fills a camera behind the figure (Muscles / Work map would turn there for the glutes)
  camera: { azimuthDeg: 24, elevationDeg: 28, zoom: 1.05, workMirror: false },
  phases: timing.phases,
  muscles: { primary: ['abductors'], secondary: ['glutes'] },
  props: { machine },
  contacts: [
    { landmark: 'sitBones', prop: 'machine', anchor: 'seat', mode: 'surface' },
    { landmark: 'sacrum', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'upperBack', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'lGrip', prop: 'machine', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'machine', anchor: 'handleR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = knees in, 1 = knees wide
    const spread = mix(SPREAD_START, SPREAD_END, p)
    // knee exactly on the leg arm (thigh along the arm, shin vertical to the footrest)
    const leg = (s: Side) => ({
      plant: machine.plant(s, spread),
      toe: machine.toe(s, spread),
      poleTarget: add(machine.knee(s, spread), [0, 0.1, 0]),
    })
    const arm = (s: Side) => hold(s === 'l' ? handles.handleL : handles.handleR, s, { thumb: [0, 1, 1], pole: [0.4, -0.2, -1], poleSpace: 'body' })
    return {
      pose: {
        root: { pos: machine.hip, pitch: -12 },
        neck: { flex: 10 },
        scapula: { l: { elevation: -0.2, protraction: -0.2 }, r: { elevation: -0.2, protraction: -0.2 } },
        arms: { l: arm('l'), r: arm('r') },
        legs: { l: leg('l'), r: leg('r') },
      },
      props: { machine: { spread } },
      effort: timing.effort(t),
    }
  },
})
