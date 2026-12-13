/**
 * Hip adduction machine (seated, pads on the INSIDE of the knees).
 *
 * Seated upright against the backrest (12° recline), chest up, hips and knees
 * at ~90°, feet on the footrests that swing with the leg arms, hands on the
 * side handles. From a comfortable wide stretch (~40° per side, knees ~75 cm
 * apart, 0.8 s pause) both thighs swing inward together in the horizontal
 * plane about the hip joints until the pads nearly meet, squeeze 1 s, then
 * open slowly (~2.6 s) back into the stretch. Pelvis, trunk, hip-flexion and
 * knee angles stay fixed; the shins and feet travel with the thighs.
 */
import { HipMachine } from '../props'
import type { Side } from '../rig/pose'
import { add, hold, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

// seat 51 cm: with the shins vertical the soles land ON the footrests (top at 10 cm) instead of sinking through them
const machine = new HipMachine({ position: [0, 0, 0], mode: 'adduction', seatHeight: 0.511 })

const timing = rep({
  first: 'concentric',
  concentric: 1.0,
  bottomPause: 1.0,
  eccentric: 2.6,
  topPause: 0.8,
  labels: { concentric: 'in', eccentric: 'out', bottom: 'squeeze', top: 'stretch' },
})

const SPREAD_START = 40 // wide, comfortable inner-thigh stretch (not a max split)
const SPREAD_END = 5 // pads all but touching

const handles = machine.anchors({ spread: 0 })

export const hipAdductionMachine = defineClip({
  id: 'hip-adduction-machine',
  expect: [
    { joint: 'hipAbduct', at: 'start', min: 35, max: 45, source: ['cues'], note: 'start: a clear but comfortable stretch, about 35–45° per side' },
    { joint: 'hipAbduct', at: 'end', min: 0, max: 5, source: ['cues'], note: 'finish: knees together' },
    { joint: 'hipFlex', at: 'all', min: 80, max: 95, source: ['cues'], note: 'sit deep and tall: hips at about 90°' },
    { joint: 'kneeFlex', at: 'all', min: 80, max: 100, source: ['cues'], note: 'knees at about 90°' },
  ],
  title: 'Hip adduction machine',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 24, elevationDeg: 28, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['adductors'], secondary: [] },
  props: { machine },
  contacts: [
    { landmark: 'sitBones', prop: 'machine', anchor: 'seat', mode: 'surface' },
    { landmark: 'sacrum', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'upperBack', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'lGrip', prop: 'machine', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'machine', anchor: 'handleR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = wide stretch, 1 = knees together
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
