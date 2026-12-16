/**
 * Seated leg curl (selectorised).
 *
 * Sitting tall against an upright backrest (hips ~90° flexed, for the
 * hamstring stretch) with the knee joints on the machine's pivot axis, the
 * thigh pad clamped across the lower thighs just above the knees and the
 * calf roller just above the heels; hands on the side handles. Only
 * the knees move: from nearly straight (~15° flexion) the heels sweep down
 * and back on the roller's arc to ~113° of flexion (heels under the front of
 * the seat), squeeze 1 s, then a slow ~2.6 s return. Thighs, pelvis and
 * trunk stay pinned. The roller and the ankles share one value (`lever`), so
 * the knee is always exactly on the pivot.
 */
import { SeatedLegCurl } from '../props'
import { HIP_HALF_WIDTH } from '../rig/proportions'
import { type V3, hold, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

// upright backrest: sitting tall puts the hips at ~90° of flexion (a reclined back would
// shorten the hamstrings and give away the seated curl's stretch)
const machine = new SeatedLegCurl({ position: [0, 0, 0], seatHeight: 0.5, recline: 0 })

const timing = rep({
  first: 'concentric',
  concentric: 1.1,
  bottomPause: 0.9,
  eccentric: 2.6,
  topPause: 0.35,
  labels: { concentric: 'curl', eccentric: 'extend', bottom: 'squeeze', top: 'stretch' },
})

const LEVER_START = 6 // ~174° included: straight or nearly (0–10° of flexion), plates still off the stack
const LEVER_END = 113 // ~67° included: heels under the front of the seat
const handles = machine.anchors({ lever: 0 })

export const seatedLegCurl = defineClip({
  id: 'seated-leg-curl',
  expect: [
    { joint: 'hipFlex', at: 'all', min: 80, max: 95, source: ['cues', 'maeo2021'], note: 'upright backrest: hip about 90°' },
    { joint: 'kneeFlex', at: 'start', min: 0, max: 10, source: ['cues'], note: 'start: legs straight or nearly (0–10°), stretch behind the thigh' },
    { joint: 'kneeFlex', at: 'end', min: 90, max: 135, source: ['cues', 'aaos1965'], note: 'bend past 90° until the heels are under the seat; knee norm 135°' },
  ],
  title: 'Seated leg curl',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 64, elevationDeg: 12, zoom: 1.08 },
  phases: timing.phases,
  muscles: { primary: ['hamstrings'], secondary: ['calves'] },
  props: { machine },
  contacts: [
    { landmark: 'lCalfBack', prop: 'machine', anchor: 'calfPadL', tolerance: 0.02 },
    { landmark: 'rCalfBack', prop: 'machine', anchor: 'calfPadR', tolerance: 0.02 },
    { landmark: 'lThighFront', prop: 'machine', anchor: 'thighPadL', tolerance: 0.02 },
    { landmark: 'rThighFront', prop: 'machine', anchor: 'thighPadR', tolerance: 0.02 },
    { landmark: 'sitBones', prop: 'machine', anchor: 'seat', mode: 'surface' },
    { landmark: 'upperBack', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'sacrum', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'lGrip', prop: 'machine', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'machine', anchor: 'handleR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = legs long, 1 = fully curled
    const lever = mix(LEVER_START, LEVER_END, p)
    const leg = (x: number) => ({
      ankle: machine.ankleAt(lever, x),
      pole: [0, 1, 0] as V3, // kneecaps up, hinge on the pivot axis
      ankleFlex: mix(2, 6, p), // ankles about neutral
    })
    return {
      pose: {
        root: { pos: machine.hip, pitch: -machine.recline },
        spine: { flex: mix(0, 3, p) },
        neck: { flex: mix(6, 10, p) }, // head in line with the upright trunk, eyes ahead
        scapula: { l: { elevation: -0.2 }, r: { elevation: -0.2 } },
        arms: {
          l: hold(handles.handleL, 'l', { thumb: [0, 1, 1], pole: [0.4, -0.2, -1], poleSpace: 'body' }),
          r: hold(handles.handleR, 'r', { thumb: [0, 1, 1], pole: [0.4, -0.2, -1], poleSpace: 'body' }),
        },
        legs: { l: leg(HIP_HALF_WIDTH), r: leg(-HIP_HALF_WIDTH) },
      },
      props: { machine: { lever } },
      effort: timing.effort(t),
    }
  },
})
