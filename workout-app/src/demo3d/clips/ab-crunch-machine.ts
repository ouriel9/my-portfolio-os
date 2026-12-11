/**
 * Ab crunch machine (seated, handles in front of the shoulders, shins
 * against the foot rollers).
 *
 * Seated tall against the back pad, feet flat with the knees at ~90° and the
 * lower shins resting on the rollers; hands hold the handles at chin
 * height with the elbows bent ~120° and pointing forward and down. The
 * pelvis stays on the seat; the crunch is SPINAL flexion: exhale and curl
 * the ribcage down toward the pelvis (~42° of combined lumbar + thoracic
 * flexion), head in line with the torso and the chin slightly tucked,
 * squeeze 1 s, then uncurl slowly back to upright. The arms only hold on:
 * the handles ride with the upper torso (`machine.handles(flex)`), so the
 * arms are fixed relative to the trunk and the lever swings about its pivot
 * beside the navel.
 */
import { AbCrunchLever } from '../props/ab-crunch-lever'
import type { Side } from '../rig/pose'
import { hold, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

// handles at chin height ~32 cm in front of the shoulders (thorax frame), so the hands sit in front
// of / beside the head with the elbows bent ~120° and pointing forward and down (the prop's default,
// 50 cm out at arm's length with the elbows at 90°, reads as reaching for a handlebar)
const machine = new AbCrunchLever({ position: [0, 0, 0], seatHeight: 0.48, kneeFlex: 88, handle: [0.19, 0.34, 0.36] })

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

const LEGS = {
  l: { plant: machine.footPlant('l'), toe: machine.footToe('l') },
  r: { plant: machine.footPlant('r'), toe: machine.footToe('r') },
}

export const abCrunchMachine = defineClip({
  id: 'ab-crunch-machine',
  expect: [
    { joint: 'kneeFlex', at: 'all', min: 80, max: 100, source: ['cues'], note: 'feet flat, knees about 90°' },
    { joint: 'hipFlex', at: 'range', min: 0, max: 10, source: ['cues'], note: 'legs locked, the pelvis stays still on the seat' },
    { joint: 'spineFlex', at: 'range', min: 25, max: 60, source: ['cues', 'aaos1965'], note: 'the bend comes from the spine: ribs curl toward the pelvis, part of the thoracolumbar flexion range (AAOS about 80°)' },
  ],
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
    { landmark: 'lShinFront', prop: 'machine', anchor: 'footRollerL', tolerance: 0.01 },
    { landmark: 'rShinFront', prop: 'machine', anchor: 'footRollerR', tolerance: 0.01 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = upright, 1 = fully curled
    const flex = mix(FLEX_TOP, FLEX_BOTTOM, p)
    const h = machine.handles(flex)
    // elbows forward and down, slightly out; the arms just hold on
    const arm = (side: Side) => hold(h[side], side, { pole: [0.3, -0.8, 0.5], poleSpace: 'body' })
    return {
      pose: {
        root: { pos: machine.hip },
        spine: { flex },
        neck: { flex: mix(8, 12, p) },
        scapula: { l: { elevation: -0.1, protraction: mix(0.1, 0.3, p) }, r: { elevation: -0.1, protraction: mix(0.1, 0.3, p) } },
        arms: { l: arm('l'), r: arm('r') },
        legs: LEGS,
      },
      props: { machine: { flex } },
      effort: timing.effort(t),
    }
  },
})
