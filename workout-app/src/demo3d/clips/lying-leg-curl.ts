/**
 * Lying (prone) leg curl.
 *
 * Face down on an ANGLED bench (head toward the handles, +Z): the bench breaks
 * at the hips, so the hips sit highest and stay flexed ~15° ("press your hips
 * into the pad – the angled bench keeps the hips slightly bent"); fronts of the
 * hips, chest and thighs on the pads, kneecaps just past the end of the thigh
 * pad so the knee joints sit on the lever's pivot axis, roller on the backs of
 * the lower legs just above the heels; hands on the front handles. Only the
 * knees move: from nearly straight (~6° flexion) the heels arc up toward the
 * glutes to ~118° of flexion (shins past vertical), squeeze 1 s, then a slow
 * ~2.6 s lowering that stops short of full relaxation. The hips stay pressed
 * into the pad (pelvis and trunk fixed); toes gently pointed.
 */
import { AngledLyingLegCurl } from '../props/lying-leg-curl-angled'
import { HIP_HALF_WIDTH } from '../rig/proportions'
import { type V3, hold, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const machine = new AngledLyingLegCurl({ position: [0, 0, 0], pivotHeight: 0.74, hipFlex: 15 })

const timing = rep({
  first: 'concentric',
  concentric: 1.1,
  bottomPause: 0.9,
  eccentric: 2.6,
  topPause: 0.3,
  labels: { concentric: 'curl', eccentric: 'down', bottom: 'squeeze', top: 'stretch' },
})

const LEVER_START = 6 // ~174° included: almost straight, never fully relaxed
const LEVER_END = 118 // ~62° included: shins past vertical, heels toward the glutes
const handles = machine.anchors({ lever: 0 })

export const lyingLegCurl = defineClip({
  id: 'lying-leg-curl',
  expect: [
    { joint: 'kneeFlex', at: 'start', min: 5, max: 10, source: ['cues'], note: 'start: knee almost straight, 170–175° inside angle' },
    { joint: 'kneeFlex', at: 'end', min: 110, max: 130, source: ['cues', 'aaos1965'], note: 'finish: about 120° of knee bend, shins past vertical' },
    { joint: 'hipFlex', at: 'all', min: 0, max: 20, source: ['cues'], note: 'hips pressed into the angled pad' },
  ],
  title: 'Lying leg curl',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 72, elevationDeg: 16, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['hamstrings'], secondary: ['calves'] },
  props: { machine },
  contacts: [
    { landmark: 'lCalfBack', prop: 'machine', anchor: 'calfPadL', tolerance: 0.02 },
    { landmark: 'rCalfBack', prop: 'machine', anchor: 'calfPadR', tolerance: 0.02 },
    { landmark: 'lThighFront', prop: 'machine', anchor: 'thighPad', mode: 'surface' },
    { landmark: 'rThighFront', prop: 'machine', anchor: 'thighPad', mode: 'surface' },
    { landmark: 'chest', prop: 'machine', anchor: 'chestPad', mode: 'surface' },
    { landmark: 'hipFront', prop: 'machine', anchor: 'chestPad', mode: 'surface' },
    { landmark: 'lGrip', prop: 'machine', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'machine', anchor: 'handleR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = legs long, 1 = fully curled
    const lever = mix(LEVER_START, LEVER_END, p)
    const leg = (x: number) => ({
      ankle: machine.ankleAt(lever, x),
      pole: [0, -1, 0] as V3, // kneecaps toward the pad / floor
      ankleFlex: -10, // toes gently pointed, one ankle angle for the whole set
    })
    const arm = (s: 'l' | 'r') => hold(s === 'l' ? handles.handleL : handles.handleR, s, { thumb: 'in', pole: [0.35, 0, 1], poleSpace: 'body' })
    return {
      pose: {
        root: { pos: machine.hip, forward: machine.forward, up: machine.up },
        neck: { flex: -18 },
        scapula: { l: { elevation: 0.1, protraction: 0.1 }, r: { elevation: 0.1, protraction: 0.1 } },
        arms: { l: arm('l'), r: arm('r') },
        legs: { l: leg(HIP_HALF_WIDTH), r: leg(-HIP_HALF_WIDTH) },
      },
      props: { machine: { lever } },
      effort: timing.effort(t),
    }
  },
})
