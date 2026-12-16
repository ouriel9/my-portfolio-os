/**
 * Preacher curl machine (selectorised, lever pivot on the elbow axis).
 *
 * Seated tall, chest and armpits against the top of the pad, the backs of the
 * upper arms flat on the 45° pad and the elbows lined up with the machine's
 * pivot. Both hands hold the bar underhand (supinated), about shoulder width.
 * Only the elbows move: from a near-straight arm (~8° flexion: 5–10° short of
 * lockout, never locked, the plates still off the stack) up to forearms about
 * vertical (~130°), squeeze 1 s, then a slow 3 s negative back to the
 * stretched start and a 1 s pause there. The bar rides the lever's circle
 * around the elbows; the upper arms never leave the pad.
 */
import { PreacherCurlMachine } from '../props/preacher-machine'
import type { Side } from '../rig/pose'
import { SHOULDER_HALF_WIDTH } from '../rig/proportions'
import { type V3, hold, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const machine = new PreacherCurlMachine({ position: [0, 0, 0], seatHeight: 0.58, padAngle: 45, gripHalfWidth: SHOULDER_HALF_WIDTH })

const timing = rep({
  first: 'concentric',
  concentric: 1.05,
  bottomPause: 0.9,
  eccentric: 2.6,
  topPause: 0.6,
  labels: { concentric: 'curl', eccentric: 'down', bottom: 'squeeze', top: 'stretch' },
})

const LEVER_START = 11 // elbow ~8° (~172° included): 5–10° short of lockout, no hard lockout
const LEVER_END = 130 // elbow ~130°: forearms about vertical

const hip = machine.hip
const LEGS = {
  l: { plant: machine.w([0.19, 0, 0.26]), toe: machine.wd([0.25, 0, 1]) },
  r: { plant: machine.w([-0.19, 0, 0.26]), toe: machine.wd([-0.25, 0, 1]) },
}

export const preacherCurlMachine = defineClip({
  id: 'preacher-curl-machine',
  expect: [
    { joint: 'elbowFlex', at: 'start', min: 5, max: 10, source: ['cues'], note: 'bottom: about 5–10° short of full lockout, not locked' },
    { joint: 'forearmIncline', at: 'end', min: 0, max: 10, source: ['cues'], note: 'top: forearms about vertical' },
    { joint: 'kneeFlex', at: 'all', min: 80, max: 100, source: ['cues'], note: 'feet flat, knees about 90°' },
  ],
  title: 'Preacher curl machine',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 62, elevationDeg: 14, zoom: 1.1 },
  phases: timing.phases,
  muscles: { primary: ['biceps', 'brachialis'], secondary: ['forearms'] },
  props: { machine },
  contacts: [
    { landmark: 'lGrip', prop: 'machine', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'machine', anchor: 'gripR' },
    { landmark: 'lUpperArmBack', prop: 'machine', anchor: 'armPad', mode: 'surface' },
    { landmark: 'rUpperArmBack', prop: 'machine', anchor: 'armPad', mode: 'surface' },
    { landmark: 'sitBones', prop: 'machine', anchor: 'seat', mode: 'surface' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = arms long, 1 = forearms vertical
    const lever = mix(LEVER_START, LEVER_END, p)
    const a = machine.anchors({ lever })
    const arm = (side: Side) =>
      hold(side === 'l' ? a.gripL : a.gripR, side, { thumb: 'out', pole: machine.elbowPole as V3 })
    return {
      pose: {
        root: { pos: hip, pitch: machine.lean },
        neck: { flex: mix(16, 6, p) },
        arms: { l: arm('l'), r: arm('r') },
        legs: LEGS,
      },
      props: { machine: { lever } },
      effort: timing.effort(t),
    }
  },
})
