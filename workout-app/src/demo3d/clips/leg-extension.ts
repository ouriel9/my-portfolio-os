/**
 * REFERENCE CLIP — Leg extension (machine).
 *
 * Template for seated selectorised machines:
 *   - the machine is fitted to the mannequin: put the pelvis at `machine.hip`
 *     with the machine's recline and the knees sit exactly on the pivot axis,
 *   - drive the machine with one state value (`lever`) and derive the limb
 *     targets from the same value (`machine.ankleAt(lever, x)`),
 *   - hands hold the side handles via `hold(anchor)`.
 */
import { PreloadedLegExtension } from '../props/leg-extension-preloaded'
import { HIP_HALF_WIDTH } from '../rig/proportions'
import { hold, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

// range-of-motion stop below the start (knee ~95°): the stack stays just off the pile between reps
const machine = new PreloadedLegExtension({ position: [0, 0, 0], seatHeight: 0.5, recline: 15, restLever: -10 })

const timing = rep({
  first: 'concentric',
  concentric: 1.15,
  bottomPause: 1.0, // "hold the top for a full second"
  eccentric: 2.6, // slow lowering
  topPause: 0.35,
  labels: { concentric: 'extend', eccentric: 'down', bottom: 'squeeze' },
})

const LEVER_START = -5 // shin a little behind vertical: knee ≈ 95° ("lower to at least 90°")
const LEVER_END = 87 // legs straight "or within a few degrees": knee ≈ 3°
const handles = machine.anchors({ lever: 0 })

export const legExtension = defineClip({
  id: 'leg-extension',
  expect: [
    { joint: 'kneeFlex', at: 'start', min: 90, max: 100, source: ['cues'], note: 'the knee starts at about 90–100° of bend with the stack off its rest' },
    { joint: 'kneeFlex', at: 'end', min: 0, max: 5, source: ['cues'], note: 'legs straight at the top, squeeze' },
    { joint: 'hipFlex', at: 'all', min: 60, max: 90, source: ['cues', 'decision29', 'larsen2025'], note: 'upright seat (decision 29): hip about 90°; a 10–30° recline gives 60–80°' },
  ],
  title: 'Leg extension',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 68, elevationDeg: 12, zoom: 1.1 },
  phases: timing.phases,
  muscles: { primary: ['quads'], secondary: [] },
  props: { machine },
  contacts: [
    { landmark: 'lShinFront', prop: 'machine', anchor: 'shinPadL', tolerance: 0.02 },
    { landmark: 'rShinFront', prop: 'machine', anchor: 'shinPadR', tolerance: 0.02 },
    { landmark: 'sitBones', prop: 'machine', anchor: 'seat', mode: 'surface' },
    { landmark: 'upperBack', prop: 'machine', anchor: 'backrest', mode: 'surface' },
    { landmark: 'lGrip', prop: 'machine', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'machine', anchor: 'handleR' },
  ],
  frame(t) {
    const p = timing.progress(t)
    const lever = mix(LEVER_START, LEVER_END, p)
    const leg = (x: number) => ({
      ankle: machine.ankleAt(lever, x),
      pole: [0, 1, 0.15] as const,
      ankleFlex: mix(6, 14, p), // toes pulled up as the knee locks
    })
    return {
      pose: {
        root: { pos: machine.hip, pitch: -machine.recline },
        spine: { flex: mix(0, 3, p) },
        neck: { flex: 14 },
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
