/**
 * 45° back extension (hyperextension bench), neutral-spine hip hinge.
 *
 * The bench is fitted to the mannequin with the thigh pad's top edge just
 * below the hip crease, so the trunk can fold over it; ankles are locked under
 * the roller, legs straight, arms crossed on the chest. The trunk + pelvis turn
 * as ONE rigid segment about the hip-joint axis (spine and neck angles stay
 * constant — "hinge, don't fold"):
 *   top    — heels, hips, shoulders and head in one straight 45° line (no arch),
 *   bottom — ~90° of hip flexion: the trunk points ~45° below horizontal, head
 *            ~40 cm above the floor, strong hamstring stretch.
 * Tempo 2-1-1-1: slow lowering, pause in the stretch, firm rise, hold the line.
 */
import { BackExtensionBench } from '../props/back-extension-bench'
import type { ArmSpec } from '../rig/pose'
import { DEG } from '../rig/math'
import { mix, rotateAxis } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const bench = new BackExtensionBench({ position: [0, 0, 0] })
const HIP = bench.hip
const UP = bench.up
const FWD = bench.forward
const AXIS = bench.left // hip-joint axis (figure's left = +X)

const timing = rep({
  first: 'eccentric',
  eccentric: 2.0,
  bottomPause: 0.8,
  concentric: 1.15,
  topPause: 0.85,
  labels: { eccentric: 'down', concentric: 'up', bottom: 'stretch', top: 'squeeze' },
})

const HIP_FLEX_BOTTOM = 90

/** Arms crossed on the chest, hands on the opposite shoulders. */
const CROSSED: ArmSpec = { fk: { flex: 34, abduct: 16, rotate: 80, elbow: 128 }, hand: 'relaxed' }

export const backExtension45 = defineClip({
  id: 'back-extension-45',
  expect: [
    { joint: 'trunkThigh', at: 'start', min: -5, max: 5, source: ['cues'], note: 'top: heels, hips, shoulders and head in one straight line' },
    { joint: 'trunkIncline', at: 'start', min: 40, max: 50, source: ['cues'], note: 'top: the line is on the 45° slope' },
    { joint: 'trunkThigh', at: 'end', min: 80, max: 100, source: ['cues'], note: 'bottom: around 90° of hip bend' },
    { joint: 'spineFlex', at: 'all', min: -5, max: 5, source: ['decision29'], note: 'a hip hinge (decision 29): the spine stays neutral' },
    { joint: 'kneeFlex', at: 'all', min: 0, max: 10, source: ['cues'], note: 'legs straight' },
  ],
  title: '45° back extension',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 78, elevationDeg: 10, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['lower-back', 'glutes', 'hamstrings'], secondary: ['upper-back'] },
  props: { bench },
  contacts: [
    { landmark: 'lThighFront', prop: 'bench', anchor: 'pad', mode: 'surface' },
    { landmark: 'rThighFront', prop: 'bench', anchor: 'pad', mode: 'surface' },
    { landmark: 'lSole', prop: 'bench', anchor: 'plantL', tolerance: 0.01 },
    { landmark: 'rSole', prop: 'bench', anchor: 'plantR', tolerance: 0.01 },
    { landmark: 'lCalfBack', prop: 'bench', anchor: 'roller', mode: 'surface' },
    { landmark: 'rCalfBack', prop: 'bench', anchor: 'roller', mode: 'surface' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = straight 45° line, 1 = bottom of the hinge
    const th = mix(0, HIP_FLEX_BOTTOM, p) * DEG
    return {
      pose: {
        root: { pos: HIP, up: rotateAxis(UP, AXIS, th), forward: rotateAxis(FWD, AXIS, th) },
        spine: { flex: 0 },
        neck: { flex: 8 }, // chin lightly tucked, neck in line with the trunk
        scapula: { l: { protraction: -0.15 }, r: { protraction: -0.15 } },
        arms: { l: CROSSED, r: CROSSED },
        legs: { l: bench.legSpec('l'), r: bench.legSpec('r') },
      },
      effort: timing.effort(t),
    }
  },
})
