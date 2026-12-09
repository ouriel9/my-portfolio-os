/**
 * Side back extension (oblique side bend) on the 45° hyperextension bench.
 *
 * The figure is turned sideways on the bench: the RIGHT hip / upper thigh rests
 * on the pad (top edge just below the waist so the trunk overhangs freely),
 * legs straight, feet stacked on the plate with the roller over the outside of
 * the top ankle, arms crossed on the chest. The pelvis and legs stay put; the
 * trunk bends sideways in its own frontal plane — no twisting, no forward or
 * backward bending:
 *   top    — straight line along the incline, finishing ~12° toward the ceiling
 *            (top-side ribs toward the top hip),
 *   bottom — ~35° of lateral flexion toward the floor, stretch along the top side.
 * Shown on the right side; the set is repeated mirrored on the left.
 */
import { BackExtensionBench } from '../props/back-extension-bench'
import type { ArmSpec } from '../rig/pose'
import { mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

const bench = new BackExtensionBench({ position: [0, 0, 0], stance: 'side' })
const HIP = bench.hip
const UP = bench.up
const FWD = bench.forward // belly faces +X

const timing = rep({
  first: 'eccentric',
  eccentric: 2.0,
  bottomPause: 0.8,
  concentric: 1.2,
  topPause: 0.85,
  labels: { eccentric: 'down', concentric: 'up', bottom: 'stretch', top: 'squeeze' },
})

const TOP_LAT = 12 // toward the ceiling (figure's left)
const BOTTOM_LAT = -35 // toward the floor (figure's right)

/** Arms crossed on the chest, hands on the opposite shoulders. */
const CROSSED: ArmSpec = { fk: { flex: 34, abduct: 16, rotate: 80, elbow: 128 }, hand: 'relaxed' }

export const sideBackExtension = defineClip({
  id: 'side-back-extension',
  expect: [
    { joint: 'spineLateral', at: 'start', min: 10, max: 15, source: ['cues'], note: 'top: a little past the straight line, about 10–15° toward the ceiling' },
    { joint: 'spineLateral', at: 'end', min: -40, max: -30, source: ['cues'], note: 'bottom: about 30–40° of side bend' },
    { joint: 'kneeFlex', at: 'all', min: 0, max: 10, source: ['cues'], note: 'legs straight' },
  ],
  title: 'Side back extension (45° bench)',
  durationSec: timing.durationSec,
  // the bench's side stance turns the figure: belly toward +X, left side up and toward −Z
  camera: { azimuthDeg: 82, elevationDeg: 8, zoom: 1.05, facingDeg: 90 },
  phases: timing.phases,
  muscles: { primary: ['obliques'], secondary: ['lower-back'] },
  props: { bench },
  contacts: [
    { landmark: 'lSole', prop: 'bench', anchor: 'plantL', tolerance: 0.01 },
    { landmark: 'rSole', prop: 'bench', anchor: 'plantR', tolerance: 0.01 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = top (slight bend toward the ceiling), 1 = bottom stretch
    const lateral = mix(TOP_LAT, BOTTOM_LAT, p)
    return {
      pose: {
        root: { pos: HIP, up: UP, forward: FWD },
        // lumbar + lower thoracic side bend (the engine splits it over L5/S1 and T12/L1)
        spine: { lateral },
        neck: { flex: 6, lateral: lateral * 0.12 }, // head stays in line with the trunk
        scapula: { l: { protraction: -0.15 }, r: { protraction: -0.15 } },
        arms: { l: CROSSED, r: CROSSED },
        legs: { l: bench.legSpec('l'), r: bench.legSpec('r') },
      },
      effort: timing.effort(t),
    }
  },
})
