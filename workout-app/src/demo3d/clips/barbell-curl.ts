/**
 * Barbell curl (standing, straight bar, shoulder-width underhand grip).
 *
 * Setup: standing tall, feet hip-width, knees soft, glutes braced; the bar
 * hangs at arm's length against the front of the thighs (the forward tilt of
 * the arms that makes the bar touch the thighs is solved from the anatomy).
 *
 * Movement: elbows only. Pass 1 poses the arms with FK relative to the thorax
 * (upper arms pinned at the sides, drifting forward ≤ ~14° at the very top) and
 * reads where the fists are; the bar follows that arc in the sagittal plane
 * (its grips stay exactly shoulder-width apart). Pass 2 closes the hands on
 * the bar (thumbs 'out' = underhand) with the elbows aimed where FK put them.
 * The bar finishes in front of the upper chest, just under the chin; the torso
 * and legs never move (no swing).
 */
import { Barbell } from '../props'
import { type ArmSpec, type PoseSpec, type Side, solvePose } from '../rig/pose'
import { LEG_PROFILE, sampleLimb } from '../rig/proportions'
import { type V3, add, hold, mix, scale, solve1d } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

/** Hand centres 43 cm apart ≈ shoulder width. */
const GRIP_HW = 0.215
const bar = new Barbell({ plates: [10], gripHalfWidth: GRIP_HW })
const BAR_AXIS: V3 = [1, 0, 0]

const timing = rep({
  first: 'concentric',
  concentric: 1.1,
  bottomPause: 0.8,
  eccentric: 2.6,
  topPause: 0.15,
  labels: { concentric: 'curl', eccentric: 'down', bottom: 'squeeze' },
})

const BODY: PoseSpec = {
  root: { pos: [0, 0.936, 0], pitch: 0 },
  spine: { flex: -1 },
  neck: { flex: 3 },
  scapula: { l: { elevation: -0.25, protraction: -0.3 }, r: { elevation: -0.25, protraction: -0.3 } },
  legs: {
    l: { plant: [0.125, 0, 0.01], toe: [0.14, 0, 1] },
    r: { plant: [-0.125, 0, 0.01], toe: [-0.14, 0, 1] },
  },
}
const hipC = solvePose(BODY).joints.pelvis

function fkArm(flex: number, p: number): ArmSpec {
  return {
    fk: { flex, abduct: 2, rotate: 0, elbow: mix(5, 138, p) },
    pronation: -86,
  }
}
/** Sagittal (y, z) of the fists for an FK arm. */
function fist(flex: number, p: number): V3 {
  const s = solvePose({ ...BODY, arms: { l: fkArm(flex, p), r: fkArm(flex, p) } })
  return s.joints.lGrip
}

// ── bottom: the arms tilt forward just enough for the bar to rest on the front of the thighs
const BAR_CLEAR = Barbell.SHAFT_RADIUS + 0.004
const FLEX0 = solve1d((f) => {
  const g = fist(f, 0)
  const down = hipC[1] - g[1]
  const thighFront = hipC[2] + sampleLimb(LEG_PROFILE, down).rap
  return g[2] - (thighFront + BAR_CLEAR)
}, 0, 20)
const FLEX_TOP = FLEX0 + 8

/** Upper-arm flexion over the rep: pinned until the forearm passes horizontal, then a small drift forward. */
function flexAt(p: number) {
  const d = Math.max(0, (p - 0.5) / 0.5)
  return mix(FLEX0, FLEX_TOP, d * d)
}

export const barbellCurl = defineClip({
  id: 'barbell-curl',
  expect: [
    { joint: 'elbowFlex', at: 'start', min: 0, max: 10, source: ['cues'], note: 'forearms hang straight down in line with the upper arms' },
    { joint: 'upperArmIncline', at: 'all', min: 0, max: 20, source: ['cues'], note: 'upper arms almost still; a few centimetres forward at the top' },
    { joint: 'elbowFlex', at: 'end', min: 120, max: 150, source: ['aaos1965'], note: 'a full curl ends near the 145–150° elbow-flexion limit' },
  ],
  title: 'Barbell curl',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 62, elevationDeg: 8, fit: 'figure', zoom: 1.0 },
  phases: timing.phases,
  muscles: { primary: ['biceps'], secondary: ['brachialis', 'forearms'] },
  props: { bar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
  ],
  frame(t) {
    const p = timing.progress(t)
    const f = flexAt(p)
    // pass 1: FK arms → fist arc + elbow positions
    const fk = solvePose({ ...BODY, arms: { l: fkArm(f, p), r: fkArm(f, p) } })
    const g = fk.joints.lGrip
    const center: V3 = [0, g[1], g[2]]
    const a = bar.anchors({ center, axis: BAR_AXIS })
    // pass 2: underhand grip on the bar, elbows aimed back where FK put them
    const back = scale(fk.frames.thorax.z, -0.3)
    const arm = (side: Side) =>
      hold(side === 'l' ? a.gripL : a.gripR, side, {
        thumb: 'out',
        poleTarget: add(side === 'l' ? fk.joints.lElbow : fk.joints.rElbow, back),
        wristFlex: mix(0, 5, p),
      })
    return {
      pose: { ...BODY, arms: { l: arm('l'), r: arm('r') } },
      props: { bar: { center, axis: BAR_AXIS } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for tests / docs. */
export const barbellCurlSetup = { FLEX0, FLEX_TOP, GRIP_HW }
