/**
 * Lying EZ-bar skull crusher (flat bench).
 *
 *   - supine on a flat bench, head supported near the end of the pad, feet
 *     flat on the floor, blades lightly set,
 *   - overhand grip on the INNER angled sections of the EZ bar (hands ~22 cm
 *     apart), wrists neutral,
 *   - the upper arms are FIXED, tilted ~14° back toward the head with the
 *     elbows pointing at the ceiling about shoulder-width apart; only the
 *     elbows move: the bar travels on an arc around the elbows from straight
 *     arms (bar over the forehead) down to just above / behind the hairline.
 */
import { Bench, EzBar } from '../props'
import { type Side, solvePose } from '../rig/pose'
import { FOREARM, GRIP_OFFSET, UPPER_ARM } from '../rig/proportions'
import { type V3, add, addScaled, cross, dist, hold, mix, normalize, rotateAxis, scale, solve1d } from './helpers'
import { settleSupine } from './b1-bench-body'
import { rep } from './timing'
import { defineClip } from './types'

const bench = new Bench({ position: [0, 0, 0] })
const ez = new EzBar({ plates: [10] })

// ── body: head supported near the end of the pad, mild arch
const { BASE, solved, N, HEAD } = settleSupine(bench, { tilt: 6, hipAlong: -0.02, scap: { elevation: -0.3, protraction: -0.4 } })
const X: V3 = [1, 0, 0]

// ── fixed upper arms: from vertical, tilted 14° toward the head; elbows ~shoulder width
const UA_TILT = 14 * (Math.PI / 180)
const uaDir: V3 = normalize(add(scale(N, Math.cos(UA_TILT)), scale(HEAD, Math.sin(UA_TILT))))
const ELBOW_X = 0.14 // elbows a little inside the shoulders (~29 cm apart), pointing at the ceiling
const POLE_OUT = 0.03
const elbowOf = (side: Side): V3 => {
  const sh = side === 'l' ? solved.joints.lShoulder : solved.joints.rShoulder
  const sx = side === 'l' ? 1 : -1
  // keep |shoulder → elbow| = upper-arm length with the elbow at ±ELBOW_X
  const dx = sx * ELBOW_X - sh[0]
  const inPlane = Math.sqrt(UPPER_ARM * UPPER_ARM - dx * dx)
  return [sx * ELBOW_X, sh[1] + uaDir[1] * inPlane, sh[2] + uaDir[2] * inPlane]
}
const E_L = elbowOf('l')
const E_MID: V3 = [0, E_L[1], E_L[2]]

// ── the bar centre on a circle around the elbow axis (X): angle = elbow flexion
const ezProbe = ez.anchors({ center: [0, 0, 0], axis: X, up: N })
const GRIP_X = ezProbe.gripCloseL.p[0]
const R = Math.sqrt(Math.max(0, (FOREARM + GRIP_OFFSET[1]) ** 2 + GRIP_OFFSET[2] ** 2 - (ELBOW_X - GRIP_X) ** 2))
/** Bar centre for elbow flexion `deg` (0 = forearm in line with the upper arm). */
function barAt(deg: number): V3 {
  const d = rotateAxis(uaDir, X, -(deg * Math.PI) / 180) // folds toward the head end
  return addScaled(E_MID, d, R)
}
// the camber bows away from the palms; the bar's "up" turns with the forearms
function barUp(deg: number): V3 {
  const d = rotateAxis(uaDir, X, -(deg * Math.PI) / 180)
  return normalize(cross(X, d)) // perpendicular to the forearm plane direction, toward the feet at the start
}

function arms(c: V3, up: V3) {
  const a = ez.anchors({ center: c, axis: X, up })
  const mk = (side: Side) => {
    const anchor = side === 'l' ? a.gripCloseL : a.gripCloseR
    // overhand: thumbs point along each angled section toward the middle of the bar
    const sx = side === 'l' ? 1 : -1
    return { ...hold(anchor, side, { thumb: scale(anchor.axis!, -1) }), poleTarget: add(addScaled(elbowOf(side), uaDir, -0.2), [sx * POLE_OUT, 0, 0]), wristFlex: 0 }
  }
  return { l: mk('l'), r: mk('r') }
}

// ── range: start ~6° short of lockout; bottom = bar ~4 cm off the head near the hairline
const headC = (() => {
  const h = solved.frames.head
  return add(h.o, add(scale(h.y, 0.085), scale(h.z, 0.022)))
})()
const HEAD_R = 0.1
const START = 6
const BOTTOM = solve1d((deg) => dist(barAt(deg), headC) - (HEAD_R + 0.014 + 0.04), 60, 140)

const timing = rep({ first: 'eccentric', eccentric: 2.4, bottomPause: 0.3, concentric: 1.1, topPause: 0.5, labels: { eccentric: 'down', concentric: 'extend', bottom: 'stretch' } })

const hip = solved.joints.pelvis
const FEET = {
  l: { plant: [0.3, 0, hip[2] + 0.42] as V3, toe: [0.35, 0, 1] as V3 },
  r: { plant: [-0.3, 0, hip[2] + 0.42] as V3, toe: [-0.35, 0, 1] as V3 },
}

export const lyingEzBarSkullCrusher = defineClip({
  id: 'lying-ez-bar-skull-crusher',
  expect: [
    { joint: 'upperArmIncline', at: 'all', min: 165, max: 170, source: ['cues'], note: 'upper arms tilted back about 10–15° from vertical and fixed' },
    { joint: 'elbowFlex', at: 'start', min: 0, max: 15, source: ['cues'], note: 'top: elbows straight, just short of a hard lockout' },
    { joint: 'elbowFlex', at: 'end', min: 76, max: 91, source: ['cues'], note: '"stop when the forearms are slightly past parallel": with the 14° tilt, forearms parallel = 76° of elbow flexion', waive: 'The same cue asks for the bar "a few centimetres above the hairline or slightly behind the head", which needs about 120° with the arms tilted back 14°; the clip follows that sentence. The two sentences disagree; a request to reword the cue is filed (docs/v3-requests/ana.md).' },
    { joint: 'kneeFlex', at: 'all', min: 80, max: 100, source: ['cues'], note: 'feet flat, knees about 90°' },
  ],
  title: 'Lying EZ-bar skull crusher',
  durationSec: timing.durationSec,
  camera: { azimuthDeg: 72, elevationDeg: 14, zoom: 1.0 },
  phases: timing.phases,
  muscles: { primary: ['triceps'], secondary: ['forearms'] },
  props: { bench, ez },
  contacts: [
    { landmark: 'lGrip', prop: 'ez', anchor: 'gripCloseL' },
    { landmark: 'rGrip', prop: 'ez', anchor: 'gripCloseR' },
    { landmark: 'upperBack', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'sacrum', prop: 'bench', anchor: 'backPad', mode: 'surface' },
    { landmark: 'headBack', prop: 'bench', anchor: 'backPad', mode: 'surface', tolerance: 0.025 },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = arms extended, 1 = bar by the hairline
    const deg = mix(START, BOTTOM, p)
    const c = barAt(deg)
    const up = barUp(deg)
    return {
      pose: { ...BASE, arms: arms(c, up), legs: FEET },
      props: { ez: { center: c, axis: X, up } },
      effort: timing.effort(t),
    }
  },
})

/** Exposed for tests / docs. */
export const skullCrusherSetup = { E_L, R, BOTTOM, elbowAtBottom: () => solvePose({ ...BASE, arms: arms(barAt(BOTTOM), barUp(BOTTOM)) }).joints.lElbow }
