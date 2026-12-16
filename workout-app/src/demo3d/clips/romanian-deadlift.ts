/**
 * Romanian deadlift (barbell, double overhand).
 *
 * A pure hip hinge solved from constraints at module load (same machinery as
 * the conventional deadlift):
 *   - the torso pivots about the hips as one rigid, neutral unit (fixed spine
 *     shape), from vertical to ~10° above horizontal,
 *   - the knees stay soft and nearly fixed (16° → 20°), the shins near vertical,
 *   - the shoulder blades stay in one place (down, lats on, neither pinched nor
 *     rounded forward) from the top to the bottom,
 *   - the bar stays on a VERTICAL line over the mid-foot and SLIDES DOWN THE
 *     LEGS: the front of the thigh is a few millimetres behind it, the shin
 *     about 1 cm, from the hips down to mid-shin (~41 cm off the floor),
 *   - the arms hang long (elbows ~6°): for each torso angle the hip height and
 *     fore-aft position are solved so the hands still reach the bar — the
 *     hips travel ~10 cm straight back, ending behind the heels.
 */
import { Barbell } from '../props'
import { type PoseSpec, type Side, solvePose } from '../rig/pose'
import { DEG } from '../rig/math'
import { type V3, hold, mix } from './helpers'
import { armResidual, catmull, legBarGap, legResidual, newton, resample } from './conventional-deadlift'
import { rep } from './timing'
import { defineClip } from './types'

const STANCE_X = 0.12 // heels ~25 cm apart (hip width)
const TOE_OUT = 6
const toe = (sx: number): V3 => [sx * Math.sin(TOE_OUT * DEG), 0, Math.cos(TOE_OUT * DEG)]
const LEGS = {
  l: { plant: [STANCE_X, 0, 0] as V3, toe: toe(1), pole: toe(1.2) },
  r: { plant: [-STANCE_X, 0, 0] as V3, toe: toe(-1), pole: toe(-1.2) },
}
const BAR_Z = 0.072 * Math.cos(TOE_OUT * DEG) // over the mid-foot
const GRIP_HW = 0.26 // overhand, hands just outside the thighs
const bar = new Barbell({ plates: [20, 20], gripHalfWidth: GRIP_HW })
/** Bar-to-leg clearance: glued to the thighs, within ~1 cm of the shins at the bottom. */
const gapAt = (u: number) => mix(0.004, 0.011, u * u)
const ELBOW = 6

const PITCH_TOP = 4 // with the braced spine the thorax is ~vertical: standing tall, no lean back
const KNEE_TOP = 16 // soft knees (15–20°), locked in
const KNEE_BOTTOM = 20 // barely changes (hinge, not squat): ≤ 5° more than at the top
const RDL_SCAPULA = { elevation: -0.15, protraction: -0.15 }
const BAR_BOTTOM = 0.415 // mid-shin: the hamstring stretch with the torso ~10° above horizontal, plates well off the floor

function body(pitch: number, k: number, y: number, z: number): PoseSpec {
  return {
    root: { pos: [0, y, z], pitch },
    spine: { flex: -2.5 }, // long, neutral spine: identical shape top to bottom
    neck: { flex: mix(0, -12, k) }, // head in line, eyes drift to the floor ~1 m ahead
    scapula: { l: RDL_SCAPULA, r: RDL_SCAPULA }, // shoulders down, lats on: one position all rep
    legs: LEGS,
  }
}
const arm = (side: Side, a: ReturnType<Barbell['anchors']>) =>
  hold(side === 'l' ? a.gripL : a.gripR, side, { thumb: 'in', pole: [0.45, -0.1, -1], poleSpace: 'body' })
function full(pitch: number, k: number, y: number, z: number, barY: number): { pose: PoseSpec; c: V3 } {
  const c: V3 = [0, barY, BAR_Z]
  const a = bar.anchors({ center: c })
  return { pose: { ...body(pitch, k, y, z), arms: { l: arm('l', a), r: arm('r', a) } }, c }
}
const gripL = (c: V3): V3 => bar.gripAt({ center: c }, GRIP_HW)
const R = DEG

/** Hinge depth 0..1 → [y, z, barY] for a torso pitch and knee angle (bar on the legs, arms long). */
function solveAt(pitch: number, knee: number, k: number, guess: number[]): number[] {
  return newton(
    ([y, z, by]) => {
      const { pose, c } = full(pitch, k, y, z, by)
      const s = solvePose(pose)
      return [legResidual(s, 'l', LEGS.l.plant, knee), legBarGap(s, 'l', c) - gapAt(k), armResidual(s, 'l', gripL(c), ELBOW)]
    },
    guess,
    30,
  )
}

/** Solve the hinge (lazily on first use, memoised: keeps registry loading cheap; deterministic). */
function solveHinge() {
  // bottom: the torso angle at which the bar reaches mid-shin
  const BOTTOM = (() => {
    const [y, z, pr] = newton(
      ([y, z, pr]) => {
        const { pose, c } = full(pr / R, 1, y, z, BAR_BOTTOM)
        const s = solvePose(pose)
        return [legResidual(s, 'l', LEGS.l.plant, KNEE_BOTTOM), legBarGap(s, 'l', c) - gapAt(1), armResidual(s, 'l', gripL(c), ELBOW)]
      },
      [0.85, -0.2, 72 * R],
      40,
    )
    return { y, z, pitch: pr / R }
  })()

  /** Rows [barY, pelvisY, pelvisZ, pitch, k] from standing (k = 0) to the bottom (k = 1). */
  const RAW: number[][] = []
  {
    let g = [0.9, -0.02, 0.75]
    const N = 24
    for (let i = 0; i <= N; i++) {
      const u = i / N
      const pitch = mix(PITCH_TOP, BOTTOM.pitch, u)
      const [y, z, by] = (g = solveAt(pitch, mix(KNEE_TOP, KNEE_BOTTOM, u), u, g))
      RAW.push([by, y, z, pitch, u])
    }
  }
  const TABLE = resample(RAW, 36)
  return { BOTTOM, RAW, TABLE }
}
let HINGE: ReturnType<typeof solveHinge> | undefined
const hinge = () => (HINGE ??= solveHinge())

const timing = rep({ first: 'eccentric', eccentric: 2.7, bottomPause: 0.25, concentric: 1.15, topPause: 0.6 })

export const romanianDeadlift = defineClip({
  id: 'romanian-deadlift',
  expect: [
    { joint: 'kneeFlex', at: 'all', min: 15, max: 20, source: ['cues'], note: 'soft knees, about 15–20°, kept all the way down and up' },
    { joint: 'trunkIncline', at: 'end', min: 60, max: 90, source: ['cues'], note: 'hinge until the hamstrings stop you, torso toward horizontal' },
    { joint: 'elbowFlex', at: 'all', min: 0, max: 10, source: ['cues'], note: 'arms hang straight' },
    { path: 'midfoot', prop: 'bar', anchor: 'center', max: 0.05, source: ['cues'], note: 'the bar moves in a straight vertical line over the middle of the foot' },
  ],
  title: 'Romanian deadlift',
  durationSec: timing.durationSec,
  // front-left three-quarter: the hinge still reads, and the near plate no longer hides the bar
  // sliding down the thighs (top) or the shins (bottom) as it does from the side
  camera: { azimuthDeg: 55, elevationDeg: 10, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['hamstrings', 'glutes'], secondary: ['lower-back', 'adductors', 'upper-back', 'forearms'] },
  props: { bar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = standing, 1 = bar at mid-shin
    const [barY, y, z, pitch, k] = catmull(hinge().TABLE, p)
    const { pose, c } = full(pitch, k, y, z, barY)
    return { pose, props: { bar: { center: c } }, effort: timing.effort(t) }
  },
})

/** Exposed for tests / docs. */
export const rdlSetup = { BAR_Z, solved: hinge }
