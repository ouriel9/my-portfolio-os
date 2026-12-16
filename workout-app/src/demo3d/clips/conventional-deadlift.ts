/**
 * Conventional deadlift (double overhand), bar from the floor to lockout.
 *
 * The pull is solved from physical constraints at module load, then played
 * back from a small table:
 *   - the bar travels on a VERTICAL line over the mid-foot,
 *   - the arms are straight hooks (elbows ~5°, never pulling),
 *   - the bar is DRAGGED UP THE LEGS: at every height the front of the
 *     shin / kneecap / thigh is a few millimetres behind the bar,
 *   - the torso angle follows a schedule: nearly constant from the floor to
 *     the knees (the knees extend, the shins go back to vertical), then the
 *     hips extend to a vertical torso (shoulders over hips, no lean back),
 *   - start: shoulders slightly in front of the bar, shins on the bar; the
 *     hip height and knee angle come out of the solve,
 *   - the spine keeps one braced, neutral shape for the whole rep.
 *
 * `newton`, `legBarGap` and `catmull` are reused by the other barbell hinge
 * clips of this batch (Romanian deadlift, bent-over row).
 */
import { Barbell } from '../props'
import { type PoseSpec, type Side, type SolvedPose, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import { DEG, toWorld } from '../rig/math'
import { ANKLE_HEIGHT, FOREARM, LEG_PROFILE, SHANK, THIGH, UPPER_ARM, sampleLimb } from '../rig/proportions'
import { type V3, hold, mix } from './helpers'
import { rep } from './timing'
import { defineClip } from './types'

/* ───────────── shared numerics (exported for the batch's hinge clips) ───────────── */

/** Damped Newton (backtracking line search) on n unknowns with a finite-difference Jacobian. */
export function newton(f: (x: number[]) => number[], x0: number[], iters = 20, h = 1e-4, maxStep = 0.06, tol = 1e-6): number[] {
  const norm = (r: number[]) => Math.hypot(...r)
  let x = [...x0]
  let r = f(x)
  const n = x.length
  for (let it = 0; it < iters && norm(r) > tol; it++) {
    const J: number[][] = r.map(() => new Array(n).fill(0))
    for (let j = 0; j < n; j++) {
      const xp = [...x]
      xp[j] += h
      const rp = f(xp)
      for (let i = 0; i < r.length; i++) J[i][j] = (rp[i] - r[i]) / h
    }
    const dx = solveLinear(J, r.map((v) => -v))
    const big = Math.max(...dx.map(Math.abs))
    let k = big > maxStep ? maxStep / big : 1
    for (let ls = 0; ls < 8; ls++, k *= 0.5) {
      const xn = x.map((v, i) => v + dx[i] * k)
      const rn = f(xn)
      if (norm(rn) < norm(r) || ls === 7) {
        x = xn
        r = rn
        break
      }
    }
  }
  return x
}

/**
 * Straight-arm residual that stays smooth past full reach: distance from the
 * shoulder to the wrist the grip asks for, minus the distance at `elbowDeg`.
 */
export function armResidual(s: SolvedPose, side: Side, grip: V3, elbowDeg: number): number {
  const w = s.joints[`${side}Wrist`]
  const g = landmark(s, `${side}Grip`)
  const want: V3 = [w[0] + grip[0] - g[0], w[1] + grip[1] - g[1], w[2] + grip[2] - g[2]]
  const sh = s.joints[`${side}Shoulder`]
  const e = elbowDeg * DEG
  const d = Math.sqrt(UPPER_ARM * UPPER_ARM + FOREARM * FOREARM + 2 * UPPER_ARM * FOREARM * Math.cos(e))
  return Math.hypot(want[0] - sh[0], want[1] - sh[1], want[2] - sh[2]) - d
}

function solveLinear(A: number[][], b: number[]): number[] {
  const n = b.length
  const M = A.map((row, i) => [...row, b[i]])
  for (let c = 0; c < n; c++) {
    let piv = c
    for (let r = c + 1; r < n; r++) if (Math.abs(M[r][c]) > Math.abs(M[piv][c])) piv = r
    ;[M[c], M[piv]] = [M[piv], M[c]]
    const d = M[c][c] || 1e-12
    for (let r = 0; r < n; r++) {
      if (r === c) continue
      const k = M[r][c] / d
      for (let cc = c; cc <= n; cc++) M[r][cc] -= k * M[c][cc]
    }
  }
  return M.map((row, i) => row[n] / (M[i][i] || 1e-12))
}

/** Same idea for a planted leg: hip-to-ankle distance minus the distance at `kneeDeg`. */
export function legResidual(s: SolvedPose, side: Side, plant: V3, kneeDeg: number): number {
  const hip = s.joints[`${side}Hip`]
  const e = kneeDeg * DEG
  const d = Math.sqrt(THIGH * THIGH + SHANK * SHANK + 2 * THIGH * SHANK * Math.cos(e))
  return Math.hypot(hip[0] - plant[0], hip[1] - plant[1] - ANKLE_HEIGHT, hip[2] - plant[2]) - d
}

/** Uniform Catmull-Rom through table rows (each row a number[]), u ∈ [0, 1]. */
export function catmull(rows: number[][], u: number): number[] {
  const n = rows.length - 1
  const x = Math.min(Math.max(u, 0), 1) * n
  const i = Math.min(Math.floor(x), n - 1)
  const t = x - i
  const p0 = rows[Math.max(i - 1, 0)]
  const p1 = rows[i]
  const p2 = rows[i + 1]
  const p3 = rows[Math.min(i + 2, n)]
  return p1.map((_, k) => {
    const a = p0[k]
    const b = p1[k]
    const c = p2[k]
    const d = p3[k]
    return 0.5 * (2 * b + (-a + c) * t + (2 * a - 5 * b + 4 * c - d) * t * t + (-a + 3 * b - 3 * c + d) * t * t * t)
  })
}

function legFront(f: SolvedPose['frames']['lThigh'], yOffset: number, y: number): V3 {
  const s = sampleLimb(LEG_PROFILE, yOffset + y)
  return toWorld(f, [0, y, (s.ap ?? 0) + s.rap])
}

/**
 * Signed clearance between a bar running along X (centre `bar`) and the front
 * of one leg (shin, kneecap, thigh), measured in the sagittal plane against
 * the leg's front profile line: > 0 = the bar is in front of the leg, < 0 =
 * the bar is inside it.
 */
export function legBarGap(s: SolvedPose, side: Side, bar: V3): number {
  const F = s.frames
  const prof: V3[] = []
  for (let y = SHANK - 0.04; y >= 0.02; y -= 0.008) prof.push(legFront(F[`${side}Shank`], THIGH, y))
  prof.push(landmark(s, `${side}KneeFront`))
  for (let y = THIGH - 0.02; y >= 0.08; y -= 0.008) prof.push(legFront(F[`${side}Thigh`], 0, y))
  let best = Infinity
  let sign = 1
  for (let i = 1; i < prof.length; i++) {
    const a = prof[i - 1]
    const ay = a[1]
    const az = a[2]
    const dy = prof[i][1] - ay
    const dz = prof[i][2] - az
    const l2 = dy * dy + dz * dz || 1e-12
    const qy = bar[1] - ay
    const qz = bar[2] - az
    const t = Math.min(1, Math.max(0, (qy * dy + qz * dz) / l2))
    const d = Math.hypot(qy - dy * t, qz - dz * t)
    if (d < best) {
      best = d
      // front normal of a segment running up the leg: (−dz, dy) in (y, z)
      sign = qy * -dz + qz * dy >= 0 ? 1 : -1
    }
  }
  return sign * best - Barbell.SHAFT_RADIUS
}

/**
 * Re-sample the rows uniformly along the motion (bar travel + hip travel +
 * torso rotation), so the playback speed is even through the whole pull.
 */
export function resample(raw: number[][], n: number): number[][] {
  const cum = [0]
  for (let i = 1; i < raw.length; i++) {
    const [b0, y0, z0, p0] = raw[i - 1]
    const [b1, y1, z1, p1] = raw[i]
    cum.push(cum[i - 1] + Math.hypot(b1 - b0, y1 - y0, z1 - z0, 0.5 * (p1 - p0) * DEG))
  }
  const out: number[][] = []
  for (let k = 0; k <= n; k++) {
    const d = (k / n) * cum[cum.length - 1]
    let i = 1
    while (i < cum.length - 1 && cum[i] < d) i++
    const u = (d - cum[i - 1]) / (cum[i] - cum[i - 1] || 1)
    out.push(raw[i].map((v, j) => mix(raw[i - 1][j], v, u)))
  }
  return out
}

/* ───────────── set-up ───────────── */

const STANCE_X = 0.12 // ankles: heels ~25 cm apart (hip width)
const TOE_OUT = 10
const toe = (sx: number): V3 => [sx * Math.sin(TOE_OUT * DEG), 0, Math.cos(TOE_OUT * DEG)]
const LEGS = {
  l: { plant: [STANCE_X, 0, 0] as V3, toe: toe(1), pole: toe(1.2) },
  r: { plant: [-STANCE_X, 0, 0] as V3, toe: toe(-1), pole: toe(-1.2) },
}
/** Mid-foot: the middle of the shoe, ~7 cm ahead of the ankle joint. */
const BAR_Z = 0.072 * Math.cos(TOE_OUT * DEG)
const GRIP_HW = 0.285 // hands just outside the legs (arms clear the knees)
const bar = new Barbell({ plates: [20, 20], gripHalfWidth: GRIP_HW })
const H_FLOOR = bar.plateRadius // plates resting on the floor
const GAP = 0.004 // bar-to-leg clearance while it is dragged up the legs
const ELBOW = 6 // straight arms, just short of locked (margin for the table interpolation)

/**
 * Lumbar share of the lean at the start set-up (deg), gone by lockout: the pelvis sits this much less
 * pitched than the thorax as the lordosis flattens, so the femur-on-pelvis flexion at lift-off stays
 * inside the normal hip range (about 120–125°) while the torso keeps its angle (`pitch` is the
 * thorax's). The back still reads as flat and braced.
 */
const LUMBAR_START = 10
const DL_SCAPULA = { elevation: -0.15, protraction: 0 }
function body(pitch: number, k: number, y: number, z: number): PoseSpec {
  return {
    root: { pos: [0, y, z], pitch: pitch - LUMBAR_START * (1 - k) },
    spine: { flex: mix(-3, -2, k), lumbar: { flex: LUMBAR_START * (1 - k) } }, // braced, flat back, same shape top to bottom
    neck: { flex: mix(-10, 0, k) }, // in line with the spine, eyes a couple of metres ahead
    // lats set: shoulder blades down and neutral (not pinched back, not rounded forward), the same
    // from the floor to lockout (no shrug, no squeeze at the top)
    scapula: { l: DL_SCAPULA, r: DL_SCAPULA },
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

/** Lockout: torso vertical (no lean back), knees ~3°, bar resting on the thighs, arms long. */
const PITCH_LOCK = 2 // cancels the slight spine extension: thorax vertical, shoulders over hips

// ── start: bar on the floor over the mid-foot, shins touching it, arms straight; torso ~32°
//    above horizontal → the hips sit above the knees and below the shoulders, and the
//    shoulders end up in front of the bar (arms angled slightly back).
const START_PITCH = 61
/** 0 at the start set-up … 1 at lockout: blends neck / scapula / spine details with the torso angle. */
const kOf = (pitch: number) => Math.min(1, Math.max(0, (START_PITCH - pitch) / (START_PITCH - PITCH_LOCK)))
/*
 * The pull, per bar height s ∈ [0, 1]:
 *   floor → knee: torso angle prescribed (rises only ~6°), solve hip height & fore-aft
 *                 for straight arms + shin contact → the knees extend, shins go vertical;
 *   knee → lockout: knee angle prescribed (straightens steadily, never re-bends),
 *                 solve hips + torso angle for straight arms + thigh contact.
 */
const H_KNEE = 0.5 // ≈ kneecap height once the shins are vertical
const RISE_TO_KNEE = 6 // deg of torso rise between the floor and the knee
const N1 = 12 // rows floor → knee (uniform in bar height)
const N2 = 20 // rows knee → lockout (denser toward lockout, where the hips come through)
/**
 * Solve the whole pull (≈ 2–3 k pose solves). Done lazily on first use and
 * memoised, so loading the clip registry stays cheap; the result is
 * deterministic, so frame() stays pure.
 */
function solvePull() {
  const START = (() => {
    const [y, z] = newton(
      ([y, z]) => {
        const { pose, c } = full(START_PITCH, 0, y, z, H_FLOOR)
        const s = solvePose(pose)
        return [legBarGap(s, 'l', c) - GAP, armResidual(s, 'l', gripL(c), ELBOW)]
      },
      [0.6, -0.3],
      40,
    )
    return { y, z, pitch: START_PITCH }
  })()

  /** Raw rows [barY, pelvisY, pelvisZ, pitch]. */
  const RAW: number[][] = [[H_FLOOR, START.y, START.z, START.pitch]]
  {
    let [y, z] = [START.y, START.z]
    let pitch = START.pitch
    for (let i = 1; i <= N1; i++) {
      const barY = mix(H_FLOOR, H_KNEE, i / N1)
      pitch = START.pitch - RISE_TO_KNEE * (i / N1)
      const pt = pitch
      ;[y, z] = newton(
        ([y, z]) => {
          const { pose, c } = full(pt, kOf(pt), y, z, barY)
          const sp = solvePose(pose)
          return [legBarGap(sp, 'l', c) - GAP, armResidual(sp, 'l', gripL(c), ELBOW)]
        },
        [y, z],
      )
      RAW.push([barY, y, z, pitch])
    }
    const { pose } = full(pitch, kOf(pitch), y, z, H_KNEE)
    const kneeAtKnee = solvePose(pose).angles.lKnee
    const pitchAtKnee = pitch
    // hips and knees extend together (the knees lead a little): one progress value f
    let barY = H_KNEE
    for (let i = 1; i <= N2; i++) {
      const f = 1 - Math.pow(1 - i / N2, 1.6)
      const pt = mix(pitchAtKnee, PITCH_LOCK, f)
      const knee = mix(kneeAtKnee, 3, Math.pow(f, 0.8))
      ;[y, z, barY] = newton(
        ([y, z, by]) => {
          const { pose, c } = full(pt, kOf(pt), y, z, by)
          const sp = solvePose(pose)
          return [legResidual(sp, 'l', LEGS.l.plant, knee), legBarGap(sp, 'l', c) - GAP, armResidual(sp, 'l', gripL(c), ELBOW)]
        },
        [y, z, barY],
      )
      RAW.push([barY, y, z, pt])
    }
  }
  const LOCK = { barY: RAW[RAW.length - 1][0], y: RAW[RAW.length - 1][1], z: RAW[RAW.length - 1][2] }
  /** Rows [barY, pelvisY, pelvisZ, pitch, k]; k: 0 = start set-up … 1 = lockout (neck / scapula / spine details). */
  const TABLE = resample(RAW, 40).map((r) => [...r, kOf(r[3])])
  return { START, RAW, LOCK, TABLE }
}
let PULL: ReturnType<typeof solvePull> | undefined
const pull = () => (PULL ??= solvePull())

const timing = rep({
  first: 'concentric',
  concentric: 1.25,
  bottomPause: 0.5,
  eccentric: 2.0,
  topPause: 0.55,
  labels: { concentric: 'pull', eccentric: 'down', bottom: 'hold', top: 'hold' },
})

export const conventionalDeadlift = defineClip({
  id: 'conventional-deadlift',
  expect: [
    { joint: 'thighIncline', at: 'start', min: 60, max: 75, source: ['escamilla2000'], note: 'lift-off: thigh about 60–75° from vertical' },
    { joint: 'trunkIncline', at: 'start', min: 45, max: 60, source: ['escamilla2000'], note: 'lift-off: trunk about 45–60° from vertical' },
    { joint: 'kneeFlex', at: 'start', min: 60, max: 80, source: ['escamilla2000'], note: 'lift-off: knee flexion about 60–80°' },
    { joint: 'kneeFlex', at: 'end', min: 0, max: 10, source: ['cues'], note: 'lockout: knees straight' },
    { joint: 'trunkThigh', at: 'end', min: -5, max: 5, source: ['cues'], note: 'lockout: hips straight, shoulders stacked over the hips' },
    { joint: 'elbowFlex', at: 'all', min: 0, max: 10, source: ['cues'], note: 'arms hang straight' },
    { joint: 'hipFlex', at: 'all', min: -10, max: 125, source: ['aaos1965', 'roach1991'], note: 'hip (femur on pelvis) within the 120–125° flexion norm' },
    { path: 'midfoot', prop: 'bar', anchor: 'center', max: 0.05, source: ['cues'], note: 'the bar travels in a straight vertical line over the middle of the foot' },
  ],
  title: 'Conventional deadlift',
  durationSec: timing.durationSec,
  // front-left three-quarter: back angle and bar path still read, and the near plate no longer
  // hides the shins (start) or the hips (lockout) as it does from the side
  camera: { azimuthDeg: 55, elevationDeg: 10, zoom: 1.05 },
  phases: timing.phases,
  muscles: { primary: ['glutes', 'hamstrings', 'lower-back'], secondary: ['quads', 'adductors', 'upper-back', 'traps', 'lats', 'forearms'] },
  props: { bar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
  ],
  frame(t) {
    const p = timing.progress(t) // 0 = bar on the floor, 1 = lockout
    const [barY, y, z, pitch, k] = catmull(pull().TABLE, p)
    const { pose, c } = full(pitch, k, y, z, barY)
    return { pose, props: { bar: { center: c } }, effort: timing.effort(t) }
  },
})

/** Exposed for tests / docs. */
export const deadliftSetup = { BAR_Z, H_FLOOR, solved: pull }
