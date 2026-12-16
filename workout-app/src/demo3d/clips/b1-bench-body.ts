/**
 * Batch-1 shared set-up for bench work (decline / incline / flat presses,
 * skull crushers, seated presses). Everything is derived from the bench
 * anchors and the anatomy, the same way the reference bench press does it:
 *   - `settleSupine`: lay an arched torso on the back pad so the glutes and the
 *     upper back touch together, then rest the head on the pad. Works for flat,
 *     decline (raisePlates) and incline (angle) benches; optional seat contact.
 *   - `torsoSurface`: a point on the front/back torso surface at height r.
 *   - `solveForearmVerticalGrip`: the bar grip width that makes the forearms
 *     vertical (world) at the bottom of a press.
 */
import type { Bench } from '../props'
import { type PoseSpec, type SolvedPose, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import { LUMBAR_LENGTH, LUMBAR_ORIGIN, UPPER_ARM, FOREARM, sampleTorso } from '../rig/proportions'
import { toWorld } from '../rig/math'
import { type V3, add, addScaled, bezier2, dist, dot, restOn, scale, solve1d, sub } from './helpers'

export const SCAP_BENCH = { elevation: -0.45, protraction: -0.75 } // shoulder blades down & back

/** World point on the front (+1) or back (−1) torso surface at height r above the hip line (same maths as landmarks). */
export function torsoSurface(s: SolvedPose, r: number, side: 1 | -1): V3 {
  const st = sampleTorso(r)
  const z = side > 0 ? st.front : st.back
  if (r < 0.08) return toWorld(s.frames.pelvis, [0, r, z])
  const lumbarR = LUMBAR_ORIGIN[1]
  if (r < 0.25) return toWorld(s.frames.lumbar, [0, r - lumbarR, z - LUMBAR_ORIGIN[2]])
  return toWorld(s.frames.thorax, [0, r - (lumbarR + LUMBAR_LENGTH), z - LUMBAR_ORIGIN[2]])
}

const along = (p: V3, o: V3, n: V3) => dot(sub(p, o), n)

export interface SupineOpts {
  /** Pelvis head-ward axis lifted off the pad (deg) — sets the arch with the spine extension. */
  tilt?: number
  /** Pelvis centre relative to the hinge along the pad (+ = toward the head end, − = toward the seat). */
  hipAlong?: number
  /** Head contact: extra gap of the back of the skull above the pad (m). */
  headGap?: number
  scap?: { elevation: number; protraction: number }
  /** If set, slide the body along the back pad until the sit bones rest on the seat (incline benches). */
  seat?: boolean
}

export interface SupineSetup {
  BASE: PoseSpec
  solved: SolvedPose
  EXT: number
  NECK: number
  /** Back-pad normal, head-ward direction along the pad, a point on the pad. */
  N: V3
  HEAD: V3
  PAD: V3
}

/** Lay the figure supine on the bench's back pad with a moderate arch (glutes, upper back and head on the pad). */
export function settleSupine(bench: Bench, opts: SupineOpts = {}): SupineSetup {
  const PAD = bench.padPoint(0.3)
  const N = bench.padNormal(1)
  const HEAD = bench.headward
  const tr = ((opts.tilt ?? 9) * Math.PI) / 180
  const UPV = add(scale(HEAD, Math.cos(tr)), scale(N, Math.sin(tr)))
  const FWD = add(scale(N, Math.cos(tr)), scale(HEAD, -Math.sin(tr)))
  const scap = opts.scap ?? SCAP_BENCH

  const torso = (hipAlong: number, spineExt: number, neckFlex: number): PoseSpec => ({
    root: { pos: addScaled(bench.padPoint(hipAlong), N, 0.12), forward: FWD, up: UPV },
    spine: { flex: -spineExt, thorax: { flex: 0 } },
    neck: { flex: neckFlex },
    scapula: { l: scap, r: scap },
  })
  const ext = (hipAlong: number) =>
    solve1d((e) => {
      const s = solvePose(torso(hipAlong, e, 0))
      return along(landmark(s, 'upperBack'), PAD, N) - along(landmark(s, 'sacrum'), PAD, N)
    }, 0, 40)

  let hipAlong = opts.hipAlong ?? -0.06
  if (opts.seat) {
    // slide along the back pad until the sit bones meet the seat plane
    const seatP = bench.padPoint(-0.1)
    const seatN = bench.padNormal(-1)
    hipAlong = solve1d((h) => {
      const e = ext(h)
      const s = solvePose(restOn(torso(h, e, 0), ['sacrum', 'upperBack'], PAD, N))
      return along(landmark(s, 'sitBones'), seatP, seatN) - 0.006
    }, -0.25, 0.35)
  }
  const EXT = ext(hipAlong)
  const NECK = solve1d((nf) => {
    const s = solvePose(restOn(torso(hipAlong, EXT, nf), ['sacrum', 'upperBack'], PAD, N))
    return along(landmark(s, 'headBack'), PAD, N) - (opts.headGap ?? 0.004)
  }, -30, 45)
  const BASE = restOn(torso(hipAlong, EXT, NECK), ['sacrum', 'upperBack'], PAD, N, 0.006)
  return { BASE, solved: solvePose(BASE), EXT, NECK, N, HEAD, PAD }
}

/**
 * Bar half-width that puts each wrist directly above its elbow (forearm vertical
 * in the world) for a bar centred at `barC`, using the clip's own arm spec.
 */
export function solveForearmVerticalGrip(
  base: PoseSpec,
  barC: V3,
  arm: (side: 'l' | 'r', c: V3, hw: number) => NonNullable<NonNullable<PoseSpec['arms']>['l']>,
  lo = 0.28,
  hi = 0.56,
): number {
  return solve1d((hw) => {
    const s = solvePose({ ...base, arms: { l: arm('l', barC, hw), r: arm('r', barC, hw) } })
    const want = sub(s.joints.lWrist, [0, FOREARM, 0])
    return dist(s.joints.lShoulder, want) - UPPER_ARM
  }, lo, hi)
}

/* ───────────────────────── Dumbbell presses on a bench ───────────────────────── */

export interface DbPressOpts {
  /** Torso height (r) of the line the dumbbells come down beside (chest level). */
  touchR: number
  /** Lockout position along the body: 0 = over the touch line, 1 = over the shoulder joints. */
  topToward: number
  /** Handles turned from pronated (left-right) toward neutral, degrees. */
  handleTurn: number
  /** Gap between the inner dumbbell heads at lockout (m). Default 0.06. */
  topGap?: number
  /** Handle height relative to the chest surface at the bottom (m). Default 0. */
  bottomDrop?: number
  /** Elbow flexion at lockout (deg). Default 9. */
  topElbow?: number
  /** Cap on the bottom half-width between the handles (m). */
  maxHalfWidth?: number
  /** Outward bow of the hand path at mid-height (m). Default 0.035. */
  bow?: number
  /** Outward bias of the elbow pole (m). Default 0.05. */
  poleOut?: number
}

/**
 * Two dumbbells pressed from beside the chest (forearms vertical) to straight
 * arms over the chest along a gentle "up, then in" arc. Returns a per-progress
 * evaluator (p = 0 lockout, 1 bottom) giving the grip arm specs and the
 * dumbbell states.
 */
export function makeDumbbellPress(setup: SupineSetup, o: DbPressOpts) {
  const { BASE, solved, HEAD } = setup
  const X: V3 = [1, 0, 0]
  const hz = normalizeH(HEAD)
  const turn = (o.handleTurn * Math.PI) / 180
  const thumbOf = (side: 'l' | 'r'): V3 => {
    const sx = side === 'l' ? 1 : -1
    // pronated: thumbs point to the midline; neutral: thumbs toward the head
    return add(scale(X, -sx * Math.cos(turn)), scale(hz, Math.sin(turn)))
  }
  const poleOut = o.poleOut ?? 0.05
  const arm = (side: 'l' | 'r', c: V3, hw: number) => {
    const sx = side === 'l' ? 1 : -1
    const grip = add(c, scale(X, sx * hw))
    return { grip, thumb: thumbOf(side), wristFlex: -8, poleTarget: add(grip, [sx * poleOut, -0.55, 0]) as V3 }
  }
  const touch = torsoSurface(solved, o.touchR, 1)
  const shMid = scale(add(solved.joints.lShoulder, solved.joints.rShoulder), 0.5)
  // bottom line: at chest-surface height, beside the chest
  const bottomC: V3 = [0, touch[1] + (o.bottomDrop ?? 0), touch[2]]
  const BOTTOM_HW = Math.min(o.maxHalfWidth ?? 0.5, solveForearmVerticalGrip(BASE, bottomC, arm, 0.3, 0.55))
  // lockout: inner heads `topGap` apart (head half-length 0.134, radius 0.075)
  const TOP_HW = (o.topGap ?? 0.06) / 2 + 0.134 * Math.cos(turn) + 0.075 * Math.sin(turn)
  const topZ = touch[2] + (shMid[2] - touch[2]) * o.topToward
  const topY = solve1d((y) => solvePose({ ...BASE, arms: { l: arm('l', [0, y, topZ], TOP_HW), r: arm('r', [0, y, topZ], TOP_HW) } }).angles.lElbow - (o.topElbow ?? 9), touch[1], touch[1] + 0.8)
  const B: V3 = [BOTTOM_HW, bottomC[1], bottomC[2]]
  const T: V3 = [TOP_HW, topY, topZ]
  // near-straight "up and in" line, bowed slightly outward (hands converge in the top half)
  const M = scale(add(B, T), 0.5)
  const C: V3 = [M[0] + (o.bow ?? 0.035), M[1], M[2]]
  const thumbL = thumbOf('l')
  const thumbR = thumbOf('r')
  return {
    TOP: T,
    BOTTOM: B,
    at(p: number) {
      const q = bezier2(T, C, B, p) // left-hand handle centre
      const gl: V3 = [q[0], q[1], q[2]]
      const gr: V3 = [-q[0], q[1], q[2]]
      const mk = (side: 'l' | 'r', g: V3) => {
        const sx = side === 'l' ? 1 : -1
        // near lockout the arms are vertical: tip the pole outward there so it never lies along the arm
        const out = poleOut + 0.12 * (1 - p) * (1 - p)
        return { grip: g, thumb: side === 'l' ? thumbL : thumbR, wristFlex: -8, poleTarget: add(g, [sx * out, -0.55, 0]) as V3 }
      }
      return {
        arms: { l: mk('l', gl), r: mk('r', gr) },
        dbL: { center: gl, axis: thumbL },
        dbR: { center: gr, axis: thumbR },
      }
    },
  }
}

/** Horizontal (XZ) unit projection of a direction. */
function normalizeH(d: V3): V3 {
  const l = Math.hypot(d[0], d[2]) || 1
  return [d[0] / l, 0, d[2] / l]
}
