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
import { type V3, add, addScaled, dist, dot, restOn, scale, solve1d, sub } from './helpers'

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
