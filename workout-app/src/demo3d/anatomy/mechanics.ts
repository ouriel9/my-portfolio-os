/**
 * Computed mechanics ([ana §4.5], V3-SPEC §8.1 and §8.5): each muscle's length from the solved pose,
 * every frame, on the CPU.
 *
 * The line of action runs origin(u) → wrap points(u) → insertion(u) through the CURRENT segment frames
 * (shape-only via points are skipped: `Via.wrap === false`). Each band of a muscle (a whole-length
 * region: the three deltoid parts, the quadriceps heads) is measured on its own line: the region's
 * `line` when it has one (the long head of the triceps from the scapula, the rectus femoris from the
 * pelvis), else the sheet's line at the band's middle u; an inset region with its own line (the medial
 * head of the triceps, `insetOf`) is measured too, in slot 3. The length is kept as L / L_rest (rest = the
 * bind pose) and its rate dL/dt in rest lengths per second. Both are COMPUTED: they drive the
 * illustrative glow timing and the optional belly bulge, the dev overlay and the tests, and are never
 * shown as a number or blended with the CITED work levels (V3-SPEC §8.5).
 */
import { type MuscleDef, type MuscleRegion, bandsOf, insetOf } from '@/data/anatomy/muscles'
import type { RegionId } from '@/data/anatomy/regions'
import { type V3, dist, dot, normalize, scale, sub, toWorld } from '../rig/math'
import type { SolvedPose } from '../rig/pose'
import { MAX_BANDS } from './pattern'
import { segFrame } from './scapula'
import { type Frames, type SideMuscle, fibreControls } from './sheet'

/** A wrap obstacle in world space for one pose. */
export interface WorldWrap {
  kind: 'sphere' | 'cylinder'
  centre: V3
  radius: number
  axis: V3
}

/** The muscle's wrap obstacles placed by the pose's segment frames. */
export function worldWraps(m: SideMuscle, frames: Frames): WorldWrap[] {
  return m.wraps.map((w) => {
    const f = segFrame(frames, w.seg)
    const c = toWorld(f, w.centre)
    const tip = toWorld(f, [w.centre[0] + w.axis[0], w.centre[1] + w.axis[1], w.centre[2] + w.axis[2]])
    return { kind: w.kind, centre: c, radius: w.radius, axis: normalize(sub(tip, c)) }
  })
}

/**
 * Shortest length from a to b around a circle or sphere of radius r at the origin (a, b relative to
 * its centre), when the straight piece passes through it: tangent + arc + tangent in the plane of a, b
 * and the centre. The straight length otherwise, and when either end lies inside (no wrap defined).
 */
function wrapAroundOrigin(a: V3, b: V3, r: number): number {
  const straight = dist(a, b)
  const da = Math.hypot(a[0], a[1], a[2])
  const db = Math.hypot(b[0], b[1], b[2])
  if (da <= r || db <= r || straight < 1e-9) return straight
  // closest point of the segment to the centre
  const ab = sub(b, a)
  const t = Math.min(1, Math.max(0, -dot(a, ab) / dot(ab, ab)))
  const q: V3 = [a[0] + ab[0] * t, a[1] + ab[1] * t, a[2] + ab[2] * t]
  if (Math.hypot(q[0], q[1], q[2]) >= r) return straight
  const cos = Math.min(1, Math.max(-1, dot(a, b) / (da * db)))
  const arc = Math.acos(cos) - Math.acos(r / da) - Math.acos(r / db)
  return Math.sqrt(da * da - r * r) + Math.sqrt(db * db - r * r) + r * Math.max(0, arc)
}

/** Length of one straight piece of a line of action, wrapped over the obstacles it passes through. */
export function wrappedSegment(a: V3, b: V3, wraps: readonly WorldWrap[]): number {
  let L = dist(a, b)
  for (const w of wraps) {
    const ra = sub(a, w.centre)
    const rb = sub(b, w.centre)
    if (w.kind === 'sphere') {
      L = Math.max(L, wrapAroundOrigin(ra, rb, w.radius))
      continue
    }
    // cylinder: the wrap in the plane across the axis, then the helix's length with the axial run
    const ha = dot(ra, w.axis)
    const hb = dot(rb, w.axis)
    const pa = sub(ra, scale(w.axis, ha))
    const pb = sub(rb, scale(w.axis, hb))
    const across = wrapAroundOrigin(pa, pb, w.radius)
    L = Math.max(L, Math.hypot(across, hb - ha))
  }
  return L
}

const polyLength = (pts: readonly V3[], wraps: readonly WorldWrap[] = []) => {
  let L = 0
  for (let i = 1; i < pts.length; i++) L += wraps.length ? wrappedSegment(pts[i - 1], pts[i], wraps) : dist(pts[i - 1], pts[i])
  return L
}

/** Length of the sheet's line of action at u (default: the middle fibre), over its wrap obstacles. */
export function muscleLength(m: SideMuscle, frames: Frames, u = 0.5): number {
  return polyLength(fibreControls(m, frames, u, true), worldWraps(m, frames))
}

/** World points of the sheet's line of action at u (dev overlay). */
export function lineOfAction(m: SideMuscle, frames: Frames, u = 0.5): V3[] {
  return fibreControls(m, frames, u, true)
}

/** World points of a region's line of action: its own `line`, else the sheet's at its middle u. */
export function regionLineOfAction(m: SideMuscle, region: Pick<MuscleRegion, 'id' | 'u'>, frames: Frames): V3[] {
  const own = m.lines.get(region.id)
  return own ? fibreControls(own, frames, 0.5, true) : fibreControls(m, frames, (region.u[0] + region.u[1]) / 2, true)
}

/** Length of a region's line of action (`regionLineOfAction`), over the muscle's wrap obstacles. */
export function regionLength(m: SideMuscle, region: Pick<MuscleRegion, 'id' | 'u'>, frames: Frames): number {
  return polyLength(regionLineOfAction(m, region, frames), worldWraps(m, frames))
}

/** A region of a muscle by id (throws when the muscle has no such region). */
export function regionOf(def: MuscleDef, id: RegionId): MuscleRegion {
  const r = def.regions.find((x) => x.id === id)
  if (!r) throw new Error(`anatomy: ${def.id} has no region ${id}`)
  return r
}

export type MuscleAction = 'shortening' | 'lengthening' | 'holding'

export interface MuscleSignal {
  /** L / L_rest. */
  ratio: number
  /** d(L / L_rest)/dt per second (smoothed). */
  rate: number
  action: MuscleAction
  /** Longer than in the bind pose by more than `STRETCHED`. */
  stretched: boolean
}

/** |rate| below this (rest lengths per second) counts as holding. */
export const HOLD_RATE = 0.02
/** L / L_rest above this counts as a stretched position. */
export const STRETCHED = 1.08

export function classify(ratio: number, rate: number): MuscleSignal {
  const action: MuscleAction = rate < -HOLD_RATE ? 'shortening' : rate > HOLD_RATE ? 'lengthening' : 'holding'
  return { ratio, rate, action, stretched: ratio > STRETCHED }
}

/** Largest belly bulge, metres (V3-SPEC §8.1). */
export const MAX_BULGE = 0.006

/**
 * Bulge along the normal for a muscle at L / L_rest (constant-volume motivation, an approximation):
 * thickness × profile × bulge × clamp(√(L_rest / L) − 1, −0.1, 0.25), capped at 6 mm.
 * The shader computes the same expression; this is its reference.
 */
export function bulgeOffset(def: MuscleDef, profile: number, ratio: number): number {
  if (!def.bulge || ratio <= 0) return 0
  const k = Math.min(0.25, Math.max(-0.1, Math.sqrt(1 / ratio) - 1))
  const b = def.belly.thickness * profile * def.bulge * k
  return Math.max(-MAX_BULGE, Math.min(MAX_BULGE, b))
}

/** Measured slots per muscle id: the bands (0 … 2) and the inset region (3). */
export const MECH_SLOTS = 4
export const INSET_SLOT = MAX_BANDS

/** The regions measured for a muscle, by slot: its bands from 0, its inset region (if any) at 3. */
export function measuredRegions(def: MuscleDef): (MuscleRegion | undefined)[] {
  const out: (MuscleRegion | undefined)[] = new Array(MECH_SLOTS).fill(undefined)
  bandsOf(def).forEach((b, k) => (out[k] = b))
  out[INSET_SLOT] = insetOf(def)
  return out
}

/**
 * Per-frame mechanics for all baked muscles, per measured slot. Index `id * MECH_SLOTS + slot`. `state`
 * packs two vec4 per muscle id for the shader: (L/L_rest of bands 0, 1, 2 and the inset) and their dL/dt.
 */
export class MuscleMechanics {
  readonly rest: Float64Array
  readonly ratio: Float64Array
  readonly rate: Float64Array
  readonly state: Float32Array
  private prev: Float64Array
  private primed = false
  private readonly bands: (MuscleRegion | undefined)[][]

  constructor(
    readonly muscles: readonly SideMuscle[],
    restFrames: Frames,
  ) {
    const n = muscles.reduce((m, x) => Math.max(m, x.id + 1), 0)
    this.rest = new Float64Array(n * MECH_SLOTS).fill(1)
    this.ratio = new Float64Array(n * MECH_SLOTS).fill(1)
    this.rate = new Float64Array(n * MECH_SLOTS)
    this.prev = new Float64Array(n * MECH_SLOTS).fill(1)
    this.state = new Float32Array(Math.max(1, n) * 8)
    this.bands = muscles.map((m) => measuredRegions(m.def))
    muscles.forEach((m, i) =>
      this.bands[i].forEach((b, k) => {
        if (b) this.rest[m.id * MECH_SLOTS + k] = regionLength(m, b, restFrames)
      }),
    )
    this.pack()
  }

  /** Measure every muscle for a pose; `dt` in seconds (0 = a still: rates reset). */
  update(pose: SolvedPose, dt: number): void {
    this.muscles.forEach((m, i) => {
      this.bands[i].forEach((b, k) => {
        if (!b) return
        const j = m.id * MECH_SLOTS + k
        const r = regionLength(m, b, pose.frames) / (this.rest[j] || 1)
        if (this.primed && dt > 1e-4) {
          const raw = (r - this.prev[j]) / dt
          const a = 1 - Math.exp(-dt * 12) // light smoothing against frame jitter
          this.rate[j] += (raw - this.rate[j]) * a
        } else this.rate[j] = 0
        this.prev[j] = r
        this.ratio[j] = r
      })
    })
    this.primed = dt > 1e-4 || this.primed
    this.pack()
  }

  /** The signal of one measured slot (a band, or `INSET_SLOT`). */
  signal(id: number, band = 0): MuscleSignal {
    const j = id * MECH_SLOTS + band
    return classify(this.ratio[j] ?? 1, this.rate[j] ?? 0)
  }

  private pack() {
    const n = this.state.length / 8
    for (let id = 0; id < n; id++) {
      for (let b = 0; b < MECH_SLOTS; b++) {
        this.state[id * 8 + b] = this.ratio[id * MECH_SLOTS + b] ?? 1
        this.state[id * 8 + 4 + b] = this.rate[id * MECH_SLOTS + b] ?? 0
      }
    }
  }
}

/**
 * Length of a muscle (or one of its regions) through a whole clip: L / L_rest at `samples` evenly
 * spaced times. `poseAt(t)` returns the solved pose at normalised time t.
 */
export function lengthCurve(
  m: SideMuscle,
  rest: Frames,
  poseAt: (t: number) => SolvedPose,
  samples = 48,
  region?: Pick<MuscleRegion, 'id' | 'u'>,
): number[] {
  const len = (f: Frames) => (region ? regionLength(m, region, f) : muscleLength(m, f))
  const L0 = len(rest)
  const out: number[] = []
  for (let i = 0; i < samples; i++) out.push(len(poseAt(i / samples).frames) / L0)
  return out
}
