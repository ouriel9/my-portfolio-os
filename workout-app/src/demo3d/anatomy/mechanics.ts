/**
 * Computed mechanics ([ana §4.5], V3-SPEC §8.1 and §8.5): each muscle's length from the solved pose,
 * every frame, on the CPU.
 *
 * The line of action runs origin(u) → wrap points(u) → insertion(u) through the CURRENT segment frames
 * (shape-only via points are skipped: `Via.wrap === false`). The length is kept as L / L_rest (rest =
 * the bind pose) and its rate dL/dt in rest lengths per second. Both are COMPUTED: they drive the
 * illustrative glow timing and the optional belly bulge, the dev overlay and the tests, and are never
 * shown as a number or blended with the CITED work levels (V3-SPEC §8.5).
 */
import type { MuscleDef } from '@/data/anatomy/muscles'
import { type V3, dist } from '../rig/math'
import type { SolvedPose } from '../rig/pose'
import { type Frames, type SideMuscle, fibreControls } from './sheet'

/** Polyline length of the muscle's line of action at u (default: the middle fibre). */
export function muscleLength(m: SideMuscle, frames: Frames, u = 0.5): number {
  const pts = fibreControls(m, frames, u, true)
  let L = 0
  for (let i = 1; i < pts.length; i++) L += dist(pts[i - 1], pts[i])
  return L
}

/** World points of the line of action (dev overlay). */
export function lineOfAction(m: SideMuscle, frames: Frames, u = 0.5): V3[] {
  return fibreControls(m, frames, u, true)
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

/**
 * Per-frame mechanics for all baked muscles. `state` packs two muscles per vec4 for the shader:
 * (ratio_id0, rate_id0, ratio_id1, rate_id1) for ids 2k and 2k + 1.
 */
export class MuscleMechanics {
  readonly rest: Float64Array
  readonly ratio: Float64Array
  readonly rate: Float64Array
  readonly state: Float32Array
  private prev: Float64Array
  private primed = false

  constructor(
    readonly muscles: readonly SideMuscle[],
    restFrames: Frames,
  ) {
    const n = muscles.reduce((m, x) => Math.max(m, x.id + 1), 0)
    this.rest = new Float64Array(n)
    this.ratio = new Float64Array(n).fill(1)
    this.rate = new Float64Array(n)
    this.prev = new Float64Array(n).fill(1)
    this.state = new Float32Array(Math.max(1, Math.ceil(n / 2)) * 4)
    for (const m of muscles) this.rest[m.id] = muscleLength(m, restFrames)
    this.pack()
  }

  /** Measure every muscle for a pose; `dt` in seconds (0 = a still: rates reset). */
  update(pose: SolvedPose, dt: number): void {
    for (const m of this.muscles) {
      const r = muscleLength(m, pose.frames) / (this.rest[m.id] || 1)
      if (this.primed && dt > 1e-4) {
        const raw = (r - this.prev[m.id]) / dt
        const k = 1 - Math.exp(-dt * 12) // light smoothing against frame jitter
        this.rate[m.id] += (raw - this.rate[m.id]) * k
      } else this.rate[m.id] = 0
      this.prev[m.id] = r
      this.ratio[m.id] = r
    }
    this.primed = dt > 1e-4 || this.primed
    this.pack()
  }

  signal(id: number): MuscleSignal {
    return classify(this.ratio[id] ?? 1, this.rate[id] ?? 0)
  }

  private pack() {
    for (let id = 0; id < this.ratio.length; id++) {
      this.state[id * 2] = this.ratio[id]
      this.state[id * 2 + 1] = this.rate[id]
    }
  }
}

/**
 * Length of a muscle through a whole clip: L / L_rest at `samples` evenly spaced times.
 * `poseAt(t)` returns the solved pose at normalised time t.
 */
export function lengthCurve(m: SideMuscle, rest: Frames, poseAt: (t: number) => SolvedPose, samples = 48): number[] {
  const L0 = muscleLength(m, rest)
  const out: number[] = []
  for (let i = 0; i < samples; i++) out.push(muscleLength(m, poseAt(i / samples).frames) / L0)
  return out
}
