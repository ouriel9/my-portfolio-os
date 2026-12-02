/**
 * Hip-thrust kit: a flat bench used SIDEWAYS (the lifter's shoulder blades
 * on its long edge) and a foam bar pad (squat sponge) for the barbell.
 *
 * `ThrustBench` is the regular flat `Bench` plus an `edge` anchor on the
 * rounded top edge of the long side that faces the lifter. Place it with
 * `yaw: 90` so the pad runs along world X; the user-facing edge is then the
 * bench's local −X side, i.e. world +Z (the lifter sits in front of it,
 * facing +Z).
 */
import type * as THREE from 'three'
import { type V3, add, cross, normalize, scale } from '../rig/math'
import type { Anchor, Bounds, PropModel, PropView } from './types'
import { Bench, type BenchConfig } from './benches'
import { PartBuilder, createMaterials, disposeTree, geo } from './kit'

/* ───────────────────────── Bench used sideways ───────────────────────── */

export interface ThrustBenchConfig extends BenchConfig {
  /** Where along the pad (bench-local z, 0 = hinge, − = toward the head end) the edge anchor sits. Default −0.45 (middle of the back pad). */
  edgeAlong?: number
}

export class ThrustBench extends Bench {
  /** Rounding radius of the pad's long edge (≈ RoundedBox radius used by `geo.pad`). */
  static readonly EDGE_R = 0.022
  readonly edgeAlong: number
  constructor(cfg: ThrustBenchConfig = {}) {
    super({ ...cfg, angle: 0, raisePlates: 0 })
    this.edgeAlong = cfg.edgeAlong ?? -0.45
  }
  /**
   * World centre line of the rounded top edge on the user-facing (local −X)
   * long side, at `along` (bench-local z). The back of a body resting on the
   * edge is `EDGE_R` away from this point.
   */
  edgeCenter(along = this.edgeAlong): V3 {
    const r = ThrustBench.EDGE_R
    return this.w([-Bench.PAD_WIDTH / 2 + r, Bench.PAD_TOP - r, along])
  }
  protected localAnchors(): Record<string, Anchor> {
    const base = super.localAnchors()
    const r = ThrustBench.EDGE_R
    // `edge`: the rounding centre line; normal = 45° up-and-out (toward the lifter)
    return {
      ...base,
      edge: { p: [-Bench.PAD_WIDTH / 2 + r, Bench.PAD_TOP - r, this.edgeAlong], axis: [0, 0, 1], normal: normalize([-1, 1, 0]) },
    }
  }
}

/* ───────────────────────── Bar pad (foam sleeve) ───────────────────────── */

export interface BarPadState {
  /** World centre of the bar (and of the pad). */
  center: V3
  /** Bar axis (toward the figure's left). Default +X. */
  axis?: V3
  /** Direction from the bar toward the body it rests on (for the `under` anchor). Default −Y. */
  toward?: V3
}

/** Cylindrical foam pad wrapped around the middle of a barbell (hip thrusts, glute bridges). */
export class BarPad implements PropModel<BarPadState> {
  readonly kind = 'bar-pad'
  readonly initial: BarPadState = { center: [0, 0.3, 0], axis: [1, 0, 0], toward: [0, -1, 0] }
  readonly radius: number
  readonly length: number
  constructor(cfg: { radius?: number; length?: number } = {}) {
    this.radius = cfg.radius ?? 0.048
    this.length = cfg.length ?? 0.4
  }
  anchors(s: BarPadState): Record<string, Anchor> {
    const axis = normalize(s.axis ?? [1, 0, 0])
    const toward = normalize(s.toward ?? [0, -1, 0])
    return {
      center: { p: s.center, axis },
      under: { p: add(s.center, scale(toward, this.radius)), axis, normal: scale(toward, -1) },
    }
  }
  bounds(s: BarPadState): Bounds {
    const h = this.length / 2 + 0.01
    return { min: [s.center[0] - h, s.center[1] - h, s.center[2] - h], max: [s.center[0] + h, s.center[1] + h, s.center[2] + h] }
  }
  build(): PropView<BarPadState> {
    const mats = createMaterials()
    const b = new PartBuilder()
    const L = this.length / 2
    b.add('foam', geo.roller([-L, 0, 0], [L, 0, 0], this.radius))
    // seam strip along the bottom (where the pad opens around the bar)
    b.add('rubber', geo.box([0, -this.radius + 0.004, 0], [this.length - 0.03, 0.006, 0.012], 0.002))
    const root = b.build(mats, 'bar-pad')
    root.matrixAutoUpdate = false
    return {
      object3d: root,
      update: (s) => {
        const x = normalize(s.axis ?? [1, 0, 0])
        const down = normalize(s.toward ?? [0, -1, 0])
        const yv = normalize(scale(down, -1))
        const z = normalize(cross(x, yv))
        const y = cross(z, x)
        ;(root as THREE.Group).matrix.set(x[0], y[0], z[0], s.center[0], x[1], y[1], z[1], s.center[1], x[2], y[2], z[2], s.center[2], 0, 0, 0, 1)
        root.matrixWorldNeedsUpdate = true
      },
      dispose: () => {
        disposeTree(root)
        for (const m of Object.values(mats)) m.dispose()
      },
    }
  }
}
