/**
 * Power / squat rack: four uprights, J-hooks on the front uprights (facing the
 * lifter, who stands inside the rack facing +Z), safety arms, top pull-up bar.
 */
import type * as THREE from 'three'
import type { V3 } from '../rig/math'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, geo } from './kit'

type Static = Record<string, never>
const STATIC: Static = {}
const X: V3 = [1, 0, 0]
const Z: V3 = [0, 0, 1]

export interface SquatRackConfig extends Placement {
  /** Bar centre height when racked (≈ mid-chest for squats). Default 1.38. */
  hookHeight?: number
  /** Half distance between the left/right uprights (inside the 0.655 m collars). Default 0.6. */
  halfWidth?: number
  /** Z of the front uprights (J-hooks) and back uprights. Defaults 0.32 / −0.34. */
  frontZ?: number
  backZ?: number
  /** Safety-arm height. Default 0.72 (just below the bottom of a parallel squat). */
  safetyHeight?: number
}

/** Power rack. The lifter stands at the local origin facing +Z; the bar rests on the front J-hooks. */
export class SquatRack extends Assembly<Static> {
  readonly kind = 'squat-rack'
  readonly initial = STATIC
  readonly occluder = true
  readonly hookHeight: number
  readonly halfWidth: number
  readonly frontZ: number
  readonly backZ: number
  readonly safetyHeight: number
  static readonly HEIGHT = 2.28
  constructor(cfg: SquatRackConfig = {}) {
    super(cfg)
    this.hookHeight = cfg.hookHeight ?? 1.38
    this.halfWidth = cfg.halfWidth ?? 0.6
    this.frontZ = cfg.frontZ ?? 0.32
    this.backZ = cfg.backZ ?? -0.34
    this.safetyHeight = cfg.safetyHeight ?? 0.72
  }
  /** World centre of a racked bar. */
  get barRest(): V3 {
    return this.w([0, this.hookHeight, this.frontZ - 0.075])
  }
  protected localAnchors(): Record<string, Anchor> {
    return {
      barRest: { p: [0, this.hookHeight, this.frontZ - 0.075], axis: X },
      safetyL: { p: [this.halfWidth - 0.04, this.safetyHeight + 0.04, 0], normal: [0, 1, 0] },
      safetyR: { p: [-this.halfWidth + 0.04, this.safetyHeight + 0.04, 0], normal: [0, 1, 0] },
      pullUp: { p: [0, SquatRack.HEIGHT - 0.06, this.frontZ + 0.12], axis: X },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-this.halfWidth - 0.12, 0, this.backZ - 0.12], max: [this.halfWidth + 0.12, SquatRack.HEIGHT, this.frontZ + 0.2] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const hw = this.halfWidth
    const H = SquatRack.HEIGHT
    const zs = [this.frontZ, this.backZ]
    for (const sx of [-1, 1]) {
      const x = sx * hw
      for (const z of zs) {
        b.add('frame', geo.beam([x, 0.04, z], [x, H, z], 0.075, X))
        // Westside hole pattern
        for (let i = 0; i < 26; i++) b.add('rubber', geo.box([x, 0.4 + i * 0.065, z + (z > 0 ? -0.0385 : 0.0385)], [0.022, 0.03, 0.002], 0.001))
      }
      // base runner, top runner
      b.add('frame', geo.tube([x, 0.035, this.backZ - 0.12], [x, 0.035, this.frontZ + 0.12], 0.075, 0.07, X))
      b.add('frame', geo.tube([x, H - 0.035, this.backZ], [x, H - 0.035, this.frontZ], 0.075, 0.07, X))
      for (const z of [this.backZ - 0.1, this.frontZ + 0.1]) b.add('rubber', geo.box([x, 0.006, z], [0.085, 0.012, 0.08], 0.004))
      // J-hook on the inside face of the front upright
      const y = this.hookHeight - 0.025
      const zf = this.frontZ
      b.add('frameLight', geo.box([x, y, zf - 0.06], [0.06, 0.03, 0.085], 0.006))
      b.add('frameLight', geo.box([x, y + 0.035, zf - 0.1], [0.06, 0.07, 0.018], 0.006))
      b.add('rubber', geo.box([x, y + 0.018, zf - 0.055], [0.062, 0.006, 0.075], 0.002))
      // safety arm
      b.add('frameLight', geo.tube([x - sx * 0.04, this.safetyHeight, this.backZ - 0.04], [x - sx * 0.04, this.safetyHeight, zf + 0.04], 0.05, 0.05, X))
    }
    // cross members
    for (const z of zs) b.add('frame', geo.tube([-hw, H - 0.035, z], [hw, H - 0.035, z], 0.07, 0.075, Z))
    b.add('frame', geo.tube([-hw, 0.06, this.backZ], [hw, 0.06, this.backZ], 0.07, 0.07, Z))
    b.add('chrome', geo.rod([-hw, H - 0.06, this.frontZ + 0.12], [hw, H - 0.06, this.frontZ + 0.12], 0.016))
    for (const sx of [-1, 1]) b.add('frame', geo.tube([sx * hw, H - 0.035, this.frontZ], [sx * hw, H - 0.06, this.frontZ + 0.12], 0.05, 0.05, X))
    root.add(b.build(mats, 'squat-rack'))
    return () => {}
  }
}
