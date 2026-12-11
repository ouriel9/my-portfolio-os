/**
 * The 45° leg press with a longer usable sled stroke.
 *
 * `LegPress` clamps `travel` to [−0.05, 1.05] (its stroke is sized for knee
 * flexion with the feet in the middle of the plate). Calf raises with only
 * the balls of the feet on the plate's LOWER edge need the sled near the top
 * of the rails and a further ~10 cm of travel, so this subclass lifts the
 * upper clamp (`maxTravel`, default 1.6). Geometry, anchors and look are
 * identical to `LegPress`; the plate positions are derived from the base
 * class's own anchors, so nothing is duplicated.
 */
import * as THREE from 'three'
import { type V3, add, addScaled, clamp, sub } from '../rig/math'
import type { Anchor } from './types'
import type { Materials } from './kit'
import { LegPress, type LegPressConfig, type LegPressState } from './machines'

export interface LongStrokeLegPressConfig extends LegPressConfig {
  /** Highest sled travel allowed (1 = the LegPress top stop). Default 1.6. */
  maxTravel?: number
}

export class LongStrokeLegPress extends LegPress {
  readonly maxTravel: number
  constructor(cfg: LongStrokeLegPressConfig = {}) {
    super(cfg)
    this.maxTravel = cfg.maxTravel ?? 1.6
  }
  private t(travel: number) {
    return clamp(travel, -0.05, this.maxTravel)
  }
  /** World plate centre for a travel (base anchors at travel 0, moved along the rail). */
  private centre(travel: number): V3 {
    const base = super.footPlate(0).p
    return addScaled(base, this.wd(this.rail), this.t(travel) * this.range)
  }
  footPlate(travel: number): Anchor {
    const a = super.footPlate(0)
    return { ...a, p: this.centre(travel) }
  }
  plant(travel: number, x: number, up = 0): V3 {
    return addScaled(add(this.centre(travel), this.wd([x, 0, 0])), this.wd(this.plateUp), up)
  }
  anchors(s: LegPressState): Record<string, Anchor> {
    const a = super.anchors({ travel: 0 })
    const d = sub(this.centre(s.travel), a.footPlate.p)
    for (const k of ['footPlate', 'plantL', 'plantR']) a[k] = { ...a[k], p: add(a[k].p, d) }
    return a
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const update = super.buildView(root, mats)
    const sled = root.getObjectByName('sled')?.parent
    return (s: LegPressState) => {
      update(s)
      if (sled && sled !== root) {
        // the assembly root carries the world placement; the sled moves in local space
        const k = this.t(s.travel) * this.range
        sled.position.set(this.rail[0] * k, this.rail[1] * k, this.rail[2] * k)
      }
    }
  }
}
