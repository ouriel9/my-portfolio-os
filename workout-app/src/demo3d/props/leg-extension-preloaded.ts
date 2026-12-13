/**
 * Leg extension whose weight stack touches down below the working range.
 *
 * `LegExtension` rests the moving plates at `lever` 0 (shin vertical). With
 * the coached start a little deeper (knee ~95°, `lever` < 0) the stack would
 * sit on the pile at the bottom of every rep; this subclass moves the
 * touch-down point to `restLever` (the machine's range-of-motion setting), so
 * the plates stay just off the pile at the start ("don't rest the weight").
 * Geometry, anchors and look are those of `LegExtension`.
 */
import type * as THREE from 'three'
import { clamp } from '../rig/math'
import type { Materials } from './kit'
import { LegExtension, type LegExtensionConfig, type LeverState } from './machines'

export interface PreloadedLegExtensionConfig extends LegExtensionConfig {
  /** Lever angle at which the moving plates touch the pile (degrees). Default −10. */
  restLever?: number
}

export class PreloadedLegExtension extends LegExtension {
  readonly restLever: number
  constructor(cfg: PreloadedLegExtensionConfig = {}) {
    super(cfg)
    this.restLever = cfg.restLever ?? -10
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const update = super.buildView(root, mats)
    const moving = root.getObjectByName('stack-moving')
    return (s: LeverState) => {
      update(s)
      // same lift rate as the base machine (0.36 m over 85°), counted from the rest angle
      if (moving) moving.position.y = clamp(((s.lever - this.restLever) / 85) * 0.36, 0, 0.6)
    }
  }
}
