/**
 * Cable crossover whose towers fade (like the single CableTower) when they sit
 * between the camera and the figure. The stock `CableCrossover` is not an
 * occluder, so from a side view the near tower hides the whole figure.
 * Geometry, anchors and state are exactly those of `CableCrossover`.
 */
import { CableCrossover } from './cable'

export class OccludingCableCrossover extends CableCrossover {
  readonly occluder = true
}
