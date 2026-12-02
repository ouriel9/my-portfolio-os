/**
 * Equipment ("props") contract.
 *
 * A prop is split into a pure MODEL (dimensions, anchors, state → world points;
 * no rendering, usable in node tests) and a VIEW built on demand by `build()`
 * (three.js objects updated imperatively per frame).
 */
import type * as THREE from 'three'
import type { V3 } from '../rig/math'

/** A world-space point clip authors attach hands/feet/body to. */
export interface Anchor {
  p: V3
  /** Handle axis (for grips) — the thumb should lie along ±axis. */
  axis?: V3
  /** Surface normal (for pads / seats / platforms). */
  normal?: V3
}

export interface PropView<S> {
  object3d: THREE.Object3D
  update(state: S): void
  dispose(): void
}

export interface Bounds {
  min: V3
  max: V3
}

export interface PropModel<S = unknown> {
  readonly kind: string
  /** State used when a clip frame does not provide one. */
  readonly initial: S
  /** Named world-space anchors for a given state. */
  anchors(state: S): Record<string, Anchor>
  /** Build the three.js view (browser only). */
  build(): PropView<S>
  /** Optional physical-consistency checks (e.g. "rope stretched"). */
  check?(state: S): string[]
  /** World bounds for camera framing. */
  bounds(state: S): Bounds
  /** If true, the view fades when it sits between the camera and the figure. */
  readonly occluder?: boolean
}

export type StateOf<M> = M extends PropModel<infer S> ? S : never
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type PropSet = Record<string, PropModel<any>>
