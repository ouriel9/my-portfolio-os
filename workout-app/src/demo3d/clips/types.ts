/**
 * Clip contract. A clip is a looping, deterministic function of normalised time
 * t ∈ [0, 1) that returns a PoseSpec, the state of every prop and the effort.
 * See CLIPS.md for the authoring guide.
 */
import type { MuscleId } from '@/core/types'
import type { V3 } from '../rig/math'
import type { PoseSpec } from '../rig/pose'
import type { Landmark } from '../rig/landmarks'
import type { PropSet, StateOf } from '../props/types'
import type { ClipExpect } from './rom'

export type PhaseKey =
  | 'down'
  | 'up'
  | 'hold'
  | 'squeeze'
  | 'stretch'
  | 'push'
  | 'pull'
  | 'in'
  | 'out'
  | 'forward'
  | 'back'
  | 'extend'
  | 'curl'

export interface ClipPhase {
  /** Normalised start time 0..1 */
  at: number
  key: PhaseKey
  kind: 'eccentric' | 'concentric' | 'pause'
}

export interface ClipCamera {
  /** Orbit target; omitted → auto-fit to the clip's bounds. */
  target?: V3
  /** Camera distance; omitted → auto-fit. */
  distance?: number
  /** Hero view used for the 'three-quarter' preset: 0 = front (+Z), 90 = figure's left side (+X). */
  azimuthDeg: number
  elevationDeg: number
  /**
   * World azimuth of the figure's front, for a clip that is not set up facing
   * +Z with its left at +X (e.g. 180 = head / face toward −Z, left at −X). The
   * front / side / back presets turn with it. Default 0.
   */
  facingDeg?: number
  /** The figure's side the 'side' preset shows. Default 'left'; a one-sided exercise shows its working side. */
  sideView?: 'left' | 'right'
  /** Framing for auto-fit: 'all' (figure + nearby props, default) or 'figure'. */
  fit?: 'all' | 'figure'
  /** Extra zoom on top of auto-fit (>1 = closer). Default 1. */
  zoom?: number
  /**
   * False: Muscles and Work map keep the hero view even when its mirror from behind would show more of
   * the worked muscles (`anatomy/focus.ts` `threeQuarterFor`), because equipment stands between that
   * camera and the figure (a seat back).
   */
  workMirror?: false
}

/** "This body landmark must touch that prop anchor" — checked by the validator. */
export interface Contact {
  landmark: Landmark
  prop: string
  anchor: string
  /** 'point' (default): distance ≤ tolerance. 'surface': |distance along the anchor normal| ≤ tolerance. */
  mode?: 'point' | 'surface'
  /** Metres, default 0.015 for points, 0.02 for surfaces. */
  tolerance?: number
  /** Only enforced while t is inside [from, to]. */
  during?: [number, number]
}

export type PropStates<P extends PropSet> = { [K in keyof P]?: StateOf<P[K]> }

export interface ClipFrame<P extends PropSet = PropSet> {
  pose: PoseSpec
  props?: PropStates<P>
  /** 0..1 — drives the muscle glow; high in the concentric phase. */
  effort: number
}

export interface Clip<P extends PropSet = PropSet> {
  id: string
  /** Human label for dev tools. */
  title: string
  durationSec: number
  camera: ClipCamera
  phases: ClipPhase[]
  /** Equipment in the scene, keyed by a clip-local name used by `frame().props` and `contacts`. */
  props: P
  contacts?: Contact[]
  /** Default highlight when the host does not pass one. */
  muscles?: { primary: MuscleId[]; secondary: MuscleId[] }
  /** Documented joint ranges and bar paths, checked by the validator (V3-SPEC §8.8; see rom.ts). */
  expect?: readonly ClipExpect[]
  frame(t: number): ClipFrame<P>
}

/** Identity helper that gives full type inference for `frame().props`. */
export function defineClip<P extends PropSet>(clip: Clip<P>): Clip<P> {
  return clip
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type AnyClip = Clip<any>
