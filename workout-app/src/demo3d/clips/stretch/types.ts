/**
 * Stretch stills (V3-SPEC §9.7, docs/v3-research/stretching.md §6.1 and §10): every stretch and
 * mobility item is authored as a rig pose built from a side parameter, then rendered ONCE into
 * images (scripts/stretch-stills.mjs) that the app shows during a session. No WebGL runs while the
 * owner lies on the floor.
 *
 * A definition is written for the figure's LEFT side (the side the item names: the arm pulled
 * across, the kneeling leg, the raised leg …). The right side is the mirrored POSE (rig/ground-poses
 * `mirrorPose`), rendered again with its own camera: never a flipped image.
 */
import type { MuscleId } from '@/core/types'
import type { RegionId } from '@/data/anatomy/regions'
import type { V3 } from '../../rig/math'
import type { JointId, PoseSpec } from '../../rig/pose'
import type { PropSet } from '../../props/types'
import type { ClipCamera, Contact } from '../types'

/** The side a still shows: the item's side ('l' / 'r'), or 'x' for an item without one. */
export type StillSide = 'l' | 'r' | 'x'

/** How an item is shown (stretching.md §6.1 "Visual"). */
export type StillVisual = 'single' | 'arrow' | 'strip'

/** A stretched muscle and the side of it that is stretched. */
export interface Stretched {
  muscle: MuscleId
  /** Atlas regions to tint (default: every region of the muscle the anatomy layer draws). */
  regions?: readonly RegionId[]
  /**
   * 'same' = the item's side, 'other' = the opposite one, 'both' = both sides. An item without a
   * side (an alternating strip) may name the figure's own 'l' / 'r' for the side its frames show.
   */
  side: 'same' | 'other' | 'both' | 'l' | 'r'
  /**
   * A deep muscle with no surface of its own (the iliopsoas under the rectus femoris): tinted where
   * the anatomy layer draws it, never a reason to fall back to the clay look.
   */
  deepOnly?: boolean
}

/**
 * A motion arrow, in the world of the LEFT-side pose: a path of points the arrow follows (at least
 * two), drawn as a curve with a head at the end, or at both ends when `both`. Projected with the
 * still's camera at generation time.
 */
export interface MotionArrow {
  path: readonly V3[]
  both?: boolean
}

/** One frame of an item, for the left side. */
export interface StillFrame<P extends PropSet = PropSet> {
  pose: PoseSpec
  props?: { [K in keyof P]?: unknown }
  arrows?: readonly MotionArrow[]
}

export interface StretchStillDef<P extends PropSet = PropSet> {
  /** Item number in docs/v3-research/stretching.md §6.1. */
  item: number
  /** The research slug (§6.1 `id`); the stills' file names use it. */
  slug: string
  title: string
  visual: StillVisual
  /** True when the item has a side (right / left refers to `sideRef`); false for both-sided and alternating items. */
  sided: boolean
  /** What the side refers to (§6.1 "Side refers to"), for docs and tests. */
  sideRef?: string
  stretched: readonly Stretched[]
  /** The props of the LEFT-side set-up (built once). The right side gets mirrored copies from `mirrorProps`. */
  props: P
  /** Props for the right side (mirrored placement). Required when `props` is not empty and `sided`. */
  mirrorProps?: () => P
  contacts?: readonly Contact[]
  /** The hero camera of the left side (`azimuthDeg` is mirrored for the right side). */
  camera: ClipCamera
  /**
   * A close still (the wrist stretches): frame these joints (left side; mirrored for the right)
   * instead of the whole figure.
   */
  closeOn?: readonly JointId[]
  /** Frames, left side. One for a single still or an arrow; 2–3 for a strip. */
  frames: () => readonly StillFrame<P>[]
}
