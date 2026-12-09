/**
 * Muscle definitions for the anatomy layer (V3-SPEC §8.1, [ana §4.1]).
 *
 * A muscle is a sheet between its origin and its insertion, written in the rig's own segment frames
 * (`src/demo3d/rig/pose.ts`, bind pose), so it moves with the pose for free:
 * - `u` runs ACROSS the muscle, along the origin line (0 → 1 in the order the points are written);
 * - `v` runs ALONG the fibres, from the origin (0) to the insertion (1).
 * The renderer bakes (u, v) onto the existing skin once, when the figure is built, and draws fibre
 * lines, tendons, borders and the regional work map from them. Nothing new is skinned.
 *
 * Every definition is written once, for the figure's LEFT side (+x in the body frame), and mirrored
 * for the right side by the renderer (the mirror image of each bind-pose point, re-expressed in the
 * right segment's frame).
 *
 * Coordinates are metres in the segment's bind-pose frame: thorax = origin at T12/L1, x to the
 * figure's left, y up the spine, z forward (belly side); upper arm = origin at the shoulder joint
 * centre, y down the humerus, z anterior, x = y × z (medial for the left arm). They were placed on
 * the mannequin's own surface (`rig/proportions.ts`), checked against the anatomy in `refs`, and
 * the tests in `src/demo3d/anatomy` keep them within reach of the skin.
 *
 * Pure data: no three.js, no rendering.
 */
import type { MuscleId } from '@/core/types'
import type { RegionId } from './regions'

export type Vec3 = readonly [number, number, number]

/** Rig segments a muscle can attach to. Limb segments are written without the side prefix. */
export type AnatSegment =
  | 'pelvis'
  | 'lumbar'
  | 'thorax'
  | 'neck'
  | 'head'
  | 'Girdle'
  | 'UpperArm'
  | 'Forearm'
  | 'Hand'
  | 'Thigh'
  | 'Shank'
  | 'Foot'

export const AXIAL_SEGMENTS: readonly AnatSegment[] = ['pelvis', 'lumbar', 'thorax', 'neck', 'head']

/** Joints a muscle crosses (for the length and moment-arm checks). */
export type AnatJoint = 'spine' | 'scapula' | 'shoulder' | 'elbow' | 'wrist' | 'hip' | 'knee' | 'ankle'

/**
 * A polyline of attachment points in one segment's bind-pose frame, ordered along u.
 * `u` gives each point's u (ascending, 0 … 1); without it the points are spread by arc length.
 */
export interface Attachment {
  seg: AnatSegment
  pts: readonly Vec3[]
  u?: readonly number[]
}

/**
 * A wrap (via) polyline the fibres pass over. `wrap: false` makes it a shape guide for the bake only
 * (where the sheet lies on the skin in the bind pose); the per-frame length then skips it, because a
 * fixed point on one segment would bend the line of action when the joint between them moves.
 */
export interface Via extends Attachment {
  wrap?: boolean
}

/**
 * Muscle architecture ([ana §4.3]). The shader draws fibres as iso-lines of
 * - parallel, fusiform, fan: `u` (a fan converges because the insertion is short);
 * - unipennate: `u + k·v`;
 * - bipennate: `|u − raphe| + k·v`;
 * - multipennate: a triangle wave over the raphes `+ k·v`;
 * with `k = tan(pennation) · L / W` from the sheet's bind-pose length and width.
 */
export type Architecture =
  | { type: 'parallel' | 'fusiform' | 'fan' }
  | { type: 'unipennate'; pennationDeg: number }
  | { type: 'bipennate'; pennationDeg: number; raphe: number }
  | { type: 'multipennate'; pennationDeg: number; raphes: readonly number[] }

export type ArchitectureType = Architecture['type']

/** A named part of the muscle, as a box in (u, v). Missing `v` = the whole length. */
export interface MuscleRegion {
  id: RegionId
  u: readonly [number, number]
  v?: readonly [number, number]
}

/** A fibre-direction reference: at (u, v), the fibre runs `angleDeg` from the body's horizontal. */
export interface FibreCheck {
  u: number
  v: number
  /**
   * Direction toward the insertion seen from the front (frontal plane), in degrees from the
   * horizontal toward the figure's side: + = rising, − = descending.
   */
  angleDeg: number
  /** Where the reference direction comes from. */
  ref: string
}

export interface MuscleCover {
  v?: readonly [number, number]
  seg?: AnatSegment
  /** The covering muscle. */
  by: string
  ref: string
}

export interface MuscleDef {
  /** The anatomical muscle (`regions.ts` `muscle`), e.g. 'pectoralis-major'. */
  id: string
  layer: 'superficial' | 'deep'
  origin: Attachment
  via?: readonly Via[]
  insertion: Attachment
  architecture: Architecture
  /** Fractions of v that are tendon or aponeurosis at each end (drawn pale). */
  tendon: { proximal: number; distal: number }
  /** Relief profile: peak thickness in metres, and where along v (and u) it peaks. */
  belly: { thickness: number; peakV: number; peakU?: number }
  /** The named sub-regions; together they cover u 0 … 1. */
  regions: readonly MuscleRegion[]
  /** Roll-up to the v2 muscle list (weekly volume, the v2 highlight). */
  appMuscle: readonly MuscleId[]
  crosses: readonly AnatJoint[]
  /** Illustrative number of fibre lines across the muscle (not a fascicle count). */
  fibreLines: number
  /**
   * Length-driven belly bulge factor, 0 … 4 (0 = none): thickness × profile × bulge ×
   * clamp(√(L_rest / L) − 1, −0.1, 0.25), capped at 6 mm. V3-SPEC §8.1: only the biceps, triceps,
   * deltoid, quadriceps and calves bulge.
   */
  bulge: number
  /**
   * Where the sheet runs under another muscle: not drawn on the skin and no relief there (the shared
   * skin would otherwise show a deep tendon on top of the muscle that covers it). Either a stretch of
   * v, or all of the skin of one body part (`seg`: the mannequin's arm or leg mesh).
   */
  covered?: readonly MuscleCover[]
  /** Fibre-direction references for the ±15° test ([ana §6.3] #3). */
  fibreChecks: readonly FibreCheck[]
  /** Where the placement and the fibre direction were checked. */
  refs: readonly string[]
}

/* ───────────────────────── Pectoralis major ─────────────────────────
 *
 * Origin (Gray 1918, "The Muscles of the Upper Extremity": pectoralis major): the anterior surface of
 * the sternal half of the clavicle; half the breadth of the anterior surface of the sternum down to
 * the sixth or seventh costal cartilage; the cartilages of the true ribs; and the aponeurosis of the
 * external oblique. Insertion: the crest of the greater tubercle of the humerus (the lateral lip of the
 * intertubercular groove). "From this extensive origin the fibers converge toward their insertion;
 * those arising from the clavicle pass obliquely downward and lateralward ... those from the lower
 * part of the sternum, and the cartilages of the lower true ribs, run upward and lateralward; while
 * the middle fibers pass horizontally."
 *
 * u runs along the origin from the lateral end of the clavicular origin (0), medially along the
 * clavicle to the sternoclavicular joint (0.30), down the sternum to the sixth costal cartilage
 * (0.85), and laterally along the external-oblique aponeurosis (1). The region bounds are the atlas
 * proposal of [ana §5.1]: clavicular 0 … 0.30, sternocostal 0.30 … 0.85, abdominal 0.85 … 1.
 *
 * Simplification (documented, V3-SPEC §8.5 "never sharper than the data"): the tendon is bilaminar
 * and twisted (the lower fibres insert higher on the crest, deep to the clavicular ones). A surface
 * sheet cannot fold under itself, so the insertion line is written top to bottom without the twist;
 * its ends lie 3 cm apart, inside the pale tendon zone.
 */
export const PEC_MAJOR: MuscleDef = {
  id: 'pectoralis-major',
  layer: 'superficial',
  origin: {
    seg: 'thorax',
    // Thorax frame: world − (0, 1.1934, −0.04) at the bind pose.
    pts: [
      [0.096, 0.289, 0.09], // clavicle, lateral end of the clavicular origin
      [0.058, 0.292, 0.097], // clavicle, medial third
      [0.022, 0.285, 0.102], // sternoclavicular joint
      [0.012, 0.232, 0.138], // sternal angle
      [0.012, 0.177, 0.158], // body of the sternum, middle
      [0.014, 0.117, 0.164], // body of the sternum, lower
      [0.026, 0.072, 0.158], // sixth costal cartilage
      [0.056, 0.048, 0.151], // external-oblique aponeurosis
      [0.088, 0.044, 0.14], // lateral end of the abdominal origin
    ],
    u: [0, 0.15, 0.3, 0.45, 0.6, 0.75, 0.85, 0.93, 1],
  },
  via: [
    {
      // Shape guide over the front of the chest (bind pose), about 45 % of the way to the humerus.
      seg: 'thorax',
      wrap: false,
      pts: [
        [0.146, 0.262, 0.107],
        [0.126, 0.226, 0.135],
        [0.112, 0.175, 0.152],
        [0.112, 0.125, 0.158],
        [0.122, 0.095, 0.148],
        [0.137, 0.088, 0.135],
      ],
      u: [0, 0.3, 0.55, 0.75, 0.9, 1],
    },
  ],
  insertion: {
    seg: 'UpperArm',
    // Upper-arm frame: the crest of the greater tubercle, anterior and a little lateral (−x).
    pts: [
      [-0.014, 0.058, 0.049],
      [-0.014, 0.073, 0.05],
      [-0.012, 0.088, 0.05],
    ],
  },
  architecture: { type: 'fan' },
  tendon: { proximal: 0.03, distal: 0.16 },
  belly: { thickness: 0.009, peakV: 0.42, peakU: 0.62 },
  regions: [
    { id: 'pec-major.clavicular', u: [0, 0.3] },
    { id: 'pec-major.sternocostal', u: [0.3, 0.85] },
    { id: 'pec-major.abdominal', u: [0.85, 1] },
  ],
  appMuscle: ['upper-chest', 'chest'],
  crosses: ['shoulder'],
  fibreLines: 26,
  bulge: 0,
  // The tendon reaches the humerus deep to the anterior border of the deltoid; on the arm's skin it
  // would sit on top of the deltoid, so the drawn sheet ends at the anterior axillary fold.
  covered: [{ seg: 'UpperArm', by: 'deltoid', ref: 'gray1918: the tendon inserts on the crest of the greater tubercle, under the anterior border of the deltoid' }],
  fibreChecks: [
    // Gray 1918: clavicular fibres "obliquely downward and lateralward".
    { u: 0.08, v: 0.4, angleDeg: -28, ref: 'gray1918: clavicular fibres pass obliquely downward and lateralward' },
    { u: 0.22, v: 0.4, angleDeg: -22, ref: 'gray1918: clavicular fibres pass obliquely downward and lateralward' },
    // Middle fibres "pass horizontally".
    { u: 0.45, v: 0.4, angleDeg: -6, ref: 'gray1918: the middle fibres pass horizontally' },
    { u: 0.55, v: 0.4, angleDeg: 0, ref: 'gray1918: the middle fibres pass horizontally' },
    { u: 0.65, v: 0.4, angleDeg: 8, ref: 'gray1918: the middle fibres pass horizontally' },
    // Lower sternal, costal and abdominal fibres "run upward and lateralward".
    { u: 0.78, v: 0.4, angleDeg: 18, ref: 'gray1918: lower sternal and costal fibres run upward and lateralward' },
    { u: 0.9, v: 0.4, angleDeg: 28, ref: 'gray1918: lower costal and abdominal fibres run upward and lateralward' },
    { u: 0.97, v: 0.4, angleDeg: 32, ref: 'gray1918: lower costal and abdominal fibres run upward and lateralward' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), The Muscles of the Upper Extremity, pectoralis major: attachments and fibre course (text; the plates were not reachable from the build session)",
    'BodyParts3D (CC BY 4.0) as an outline reference only; no file adapted',
  ],
}

/**
 * The muscles the renderer bakes, in id order: a muscle's index here (with its side) is its numeric
 * id in the vertex attributes and its tile in the work-map texture. Append only; never reorder.
 * P0 (phase 3) proves the pipeline on the pectoralis major; P1 adds the deltoid, triceps and
 * quadriceps.
 */
export const MUSCLE_DEFS: readonly MuscleDef[] = [PEC_MAJOR]

export function muscleDef(id: string): MuscleDef | undefined {
  return MUSCLE_DEFS.find((m) => m.id === id)
}

/** The region of a muscle at (u, v), or null outside every box. */
export function regionAt(def: MuscleDef, u: number, v: number): RegionId | null {
  for (const r of def.regions) {
    const [u0, u1] = r.u
    const [v0, v1] = r.v ?? [0, 1]
    if (u >= u0 && u <= u1 && v >= v0 && v <= v1) return r.id
  }
  return null
}
