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
import { THIGH, UPPER_ARM } from '@/demo3d/rig/proportions'
import { ARM_DEFS } from './arm'
import { GIRDLE_DEFS } from './girdle'
import { LOWER_DEFS } from './lower'
import type { RegionId } from './regions'
import { type Limb, armToForearm, armToGirdle, limbPoint, r4, thighToShank } from './surface'
import { TRUNK_DEFS } from './trunk'

export type Vec3 = readonly [number, number, number]

/** Rig segments a muscle can attach to. Limb segments are written without the side prefix. */
export type AnatSegment =
  | 'pelvis'
  | 'lumbar'
  | 'thorax'
  | 'neck'
  | 'head'
  | 'Girdle'
  | 'Scapula'
  | 'Glenoid'
  | 'UpperArm'
  | 'Forearm'
  /** The forearm turned with pronation and supination (the distal radius; `rig/pose.ts`). */
  | 'ForearmTwist'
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
 * - multipennate: a triangle wave over `raphes.length` raphes `+ k·v`;
 * with `k = tan(pennation) · L / W` from the sheet's bind-pose length and width (of the band, when a
 * region has its own architecture: u is then the band's own 0 … 1).
 *
 * `pennationDeg` is signed. Unipennate: + = the fibres drift toward lower u on their way to the
 * insertion, − = toward higher u. Bipennate and multipennate: + = they converge on the raphe toward
 * the insertion (a V pointing to the insertion), − = they leave it (a V pointing to the origin, as in
 * the rectus femoris). The angle drawn is the one between the fibre and the sheet's long axis.
 */
export type Architecture =
  | { type: 'parallel' | 'fusiform' | 'fan' }
  | { type: 'unipennate'; pennationDeg: number }
  | { type: 'bipennate'; pennationDeg: number; raphe: number }
  | { type: 'multipennate'; pennationDeg: number; raphes: readonly number[] }

export type ArchitectureType = Architecture['type']

/**
 * A line of action of its own: a head that arises from another bone than the sheet drawn on the skin
 * (the long head of the triceps from the scapula), or a muscle whose skin sheet ends at the patella
 * while the force runs on to the tibia. Measured every frame through the wrap vias (`wrap: false`
 * points are ignored here too); never drawn on the skin.
 */
export interface MuscleLine {
  origin: Attachment
  via?: readonly Via[]
  insertion: Attachment
}

/**
 * A smooth obstacle the computed line of action wraps over wherever a straight piece of it would pass
 * through: a sphere (the humeral head) or a cylinder with an axis (obstacle-set method, Garner & Pandy
 * 2000 [recalled]). Lengths only: the drawn sheet is not changed. Centre and axis in the frame of `seg`
 * (bind pose, the figure's left).
 */
export interface WrapSurface {
  seg: AnatSegment
  kind: 'sphere' | 'cylinder'
  centre: Vec3
  radius: number
  /** The cylinder's axis (unit). */
  axis?: Vec3
  ref: string
}

/**
 * A named part of the muscle, as a box in (u, v). Missing `v` = the whole length.
 *
 * A whole-length region is also a band of the sheet for the renderer (at most three per muscle, with
 * u bounds on multiples of 1/8 so they meet the work-map texels): each band gets its own glow timing,
 * and its own fibre pattern when `architecture` is set (a groove is drawn where such a band starts).
 * `line` replaces the sheet's own line of action for this part's computed length.
 */
export interface MuscleRegion {
  id: RegionId
  u: readonly [number, number]
  v?: readonly [number, number]
  architecture?: Architecture
  line?: MuscleLine
  /** The band's own relief (u of `peakU` across the band); bands blend and dip a little where they meet. */
  belly?: { thickness: number; peakV: number; peakU?: number }
}

/** A fibre-direction reference: at (u, v), the fibre runs `angleDeg` from the body's horizontal. */
export interface FibreCheck {
  u: number
  v: number
  /**
   * Direction toward the insertion, in degrees from the horizontal (+ = rising, − = descending),
   * seen from the front (`frontal`, the default: toward the figure's side) or from the side
   * (`sagittal`: toward the front). Straight down is −90 in both; −60 runs down and out (frontal)
   * or down and forward (sagittal), −120 down and in, or down and back.
   */
  angleDeg: number
  plane?: 'frontal' | 'sagittal'
  /** Where the reference direction comes from. */
  ref: string
}

/**
 * Where a muscle runs under another one. With `v`: that stretch of the sheet. With `seg`: all of the
 * skin of that body part. With neither: wherever the covering muscle (`by`, same side) is baked on
 * the same skin, so the covering muscle's own outline is the border.
 */
export interface MuscleCover {
  v?: readonly [number, number]
  seg?: AnatSegment
  /** The covering muscle (`MuscleDef.id`). */
  by: string
  ref: string
}

/** The mannequin's skin meshes: the torso (with the neck and hips), the arms and the legs. */
export type SkinPart = 'torso' | Limb

/**
 * A second piece of a muscle's sheet, on another skin mesh. The mannequin's meshes overlap at the hip:
 * as the hip flexes, the top of the leg's mesh comes out at the back of the hip, below the buttock the
 * torso's skin draws, where the muscle runs on in the body. The patch is drawn there with the muscle's
 * own id, its own (u, v) mapped into the muscle's (`u`, `v`: where its two ends land). It adds no
 * relief: at the bind pose it lies under the torso's skin (or in the fold under it), so the clay figure
 * does not change.
 */
export interface MusclePatch {
  skin: SkinPart
  origin: Attachment
  via?: readonly Via[]
  insertion: Attachment
  /** The muscle's u at the patch's u = 0 and u = 1, and its v at the patch's v = 0 and v = 1. */
  u: readonly [number, number]
  v: readonly [number, number]
  ref: string
}

export interface MuscleDef {
  /**
   * The sheet's id: the anatomical muscle (`regions.ts` `muscle`, e.g. 'pectoralis-major'), or the
   * group a sheet draws as one (the quadriceps: rectus femoris, vastus lateralis and medialis side
   * by side, so the skin never holds three muscles at one spot; [ana §4.2] slot rule).
   */
  id: string
  layer: 'superficial' | 'deep'
  /** The skin meshes the sheet may be baked on (default: all). */
  skin?: readonly SkinPart[]
  /** A second piece of the sheet on another skin mesh (`MusclePatch`). */
  patch?: MusclePatch
  origin: Attachment
  via?: readonly Via[]
  insertion: Attachment
  /** The whole sheet's architecture; a whole-length region may override it for its band. */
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
  /** Obstacles the computed lines of action (the sheet's and every region's own) wrap over. */
  wrapSurfaces?: readonly WrapSurface[]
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
 * its ends lie 3 cm apart, inside the pale tendon zone. The computed lengths keep the twist: each part
 * has its own line from the middle of its origin to its own end of the crest (clavicular lowest,
 * abdominal highest), so the drawing's simplification does not stretch the lower fibres overhead.
 */
/** The crest of the greater tubercle (upper-arm frame), top to bottom: the drawn insertion's ends. */
const PEC_CREST = { high: [-0.014, 0.058, 0.049], mid: [-0.014, 0.073, 0.05], low: [-0.012, 0.088, 0.05] } as const

/** A pec part's line of action: one origin point on the thorax straight to its point on the crest. */
const pecLine = (origin: Vec3, crest: Vec3): MuscleLine => ({
  origin: { seg: 'thorax', pts: [origin] },
  insertion: { seg: 'UpperArm', pts: [crest] },
})

export const PEC_MAJOR: MuscleDef = {
  id: 'pectoralis-major',
  layer: 'superficial',
  skin: ['torso'],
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
    // Each part is measured on its own line, with the twisted insertion the drawn sheet leaves out:
    // the clavicular fibres reach lowest on the crest, the abdominal ones highest (Gray 1918).
    { id: 'pec-major.clavicular', u: [0, 0.3], line: pecLine([0.058, 0.292, 0.097], PEC_CREST.low) },
    { id: 'pec-major.sternocostal', u: [0.3, 0.85], line: pecLine([0.012, 0.177, 0.158], PEC_CREST.mid) },
    { id: 'pec-major.abdominal', u: [0.85, 1], line: pecLine([0.056, 0.048, 0.151], PEC_CREST.high) },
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

/* ───────────────────────── limb sheets ─────────────────────────
 *
 * The limb muscles are written on the mannequin's own limb surface (`surface.ts`): each fibre is a
 * (y, angle) at the origin and at the insertion, y in metres down the bone from the shoulder or the
 * hip joint (negative = up the dome over the joint), angle around the limb (0 front, +90 lateral,
 * 180 back, −90 medial). The shape vias follow the skin between them (a helix: y and the angle move
 * together), so the sheet hugs the round limb instead of cutting a chord through it.
 */
type YA = readonly [y: number, angle: number]
interface LimbFibre {
  u: number
  o: YA
  i: YA
}

/** Points along every fibre at fraction t of the way (on the skin, proximal limb frame). */
function fibreRow(limb: Limb, fibres: readonly LimbFibre[], t: number): Vec3[] {
  return fibres.map(({ o, i }) => r4(limbPoint(limb, o[0] + (i[0] - o[0]) * t, o[1] + (i[1] - o[1]) * t)))
}

/** Shape vias (or wrap vias, `wrapAt`) at fractions `ts` along the fibres. */
function limbVias(limb: Limb, seg: AnatSegment, fibres: readonly LimbFibre[], ts: readonly number[], wrapAt: readonly number[] = []): Via[] {
  const u = fibres.map((f) => f.u)
  return ts.map((t) => ({ seg, pts: fibreRow(limb, fibres, t), u, wrap: wrapAt.includes(t) }))
}

const P = (p: readonly [number, number, number]): Vec3 => r4([p[0], p[1], p[2]])

/* ───────────────────────── Deltoid ─────────────────────────
 *
 * Origin (Gray 1918, "The Muscles of the Upper Extremity": deltoideus): the anterior border and upper
 * surface of the lateral third of the clavicle, the lateral margin and upper surface of the acromion,
 * and the lower lip of the posterior border of the spine of the scapula. Insertion: the deltoid
 * tuberosity, a V on the middle of the lateral side of the humerus. "The anterior fibres pass
 * obliquely backward and lateralward; the middle fibres vertically; the posterior obliquely forward
 * and lateralward"; the acromial part is multipennate (septa from the acromion and the tuberosity).
 *
 * u runs along the origin from the clavicle (0) over the acromion (0.5) to the spine of the scapula
 * (1); the three parts are the atlas bands [ana §5.1]: anterior 0 … 0.375, lateral 0.375 … 0.625,
 * posterior 0.625 … 1. The origin is on the shoulder girdle and the insertion on the humerus, so the
 * length follows abduction, flexion and extension. The line of action is the straight line between
 * them: a wrap point fixed on the humeral head swings behind the acromion when the arm goes overhead
 * in external rotation (the dumbbell press) and made the anterior part lengthen while it presses;
 * the vias here only shape the sheet on the skin. Where that straight line would cut through the
 * humeral head (the arm by the side or behind the body) it wraps over a sphere about the joint centre
 * instead (`wrapSurfaces`): a sphere has no orientation, so it cannot swing with the arm's rotation.
 * Its radius, 3 cm, is the head's (about 2.4 cm [recalled]) plus about half the deltoid's thickness.
 *
 * Drawn on the arm's skin only: the arm mesh carries the shoulder cap, and keeping the deltoid off the
 * torso means it never stretches across the seam when the arm goes overhead (V3-SPEC §8.7 #4).
 * Simplification: the acromial part shows 3 raphes (Gray describes four from the acromion and three
 * from the tuberosity); the drawn angle is the modelling pennation of Holzbaur 2005 [recalled].
 */
const DELTOID_FIBRES: readonly LimbFibre[] = [
  { u: 0, o: [-0.016, -62], i: [0.118, 50] },
  { u: 0.125, o: [-0.028, -28], i: [0.128, 58] },
  { u: 0.25, o: [-0.036, 8], i: [0.138, 67] },
  { u: 0.375, o: [-0.041, 46], i: [0.148, 78] },
  { u: 0.5, o: [-0.043, 90], i: [0.156, 90] },
  { u: 0.625, o: [-0.041, 134], i: [0.148, 102] },
  { u: 0.75, o: [-0.036, 170], i: [0.138, 113] },
  { u: 0.875, o: [-0.028, 204], i: [0.128, 122] },
  { u: 1, o: [-0.016, 236], i: [0.118, 130] },
]

export const DELTOID: MuscleDef = {
  id: 'deltoid',
  layer: 'superficial',
  skin: ['arm'],
  origin: {
    seg: 'Girdle',
    // the arm-surface points re-expressed in the girdle frame (thorax axes at the shoulder joint)
    pts: fibreRow('arm', DELTOID_FIBRES, 0).map((p) => r4(armToGirdle([p[0], p[1], p[2]]))),
    u: DELTOID_FIBRES.map((f) => f.u),
  },
  // shape guides over the humeral head and down the arm (on the skin; not part of the line of action)
  via: limbVias('arm', 'UpperArm', DELTOID_FIBRES, [0.18, 0.4, 0.6, 0.8]),
  insertion: { seg: 'UpperArm', pts: fibreRow('arm', DELTOID_FIBRES, 1), u: DELTOID_FIBRES.map((f) => f.u) },
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.05, distal: 0.07 },
  belly: { thickness: 0.01, peakV: 0.38, peakU: 0.5 },
  regions: [
    { id: 'deltoid.anterior', u: [0, 0.375], architecture: { type: 'parallel' }, belly: { thickness: 0.009, peakV: 0.36 } },
    {
      id: 'deltoid.lateral',
      u: [0.375, 0.625],
      architecture: { type: 'multipennate', pennationDeg: 15, raphes: [1 / 6, 1 / 2, 5 / 6] },
      belly: { thickness: 0.011, peakV: 0.42 },
    },
    { id: 'deltoid.posterior', u: [0.625, 1], architecture: { type: 'parallel' }, belly: { thickness: 0.008, peakV: 0.36 } },
  ],
  appMuscle: ['front-delts', 'side-delts', 'rear-delts'],
  crosses: ['shoulder'],
  fibreLines: 30,
  bulge: 1.5,
  wrapSurfaces: [
    { seg: 'UpperArm', kind: 'sphere', centre: [0, 0, 0], radius: 0.03, ref: 'garner2000: obstacle-set wrapping over the humeral head [recalled]' },
  ],
  fibreChecks: [
    // anterior part, seen from the front: down and out (obliquely backward and lateralward)
    { u: 0.08, v: 0.5, angleDeg: -62, ref: 'gray1918: the anterior fibres pass obliquely backward and lateralward' },
    { u: 0.25, v: 0.5, angleDeg: -70, ref: 'gray1918: the anterior fibres pass obliquely backward and lateralward' },
    // acromial part: vertical seen from the front ...
    { u: 0.5, v: 0.5, angleDeg: -82, ref: 'gray1918: the middle fibres pass vertically (the arm hangs 10 degrees out at the bind pose)' },
    // ... and multipennate seen from the side: either side of a raphe the fibres lean the other way
    // (the first raphe that points to the insertion is at u 0.375 + 0.25 / 6 ≈ 0.42)
    { u: 0.4, v: 0.5, angleDeg: -105, plane: 'sagittal', ref: 'gray1918: the acromial part is multipennate; holzbaur2005: about 15 degrees' },
    { u: 0.44, v: 0.5, angleDeg: -75, plane: 'sagittal', ref: 'gray1918: the acromial part is multipennate; holzbaur2005: about 15 degrees' },
    // posterior part, seen from behind: down and out (obliquely forward and lateralward)
    { u: 0.75, v: 0.5, angleDeg: -70, ref: 'gray1918: the posterior fibres pass obliquely forward and lateralward' },
    { u: 0.92, v: 0.5, angleDeg: -62, ref: 'gray1918: the posterior fibres pass obliquely forward and lateralward' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), deltoideus: origin on the clavicle, acromion and spine of the scapula, insertion on the deltoid tuberosity, fibre course and the multipennate acromial part",
    'holzbaur2005: modelling pennation of the three parts [recalled]',
  ],
}

/* ───────────────────────── Triceps brachii ─────────────────────────
 *
 * Gray 1918 (triceps brachii): the long head from the infraglenoid tuberosity of the scapula, the
 * lateral head from the posterior surface of the humerus above the radial groove, the medial head
 * from the posterior surface below it; "the fibres converge on a common tendon" that begins about the
 * middle of the muscle and inserts on the olecranon.
 *
 * On the skin the sheet spans the back of the arm, u from the medial border of the long head (0) to the
 * lateral border of the lateral head (1), with the common tendon down the middle: a bipennate pattern
 * converging on it (12°, Holzbaur 2005 [recalled]). The medial head shows only low on the arm beside
 * the tendon: its region is the distal quarter of the medial side. Each head has its own line of action:
 * the long head from the scapula (it crosses the shoulder), the other two from the humerus.
 * The upper end runs under the posterior deltoid (covered there): the origin row lies about 1.5 cm above
 * the deltoid's posterior border wherever the two overlap, so the border between them is the deltoid's
 * own outline (no strip of bare skin or pale origin tendon below it); medially, past the deltoid's
 * posterior edge, the long head runs on up toward the axilla.
 */
const TRICEPS_FIBRES: readonly LimbFibre[] = [
  { u: 0, o: [0.012, 246], i: [UPPER_ARM - 0.004, 202] },
  { u: 0.25, o: [-0.006, 214], i: [UPPER_ARM + 0.002, 191] },
  { u: 0.5, o: [0.03, 180], i: [UPPER_ARM + 0.006, 180] },
  { u: 0.75, o: [0.06, 148], i: [UPPER_ARM + 0.002, 169] },
  { u: 1, o: [0.09, 118], i: [UPPER_ARM - 0.004, 158] },
]
const OLECRANON = P(armToForearm(limbPoint('arm', UPPER_ARM - 0.006, 180, -0.012)))
const tricepsLine = (o: Attachment, via?: readonly Via[]): MuscleLine => ({
  origin: o,
  via,
  insertion: { seg: 'Forearm', pts: [OLECRANON] },
})

export const TRICEPS: MuscleDef = {
  id: 'triceps-brachii',
  layer: 'superficial',
  skin: ['arm'],
  origin: { seg: 'UpperArm', pts: fibreRow('arm', TRICEPS_FIBRES, 0), u: TRICEPS_FIBRES.map((f) => f.u) },
  via: limbVias('arm', 'UpperArm', TRICEPS_FIBRES, [0.25, 0.5, 0.75]),
  insertion: {
    seg: 'Forearm',
    pts: fibreRow('arm', TRICEPS_FIBRES, 1).map((p) => r4(armToForearm([p[0], p[1], p[2]]))),
    u: TRICEPS_FIBRES.map((f) => f.u),
  },
  architecture: { type: 'bipennate', pennationDeg: 12, raphe: 0.5 },
  tendon: { proximal: 0.04, distal: 0.3 },
  belly: { thickness: 0.007, peakV: 0.36, peakU: 0.42 },
  regions: [
    {
      id: 'triceps.medial',
      u: [0, 0.25],
      v: [0.75, 1],
      line: tricepsLine({ seg: 'UpperArm', pts: [P(limbPoint('arm', 0.19, 185, -0.026))] }),
    },
    {
      id: 'triceps.long',
      u: [0, 0.5],
      belly: { thickness: 0.008, peakV: 0.4, peakU: 0.45 },
      // infraglenoid tubercle → behind the humerus (wrap) → olecranon
      line: tricepsLine({ seg: 'Girdle', pts: [P(armToGirdle(limbPoint('arm', 0.026, 200, -0.026)))] }, [
        { seg: 'UpperArm', pts: [P(limbPoint('arm', 0.16, 192, -0.008))], wrap: true },
      ]),
    },
    {
      id: 'triceps.lateral',
      u: [0.5, 1],
      belly: { thickness: 0.007, peakV: 0.3, peakU: 0.55 },
      line: tricepsLine({ seg: 'UpperArm', pts: [P(limbPoint('arm', 0.07, 150, -0.022))] }),
    },
  ],
  appMuscle: ['triceps'],
  crosses: ['shoulder', 'elbow'],
  fibreLines: 22,
  bulge: 2,
  covered: [{ by: 'deltoid', ref: 'gray1918: the long and lateral heads arise under the posterior border of the deltoid' }],
  fibreChecks: [
    // seen from behind, both heads lean in toward the common tendon on their way down
    { u: 0.2, v: 0.45, angleDeg: -72, ref: 'gray1918: the fibres converge on the common tendon; holzbaur2005: about 12 degrees' },
    { u: 0.8, v: 0.45, angleDeg: -100, ref: 'gray1918: the fibres converge on the common tendon; holzbaur2005: about 12 degrees' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), triceps brachii: the three heads, the common tendon from about the middle of the muscle, insertion on the olecranon",
    'holzbaur2005: modelling pennation [recalled]',
  ],
}

/* ───────────────────────── Quadriceps (superficial heads) ─────────────────────────
 *
 * Gray 1918 (quadriceps femoris): the rectus femoris from the anterior inferior iliac spine and above
 * the acetabulum, "fusiform, its superficial fibres arranged in a bipenniform manner"; the vastus
 * lateralis from the greater trochanter and the lateral lip of the linea aspera; the vastus medialis
 * from the intertrochanteric line and the medial lip of the linea aspera, its lowest fibres nearly
 * horizontal; all end in the quadriceps tendon on the patella, continued by the patellar ligament to
 * the tibial tuberosity.
 *
 * One sheet draws the three superficial heads side by side, u from the lateral border of the vastus
 * lateralis (0) across the front to the medial border of the vastus medialis (1): VL 0 … 0.375,
 * RF 0.375 … 0.625, VM 0.625 … 1 (a groove between them). On the skin it ends at the patella; each
 * head's line of action runs on over the patella to the tibial tuberosity, and the rectus femoris'
 * starts on the pelvis, so it crosses the hip (V3-SPEC §8.7 #8). The drawn angles are the pennation
 * angles of Ward 2009 [recalled]: VL 18.4°, RF 13.9° (its feather opens toward the knee), VM 29.6°.
 */
const QUADS_FIBRES: readonly LimbFibre[] = [
  { u: 0, o: [0.11, 128], i: [0.372, 30] },
  { u: 0.125, o: [0.085, 104], i: [0.38, 24] },
  { u: 0.25, o: [0.07, 76], i: [0.386, 17] },
  { u: 0.375, o: [0.055, 40], i: [0.39, 9] },
  { u: 0.5, o: [0.04, 8], i: [0.392, 0] },
  { u: 0.625, o: [0.06, -22], i: [0.392, -9] },
  { u: 0.75, o: [0.13, -44], i: [0.39, -18] },
  { u: 0.875, o: [0.2, -62], i: [0.386, -26] },
  { u: 1, o: [0.25, -80], i: [0.378, -34] },
]
/**
 * Over the front of the knee to the tibial tuberosity. The patella rides on the femoral condyles as
 * the knee bends, so the tendon wraps the front of the joint: one wrap point on the femur (the
 * trochlea) and one on the tibia (the front of the plateau) keep its moment arm at about 4–5 cm
 * through deep flexion instead of collapsing past 90°, which a single point on the femur would do.
 */
const PATELLA_WRAP: Via = { seg: 'Thigh', pts: [P(limbPoint('leg', THIGH - 0.012, 0, 0.004))], wrap: true }
const TIBIA_WRAP: Via = { seg: 'Shank', pts: [P(thighToShank(limbPoint('leg', THIGH + 0.008, 0, 0.002)))], wrap: true }
const TIBIAL_TUBEROSITY: Attachment = { seg: 'Shank', pts: [P(thighToShank(limbPoint('leg', THIGH + 0.07, 0, -0.006)))] }
const quadLine = (o: Attachment): MuscleLine => ({ origin: o, via: [PATELLA_WRAP, TIBIA_WRAP], insertion: TIBIAL_TUBEROSITY })

export const QUADRICEPS: MuscleDef = {
  id: 'quadriceps-femoris',
  layer: 'superficial',
  skin: ['leg'],
  origin: { seg: 'Thigh', pts: fibreRow('leg', QUADS_FIBRES, 0), u: QUADS_FIBRES.map((f) => f.u) },
  via: limbVias('leg', 'Thigh', QUADS_FIBRES, [0.25, 0.5, 0.75]),
  insertion: { seg: 'Thigh', pts: fibreRow('leg', QUADS_FIBRES, 1), u: QUADS_FIBRES.map((f) => f.u) },
  architecture: { type: 'unipennate', pennationDeg: 0 },
  tendon: { proximal: 0.04, distal: 0.13 },
  belly: { thickness: 0.009, peakV: 0.5, peakU: 0.42 },
  regions: [
    {
      id: 'vastus-lateralis',
      u: [0, 0.375],
      architecture: { type: 'unipennate', pennationDeg: -18.4 },
      belly: { thickness: 0.009, peakV: 0.45, peakU: 0.45 },
      line: quadLine({ seg: 'Thigh', pts: [P(limbPoint('leg', 0.13, 70, -0.06))] }),
    },
    {
      id: 'rectus-femoris',
      u: [0.375, 0.625],
      architecture: { type: 'bipennate', pennationDeg: -13.9, raphe: 0.5 },
      belly: { thickness: 0.007, peakV: 0.42 },
      // anterior inferior iliac spine (pelvis frame: origin between the hip joints)
      line: quadLine({ seg: 'pelvis', pts: [[0.1, 0.048, 0.034]] }),
    },
    {
      id: 'vastus-medialis',
      u: [0.625, 1],
      architecture: { type: 'unipennate', pennationDeg: 29.6 },
      // the "teardrop" low on the medial side
      belly: { thickness: 0.011, peakV: 0.78, peakU: 0.55 },
      line: quadLine({ seg: 'Thigh', pts: [P(limbPoint('leg', 0.24, -40, -0.05))] }),
    },
  ],
  appMuscle: ['quads'],
  crosses: ['hip', 'knee'],
  fibreLines: 34,
  bulge: 1.5,
  covered: [
    { by: 'tensor-fasciae-latae', ref: 'gray1918: the tensor fasciae latae lies over the upper part of the vastus lateralis' },
    { by: 'sartorius', ref: 'gray1918: the sartorius crosses over the rectus femoris and the vastus medialis' },
  ],
  fibreChecks: [
    // seen from the front: the vastus lateralis runs down and in to the patella ...
    { u: 0.19, v: 0.55, angleDeg: -112, ref: 'gray1918: the vastus lateralis ends in the lateral border of the quadriceps tendon and patella; ward2009: 18.4 degrees' },
    // ... the rectus femoris opens a feather toward the knee ...
    { u: 0.45, v: 0.5, angleDeg: -78, ref: 'gray1918: the superficial fibres of the rectus femoris are bipenniform; ward2009: 13.9 degrees' },
    { u: 0.55, v: 0.5, angleDeg: -102, ref: 'gray1918: the superficial fibres of the rectus femoris are bipenniform; ward2009: 13.9 degrees' },
    // ... and the vastus medialis runs down and out, its lowest fibres nearly across
    { u: 0.82, v: 0.6, angleDeg: -50, ref: 'gray1918: the lowest fibres of the vastus medialis are nearly horizontal; ward2009: 29.6 degrees' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), quadriceps femoris: the four heads, the quadriceps tendon, patella and patellar ligament",
    'ward2009: pennation angles of the four heads [recalled]',
  ],
}

/* ───────────────────────── Vastus intermedius (deep) ─────────────────────────
 *
 * Gray 1918: from the front and lateral surfaces of the upper two thirds of the femur, under the
 * rectus femoris and the vastus lateralis, into the deep surface of the quadriceps tendon. Deep
 * (V3-SPEC §8.1): drawn as a dashed outline with a faint fill inside the quadriceps sheet, never as
 * if on the surface; no relief, no bulge. Fibres nearly along the femur (Ward 2009: 4.5° [recalled]).
 */
const VI_FIBRES: readonly LimbFibre[] = [
  { u: 0, o: [0.12, 78], i: [0.37, 20] },
  { u: 0.5, o: [0.1, 32], i: [0.375, 6] },
  { u: 1, o: [0.13, -8], i: [0.372, -8] },
]

export const VASTUS_INTERMEDIUS: MuscleDef = {
  id: 'vastus-intermedius',
  layer: 'deep',
  skin: ['leg'],
  origin: { seg: 'Thigh', pts: fibreRow('leg', VI_FIBRES, 0), u: VI_FIBRES.map((f) => f.u) },
  via: limbVias('leg', 'Thigh', VI_FIBRES, [0.33, 0.66]),
  insertion: { seg: 'Thigh', pts: fibreRow('leg', VI_FIBRES, 1), u: VI_FIBRES.map((f) => f.u) },
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.04, distal: 0.1 },
  belly: { thickness: 0, peakV: 0.5 },
  regions: [{ id: 'vastus-intermedius', u: [0, 1], line: quadLine({ seg: 'Thigh', pts: [P(limbPoint('leg', 0.2, 25, -0.07))] }) }],
  appMuscle: ['quads'],
  crosses: ['knee'],
  fibreLines: 12,
  bulge: 0,
  fibreChecks: [{ u: 0.5, v: 0.5, angleDeg: -96, ref: 'gray1918: the vastus intermedius runs down the front of the femur; ward2009: 4.5 degrees' }],
  refs: ['gray1918', "Gray's Anatomy (1918), vastus intermedius: origin, position under the rectus femoris, insertion", 'ward2009 [recalled]'],
}

/**
 * The muscles the renderer bakes, in id order: a muscle's index here (with its side) is its numeric
 * id in the vertex attributes and its tile in the work-map texture. Append only; never reorder.
 * P0 (phase 3) proved the pipeline on the pectoralis major; P1 adds the deltoid, triceps, the
 * quadriceps' superficial heads and the vastus intermedius (deep). P2b (`girdle.ts`) adds the
 * shoulder-girdle and back muscles: trapezius, rhomboids, posterior rotator cuff, teres major,
 * latissimus dorsi and serratus anterior. P5b adds the trunk (`trunk.ts`: rectus abdominis, external and
 * internal obliques, erector spinae, quadratus lumborum) and the hip and leg (`lower.ts`: the gluteals, the
 * iliopsoas, tensor fasciae latae, sartorius, the adductors, the hamstrings, gastrocnemius, soleus and
 * tibialis anterior). P5c adds the arm (`arm.ts`: the biceps brachii, the brachialis, the brachioradialis
 * and the forearm's flexor and extensor groups): with it every atlas region has a sheet. A skin vertex
 * keeps up to four of them (`bake.ts` slots); `bake.test.ts` checks that no vertex ever needs more.
 */
export const MUSCLE_DEFS: readonly MuscleDef[] = [
  PEC_MAJOR,
  DELTOID,
  TRICEPS,
  QUADRICEPS,
  VASTUS_INTERMEDIUS,
  ...GIRDLE_DEFS,
  ...TRUNK_DEFS,
  ...LOWER_DEFS,
  ...ARM_DEFS,
]

/** The whole-length regions of a muscle: the renderer's bands (glow timing, own fibre pattern). */
export function bandsOf(def: MuscleDef): readonly MuscleRegion[] {
  const full = def.regions.filter((r) => !r.v || (r.v[0] <= 0 && r.v[1] >= 1))
  return full.length ? [...full].sort((a, b) => a.u[0] - b.u[0]) : [{ id: def.regions[0]?.id ?? (def.id as RegionId), u: [0, 1] }]
}

/**
 * The region with its own line of action that is not a whole-length band (the medial head of the
 * triceps, low on the arm beside the tendon): measured on its own line and shown with its own state
 * inside its (u, v) box, so it never glows with the band it lies in.
 */
export function insetOf(def: MuscleDef): MuscleRegion | undefined {
  const bands = bandsOf(def)
  return def.regions.find((r) => !!r.line && !!r.v && !bands.includes(r))
}

/**
 * Whether another muscle runs under this one's whole outline on the same skin (a `covered` entry
 * naming it, without `v` or `seg`: the deltoid over the origin of the triceps). Inside its own
 * outline such a muscle is drawn on top, decided per pixel (`shader.ts`, `hit.ts`).
 */
export function coversAnother(def: MuscleDef, defs: readonly MuscleDef[] = MUSCLE_DEFS): boolean {
  return defs.some((d) => d !== def && !!d.covered?.some((c) => c.by === def.id && !c.v && !c.seg))
}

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
