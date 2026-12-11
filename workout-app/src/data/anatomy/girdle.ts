/**
 * The shoulder-girdle and back muscles of the anatomy layer (P2b, V3-SPEC §8.1, [ana §4.1]): the
 * trapezius, the rhomboids, the posterior rotator cuff (supraspinatus, infraspinatus, teres minor),
 * the teres major, the latissimus dorsi and the serratus anterior.
 *
 * They pull on the shoulder blade, which the rig does not skin (decision 28 (ג)): their scapular ends are
 * written in the scapula frames of `src/demo3d/anatomy/scapula.ts`, which follow the arm and the trunk
 * with the scapulohumeral rhythm, so their computed lengths see the blade turn, tilt and glide even
 * though the skin over it does not. The muscles from the thorax to the blade attach to 'Scapula' (the
 * blade on the chest wall); the ones from the blade to the humerus attach to 'Glenoid' (the same blade
 * with its glenoid on the rig's shoulder joint). Both are the shoulder-girdle frame at the bind pose.
 *
 * As in `muscles.ts`, each muscle has two descriptions:
 * - the DRAWN sheet, on the bind-pose skin of the trunk (every point within a few millimetres of it),
 *   written as fibres of (world height, angle around the body) at the origin and the insertion, with
 *   shape vias on the skin between them (`torsoFibres`): what the bake paints;
 * - a LINE OF ACTION per part (`MuscleRegion.line`), from bone to bone, under the skin: what the
 *   mechanics measure. Where the drawn sheet has to stop short of the bone (the humerus, under the arm's
 *   own skin) or cannot follow it (the twisted tendon of the latissimus), only the line goes on.
 *
 * Every muscle is written for the figure's LEFT side and mirrored for the right by the renderer.
 * Heights are world metres at the bind pose (`rig/proportions.ts`: hip joints 0.943, shoulder joints
 * 1.456, C7 1.483, T12 / L1 1.193); angles as `surface.ts` `torsoPoint` (0 front, 90 the figure's left
 * side, 180 the spine).
 *
 * Not drawn (no atlas region): the levator scapulae, the pectoralis minor and the subscapularis
 * (anterior, on the costal surface of the blade).
 *
 * Pure data: no three.js, no rendering.
 */
import { HIP_HEIGHT, LUMBAR_LENGTH, LUMBAR_ORIGIN, NECK_LENGTH, NECK_ORIGIN, SHOULDER_SOCKET } from '@/demo3d/rig/proportions'
import type { AnatSegment, Attachment, MuscleDef, MuscleLine, Vec3, Via, WrapSurface } from './muscles'
import { MEDIAL_BORDER, SCAPULA, SCAPULAR_SPINE, onBack, thoracicLevel } from './scapula'
import { BIND_ARM_ABDUCT, THORAX_R, THORAX_Z, bodyPoint, r4, torsoR, torsoToGirdle, worldToThorax } from './surface'

type P3 = [number, number, number]
const P = (p: readonly number[]): Vec3 => r4([p[0], p[1], p[2]])

/* ───────────────────────── writing points ───────────────────────── */

/** A point on the bind-pose skin of the trunk or the neck at world height y and `angle`, thorax frame. */
export const skinAt = (y: number, angle: number, out = 0): P3 => bodyPoint(torsoR(y), angle, out)

/**
 * The angle around the body of the back's (or the front's) skin point at world height y that lies x metres
 * to the figure's left of the midline: for muscles written by their distance from the spine.
 */
export function angleAtX(y: number, x: number, face: 'back' | 'front' = 'back'): number {
  let lo = 90
  let hi = face === 'back' ? 180 : 0
  for (let k = 0; k < 48; k++) {
    const m = (lo + hi) / 2
    if (skinAt(y, m)[0] > x) lo = m
    else hi = m
  }
  return Math.round(((lo + hi) / 2) * 10) / 10
}

/** World point (bind pose) → thorax frame. */
export const thoraxOf = (w: P3): Vec3 => P(worldToThorax(w))
/** World point → scapula frame (the shoulder-girdle frame at the bind pose: origin at the glenoid). */
const scapulaOf = (w: P3): Vec3 => P(torsoToGirdle(worldToThorax(w)))
/** Thorax-frame point → scapula frame. */
const thoraxToScapula = (p: P3): Vec3 => P(torsoToGirdle(p))
/** World point → neck, head, lumbar and pelvis frames (bind pose: thorax axes, their own origins). */
const NECK_O: P3 = [0, HIP_HEIGHT + THORAX_R + NECK_ORIGIN[1], THORAX_Z + NECK_ORIGIN[2]]
const headOf = (w: P3): Vec3 => P([w[0] - NECK_O[0], w[1] - NECK_O[1] - NECK_LENGTH, w[2] - NECK_O[2]])
export const lumbarOf = (w: P3): Vec3 => P([w[0], w[1] - HIP_HEIGHT - LUMBAR_ORIGIN[1], w[2] - LUMBAR_ORIGIN[2]])
export const pelvisOf = (w: P3): Vec3 => P([w[0], w[1] - HIP_HEIGHT, w[2]])
/** World point → upper-arm frame (bind pose: the arm hangs `BIND_ARM_ABDUCT` out; y down the bone, z forward). */
const ARM_S = Math.sin((BIND_ARM_ABDUCT * Math.PI) / 180)
const ARM_C = Math.cos((BIND_ARM_ABDUCT * Math.PI) / 180)
const SOCKET_W: P3 = [SHOULDER_SOCKET[0], HIP_HEIGHT + THORAX_R + SHOULDER_SOCKET[1], THORAX_Z + SHOULDER_SOCKET[2]]
export const armOf = (w: P3): Vec3 => {
  const d = [w[0] - SOCKET_W[0], w[1] - SOCKET_W[1], w[2] - SOCKET_W[2]]
  return P([-ARM_C * d[0] - ARM_S * d[1], ARM_S * d[0] - ARM_C * d[1], d[2]])
}

/* ───────────────────────── drawn sheets on the trunk ───────────────────────── */

/** World height and angle around the body of a point on the trunk's skin. */
export type YA = readonly [y: number, angle: number]
/**
 * One fibre of a drawn sheet: its u, its ends on the skin, and how much it bends (0, the default: height
 * and angle move together, a helix on the skin; toward 1: it leaves the origin round the body first and
 * rises late, a quadratic curve in (height, angle) whose control point sits `bend` of the way from the
 * straight fibre's middle to the corner below the insertion).
 */
export interface TorsoFibre {
  u: number
  o: YA
  i: YA
  bend?: number
}

/** Thorax-frame points along every fibre at fraction t. */
export function torsoRow(fibres: readonly TorsoFibre[], t: number): P3[] {
  return fibres.map(({ o, i, bend = 0 }) => {
    const dy = i[0] - o[0]
    const da = i[1] - o[1]
    // control point: the straight fibre's middle moved toward (o height, i angle)
    const cy = o[0] + (dy * (1 - bend)) / 2
    const ca = o[1] + (da * (1 + bend)) / 2
    const a = (1 - t) * (1 - t)
    const b = 2 * t * (1 - t)
    const c = t * t
    return r4(skinAt(a * o[0] + b * cy + c * i[0], a * o[1] + b * ca + c * i[1]))
  })
}

/**
 * A thorax-frame point re-expressed in another trunk segment's frame at the bind pose: the scapula's, the
 * pelvis' or the lumbar segment's (all with thorax axes there, their own origins).
 */
export function fromThorax(seg: AnatSegment, p: P3): Vec3 {
  if (seg === 'Scapula') return thoraxToScapula(p)
  if (seg === 'pelvis') return P([p[0], p[1] + THORAX_R, p[2] + THORAX_Z])
  if (seg === 'lumbar') return P([p[0], p[1] + LUMBAR_LENGTH, p[2]])
  return P(p)
}

/**
 * The drawn sheet of a muscle on the trunk: origin, shape vias and insertion, each end in its own frame,
 * the shape vias in `viaSeg`'s (the thorax by default; the pelvis for a sheet on the hip, the lumbar
 * segment for one across the waist).
 */
export function torsoSheet(
  fibres: readonly TorsoFibre[],
  originSeg: AnatSegment,
  insertionSeg: AnatSegment,
  vias: readonly number[] = [0.2, 0.4, 0.6, 0.8],
  viaSeg: AnatSegment = 'thorax',
): Pick<MuscleDef, 'origin' | 'via' | 'insertion'> {
  const u = fibres.map((f) => f.u)
  const inSeg = (seg: AnatSegment, pts: P3[]): Vec3[] => pts.map((p) => fromThorax(seg, p))
  return {
    origin: { seg: originSeg, pts: inSeg(originSeg, torsoRow(fibres, 0)), u },
    via: vias.map((t): Via => ({ seg: viaSeg, pts: inSeg(viaSeg, torsoRow(fibres, t)), u, wrap: false })),
    insertion: { seg: insertionSeg, pts: inSeg(insertionSeg, torsoRow(fibres, 1)), u },
  }
}

export const line = (origin: Attachment, insertion: Attachment, via?: readonly Via[]): MuscleLine => ({ origin, via, insertion })
export const at = (seg: AnatSegment, p: Vec3): Attachment => ({ seg, pts: [p] })
export const wrapVia = (seg: AnatSegment, p: Vec3): Via => ({ seg, pts: [p], wrap: true })

/** Spinous process of thoracic vertebra n, `depth` metres under the skin of the back (world point). */
const spinous = (n: number, depth = 0.009): P3 => {
  const y = thoracicLevel(n)
  const back = skinAt(y, 180)
  return [0, y, back[2] + THORAX_Z + depth]
}

/* ───────────────────────── Trapezius ─────────────────────────
 *
 * Gray 1918 (trapezius): from the external occipital protuberance and the medial third of the superior
 * nuchal line, the ligamentum nuchae, the spinous process of the seventh cervical and the spinous
 * processes of all the thoracic vertebrae. "The superior fibres proceed downward and lateralward, the
 * inferior upward and lateralward, and the middle horizontally"; the superior ones insert on the
 * posterior border of the lateral third of the clavicle, the middle ones on the medial margin of the
 * acromion and the superior lip of the spine of the scapula, the inferior ones converge in an
 * aponeurosis that glides over the smooth triangle at the root of the spine to a tubercle at its apex.
 *
 * u runs along the origin from the occiput (0) down the nuchal ligament to C7 (0.375), T3/T4 (0.625)
 * and T12 (1); the three parts are the atlas bands: upper 0 … 0.375 (occiput to C7, the descending
 * part), middle 0.375 … 0.625 (C7 to T3, the transverse part), lower 0.625 … 1 (T4 to T12, the
 * ascending part). One flat sheet, so one fan with no groove between the parts.
 *
 * The drawn middle fibres end on the spine; the lower ones where their aponeurosis begins, 2 cm short of
 * the tubercle (they converge on it, and a sheet cannot close into a point).
 *
 * Lines of action: the upper part from the occiput (head frame) over the root of the neck to the
 * lateral clavicle. The clavicle is written in the GIRDLE frame, not the scapula's: it follows the
 * girdle's elevation, protraction and the rig's lift overhead, while the scapula frame turns about the
 * glenoid, which would carry the clavicle's end down and in as the blade rotates upward. The middle part
 * runs from T1 to the acromial end of the spine, the lower part from T8 to the tubercle at the root of
 * the spine, both on the scapula.
 */
/** The tubercle at the apex of the smooth triangle at the root of the spine (scapula frame). */
const ROOT_TUBERCLE = onBack(1.426, 0.092)
/**
 * Where a lower fibre from the spine at height y0 meets the aponeurosis: 2 cm short of the tubercle on the
 * straight line toward it (world height, angle). The lower fibres all converge on the tubercle, so a sheet
 * drawn to it would close into a point; stopping at the aponeurosis keeps them side by side.
 */
function towardTubercle(y0: number, short = 0.012): YA {
  const T = [0.092, 1.426] as const
  const dx = T[0]
  const dy = T[1] - y0
  const k = short / Math.hypot(dx, dy)
  const y = T[1] - dy * k
  return [Math.round(y * 1e4) / 1e4, angleAtX(y, T[0] - dx * k)]
}
const TRAP_FIBRES: readonly TorsoFibre[] = [
  { u: 0, o: [1.615, 158], i: [1.497, 80] },
  { u: 0.125, o: [1.6, 180], i: [1.494, 92] },
  { u: 0.25, o: [1.55, 180], i: [1.489, 102] },
  { u: 0.375, o: [1.483, 180], i: [1.482, 112] },
  { u: 0.5, o: [1.447, 180], i: [1.462, angleAtX(1.462, 0.145)] },
  // the lowest middle fibres, on the medial part of the spine of the scapula (keeps the insertion row
  // on the spine between the acromial and the tubercle ends, so the sheet stays even there)
  { u: 0.5625, o: [1.424, 180], i: [1.437, angleAtX(1.437, 0.108)] },
  { u: 0.625, o: [1.4, 180], i: towardTubercle(1.4) },
  { u: 0.75, o: [1.345, 180], i: towardTubercle(1.345) },
  { u: 0.875, o: [1.27, 180], i: towardTubercle(1.27) },
  { u: 1, o: [1.193, 180], i: towardTubercle(1.193) },
]

export const TRAPEZIUS: MuscleDef = {
  id: 'trapezius',
  layer: 'superficial',
  skin: ['torso'],
  ...torsoSheet(TRAP_FIBRES, 'thorax', 'Scapula'),
  architecture: { type: 'fan' },
  tendon: { proximal: 0.07, distal: 0.07 },
  belly: { thickness: 0.006, peakV: 0.5, peakU: 0.3 },
  regions: [
    {
      id: 'trapezius.upper',
      u: [0, 0.375],
      belly: { thickness: 0.009, peakV: 0.55, peakU: 0.55 },
      line: line(at('head', headOf([0.02, 1.615, -0.078])), at('Girdle', P(torsoToGirdle(worldToThorax([0.158, 1.494, 0.012])))), [
        // over the root of the neck, under the skin of the shoulder's slope
        wrapVia('thorax', thoraxOf([0.06, 1.522, -0.066])),
      ]),
    },
    {
      id: 'trapezius.middle',
      u: [0.375, 0.625],
      belly: { thickness: 0.004, peakV: 0.5 },
      line: line(at('thorax', thoraxOf(spinous(1))), at('Scapula', SCAPULAR_SPINE[4])),
    },
    {
      id: 'trapezius.lower',
      u: [0.625, 1],
      belly: { thickness: 0.003, peakV: 0.45 },
      line: line(at('thorax', thoraxOf(spinous(8))), at('Scapula', ROOT_TUBERCLE)),
    },
  ],
  appMuscle: ['traps'],
  crosses: ['spine', 'scapula'],
  fibreLines: 34,
  bulge: 0,
  fibreChecks: [
    // seen from behind (the frontal plane), toward the figure's side
    { u: 0.08, v: 0.5, angleDeg: -42, ref: 'gray1918: the superior fibres proceed downward and lateralward' },
    { u: 0.25, v: 0.5, angleDeg: -18, ref: 'gray1918: the superior fibres proceed downward and lateralward (the lower nuchal fibres less steeply)' },
    { u: 0.4, v: 0.5, angleDeg: 0, ref: 'gray1918: the middle fibres run horizontally' },
    { u: 0.5, v: 0.5, angleDeg: 6, ref: 'gray1918: the middle fibres run horizontally' },
    { u: 0.6, v: 0.5, angleDeg: 18, ref: 'gray1918: the middle fibres run horizontally, the lowest of them rising a little' },
    { u: 0.75, v: 0.5, angleDeg: 40, ref: 'gray1918: the inferior fibres run upward and lateralward' },
    { u: 0.875, v: 0.5, angleDeg: 58, ref: 'gray1918: the inferior fibres run upward and lateralward' },
    { u: 0.97, v: 0.5, angleDeg: 68, ref: 'gray1918: the inferior fibres converge on the tubercle at the root of the spine' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), trapezius: origin on the occiput, ligamentum nuchae and the spinous processes C7 to T12, insertion on the lateral clavicle, acromion and spine of the scapula, and the course of the three sets of fibres",
    'johnson1994: the three parts and their lines of action [recalled]',
  ],
}

/* ───────────────────────── Rhomboids (deep) ─────────────────────────
 *
 * Gray 1918: the rhomboid minor from the lower part of the ligamentum nuchae and the spinous processes
 * of C7 and T1 to the medial border at the root of the spine; the rhomboid major from the spinous
 * processes of T2 to T5 to the medial border below it, down to the inferior angle. The fibres run
 * downward and lateralward, under the trapezius. Drawn as one deep sheet (the atlas has one region):
 * a dashed outline with a faint fill under the trapezius, no relief.
 */
const RHOMBOID_FIBRES: readonly TorsoFibre[] = [
  { u: 0, o: [1.483, angleAtX(1.483, 0.008)], i: [1.42, angleAtX(1.42, 0.08)] },
  { u: 0.25, o: [1.459, angleAtX(1.459, 0.008)], i: [1.395, angleAtX(1.395, 0.083)] },
  { u: 0.5, o: [1.43, angleAtX(1.43, 0.008)], i: [1.365, angleAtX(1.365, 0.086)] },
  { u: 0.75, o: [1.396, angleAtX(1.396, 0.008)], i: [1.333, angleAtX(1.333, 0.09)] },
  { u: 1, o: [1.362, angleAtX(1.362, 0.008)], i: [1.302, angleAtX(1.302, 0.095)] },
]

export const RHOMBOIDS: MuscleDef = {
  id: 'rhomboids',
  layer: 'deep',
  skin: ['torso'],
  ...torsoSheet(RHOMBOID_FIBRES, 'thorax', 'Scapula', [0.33, 0.66]),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.08, distal: 0.04 },
  belly: { thickness: 0, peakV: 0.5 },
  regions: [{ id: 'rhomboids', u: [0, 1], line: line(at('thorax', thoraxOf(spinous(3))), at('Scapula', MEDIAL_BORDER[3])) }],
  appMuscle: ['upper-back'],
  crosses: ['scapula'],
  fibreLines: 14,
  bulge: 0,
  fibreChecks: [
    { u: 0.15, v: 0.5, angleDeg: -40, ref: 'gray1918: the rhomboids run downward and lateralward from the spine to the medial border' },
    { u: 0.5, v: 0.5, angleDeg: -38, ref: 'gray1918: the rhomboids run downward and lateralward from the spine to the medial border' },
    { u: 0.85, v: 0.5, angleDeg: -36, ref: 'gray1918: the rhomboids run downward and lateralward from the spine to the medial border' },
  ],
  refs: ['gray1918', "Gray's Anatomy (1918), rhomboideus minor and major: origins on C7 to T5, insertion on the medial border of the scapula, deep to the trapezius"],
}

/* ───────────────────────── Posterior rotator cuff (deep) ─────────────────────────
 *
 * Gray 1918: the supraspinatus from the medial two thirds of the supraspinatous fossa, over the top of
 * the shoulder joint under the acromion, to the highest facet of the greater tubercle; the infraspinatus
 * from the medial two thirds of the infraspinatous fossa to the middle facet; the teres minor from the
 * upper two thirds of the dorsal surface of the axillary (lateral) border to the lowest facet. All three
 * lie under the trapezius and the deltoid (the infraspinatus shows a little between them on a lean back):
 * the atlas marks them deep, so one deep sheet draws them side by side, a dashed outline with a faint
 * fill, never as if on the surface.
 *
 * u runs along their origins: from the superior angle (0) down the medial border past the root of the
 * spine (0.25, supraspinatus above, infraspinatus below) to just above the inferior angle (0.7; the
 * angle itself is the teres major's), then across the lower end of the teres minor, a strip along the
 * upper two thirds of the lateral border (0.75 … 1; its fibres arise all along the border and run with
 * it, so the strip is drawn across its lower end, which keeps the sheet free of folds). On the skin the
 * sheet stops at the back of the shoulder where the arm's dome begins: each drawn end is where the
 * straight fibre from its origin to its facet (the part's own line) leaves the trunk, so the drawn
 * fibres keep their real slope. Each part's line runs on over the humeral head (a sphere, the
 * obstacle-set method) to its facet, so external rotation shortens the infraspinatus and the teres
 * minor and abduction the supraspinatus. Simplification: the subscapularis (the anterior cuff, on the
 * costal surface of the blade) is not in the atlas and is not drawn.
 */
/** The cuff's fibres: u, origin (world height, distance from the midline), drawn end at the back of the shoulder. */
const CUFF: readonly (readonly [u: number, o: readonly [number, number], i: readonly [number, number]])[] = [
  [0, [1.447, 0.078], [1.465, 0.148]], // superior angle
  [0.125, [1.434, 0.079], [1.457, 0.15]],
  [0.25, [1.42, 0.08], [1.447, 0.153]], // root of the spine
  [0.375, [1.395, 0.082], [1.434, 0.156]],
  [0.5, [1.37, 0.085], [1.422, 0.159]],
  [0.625, [1.35, 0.087], [1.412, 0.162]],
  [0.7, [1.333, 0.09], [1.403, 0.164]], // the lowest infraspinatus fibres, above the teres major's origin at the inferior angle
  [0.75, [1.342, 0.118], [1.395, 0.167]], // the teres minor's inner edge, a third of the way up the lateral border
  [1, [1.333, 0.134], [1.388, 0.175]], // its outer edge, over the lateral border
]
const CUFF_FIBRES: readonly TorsoFibre[] = CUFF.map(([u, o, i]) => ({ u, o: [o[0], angleAtX(o[0], o[1])], i: [i[0], angleAtX(i[0], i[1])] }))
/** The humeral head, for the cuff's lines: a sphere about the joint centre, the head's radius (about 2.4 cm [recalled]). */
const HUMERAL_HEAD: WrapSurface = {
  seg: 'UpperArm',
  kind: 'sphere',
  centre: [0, 0, 0],
  radius: 0.024,
  ref: 'garner2000: obstacle-set wrapping over the humeral head [recalled]',
}

export const ROTATOR_CUFF: MuscleDef = {
  id: 'rotator-cuff',
  layer: 'deep',
  skin: ['torso'],
  ...torsoSheet(CUFF_FIBRES, 'Scapula', 'Scapula', [0.33, 0.66]),
  architecture: { type: 'fan' },
  tendon: { proximal: 0.04, distal: 0.12 },
  belly: { thickness: 0, peakV: 0.5 },
  regions: [
    {
      id: 'supraspinatus',
      u: [0, 0.25],
      // supraspinatous fossa → over the head, under the acromion → the highest facet
      line: line(at('Glenoid', scapulaOf([0.112, 1.455, -0.076])), at('UpperArm', armOf([0.215, 1.476, 0.005]))),
    },
    {
      id: 'infraspinatus',
      u: [0.25, 0.75],
      line: line(at('Glenoid', scapulaOf([0.12, 1.372, -0.084])), at('UpperArm', armOf([0.215, 1.462, -0.02]))),
    },
    {
      id: 'teres-minor',
      u: [0.75, 1],
      line: line(at('Glenoid', scapulaOf([0.146, 1.372, -0.058])), at('UpperArm', armOf([0.212, 1.447, -0.022]))),
    },
  ],
  appMuscle: ['upper-back'],
  crosses: ['shoulder'],
  fibreLines: 20,
  bulge: 0,
  wrapSurfaces: [HUMERAL_HEAD],
  fibreChecks: [
    { u: 0.12, v: 0.5, angleDeg: 18, ref: 'gray1918: the supraspinatus runs laterally from its fossa over the top of the joint' },
    { u: 0.4, v: 0.5, angleDeg: 26, ref: 'gray1918: the infraspinatus converges from its fossa upward and lateralward on the middle facet' },
    { u: 0.6, v: 0.5, angleDeg: 38, ref: 'gray1918: the infraspinatus converges from its fossa upward and lateralward on the middle facet' },
    { u: 0.88, v: 0.5, angleDeg: 50, ref: 'gray1918: the teres minor runs upward and lateralward along the axillary border' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), supraspinatus, infraspinatus and teres minor: origins in the fossae and on the axillary border, insertions on the three facets of the greater tubercle",
    'garner2000: the humeral head as a wrapping sphere [recalled]',
  ],
}

/* ───────────────────────── Teres major ─────────────────────────
 *
 * Gray 1918 (teres major): from the dorsal surface of the inferior angle and the lower third of the
 * axillary border, upward and lateralward, to the medial lip of the intertubercular groove, behind the
 * tendon of the latissimus. On the skin it is the upper part of the posterior axillary fold, above the
 * latissimus, which covers its origin at the inferior angle (a cover decided per pixel). The drawn sheet
 * stops at the fold; the line runs on under the arm to the humerus.
 */
const TERES_MAJOR_FIBRES: readonly TorsoFibre[] = [
  // u from the lower border (next to the latissimus) to the upper one; the origin row runs across the
  // fibres over the dorsal surface of the inferior angle, the drawn end across the fold. The lower
  // border bows down a little, under the latissimus' upper border (which covers it there): a straight
  // one left a hairline of bare skin between the two
  { u: 0, o: [1.294, angleAtX(1.294, 0.116)], i: [1.39, angleAtX(1.39, 0.165)], bend: 0.35 },
  { u: 0.5, o: [1.307, angleAtX(1.307, 0.106)], i: [1.403, angleAtX(1.403, 0.162)] },
  { u: 1, o: [1.32, angleAtX(1.32, 0.096)], i: [1.416, angleAtX(1.416, 0.158)] },
]

export const TERES_MAJOR: MuscleDef = {
  id: 'teres-major',
  layer: 'superficial',
  skin: ['torso'],
  ...torsoSheet(TERES_MAJOR_FIBRES, 'Scapula', 'thorax', [0.33, 0.66]),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.05, distal: 0.1 },
  belly: { thickness: 0.006, peakV: 0.5 },
  regions: [
    {
      id: 'teres-major',
      u: [0, 1],
      line: line(at('Glenoid', scapulaOf([0.116, 1.327, -0.086])), at('UpperArm', armOf([0.203, 1.371, 0.006]))),
    },
  ],
  appMuscle: ['lats'],
  crosses: ['shoulder'],
  fibreLines: 10,
  bulge: 0,
  covered: [{ by: 'latissimus-dorsi', ref: 'gray1918: the latissimus dorsi covers the teres major at the inferior angle' }],
  fibreChecks: [
    { u: 0.3, v: 0.5, angleDeg: 58, ref: 'gray1918: the teres major runs upward and lateralward from the inferior angle' },
    { u: 0.7, v: 0.5, angleDeg: 60, ref: 'gray1918: the teres major runs upward and lateralward from the inferior angle' },
  ],
  refs: ['gray1918', "Gray's Anatomy (1918), teres major: origin at the inferior angle, insertion on the medial lip of the intertubercular groove"],
}

/* ───────────────────────── Latissimus dorsi ─────────────────────────
 *
 * Gray 1918 (latissimus dorsi): from the spinous processes of the lower six thoracic vertebrae, through
 * the posterior layer of the lumbodorsal fascia from the lumbar and sacral spines, from the posterior
 * third of the iliac crest and by fleshy slips from the lower three or four ribs. "The fibres converge
 * ... the upper ones passing horizontally, the middle obliquely upward, and the lower vertically upward";
 * the muscle winds round the lower border of the teres major and ends in a tendon in the floor of the
 * intertubercular groove, twisted so that the lowest fibres insert highest.
 *
 * Drawn on the back from the lateral edge of the erector spinae (6.5 cm from the midline: the
 * lumbodorsal fascia between them is an aponeurosis, not muscle) down to the iliac crest, along it and
 * up the lower ribs. u runs along that origin: T8 (0), down to the crest (0.5), along it (0.75) and up
 * the ribs (1). The drawn sheet starts at T8, not T7: on the skin the lower trapezius covers the
 * upper-medial corner of the latissimus, and a strip of a few centimetres between them keeps every skin
 * vertex to four muscles at most (`bake.ts`). The atlas bands: upper 0 … 0.375 (the horizontal fibres from T7 to T11, over the
 * inferior angle), middle 0.375 … 0.75 (the oblique fibres from the fascia and the crest), lower
 * 0.75 … 1 (the vertical fibres from the crest and the ribs). The drawn sheet ends at the posterior
 * axillary fold without the twist (a surface sheet cannot fold under itself); each band's line runs on
 * to its own height in the groove, the upper fibres lowest: the upper and middle ones over the inferior
 * angle of the scapula (a wrap point on the blade, so upward rotation carries their path out and up as
 * it does the real muscle's), the lower ones up the side of the chest.
 */
const LAT_ORIGIN: readonly (readonly [u: number, o: YA])[] = [
  [0, [1.29, angleAtX(1.29, 0.075)]], // T8: the upper border starts below the lower trapezius' edge and crosses the inferior angle
  [0.125, [1.245, angleAtX(1.245, 0.07)]],
  [0.25, [1.2, angleAtX(1.2, 0.066)]],
  [0.375, [1.15, angleAtX(1.15, 0.066)]],
  [0.5, [1.09, angleAtX(1.09, 0.07)]],
  [0.625, [1.072, angleAtX(1.072, 0.1)]], // the posterior iliac crest
  [0.75, [1.078, angleAtX(1.078, 0.128)]],
  // the slips from the lowest ribs, round the side of the waist (the origin runs forward across the
  // vertical fibres there, not up along them)
  [0.875, [1.09, 106]],
  [1, [1.1, 97]],
]
const LAT_INSERTION: readonly (readonly [y: number, x: number])[] = [
  [1.392, 0.155],
  [1.386, 0.158],
  [1.38, 0.161],
  [1.374, 0.164],
  [1.368, 0.166],
  [1.362, 0.168],
  [1.356, 0.169],
  [1.35, 0.17],
  [1.344, 0.171],
]
/**
 * How much each fibre bends: the upper ones leave the spine nearly horizontally over the inferior angle
 * and turn up into the posterior axillary fold, the middle and lower ones run straight.
 */
const LAT_BEND = [0.9, 0.7, 0.45, 0.2, 0, 0, 0, 0, 0]
const LAT_FIBRES: readonly TorsoFibre[] = LAT_ORIGIN.map(([u, o], k) => ({
  u,
  o,
  i: [LAT_INSERTION[k][0], angleAtX(LAT_INSERTION[k][0], LAT_INSERTION[k][1])],
  bend: LAT_BEND[k],
}))
/** The floor of the intertubercular groove (upper-arm frame), where each band's tendon ends. */
const groove = (yBelow: number): Vec3 => P([0.002, yBelow, 0.013])
/**
 * Wrap points: the upper and middle fibres pass over the inferior angle of the scapula (on the blade, so
 * the line follows it as it rotates), the lower ones up the side of the chest (on the thorax).
 */
const IA = SCAPULA.inferiorAngle
const LAT_WRAP_ANGLE = wrapVia('Scapula', P([IA[0] + 0.004, IA[1] + 0.004, IA[2] - 0.009]))
const LAT_WRAP_ANGLE_LATERAL = wrapVia('Scapula', P([IA[0] + 0.016, IA[1] + 0.006, IA[2] - 0.004]))
const LAT_WRAP_SIDE = wrapVia('thorax', thoraxOf([0.158, 1.24, -0.04]))

export const LATISSIMUS_DORSI: MuscleDef = {
  id: 'latissimus-dorsi',
  layer: 'superficial',
  skin: ['torso'],
  ...torsoSheet(LAT_FIBRES, 'thorax', 'thorax'),
  architecture: { type: 'fan' },
  tendon: { proximal: 0.05, distal: 0.1 },
  belly: { thickness: 0.006, peakV: 0.55, peakU: 0.4 },
  regions: [
    {
      id: 'lats.upper',
      u: [0, 0.375],
      belly: { thickness: 0.005, peakV: 0.55 },
      line: line(at('thorax', thoraxOf(spinous(9))), at('UpperArm', groove(0.082)), [LAT_WRAP_ANGLE]),
    },
    {
      id: 'lats.middle',
      u: [0.375, 0.75],
      belly: { thickness: 0.007, peakV: 0.6 },
      line: line(at('lumbar', lumbarOf([0.03, 1.12, -0.08])), at('UpperArm', groove(0.068)), [LAT_WRAP_ANGLE_LATERAL]),
    },
    {
      id: 'lats.lower',
      u: [0.75, 1],
      belly: { thickness: 0.006, peakV: 0.6 },
      line: line(at('pelvis', pelvisOf([0.115, 1.07, -0.075])), at('UpperArm', groove(0.054)), [LAT_WRAP_SIDE]),
    },
  ],
  appMuscle: ['lats'],
  crosses: ['shoulder', 'spine'],
  fibreLines: 30,
  bulge: 0,
  fibreChecks: [
    // seen from behind, toward the figure's side
    { u: 0.04, v: 0.12, angleDeg: 12, ref: 'gray1918: the upper fibres pass horizontally, from the spine over the inferior angle' },
    { u: 0.06, v: 0.6, angleDeg: 66, ref: 'gray1918: the muscle winds round the lower border of the teres major (the posterior axillary fold)' },
    { u: 0.3, v: 0.5, angleDeg: 56, ref: 'gray1918: the fibres converge on the axilla, the lower the steeper' },
    { u: 0.5, v: 0.5, angleDeg: 62, ref: 'gray1918: the middle fibres pass obliquely upward' },
    { u: 0.7, v: 0.5, angleDeg: 72, ref: 'gray1918: the lower fibres pass vertically upward' },
    { u: 0.9, v: 0.5, angleDeg: 76, ref: 'gray1918: the lower fibres pass vertically upward (round the side of the chest, so a little forward seen from behind)' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), latissimus dorsi: origins on T7 to T12, the lumbodorsal fascia, the iliac crest and the lower ribs, fibre course, the twisted tendon in the floor of the intertubercular groove",
  ],
}

/* ───────────────────────── Serratus anterior ─────────────────────────
 *
 * Gray 1918 (serratus anterior): by fleshy digitations from the outer surfaces of the upper eight or nine
 * ribs, round the chest wall between the ribs and the scapula, to the costal surface of the medial
 * border, "the lower digitations ... converge, to be inserted into the inferior angle". On the skin
 * only the digitations on the lateral chest wall show, between the pectoralis major in front and the
 * latissimus behind; from about the middle of its length the sheet runs under the latissimus and the
 * blade (covered there, so it takes no vertex slot). The atlas has one region; its line is the lower
 * part's, the bulk of the muscle and the upward rotator: from the sixth rib round the posterolateral
 * chest wall (a cylinder inside the rib cage) to the inferior angle, so protraction and upward rotation
 * shorten it.
 */
const SERRATUS_FIBRES: readonly TorsoFibre[] = [
  { u: 0, o: [1.4, 64], i: [1.44, angleAtX(1.44, 0.08)] },
  { u: 0.25, o: [1.35, 58], i: [1.39, angleAtX(1.39, 0.083)] },
  { u: 0.5, o: [1.3, 54], i: [1.33, angleAtX(1.33, 0.09)] },
  { u: 0.75, o: [1.25, 52], i: [1.305, angleAtX(1.305, 0.095)] },
  { u: 1, o: [1.195, 54], i: [1.3, angleAtX(1.3, 0.098)] },
]

export const SERRATUS_ANTERIOR: MuscleDef = {
  id: 'serratus-anterior',
  layer: 'superficial',
  skin: ['torso'],
  ...torsoSheet(SERRATUS_FIBRES, 'thorax', 'Scapula'),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.04, distal: 0.05 },
  belly: { thickness: 0.004, peakV: 0.25, peakU: 0.6 },
  regions: [
    {
      id: 'serratus-anterior',
      u: [0, 1],
      line: line(at('thorax', P(skinAt(1.27, 56, -0.012))), at('Scapula', P([IA[0], IA[1], IA[2] + 0.006]))),
    },
  ],
  appMuscle: [],
  crosses: ['scapula'],
  fibreLines: 16,
  bulge: 0,
  // the rib cage under it: a vertical cylinder in the thorax, inside the chest wall at the level of the
  // sixth to eighth ribs, so the line wraps round the chest when the blade sits far back (retraction)
  // and comes off it as the blade glides forward and turns upward
  wrapSurfaces: [
    { seg: 'thorax', kind: 'cylinder', centre: thoraxOf([0, 1.28, -0.01]), radius: 0.118, axis: [0, 1, 0], ref: 'garner2000: obstacle-set wrapping [recalled]' },
  ],
  covered: [
    { v: [0.5, 1], by: 'latissimus-dorsi', ref: 'gray1918: behind the mid-axillary line the serratus runs under the latissimus and the scapula' },
    { by: 'latissimus-dorsi', ref: 'gray1918: the latissimus covers the serratus behind the mid-axillary line' },
    { by: 'pectoralis-major', ref: 'gray1918: the upper digitations lie under the pectoralis major' },
  ],
  fibreChecks: [
    // seen from the side, toward the front: the digitations run back (and the lower ones up) round the chest
    { u: 0.1, v: 0.2, angleDeg: 168, plane: 'sagittal', ref: 'gray1918: the upper digitations run nearly horizontally backward round the chest wall' },
    { u: 0.5, v: 0.2, angleDeg: 162, plane: 'sagittal', ref: 'gray1918: the middle digitations run backward round the chest wall' },
    { u: 0.9, v: 0.2, angleDeg: 150, plane: 'sagittal', ref: 'gray1918: the lower digitations converge upward and backward on the inferior angle' },
  ],
  refs: ['gray1918', "Gray's Anatomy (1918), serratus anterior: digitations from the upper eight or nine ribs, insertion on the costal surface of the medial border and the inferior angle"],
}

/** The shoulder-girdle and back muscles, in the order `MUSCLE_DEFS` appends them. */
export const GIRDLE_DEFS: readonly MuscleDef[] = [TRAPEZIUS, RHOMBOIDS, ROTATOR_CUFF, TERES_MAJOR, LATISSIMUS_DORSI, SERRATUS_ANTERIOR]

