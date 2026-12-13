/**
 * The muscles of the abdominal wall and the lower back (P5b, V3-SPEC §8.1, [ana §4.1]): the rectus
 * abdominis, the external and internal obliques, the erector spinae and the quadratus lumborum.
 *
 * Written as `girdle.ts` writes the back: each muscle has a DRAWN sheet on the bind-pose skin of the
 * trunk (heights in world metres at the bind pose, angles round the body as `surface.ts` `torsoPoint`: 0
 * front, 90 the figure's left side, 180 the spine) and a LINE OF ACTION per part from bone to bone (or,
 * for the long muscles that lie just under the skin of the front and the back, along the skin through
 * the lumbar segment, so the line follows the curve of the spine as it bends). The lines cross the
 * rig's two spinal joints (L5/S1 between the pelvis and the lumbar segment, T12/L1 between the lumbar
 * segment and the thorax), so flexion, extension and side bending change their lengths.
 *
 * The atlas splits the rectus abdominis and the erector spinae by level (upper and lower, thoracic and
 * lumbar), not across their width: on the sheet those parts are boxes in v (the work map draws each
 * with its own level). The lower box takes the whole muscle's line (the sheet's: pubis to ribs, sacrum
 * to the thorax); the upper box is the muscle's inset region with a line of its own across the upper
 * spinal joint only (`insetOf`, slot 3), so a crunch that curls the chest shows the upper part working
 * on its own length.
 *
 * Not drawn: the transversus abdominis (not in the atlas; it lies under the internal oblique and does
 * not shorten the trunk), the aponeuroses of the obliques over the rectus sheath (tendon, not muscle:
 * the drawn obliques stop where their fleshy fibres end), the multifidus and the other deep back
 * muscles (inside the erector spinae's region).
 *
 * Every muscle is written for the figure's LEFT side and mirrored for the right by the renderer.
 * Pure data: no three.js, no rendering.
 */
import type { AnatSegment, MuscleDef, Vec3, Via } from './muscles'
import { type TorsoFibre, type YA, angleAtX, at, fromThorax, line, lumbarOf, pelvisOf, skinAt, thoraxOf, torsoSheet } from './girdle'

/**
 * A drawn sheet written as rows across the muscle: each row is the (height, angle) of every fibre at one
 * level, from the origin row to the insertion row; the rows between are shape vias on the skin. One row
 * may be a WRAP row in another segment (`wrapRow`): the sheet's own line of action then runs through it,
 * along the skin, instead of cutting the chord between the ends. The shape rows below the wrap row move
 * with the origin's segment and those above it with the insertion's (without one, with the lumbar
 * segment between them), so the posed sheet bends with the spine.
 */
function rowSheet(
  u: readonly number[],
  rows: readonly (readonly YA[])[],
  originSeg: AnatSegment,
  insertionSeg: AnatSegment,
  wrapRow?: { index: number; seg: AnatSegment },
): Pick<MuscleDef, 'origin' | 'via' | 'insertion'> {
  const pts = (row: readonly YA[], seg: AnatSegment): Vec3[] => row.map(([y, a]) => fromThorax(seg, skinAt(y, a)))
  const last = rows.length - 1
  return {
    origin: { seg: originSeg, pts: pts(rows[0], originSeg), u },
    via: rows.slice(1, last).map((row, k): Via => {
      const wrap = wrapRow?.index === k + 1
      const seg: AnatSegment = wrap ? wrapRow!.seg : wrapRow ? (k + 1 < wrapRow.index ? originSeg : insertionSeg) : 'lumbar'
      return { seg, pts: pts(row, seg), u, wrap }
    }),
    insertion: { seg: insertionSeg, pts: pts(rows[last], insertionSeg), u },
  }
}

/** A row of fibres at height y, each `xs[k]` metres from the midline, on the front or the back. */
const rowAtX = (y: number, xs: readonly number[], face: 'front' | 'back'): YA[] => xs.map((x) => [y, angleAtX(y, x, face)])

/* ───────────────────────── Rectus abdominis ─────────────────────────
 *
 * Gray 1918 (rectus abdominis): "a long flat muscle, which extends along the whole length of the front of
 * the abdomen ... It is much broader above", from the crest and the symphysis of the pubis to the
 * cartilages of the fifth, sixth and seventh ribs; its fibres run vertically, crossed by three tendinous
 * intersections, and the linea alba separates the two muscles (wider above the umbilicus).
 *
 * u runs across the muscle from the linea alba (0) to the lateral border, the linea semilunaris (1); v from
 * the pubis (0) to the ribs (1). The drawn upper end runs under the lower border of the pectoralis major,
 * which covers it there (decided per pixel). The atlas parts are boxes in v about the umbilicus (the
 * work-map texels are quarters of v, so the split sits at v 0.5, a few centimetres above it).
 *
 * Lines of action: the whole muscle (the lower box) from the pubis along the front of the abdomen,
 * through a wrap point on the lumbar segment at the umbilicus, to the costal cartilages; the upper part
 * from that point to the cartilages, across T12/L1 only.
 */
const RA_U = [0, 0.25, 0.5, 0.75, 1]
const RA_ROWS: readonly YA[][] = [
  rowAtX(0.93, [0.005, 0.011, 0.017, 0.024, 0.031], 'front'), // the pubic crest and symphysis
  rowAtX(1.0, [0.006, 0.017, 0.029, 0.041, 0.054], 'front'),
  rowAtX(1.07, [0.007, 0.022, 0.037, 0.053, 0.069], 'front'), // the umbilicus: the wrap row on the lumbar segment
  rowAtX(1.14, [0.008, 0.025, 0.042, 0.06, 0.078], 'front'),
  rowAtX(1.205, [0.008, 0.027, 0.046, 0.065, 0.085], 'front'),
  rowAtX(1.262, [0.008, 0.028, 0.048, 0.068, 0.089], 'front'), // the fifth to seventh costal cartilages
]
/** The umbilical wrap point of the rectus' lines (lumbar frame): the front of the abdomen at the umbilicus. */
const UMBILICUS = lumbarOf(skinAt(1.07, angleAtX(1.07, 0.03, 'front'), -0.004))

export const RECTUS_ABDOMINIS: MuscleDef = {
  id: 'rectus-abdominis',
  layer: 'superficial',
  skin: ['torso'],
  ...rowSheet(RA_U, RA_ROWS, 'pelvis', 'thorax', { index: 2, seg: 'lumbar' }),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.06, distal: 0.03 },
  belly: { thickness: 0.004, peakV: 0.55, peakU: 0.45 },
  regions: [
    { id: 'rectus-abdominis.lower', u: [0, 1], v: [0, 0.5] },
    {
      id: 'rectus-abdominis.upper',
      u: [0, 1],
      v: [0.5, 1],
      line: line(at('lumbar', UMBILICUS), at('thorax', thoraxOf([0.045, 1.262, 0.098]))),
    },
  ],
  appMuscle: ['abs'],
  crosses: ['spine'],
  fibreLines: 12,
  bulge: 0,
  covered: [{ by: 'pectoralis-major', ref: 'gray1918: the upper end of the rectus lies under the lower border of the pectoralis major' }],
  fibreChecks: [
    // seen from the front: vertical, the lateral border fanning out a little toward the ribs
    { u: 0.2, v: 0.35, angleDeg: 86, ref: 'gray1918: the fibres of the rectus run vertically from the pubis to the ribs' },
    { u: 0.5, v: 0.6, angleDeg: 80, ref: 'gray1918: the rectus is much broader above (its fibres spread toward the ribs)' },
    { u: 0.85, v: 0.75, angleDeg: 76, ref: 'gray1918: the rectus is much broader above (its fibres spread toward the ribs)' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), rectus abdominis: origin on the pubic crest and symphysis, insertion on the fifth to seventh costal cartilages, vertical fibres, the linea alba",
  ],
}

/* ───────────────────────── External oblique ─────────────────────────
 *
 * Gray 1918 (obliquus externus abdominis): by eight fleshy digitations from the external surfaces and
 * inferior borders of the lower eight ribs, the upper ones interdigitating with the serratus anterior, the
 * lower with the latissimus dorsi; "the fibers from the lowest ribs pass nearly vertically downward, and
 * are inserted into the anterior half of the outer lip of the iliac crest; the middle and upper fibers,
 * directed downward and forward, end in an aponeurosis" in front of the rectus.
 *
 * Drawn: the fleshy part on the flank, between the lower border of the serratus and the front border of
 * the latissimus above and the iliac crest below, to the line where the aponeurosis begins (about 2 cm
 * outside the rectus). u runs along the origin from the posterior free border (0, the twelfth rib) forward
 * and up the ribs (1, the sixth). The serratus covers its upper digitations and the latissimus its
 * posterior border (decided per pixel), as they do where they interlock on the chest wall.
 *
 * Line of action: from the lateral lower ribs (thorax) down and forward to the front of the iliac crest
 * by the anterior superior spine (pelvis), the direction of its middle fibres: trunk flexion and bending
 * to its own side shorten it.
 */
const EO_FIBRES: readonly TorsoFibre[] = [
  { u: 0, o: [1.16, 100], i: [1.077, 95] },
  { u: 0.25, o: [1.19, 92], i: [1.068, 77] },
  { u: 0.5, o: [1.215, 83], i: [1.05, 61] },
  { u: 0.75, o: [1.24, 73], i: [1.1, angleAtX(1.1, 0.088, 'front')] },
  { u: 1, o: [1.262, 64], i: [1.165, angleAtX(1.165, 0.09, 'front')] },
]

export const EXTERNAL_OBLIQUE: MuscleDef = {
  id: 'external-oblique',
  layer: 'superficial',
  skin: ['torso'],
  ...torsoSheet(EO_FIBRES, 'thorax', 'pelvis', undefined, 'lumbar'),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.05, distal: 0.06 },
  belly: { thickness: 0.004, peakV: 0.45, peakU: 0.4 },
  regions: [
    {
      id: 'external-oblique',
      u: [0, 1],
      line: line(at('thorax', thoraxOf([0.148, 1.21, 0.03])), at('pelvis', pelvisOf([0.118, 1.025, 0.062]))),
    },
  ],
  appMuscle: ['obliques'],
  crosses: ['spine'],
  fibreLines: 16,
  bulge: 0,
  covered: [
    { by: 'serratus-anterior', ref: 'gray1918: the upper digitations of the external oblique interlock with (and here pass under) those of the serratus anterior' },
    { by: 'latissimus-dorsi', ref: 'gray1918: the lowest digitations of the external oblique meet the latissimus dorsi, whose front border overlaps them' },
  ],
  fibreChecks: [
    // seen from the side, toward the front: the lowest fibres nearly vertical, the middle and upper ones
    // downward and forward
    { u: 0.05, v: 0.5, angleDeg: -84, plane: 'sagittal', ref: 'gray1918: the fibres from the lowest ribs pass nearly vertically downward to the iliac crest' },
    { u: 0.5, v: 0.5, angleDeg: -62, plane: 'sagittal', ref: 'gray1918: the middle fibres are directed downward and forward' },
    // seen from the front, the upper ones run downward and medially toward the rectus
    { u: 0.9, v: 0.5, angleDeg: -108, ref: 'gray1918: the upper fibres are directed downward and forward (medially), to the aponeurosis' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), obliquus externus abdominis: digitations from the lower eight ribs, insertion on the iliac crest and the aponeurosis, fibre course",
  ],
}

/* ───────────────────────── Internal oblique (deep) ─────────────────────────
 *
 * Gray 1918 (obliquus internus abdominis): from the lateral half of the inguinal ligament, the anterior two
 * thirds of the iliac crest and the lumbodorsal fascia; "the posterior fibers ... pass upward and
 * lateralward to the inferior borders of the cartilages of the three lower ribs"; the middle ones run
 * upward and medialward to the aponeurosis, the lowest from the inguinal ligament arch nearly horizontally
 * toward the pubis. It lies under the external oblique, at right angles to it: deep (V3-SPEC §8.1), drawn
 * as a dashed outline with a faint fill, never as if on the surface.
 *
 * u runs along the origin from the back of the crest (0) forward along it and down the inguinal ligament
 * (1). Line of action: from the front of the iliac crest (pelvis) up and medially to the costal margin
 * (thorax): flexion and bending to its own side shorten it.
 */
const IO_FIBRES: readonly TorsoFibre[] = [
  { u: 0, o: [1.075, 100], i: [1.168, 96] },
  { u: 0.25, o: [1.07, 88], i: [1.19, 80] },
  { u: 0.5, o: [1.052, 80], i: [1.13, angleAtX(1.13, 0.088, 'front')] },
  { u: 0.75, o: [1.042, 63], i: [1.085, angleAtX(1.085, 0.082, 'front')] },
  { u: 1, o: [1.012, 55], i: [1.03, angleAtX(1.03, 0.07, 'front')] },
]

export const INTERNAL_OBLIQUE: MuscleDef = {
  id: 'internal-oblique',
  layer: 'deep',
  skin: ['torso'],
  ...torsoSheet(IO_FIBRES, 'pelvis', 'thorax', [0.33, 0.66], 'lumbar'),
  architecture: { type: 'fan' },
  tendon: { proximal: 0.04, distal: 0.06 },
  belly: { thickness: 0, peakV: 0.5 },
  regions: [
    {
      id: 'internal-oblique',
      u: [0, 1],
      line: line(at('pelvis', pelvisOf([0.14, 1.055, 0.02])), at('thorax', thoraxOf([0.1, 1.205, 0.085]))),
    },
  ],
  appMuscle: ['obliques'],
  crosses: ['spine'],
  fibreLines: 14,
  bulge: 0,
  fibreChecks: [
    // seen from the side, toward the front: the posterior fibres up and a little forward, the middle ones
    // up and forward (medially), the lowest nearly horizontal
    { u: 0.1, v: 0.5, angleDeg: 78, plane: 'sagittal', ref: 'gray1918: the posterior fibres pass upward to the cartilages of the three lower ribs' },
    { u: 0.5, v: 0.5, angleDeg: 48, plane: 'sagittal', ref: 'gray1918: the middle fibres pass upward and medialward to the aponeurosis' },
    // seen from the front: the lowest fibres run medially, nearly horizontally
    { u: 0.95, v: 0.5, angleDeg: 166, ref: 'gray1918: the lowest fibres from the inguinal ligament run nearly horizontally medialward' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), obliquus internus abdominis: origin on the inguinal ligament, the iliac crest and the lumbodorsal fascia, insertion on the lower ribs and the aponeurosis, fibre course",
  ],
}

/* ───────────────────────── Erector spinae ─────────────────────────
 *
 * Gray 1918 (sacrospinalis): from the dorsal sacrum, the posterior iliac crest and the lumbar spines by a
 * thick tendon; in the loin a large fleshy mass that divides into the iliocostalis, longissimus and
 * spinalis columns running up the back beside the spines, to the ribs, the transverse processes and the
 * spines above. Its fibres run vertically.
 *
 * Drawn on the back from the sacrum (y 0.985) up to the lower thoracic region (y 1.33), from 1 cm beside
 * the spines (u 0) to its lateral edge (u 1), widest in the loin (6.4 cm from the midline) where the
 * latissimus' aponeurosis begins. Above T12 the trapezius covers its medial part (decided per pixel); its
 * drawn end stays below the rhomboids, so the skin by the spine never needs more than four muscles. The
 * atlas parts are boxes in v: lumbar below v 0.5 (about L1), thoracic above.
 *
 * Lines of action: the whole muscle (the lumbar box) from the sacrum along the back through a wrap point on
 * the lumbar segment (L3) to the lower thorax, behind both spinal joints, so flexion lengthens it and
 * extension shortens it; the thoracic part from the lumbar segment (L2) to the thorax (T8), across T12/L1
 * only.
 */
const ES_U = [0, 0.25, 0.5, 0.75, 1]
const ES_ROWS: readonly YA[][] = [
  rowAtX(0.985, [0.01, 0.016, 0.022, 0.028, 0.034], 'back'), // the dorsal sacrum
  rowAtX(1.035, [0.01, 0.022, 0.034, 0.045, 0.056], 'back'),
  rowAtX(1.095, [0.011, 0.024, 0.038, 0.051, 0.064], 'back'), // L3: the wrap row on the lumbar segment
  rowAtX(1.155, [0.011, 0.024, 0.037, 0.05, 0.063], 'back'),
  rowAtX(1.225, [0.012, 0.023, 0.034, 0.045, 0.056], 'back'),
  rowAtX(1.29, [0.012, 0.022, 0.031, 0.041, 0.05], 'back'),
  rowAtX(1.33, [0.012, 0.021, 0.03, 0.038, 0.046], 'back'),
]

export const ERECTOR_SPINAE: MuscleDef = {
  id: 'erector-spinae',
  layer: 'superficial',
  skin: ['torso'],
  ...rowSheet(ES_U, ES_ROWS, 'pelvis', 'thorax', { index: 2, seg: 'lumbar' }),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.12, distal: 0.04 },
  belly: { thickness: 0.007, peakV: 0.3, peakU: 0.55 },
  regions: [
    { id: 'erector-spinae.lumbar', u: [0, 1], v: [0, 0.5] },
    {
      id: 'erector-spinae.thoracic',
      u: [0, 1],
      v: [0.5, 1],
      line: line(at('lumbar', lumbarOf([0.03, 1.13, -0.074])), at('thorax', thoraxOf([0.03, 1.31, -0.087]))),
    },
  ],
  appMuscle: ['lower-back'],
  crosses: ['spine'],
  fibreLines: 12,
  bulge: 0,
  covered: [{ by: 'trapezius', ref: 'gray1918: above the loin the trapezius covers the erector spinae beside the spines' }],
  fibreChecks: [
    { u: 0.3, v: 0.3, angleDeg: 90, ref: 'gray1918: the fibres of the sacrospinalis run vertically up the back' },
    { u: 0.8, v: 0.45, angleDeg: 90, ref: 'gray1918: the fibres of the sacrospinalis run vertically up the back' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), sacrospinalis: origin on the sacrum, the iliac crest and the lumbar spines, its columns up the back, vertical fibres",
  ],
}

/* ───────────────────────── Quadratus lumborum (deep) ─────────────────────────
 *
 * Gray 1918 (quadratus lumborum): "irregularly quadrilateral in shape", from the iliolumbar ligament and the
 * adjacent iliac crest to the lower border of the last rib and the transverse processes of the upper four
 * lumbar vertebrae. It lies in front of the erector spinae, deep in the loin: deep (V3-SPEC §8.1), drawn as a
 * dashed outline with a faint fill over the region where it lies, beside and under the lumbar erector
 * spinae. Its line from the iliac crest to the twelfth rib lies beside the spine, so bending to its own
 * side shortens it.
 */
const QL_U = [0, 0.5, 1]
const QL_ROWS: readonly YA[][] = [
  rowAtX(1.08, [0.045, 0.07, 0.095], 'back'), // the iliolumbar ligament and the iliac crest
  rowAtX(1.125, [0.043, 0.064, 0.086], 'back'),
  rowAtX(1.165, [0.041, 0.058, 0.076], 'back'), // the twelfth rib
]

export const QUADRATUS_LUMBORUM: MuscleDef = {
  id: 'quadratus-lumborum',
  layer: 'deep',
  skin: ['torso'],
  ...rowSheet(QL_U, QL_ROWS, 'pelvis', 'thorax'),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.08, distal: 0.06 },
  belly: { thickness: 0, peakV: 0.5 },
  regions: [
    {
      id: 'quadratus-lumborum',
      u: [0, 1],
      line: line(at('pelvis', pelvisOf([0.07, 1.07, -0.055])), at('thorax', thoraxOf([0.06, 1.172, -0.055]))),
    },
  ],
  appMuscle: ['lower-back'],
  crosses: ['spine'],
  fibreLines: 8,
  bulge: 0,
  fibreChecks: [{ u: 0.5, v: 0.5, angleDeg: 96, ref: 'gray1918: the quadratus lumborum runs up from the iliac crest to the last rib, a little medially' }],
  refs: ['gray1918', "Gray's Anatomy (1918), quadratus lumborum: origin on the iliolumbar ligament and the iliac crest, insertion on the last rib and the lumbar transverse processes"],
}

/** The trunk muscles, in the order `MUSCLE_DEFS` appends them. */
export const TRUNK_DEFS: readonly MuscleDef[] = [RECTUS_ABDOMINIS, EXTERNAL_OBLIQUE, INTERNAL_OBLIQUE, ERECTOR_SPINAE, QUADRATUS_LUMBORUM]
