/**
 * The muscles of the hip, the thigh and the calf (P5b, V3-SPEC §8.1, [ana §4.1]).
 *
 * On the skin of the TRUNK (the hips belong to the torso mesh): the gluteus maximus, medius and minimus
 * and the iliopsoas, written as `girdle.ts` writes the back (world heights at the bind pose, angles round
 * the body: 0 front, 90 the figure's left side, 180 the spine). The leg's own mesh sinks into the torso
 * at the hip (`outline.test.ts`), so these sheets stop where the leg's skin comes out over them: the
 * gluteals at the back and the side of the hip, the iliopsoas at the groin. Their lines of action run on
 * to the femur.
 *
 * On the skin of the LEG (one lathe from the hip to the ankle, `surface.ts` `limbPoint`: y down the bone
 * from the hip joint, angle round the limb, 0 front, +90 lateral, 180 back, −90 medial): the tensor
 * fasciae latae, the sartorius, the adductors (longus with the brevis and the pectineus folded in, X8;
 * gracilis; magnus), the hamstrings, the short head of the biceps femoris, the gastrocnemius, the soleus
 * and the tibialis anterior. Each is written as rows across the muscle (the (y, angle) of every fibre at
 * one level, origin row first); the sheets that cross the knee are written in the shank's frame, the rest
 * in the thigh's. Where the hip's skin belongs to the torso mesh (the groin, the gluteal fold) a leg
 * sheet starts where the leg's skin comes out; where several muscles converge on the knee (the pes
 * anserinus, the popliteal fossa) the drawn sheets stop above it, so the skin there never holds more
 * than four, and the lines of action run on to the tibia and the fibula.
 *
 * Wrap obstacles (obstacle-set method, Garner & Pandy 2000 [recalled]): a cylinder about the hip's
 * flexion axis for the gluteus maximus (its lines wrap round the back of the hip in deep flexion: the
 * bottom of the squat), and one about the knee's for the muscles that cross the back of the knee (the
 * hamstrings, the short head and the gastrocnemius keep their moment arm in a deep leg curl).
 *
 * Every muscle is written for the figure's LEFT side and mirrored for the right by the renderer.
 * Pure data: no three.js, no rendering.
 */
import { SHANK, THIGH } from '@/demo3d/rig/proportions'
import type { MuscleDef, Vec3, Via, WrapSurface } from './muscles'
import { type TorsoFibre, angleAtX, at, line, lumbarOf, torsoSheet, wrapVia } from './girdle'
import { limbPoint, r4, thighToShank } from './surface'

const P = (p: readonly number[]): Vec3 => r4([p[0], p[1], p[2]])

/* ───────────────────────── writing points ───────────────────────── */

/** (y down the leg from the hip joint, angle round it) of a point on the leg's skin. */
type LY = readonly [y: number, angle: number]

/** A point on the leg's skin (thigh frame), `out` metres outside it. */
const thigh = (y: number, a: number, out = 0): Vec3 => P(limbPoint('leg', y, a, out))
/** A point on the leg's skin `y` metres below the knee joint, in the shank's frame. */
const shank = (y: number, a: number, out = 0): Vec3 => P(thighToShank(limbPoint('leg', THIGH + y, a, out)))
/** The calcaneal tuberosity, where the tendo calcaneus inserts (foot frame: origin at the ankle, y up, z toward the toes). */
const CALCANEUS: Vec3 = [0, -0.034, -0.052]

/** The same angles at one level. */
const ring = (y: number, angles: readonly number[]): LY[] => angles.map((a) => [y, a])

/**
 * The drawn sheet of a leg muscle from rows across it (origin row first, insertion row last, shape vias
 * between), every point on the leg's skin, written in the thigh's or the shank's frame.
 */
function legSheet(seg: 'Thigh' | 'Shank', u: readonly number[], rows: readonly (readonly LY[])[]): Pick<MuscleDef, 'origin' | 'via' | 'insertion'> {
  const pts = (row: readonly LY[]): Vec3[] => row.map(([y, a]) => (seg === 'Thigh' ? thigh(y, a) : P(thighToShank(limbPoint('leg', y, a)))))
  const last = rows.length - 1
  return {
    origin: { seg, pts: pts(rows[0]), u },
    via: rows.slice(1, last).map((row): Via => ({ seg, pts: pts(row), u, wrap: false })),
    insertion: { seg, pts: pts(rows[last]), u },
  }
}

/* ───────────────────────── landmarks ─────────────────────────
 *
 * Pelvis frame: origin between the hip joints, thorax axes at the bind pose (x to the figure's left, y up,
 * z forward). Placed on the mannequin from the surface it is lofted from: the anterior superior iliac
 * spine about 7 cm above the hip joint and 2.5 cm lateral to it, the ischial tuberosity about 7 cm below
 * and 5 cm behind, the pubic tubercle 2.5 cm from the midline in front of the hip joints.
 */
const ASIS: Vec3 = [0.115, 0.072, 0.058]
const PUBIC_TUBERCLE: Vec3 = [0.025, -0.012, 0.06]
const INFERIOR_PUBIC_RAMUS: Vec3 = [0.016, -0.045, 0.045]
const ISCHIAL_TUBEROSITY: Vec3 = [0.055, -0.072, -0.05]
/** The front of the hip joint, where the iliopsoas turns over the pelvic brim onto the femur. */
const PELVIC_BRIM: Vec3 = [0.07, 0.015, 0.045]

/** The lesser trochanter (thigh frame: x medial, z anterior), the iliopsoas' insertion. */
const LESSER_TROCHANTER: Vec3 = [0.02, 0.055, -0.012]
/** The lateral face of the greater trochanter, the gluteus medius' insertion. */
const GREATER_TROCHANTER = thigh(0.012, 95, -0.028)
/** The gluteal tuberosity on the back of the femur, the deep lower fibres of the gluteus maximus. */
const GLUTEAL_TUBEROSITY: Vec3 = [-0.01, 0.09, -0.018]
/** The iliotibial tract on the side of the thigh below the trochanter, where the upper gluteus maximus ends. */
const IT_TRACT = thigh(0.13, 105, -0.004)
/** The pes anserinus on the upper medial tibia (sartorius, gracilis, semitendinosus), shank frame. */
const PES_ANSERINUS = shank(0.068, -56, -0.004)
/** The head of the fibula, shank frame. */
const FIBULAR_HEAD = shank(0.03, 115, -0.008)

/** The hip's flexion axis, for the gluteus maximus: a cylinder about it (pelvis frame), as big as the back of the hip joint. */
const HIP_WRAP: WrapSurface = {
  seg: 'pelvis',
  kind: 'cylinder',
  centre: [0.09, 0, 0],
  radius: 0.055,
  axis: [1, 0, 0],
  ref: 'garner2000: obstacle-set wrapping round the back of the hip [recalled]',
}
/** The knee's flexion axis, for the muscles behind it: a cylinder about it (thigh frame), the posterior condyles. */
const KNEE_WRAP: WrapSurface = {
  seg: 'Thigh',
  kind: 'cylinder',
  centre: [0, THIGH, 0],
  radius: 0.024,
  axis: [1, 0, 0],
  ref: 'garner2000: obstacle-set wrapping round the posterior femoral condyles [recalled]',
}

/* ───────────────────────── Gluteus maximus ─────────────────────────
 *
 * Gray 1918 (glutæus maximus): from the posterior gluteal line of the ilium and the crest above it, the
 * back of the lower sacrum and the side of the coccyx, the aponeurosis of the sacrospinalis and the
 * sacrotuberous ligament; "the fibers are directed obliquely downward and lateralward"; the upper and
 * larger part ends in the iliotibial band of the fascia lata, the deep fibres of the lower part in the
 * gluteal tuberosity of the femur.
 *
 * u runs along the origin from the posterior iliac crest (0) down the side of the sacrum to the coccyx (1):
 * the atlas bands upper 0 … 0.5 (to the iliotibial tract) and lower 0.5 … 1 (to the tuberosity). The
 * lowest fibres (u 0.9 … 1) start on the coccyx and the sacrotuberous ligament and run along the gluteal
 * fold. The drawn sheet ends at the back of the hip where the leg's skin comes out over the torso's, and
 * goes on there on the leg's own skin (`patch`, below) where deep hip flexion uncovers it; each band's
 * line runs on: the upper from the posterior ilium to the iliotibial tract below the trochanter, the lower from the
 * sacrum and coccyx to the gluteal tuberosity, both wrapping round the back of the hip (`HIP_WRAP`) as the
 * hip flexes. Hip extension shortens both bands; the squat, the hip thrust and the deadlift lengthen and
 * shorten them through a large arc.
 */
const GMAX_FIBRES: readonly TorsoFibre[] = [
  { u: 0, o: [1.052, angleAtX(1.052, 0.078)], i: [0.978, 104] },
  { u: 0.25, o: [1.028, angleAtX(1.028, 0.058)], i: [0.952, 107] },
  { u: 0.5, o: [0.99, angleAtX(0.99, 0.039)], i: [0.92, 110] },
  { u: 0.75, o: [0.94, angleAtX(0.94, 0.026)], i: [0.866, 118] },
  { u: 0.9, o: [0.888, angleAtX(0.888, 0.012)], i: [0.843, 128] },
  { u: 1, o: [0.865, angleAtX(0.865, 0.03)], i: [0.846, 140] },
]

/**
 * The lower fibres on the top of the leg's skin (thigh frame: [y, angle], 0 front, 90 lateral, 180 back,
 * 270 medial). At the bind pose this skin lies under the torso's buttock, all but the fold under it; as the
 * hip flexes past about 90° with the knee straight (the Romanian deadlift's bottom, the 45° back
 * extension) it comes out at the back of the hip, below the buttock the torso's skin draws, where the
 * lower fibres run on over the ischial tuberosity toward the gluteal tuberosity and the iliotibial
 * tract. The rows run from the medial side behind the hip (origin) down and lateralward to the back
 * and side of the thigh (insertion), the fibres' own course; the patch is the muscle's u 0.3 … 1 (most
 * of it the lower band) and v 0.35 … 1.
 */
const GMAX_PATCH_ROWS: readonly LY[][] = [
  [[-0.06, 185], [-0.01, 225], [0.06, 250]],
  [[-0.01, 140], [0.035, 178], [0.09, 205]],
  [[0.04, 100], [0.08, 130], [0.12, 165]],
]

export const GLUTEUS_MAXIMUS: MuscleDef = {
  id: 'gluteus-maximus',
  layer: 'superficial',
  skin: ['torso'],
  patch: {
    skin: 'leg',
    ...legSheet('Thigh', [0, 0.5, 1], GMAX_PATCH_ROWS),
    u: [0.3, 1],
    v: [0.35, 1],
    ref: "gray1918: the lower fibres pass over the ischial tuberosity to the gluteal tuberosity; drawn where the leg's skin comes out at the back of the flexed hip",
  },
  ...torsoSheet(GMAX_FIBRES, 'pelvis', 'pelvis', undefined, 'pelvis'),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.04, distal: 0.08 },
  belly: { thickness: 0.012, peakV: 0.45, peakU: 0.55 },
  regions: [
    {
      id: 'gluteus-maximus.upper',
      u: [0, 0.5],
      belly: { thickness: 0.011, peakV: 0.45 },
      line: line(at('pelvis', [0.065, 0.075, -0.08]), at('Thigh', IT_TRACT)),
    },
    {
      id: 'gluteus-maximus.lower',
      u: [0.5, 1],
      belly: { thickness: 0.014, peakV: 0.45 },
      line: line(at('pelvis', [0.02, -0.025, -0.095]), at('Thigh', GLUTEAL_TUBEROSITY)),
    },
  ],
  appMuscle: ['glutes'],
  crosses: ['hip'],
  fibreLines: 24,
  bulge: 0,
  wrapSurfaces: [HIP_WRAP],
  fibreChecks: [
    // seen from behind, toward the figure's side: downward and lateralward
    { u: 0.15, v: 0.5, angleDeg: -38, ref: 'gray1918: the fibres of the gluteus maximus are directed obliquely downward and lateralward' },
    { u: 0.5, v: 0.5, angleDeg: -30, ref: 'gray1918: the fibres of the gluteus maximus are directed obliquely downward and lateralward' },
    { u: 0.85, v: 0.5, angleDeg: -28, ref: 'gray1918: the fibres of the gluteus maximus are directed obliquely downward and lateralward' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), glutæus maximus: origin on the ilium, sacrum, coccyx and sacrotuberous ligament, insertion on the iliotibial band and the gluteal tuberosity, fibre course",
    'garner2000: the back of the hip as a wrapping cylinder [recalled]',
  ],
}

/* ───────────────────────── Gluteus medius ─────────────────────────
 *
 * Gray 1918 (glutæus medius): from the outer surface of the ilium between the iliac crest and the posterior
 * gluteal line above and the anterior gluteal line below; "the fibers converge to a strong flattened
 * tendon" on the lateral surface of the greater trochanter. A fan: the anterior fibres run down and back,
 * the posterior ones down and forward.
 *
 * u runs along the origin under the iliac crest from the front (0) to the back (1). The gluteus maximus
 * covers its posterior part (decided per pixel). The drawn fan ends just above the trochanter, where the
 * leg's skin comes out; its line runs from the middle of the gluteal surface of the ilium to the lateral
 * face of the trochanter, so abduction shortens it.
 */
const GMED_FIBRES: readonly TorsoFibre[] = [
  { u: 0, o: [1.045, 74], i: [0.978, 88] },
  { u: 0.25, o: [1.058, 84], i: [0.978, 92] },
  { u: 0.5, o: [1.068, 98], i: [0.978, 96] },
  { u: 0.75, o: [1.068, 116], i: [0.978, 99] },
  { u: 1, o: [1.058, 132], i: [0.978, 102] },
]

export const GLUTEUS_MEDIUS: MuscleDef = {
  id: 'gluteus-medius',
  layer: 'superficial',
  skin: ['torso'],
  ...torsoSheet(GMED_FIBRES, 'pelvis', 'pelvis', [0.33, 0.66], 'pelvis'),
  architecture: { type: 'fan' },
  tendon: { proximal: 0.04, distal: 0.1 },
  belly: { thickness: 0.006, peakV: 0.45, peakU: 0.45 },
  regions: [{ id: 'gluteus-medius', u: [0, 1], line: line(at('pelvis', [0.135, 0.09, -0.01]), at('Thigh', GREATER_TROCHANTER)) }],
  appMuscle: ['abductors'],
  crosses: ['hip'],
  fibreLines: 16,
  bulge: 0,
  covered: [{ by: 'gluteus-maximus', ref: 'gray1918: the posterior third of the gluteus medius is covered by the gluteus maximus' }],
  fibreChecks: [
    // seen from the side, toward the front: the anterior fibres down and back, the posterior ones down and forward
    { u: 0.1, v: 0.5, angleDeg: -118, plane: 'sagittal', ref: 'gray1918: the fibres of the gluteus medius converge on the greater trochanter (the anterior ones run down and back)' },
    { u: 0.9, v: 0.5, angleDeg: -62, plane: 'sagittal', ref: 'gray1918: the fibres of the gluteus medius converge on the greater trochanter (the posterior ones run down and forward)' },
  ],
  refs: ['gray1918', "Gray's Anatomy (1918), glutæus medius: origin on the outer surface of the ilium, insertion on the lateral surface of the greater trochanter, a converging fan"],
}

/* ───────────────────────── Gluteus minimus (deep) ─────────────────────────
 *
 * Gray 1918 (glutæus minimus): fan-shaped, under the gluteus medius, from the outer surface of the ilium
 * between the anterior and the inferior gluteal lines to the front of the greater trochanter. Deep
 * (V3-SPEC §8.1, X8): drawn as a dashed outline with a faint fill under the front of the gluteus medius.
 * Its line from the front of the gluteal surface to the front of the trochanter: abduction shortens it.
 */
const GMIN_FIBRES: readonly TorsoFibre[] = [
  { u: 0, o: [1.012, 75], i: [0.978, 80] },
  { u: 0.5, o: [1.028, 87], i: [0.978, 84] },
  { u: 1, o: [1.034, 99], i: [0.978, 88] },
]

export const GLUTEUS_MINIMUS: MuscleDef = {
  id: 'gluteus-minimus',
  layer: 'deep',
  skin: ['torso'],
  ...torsoSheet(GMIN_FIBRES, 'pelvis', 'pelvis', [0.5], 'pelvis'),
  architecture: { type: 'fan' },
  tendon: { proximal: 0.04, distal: 0.1 },
  belly: { thickness: 0, peakV: 0.5 },
  regions: [{ id: 'gluteus-minimus', u: [0, 1], line: line(at('pelvis', [0.13, 0.06, 0.02]), at('Thigh', thigh(0, 70, -0.034))) }],
  appMuscle: ['abductors'],
  crosses: ['hip'],
  fibreLines: 10,
  bulge: 0,
  fibreChecks: [{ u: 0.5, v: 0.5, angleDeg: -96, plane: 'sagittal', ref: 'gray1918: the gluteus minimus converges down onto the front of the greater trochanter' }],
  refs: ['gray1918', "Gray's Anatomy (1918), glutæus minimus: origin between the anterior and inferior gluteal lines, insertion on the front of the greater trochanter"],
}

/* ───────────────────────── Iliopsoas (deep) ─────────────────────────
 *
 * Gray 1918 (psoas major, iliacus): the psoas from the sides of the bodies and the transverse processes of
 * the lumbar vertebrae, the iliacus from the iliac fossa; they pass together under the inguinal ligament,
 * in front of the hip joint, to the lesser trochanter. Deep in the abdomen and the pelvis (V3-SPEC §8.1):
 * drawn as a dashed outline with a faint fill where it lies under the lower abdomen and the groin, u from
 * the psoas (0) to the iliacus (1), ending at the fold of the groin where the leg's skin comes out. Its line
 * runs from the third lumbar vertebra over the pelvic brim in front of the hip (a wrap point on the
 * pelvis) to the lesser trochanter: hip flexion shortens it, so the leg raise and the hanging knee raise
 * show it working.
 */
const ILIOPSOAS_FIBRES: readonly TorsoFibre[] = [
  { u: 0, o: [1.075, angleAtX(1.075, 0.035, 'front')], i: [0.945, 25] },
  { u: 0.5, o: [1.062, angleAtX(1.062, 0.06, 'front')], i: [0.945, 30] },
  { u: 1, o: [1.045, angleAtX(1.045, 0.085, 'front')], i: [0.945, 35] },
]

export const ILIOPSOAS: MuscleDef = {
  id: 'iliopsoas',
  layer: 'deep',
  skin: ['torso'],
  ...torsoSheet(ILIOPSOAS_FIBRES, 'pelvis', 'pelvis', [0.33, 0.66], 'pelvis'),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.04, distal: 0.12 },
  belly: { thickness: 0, peakV: 0.5 },
  regions: [
    {
      id: 'iliopsoas',
      u: [0, 1],
      line: line(at('lumbar', lumbarOf([0.035, 1.1, -0.03])), at('Thigh', LESSER_TROCHANTER), [wrapVia('pelvis', PELVIC_BRIM)]),
    },
  ],
  appMuscle: ['hip-flexors'],
  crosses: ['hip', 'spine'],
  fibreLines: 10,
  bulge: 0,
  // the psoas leans out from the lumbar spine and the iliacus in from the iliac fossa: together nearly
  // straight down over the brim of the pelvis, a little outward
  fibreChecks: [{ u: 0.5, v: 0.5, angleDeg: -85, ref: 'gray1918: the psoas passes downward and lateralward along the brim of the pelvis; the iliacus converges on its tendon' }],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), psoas major and iliacus: origins on the lumbar vertebrae and the iliac fossa, the common course under the inguinal ligament, insertion on the lesser trochanter",
  ],
}

/* ───────────────────────── Tensor fasciae latae ─────────────────────────
 *
 * Gray 1918 (tensor fasciæ latæ): from the anterior part of the outer lip of the iliac crest and the anterior
 * superior iliac spine, between the gluteus medius and the sartorius; it runs down and slightly back into
 * the iliotibial band about a third of the way down the thigh, the band continuing to the lateral condyle
 * of the tibia. It lies over the upper vastus lateralis (the quadriceps is drawn under it, per pixel).
 * Drawn on the front-lateral top of the leg's skin; its line runs from the anterior superior spine through
 * the band to the tibia (Gerdy's tubercle): hip flexion and abduction shorten it.
 */
const TFL_ROWS: readonly LY[][] = [
  [[-0.012, 40], [-0.016, 57], [-0.012, 74]],
  [[0.06, 50], [0.058, 65], [0.06, 80]],
  [[0.15, 62], [0.152, 73], [0.155, 85]],
]

export const TENSOR_FASCIAE_LATAE: MuscleDef = {
  id: 'tensor-fasciae-latae',
  layer: 'superficial',
  skin: ['leg'],
  ...legSheet('Thigh', [0, 0.5, 1], TFL_ROWS),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.05, distal: 0.12 },
  belly: { thickness: 0.005, peakV: 0.45 },
  regions: [{ id: 'tensor-fasciae-latae', u: [0, 1], line: line(at('pelvis', ASIS), at('Shank', shank(0.025, 55, -0.004))) }],
  appMuscle: ['abductors'],
  crosses: ['hip', 'knee'],
  fibreLines: 8,
  bulge: 0,
  fibreChecks: [
    { u: 0.5, v: 0.5, angleDeg: -104, plane: 'sagittal', ref: 'gray1918: the tensor fasciae latae runs downward and slightly backward into the iliotibial band' },
  ],
  refs: ['gray1918', "Gray's Anatomy (1918), tensor fasciæ latæ: origin on the iliac crest and the anterior superior spine, insertion into the iliotibial band"],
}

/* ───────────────────────── Sartorius ─────────────────────────
 *
 * Gray 1918 (sartorius): "the longest muscle in the body", a narrow strap from the anterior superior iliac
 * spine, "obliquely across the upper and anterior part of the thigh, from the lateral to the medial side",
 * then vertically down the medial side behind the medial condyle, to the upper medial surface of the tibia
 * (the pes anserinus). It forms the lateral border of the femoral triangle and lies over the quadriceps,
 * the adductor longus and the gracilis (they are drawn under it, per pixel).
 *
 * u runs across the strap from its lateral edge (0) to its medial edge (1); the drawn strap ends above the
 * knee, behind the medial condyle, where the gracilis and the semitendinosus converge with it; its line
 * runs on round the back of the medial condyle (a wrap point on the femur) to the pes anserinus. Hip
 * flexion and knee flexion shorten it.
 */
const SARTORIUS_ROWS: readonly LY[][] = [
  ring(-0.004, [32, 8]),
  ring(0.07, [14, -10]),
  ring(0.14, [-8, -34]),
  ring(0.21, [-34, -62]),
  ring(0.28, [-62, -92]),
  ring(0.35, [-92, -124]),
]

export const SARTORIUS: MuscleDef = {
  id: 'sartorius',
  layer: 'superficial',
  skin: ['leg'],
  ...legSheet('Thigh', [0, 1], SARTORIUS_ROWS),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.04, distal: 0.05 },
  belly: { thickness: 0.004, peakV: 0.4 },
  regions: [
    {
      id: 'sartorius',
      u: [0, 1],
      line: line(at('pelvis', [0.115, 0.07, 0.06]), at('Shank', PES_ANSERINUS), [wrapVia('Thigh', thigh(0.39, -125, -0.008))]),
    },
  ],
  appMuscle: ['hip-flexors'],
  crosses: ['hip', 'knee'],
  fibreLines: 6,
  bulge: 0,
  wrapSurfaces: [KNEE_WRAP],
  fibreChecks: [
    // seen from the front: obliquely across the thigh from the lateral to the medial side
    { u: 0.5, v: 0.3, angleDeg: -118, ref: 'gray1918: the sartorius passes obliquely across the front of the thigh from the lateral to the medial side' },
  ],
  refs: ['gray1918', "Gray's Anatomy (1918), sartorius: origin on the anterior superior iliac spine, its oblique course across the thigh, insertion on the medial tibia"],
}

/* ───────────────────────── Adductor longus (with the brevis and the pectineus) ─────────────────────────
 *
 * Gray 1918 (adductor longus): from the front of the pubis in the angle between the crest and the symphysis,
 * "the most superficial of the three adductors", spreading as it runs downward, backward and lateralward to
 * the middle third of the linea aspera; it forms the medial border of the femoral triangle. The atlas folds
 * the adductor brevis and the pectineus into it (X8): the pectineus lies beside it in the floor of the
 * triangle, the brevis under it, all from the pubis to the back of the femur.
 *
 * Drawn on the upper medial front of the thigh, from where the leg's skin comes out of the groin to the
 * apex of the femoral triangle, where it passes under the sartorius; u from the pectineal edge (0) to the
 * medial border (1). Its line from the pubic tubercle to the middle of the linea aspera: adduction shortens
 * it, hip flexion from a stretched position too.
 */
const ADDUCTOR_LONGUS_ROWS: readonly LY[][] = [
  [[0.112, -36], [0.115, -62], [0.12, -88]],
  [[0.16, -46], [0.16, -68], [0.16, -91]],
  [[0.205, -60], [0.205, -76], [0.205, -93]],
]

export const ADDUCTOR_LONGUS: MuscleDef = {
  id: 'adductor-longus',
  layer: 'superficial',
  skin: ['leg'],
  ...legSheet('Thigh', [0, 0.5, 1], ADDUCTOR_LONGUS_ROWS),
  architecture: { type: 'fan' },
  tendon: { proximal: 0.08, distal: 0.04 },
  belly: { thickness: 0.004, peakV: 0.55 },
  regions: [{ id: 'adductor-longus', u: [0, 1], line: line(at('pelvis', PUBIC_TUBERCLE), at('Thigh', P([0.008, 0.2, -0.018]))) }],
  appMuscle: ['adductors'],
  crosses: ['hip'],
  fibreLines: 8,
  bulge: 0,
  covered: [{ by: 'sartorius', ref: 'gray1918: the sartorius crosses over the adductor longus at the apex of the femoral triangle' }],
  fibreChecks: [
    // seen from the side, toward the front: down and back (from the pubis in front to the back of the femur)
    { u: 0.5, v: 0.5, angleDeg: -110, plane: 'sagittal', ref: 'gray1918: the adductor longus runs downward, backward and lateralward to the linea aspera' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), adductor longus, brevis and pectineus: origins on the pubis, insertions on the linea aspera and the pectineal line, the femoral triangle",
  ],
}

/* ───────────────────────── Gracilis ─────────────────────────
 *
 * Gray 1918 (gracilis): "the most superficial muscle on the medial side of the thigh", thin and flat, from
 * the lower half of the symphysis and the inferior ramus of the pubis vertically down, behind the medial
 * condyle, to the medial tibia below the sartorius (the pes anserinus). Drawn as a strap down the medial
 * side, from where the leg's skin comes out of the groin to above the knee, where the sartorius overlaps
 * it; its line runs on round the medial condyle to the pes anserinus: adduction and knee flexion shorten it.
 */
const GRACILIS_ROWS: readonly LY[][] = [
  ring(0.122, [-92, -112]),
  ring(0.2, [-96, -117]),
  ring(0.27, [-101, -122]),
  ring(0.33, [-110, -130]),
]

export const GRACILIS: MuscleDef = {
  id: 'gracilis',
  layer: 'superficial',
  skin: ['leg'],
  ...legSheet('Thigh', [0, 1], GRACILIS_ROWS),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.06, distal: 0.1 },
  belly: { thickness: 0.003, peakV: 0.4 },
  regions: [
    {
      id: 'gracilis',
      u: [0, 1],
      line: line(at('pelvis', INFERIOR_PUBIC_RAMUS), at('Shank', PES_ANSERINUS), [wrapVia('Thigh', thigh(0.405, -112, -0.01))]),
    },
  ],
  appMuscle: ['adductors'],
  crosses: ['hip', 'knee'],
  fibreLines: 5,
  bulge: 0,
  wrapSurfaces: [KNEE_WRAP],
  covered: [{ by: 'sartorius', ref: 'gray1918: above the knee the sartorius lies in front of and over the gracilis' }],
  // straight down the medial thigh: in the figure's frame a little outward, as the thigh tapers to the knee
  fibreChecks: [{ u: 0.5, v: 0.5, angleDeg: -86, ref: 'gray1918: the gracilis descends vertically down the medial side of the thigh' }],
  refs: ['gray1918', "Gray's Anatomy (1918), gracilis: origin on the symphysis and the inferior pubic ramus, insertion on the medial tibia"],
}

/* ───────────────────────── Adductor magnus ─────────────────────────
 *
 * Gray 1918 (adductor magnus): "a large triangular muscle" from the inferior ramus of the pubis, the ramus of
 * the ischium and the ischial tuberosity; the upper fibres run horizontally to the linea aspera, the lowest
 * (the "hamstring part") vertically down to the adductor tubercle of the medial condyle. On the skin it shows
 * on the back of the medial thigh between the gracilis and the semimembranosus. Drawn there, u from the
 * gracilis (0) to the hamstrings (1); its line from the ischial ramus and tuberosity to the adductor
 * tubercle: adduction and hip extension shorten it.
 */
const ADDUCTOR_MAGNUS_ROWS: readonly LY[][] = [
  [[0.122, -113], [0.12, -130], [0.12, -147]],
  [[0.2, -118], [0.2, -131], [0.2, -144]],
  [[0.27, -123], [0.27, -133], [0.27, -143]],
  [[0.34, -131], [0.34, -137], [0.34, -143]],
]

export const ADDUCTOR_MAGNUS: MuscleDef = {
  id: 'adductor-magnus',
  layer: 'superficial',
  skin: ['leg'],
  ...legSheet('Thigh', [0, 0.5, 1], ADDUCTOR_MAGNUS_ROWS),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.06, distal: 0.12 },
  belly: { thickness: 0.005, peakV: 0.45 },
  regions: [{ id: 'adductor-magnus', u: [0, 1], line: line(at('pelvis', [0.045, -0.07, -0.03]), at('Thigh', thigh(0.4, -95, -0.014))) }],
  appMuscle: ['adductors'],
  crosses: ['hip'],
  fibreLines: 8,
  bulge: 0,
  fibreChecks: [{ u: 0.5, v: 0.5, angleDeg: -88, ref: 'gray1918: the lowest fibres of the adductor magnus descend almost vertically to the adductor tubercle' }],
  refs: ['gray1918', "Gray's Anatomy (1918), adductor magnus: origin on the pubic and ischial rami and the ischial tuberosity, insertion on the linea aspera and the adductor tubercle"],
}

/* ───────────────────────── Hamstrings ─────────────────────────
 *
 * Gray 1918: the long head of the biceps femoris and the semitendinosus from a common tendon on the ischial
 * tuberosity, the semimembranosus beside them; the biceps runs down the back of the thigh to the head of
 * the fibula (the lateral border of the popliteal fossa), the semitendinosus, superficial and posteromedial,
 * ends in a long tendon to the pes anserinus, the semimembranosus (bulging on both sides of it below) in
 * the posteromedial tibial condyle; they diverge above the knee round the popliteal fossa.
 *
 * One sheet draws the three side by side, u from the lateral border of the biceps (0) to the medial border
 * of the semimembranosus (1): the atlas bands BFlh 0 … 0.375, ST 0.375 … 0.625, SM 0.625 … 1. It starts at
 * the gluteal fold, where the leg's skin comes out from under the buttock, and its lower edge is a V
 * round the top of the popliteal fossa, where they part. Each band's line runs from the tuberosity to its
 * own insertion below the knee, round the back of the condyles (`KNEE_WRAP`): knee flexion and hip
 * extension shorten them, so the seated leg curl (hip flexed) works them longer than the lying one, and the
 * Romanian deadlift stretches them. Drawn angles (Ward 2009 [recalled]): BFlh 11.6°, ST 12.9°, SM 15.1°.
 */
const HAMSTRING_ROWS: readonly LY[][] = [
  [[0.115, 140], [0.11, 158], [0.105, 176], [0.11, 194], [0.12, 212]],
  [[0.2, 124], [0.195, 146], [0.19, 170], [0.195, 194], [0.2, 218]],
  [[0.27, 121], [0.26, 145], [0.255, 170], [0.26, 195], [0.27, 219]],
  [[0.36, 120], [0.325, 146], [0.305, 172], [0.325, 196], [0.36, 220]],
]
const hamstringLine = (insertion: Vec3, via?: readonly Via[]) => line(at('pelvis', ISCHIAL_TUBEROSITY), at('Shank', insertion), via)

export const HAMSTRINGS: MuscleDef = {
  id: 'hamstrings',
  layer: 'superficial',
  skin: ['leg'],
  ...legSheet('Thigh', [0, 0.25, 0.5, 0.75, 1], HAMSTRING_ROWS),
  architecture: { type: 'unipennate', pennationDeg: 0 },
  tendon: { proximal: 0.08, distal: 0.1 },
  belly: { thickness: 0.008, peakV: 0.5, peakU: 0.5 },
  regions: [
    {
      id: 'biceps-femoris.long',
      u: [0, 0.375],
      architecture: { type: 'unipennate', pennationDeg: 11.6 },
      belly: { thickness: 0.008, peakV: 0.5 },
      line: hamstringLine(FIBULAR_HEAD),
    },
    {
      id: 'semitendinosus',
      u: [0.375, 0.625],
      architecture: { type: 'parallel' },
      belly: { thickness: 0.007, peakV: 0.4 },
      line: hamstringLine(PES_ANSERINUS, [wrapVia('Thigh', thigh(0.41, -135, -0.008))]),
    },
    {
      id: 'semimembranosus',
      u: [0.625, 1],
      architecture: { type: 'unipennate', pennationDeg: -15.1 },
      belly: { thickness: 0.009, peakV: 0.62 },
      line: hamstringLine(shank(0.022, -140, -0.014)),
    },
  ],
  appMuscle: ['hamstrings'],
  crosses: ['hip', 'knee'],
  fibreLines: 26,
  bulge: 0,
  wrapSurfaces: [KNEE_WRAP],
  fibreChecks: [
    // seen from behind (the frontal plane, toward the figure's side): the biceps leans out from the
    // ischial tuberosity toward the fibula, its fibres drifting outward from the proximal tendon; the
    // semitendinosus runs straight down; the semimembranosus fibres drift inward to its medial tendon.
    // The thigh tapers to the knee, so its lateral contour leans in and its medial contour out.
    { u: 0.15, v: 0.5, angleDeg: -81, ref: 'gray1918: the biceps femoris runs down and lateralward to the head of the fibula; ward2009: 11.6 degrees' },
    { u: 0.5, v: 0.5, angleDeg: -91, ref: 'gray1918: the semitendinosus descends down the back of the thigh (fusiform, a tendinous intersection)' },
    { u: 0.85, v: 0.5, angleDeg: -95, ref: 'gray1918: the semimembranosus descends to the medial condyle of the tibia; ward2009: 15.1 degrees' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), biceps femoris, semitendinosus and semimembranosus: the common origin on the ischial tuberosity, insertions on the fibula and the tibia, the popliteal fossa",
    'ward2009: pennation angles of the hamstrings [recalled]',
  ],
}

/* ───────────────────────── Biceps femoris, short head (deep) ─────────────────────────
 *
 * Gray 1918: from the lateral lip of the linea aspera (its lower half) and the lateral intermuscular septum,
 * joining the long head's tendon to the head of the fibula. Under the long head: deep (V3-SPEC §8.1), a
 * dashed outline with a faint fill on the back-lateral lower thigh. It crosses the knee only, so the leg
 * curls shorten it whatever the hip does.
 */
const BF_SHORT_ROWS: readonly LY[][] = [
  ring(0.22, [106, 124, 142]),
  ring(0.3, [108, 126, 144]),
  [[0.385, 112], [0.38, 126], [0.375, 140]],
]

export const BICEPS_FEMORIS_SHORT: MuscleDef = {
  id: 'biceps-femoris-short',
  layer: 'deep',
  skin: ['leg'],
  ...legSheet('Thigh', [0, 0.5, 1], BF_SHORT_ROWS),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.04, distal: 0.12 },
  belly: { thickness: 0, peakV: 0.5 },
  regions: [{ id: 'biceps-femoris.short', u: [0, 1], line: line(at('Thigh', thigh(0.26, 160, -0.06)), at('Shank', FIBULAR_HEAD)) }],
  appMuscle: ['hamstrings'],
  crosses: ['knee'],
  fibreLines: 8,
  bulge: 0,
  wrapSurfaces: [KNEE_WRAP],
  fibreChecks: [{ u: 0.5, v: 0.5, angleDeg: -88, ref: 'gray1918: the short head descends to join the tendon of the long head; ward2009: 12.3 degrees' }],
  refs: ['gray1918', "Gray's Anatomy (1918), biceps femoris short head: origin on the linea aspera, insertion with the long head on the fibula", 'ward2009 [recalled]'],
}

/* ───────────────────────── Gastrocnemius ─────────────────────────
 *
 * Gray 1918 (gastrocnemius): "the most superficial muscle of the back of the leg", by two heads from the
 * medial and the lateral condyles of the femur; the medial head is the larger and reaches lower; they end
 * about the middle of the leg in a broad aponeurosis that narrows into the tendo calcaneus, inserted on the
 * back of the calcaneus.
 *
 * Drawn from the condyles to the tendon above the ankle (the leg's skin ends there; the heel is the foot's),
 * u from the lateral border (0) to the medial border (1): the atlas bands lateral 0 … 0.5 and medial
 * 0.5 … 1, the medial wider and lower. Each head's line runs from its condyle round the back of the knee
 * (`KNEE_WRAP`) to the calcaneus: plantar flexion shortens both, knee flexion too (the seated calf raise
 * leaves them slack). Drawn angles (Ward 2009 [recalled]): lateral 12.0°, medial 9.9°, both leaning in
 * toward the tendon. One of the five muscles that bulge (V3-SPEC §8.1).
 */
const GASTROCNEMIUS_ROWS: readonly LY[][] = [
  [[0.405, 142], [0.395, 160], [0.39, 180], [0.395, 200], [0.405, 218]],
  [[0.52, 112], [0.51, 146], [0.505, 180], [0.51, 214], [0.53, 250]],
  [[0.6, 124], [0.6, 152], [0.6, 180], [0.615, 210], [0.635, 240]],
  ring(0.8, [172, 176, 180, 184, 188]),
]

export const GASTROCNEMIUS: MuscleDef = {
  id: 'gastrocnemius',
  layer: 'superficial',
  skin: ['leg'],
  ...legSheet('Shank', [0, 0.25, 0.5, 0.75, 1], GASTROCNEMIUS_ROWS),
  architecture: { type: 'unipennate', pennationDeg: 0 },
  tendon: { proximal: 0.05, distal: 0.4 },
  belly: { thickness: 0.011, peakV: 0.32, peakU: 0.5 },
  regions: [
    {
      id: 'gastrocnemius.lateral',
      u: [0, 0.5],
      architecture: { type: 'unipennate', pennationDeg: -12 },
      belly: { thickness: 0.01, peakV: 0.3 },
      line: line(at('Thigh', thigh(0.405, 150, -0.022)), at('Foot', CALCANEUS)),
    },
    {
      id: 'gastrocnemius.medial',
      u: [0.5, 1],
      architecture: { type: 'unipennate', pennationDeg: 9.9 },
      belly: { thickness: 0.012, peakV: 0.36 },
      line: line(at('Thigh', thigh(0.405, -150, -0.022)), at('Foot', CALCANEUS)),
    },
  ],
  appMuscle: ['calves'],
  crosses: ['knee', 'ankle'],
  fibreLines: 22,
  bulge: 1.5,
  wrapSurfaces: [KNEE_WRAP],
  fibreChecks: [
    // seen from behind: both heads run down and in toward the tendon
    { u: 0.2, v: 0.3, angleDeg: -100, ref: 'gray1918: the two heads converge on the aponeurosis and the tendo calcaneus; ward2009: 12.0 degrees' },
    { u: 0.8, v: 0.3, angleDeg: -78, ref: 'gray1918: the two heads converge on the aponeurosis and the tendo calcaneus; ward2009: 9.9 degrees' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), gastrocnemius: the two heads from the femoral condyles, the aponeurosis and the tendo calcaneus",
    'ward2009: pennation angles of the gastrocnemius heads [recalled]',
  ],
}

/* ───────────────────────── Soleus (deep) ─────────────────────────
 *
 * Gray 1918 (soleus): "a broad flat muscle situated immediately in front of the gastrocnemius", from the
 * back of the head and upper third of the fibula and the popliteal (soleal) line of the tibia, into the
 * tendo calcaneus. The atlas marks it deep (V3-SPEC §8.1): a dashed outline with a faint fill, wider than
 * the gastrocnemius in the lower leg. It crosses the ankle only, so it shortens in the seated calf raise
 * with the knee bent as in the standing one. Its line runs from the upper back of the tibia and fibula
 * to the calcaneus.
 */
const SOLEUS_ROWS: readonly LY[][] = [
  [[0.48, 108], [0.475, 144], [0.475, 180], [0.48, 216], [0.49, 252]],
  ring(0.6, [100, 140, 180, 220, 262]),
  ring(0.7, [112, 146, 180, 214, 250]),
  ring(0.8, [166, 173, 180, 187, 194]),
]

export const SOLEUS: MuscleDef = {
  id: 'soleus',
  layer: 'deep',
  skin: ['leg'],
  ...legSheet('Shank', [0, 0.25, 0.5, 0.75, 1], SOLEUS_ROWS),
  architecture: { type: 'bipennate', pennationDeg: 28.3, raphe: 0.5 },
  tendon: { proximal: 0.05, distal: 0.3 },
  belly: { thickness: 0, peakV: 0.5 },
  regions: [{ id: 'soleus', u: [0, 1], line: line(at('Shank', shank(0.09, 180, -0.035)), at('Foot', CALCANEUS)) }],
  appMuscle: ['calves'],
  crosses: ['ankle'],
  fibreLines: 18,
  bulge: 0,
  fibreChecks: [
    { u: 0.2, v: 0.5, angleDeg: -118, ref: 'gray1918: the soleus converges on the tendo calcaneus; ward2009: 28.3 degrees (bipennate)' },
    { u: 0.8, v: 0.5, angleDeg: -62, ref: 'gray1918: the soleus converges on the tendo calcaneus; ward2009: 28.3 degrees (bipennate)' },
  ],
  refs: ['gray1918', "Gray's Anatomy (1918), soleus: origin on the fibula and the soleal line of the tibia, insertion through the tendo calcaneus", 'ward2009 [recalled]'],
}

/* ───────────────────────── Tibialis anterior ─────────────────────────
 *
 * Gray 1918 (tibialis anterior): from the lateral condyle and the upper half or two thirds of the lateral
 * surface of the tibia, beside the subcutaneous medial surface; "the fibers run vertically downward, and end
 * in a tendon ... on the anterior surface of the muscle in the lower third of the leg", which crosses the
 * front of the ankle under the retinacula to the medial cuneiform and the base of the first metatarsal.
 * Drawn from below the knee to above the ankle (the tendon pale in its lower part), u from the tibial edge
 * (0) to its lateral border (1). Its line runs from the upper lateral tibia under the retinaculum (a wrap
 * point on the front of the ankle) to the foot: dorsiflexion shortens it, the calf raise stretches it.
 * Drawn angle (Ward 2009 [recalled]): 9.6°.
 */
const TIBIALIS_ANTERIOR_ROWS: readonly LY[][] = [
  ring(0.475, [14, 36, 58]),
  ring(0.6, [12, 32, 52]),
  ring(0.72, [8, 24, 40]),
  ring(0.85, [-6, 2, 10]),
]

export const TIBIALIS_ANTERIOR: MuscleDef = {
  id: 'tibialis-anterior',
  layer: 'superficial',
  skin: ['leg'],
  ...legSheet('Shank', [0, 0.5, 1], TIBIALIS_ANTERIOR_ROWS),
  architecture: { type: 'unipennate', pennationDeg: 9.6 },
  tendon: { proximal: 0.04, distal: 0.4 },
  belly: { thickness: 0.005, peakV: 0.32 },
  regions: [
    {
      id: 'tibialis-anterior',
      u: [0, 1],
      line: line(at('Shank', shank(0.1, 35, -0.018)), at('Foot', [-0.02, -0.04, 0.07]), [wrapVia('Shank', shank(SHANK - 0.012, -6, -0.004))]),
    },
  ],
  appMuscle: [],
  crosses: ['ankle'],
  fibreLines: 8,
  bulge: 0,
  fibreChecks: [{ u: 0.5, v: 0.4, angleDeg: -100, ref: 'gray1918: the fibres run vertically downward to a tendon that crosses the front of the ankle medially; ward2009: 9.6 degrees' }],
  refs: ['gray1918', "Gray's Anatomy (1918), tibialis anterior: origin on the lateral tibia, the tendon across the ankle, insertion on the medial cuneiform and the first metatarsal", 'ward2009 [recalled]'],
}

/** The hip, thigh and calf muscles, in the order `MUSCLE_DEFS` appends them. */
export const LOWER_DEFS: readonly MuscleDef[] = [
  GLUTEUS_MAXIMUS,
  GLUTEUS_MEDIUS,
  GLUTEUS_MINIMUS,
  ILIOPSOAS,
  TENSOR_FASCIAE_LATAE,
  SARTORIUS,
  ADDUCTOR_LONGUS,
  GRACILIS,
  ADDUCTOR_MAGNUS,
  HAMSTRINGS,
  BICEPS_FEMORIS_SHORT,
  GASTROCNEMIUS,
  SOLEUS,
  TIBIALIS_ANTERIOR,
]
