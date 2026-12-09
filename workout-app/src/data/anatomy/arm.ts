/**
 * The muscles of the front of the arm and of the forearm (P5c, V3-SPEC §8.1, [ana §4.1]): the biceps
 * brachii (its two heads), the brachialis (deep), the brachioradialis, and the forearm's superficial
 * flexor and extensor groups. With them every region of the atlas (`regions.ts`) has a drawn sheet.
 *
 * All on the skin of the ARM (one lathe from the shoulder dome to the wrist, `surface.ts` `limbPoint`: y
 * down the humerus from the shoulder joint, on past the elbow at `UPPER_ARM` to the wrist; angle round
 * the limb, 0 front, +90 lateral, 180 back, −90 medial). Each sheet is written as rows across the muscle
 * (the (y, angle) of every fibre at one level, origin row first), in the upper arm's frame above the
 * elbow and in the forearm's below it; the bind pose holds the elbow straight with the forearm NEUTRAL
 * (thumb forward, palm toward the thigh), so on the forearm the radial border is at the front (0), the
 * back of the forearm faces out (+90), the ulnar border is at the back (180) and the palm side faces in
 * (−90). The forearm sheets twist with that: the flexors run from the front of the medial epicondyle round
 * to the palm side, the extensors from the lateral epicondyle round to the back of the wrist, and the
 * brachioradialis from the lateral ridge of the humerus to the radial styloid at the front.
 *
 * Lines of action: the biceps' long head from the supraglenoid tubercle over the humeral head (a sphere
 * wrap, obstacle-set method, Garner & Pandy 2000 [recalled]) down the bicipital groove, its short head
 * from the coracoid, both to the radial tuberosity, so they cross the shoulder and the elbow; the
 * brachialis from the front of the lower humerus to the ulnar tuberosity (elbow only); the
 * brachioradialis from the lateral supracondylar ridge round the front of the elbow to the radial
 * styloid (written in the forearm's twist frame: the distal radius turns with pronation); the flexor and
 * extensor groups from their epicondyles over the wrist to the palm and the back of the hand. Moment
 * arms are of the size the upper-limb models give (Murray 2000, Holzbaur 2005 [recalled]); nothing drawn
 * reads their size, only the sign of the length change.
 *
 * Every muscle is written for the figure's LEFT side and mirrored for the right by the renderer.
 * Pure data: no three.js, no rendering.
 */
import { FOREARM, UPPER_ARM } from '@/demo3d/rig/proportions'
import { at, line, wrapVia } from './girdle'
import type { MuscleDef, MuscleLine, Vec3, Via, WrapSurface } from './muscles'
import { fromWorld } from './scapula'
import { armToForearm, limbPoint, r4 } from './surface'

const P = (p: readonly number[]): Vec3 => r4([p[0], p[1], p[2]])
const UA = UPPER_ARM

/* ───────────────────────── writing points ───────────────────────── */

/** (y down the arm from the shoulder joint, angle round it) of a point on the arm's skin. */
type AY = readonly [y: number, angle: number]

/** A point on the arm's skin (upper-arm frame), `out` metres outside it. */
const arm = (y: number, a: number, out = 0): Vec3 => P(limbPoint('arm', y, a, out))
/** A point on the arm's skin `y` metres below the shoulder joint, in the forearm's frame (origin at the elbow). */
const fore = (y: number, a: number, out = 0): Vec3 => P(armToForearm(limbPoint('arm', y, a, out)))
/**
 * A forearm-frame point in the hand's frame at the bind pose (origin at the wrist, y on toward the
 * fingers, z out of the palm: the forearm's x, the medial side, at the neutral bind pose).
 */
const handOf = (p: Vec3): Vec3 => P([-p[2], p[1] - FOREARM, p[0]])

/** The same angles at one level. */
const ring = (y: number, angles: readonly number[]): AY[] => angles.map((a) => [y, a])

/**
 * The drawn sheet of an arm muscle from rows across it (origin row first, insertion row last, shape vias
 * between), every point on the arm's skin, in the upper arm's frame above the elbow and in the forearm's
 * at or below it.
 */
function armSheet(u: readonly number[], rows: readonly (readonly AY[])[]): Pick<MuscleDef, 'origin' | 'via' | 'insertion'> {
  const below = (row: readonly AY[]) => row.every(([y]) => y >= UA)
  const seg = (row: readonly AY[]) => (below(row) ? 'Forearm' : 'UpperArm')
  const pts = (row: readonly AY[]): Vec3[] => row.map(([y, a]) => (below(row) ? fore(y, a) : arm(y, a)))
  const last = rows.length - 1
  return {
    origin: { seg: seg(rows[0]), pts: pts(rows[0]), u },
    via: rows.slice(1, last).map((row): Via => ({ seg: seg(row), pts: pts(row), u, wrap: false })),
    insertion: { seg: seg(rows[last]), pts: pts(rows[last]), u },
  }
}

/* ───────────────────────── landmarks ─────────────────────────
 *
 * The shoulder joint is at world (0.2, 1.456, 0) at the bind pose; the glenoid's own frame ('Glenoid':
 * the blade with its glenoid on the joint) has thorax axes there (`scapula.ts` `fromWorld`).
 */
/** The supraglenoid tubercle, just above the glenoid: the long head's origin. */
const SUPRAGLENOID = P(fromWorld([0.178, 1.474, 0.004]))
/** The tip of the coracoid process, in front of and medial to the joint: the short head's origin. */
const CORACOID = P(fromWorld([0.166, 1.446, 0.04]))
/** The bicipital groove between the tubercles, at the front of the humeral head (upper-arm frame). */
const BICIPITAL_GROOVE = arm(0.035, 22, -0.028)
/** The front of the middle of the humerus, under the biceps' belly: the heads run down it. */
const FRONT_OF_ARM = arm(0.17, 0, -0.022)
/** The radial tuberosity, below the elbow at the front of the radius (forearm frame). */
const RADIAL_TUBEROSITY = fore(UA + 0.028, -10, -0.024)
/** The ulnar tuberosity under the coronoid process (forearm frame): the brachialis' insertion. */
const ULNAR_TUBEROSITY = fore(UA + 0.025, -15, -0.028)
/** The radial styloid at the bind pose (neutral forearm: the radial border in front). */
const RADIAL_STYLOID = fore(0.575, 4, -0.007)
/** The medial and lateral epicondyles, the common flexor and extensor origins (upper-arm frame). */
const MEDIAL_EPICONDYLE = arm(UA - 0.008, -100, -0.014)
const LATERAL_EPICONDYLE = arm(UA - 0.008, 100, -0.014)
/** Over the front and the back of the wrist, under the retinacula: the forearm's twist frame. */
const PALMAR_WRIST: Vec3 = [0.012, FOREARM - 0.015, 0]
const DORSAL_WRIST: Vec3 = [-0.012, FOREARM - 0.015, 0]
/** The palm and the back of the hand over the bases of the metacarpals (hand frame). */
const PALM = handOf([0.01, FOREARM + 0.03, 0])
const BACK_OF_HAND = handOf([-0.01, FOREARM + 0.03, 0])

/** The humeral head, for the long head's tendon over it: a sphere about the joint centre (about 2.4 cm [recalled]). */
const HUMERAL_HEAD: WrapSurface = {
  seg: 'UpperArm',
  kind: 'sphere',
  centre: [0, 0, 0],
  radius: 0.024,
  ref: 'garner2000: obstacle-set wrapping over the humeral head [recalled]',
}

/* ───────────────────────── Biceps brachii ─────────────────────────
 *
 * Gray 1918 (biceps brachii): "a long fusiform muscle, placed on the front of the arm", by two heads: the
 * short head from the apex of the coracoid process, with the coracobrachialis; the long head from the
 * supraglenoid tuberosity, its tendon arching over the head of the humerus inside the joint and down the
 * intertubercular groove. The two bellies join about the middle of the arm (they stay apart to near the
 * elbow) and end in a flattened tendon inserted on the back of the radial tuberosity, with the lacertus
 * fibrosus to the deep fascia of the forearm.
 *
 * Drawn on the arm's skin from where the heads come out under the anterior border of the deltoid (which
 * covers their upper ends, decided per pixel) down to the tendon in the bend of the elbow. u runs from
 * the medial border of the short head (0) to the lateral border of the long head (1): the atlas bands
 * short 0 … 0.5 and long 0.5 … 1, a groove between them. The heads have their own lines: the long head
 * from the supraglenoid tubercle over the humeral head (`HUMERAL_HEAD`) and down the groove, the short
 * head from the coracoid, both down the front of the humerus to the radial tuberosity. Elbow flexion
 * shortens both; shoulder extension (the incline curl, the arm behind the body) lengthens the long head
 * most, shoulder flexion (the preacher bench) leaves both shorter. Simplification: the tuberosity is
 * written in the forearm's hinge frame, so pronation (the tendon winding round the radius) does not
 * change the computed length; the hammer and the supinated curl differ only in what the map says. One
 * of the five muscles that bulge (V3-SPEC §8.1). Fusiform: the fibres run along the muscle.
 */
const BICEPS_ROWS: readonly AY[][] = [
  [[0.06, -62], [0.035, -38], [0.03, -14], [0.05, 10], [0.08, 30]],
  [[0.13, -44], [0.12, -24], [0.115, -6], [0.12, 12], [0.135, 30]],
  [[0.205, -40], [0.2, -22], [0.195, -6], [0.2, 10], [0.21, 28]],
  [[0.27, -30], [0.265, -18], [0.262, -6], [0.265, 6], [0.27, 16]],
  ring(0.345, [-12, -8, -4, 0, 4]),
]
const FRONT_VIA: Via = { seg: 'UpperArm', pts: [FRONT_OF_ARM], wrap: true }
const bicepsLine = (origin: Vec3, vias: readonly Via[]): MuscleLine =>
  line({ seg: 'Glenoid', pts: [origin] }, at('Forearm', RADIAL_TUBEROSITY), vias)

export const BICEPS: MuscleDef = {
  id: 'biceps-brachii',
  layer: 'superficial',
  skin: ['arm'],
  ...armSheet([0, 0.25, 0.5, 0.75, 1], BICEPS_ROWS),
  architecture: { type: 'fusiform' },
  tendon: { proximal: 0.1, distal: 0.24 },
  belly: { thickness: 0.009, peakV: 0.52, peakU: 0.5 },
  regions: [
    {
      id: 'biceps.short',
      u: [0, 0.5],
      architecture: { type: 'fusiform' },
      belly: { thickness: 0.008, peakV: 0.5, peakU: 0.55 },
      line: bicepsLine(CORACOID, [FRONT_VIA]),
    },
    {
      id: 'biceps.long',
      u: [0.5, 1],
      architecture: { type: 'fusiform' },
      belly: { thickness: 0.009, peakV: 0.54, peakU: 0.45 },
      line: bicepsLine(SUPRAGLENOID, [{ seg: 'UpperArm', pts: [BICIPITAL_GROOVE], wrap: true }, FRONT_VIA]),
    },
  ],
  appMuscle: ['biceps'],
  crosses: ['shoulder', 'elbow'],
  fibreLines: 18,
  bulge: 2,
  covered: [{ by: 'deltoid', ref: 'gray1918: both heads arise under the anterior border of the deltoid' }],
  wrapSurfaces: [HUMERAL_HEAD],
  fibreChecks: [
    // seen from the front: straight down the arm (10° out at the bind pose), the heads leaning a little
    // toward the common tendon
    { u: 0.25, v: 0.45, angleDeg: -80, ref: 'gray1918: a long fusiform muscle on the front of the arm, the two bellies ending in one tendon' },
    { u: 0.75, v: 0.45, angleDeg: -80, ref: 'gray1918: a long fusiform muscle on the front of the arm, the two bellies ending in one tendon' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), biceps brachii: the short head from the coracoid, the long head from the supraglenoid tuberosity over the humeral head and down the intertubercular groove, insertion on the radial tuberosity",
    'garner2000: the humeral head as a wrapping sphere [recalled]',
    'murray2000: elbow flexion moment arms [recalled]',
  ],
}

/* ───────────────────────── Brachialis (deep) ─────────────────────────
 *
 * Gray 1918 (brachialis): from the lower half of the front of the humerus, "commencing above at the
 * insertion of the Deltoideus, which it embraces by two angular processes", and from the intermuscular
 * septa; its fibres converge to a thick tendon inserted into the tuberosity of the ulna and the front of
 * the coronoid process. It lies under the biceps and shows on either side of it low on the arm. The
 * atlas marks it deep (V3-SPEC §8.1): a dashed outline with a faint fill, no relief, no bulge. It crosses
 * the elbow only, so where the shoulder is (the incline bench, the preacher pad) does not change it, and
 * every curl shortens it. Fibres nearly along the humerus, converging on the tendon (parallel, Murray 2000
 * [recalled]).
 */
const BRACHIALIS_ROWS: readonly AY[][] = [
  [[0.17, -80], [0.15, -40], [0.145, 0], [0.14, 40], [0.16, 80]],
  [[0.22, -92], [0.22, -46], [0.22, 0], [0.22, 46], [0.225, 90]],
  [[0.28, -80], [0.28, -40], [0.28, 0], [0.28, 40], [0.285, 80]],
  ring(0.355, [-24, -14, -4, 6, 16]),
]

export const BRACHIALIS: MuscleDef = {
  id: 'brachialis',
  layer: 'deep',
  skin: ['arm'],
  ...armSheet([0, 0.25, 0.5, 0.75, 1], BRACHIALIS_ROWS),
  architecture: { type: 'parallel' },
  tendon: { proximal: 0.04, distal: 0.2 },
  belly: { thickness: 0, peakV: 0.5 },
  regions: [{ id: 'brachialis', u: [0, 1], line: line(at('UpperArm', arm(0.22, 0, -0.035)), at('Forearm', ULNAR_TUBEROSITY)) }],
  appMuscle: ['brachialis'],
  crosses: ['elbow'],
  fibreLines: 14,
  bulge: 0,
  fibreChecks: [{ u: 0.5, v: 0.5, angleDeg: -80, ref: 'gray1918: from the front of the lower humerus straight down to the ulnar tuberosity (the arm 10° out at the bind pose)' }],
  refs: ['gray1918', "Gray's Anatomy (1918), brachialis: origin on the lower half of the front of the humerus about the deltoid's insertion, insertion on the ulnar tuberosity and the coronoid", 'murray2000 [recalled]'],
}

/* ───────────────────────── Brachioradialis ─────────────────────────
 *
 * Gray 1918 (brachioradialis): "the most superficial muscle on the radial side of the forearm", from the
 * upper two-thirds of the lateral supracondylar ridge of the humerus; its fibres end above the middle of
 * the forearm in a flat tendon inserted on the lateral side of the base of the styloid process of the
 * radius. Its medial border is the lateral boundary of the bend of the elbow (the cubital fossa).
 *
 * u runs from its anterior border (0, the fibres from the top of the ridge, which wind forward round the
 * bend of the elbow) to its posterior border (1, next to the extensor carpi radialis longus, in the
 * extensor sheet). Its line runs from the ridge round the front of the elbow (a wrap point in the belly,
 * on the forearm) to the radial styloid, so it flexes the elbow with a large moment arm in any grip
 * (largest with the forearm neutral, the hammer curl; Murray 2000 [recalled]).
 */
const BRACHIORADIALIS_ROWS: readonly AY[][] = [
  [[0.23, 90], [0.265, 92], [0.3, 95]],
  [[0.37, 26], [0.37, 54], [0.37, 82]],
  [[0.43, 14], [0.435, 39], [0.44, 64]],
  [[0.48, 10], [0.48, 25], [0.48, 40]],
  ring(0.575, [2, 8, 14]),
]

export const BRACHIORADIALIS: MuscleDef = {
  id: 'brachioradialis',
  layer: 'superficial',
  skin: ['arm'],
  ...armSheet([0, 0.5, 1], BRACHIORADIALIS_ROWS),
  architecture: { type: 'fusiform' },
  tendon: { proximal: 0.04, distal: 0.36 },
  belly: { thickness: 0.006, peakV: 0.32, peakU: 0.5 },
  regions: [
    {
      id: 'brachioradialis',
      u: [0, 1],
      line: line(at('UpperArm', arm(UA - 0.06, 92, -0.012)), at('ForearmTwist', RADIAL_STYLOID), [wrapVia('Forearm', fore(UA + 0.05, 45, -0.012))]),
    },
  ],
  appMuscle: ['forearms'],
  crosses: ['elbow'],
  fibreLines: 8,
  bulge: 0,
  fibreChecks: [
    // seen from the front: down the forearm, winding in toward the radial styloid at the front of the wrist
    { u: 0.5, v: 0.5, angleDeg: -88, ref: 'gray1918: from the lateral supracondylar ridge down the radial side of the forearm to the styloid process' },
  ],
  refs: ['gray1918', "Gray's Anatomy (1918), brachioradialis: origin on the lateral supracondylar ridge, insertion on the base of the radial styloid", 'murray2000 [recalled]'],
}

/* ───────────────────────── Forearm flexors (superficial group) ─────────────────────────
 *
 * Gray 1918 (the superficial volar group): the pronator teres, flexor carpi radialis, palmaris longus,
 * flexor carpi ulnaris and flexor digitorum sublimis "arise from the medial epicondyle of the humerus by a
 * common tendon", the pronator teres also from above it and the flexor carpi ulnaris also from the
 * olecranon and the dorsal border of the ulna. They fan out from there down the front and the medial
 * (ulnar) side of the forearm to the wrist.
 *
 * One sheet draws the group (`regions.ts` forearm.flexors: the app tracks the forearm as one muscle):
 * u from its anterior border, the pronator teres at the cubital fossa (0), round to the flexor carpi
 * ulnaris on the ulnar border (1). The forearm is neutral at the bind pose, so the group lies on the front
 * and medial side at the elbow and on the palm side (in) at the wrist. Its line runs from the medial
 * epicondyle over the front of the wrist (under the flexor retinaculum) to the palm: wrist flexion
 * shortens it; it barely crosses the elbow (the epicondyle lies near its axis). Drawn angle: the
 * group's muscles are pennate at a few degrees to about 12° (Lieber 1992 [recalled]); three raphes at 8°.
 */
const FLEXOR_ROWS: readonly AY[][] = [
  [[0.3, -72], [0.315, -84], [0.325, -96], [0.33, -110], [0.335, -126]],
  ring(0.37, [0, -41, -82, -123, -164]),
  ring(0.44, [6, -39, -84, -128, -172]),
  ring(0.5, [-4, -47, -91, -134, -178]),
  ring(0.575, [-26, -63, -101, -139, -176]),
]

export const FOREARM_FLEXORS: MuscleDef = {
  id: 'forearm-flexors',
  layer: 'superficial',
  skin: ['arm'],
  ...armSheet([0, 0.25, 0.5, 0.75, 1], FLEXOR_ROWS),
  architecture: { type: 'multipennate', pennationDeg: 8, raphes: [1 / 6, 1 / 2, 5 / 6] },
  tendon: { proximal: 0.06, distal: 0.4 },
  belly: { thickness: 0.006, peakV: 0.28, peakU: 0.45 },
  regions: [
    {
      id: 'forearm.flexors',
      u: [0, 1],
      line: line(at('UpperArm', MEDIAL_EPICONDYLE), at('Hand', PALM), [wrapVia('ForearmTwist', PALMAR_WRIST)]),
    },
  ],
  appMuscle: ['forearms'],
  crosses: ['elbow', 'wrist'],
  fibreLines: 18,
  bulge: 0,
  fibreChecks: [
    // seen from the side, between the raphes: down the forearm, a little back as the group winds from the
    // medial epicondyle round to the palm side of the wrist (the forearm is neutral at the bind pose)
    { u: 1 / 3, v: 0.5, angleDeg: -92, plane: 'sagittal', ref: 'gray1918: the superficial flexors descend from the common tendon on the medial epicondyle to the front of the wrist; lieber1992: pennate at a few degrees [recalled]' },
    { u: 2 / 3, v: 0.5, angleDeg: -92, plane: 'sagittal', ref: 'gray1918: the superficial flexors descend from the common tendon on the medial epicondyle to the front of the wrist; lieber1992: pennate at a few degrees [recalled]' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), the superficial volar group of the forearm: the common flexor origin on the medial epicondyle, the course to the wrist",
    'lieber1992: architecture of the forearm muscles [recalled]',
  ],
}

/* ───────────────────────── Forearm extensors (superficial group) ─────────────────────────
 *
 * Gray 1918 (the superficial dorsal group): the extensor carpi radialis longus from the lower third of the
 * lateral supracondylar ridge, and the extensor carpi radialis brevis, extensor digitorum communis,
 * extensor digiti quinti proprius and extensor carpi ulnaris "by a common tendon from the lateral
 * epicondyle"; they run down the back of the forearm to the wrist.
 *
 * One sheet draws the group (`regions.ts` forearm.extensors): u from its radial border next to the
 * brachioradialis (0) round the back of the forearm to the extensor carpi ulnaris beside the ulna (1).
 * With the forearm neutral the group faces out (lateral) at the wrist. Its line runs from the lateral
 * epicondyle over the back of the wrist (under the extensor retinaculum) to the back of the hand: wrist
 * extension shortens it. Drawn angle: three raphes at 6° (Lieber 1992 [recalled]).
 */
const EXTENSOR_ROWS: readonly AY[][] = [
  [[0.3, 98], [0.315, 105], [0.325, 112], [0.33, 120], [0.335, 128]],
  ring(0.37, [84, 104, 124, 144, 162]),
  ring(0.44, [66, 88, 110, 132, 154]),
  ring(0.5, [46, 70, 94, 118, 140]),
  ring(0.575, [24, 52, 80, 108, 134]),
]

export const FOREARM_EXTENSORS: MuscleDef = {
  id: 'forearm-extensors',
  layer: 'superficial',
  skin: ['arm'],
  ...armSheet([0, 0.25, 0.5, 0.75, 1], EXTENSOR_ROWS),
  architecture: { type: 'multipennate', pennationDeg: 6, raphes: [1 / 6, 1 / 2, 5 / 6] },
  tendon: { proximal: 0.06, distal: 0.4 },
  belly: { thickness: 0.005, peakV: 0.28, peakU: 0.4 },
  regions: [
    {
      id: 'forearm.extensors',
      u: [0, 1],
      line: line(at('UpperArm', LATERAL_EPICONDYLE), at('Hand', BACK_OF_HAND), [wrapVia('ForearmTwist', DORSAL_WRIST)]),
    },
  ],
  appMuscle: ['forearms'],
  crosses: ['elbow', 'wrist'],
  fibreLines: 16,
  bulge: 0,
  fibreChecks: [
    // seen from the side, between the raphes: down and a little forward, from the lateral epicondyle (behind
    // the elbow's axis) round to the back of the wrist, which faces out at the neutral bind pose
    { u: 1 / 3, v: 0.5, angleDeg: -84, plane: 'sagittal', ref: 'gray1918: the superficial extensors descend from the common tendon on the lateral epicondyle to the back of the wrist; lieber1992: pennate at a few degrees [recalled]' },
    { u: 2 / 3, v: 0.5, angleDeg: -84, plane: 'sagittal', ref: 'gray1918: the superficial extensors descend from the common tendon on the lateral epicondyle to the back of the wrist; lieber1992: pennate at a few degrees [recalled]' },
  ],
  refs: [
    'gray1918',
    "Gray's Anatomy (1918), the superficial dorsal group of the forearm: the common extensor origin on the lateral epicondyle, the course to the wrist",
    'lieber1992: architecture of the forearm muscles [recalled]',
  ],
}

/** The arm and forearm muscles, in the order `MUSCLE_DEFS` appends them. */
export const ARM_DEFS: readonly MuscleDef[] = [BICEPS, BRACHIALIS, BRACHIORADIALIS, FOREARM_FLEXORS, FOREARM_EXTENSORS]
