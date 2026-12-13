/**
 * Landmarks of the LEFT scapula at the bind pose, for the shoulder-girdle muscles (`muscles.ts`) and the
 * scapula frame of the muscle layer (`src/demo3d/anatomy/scapula.ts`).
 *
 * Coordinates are metres in the scapula frame at the bind pose, which is the shoulder-girdle frame
 * there: origin at the glenoid (the shoulder joint centre), thorax axes (x to the figure's left, y up
 * the spine, z forward). The points sit on the mannequin's own back (`surface.ts` `torsoAtX`), about a
 * centimetre under the skin, at the heights an atlas gives them (Gray 1918, "The Scapula"; surface
 * anatomy [recalled]): the superior angle at the level of the second thoracic spinous process, the root
 * of the spine at the third, the inferior angle at the seventh, the medial border about 7 to 9 cm from
 * the spinous processes and diverging a little downward. The mannequin's shoulder joint stands high on
 * its spine (2.7 cm below C7), so the scapula is placed from the joint down, which puts the inferior
 * angle at T7 / T8 on this figure.
 *
 * Pure data: no three.js, no rendering.
 */
import { HIP_HEIGHT } from '@/demo3d/rig/proportions'
import { THORAX_R, r4, torsoAtX, torsoR, torsoToGirdle, worldToThorax } from './surface'

type P3 = [number, number, number]

/** A point on the back at world height y (bind pose), x metres from the midline, `out` outside the skin. */
export const onBack = (y: number, x: number, out = -0.012): P3 => r4(torsoToGirdle(torsoAtX(torsoR(y), x, 'back', out)))
/** A bind-pose world point in the scapula frame. */
export const fromWorld = (p: P3): P3 => r4(torsoToGirdle(worldToThorax(p)))

/** World height of the spinous process of thoracic vertebra n (1 … 12) on this figure, bind pose. */
export function thoracicLevel(n: number): number {
  // C7 at the neck base, T12 / L1 at the thorax origin; even steps between
  const c7 = HIP_HEIGHT + THORAX_R + 0.29
  const t12 = HIP_HEIGHT + THORAX_R
  return c7 + ((t12 - c7) * n) / 12
}

/** The medial (vertebral) border, top to bottom: superior angle → root of the spine → inferior angle. */
export const MEDIAL_BORDER: readonly P3[] = [
  onBack(1.447, 0.078), // superior angle
  onBack(1.42, 0.08), // root of the spine
  onBack(1.39, 0.083),
  onBack(1.36, 0.086),
  onBack(1.33, 0.09),
  onBack(1.3, 0.095), // inferior angle
]

/** The spine of the scapula, from its root on the medial border out to the posterior angle of the acromion. */
export const SCAPULAR_SPINE: readonly P3[] = [
  onBack(1.42, 0.08),
  onBack(1.432, 0.1),
  onBack(1.444, 0.12),
  onBack(1.456, 0.14),
  onBack(1.466, 0.158),
  fromWorld([0.178, 1.478, -0.032]), // posterior angle of the acromion
]

export const SCAPULA = {
  glenoid: [0, 0, 0] as P3,
  superiorAngle: MEDIAL_BORDER[0],
  rootOfSpine: MEDIAL_BORDER[1],
  inferiorAngle: MEDIAL_BORDER[MEDIAL_BORDER.length - 1],
  /** Posterior angle of the acromion (where the spine turns forward into the acromion). */
  acromionAngle: SCAPULAR_SPINE[SCAPULAR_SPINE.length - 1],
  /** Lateral edge of the acromion, over the top of the joint. */
  acromion: fromWorld([0.196, 1.49, -0.008]),
  /** Lateral end of the clavicle (the acromioclavicular joint), in front of the acromion. */
  acromialClavicle: fromWorld([0.182, 1.488, 0.018]),
  /** Infraglenoid tubercle, just below the glenoid (the top of the lateral border). */
  infraglenoid: fromWorld([0.182, 1.424, -0.022]),
}

/** The lateral (axillary) border, glenoid → inferior angle: deep, under the teres muscles. */
export const LATERAL_BORDER: readonly P3[] = [SCAPULA.infraglenoid, fromWorld([0.155, 1.385, -0.045]), fromWorld([0.127, 1.343, -0.068]), SCAPULA.inferiorAngle]

/** The medial-border points the scapula frame keeps on the chest wall (superior angle, root, inferior angle). */
export const GLIDE_POINTS: readonly P3[] = [SCAPULA.superiorAngle, SCAPULA.rootOfSpine, SCAPULA.inferiorAngle]
