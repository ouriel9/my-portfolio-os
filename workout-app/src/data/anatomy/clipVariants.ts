/**
 * The set-up each library exercise's 3D clip shows, as a work-map variant (V3-SPEC §8.2 rule 3:
 * "the variant must match the clip; otherwise the group-level highlight is shown").
 *
 * Each entry was read off the clip's own header and parameters in `src/demo3d/clips/<id>.ts`
 * (9 December 2026). The defaults follow §8.2 and the §17 decision 29 recommendations: the 45°
 * back extension as a hip hinge, an upright leg-extension seat (the clip's `recline: 15`), calf
 * raises with toes straight and knees nearly straight, and the squat to parallel. A clip edit that
 * changes the set-up must change its variant here (and the map), or the contract test fails.
 */
export const CLIP_VARIANTS = {
  'barbell-bench-press': 'flat', // flat bench, grip about 1.5x shoulders
  'decline-barbell-bench-press': 'decline-13', // flat bench on a plate stack, about 13° head-down
  'incline-barbell-bench-press': 'incline-30', // Bench angle 30
  'pec-deck': 'handles-mid-chest',
  'rope-triceps-pushdown': 'arms-at-sides', // top pulley, upper arms at the sides
  'overhead-cable-triceps-extension': 'overhead-cable', // pulley at head height, facing away
  'cable-lateral-raise-bilateral': 'low-pulleys-crossed', // both pulleys at the floor
  'face-pull': 'eye-level-external-rotation', // pulley at forehead / eye height
  'cable-reverse-fly': 'high-pulleys-crossed', // crossed, pulleys above the shoulders
  'ab-crunch-machine': 'machine',
  'pull-up': 'overhand-dead-hang',
  'seated-cable-row': 'v-handle-narrow',
  'seated-dumbbell-curl': 'backrest-65', // CURL_BENCH_ANGLE: backrest 65° from the floor, supinated
  'seated-hammer-curl': 'backrest-65-neutral',
  'preacher-curl-machine': 'machine',
  'leg-press': 'sled-45-mid-platform',
  'leg-press-calf-raise': 'toes-straight-knees-straight', // knees ~10° and fixed, toes straight
  'leg-extension': 'upright-seat', // PreloadedLegExtension recline 15 (an upright seat)
  'seated-leg-curl': 'seated',
  'lying-leg-curl': 'prone',
  'hip-abduction-machine': 'seated-upright',
  'hip-adduction-machine': 'seated',
  'back-extension-45': 'hip-hinge', // trunk and pelvis turn as one segment about the hip
  'side-back-extension': 'bench-45-side',
  'barbell-back-squat': 'parallel', // hip joint ~2.5 cm below the knee joint at the bottom
  'conventional-deadlift': 'conventional',
  'romanian-deadlift': 'barbell',
  'standing-overhead-press': 'standing-barbell',
  'seated-dumbbell-shoulder-press': 'seated-backrest',
  'incline-dumbbell-press': 'incline-30', // Bench angle 30
  'dumbbell-bench-press': 'flat',
  'lat-pulldown': 'overhand-wide',
  'barbell-bent-over-row': 'torso-30-45-elbows-45',
  'one-arm-dumbbell-row': 'neutral-elbow-to-hip', // right arm working
  'parallel-bar-dip': 'torso-forward',
  'push-up': 'standard',
  'bulgarian-split-squat': 'rear-foot-elevated', // left leg working
  'barbell-hip-thrust': 'barbell-bench',
  plank: 'forearm',
  'cable-crossover': 'high-to-low', // both pulleys above the head
  'dumbbell-lateral-raise': 'dumbbell',
  'barbell-curl': 'standing',
  'hanging-leg-raise': 'straight-legs',
  'lying-ez-bar-skull-crusher': 'arms-tilted-back',
} as const satisfies Record<string, string>

export type LibraryExerciseId = keyof typeof CLIP_VARIANTS

/** The variant the clip of this exercise shows, or null (custom exercises have no clip). */
export function clipVariantOf(exerciseId: string): string | null {
  return Object.prototype.hasOwnProperty.call(CLIP_VARIANTS, exerciseId)
    ? CLIP_VARIANTS[exerciseId as LibraryExerciseId]
    : null
}
