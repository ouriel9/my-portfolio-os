/**
 * Hand-curated structural metadata for the built-in library. Coaching content
 * (names, cues, muscles…) is generated from research into
 * `exercises.generated.ts`; this table owns the fields the app logic depends on.
 */
import type { Equipment, LogType, MuscleGroup } from '@/core/types'

export interface ExerciseMeta {
  group: MuscleGroup
  equipment: Equipment
  logType: LogType
  /** Logged per hand (two dumbbells, or two cable stacks): volume counts both hands. */
  perHand?: boolean
  alternatives?: string[]
  /** Workout the exercise belongs to in the owner's program (for ordering the library). */
  tier: 'program' | 'staple'
}

export const EXERCISE_META: Record<string, ExerciseMeta> = {
  // ── Workout A ──
  'barbell-bench-press': { group: 'chest', equipment: 'barbell', logType: 'weight_reps', tier: 'program', alternatives: ['dumbbell-bench-press', 'decline-barbell-bench-press', 'incline-barbell-bench-press'] },
  'decline-barbell-bench-press': { group: 'chest', equipment: 'barbell', logType: 'weight_reps', tier: 'program', alternatives: ['incline-barbell-bench-press', 'barbell-bench-press', 'parallel-bar-dip'] },
  'incline-barbell-bench-press': { group: 'chest', equipment: 'barbell', logType: 'weight_reps', tier: 'program', alternatives: ['incline-dumbbell-press', 'decline-barbell-bench-press'] },
  'pec-deck': { group: 'chest', equipment: 'machine', logType: 'weight_reps', tier: 'program', alternatives: ['cable-crossover'] },
  'rope-triceps-pushdown': { group: 'arms', equipment: 'cable', logType: 'weight_reps', tier: 'program', alternatives: ['overhead-cable-triceps-extension', 'lying-ez-bar-skull-crusher'] },
  'overhead-cable-triceps-extension': { group: 'arms', equipment: 'cable', logType: 'weight_reps', tier: 'program', alternatives: ['lying-ez-bar-skull-crusher', 'rope-triceps-pushdown'] },
  'cable-lateral-raise-bilateral': { group: 'shoulders', equipment: 'cable', logType: 'weight_reps', perHand: true, tier: 'program', alternatives: ['dumbbell-lateral-raise'] },
  'face-pull': { group: 'shoulders', equipment: 'cable', logType: 'weight_reps', tier: 'program', alternatives: ['cable-reverse-fly'] },
  'cable-reverse-fly': { group: 'shoulders', equipment: 'cable', logType: 'weight_reps', tier: 'program', alternatives: ['face-pull'] },
  'ab-crunch-machine': { group: 'core', equipment: 'machine', logType: 'weight_reps', tier: 'program', alternatives: ['hanging-leg-raise', 'plank'] },
  // ── Workout B ──
  'pull-up': { group: 'back', equipment: 'bodyweight', logType: 'bodyweight_reps', tier: 'program', alternatives: ['lat-pulldown'] },
  'seated-cable-row': { group: 'back', equipment: 'cable', logType: 'weight_reps', tier: 'program', alternatives: ['one-arm-dumbbell-row', 'barbell-bent-over-row'] },
  'seated-dumbbell-curl': { group: 'arms', equipment: 'dumbbell', logType: 'weight_reps', perHand: true, tier: 'program', alternatives: ['barbell-curl', 'preacher-curl-machine'] },
  'seated-hammer-curl': { group: 'arms', equipment: 'dumbbell', logType: 'weight_reps', perHand: true, tier: 'program', alternatives: ['seated-dumbbell-curl'] },
  'preacher-curl-machine': { group: 'arms', equipment: 'machine', logType: 'weight_reps', tier: 'program', alternatives: ['barbell-curl', 'seated-dumbbell-curl'] },
  'leg-press': { group: 'legs', equipment: 'machine', logType: 'weight_reps', tier: 'program', alternatives: ['barbell-back-squat', 'bulgarian-split-squat'] },
  'leg-press-calf-raise': { group: 'legs', equipment: 'machine', logType: 'weight_reps', tier: 'program' },
  'leg-extension': { group: 'legs', equipment: 'machine', logType: 'weight_reps', tier: 'program' },
  'seated-leg-curl': { group: 'legs', equipment: 'machine', logType: 'weight_reps', tier: 'program', alternatives: ['lying-leg-curl', 'romanian-deadlift'] },
  'lying-leg-curl': { group: 'legs', equipment: 'machine', logType: 'weight_reps', tier: 'program', alternatives: ['seated-leg-curl'] },
  'hip-abduction-machine': { group: 'legs', equipment: 'machine', logType: 'weight_reps', tier: 'program' },
  'hip-adduction-machine': { group: 'legs', equipment: 'machine', logType: 'weight_reps', tier: 'program' },
  'back-extension-45': { group: 'back', equipment: 'bodyweight', logType: 'bodyweight_reps', tier: 'program', alternatives: ['romanian-deadlift'] },
  'side-back-extension': { group: 'core', equipment: 'bodyweight', logType: 'bodyweight_reps', tier: 'program' },
  // ── Staples ──
  'barbell-back-squat': { group: 'legs', equipment: 'barbell', logType: 'weight_reps', tier: 'staple', alternatives: ['leg-press', 'bulgarian-split-squat'] },
  'conventional-deadlift': { group: 'back', equipment: 'barbell', logType: 'weight_reps', tier: 'staple', alternatives: ['romanian-deadlift'] },
  'romanian-deadlift': { group: 'legs', equipment: 'barbell', logType: 'weight_reps', tier: 'staple', alternatives: ['seated-leg-curl', 'back-extension-45'] },
  'standing-overhead-press': { group: 'shoulders', equipment: 'barbell', logType: 'weight_reps', tier: 'staple', alternatives: ['seated-dumbbell-shoulder-press'] },
  'seated-dumbbell-shoulder-press': { group: 'shoulders', equipment: 'dumbbell', logType: 'weight_reps', perHand: true, tier: 'staple', alternatives: ['standing-overhead-press'] },
  'incline-dumbbell-press': { group: 'chest', equipment: 'dumbbell', logType: 'weight_reps', perHand: true, tier: 'staple', alternatives: ['incline-barbell-bench-press'] },
  'dumbbell-bench-press': { group: 'chest', equipment: 'dumbbell', logType: 'weight_reps', perHand: true, tier: 'staple', alternatives: ['barbell-bench-press'] },
  'lat-pulldown': { group: 'back', equipment: 'cable', logType: 'weight_reps', tier: 'staple', alternatives: ['pull-up'] },
  'barbell-bent-over-row': { group: 'back', equipment: 'barbell', logType: 'weight_reps', tier: 'staple', alternatives: ['seated-cable-row', 'one-arm-dumbbell-row'] },
  'one-arm-dumbbell-row': { group: 'back', equipment: 'dumbbell', logType: 'weight_reps', tier: 'staple', alternatives: ['seated-cable-row'] },
  'parallel-bar-dip': { group: 'chest', equipment: 'bodyweight', logType: 'bodyweight_reps', tier: 'staple', alternatives: ['decline-barbell-bench-press'] },
  'push-up': { group: 'chest', equipment: 'bodyweight', logType: 'bodyweight_reps', tier: 'staple', alternatives: ['dumbbell-bench-press'] },
  'bulgarian-split-squat': { group: 'legs', equipment: 'dumbbell', logType: 'weight_reps', perHand: true, tier: 'staple', alternatives: ['leg-press'] },
  'barbell-hip-thrust': { group: 'legs', equipment: 'barbell', logType: 'weight_reps', tier: 'staple' },
  plank: { group: 'core', equipment: 'bodyweight', logType: 'duration', tier: 'staple', alternatives: ['ab-crunch-machine'] },
  'cable-crossover': { group: 'chest', equipment: 'cable', logType: 'weight_reps', tier: 'staple', alternatives: ['pec-deck'] },
  'dumbbell-lateral-raise': { group: 'shoulders', equipment: 'dumbbell', logType: 'weight_reps', perHand: true, tier: 'staple', alternatives: ['cable-lateral-raise-bilateral'] },
  'barbell-curl': { group: 'arms', equipment: 'barbell', logType: 'weight_reps', tier: 'staple', alternatives: ['seated-dumbbell-curl'] },
  'hanging-leg-raise': { group: 'core', equipment: 'bodyweight', logType: 'bodyweight_reps', tier: 'staple', alternatives: ['ab-crunch-machine'] },
  'lying-ez-bar-skull-crusher': { group: 'arms', equipment: 'ez-bar', logType: 'weight_reps', tier: 'staple', alternatives: ['overhead-cable-triceps-extension'] },
}
