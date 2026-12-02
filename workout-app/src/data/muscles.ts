import type { MuscleGroup, MuscleId } from '@/core/types'

export const MUSCLE_GROUP: Record<MuscleId, MuscleGroup> = {
  chest: 'chest',
  'upper-chest': 'chest',
  'front-delts': 'shoulders',
  'side-delts': 'shoulders',
  'rear-delts': 'shoulders',
  triceps: 'arms',
  biceps: 'arms',
  brachialis: 'arms',
  forearms: 'arms',
  lats: 'back',
  'upper-back': 'back',
  traps: 'back',
  'lower-back': 'back',
  abs: 'core',
  obliques: 'core',
  glutes: 'legs',
  abductors: 'legs',
  adductors: 'legs',
  quads: 'legs',
  hamstrings: 'legs',
  calves: 'legs',
  'hip-flexors': 'core',
}

export const groupOfMuscle = (m: string): MuscleGroup => MUSCLE_GROUP[m as MuscleId] ?? 'core'

export const GROUP_ORDER: MuscleGroup[] = ['chest', 'back', 'shoulders', 'arms', 'legs', 'core']
