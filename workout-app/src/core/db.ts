import Dexie, { type EntityTable } from 'dexie'
import type { BodyweightEntry, ExerciseDef, ExercisePrefs, Program, Session, Settings, WorkoutSet } from './types'

/**
 * Local-first database. IndexedDB via Dexie.
 *
 * Schema versions are append-only: never edit an existing `.version(n)` block,
 * add a new one with an `.upgrade()` instead.
 */
export class FormaDB extends Dexie {
  programs!: EntityTable<Program, 'id'>
  sessions!: EntityTable<Session, 'id'>
  sets!: EntityTable<WorkoutSet, 'id'>
  bodyweights!: EntityTable<BodyweightEntry, 'id'>
  customExercises!: EntityTable<ExerciseDef, 'id'>
  settings!: EntityTable<Settings, 'id'>
  exercisePrefs!: EntityTable<ExercisePrefs, 'exerciseId'>

  constructor(name = 'forma') {
    super(name)
    this.version(1).stores({
      programs: 'id, updatedAt',
      sessions: 'id, startedAt, endedAt, workoutId, programId',
      sets: 'id, sessionId, sessionExerciseId, exerciseId, completedAt, [exerciseId+completedAt]',
      bodyweights: 'id, &day',
      customExercises: 'id',
      settings: 'id',
      exercisePrefs: 'exerciseId',
    })
  }
}

export const db = new FormaDB()
