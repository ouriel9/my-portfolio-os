/**
 * One-time data migrations. Each one is idempotent: it records a flag in the `meta` table and
 * does nothing when the flag is already there. They run inside the Dexie schema upgrade that
 * introduced them (db.ts), so an install upgrades exactly once and a later "delete all data"
 * (which clears `meta` too) never re-runs them on data the lifter entered afterwards.
 *
 * Unit-tested in migrations.test.ts.
 */
import type { ExerciseMemo, ExercisePrefs, Program } from './types'

/** A row of the key/value `meta` table. */
export interface MetaRow<T = unknown> {
  key: string
  value: T
  updatedAt: number
}

/** Flag keys of the migrations below (value: the epoch ms when it ran). */
export const MIGRATION_FLAGS = {
  /** v2 §1.2: rear-delt slots face-pull → cable-reverse-fly. */
  reverseFlySlots: 'migration.v2.reverseFlySlots',
  /** v2: ExercisePrefs.setup copied into exerciseMemos. */
  setupMemos: 'migration.v2.setupMemos',
} as const

/** The part of a Dexie table the migrations use (a FormaDB table or `tx.table(name)`). */
interface MinTable<T> {
  toArray(): Promise<T[]>
  get(key: string): Promise<T | undefined>
  put(item: T): Promise<unknown>
}

/** Tables a migration needs; works with a FormaDB or an upgrade transaction's tables. */
export interface MigrationTables {
  programs: MinTable<Program>
  meta: MinTable<MetaRow>
  exercisePrefs?: MinTable<ExercisePrefs>
  exerciseMemos?: MinTable<ExerciseMemo>
}

export const FACE_PULL_ID = 'face-pull'
export const REVERSE_FLY_ID = 'cable-reverse-fly'

/** Pure: the program with every face-pull slot pointed at the cable reverse fly (null = no change). */
export function reverseFlyProgram(p: Program): Program | null {
  let changed = false
  const workouts = p.workouts.map((w) => {
    if (!w.exercises.some((e) => e.exerciseId === FACE_PULL_ID)) return w
    changed = true
    return { ...w, exercises: w.exercises.map((e) => (e.exerciseId === FACE_PULL_ID ? { ...e, exerciseId: REVERSE_FLY_ID } : e)) }
  })
  return changed ? { ...p, workouts } : null
}

/**
 * v2 §1.2: in every saved program, every slot whose exerciseId is 'face-pull' becomes
 * 'cable-reverse-fly' (sets / reps / rest / notes / slot id kept). History (sets, finished
 * sessions) and an unfinished live session are NOT touched. Returns the number of slots changed
 * (0 when the flag was already set).
 */
export async function migrateReverseFlySlots(t: MigrationTables, now = Date.now()): Promise<number> {
  if (await t.meta.get(MIGRATION_FLAGS.reverseFlySlots)) return 0
  let slots = 0
  const programs = await t.programs.toArray()
  for (const p of programs) {
    const next = reverseFlyProgram(p)
    if (!next) continue
    slots += p.workouts.reduce((n, w) => n + w.exercises.filter((e) => e.exerciseId === FACE_PULL_ID).length, 0)
    await t.programs.put(next)
  }
  await t.meta.put({ key: MIGRATION_FLAGS.reverseFlySlots, value: now, updatedAt: now })
  return slots
}

/** Legacy setup memory (`ExercisePrefs.setup`) → `exerciseMemos`, once. Existing memos win. */
export async function migrateSetupMemos(t: MigrationTables, now = Date.now()): Promise<number> {
  if (!t.exercisePrefs || !t.exerciseMemos) return 0
  if (await t.meta.get(MIGRATION_FLAGS.setupMemos)) return 0
  let copied = 0
  const prefs = await t.exercisePrefs.toArray()
  for (const p of prefs) {
    const items = (p.setup ?? []).filter((s) => s.label.trim() || s.value.trim()).map((s) => ({ key: s.label, value: s.value }))
    if (!items.length || (await t.exerciseMemos.get(p.exerciseId))) continue
    await t.exerciseMemos.put({ exerciseId: p.exerciseId, items, updatedAt: p.updatedAt || now })
    copied++
  }
  await t.meta.put({ key: MIGRATION_FLAGS.setupMemos, value: now, updatedAt: now })
  return copied
}

/** Everything schema v2 migrates. */
export async function migrateToV2(t: MigrationTables, now = Date.now()) {
  await migrateReverseFlySlots(t, now)
  await migrateSetupMemos(t, now)
}
