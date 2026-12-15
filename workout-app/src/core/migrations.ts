/**
 * One-time data migrations. Each one is idempotent: it records a flag in the `meta` table and
 * does nothing when the flag is already there. They run inside the Dexie schema upgrade that
 * introduced them (db.ts), so an install upgrades exactly once and a later "delete all data"
 * (which clears `meta` too) never re-runs them on data the lifter entered afterwards.
 *
 * Unit-tested in migrations.test.ts.
 */
import type { ExerciseMemo, ExercisePrefs, PlanItem, Program, StretchRoutine, WeekdayIndex, WeekPlanDay } from './types'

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

/* ───────────────────────── v4 (3.2): the weekly plan ───────────────────────── */

/** v4: stretch routines' weekday slots moved into the weekly plan. */
export const PLAN_FLAG = 'migration.v4.weekPlan'

type RoutineSlots = Pick<StretchRoutine, 'id' | 'role' | 'days' | 'hidden'>

/**
 * Pure: the weekly plan that holds every visible routine's weekday slots (3.2, requests §6). On a
 * day, warm-up routines come before the lifting workout (a lifting item marks its place) and the
 * others after it, each group in `routines` order (oldest first, as the Train tab listed them).
 * Days with no routine get no row. `id` makes the item ids (uid in the app, fixed in tests).
 */
export function planFromRoutines(routines: readonly RoutineSlots[], id: () => string, now: number): WeekPlanDay[] {
  const out: WeekPlanDay[] = []
  for (const weekday of [0, 1, 2, 3, 4, 5, 6] as WeekdayIndex[]) {
    const on = routines.filter((r) => !r.hidden && Array.isArray(r.days) && r.days.includes(weekday))
    if (!on.length) continue
    const warm = on.filter((r) => r.role === 'warm-up')
    const rest = on.filter((r) => r.role !== 'warm-up')
    const item = (r: RoutineSlots): PlanItem => ({ id: id(), kind: 'routine', routineId: r.id })
    out.push({
      weekday,
      items: [...warm.map(item), ...(warm.length ? [{ id: id(), kind: 'lifting' } as PlanItem] : []), ...rest.map(item)],
      updatedAt: now,
    })
  }
  return out
}

/** A routine without its old weekday slots (the plan holds them now). */
export function withoutDays<R extends { days?: unknown }>(r: R): R {
  if (!('days' in r)) return r
  const { days: _days, ...rest } = r
  return rest as R
}

export interface PlanTables {
  routines: MinTable<StretchRoutine>
  weekPlan: Pick<MinTable<WeekPlanDay>, 'put' | 'toArray'>
  meta: MinTable<MetaRow>
}

/**
 * v4: every routine's weekday slots move into the weekly plan, and the routines lose `days` (one
 * place for the plan). Lifting days stay on their programs. Idempotent (flag in `meta`); a weekday
 * that already has a plan row is left as it is. Returns the number of plan rows written.
 */
export async function migrateRoutineDaysToPlan(t: PlanTables, id: () => string, now = Date.now()): Promise<number> {
  if (await t.meta.get(PLAN_FLAG)) return 0
  const routines = await t.routines.toArray()
  const have = new Set((await t.weekPlan.toArray()).map((r) => r.weekday))
  const rows = planFromRoutines(routines, id, now).filter((r) => !have.has(r.weekday))
  for (const r of rows) await t.weekPlan.put(r)
  for (const r of routines) if ('days' in r) await t.routines.put(withoutDays(r))
  await t.meta.put({ key: PLAN_FLAG, value: now, updatedAt: now })
  return rows.length
}
