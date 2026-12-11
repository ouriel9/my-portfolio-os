import Dexie, { type EntityTable, type Table } from 'dexie'
import { migrateToV2, type MetaRow } from './migrations'
import type {
  Activity,
  BodyweightEntry,
  ExerciseDef,
  ExerciseMemo,
  ExercisePrefs,
  HeartRateSeries,
  Program,
  Session,
  Settings,
  StretchRoutine,
  WorkoutSet,
} from './types'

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
  /** v2: the lifter's own key/value notes per exercise ("גובה פולי: 14"). */
  exerciseMemos!: EntityTable<ExerciseMemo, 'exerciseId'>
  /** v2: small key/value store: migration flags, the focus-mode cursor (`focusStateKey`). */
  meta!: EntityTable<MetaRow, 'key'>
  /** v3 (c): non-lifting activities. Write through `@/core/activities`. */
  activities!: EntityTable<Activity, 'id'>
  /** v3 (b): 1 Hz heart-rate series, one row per (owner, segment). Write through `@/core/heartRateStore`. */
  heartRate!: Table<HeartRateSeries, [string, number]>
  /** v3 (d): stretch routines, independent of programs (phase 4 fills it). */
  routines!: EntityTable<StretchRoutine, 'id'>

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
    // v2: exercise memos + meta (key/value). Upgrade: face-pull slots → cable reverse fly,
    // setup memory copied into memos (core/migrations.ts; flags in meta).
    this.version(2)
      .stores({
        exerciseMemos: 'exerciseId',
        meta: 'key',
      })
      .upgrade((tx) =>
        migrateToV2({
          programs: tx.table('programs'),
          meta: tx.table('meta'),
          exercisePrefs: tx.table('exercisePrefs'),
          exerciseMemos: tx.table('exerciseMemos'),
        }),
      )
    // v3 (V3-SPEC X1, §4.3): ONE block for areas b, c and d. No upgrade(): the new tables start
    // empty and the old ones are untouched. Later phases add no version unless they need an index.
    //  - `&externalKey` is unique, and IndexedDB leaves a row without the key path out of the
    //    index, so manual entries never collide. Omit the field, never store null.
    //  - The live activity (endedAt == null) is found by scan: IndexedDB cannot index null.
    //  - Session.kind / metrics / effort / afterSessionId and WorkoutSet.side / startedAt need
    //    no index (filtered in JS).
    this.version(3).stores({
      activities: 'id, startedAt, type, sessionId, &externalKey',
      heartRate: '[ownerId+segment], ownerId',
      routines: 'id',
    })
  }
}

export const db = new FormaDB()

/* ───────────────────────── Opening ───────────────────────── */

/**
 * Why the database could not be opened:
 *  - `blocked`: the browser refuses storage for this site (private browsing, site data blocked,
 *    no IndexedDB at all);
 *  - `timeout`: no answer in time (another tab holds an upgrade, a stuck browser);
 *  - `failed`: anything else (disk full, a damaged or newer database).
 */
export type DbOpenFailure = 'blocked' | 'timeout' | 'failed'
export type DbOpenResult = { ok: true } | { ok: false; reason: DbOpenFailure; error?: unknown }

const BLOCKED_NAMES = new Set(['SecurityError', 'InvalidStateError', 'MissingAPIError', 'NotAllowedError', 'NotSupportedError'])

/** Maps an open() error (Dexie wraps the browser's DOMException in `inner`) to a reason. */
export function dbOpenFailure(error: unknown): DbOpenFailure {
  const names: string[] = []
  let e: unknown = error
  for (let i = 0; i < 4 && e && typeof e === 'object'; i++) {
    const name = (e as { name?: unknown }).name
    if (typeof name === 'string') names.push(name)
    e = (e as { inner?: unknown }).inner
  }
  return names.some((n) => BLOCKED_NAMES.has(n)) ? 'blocked' : 'failed'
}

/**
 * Opens the database before the app renders. Never throws; resolves with a reason when
 * IndexedDB is missing, refuses (private mode, blocked site data) or fails. The open itself
 * keeps going after `timeoutMs`: `whenOpen` resolves if it succeeds late.
 */
export function openDatabase(d: FormaDB = db, timeoutMs = 3000): { first: Promise<DbOpenResult>; whenOpen: Promise<DbOpenResult> } {
  const whenOpen: Promise<DbOpenResult> = (async () => {
    try {
      if (typeof indexedDB === 'undefined' || !indexedDB) return { ok: false, reason: 'blocked' } as const
      await d.open()
      return { ok: true } as const
    } catch (error) {
      return { ok: false, reason: dbOpenFailure(error), error } as const
    }
  })()
  const first = Promise.race([
    whenOpen,
    new Promise<DbOpenResult>((resolve) => setTimeout(() => resolve({ ok: false, reason: 'timeout' }), timeoutMs)),
  ])
  return { first, whenOpen }
}
