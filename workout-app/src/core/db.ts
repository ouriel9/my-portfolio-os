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
