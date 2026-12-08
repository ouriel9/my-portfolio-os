/**
 * Plan history storage (schedule.ts `PlanHistory`), per program in the `meta` table
 * (device-local, not backed up). Written by schedule/data.ts; read by the Train tab and copied
 * by "Duplicate program". No program writes here, so programs/data.ts can import it.
 *
 * Also the active-program record (schedule.ts `ActiveRecord`, one `meta` row): which program is
 * the active one and since when, so the Train tab never judges a day against a program that was
 * not the plan then. programs/data.ts writes it wherever it makes a program active; the Train
 * tab stores it when it finds none, or one naming another program (`withActivation`).
 */
import { db } from '@/core/db'
import { deleteMeta, getMeta, getSettings, setMeta } from '@/core/repo'
import {
  ACTIVE_PROGRAM_KEY,
  scheduleChangedKey,
  scheduleSinceKey,
  withActivation,
  type ActiveRecord,
  type PlanHistory,
} from './schedule'

export type ChangedMap = Partial<Record<number, number>>

export const quiet = <T,>(p: Promise<T>) => p.catch(() => undefined)

/** A program's plan history (missing rows → no limit). */
export async function loadPlanHistory(programId: string): Promise<Required<PlanHistory>> {
  const [since, changed] = await Promise.all([
    getMeta<number>(scheduleSinceKey(programId)).catch(() => undefined),
    getMeta<ChangedMap>(scheduleChangedKey(programId)).catch(() => undefined),
  ])
  return {
    since: typeof since === 'number' ? since : null,
    changed: changed && typeof changed === 'object' ? changed : null,
  }
}

/** A duplicated program carries the same days, so it carries their history too. */
export async function copyPlanHistory(fromId: string, toId: string): Promise<void> {
  const { since, changed } = await loadPlanHistory(fromId)
  if (since != null) await quiet(setMeta(scheduleSinceKey(toId), since))
  if (changed && Object.keys(changed).length) await quiet(setMeta(scheduleChangedKey(toId), changed))
}

/* ───────────────────────── Active program ───────────────────────── */

/** The stored active-program record (null when there is none or it is malformed). */
export async function loadActiveRecord(): Promise<ActiveRecord | null> {
  const v = await getMeta<ActiveRecord>(ACTIVE_PROGRAM_KEY).catch(() => undefined)
  return v && typeof v === 'object' && typeof v.programId === 'string' && (v.since == null || typeof v.since === 'number')
    ? { programId: v.programId, since: v.since ?? null }
    : null
}

/**
 * Stores the record, or removes it (null). Inside a Dexie transaction it joins it (the caller's
 * scope must include `db.meta`).
 */
export function storeActiveRecord(record: ActiveRecord | null): Promise<void> {
  return record ? setMeta(ACTIVE_PROGRAM_KEY, record) : deleteMeta(ACTIVE_PROGRAM_KEY)
}

/**
 * What the Train tab judges the active program's past days by: its plan history, and no day
 * before it became the active program. `store`: a record to keep, outside the live query.
 */
export async function loadActiveHistory(
  programId: string,
  now: number,
): Promise<{ history: PlanHistory; store: ActiveRecord | null }> {
  const [history, record] = await Promise.all([loadPlanHistory(programId), loadActiveRecord()])
  return withActivation(history, record, programId, now)
}

/**
 * Keeps the record the Train tab found missing or out of date (never inside a live query), unless
 * the active program has changed since that read, or a record for it has been written since.
 */
export async function keepActiveRecord(record: ActiveRecord): Promise<void> {
  await quiet(
    db.transaction('rw', db.settings, db.meta, async () => {
      const [settings, stored] = await Promise.all([getSettings(), loadActiveRecord()])
      if (settings.activeProgramId !== record.programId || stored?.programId === record.programId) return
      await storeActiveRecord(record)
    }),
  )
}
