/**
 * v3 (d): access to the `routines` table (stretch routines, V3-SPEC X10, §4.1). Phase 1 lands the
 * table and these plain helpers only. Seeding the bundled templates, hiding (never deleting) a
 * bundled routine, and the weekday slots are phase 4.
 *
 * Routines never enter `program.workouts`: nothing here reads or writes `programs`
 * (core/contracts.test.ts guards it).
 */
import { db, type FormaDB } from './db'
import type { ID, StretchRoutine } from './types'

/** Every routine, oldest first (hidden ones included; the caller filters). */
export async function getRoutines(d: FormaDB = db): Promise<StretchRoutine[]> {
  const rows = await d.routines.toArray()
  return rows.sort((a, b) => a.createdAt - b.createdAt)
}

export async function getRoutine(id: ID, d: FormaDB = db): Promise<StretchRoutine | undefined> {
  return d.routines.get(id)
}

/** Stores (or replaces) a routine, bumping `updatedAt`. */
export async function saveRoutine(r: StretchRoutine, d: FormaDB = db, now = Date.now()): Promise<StretchRoutine> {
  const row = { ...r, updatedAt: now }
  await d.routines.put(row)
  return row
}

/** Deletes a routine the lifter made. Phase 4 hides bundled ones instead (`hidden: true`). */
export async function deleteRoutine(id: ID, d: FormaDB = db) {
  await d.routines.delete(id)
}
