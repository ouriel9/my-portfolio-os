/**
 * Program writes for the editors. Every write is a whole-document put through
 * repo.saveProgram, done as read → modify → write inside one Dexie transaction
 * and serialized in a queue, so quick successive edits (stepper auto-repeat,
 * drag reorder) never overwrite each other with a stale copy.
 * Editing a program never touches sessions or sets.
 */
import { db } from '@/core/db'
import { createProgram, duplicateProgram, getSettings, saveProgram, updateSettings } from '@/core/repo'
import type { ID, Program } from '@/core/types'
import { setSettings } from '@/app/settings'
import { getLocale } from '@/i18n'
import { toastError } from '@/ui/Toaster'
import { copyPlanHistory, loadActiveRecord, storeActiveRecord } from '@/features/schedule/history'
import { remapSchedule, type ActiveRecord } from '@/features/schedule/schedule'
import { blankWorkouts } from './model'
import { programStrings } from './strings'

let queue: Promise<unknown> = Promise.resolve()

/** Apply `fn` to the latest stored copy of the program and save it. Returns the saved program (or null). */
export function updateProgram(pid: string, fn: (p: Program) => Program | null | undefined): Promise<Program | null> {
  const run = queue.then(() =>
    db.transaction('rw', db.programs, async () => {
      const current = await db.programs.get(pid)
      if (!current) return null
      const next = fn(current)
      if (!next || next === current) return current
      await saveProgram(next)
      return next
    }),
  )
  queue = run.catch(() => undefined)
  return run.catch((err) => {
    console.error('updateProgram', err)
    toastError(programStrings[getLocale()].saveError)
    return null
  })
}

export async function createBlankProgram(name: string, workoutCount: number): Promise<Program> {
  return createProgram(name.trim() || programStrings[getLocale()].defaultProgramName, blankWorkouts(workoutCount))
}

/**
 * "Duplicate program" with its fixed days: `repo.duplicateProgram` gives every workout a new id
 * (same order), so the copy's `schedule.days` are mapped onto them, and the copy carries the
 * plan history of the same days (schedule/history.ts). Without it every training day of the
 * copy would point at a workout it does not have (a "deleted workout" rest day).
 */
export async function duplicateProgramKeepingDays(pid: string, nameSuffix: string): Promise<Program | null> {
  const src = await db.programs.get(pid)
  const copy = await duplicateProgram(pid, nameSuffix)
  if (!copy || !src) return copy
  const idMap = new Map<ID, ID>(src.workouts.map((w, i) => [w.id, copy.workouts[i]?.id ?? w.id]))
  await copyPlanHistory(pid, copy.id)
  if (copy.schedule?.mode !== 'weekdays') return copy
  // A no-op once repo.duplicateProgram remaps the days itself (docs/v2-requests/schedule.md):
  // ids already mapped are not source ids, so they pass through unchanged.
  return (await updateProgram(copy.id, (p) => ({ ...p, schedule: remapSchedule(p.schedule, idMap) }))) ?? copy
}

/**
 * Makes `pid` the active program, recording when (schedule/history.ts): the Train tab judges no
 * day before it against this program's fixed days. One transaction, so the Train tab never sees
 * the new program with the old record.
 */
export function setActiveProgram(pid: string): Promise<void> {
  return db.transaction('rw', db.settings, db.meta, async () => {
    if ((await getSettings()).activeProgramId !== pid) await storeActiveRecord({ programId: pid, since: Date.now() })
    await setSettings({ activeProgramId: pid })
  })
}

/**
 * Soft delete: the program is archived (hidden from every list, kept with its
 * workouts, slots, targets and notes) so an undo toast can bring it back.
 * When it was the active program, "active" moves to the most recently edited
 * other program (recorded as active from now, like `setActiveProgram`).
 * Returns what `restoreProgram` needs, or null if there was nothing to delete.
 */
export async function archiveProgram(pid: string): Promise<{ wasActive: boolean; activeRecord: ActiveRecord | null } | null> {
  return db.transaction('rw', db.programs, db.settings, db.meta, async () => {
    const p = await db.programs.get(pid)
    if (!p || p.archived) return null
    await db.programs.put({ ...p, archived: true })
    const wasActive = (await getSettings()).activeProgramId === pid
    const activeRecord = wasActive ? await loadActiveRecord() : null
    if (wasActive) {
      const other = await db.programs
        .orderBy('updatedAt')
        .reverse()
        .filter((x) => !x.archived && x.id !== pid)
        .first()
      await updateSettings({ activeProgramId: other?.id ?? null })
      if (other) await storeActiveRecord({ programId: other.id, since: Date.now() })
    }
    return { wasActive, activeRecord }
  })
}

/**
 * Undo of `archiveProgram`: un-archives it and, if it was active, makes it active again and puts
 * back the active-program record as it was (`activeRecord` from `archiveProgram`), as if it
 * never left: the days it was active before the archive are judged as they were.
 */
export async function restoreProgram(pid: string, makeActive: boolean, activeRecord: ActiveRecord | null = null): Promise<void> {
  await db.transaction('rw', db.programs, db.settings, db.meta, async () => {
    const p = await db.programs.get(pid)
    if (!p) return
    const { archived: _archived, ...rest } = p
    await db.programs.put(rest)
    if (!makeActive) return
    await updateSettings({ activeProgramId: pid })
    await storeActiveRecord(activeRecord)
  })
}
