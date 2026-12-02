/**
 * Program writes for the editors. Every write is a whole-document put through
 * repo.saveProgram, done as read → modify → write inside one Dexie transaction
 * and serialized in a queue, so quick successive edits (stepper auto-repeat,
 * drag reorder) never overwrite each other with a stale copy.
 * Editing a program never touches sessions or sets.
 */
import { db } from '@/core/db'
import { createProgram, duplicateProgram, getSettings, saveProgram, updateSettings } from '@/core/repo'
import type { Program } from '@/core/types'
import { setSettings } from '@/app/settings'
import { getLocale } from '@/i18n'
import { toastError } from '@/ui/Toaster'
import { localizeProgram } from './localize'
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

export function setActiveProgram(pid: string) {
  return setSettings({ activeProgramId: pid })
}

/**
 * Soft delete: the program is archived (hidden from every list, kept with its
 * workouts, slots, targets and notes) so an undo toast can bring it back.
 * When it was the active program, "active" moves to the most recently edited
 * other program. Returns what `restoreProgram` needs, or null if there was
 * nothing to delete.
 */
export async function archiveProgram(pid: string): Promise<{ wasActive: boolean } | null> {
  return db.transaction('rw', db.programs, db.settings, async () => {
    const p = await db.programs.get(pid)
    if (!p || p.archived) return null
    await db.programs.put({ ...p, archived: true })
    const wasActive = (await getSettings()).activeProgramId === pid
    if (wasActive) {
      const other = await db.programs
        .orderBy('updatedAt')
        .reverse()
        .filter((x) => !x.archived && x.id !== pid)
        .first()
      await updateSettings({ activeProgramId: other?.id ?? null })
    }
    return { wasActive }
  })
}

/** Undo of `archiveProgram`: un-archives it and, if it was active, makes it active again. */
export async function restoreProgram(pid: string, makeActive: boolean): Promise<void> {
  await db.transaction('rw', db.programs, db.settings, async () => {
    const p = await db.programs.get(pid)
    if (!p) return
    const { archived: _archived, ...rest } = p
    await db.programs.put(rest)
    if (makeActive) await updateSettings({ activeProgramId: pid })
  })
}

/**
 * Duplicate a program as the user sees it: `shown` is the program with template
 * texts in the current language (localize.ts), so the copy is named and
 * written in that language instead of the language it was installed in.
 */
export async function duplicateProgramAsShown(shown: Program, suffix: string): Promise<Program | null> {
  const copy = await duplicateProgram(shown.id, suffix)
  if (!copy) return null
  const name = `${shown.name} ${suffix}`.trim()
  const localized = localizeProgram(copy, getLocale())
  if (localized === copy && name === copy.name) return copy
  return (await updateProgram(copy.id, (p) => ({ ...localizeProgram(p, getLocale()), name }))) ?? copy
}
