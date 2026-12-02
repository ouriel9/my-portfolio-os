/**
 * Program writes for the editors. Every write is a whole-document put through
 * repo.saveProgram, done as read → modify → write inside one Dexie transaction
 * and serialized in a queue, so quick successive edits (stepper auto-repeat,
 * drag reorder) never overwrite each other with a stale copy.
 * Editing a program never touches sessions or sets.
 */
import { db } from '@/core/db'
import { createProgram, saveProgram } from '@/core/repo'
import type { Program } from '@/core/types'
import { setSettings } from '@/app/settings'
import { getLocale } from '@/i18n'
import { toastError } from '@/ui/Toaster'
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
