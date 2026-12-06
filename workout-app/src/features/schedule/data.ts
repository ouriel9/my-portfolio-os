/**
 * Schedule writes. The schedule lives on the program (`Program.schedule`) and is saved through
 * the program editor's serialized save path (programs/data.ts updateProgram), so a quick run of
 * taps on day chips never overwrites itself with a stale copy.
 *
 * `since` — when the training days last changed — is kept per program in the `meta` table
 * (device-local, not backed up). It keeps days before the plan existed from being reported as
 * missed (schedule.ts missedWorkout / scheduleWeek). Reminder edits do not move it.
 */
import { setMeta } from '@/core/repo'
import type { Program, ProgramSchedule } from '@/core/types'
import { updateProgram } from '@/features/programs/data'
import { scheduleOf } from './schedule'

export const scheduleSinceKey = (programId: string) => `schedule.since:${programId}`

/** Applies `fn` to the latest stored schedule. `daysChanged`: the training days changed (moves `since`). */
export async function updateSchedule(
  programId: string,
  fn: (schedule: ProgramSchedule, program: Program) => ProgramSchedule,
  opts: { daysChanged?: boolean } = {},
): Promise<Program | null> {
  const saved = await updateProgram(programId, (p) => {
    const next = fn(scheduleOf(p), p)
    return { ...p, schedule: next }
  })
  if (saved && opts.daysChanged) await setMeta(scheduleSinceKey(programId), Date.now()).catch(() => undefined)
  return saved
}
