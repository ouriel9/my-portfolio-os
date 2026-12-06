/**
 * Schedule writes. The schedule lives on the program (`Program.schedule`) and is saved through
 * the program editor's serialized save path (programs/data.ts updateProgram), so a quick run of
 * taps on day chips never overwrites itself with a stale copy.
 *
 * Plan history (schedule.ts `PlanHistory`) is kept per program in the `meta` table
 * (device-local, not backed up), so a day is never judged "missed" against a plan it did not
 * have:
 *  - `schedule.since:<id>` — when the fixed days were switched on (rotation → fixed days). Only
 *    that moves it: picking a day, a quick fill or an undo keep the week's history.
 *  - `schedule.changed:<id>` — per weekday, when its workout last changed (a day chip pick or a
 *    quick fill, only for the weekdays that really changed). An undo puts back the map it had.
 * Reminder edits move neither.
 */
import { db } from '@/core/db'
import { deleteMeta, getMeta, setMeta } from '@/core/repo'
import type { Program, ProgramSchedule } from '@/core/types'
import { updateProgram } from '@/features/programs/data'
import { loadPlanHistory, quiet, type ChangedMap } from './history'
import { changedWeekdays, scheduleChangedKey, scheduleOf, scheduleSinceKey } from './schedule'

export { copyPlanHistory, loadPlanHistory } from './history'
export { scheduleChangedKey, scheduleSinceKey }

// Schedule saves and their history writes run one after another (a snapshot for an undo never
// reads the history of a save still in flight).
let chain: Promise<unknown> = Promise.resolve()
function serial<T>(fn: () => Promise<T>): Promise<T> {
  const run = chain.then(fn)
  chain = run.catch(() => undefined)
  return run
}

/**
 * Applies `fn` to the latest stored schedule. `planStarts`: the fixed days are being switched
 * on (moves `since`, clears the per-day history); otherwise the weekdays whose workout changed
 * get today's time in `changed`.
 */
export function updateSchedule(
  programId: string,
  fn: (schedule: ProgramSchedule, program: Program) => ProgramSchedule,
  opts: { planStarts?: boolean } = {},
): Promise<Program | null> {
  return serial(async () => {
    const seen: { before?: ProgramSchedule } = {}
    const saved = await updateProgram(programId, (p) => {
      const before = scheduleOf(p)
      seen.before = before
      return { ...p, schedule: fn(before, p) }
    })
    const before = seen.before
    if (!saved || !before) return saved
    const after = scheduleOf(saved)
    const now = Date.now()
    if (opts.planStarts && after.mode === 'weekdays') {
      await quiet(setMeta(scheduleSinceKey(programId), now))
      await quiet(deleteMeta(scheduleChangedKey(programId)))
    } else if (before.mode === 'weekdays' && after.mode === 'weekdays') {
      const days = changedWeekdays(before, after)
      if (days.length) {
        const map: ChangedMap = { ...((await getMeta<ChangedMap>(scheduleChangedKey(programId)).catch(() => undefined)) ?? {}) }
        for (const d of days) map[d] = now
        await quiet(setMeta(scheduleChangedKey(programId), map))
      }
    }
    return saved
  })
}

/** What an undo needs: the schedule and its per-day history as they are now. */
export interface ScheduleSnapshot {
  schedule: ProgramSchedule
  changed: ChangedMap | null
}

/**
 * Call it BEFORE the change it undoes (the queue runs in call order): it reads the stored
 * schedule and history once every earlier save has landed.
 */
export function snapshotSchedule(programId: string): Promise<ScheduleSnapshot> {
  return serial(async () => {
    const [program, history] = await Promise.all([db.programs.get(programId), loadPlanHistory(programId)])
    return { schedule: scheduleOf(program), changed: history.changed }
  })
}

/** Undo: the schedule and its per-day history back as they were (`since` is left alone). */
export function restoreSchedule(programId: string, snap: ScheduleSnapshot): Promise<Program | null> {
  return serial(async () => {
    const saved = await updateProgram(programId, (p) => ({ ...p, schedule: snap.schedule }))
    if (!saved) return saved
    if (snap.changed && Object.keys(snap.changed).length) await quiet(setMeta(scheduleChangedKey(programId), snap.changed))
    else await quiet(deleteMeta(scheduleChangedKey(programId)))
    return saved
  })
}
