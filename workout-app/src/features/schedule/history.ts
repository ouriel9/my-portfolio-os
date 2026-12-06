/**
 * Plan history storage (schedule.ts `PlanHistory`), per program in the `meta` table
 * (device-local, not backed up). Written by schedule/data.ts; read by the Train tab and copied
 * by "Duplicate program". No program writes here, so programs/data.ts can import it.
 */
import { getMeta, setMeta } from '@/core/repo'
import { scheduleChangedKey, scheduleSinceKey, type PlanHistory } from './schedule'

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
