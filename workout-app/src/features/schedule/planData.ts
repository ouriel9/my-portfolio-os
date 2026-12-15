/**
 * The weekly plan and one-off dates in Dexie (3.2, requests §6): reads (one live query) and writes.
 * The lifting workout of a weekday is the program's (schedule/data.ts `updateSchedule`), so a
 * weekly edit that adds, swaps or removes lifting writes both: the program's fixed day and the
 * plan row with the lifting item's place. Writes run one after another (a quick run of taps never
 * writes a stale copy over a newer one).
 */
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { uid } from '@/core/id'
import type { DayPlan, ID, PlanItem, WeekdayIndex, WeekdayPlan, WeekPlanDay } from '@/core/types'
import { updateSchedule } from './data'
import { planDays, withDay } from './schedule'
import type { PlanSource } from './plan'

export { uid as planItemId }

let chain: Promise<unknown> = Promise.resolve()
function serial<T>(fn: () => Promise<T>): Promise<T> {
  const run = chain.then(fn)
  chain = run.catch(() => undefined)
  return run
}

/** The weekly plan rows and the dates with their own list (a few rows), as one `PlanSource` (routines apart). */
export async function loadPlan(): Promise<Required<Pick<PlanSource, 'week' | 'dates'>>> {
  const [week, dayRows] = await Promise.all([db.weekPlan.toArray(), db.dayPlans.toArray()])
  return { week, dates: Object.fromEntries(dayRows.map((r) => [r.day, r])) }
}

/** The plan, live (undefined while loading). */
export function usePlan(): Required<Pick<PlanSource, 'week' | 'dates'>> | undefined {
  return useLiveQuery(() => loadPlan(), [])
}

/** A weekday's items (lifting position included); an empty list removes the row. */
export function saveWeekday(weekday: WeekdayIndex, items: PlanItem[]): Promise<void> {
  return serial(async () => {
    if (!items.length) await db.weekPlan.delete(weekday)
    else await db.weekPlan.put({ weekday, items, updatedAt: Date.now() } satisfies WeekPlanDay)
  })
}

/**
 * A weekday's whole list: the plan row and, when the lifting workout changed, the program's fixed
 * day (null = no lifting that weekday). `programId` null: no program (no lifting to save).
 */
export async function saveWeekdayWithLifting(
  programId: ID | null,
  weekday: WeekdayIndex,
  items: PlanItem[],
  workoutId: ID | null,
  before: ID | null,
): Promise<void> {
  if (programId && workoutId !== before) {
    await updateSchedule(programId, (s) => (s.mode === 'weekdays' ? { ...s, days: withDay(planDays(s) as WeekdayPlan, weekday, workoutId) } : s))
  }
  await saveWeekday(weekday, items)
}

/** A date's own list (null = back to the weekly plan). */
export function saveDate(day: string, items: DayPlan['items'] | null): Promise<void> {
  return serial(async () => {
    if (!items) await db.dayPlans.delete(day)
    else await db.dayPlans.put({ day, items, updatedAt: Date.now() } satisfies DayPlan)
  })
}
