/**
 * The live-workout screen the lifter chose (Settings.defaultStartMode): focus mode (default) or
 * the classic list. Every "Start workout" / "Resume" action navigates here.
 */
import { getSettings } from '@/core/repo'
import { liveWorkoutRoute } from './routes'
import { useSettings } from './settings'

export function useLiveWorkoutRoute(): string {
  return liveWorkoutRoute(useSettings().defaultStartMode)
}

/**
 * The same route read from the stored setting at the moment of use. A start in the first moments
 * after launch must not land on the focus screen (the hook's default before Dexie answers) when the
 * lifter chose the classic list.
 */
export async function liveWorkoutRouteNow(): Promise<string> {
  return liveWorkoutRoute((await getSettings()).defaultStartMode)
}
