/**
 * The live-workout screen the lifter chose (Settings.defaultStartMode): focus mode (default) or
 * the classic list. Every "Start workout" / "Resume" action navigates here.
 */
import { liveWorkoutRoute } from './routes'
import { useSettings } from './settings'

export function useLiveWorkoutRoute(): string {
  return liveWorkoutRoute(useSettings().defaultStartMode)
}
