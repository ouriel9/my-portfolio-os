/**
 * Starting an activity on the phone's stopwatch now: the "+" sheet's Start and a planned activity's
 * Start on Today (3.2) share it. A type the watch records (Health Connect import on, or tennis with
 * Spotter's watch app) first asks where it is recorded: `needsSource` says when, and the "+" sheet
 * asks (`ActivitySheet` with `startSource`).
 */
import { useSettings } from '@/app/settings'
import { startActivity } from '@/core/activities'
import type { ActivityTypeId } from '@/core/types'
import { getWatchMetrics } from '@/native/watchMetrics'
import { useRecentActivities } from './hooks'
import { lastTennisChoice } from './lib/recent'

export function useStartNow() {
  const recent = useRecentActivities()
  const { healthConnectImport: hc, garminEnabled } = useSettings()
  const garmin = garminEnabled && getWatchMetrics().available
  /** The watch can record it: ask where before starting the phone's stopwatch. */
  const needsSource = (type: ActivityTypeId) => (hc.enabled && hc.auto.includes(type)) || (type === 'tennis' && garmin)
  /** Starts the live activity (tennis keeps the last match's variant and mode). */
  const start = async (type: ActivityTypeId, label?: string) => {
    const tennis = type === 'tennis' ? lastTennisChoice(recent ?? []) : null
    await startActivity({
      type,
      ...(label ? { label } : {}),
      ...(tennis?.variant ? { variant: tennis.variant } : {}),
      ...(tennis?.mode ? { mode: tennis.mode } : {}),
    })
  }
  return { needsSource, start, garmin }
}
