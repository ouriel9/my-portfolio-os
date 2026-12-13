/**
 * 3.1.0 (V3-SPEC §18): the effort from heart rate of activities, read live from their stored series
 * (table `heartRate`) and the profile. Worked out on read, never stored: a corrected profile value
 * changes every entry at once. Only the entries asked for are read (a History chunk, one week…).
 */
import { useMemo } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { useSettings } from '@/app/settings'
import { db } from '@/core/db'
import { hrEffort, hrEffortApplies, type HrEffortResult } from '@/core/hrEffort'
import { combinedHeartRate } from '@/core/importMap'
import type { Activity, HeartRateSeries } from '@/core/types'

type EffortSource = Pick<Activity, 'id' | 'type' | 'label' | 'startedAt' | 'endedAt' | 'durationSec' | 'metrics'>

/**
 * The heart-rate effort of each finished activity that has a series, by id (an activity without a
 * series, or a Garmin Strength record, `hrEffortApplies`, is absent). Undefined while loading.
 */
export function useHrEfforts(activities: readonly EffortSource[] | null | undefined): Map<string, HrEffortResult> | undefined {
  const { profile } = useSettings()
  const ids = useMemo(() => [...new Set((activities ?? []).filter((a) => a.endedAt != null && hrEffortApplies(a)).map((a) => a.id))].sort(), [activities])
  const key = ids.join(',')
  const rows = useLiveQuery(async () => (ids.length ? db.heartRate.where('ownerId').anyOf(ids).toArray() : []), [key])
  return useMemo(() => {
    if (!activities || !rows) return undefined
    const byOwner = new Map<string, HeartRateSeries[]>()
    for (const r of rows) {
      const list = byOwner.get(r.ownerId)
      if (list) list.push(r)
      else byOwner.set(r.ownerId, [r])
    }
    const out = new Map<string, HrEffortResult>()
    for (const a of activities) {
      const series = byOwner.get(a.id)
      if (!series || a.endedAt == null || out.has(a.id) || !hrEffortApplies(a)) continue
      const hr = combinedHeartRate(series)
      out.set(a.id, hrEffort({ bpm: hr?.bpm, durationSec: a.durationSec, profile, at: a.startedAt, measuredRest: a.metrics?.hrRest }))
    }
    return out
  }, [activities, rows, profile])
}

/** One activity's heart-rate effort: null without a series, undefined while loading. */
export function useHrEffort(activity: EffortSource | null | undefined): HrEffortResult | null | undefined {
  const list = useMemo(() => (activity ? [activity] : []), [activity])
  const map = useHrEfforts(list)
  if (!activity) return null
  return map === undefined ? undefined : (map.get(activity.id) ?? null)
}
