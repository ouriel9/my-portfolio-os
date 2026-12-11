/**
 * v3 live queries for the activity screens (§10.1 rows 2–5, 12). Pure logic lives in ./lib; these
 * only read Dexie.
 */
import { useEffect, useMemo, useState } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { getActivity, getLiveActivity, getLiveState, type LiveActivityState } from '@/core/activities'
import type { EnergyContext } from '@/core/activityEnergy'
import { db } from '@/core/db'
import type { Activity, Session } from '@/core/types'
import { useSettings } from '@/app/settings'
import { makeBodyweightAt } from '@/features/progress/lib/bodyweight'
import { findLinkableSession, linkWindowEndsAt } from './lib/link'

/** One activity (undefined while loading, null when it does not exist). */
export function useActivity(id: string | undefined): Activity | null | undefined {
  return useLiveQuery(async () => (id ? ((await getActivity(id)) ?? null) : null), [id])
}

/** The live phone-timer activity with its pauses (null when none). */
export function useLiveActivity(): { activity: Activity; state: LiveActivityState } | null | undefined {
  return useLiveQuery(async () => {
    const activity = await getLiveActivity()
    return activity ? { activity, state: await getLiveState(activity.id) } : null
  }, [])
}

/** Recent activities (the last `days` days, oldest first): picker chips, the tennis preselect, the stale prompt's suggestion. */
export function useRecentActivities(days = 180): Activity[] | undefined {
  const since = useMemo(() => Date.now() - days * 86_400_000, [days])
  return useLiveQuery(() => db.activities.where('startedAt').aboveOrEqual(since).toArray(), [since])
}

/**
 * The energy context for an activity: the logged bodyweight for its day (else the default, flagged
 * "assumed") and the profile (Settings › Profile).
 */
export function useEnergyContext(): ((a: Pick<Activity, 'startedAt'>) => EnergyContext) | undefined {
  const settings = useSettings()
  const bodyweights = useLiveQuery(() => db.bodyweights.orderBy('day').toArray(), [])
  return useMemo(() => {
    if (!bodyweights) return undefined
    const bwAt = makeBodyweightAt(bodyweights)
    return (a) => ({ bodyweightKg: bwAt(a.startedAt), profile: settings.profile })
  }, [bodyweights, settings.profile])
}

/**
 * The lifting session "Part of today's workout" would link to (live, or ended in the last 2 h).
 * Re-read when a finished session's 2-hour window runs out, so a form left open past it stops
 * offering the link (the live query alone only wakes on database changes).
 */
export function useLinkableSession(): Session | null | undefined {
  const [expired, setExpired] = useState(0)
  const found = useLiveQuery(() => findLinkableSession(), [expired])
  const until = linkWindowEndsAt(found)
  useEffect(() => {
    if (until == null) return
    const id = window.setTimeout(() => setExpired((n) => n + 1), Math.max(0, until - Date.now()) + 250)
    return () => window.clearTimeout(id)
  }, [until])
  return found
}
