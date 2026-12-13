/**
 * The week card's two numbers that follow a setting or a device, kept out of the component so a
 * test can read them:
 *  - hard sets per muscle, from the work map's lists when `settings.volumeFromWorkMap` is on
 *    (V3-SPEC X7, §8.4), today's lists otherwise;
 *  - a finished workout's active kcal: the device's (Garmin's without the resting share, decision
 *    17) when it sent any, else the estimate, exactly as History's row, page and sheet read it.
 */
import { setsPerMuscle } from '@/core/stats'
import type { Activity, ExerciseDef, Session, WorkoutSet } from '@/core/types'
import { withWorkMapLists } from '@/data/anatomy'
import { deviceEnergy } from '@/features/history/lib/deviceEnergy'
import { sessionEnergy } from '../data'
import { muscleRows } from './weeks'

type Lookup = (exerciseId: string) => ExerciseDef | undefined

export function weekMuscleRows(sets: WorkoutSet[], lookup: Lookup, volumeFromWorkMap: boolean | undefined) {
  return muscleRows(setsPerMuscle(sets, volumeFromWorkMap ? withWorkMapLists(lookup) : lookup))
}

export function workoutKcal(
  session: Session,
  sets: WorkoutSet[],
  groupOf: (exerciseId: string) => string | undefined,
  bwAt: (t: number) => number | null,
  linked: ReadonlyArray<Pick<Activity, 'sessionId' | 'startedAt' | 'endedAt' | 'durationSec'>> = [],
): number {
  const kg = session.bodyweightKg ?? bwAt(session.startedAt)
  return deviceEnergy(session, kg)?.active ?? sessionEnergy(session, sets, groupOf, bwAt, linked)?.kcal ?? 0
}
