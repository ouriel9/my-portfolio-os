/**
 * The week card's two numbers that follow a setting or a device, kept out of the component so a
 * test can read them:
 *  - hard sets per muscle, from the work map's lists when `settings.volumeFromWorkMap` is on
 *    (V3-SPEC X7, §8.4), today's lists otherwise;
 *  - a finished workout's active kcal: the device's (Garmin's without the resting share, decision
 *    17) when it sent any, else the estimate, exactly as History's row, page and sheet read it.
 *    The watch measures the whole workout, so a linked warm-up inside it would count twice (once
 *    in Garmin's number, once as its own activity): the device's kcal lose those minutes' share,
 *    as the estimate loses the minutes (§6.5, DECISIONS D73).
 */
import { linkedWarmupSec } from '@/core/energy'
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
  const device = deviceEnergy(session, kg)?.active
  if (device != null) return withoutWarmups(device, session, linked)
  return sessionEnergy(session, sets, groupOf, bwAt, linked)?.kcal ?? 0
}

/** The device's kcal without the time share of the linked warm-ups inside the workout (D73). */
function withoutWarmups(
  kcal: number,
  session: Session,
  linked: ReadonlyArray<Pick<Activity, 'sessionId' | 'startedAt' | 'endedAt' | 'durationSec'>>,
): number {
  const wallSec = session.endedAt != null ? (session.endedAt - session.startedAt) / 1000 : 0
  if (!linked.length || wallSec <= 0) return kcal
  const warmSec = Math.min(wallSec, linkedWarmupSec(session, linked, session.endedAt ?? undefined))
  return warmSec > 0 ? Math.round((kcal * (wallSec - warmSec)) / wallSec) : kcal
}
