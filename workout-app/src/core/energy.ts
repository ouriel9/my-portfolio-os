/**
 * Energy-expenditure estimate for a strength session (MET method).
 *
 *   kcal = MET × bodyweight(kg) × hours
 *
 * MET values come from the 2024 Adult Compendium of Physical Activities
 * (resistance training: 3.5 MET light/moderate effort, up to 6.0 MET vigorous
 * effort). Session MET is interpolated by work DENSITY (working sets per
 * minute: long rests → 3.5, dense training → 6.0) plus a small bump when a
 * large share of the sets are lower-body (big muscle mass costs more).
 *
 * We report ACTIVE calories (net of resting metabolism: MET − 1), plus a ±25 %
 * band — indirect estimates of resistance training are only that accurate.
 * Bodyweight defaults to 75 kg when unknown (the UI then asks the user to log it).
 *
 * Active kcal is the one convention for every sum and comparison in the app (V3-SPEC X4). A
 * watch's number is NOT necessarily active: Garmin's activity calories include resting energy
 * [reported], so a device total is made active on read (`deviceActiveKcal`: total − 1 kcal per kg
 * per hour) and stored raw (`SessionMetrics.kcalTotal`).
 */
import { isLifting } from './kinds'
import type { SessionMetrics, Session } from './types'


export const MET_LIGHT = 3.5
export const MET_VIGOROUS = 6.0
export const DEFAULT_BODYWEIGHT_KG = 75

/** Working sets per minute that map to the light / vigorous ends. */
const DENSITY_LOW = 0.2
const DENSITY_HIGH = 0.8

export interface EnergyInput {
  durationMin: number
  workingSets: number
  bodyweightKg?: number | null
  /** 0..1 share of working sets that are lower-body (legs/glutes). */
  legShare?: number
}

export interface EnergyEstimate {
  /** Active (net) kcal — headline value. */
  kcal: number
  low: number
  high: number
  /** Total including resting metabolism. */
  totalKcal: number
  met: number
  /** True when the default bodyweight was used. */
  assumedBodyweight: boolean
}

export function sessionMET(durationMin: number, workingSets: number, legShare = 0): number {
  if (!(durationMin > 0)) return MET_LIGHT
  const density = workingSets / durationMin
  const f = Math.min(1, Math.max(0, (density - DENSITY_LOW) / (DENSITY_HIGH - DENSITY_LOW)))
  const met = MET_LIGHT + f * (MET_VIGOROUS - MET_LIGHT) + 0.4 * Math.min(1, Math.max(0, legShare))
  return Math.min(MET_VIGOROUS, Number(met.toFixed(2)))
}

export function estimateEnergy({ durationMin, workingSets, bodyweightKg, legShare = 0 }: EnergyInput): EnergyEstimate | null {
  if (!(durationMin >= 5) || !(workingSets > 0)) return null
  // Cap absurd durations (a session left open overnight).
  const minutes = Math.min(durationMin, 240)
  const kg = bodyweightKg && bodyweightKg > 25 ? bodyweightKg : DEFAULT_BODYWEIGHT_KG
  const met = sessionMET(minutes, workingSets, legShare)
  const hours = minutes / 60
  const active = (met - 1) * kg * hours
  const round5 = (v: number) => Math.round(v / 5) * 5
  return {
    kcal: round5(active),
    low: round5(active * 0.75),
    high: round5(active * 1.25),
    totalKcal: round5(met * kg * hours),
    met,
    assumedBodyweight: !(bodyweightKg && bodyweightKg > 25),
  }
}

/**
 * Convenience: estimate for a logged session. `groupOf` resolves an exercise's
 * muscle group (for the lower-body share); `bodyweightKg` is the session's or
 * the latest logged bodyweight.
 * v3 (V3-SPEC §4.5, §6.5):
 *  - `kind`: only a lifting session gets this estimate; any other kind returns null (stretch
 *    sessions get their own rule in phase 4, §9.3);
 *  - `excludeSec`: seconds of linked warm-up activities inside the session (`linkedWarmupSec`),
 *    removed from the duration so those minutes are not counted twice (once here, once as the
 *    activity). The density is then sets per lifting minute.
 */
export function estimateSessionEnergy(args: {
  startedAt: number
  endedAt: number | null
  sets: Array<{ done: boolean; kind: string; reps: number | null; durationSec?: number | null; exerciseId: string }>
  groupOf: (exerciseId: string) => string | undefined
  bodyweightKg?: number | null
  now?: number
  kind?: Session['kind']
  excludeSec?: number
}): EnergyEstimate | null {
  if (!isLifting({ kind: args.kind })) return null
  const working = args.sets.filter(
    (s) => s.done && s.kind !== 'warmup' && ((s.reps ?? 0) > 0 || (s.durationSec ?? 0) > 0),
  )
  if (!working.length) return null
  const legs = working.filter((s) => args.groupOf(s.exerciseId) === 'legs').length
  const wallMin = ((args.endedAt ?? args.now ?? Date.now()) - args.startedAt) / 60000
  const durationMin = Math.max(0, wallMin - Math.max(0, args.excludeSec ?? 0) / 60)
  return estimateEnergy({
    durationMin,
    workingSets: working.length,
    bodyweightKg: args.bodyweightKg,
    legShare: legs / working.length,
  })
}

/**
 * Seconds of a session's linked warm-up activities that fall INSIDE the session
 * ([act §4.10]): for each activity with `sessionId === session.id`, the overlap of its
 * [startedAt, endedAt] with the session's [startedAt, endedAt or now], capped at its moving time.
 * A warm-up logged before Start counts only for the part that overlaps (none).
 */
export function linkedWarmupSec(
  session: { id: string; startedAt: number; endedAt: number | null },
  activities: ReadonlyArray<{ sessionId?: string | null; startedAt: number; endedAt: number | null; durationSec: number }>,
  now = Date.now(),
): number {
  const end = session.endedAt ?? now
  let total = 0
  for (const a of activities) {
    if (a.sessionId !== session.id) continue
    const aEnd = a.endedAt ?? now
    const overlap = (Math.min(end, aEnd) - Math.max(session.startedAt, a.startedAt)) / 1000
    if (overlap > 0) total += Math.min(overlap, Math.max(0, a.durationSec))
  }
  return Math.round(total)
}

/**
 * A device's calories made ACTIVE (V3-SPEC X4): the source's active kcal when it states one
 * (Health Connect ActiveCaloriesBurned), else its total minus 1 kcal per kg per hour (resting
 * energy, the "− 1" of MET − 1), floored at 0. Null when the device gave no calories.
 */
export function deviceActiveKcal(
  metrics: Pick<SessionMetrics, 'kcalActive' | 'kcalTotal'> | undefined | null,
  bodyweightKg: number | null | undefined,
  durationSec: number,
): number | null {
  if (!metrics) return null
  if (metrics.kcalActive != null && Number.isFinite(metrics.kcalActive)) return Math.max(0, metrics.kcalActive)
  if (metrics.kcalTotal == null || !Number.isFinite(metrics.kcalTotal)) return null
  const kg = bodyweightKg && bodyweightKg > 25 ? bodyweightKg : DEFAULT_BODYWEIGHT_KG
  return Math.max(0, metrics.kcalTotal - kg * (Math.max(0, durationSec) / 3600))
}
