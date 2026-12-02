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
 * We report ACTIVE calories (net of resting metabolism: MET − 1), which is what
 * sports watches show, plus a ±25 % band — indirect estimates of resistance
 * training are only that accurate. Bodyweight defaults to 75 kg when unknown
 * (the UI then asks the user to log it).
 */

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
 */
export function estimateSessionEnergy(args: {
  startedAt: number
  endedAt: number | null
  sets: Array<{ done: boolean; kind: string; reps: number | null; durationSec?: number | null; exerciseId: string }>
  groupOf: (exerciseId: string) => string | undefined
  bodyweightKg?: number | null
  now?: number
}): EnergyEstimate | null {
  const working = args.sets.filter(
    (s) => s.done && s.kind !== 'warmup' && ((s.reps ?? 0) > 0 || (s.durationSec ?? 0) > 0),
  )
  if (!working.length) return null
  const legs = working.filter((s) => args.groupOf(s.exerciseId) === 'legs').length
  const durationMin = ((args.endedAt ?? args.now ?? Date.now()) - args.startedAt) / 60000
  return estimateEnergy({
    durationMin,
    workingSets: working.length,
    bodyweightKg: args.bodyweightKg,
    legShare: legs / working.length,
  })
}
