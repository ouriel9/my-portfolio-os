/**
 * Energy of a stretch session (V3-SPEC §9.3): net kcal = (MET - 1) x kg x hours with a +-35 % band.
 * MET 2.3 for stretching and mobility (Compendium "stretching, mild"); the pre-tennis warm-up uses
 * "other: moderate", 4.5 [design], until a verified code replaces it. Active (net) kcal, the one
 * convention of the app (V3-SPEC X4).
 */
import { DEFAULT_BODYWEIGHT_KG } from '@/core/energy'
import type { StretchRole } from '@/core/types'

export const MET_STRETCH = 2.3
export const MET_WARMUP = 4.5

export interface StretchEnergy {
  kcal: number
  low: number
  high: number
  met: number
  assumedBodyweight: boolean
}

export const stretchMet = (role: StretchRole | undefined): number => (role === 'warm-up' ? MET_WARMUP : MET_STRETCH)

const round = (v: number) => Math.round(v)

/** Null for a session shorter than a minute (nothing worth an estimate). `durationSec` is the session's own time. */
export function stretchEnergy(args: { durationSec: number; bodyweightKg?: number | null; role?: StretchRole }): StretchEnergy | null {
  const minutes = Math.min(Math.max(0, args.durationSec) / 60, 240)
  if (minutes < 1) return null
  const kg = args.bodyweightKg && args.bodyweightKg > 25 ? args.bodyweightKg : DEFAULT_BODYWEIGHT_KG
  const met = stretchMet(args.role)
  const active = (met - 1) * kg * (minutes / 60)
  return { kcal: round(active), low: round(active * 0.65), high: round(active * 1.35), met, assumedBodyweight: !(args.bodyweightKg && args.bodyweightKg > 25) }
}
