/**
 * v3 (§6.1, decision 14): jump rope with all options: total skips (typed, or per round and
 * summed), rounds, work time (rest between rounds is zero active kcal, §6.2) and double-unders.
 */
import { ropeCadence, ropeWorkSec } from '@/core/activityEnergy'
import type { Activity } from '@/core/types'

const pos = (v: number | null | undefined): v is number => typeof v === 'number' && Number.isFinite(v) && v > 0

/** Skips typed per round → the total; null when none was typed. */
export function totalSkips(perRound: ReadonlyArray<number | null | undefined>): number | null {
  const counted = perRound.filter(pos)
  return counted.length ? Math.round(counted.reduce((t, n) => t + n, 0)) : null
}

export interface JumpRopeSummary {
  skips: number | null
  rounds: number | null
  /** Seconds of jumping (typed work time, else the whole duration). */
  workSec: number
  /** Duration minus work time (rest between rounds). */
  restSec: number
  /** Skips per minute of work time; null without a count. */
  perMinute: number | null
  doubleUnders: boolean
}

export function jumpRopeSummary(a: Pick<Activity, 'jumps' | 'durationSec'>): JumpRopeSummary {
  const workSec = ropeWorkSec(a)
  return {
    skips: pos(a.jumps?.count) ? Math.round(a.jumps!.count!) : null,
    rounds: pos(a.jumps?.rounds) ? Math.round(a.jumps!.rounds!) : null,
    workSec,
    restSec: Math.max(0, a.durationSec - workSec),
    perMinute: ropeCadence(a),
    doubleUnders: !!a.jumps?.doubleUnders,
  }
}
