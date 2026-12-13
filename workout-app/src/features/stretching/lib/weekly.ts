/**
 * Seconds stretched this week per priority target per side (V3-SPEC §9.2: a soft weekly target of
 * about 5 minutes, shown and never nagged), from the finished stretch sessions' sets. A PNF cycle
 * counts its stretch only (the push is not stretching: 25 of its 30 s).
 */
import { isStretch } from '@/core/kinds'
import type { Session, SessionExercise, WorkoutSet } from '@/core/types'
import { getStretchItem, STRETCH_TARGETS, WEEKLY_TARGET_SEC, type StretchTargetId } from '@/data/stretches'
import type { Side } from './expand'

export interface TargetSeconds {
  left: number
  right: number
  /** The dominant hand's side, and the other, for the shoulder target. */
  dominant: number
  other: number
}

export type WeeklyTotals = Record<StretchTargetId, TargetSeconds>

type SessionLike = Pick<Session, 'id' | 'kind' | 'startedAt' | 'endedAt'> & { exercises: ReadonlyArray<Pick<SessionExercise, 'id' | 'pnfCycles'>> }
type SetLike = Pick<WorkoutSet, 'sessionId' | 'sessionExerciseId' | 'exerciseId' | 'done' | 'side' | 'durationSec'>

const blank = (): TargetSeconds => ({ left: 0, right: 0, dominant: 0, other: 0 })

/** The seconds of one done set that count as stretching. */
export function stretchSecOf(set: Pick<SetLike, 'exerciseId' | 'durationSec'>, pnf: boolean): number {
  const held = Math.max(0, set.durationSec ?? 0)
  const push = pnf ? (getStretchItem(set.exerciseId)?.hold?.pnf?.pushSec ?? 0) : 0
  return Math.max(0, held - push)
}

/**
 * Totals for finished stretch sessions that started in [from, to). `dominant` is the lifter's
 * dominant hand (default right).
 */
export function weeklyTotals(
  sessions: ReadonlyArray<SessionLike>,
  sets: ReadonlyArray<SetLike>,
  range: { from: number; to: number },
  dominant: Side = 'right',
): WeeklyTotals {
  const out = Object.fromEntries(STRETCH_TARGETS.map((t) => [t.id, blank()])) as WeeklyTotals
  const target = new Map<string, StretchTargetId>()
  for (const t of STRETCH_TARGETS) for (const id of t.items) target.set(id, t.id)
  const inRange = new Map<string, SessionLike>()
  for (const s of sessions) if (isStretch(s) && s.endedAt != null && s.startedAt >= range.from && s.startedAt < range.to) inRange.set(s.id, s)
  for (const set of sets) {
    const session = inRange.get(set.sessionId)
    if (!session || !set.done) continue
    const tid = target.get(set.exerciseId)
    if (!tid || !set.side) continue
    const exercise = session.exercises.find((e) => e.id === set.sessionExerciseId)
    const sec = stretchSecOf(set, (exercise?.pnfCycles ?? 0) > 0)
    const row = out[tid]
    row[set.side] += sec
    if (set.side === dominant) row.dominant += sec
    else row.other += sec
  }
  return out
}

/** A total against the soft target: 0..1 (capped), for a bar. */
export const targetShare = (sec: number): number => Math.max(0, Math.min(1, sec / WEEKLY_TARGET_SEC))

/** The targets with any seconds this week, for the History card ("per-target seconds per side"). */
export const trainedTargets = (totals: WeeklyTotals): StretchTargetId[] =>
  STRETCH_TARGETS.filter((t) => totals[t.id].left + totals[t.id].right > 0).map((t) => t.id)
