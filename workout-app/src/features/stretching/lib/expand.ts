/**
 * Stretch routine maths (V3-SPEC §9.3), pure: the per-side set expansion, the time of a routine and
 * the minutes label. No React, no Dexie.
 *
 * A routine slot (`ProgramExercise`) expands to the sets of its item when the session starts. The
 * order and the sides live HERE, in data, and the focus machine only reads `PlanSet.side`:
 *   - plain hold, both sides, `sets` = 2   -> D, N, D, N
 *   - 'dominant-extra', 1 round + 1 extra  -> D, N, D
 *   - 'dominant-only'                      -> D (x sets)
 *   - PNF, `pnfCycles` = 2, both sides     -> D1, D2, N1, N2 (a side's cycles run back to back)
 *   - an item without sides                -> `sets` sets with side null
 * D = the dominant side (first, always), N = the other side.
 */
import type { ExerciseDef, ProgramExercise } from '@/core/types'
import { getStretchItem } from '@/data/stretches'

export type Side = 'left' | 'right'
export type SidePolicy = NonNullable<ProgramExercise['sidePolicy']>

/** One planned hold. */
export interface StretchSet {
  slotId: string
  exerciseId: string
  /** Position inside its slot, from 0. */
  index: number
  side: Side | null
  /** True for the dominant side's sets (false for the other side, null for an item without sides). */
  dominant: boolean | null
  holdSec: number
  /** A PNF cycle (1-based) of `of` cycles, or null for a plain hold. */
  pnf: { cycle: number; of: number } | null
}

/** What the expansion needs of an item. */
export type ItemLookup = (exerciseId: string) => Pick<ExerciseDef, 'perSide' | 'hold'> | undefined

export const DEFAULT_HOLD_SEC = 30
export const DEFAULT_GAP_SEC = 5
export const DEFAULT_PREP_SEC = 10

export const otherSide = (s: Side): Side => (s === 'left' ? 'right' : 'left')

const defaultLookup: ItemLookup = (id) => getStretchItem(id)

/** The hold of a slot: its own, else the item's default, else 30 s. */
export const slotHoldSec = (slot: ProgramExercise, item?: Pick<ExerciseDef, 'hold'>): number =>
  Math.max(1, Math.round(slot.holdSec ?? item?.hold?.defaultSec ?? DEFAULT_HOLD_SEC))

/** One slot's sets, in session order. `dominant` is the lifter's dominant hand (default right). */
export function expandSlot(slot: ProgramExercise, dominant: Side = 'right', lookup: ItemLookup = defaultLookup): StretchSet[] {
  const item = lookup(slot.exerciseId)
  const holdSec = slotHoldSec(slot, item)
  const rounds = Math.max(1, Math.round(slot.sets || 1))
  const pnfCycles = Math.max(0, Math.round(slot.pnfCycles ?? 0))
  const policy: SidePolicy = slot.sidePolicy ?? 'both'
  const extra = policy === 'dominant-extra' ? Math.max(0, Math.round(slot.extraDominantSets ?? 1)) : Math.max(0, Math.round(slot.extraDominantSets ?? 0))
  const out: StretchSet[] = []
  const add = (side: Side | null, pnf: StretchSet['pnf'] = null) =>
    out.push({
      slotId: slot.id,
      exerciseId: slot.exerciseId,
      index: out.length,
      side,
      dominant: side === null ? null : side === dominant,
      holdSec,
      pnf,
    })
  const D = dominant
  const N = otherSide(dominant)
  if (!item?.perSide) {
    for (let i = 0; i < rounds; i++) add(null)
    return out
  }
  if (pnfCycles > 0) {
    for (let c = 1; c <= pnfCycles; c++) add(D, { cycle: c, of: pnfCycles })
    if (policy !== 'dominant-only') for (let c = 1; c <= pnfCycles; c++) add(N, { cycle: c, of: pnfCycles })
    for (let e = 0; e < extra; e++) add(D, { cycle: pnfCycles + e + 1, of: pnfCycles + extra })
    return out
  }
  for (let r = 0; r < rounds; r++) {
    add(D)
    if (policy !== 'dominant-only') add(N)
  }
  for (let e = 0; e < extra; e++) add(D)
  return out
}

/** The slot's seconds: get ready + every hold + the gap between sets. */
export function slotSeconds(slot: ProgramExercise, dominant: Side = 'right', lookup: ItemLookup = defaultLookup): number {
  const sets = expandSlot(slot, dominant, lookup)
  const prep = slot.transitionSec ?? DEFAULT_PREP_SEC
  const gap = slot.restSec ?? DEFAULT_GAP_SEC
  return prep + sets.reduce((n, s) => n + s.holdSec, 0) + Math.max(0, sets.length - 1) * gap
}

/** Total seconds of a routine's slots. */
export function routineSeconds(slots: readonly ProgramExercise[], dominant: Side = 'right', lookup: ItemLookup = defaultLookup): number {
  return slots.reduce((n, s) => n + slotSeconds(s, dominant, lookup), 0)
}

/** Every set of a routine, in order. */
export function expandRoutine(slots: readonly ProgramExercise[], dominant: Side = 'right', lookup: ItemLookup = defaultLookup): StretchSet[] {
  return slots.flatMap((s) => expandSlot(s, dominant, lookup))
}

/** The minutes shown on a card: 6.6 min -> 7, 18.8 -> 19 (the research rounds the same way); at least 1. */
export const routineMinutes = (seconds: number): number => Math.max(1, Math.round(seconds / 60))

/** The dominant side of the settings (right until the lifter answers). */
export const dominantSide = (hand: 'left' | 'right' | undefined | null): Side => (hand === 'left' ? 'left' : 'right')
