/**
 * Stretch progression (V3-SPEC §9.2, stretching.md §5.5): weeks 1-2 the template defaults; weeks
 * 3-6 offer +15 s (or a third PNF cycle) on the targets the lifter marked "felt tight". The marks
 * are stored in `meta` (device state, not in a backup) as epoch ms per target.
 */
import { db, type FormaDB } from '@/core/db'
import { startOfDay } from '@/core/dates'
import { getMeta, setMeta } from '@/core/repo'
import type { ProgramExercise, StretchRoutine } from '@/core/types'
import { STRETCH_TARGETS, type StretchTargetId } from '@/data/stretches'

export const TIGHT_KEY = 'stretch.tight'
/** A mark is current for this long, ms. */
export const TIGHT_WINDOW_MS = 21 * 864e5
/** The first and last week (from the first stretch session) in which the offer shows. */
export const PROGRESSION_WEEKS = { from: 3, to: 6 } as const
export const HOLD_STEP_SEC = 15
export const HOLD_MAX_SEC = 60
export const PNF_MAX_CYCLES = 3

export type TightMarks = Partial<Record<StretchTargetId, number[]>>

/** 1-based week of the stretching practice: the week of the first finished stretch session is week 1. */
export function stretchWeek(firstAt: number | null | undefined, now: number): number {
  if (firstAt == null) return 0
  return Math.floor((startOfDay(now) - startOfDay(firstAt)) / (7 * 864e5)) + 1
}

export async function getTightMarks(d: FormaDB = db): Promise<TightMarks> {
  const v = await getMeta<unknown>(TIGHT_KEY, d)
  return v && typeof v === 'object' && !Array.isArray(v) ? (v as TightMarks) : {}
}

/** "Felt tight today": remembers the targets (the done view's chips). */
export async function markFeltTight(targets: readonly StretchTargetId[], now = Date.now(), d: FormaDB = db): Promise<void> {
  const marks = await getTightMarks(d)
  for (const t of targets) marks[t] = [...(marks[t] ?? []).filter((x) => now - x < TIGHT_WINDOW_MS), now].slice(-10)
  await setMeta(TIGHT_KEY, marks, d)
}

export async function clearTight(target: StretchTargetId, d: FormaDB = db): Promise<void> {
  const marks = await getTightMarks(d)
  delete marks[target]
  await setMeta(TIGHT_KEY, marks, d)
}

export interface ProgressionOffer {
  target: StretchTargetId
  routineId: string
  slotId: string
  exerciseId: string
  kind: 'hold' | 'pnf'
  from: number
  to: number
}

const isTight = (marks: TightMarks, t: StretchTargetId, now: number) => (marks[t] ?? []).some((x) => now - x < TIGHT_WINDOW_MS)

/** The offers for the current week (empty outside weeks 3-6 or with no mark). One per routine slot. */
export function progressionOffers(routines: readonly StretchRoutine[], marks: TightMarks, week: number, now: number): ProgressionOffer[] {
  if (week < PROGRESSION_WEEKS.from || week > PROGRESSION_WEEKS.to) return []
  const out: ProgressionOffer[] = []
  for (const t of STRETCH_TARGETS) {
    if (!isTight(marks, t.id, now)) continue
    for (const r of routines) {
      if (r.hidden || r.role === 'warm-up') continue
      for (const slot of r.exercises) {
        if (!t.items.includes(slot.exerciseId)) continue
        const cycles = slot.pnfCycles ?? 0
        if (cycles > 0 && cycles < PNF_MAX_CYCLES) out.push({ target: t.id, routineId: r.id, slotId: slot.id, exerciseId: slot.exerciseId, kind: 'pnf', from: cycles, to: cycles + 1 })
        else if (cycles === 0 && (slot.holdSec ?? 30) < HOLD_MAX_SEC) {
          const from = slot.holdSec ?? 30
          out.push({ target: t.id, routineId: r.id, slotId: slot.id, exerciseId: slot.exerciseId, kind: 'hold', from, to: Math.min(HOLD_MAX_SEC, from + HOLD_STEP_SEC) })
        }
      }
    }
  }
  return out
}

/** The slot with the offer applied. */
export function applyOfferToSlot(slot: ProgramExercise, offer: ProgressionOffer): ProgramExercise {
  return offer.kind === 'pnf' ? { ...slot, pnfCycles: offer.to } : { ...slot, holdSec: offer.to, repMin: offer.to, repMax: offer.to }
}

/** The routine with the offer applied (unchanged when the slot is gone or already changed). */
export function applyOffer(routine: StretchRoutine, offer: ProgressionOffer): StretchRoutine {
  return {
    ...routine,
    exercises: routine.exercises.map((s) => (s.id === offer.slotId && (offer.kind === 'pnf' ? (s.pnfCycles ?? 0) === offer.from : (s.holdSec ?? 30) === offer.from) ? applyOfferToSlot(s, offer) : s)),
  }
}
