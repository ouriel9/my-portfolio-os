/**
 * Seeding the bundled routines (V3-SPEC §4.2, §9.2). The five templates become `routines` rows,
 * keyed by `routine-<templateId>`:
 *   - idempotent: a template that already has its row is left alone (a user's edits, days and
 *     hidden flag are never overwritten); a missing one is added (a fresh install, "Delete all
 *     data", a restore of an older backup);
 *   - program independent: nothing here reads or writes `programs`; the only link is `offerAfter`,
 *     bound once at seed time to the active program's workouts named "A" / "B" (a program switch
 *     later falls back to the overlap rule, offer.ts);
 *   - bundled routines can be hidden, never deleted (`hidden`), so they do not come back by themselves.
 */
import { db, type FormaDB } from '@/core/db'
import type { Locale, Program, ProgramExercise, StretchRoutine } from '@/core/types'
import { getStretchItem } from '@/data/stretches'
import { getTemplate, SLEEPER_AFTER, SLEEPER_SLOT, STRETCH_TEMPLATES, type StretchTemplate, type TemplateSlot } from '@/data/stretchTemplates'

export const routineIdOf = (templateId: string) => `routine-${templateId}`

/** The slot row of a template slot. */
export function slotFromTemplate(tpl: Pick<StretchTemplate, 'id' | 'prepSec' | 'gapSec'>, s: TemplateSlot): ProgramExercise {
  const item = getStretchItem(s.item)
  const hold = s.hold ?? item?.hold?.defaultSec ?? 30
  const perSide = !!item?.perSide
  const policy = s.policy ?? 'both'
  return {
    id: `${tpl.id}:${s.item}`,
    exerciseId: s.item,
    sets: s.rounds ?? 1,
    repMin: hold,
    repMax: hold,
    restSec: tpl.gapSec,
    pace: 'auto',
    holdSec: hold,
    transitionSec: tpl.prepSec,
    ...(perSide ? { sidePolicy: policy } : {}),
    ...(perSide && policy === 'dominant-extra' ? { extraDominantSets: s.extra ?? 1 } : {}),
    ...(s.pnf ? { pnfCycles: s.pnf } : {}),
  }
}

/** A routine row from a template. `offerAfter`: the lifting workout ids a cool-down is offered after. */
export function routineFromTemplate(tpl: StretchTemplate, now: number, offerAfter: string[] = [], sleeper = false): StretchRoutine {
  const slots: TemplateSlot[] = [...tpl.slots]
  if (sleeper && tpl.id === 't3-mobility') slots.splice(slots.findIndex((s) => s.item === SLEEPER_AFTER) + 1, 0, SLEEPER_SLOT)
  return {
    id: routineIdOf(tpl.id),
    templateId: tpl.id,
    role: tpl.role,
    exercises: slots.map((s) => slotFromTemplate(tpl, s)),
    days: [],
    ...(offerAfter.length ? { offerAfter } : {}),
    record: tpl.record,
    createdAt: now,
    updatedAt: now,
  }
}

/** The active program's workout ids a cool-down template is offered after (by its name "A" / "B"). */
export function offerIdsFor(tpl: StretchTemplate, program: Pick<Program, 'workouts'> | null | undefined): string[] {
  if (!tpl.offerFor || !program) return []
  const want = tpl.offerFor.trim().toLowerCase()
  return program.workouts.filter((w) => w.name.trim().toLowerCase() === want).map((w) => w.id)
}

/**
 * Adds the bundled routines that have no row yet. Returns the ids added. Safe to call on every
 * open of the Stretching screen, and concurrently (one transaction, deterministic ids).
 */
export async function seedRoutines(
  opts: { program?: Pick<Program, 'workouts'> | null; sleeper?: boolean; now?: number } = {},
  d: FormaDB = db,
): Promise<string[]> {
  const now = opts.now ?? Date.now()
  return d.transaction('rw', d.routines, async () => {
    const added: string[] = []
    for (const [i, tpl] of STRETCH_TEMPLATES.entries()) {
      const id = routineIdOf(tpl.id)
      if (await d.routines.get(id)) continue
      // createdAt follows the template order, so the table lists them as the spec does.
      await d.routines.put(routineFromTemplate(tpl, now + i, offerIdsFor(tpl, opts.program), !!opts.sleeper))
      added.push(id)
    }
    return added
  })
}

/** The routine with the sleeper slot added after the cross-body shoulder (once) or removed. */
export function withSleeper(r: StretchRoutine, on: boolean): StretchRoutine {
  const has = r.exercises.some((s) => s.exerciseId === SLEEPER_SLOT.item)
  if (on === has) return r
  if (!on) return { ...r, exercises: r.exercises.filter((s) => s.exerciseId !== SLEEPER_SLOT.item) }
  const tpl = getTemplate(r.templateId)
  if (!tpl) return r
  const at = r.exercises.findIndex((s) => s.exerciseId === SLEEPER_AFTER)
  const slot = slotFromTemplate(tpl, SLEEPER_SLOT)
  const exercises = [...r.exercises]
  exercises.splice(at < 0 ? exercises.length : at + 1, 0, slot)
  return { ...r, exercises }
}

/**
 * Settings "modified sleeper" on or off (§9.1: opt-in, off by default). On: the mobility routine
 * gets it after the cross-body stretch (only if the lifter has not already got it there). Off: it
 * leaves every routine, so it is never run by accident.
 */
export async function syncSleeper(on: boolean, d: FormaDB = db, now = Date.now()): Promise<void> {
  await d.transaction('rw', d.routines, async () => {
    const rows = await d.routines.toArray()
    for (const r of rows) {
      const isMobility = r.templateId === 't3-mobility'
      if (on && !isMobility) continue
      const next = withSleeper(r, on)
      if (next !== r) await d.routines.put({ ...next, updatedAt: now })
    }
  })
}

/** A routine's display name in `locale`: the lifter's own name, else the template's. */
export function routineName(r: Pick<StretchRoutine, 'name' | 'templateId'>, locale: Locale): string {
  return r.name?.trim() || getTemplate(r.templateId)?.name[locale] || ''
}

/** The template's one-line description in `locale` ('' for a routine the lifter made). */
export function routineBlurb(r: Pick<StretchRoutine, 'templateId'>, locale: Locale): string {
  return getTemplate(r.templateId)?.blurb[locale] ?? ''
}
