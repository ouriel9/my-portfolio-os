/**
 * Seeding the bundled routines (V3-SPEC §4.2, §9.2, §9.8). The six templates become `routines`
 * rows, keyed by `routine-<templateId>`:
 *   - idempotent: a template that already has its row is left alone (a user's edits, days and
 *     hidden flag are never overwritten); a missing one is added (a fresh install, "Delete all
 *     data", a restore of an older backup, an update that brings a new template such as 3.1.0's
 *     whole-body session);
 *   - a template added later is listed right after the bundled template before it (its
 *     `createdAt` follows that row's), so it does not land after the lifter's own routines;
 *   - program independent: nothing here reads or writes `programs`; the only link is `offerAfter`,
 *     bound once at seed time to the active program's workouts named "A" / "B" (a program switch
 *     later falls back to the overlap rule, offer.ts);
 *   - bundled routines can be hidden, never deleted (`hidden`), so they do not come back by themselves.
 */
import { db, type FormaDB } from '@/core/db'
import { withSettingsDefaults } from '@/core/repo'
import type { Locale, Program, ProgramExercise, StretchRoutine } from '@/core/types'
import { getStretchItem } from '@/data/stretches'
import { getTemplate, SLEEPER_AFTER, SLEEPER_SLOT, SLEEPER_TEMPLATES, STRETCH_TEMPLATES, type StretchTemplate, type TemplateSlot } from '@/data/stretchTemplates'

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
  const after = SLEEPER_AFTER[tpl.id]
  if (sleeper && after) {
    const at = slots.findIndex((s) => s.item === after)
    slots.splice(at < 0 ? slots.length : at + 1, 0, SLEEPER_SLOT)
  }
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
 *
 * `sleeper`: whether the opt-in modified sleeper joins the routines that take it. Leave it out to
 * read the stored setting inside the same transaction: a screen's `useSettings()` still returns the
 * defaults (sleeper off) until IndexedDB answers, so passing that value could seed a new routine
 * (an update's whole-body session) without the sleeper the lifter turned on.
 */
export async function seedRoutines(
  opts: { program?: Pick<Program, 'workouts'> | null; sleeper?: boolean; now?: number } = {},
  d: FormaDB = db,
): Promise<string[]> {
  const now = opts.now ?? Date.now()
  return d.transaction('rw', d.routines, d.settings, async () => {
    const sleeper = opts.sleeper ?? withSettingsDefaults(await d.settings.get('app')).stretchSleeper
    const added: string[] = []
    let prev: number | undefined
    for (const [i, tpl] of STRETCH_TEMPLATES.entries()) {
      const id = routineIdOf(tpl.id)
      const row = await d.routines.get(id)
      if (row) {
        prev = row.createdAt
        continue
      }
      // createdAt follows the template order, so the table lists them as the spec does; a template
      // added by an update follows the bundled row before it (+1 ms), not the lifter's own routines.
      const createdAt = prev === undefined ? now + i : prev + 1
      await d.routines.put({ ...routineFromTemplate(tpl, now + i, offerIdsFor(tpl, opts.program), sleeper), createdAt })
      prev = createdAt
      added.push(id)
    }
    return added
  })
}

/**
 * The routine with the sleeper slot added (once) after its template's anchor (T3: the cross-body
 * shoulder; T4: the supine twist, so the floor part stays together), or removed.
 */
export function withSleeper(r: StretchRoutine, on: boolean): StretchRoutine {
  const has = r.exercises.some((s) => s.exerciseId === SLEEPER_SLOT.item)
  if (on === has) return r
  if (!on) return { ...r, exercises: r.exercises.filter((s) => s.exerciseId !== SLEEPER_SLOT.item) }
  const tpl = getTemplate(r.templateId)
  if (!tpl) return r
  const at = r.exercises.findIndex((s) => s.exerciseId === (SLEEPER_AFTER[tpl.id] ?? SLEEPER_AFTER['t3-mobility']))
  const slot = slotFromTemplate(tpl, SLEEPER_SLOT)
  const exercises = [...r.exercises]
  exercises.splice(at < 0 ? exercises.length : at + 1, 0, slot)
  return { ...r, exercises }
}

/**
 * Settings "modified sleeper" on or off (§9.1: opt-in, off by default). On: the mobility routine
 * gets it after the cross-body stretch and the whole-body routine after the supine twist (only if
 * the lifter has not already got it). Off: it leaves every routine, so it is never run by accident.
 */
export async function syncSleeper(on: boolean, d: FormaDB = db, now = Date.now()): Promise<void> {
  await d.transaction('rw', d.routines, async () => {
    const rows = await d.routines.toArray()
    for (const r of rows) {
      const joins = !!r.templateId && SLEEPER_TEMPLATES.includes(r.templateId)
      if (on && !joins) continue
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

/** The template's honest "what to expect" line in `locale` ('' when it has none). */
export function routineExpect(r: Pick<StretchRoutine, 'templateId'>, locale: Locale): string {
  return getTemplate(r.templateId)?.expect?.[locale] ?? ''
}
