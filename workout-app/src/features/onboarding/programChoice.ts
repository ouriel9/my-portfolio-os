/**
 * Onboarding step 3, applied once at the end of onboarding (so going back and
 * changing the answer never installs two programs).
 *
 * First launch already installed the owner's A/B program (`ensureSeed`). Policy:
 *  - keep A/B  → keep the seeded program, rebuilt in the chosen language when it is
 *                still untouched (its name and focus lines are baked in at install);
 *  - template  → install it, make it active, and delete the seeded A/B if it was never
 *                used and still matches the template (it would only be clutter; the
 *                template stays one tap away in Programs);
 *  - none      → same clean-up, no active program ("build my own later").
 * A program that has sessions or was edited is never touched.
 */
import { db } from '@/core/db'
import { activateProgram, deleteProgram, getSettings, saveProgram, updateSettings } from '@/core/repo'
import type { Locale, Program } from '@/core/types'
import { ensureSeed, installTemplate } from '@/app/seed'
import { DEFAULT_TEMPLATE_ID, TEMPLATES } from '@/data/programs'

export type ProgramChoice = string | 'none'

const shape = (p: Program) => p.workouts.map((w) => w.exercises.map((e) => `${e.exerciseId}:${e.sets}`).join(',')).join('|')

/** True when `p` is an unedited copy of the template (same workouts, exercises and set counts). */
export function matchesTemplate(p: Program, templateId: string): boolean {
  const tpl = TEMPLATES.find((t) => t.id === templateId)
  return !!tpl && shape(tpl.build('en')) === shape(p)
}

async function untouchedSeed(): Promise<Program | null> {
  const s = await getSettings()
  const programs = await db.programs.toArray()
  const seeded = programs.find((p) => p.id === s.activeProgramId) ?? (programs.length === 1 ? programs[0] : undefined)
  if (!seeded || !matchesTemplate(seeded, DEFAULT_TEMPLATE_ID)) return null
  const used = await db.sessions.where('programId').equals(seeded.id).count()
  return used ? null : seeded
}

export async function applyProgramChoice(choice: ProgramChoice, locale: Locale): Promise<void> {
  await ensureSeed()
  const seeded = await untouchedSeed()

  if (choice === DEFAULT_TEMPLATE_ID) {
    if (seeded) {
      const fresh = TEMPLATES.find((t) => t.id === DEFAULT_TEMPLATE_ID)!.build(locale)
      await db.transaction('rw', db.programs, db.settings, db.meta, async () => {
        await saveProgram({ ...fresh, id: seeded.id, createdAt: seeded.createdAt })
        // Records when it became active (schedule.active) if it was not the active one yet.
        await activateProgram(seeded.id)
      })
      return
    }
    const s = await getSettings()
    const active = s.activeProgramId ? await db.programs.get(s.activeProgramId) : undefined
    if (!active || !matchesTemplate(active, DEFAULT_TEMPLATE_ID)) await installTemplate(DEFAULT_TEMPLATE_ID, true)
    return
  }

  if (choice === 'none') {
    if (seeded) await deleteProgram(seeded.id)
    await updateSettings({ activeProgramId: null })
    return
  }

  await installTemplate(choice, true)
  if (seeded) await deleteProgram(seeded.id)
}
