/**
 * First-run seeding: installs the owner's A/B program and makes it active.
 * Idempotent — only runs when there are no programs at all.
 */
import { db } from '@/core/db'
import { getSettings, updateSettings } from '@/core/repo'
import type { Program } from '@/core/types'
import { DEFAULT_TEMPLATE_ID, TEMPLATES } from '@/data/programs'
import { getLocale } from '@/i18n'

let seeding: Promise<void> | null = null

/** Concurrency-safe: parallel callers (app start-up, dev fixtures) share one run. */
export function ensureSeed(): Promise<void> {
  return (seeding ??= doSeed().finally(() => {
    seeding = null
  }))
}

async function doSeed() {
  await db.transaction('rw', db.programs, db.settings, async () => {
    // Only on a fresh install: a user who deleted every program must not get it back on reload.
    if ((await getSettings()).onboarded) return
    if ((await db.programs.count()) > 0) return
    const tpl = TEMPLATES.find((t) => t.id === DEFAULT_TEMPLATE_ID)!
    const program = tpl.build(getLocale())
    await db.programs.put(program)
    const s = await getSettings()
    if (!s.activeProgramId) await updateSettings({ activeProgramId: program.id, locale: getLocale() })
  })
}

/**
 * Install any template as a new program (used by onboarding / program picker). The program
 * records its template (`templateId`), so a later language switch can translate its text.
 */
export async function installTemplate(templateId: string, makeActive = true) {
  const tpl = TEMPLATES.find((t) => t.id === templateId)
  if (!tpl) return null
  const program: Program = { ...tpl.build(getLocale()), templateId: tpl.id }
  await db.programs.put(program)
  if (makeActive) await updateSettings({ activeProgramId: program.id })
  return program
}
