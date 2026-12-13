/**
 * A session's focus line ("Chest · Triceps · Shoulders · Abs") is copied from its program
 * workout when the workout starts, in the language of that moment. Shown later, a focus
 * line that is still byte-identical to a template's focus text (in either language) is
 * shown in the current language instead; anything the user wrote stays as written.
 * Programs themselves are rewritten on a language switch (settings/relocalize.ts); sessions
 * are history and are never rewritten, so this happens at render time.
 */
import type { Locale } from '@/core/types'
import { TEMPLATES } from '@/data/programs'

const LOCALES: Locale[] = ['he', 'en']

/** Template focus text (any language) → the same line in each language. First template wins. */
let table: Map<string, Record<Locale, string>> | null = null

function focusTable(): Map<string, Record<Locale, string>> {
  if (table) return table
  const t = new Map<string, Record<Locale, string>>()
  for (const tpl of TEMPLATES) {
    const built = { he: tpl.build('he'), en: tpl.build('en') }
    built.he.workouts.forEach((w, i) => {
      const he = w.focus
      const en = built.en.workouts[i]?.focus
      if (!he || !en) return
      const forms = { he, en }
      for (const l of LOCALES) if (!t.has(forms[l])) t.set(forms[l], forms)
    })
  }
  return (table = t)
}

/** The focus line to show in `locale`: the template's own wording when it is untouched. */
export function localizedFocus(focus: string | null | undefined, locale: Locale): string {
  if (!focus) return ''
  return focusTable().get(focus)?.[locale] ?? focus
}
