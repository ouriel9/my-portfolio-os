/**
 * Template-built programs store their name, workout names and focus lines as
 * plain strings in the language active when they were installed. Shown as
 * stored, a user who switches language later sees "אימון A" over
 * "Chest · Triceps · Shoulders · Abs". These helpers show any text that is
 * still exactly a template's text in the current language. Anything the user
 * typed is left alone. Display only: storage is untouched until the user
 * edits and saves the field.
 */
import { useMemo } from 'react'
import type { Locale, Program } from '@/core/types'
import { TEMPLATES } from '@/data/programs'
import { useLocale } from '@/i18n'

const LOCALES: readonly Locale[] = ['he', 'en']

let dictionary: Map<string, Record<Locale, string>> | null = null

/** Every template text, in every language → its versions in all languages. */
function templateTexts(): Map<string, Record<Locale, string>> {
  if (dictionary) return dictionary
  const d = new Map<string, Record<Locale, string>>()
  for (const tpl of TEMPLATES) {
    // The same template built in each language has the same shape: pair the texts by position.
    const built = LOCALES.map((l) => tpl.build(l))
    const add = (pick: (p: Program) => string | undefined) => {
      const versions = LOCALES.map((_, i) => pick(built[i]))
      if (versions.some((v) => !v)) return
      const entry = Object.fromEntries(LOCALES.map((l, i) => [l, versions[i]!])) as Record<Locale, string>
      for (const v of versions) d.set(v!, entry)
    }
    add((p) => p.name)
    built[0].workouts.forEach((_, i) => {
      add((p) => p.workouts[i]?.name)
      add((p) => p.workouts[i]?.focus)
    })
  }
  return (dictionary = d)
}

/** `text` in `locale` when it is a template's text in some language, else unchanged. */
export function localizeTemplateText(text: string, locale: Locale): string {
  return templateTexts().get(text)?.[locale] ?? text
}

/** The program with template texts in `locale`. Returns `p` itself when nothing changes. */
export function localizeProgram(p: Program, locale: Locale): Program {
  const L = (s: string) => localizeTemplateText(s, locale)
  let changed = L(p.name) !== p.name
  const workouts = p.workouts.map((w) => {
    const name = L(w.name)
    const focus = w.focus && L(w.focus)
    if (name === w.name && focus === w.focus) return w
    changed = true
    return { ...w, name, focus }
  })
  return changed ? { ...p, name: L(p.name), workouts } : p
}

/** `localizeProgram` in the current language, memoized (keeps `undefined` / `null` as is). */
export function useLocalizedProgram<P extends Program | null | undefined>(p: P): P {
  const locale = useLocale()
  return useMemo(() => (p ? localizeProgram(p, locale) : p) as P, [p, locale])
}
