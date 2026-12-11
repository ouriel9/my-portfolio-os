/**
 * Language switch for template programs. A program installed from a template has
 * its name, workout names and focus lines baked in as plain text in the language
 * of install ("התוכנית שלי", "חזה · יד אחורית · כתפיים · בטן"). When the language
 * changes, those strings follow it, but ONLY for a program that provably came from
 * that template, and only strings still byte-identical to the template's text.
 *
 * Provenance: a program that records its template (`Program.templateId`, set by every
 * template install) is matched against that template alone. Otherwise (blank programs,
 * installs from before templateId was recorded) the whole program
 * must still read exactly as the template (its name and every workout's name and
 * focus line), so a user's own "My split" with workouts "Upper" / "Lower" or
 * "Push" / "Pull" / "Legs" is never renamed, and neither is anything once edited.
 * Ids, slots and exercises are never touched.
 * Pure part (relocalizeProgram) is unit tested in relocalize.test.ts.
 */
import { db } from '@/core/db'
import { saveProgram } from '@/core/repo'
import type { Locale, Program } from '@/core/types'
import { TEMPLATES } from '@/data/programs'

interface TemplateText {
  name: string
  workouts: Array<{ name: string; focus?: string }>
}

const cache = new Map<string, TemplateText>()

function textOf(templateId: string, locale: Locale): TemplateText | null {
  const key = `${templateId}:${locale}`
  let t = cache.get(key)
  if (!t) {
    const tpl = TEMPLATES.find((x) => x.id === templateId)
    if (!tpl) return null
    const p = tpl.build(locale)
    t = { name: p.name, workouts: p.workouts.map((w) => ({ name: w.name, focus: w.focus })) }
    cache.set(key, t)
  }
  return t
}

/** Template origin, when the program records it (an imported file may hold anything). */
function storedOrigin(p: Program): string | null {
  const id: unknown = p.templateId
  return typeof id === 'string' && id ? id : null
}

const sameText = (w: { name: string; focus?: string }, x: { name: string; focus?: string }) =>
  w.name === x.name && (w.focus ?? '') === (x.focus ?? '')

/**
 * For each program workout, the index of its template workout, or null when the
 * program is not (any more) exactly the template: same name, same number of
 * workouts, each workout's name and focus equal to a distinct template workout
 * (order may differ: reordering the rotation is not an edit of the text).
 */
function wholeMatch(p: Program, from: TemplateText): number[] | null {
  if (p.name !== from.name || p.workouts.length !== from.workouts.length) return null
  const used = new Set<number>()
  const map: number[] = []
  for (const w of p.workouts) {
    const j = from.workouts.findIndex((x, i) => !used.has(i) && sameText(w, x))
    if (j < 0) return null
    used.add(j)
    map.push(j)
  }
  return map
}

/** With a recorded origin: each workout's template index by its untouched focus, then name (−1 = none). */
function looseMatch(p: Program, from: TemplateText): number[] {
  const used = new Set<number>()
  return p.workouts.map((w) => {
    const byFocus = w.focus ? from.workouts.findIndex((x, i) => !used.has(i) && x.focus === w.focus) : -1
    const j = byFocus >= 0 ? byFocus : from.workouts.findIndex((x, i) => !used.has(i) && x.name === w.name)
    if (j >= 0) used.add(j)
    return j
  })
}

/** `p` with its untouched template strings in `to`, or null when nothing changes. */
export function relocalizeProgram(p: Program, from: Locale, to: Locale): Program | null {
  if (from === to) return null
  const origin = storedOrigin(p)
  let templateId: string | null = null
  let map: number[] | null = null
  if (origin) {
    const a = textOf(origin, from)
    if (a) {
      templateId = origin
      map = looseMatch(p, a)
    }
  } else {
    for (const tpl of TEMPLATES) {
      const m = wholeMatch(p, textOf(tpl.id, from)!)
      if (m) {
        templateId = tpl.id
        map = m
        break
      }
    }
  }
  if (!templateId || !map) return null

  const a = textOf(templateId, from)!
  const b = textOf(templateId, to)!
  let changed = false
  const name = p.name === a.name ? b.name : p.name
  if (name !== p.name) changed = true
  const workouts = p.workouts.map((w, i) => {
    const j = map[i]
    if (j < 0) return w
    const next = {
      ...w,
      name: w.name === a.workouts[j].name ? b.workouts[j].name : w.name,
      focus: w.focus != null && w.focus === a.workouts[j].focus ? b.workouts[j].focus : w.focus,
    }
    if (next.name === w.name && next.focus === w.focus) return w
    changed = true
    return next
  })
  return changed ? { ...p, name, workouts } : null
}

/** Rewrites every program's untouched template text from `from` to `to`. */
export async function relocalizePrograms(from: Locale, to: Locale): Promise<void> {
  if (from === to) return
  const programs = await db.programs.toArray()
  for (const p of programs) {
    const next = relocalizeProgram(p, from, to)
    if (next) await saveProgram(next)
  }
}
