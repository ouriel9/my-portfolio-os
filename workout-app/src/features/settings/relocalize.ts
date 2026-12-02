/**
 * Language switch for template programs. A program installed from a template has
 * its name, workout names and focus lines baked in as plain text in the language
 * of install ("התוכנית שלי", "חזה · יד אחורית · כתפיים · בטן"). When the language
 * changes, only strings that are still byte-identical to the template's text in
 * the previous language are rewritten; ids, slots and anything the user edited stay.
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

function textOf(templateId: string, locale: Locale): TemplateText {
  const key = `${templateId}:${locale}`
  let t = cache.get(key)
  if (!t) {
    const p = TEMPLATES.find((x) => x.id === templateId)!.build(locale)
    t = { name: p.name, workouts: p.workouts.map((w) => ({ name: w.name, focus: w.focus })) }
    cache.set(key, t)
  }
  return t
}

/** The template workout a program workout came from: by focus line, then by name. */
function matchWorkout(w: { name: string; focus?: string }, from: TemplateText): number {
  const byFocus = w.focus ? from.workouts.findIndex((x) => x.focus === w.focus) : -1
  return byFocus >= 0 ? byFocus : from.workouts.findIndex((x) => x.name === w.name)
}

/**
 * `p` with its untouched template strings in `to`, or null when nothing changes.
 * The template is the one whose `from` text matches the most translatable strings.
 */
export function relocalizeProgram(p: Program, from: Locale, to: Locale): Program | null {
  if (from === to) return null
  let best: { id: string; score: number } | null = null
  for (const tpl of TEMPLATES) {
    const a = textOf(tpl.id, from)
    const b = textOf(tpl.id, to)
    let score = p.name === a.name && a.name !== b.name ? 2 : 0
    for (const w of p.workouts) {
      const j = matchWorkout(w, a)
      if (j < 0) continue
      if (w.focus && w.focus === a.workouts[j].focus && a.workouts[j].focus !== b.workouts[j].focus) score++
      if (w.name === a.workouts[j].name && a.workouts[j].name !== b.workouts[j].name) score++
    }
    if (score > 0 && (!best || score > best.score)) best = { id: tpl.id, score }
  }
  if (!best) return null

  const a = textOf(best.id, from)
  const b = textOf(best.id, to)
  let changed = false
  const name = p.name === a.name ? b.name : p.name
  if (name !== p.name) changed = true
  const workouts = p.workouts.map((w) => {
    const j = matchWorkout(w, a)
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
