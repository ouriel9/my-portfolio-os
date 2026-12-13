/**
 * Exercise search ranking (pure). Matches the localized name, the other
 * language's name and every alias, so "bench", "בנץ'", "לחיצת חזה" and
 * "פק דק" all find what a lifter means.
 *
 * Builds on `normalize()` from the library and adds:
 *  - word-start matching ("curl" ranks "Barbell Curl" above "Hip Abduction"),
 *  - names above aliases: an alias only wins when typed exactly ("OHP", "RDL"),
 *  - Hebrew construct-state folding (word-final ה/ת: "לחיצה" finds "לחיצת"),
 *  - Hebrew final letters (ם/מ, ן/נ, ץ/צ, ף/פ, ך/כ) so a half-typed word still matches,
 *  - a tie-break boost (in the program / used recently) and shorter names first.
 */
import { normalize } from '@/data/library'
import type { ExerciseDef, Locale } from '@/core/types'

const FINALS: Record<string, string> = { 'ם': 'מ', 'ן': 'נ', 'ץ': 'צ', 'ף': 'פ', 'ך': 'כ' }

/** normalize() + Hebrew final letters folded + word-final ה/ת folded. */
export function fold(s: string): string {
  return normalize(s)
    .replace(/[םןץףך]/g, (c) => FINALS[c])
    .split(' ')
    .map((w) => (w.length > 2 && /[הת]$/.test(w) ? w.slice(0, -1) : w))
    .join(' ')
}

interface Indexed {
  ex: ExerciseDef
  own: string
  other: string
  aliases: string[]
}

/** Pre-fold every searchable field once per list (call in a useMemo). */
export function buildSearchIndex(list: ExerciseDef[], locale: Locale): Indexed[] {
  const otherLocale: Locale = locale === 'he' ? 'en' : 'he'
  return list.map((ex) => ({
    ex,
    own: fold(ex.name[locale] || ex.name[otherLocale]),
    other: fold(ex.name[otherLocale] || ''),
    aliases: [...(ex.aliases?.he ?? []), ...(ex.aliases?.en ?? [])].map(fold).filter(Boolean),
  }))
}

/** Quality of `q` (folded, terms) inside one folded field. 0 = no match. */
function fieldScore(field: string, q: string, terms: string[]): number {
  if (!field) return 0
  if (field === q) return 1000
  if (field.startsWith(q)) return 500
  const words = field.split(' ')
  const wordStart = terms.every((t) => words.some((w) => w.startsWith(t)))
  const at = field.indexOf(` ${q}`)
  // A later word matches a little less ("Bench Press" over "… 45-Degree Bench").
  if (at >= 0) return 320 - 10 * Math.min(4, field.slice(0, at).split(' ').length - 1)
  if (wordStart) return 260
  if (field.includes(q)) return 160
  if (terms.every((t) => field.includes(t))) return 80
  return 0
}

export interface RankOptions {
  /** Small additive bonus per id (e.g. in the active program, recently used). */
  boost?: (id: string) => number
}

/**
 * Ranked search. Returns every exercise whose fields together contain all the
 * query terms, best first. An empty query returns the input order unchanged.
 */
export function rankExercises(index: Indexed[], query: string, opts: RankOptions = {}): ExerciseDef[] {
  const q = fold(query)
  if (!q) return index.map((i) => i.ex)
  const terms = q.split(' ').filter(Boolean)
  const scored: Array<{ ex: ExerciseDef; score: number; len: number }> = []
  for (const it of index) {
    const hay = `${it.own} ${it.other} ${it.aliases.join(' ')}`
    if (!terms.every((t) => hay.includes(t))) continue
    // Names first: the other language's name nearly as much as the UI's (people type
    // English in the Hebrew UI), aliases far less unless one is typed exactly ("OHP").
    // Otherwise "bench" would rank "One-Arm Dumbbell Row" (alias "bench dumbbell row")
    // above "Dumbbell Bench Press".
    const own = fieldScore(it.own, q, terms)
    const other = fieldScore(it.other, q, terms) * 0.9
    let best = Math.max(own, other)
    // Ties go to the shorter name, measured in the language that matched.
    const len = other > own ? it.other.length : it.own.length
    for (const a of it.aliases) {
      const f = fieldScore(a, q, terms)
      best = Math.max(best, f === 1000 ? 900 : f * 0.5)
    }
    // terms spread across fields (e.g. "bench דקליין"): weakest match, still a match
    if (best === 0) best = 20
    const score = best + (opts.boost?.(it.ex.id) ?? 0)
    scored.push({ ex: it.ex, score, len })
  }
  scored.sort((a, b) => b.score - a.score || a.len - b.len)
  return scored.map((s) => s.ex)
}

/** Convenience wrapper for one-off calls (tests, small lists). */
export function searchRanked(list: ExerciseDef[], query: string, locale: Locale, opts?: RankOptions): ExerciseDef[] {
  return rankExercises(buildSearchIndex(list, locale), query, opts)
}
