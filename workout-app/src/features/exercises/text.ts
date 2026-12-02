/**
 * Pure text helpers for exercise content (tested in text.test.ts).
 */
import type { ExerciseDef } from '@/core/types'

interface CommonWords {
  muscles: Record<string, string>
  equipment: Record<string, string>
}

/** "Chest · Barbell" — primary muscles (max 2) and equipment, localized. */
export function exerciseCaption(ex: ExerciseDef, c: CommonWords): string {
  const muscles = ex.primary.slice(0, 2).map((m) => c.muscles[m] ?? m)
  return [...muscles, c.equipment[ex.equipment] ?? ex.equipment].join(' · ')
}

export interface ParsedTempo {
  /** "3-1-1-1" */
  code: string
  /** Seconds: lowering, pause, lifting, hold. */
  parts: [number, number, number, number]
  /** Explanation sentence after the code (English source text), capitalized. */
  explanation: string
}

/** Parse "3-1-1-1 – slow 3 s lowering…" / "2-1-1-0: a controlled…". Null when there is no 4-digit code. */
export function parseTempo(raw: string): ParsedTempo | null {
  const m = /^\s*(\d{1,2})\s*-\s*(\d{1,2})\s*-\s*(\d{1,2})\s*-\s*(\d{1,2})\s*(?:[:–—-]\s*)?([\s\S]*)$/.exec(raw)
  if (!m) return null
  const parts = [m[1], m[2], m[3], m[4]].map(Number) as ParsedTempo['parts']
  const rest = m[5].trim()
  return {
    code: parts.join('-'),
    parts,
    explanation: rest ? rest[0].toUpperCase() + rest.slice(1) : '',
  }
}

/**
 * Split a "mistake" line into its lead (the error) and the rest (why + fix):
 *  "Flaring the elbows to 90°. This shifts stress…"  → ["Flaring the elbows to 90°.", "This shifts stress…"]
 *  "מרפקים פתוחים ל-90 מעלות: מעמיס על מפרק הכתף…"   → ["מרפקים פתוחים ל-90 מעלות:", "מעמיס על מפרק הכתף…"]
 * Returns [null, text] when no early sentence break exists.
 */
export function splitLead(text: string, min = 12, max = 110): [string | null, string] {
  const candidates = [text.indexOf(': '), text.indexOf('. '), text.indexOf('; ')].filter((i) => i >= min && i <= max)
  if (!candidates.length) return [null, text]
  const at = Math.min(...candidates)
  return [text.slice(0, at + 1).trim(), text.slice(at + 2).trim()]
}

/** "doi.org/10.1007/s40279-015-0304-0", "exrx.net/WeightExercises/…" */
export function sourceLabel(url: string): string {
  try {
    const u = new URL(url)
    const path = decodeURIComponent(u.pathname).replace(/\/+$/, '')
    return `${u.hostname.replace(/^www\./, '')}${path}`
  } catch {
    return url
  }
}
