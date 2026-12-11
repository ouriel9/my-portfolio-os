/**
 * Pure text helpers for exercise content (tested in text.test.ts).
 */
import type { ExerciseDef } from '@/core/types'

interface CommonWords {
  muscles: Record<string, string>
  equipment: Record<string, string>
}

/** ["Chest", "Barbell"]: primary muscles (max 2) then equipment, localized (the one meta order everywhere). */
export function exerciseCaptionParts(ex: ExerciseDef, c: CommonWords): string[] {
  const muscles = ex.primary.slice(0, 2).map((m) => c.muscles[m] ?? m)
  return [...muscles, c.equipment[ex.equipment] ?? ex.equipment]
}

/** "Chest · Barbell" — primary muscles (max 2) and equipment, localized. */
export function exerciseCaption(ex: ExerciseDef, c: CommonWords): string {
  return exerciseCaptionParts(ex, c).join(' · ')
}

/** A "·"-joined line ("Chest · Triceps · Abs") split into its items, for a wrapping MetaLine. */
export function metaParts(line: string | null | undefined): string[] {
  return (line ?? '').split(/\s+·\s+/).map((x) => x.trim()).filter(Boolean)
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

/* ───────────────────────── bidi ───────────────────────── */

/**
 * Number runs that must stay LTR in Hebrew text: 45°, 15–20°, 1.5×, 60%, and bare ranges
 * ("8–10 ס״מ", "25-35"), which the bidi algorithm would otherwise show as "10–8".
 */
const NUMBER_RUN = /\d+(?:[.,]\d+)?(?:\s?[–-]\s?\d+(?:[.,]\d+)?)?\s?[°×%]|\d+(?:[.,]\d+)?\s?[–-]\s?\d+(?:[.,]\d+)?/g

export function splitNumberRuns(text: string): Array<{ text: string; num: boolean }> {
  const out: Array<{ text: string; num: boolean }> = []
  let last = 0
  for (const m of text.matchAll(NUMBER_RUN)) {
    const at = m.index ?? 0
    if (at > last) out.push({ text: text.slice(last, at), num: false })
    out.push({ text: m[0], num: true })
    last = at + m[0].length
  }
  if (last < text.length || !out.length) out.push({ text: text.slice(last), num: false })
  return out
}

/* ───────────────────────── notes ───────────────────────── */

export interface NoteParagraph {
  /** Short lead ("Angle recommendation:"), sentence-cased; null when the paragraph has none. */
  lead: string | null
  body: string
}

/**
 * Sentence boundaries: ". " followed by a capital, a Hebrew letter, a digit-free quote or bracket.
 * Not after an abbreviation ("(e.g. 'Range: 4')" stays one sentence).
 */
const SENTENCE_END = /(?<=[.!?])(?<!\b(?:[Ee]\.g|[Ii]\.e|vs|approx|cf)\.)\s+(?=[A-Zא-ת'"‘“(])/

/** "ANGLE RECOMMENDATION:" / "Grip width:" / "המלצת זווית:" at the start of a sentence. */
function leadOf(sentence: string): { lead: string; rest: string } | null {
  const i = sentence.indexOf(':')
  if (i < 2 || i > 48) return null
  const lead = sentence.slice(0, i).trim()
  if (/\d/.test(lead)) return null
  const caps = /^[A-Z][A-Z\s()'’-]+$/.test(lead)
  if (!caps && lead.split(/\s+/).length > 5) return null
  const pretty = caps ? lead[0] + lead.slice(1).toLowerCase() : lead
  return { lead: `${pretty}:`, rest: sentence.slice(i + 1).trim() }
}

/**
 * Split long coaching notes into paragraphs. A sentence that opens with a short
 * "Lead:" starts a new paragraph; other sentences join the current one.
 */
export function noteParagraphs(text: string): NoteParagraph[] {
  const sentences = text.split(SENTENCE_END).map((s) => s.trim()).filter(Boolean)
  const out: NoteParagraph[] = []
  for (const s of sentences) {
    const l = leadOf(s)
    if (l || !out.length) out.push({ lead: l?.lead ?? null, body: l ? l.rest : s })
    else out[out.length - 1].body += ` ${s}`
  }
  return out
}

/**
 * Collapsed view of long notes: whole sentences up to about `max` characters
 * (at least one). Returns the input array unchanged when everything fits.
 */
export function notePreview(paragraphs: NoteParagraph[], max = 280): NoteParagraph[] {
  const total = paragraphs.reduce((n, p) => n + p.body.length + (p.lead?.length ?? 0), 0)
  if (total <= max * 1.4) return paragraphs
  const out: NoteParagraph[] = []
  let chars = 0
  for (const p of paragraphs) {
    const sentences = p.body.split(SENTENCE_END)
    let body = ''
    for (const s of sentences) {
      if ((out.length || body) && chars + s.length > max) break
      body = body ? `${body} ${s}` : s
      chars += s.length
    }
    if (body) out.push({ lead: p.lead, body })
    if (body !== p.body || chars >= max) break
  }
  return out
}

/* ───────────────────────── cue details ───────────────────────── */

/** "בדיקה:", "הטעות הנפוצה:", "Self-check:", "The feel:": up to 3 short words, no digits. */
function detailLead(sentence: string): { lead: string; rest: string } | null {
  // A lead never opens with a quote or bracket ("'Range: 4')" is not a lead).
  const m = /^([^\s:.,;0-9'"‘“([][^\s:.,;0-9]*(?:\s[^\s:.,;0-9]+){0,2}):\s+(\S[\s\S]*)$/.exec(sentence)
  if (!m || m[1].length > 22) return null
  return { lead: `${m[1]}:`, rest: m[2] }
}

/**
 * A cue's "?" explanation as reading paragraphs: the explanation first, then each sentence that
 * opens with a short lead ("Self-check:", "הטעות הנפוצה:") starts its own paragraph with that lead
 * (later sentences join it).
 */
export function detailParagraphs(text: string): NoteParagraph[] {
  const sentences = text.split(SENTENCE_END).map((s) => s.trim()).filter(Boolean)
  const out: NoteParagraph[] = []
  for (const s of sentences) {
    const l = out.length ? detailLead(s) : null
    if (l || !out.length) out.push({ lead: l?.lead ?? null, body: l ? l.rest : s })
    else out[out.length - 1].body += ` ${s}`
  }
  return out
}
