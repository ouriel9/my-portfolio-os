import { describe, expect, it } from 'vitest'
import { EXERCISE_META } from '@/data/exerciseMeta'
import { GENERATED_EXERCISES } from '@/data/exercises.generated'
import { splitLead } from '@/features/exercises/text'

/**
 * Hebrew coaching text is written in the gender-neutral infinitive ("לשכב", "לתפוס"),
 * never the masculine imperative/future or 2nd-person pronouns (D14, copy rules).
 * Nouns that share a spelling with an imperative (מתח, צעד, עמוד השדרה, הגב הרחב,
 * לחץ דם, אחוז, קפל הירך) are not in the list or are excluded by context.
 */
const IMPERATIVES = [
  'שכב', 'תפוס', 'סגור', 'הנח', 'קרב', 'משוך', 'צור', 'הצב', 'דחוף', 'הורד', 'קח', 'נעל', 'גע', 'שמור', 'נשום',
  'נשוף', 'שאף', 'החזק', 'כוון', 'כוונן', 'שב', 'התחל', 'כווץ', 'עצור', 'כופף', 'רד', 'הרם', 'רשום', 'חזור',
  'עבוד', 'תן', 'הטה', 'הוסף', 'סיים', 'מקם', 'התכופף', 'השתמש', 'בחר', 'קבע', 'יישר', 'בדוק', 'הימנע',
  'היתלה', 'שחרר', 'היכנס', 'הכנס', 'קום', 'הישאר', 'החזר', 'הסתובב', 'סובב', 'התיישר', 'תלה', 'כרע', 'הובל',
  'הצמד', 'הוצא', 'התרומם', 'הושט', 'קפוץ', 'התקדם', 'חבק', 'השאר', 'שקול', 'ודא', 'הברג', 'לבש', 'התרחק',
]
const PRONOUNS = ['אתה', 'שלך', 'לך', 'ממך', 'אליך', 'אותך', 'עצמך', 'עליך', 'מאחוריך']
const B = '(?:^|[\\s(,.:;״"\'—–־-])'
const E = '(?=$|[\\s,.:;)״"\'—–־-])'
const MASCULINE_RE = new RegExp(`${B}ו?(?:${[...IMPERATIVES, ...PRONOUNS].join('|')}|אל ת[א-ת]+)${E}`)
/** Adjectives spelled like an imperative: "אגודל סגור" (a closed thumb), "הצד החזק" (the strong side). */
const ADJECTIVES = /אגודל סגור|(?:צד|על) החזק/g
const MASCULINE = { test: (s: string) => MASCULINE_RE.test(s.replace(ADJECTIVES, '')) }

function heStrings() {
  const out: Array<[string, string]> = []
  for (const ex of GENERATED_EXERCISES) {
    const c = ex.content
    for (const [k, v] of Object.entries({ setup: c.setup, execution: c.execution, cues: c.cues, mistakes: c.mistakes })) {
      for (const s of v?.he ?? []) out.push([`${ex.id}.${k}`, s])
    }
    if (c.breathing?.he) out.push([`${ex.id}.breathing`, c.breathing.he])
    if (c.notes?.he) out.push([`${ex.id}.notes`, c.notes.he])
    if (c.tempo?.he) out.push([`${ex.id}.tempo`, c.tempo.he])
  }
  return out
}

describe('Hebrew exercise content', () => {
  it('uses the gender-neutral infinitive, not masculine imperatives or pronouns', () => {
    const hits = heStrings().filter(([, s]) => MASCULINE.test(s)).map(([where, s]) => `${where}: ${s}`)
    expect(hits).toEqual([])
  })
  it('joins a Hebrew prefix to a number with a maqaf, not a hyphen', () => {
    const hits = heStrings().filter(([, s]) => /(?:^|[\s(])[בהוכלמש]{1,3}-\d/.test(s)).map(([where]) => where)
    expect(hits).toEqual([])
  })
})

/**
 * D65 (3.2 cue review): every library exercise carries every coaching field in every language, and
 * the lines a lifter reads mid-set stay short. A rich cue's line fits two lines of the cue row at
 * 360 px (the character caps are the proxy; `node scripts/cue-lines.mjs` measures it in the app
 * font), a v1 key cue one short line, and each mistake opens with a lead the page can bold.
 */
describe('exercise coaching content is complete and short', () => {
  const LISTS = ['setup', 'execution', 'cues', 'mistakes'] as const
  const TEXTS = ['breathing', 'notes', 'tempo'] as const
  const len = (s: string) => [...s].length

  it('every exercise has every field in he, en and fr, lists of the same length (D74)', () => {
    const bad: string[] = []
    for (const ex of GENERATED_EXERCISES) {
      const c = ex.content
      if (!ex.name.fr?.trim() || ex.name.fr === ex.name.en) bad.push(`${ex.id}.name: no French name`)
      for (const k of LISTS) {
        const he = c[k]?.he ?? []
        const en = c[k]?.en ?? []
        const fr = c[k]?.fr ?? []
        if (!he.length || he.length !== en.length || fr.length !== en.length) bad.push(`${ex.id}.${k}: ${he.length} he / ${en.length} en / ${fr.length} fr`)
        if ([...he, ...en, ...fr].some((s) => !s.trim())) bad.push(`${ex.id}.${k}: an empty item`)
      }
      for (const k of TEXTS) if (!c[k]?.he?.trim() || !c[k]?.en?.trim() || !c[k]?.fr?.trim()) bad.push(`${ex.id}.${k}: missing in he, en or fr`)
      if (!c.sources?.length) bad.push(`${ex.id}.sources: none`)
    }
    expect(bad).toEqual([])
  })

  it('the tempo code is the same in every language (a timed hold has none)', () => {
    const code = (s?: string) => /^\s*(\d{1,2}-\d{1,2}-\d{1,2}-\d{1,2})\s*:/.exec(s ?? '')?.[1]
    const timed = (id: string) => EXERCISE_META[id]?.logType === 'duration'
    const bad = GENERATED_EXERCISES.filter((ex) =>
      timed(ex.id)
        ? !!code(ex.content.tempo?.en) || !!code(ex.content.tempo?.he) || !!code(ex.content.tempo?.fr)
        : !code(ex.content.tempo?.en) || code(ex.content.tempo?.en) !== code(ex.content.tempo?.he) || code(ex.content.tempo?.en) !== code(ex.content.tempo?.fr),
    )
    expect(bad.map((ex) => ex.id)).toEqual([])
  })

  it('a rich cue fits two lines at 360 px, a key cue one short line', () => {
    const long: string[] = []
    for (const ex of GENERATED_EXERCISES) {
      for (const r of ex.content.richCues ?? []) {
        if (len(r.text.he) > 56) long.push(`${ex.id}.${r.id}.he (${len(r.text.he)})`)
        if (len(r.text.en) > 60) long.push(`${ex.id}.${r.id}.en (${len(r.text.en)})`)
        if (len(r.text.fr) > 64) long.push(`${ex.id}.${r.id}.fr (${len(r.text.fr)})`)
      }
      for (const s of ex.content.cues.he) if (len(s) > 40) long.push(`${ex.id} key cue he: ${s}`)
      for (const s of ex.content.cues.en) if (len(s) > 45) long.push(`${ex.id} key cue en: ${s}`)
    }
    expect(long).toEqual([])
  })

  it('every mistake opens with a lead the page bolds', () => {
    const bad = GENERATED_EXERCISES.flatMap((ex) =>
      (['he', 'en'] as const).flatMap((l) => ex.content.mistakes[l].filter((s) => splitLead(s)[0] === null).map((s) => `${ex.id}.${l}: ${s}`)),
    )
    expect(bad).toEqual([])
  })
})
