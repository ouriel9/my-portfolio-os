import { describe, expect, it } from 'vitest'
import { GENERATED_EXERCISES } from '@/data/exercises.generated'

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
const MASCULINE = new RegExp(`${B}ו?(?:${[...IMPERATIVES, ...PRONOUNS].join('|')}|אל ת[א-ת]+)${E}`)

function heStrings() {
  const out: Array<[string, string]> = []
  for (const ex of GENERATED_EXERCISES) {
    const c = ex.content
    for (const [k, v] of Object.entries({ setup: c.setup, execution: c.execution, cues: c.cues, mistakes: c.mistakes })) {
      for (const s of v?.he ?? []) out.push([`${ex.id}.${k}`, s])
    }
    if (c.breathing?.he) out.push([`${ex.id}.breathing`, c.breathing.he])
    if (c.notes?.he) out.push([`${ex.id}.notes`, c.notes.he])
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
