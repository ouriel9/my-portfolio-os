import { describe, expect, it } from 'vitest'
import { getBuiltinExercise } from '@/data/library'
import { notePreview, noteParagraphs, parseTempo, sourceLabel, splitLead, splitNumberRuns } from './text'

describe('parseTempo', () => {
  it('reads the 4-digit code with any separator', () => {
    expect(parseTempo('2-1-1-0: a 2 s controlled descent.')).toEqual({
      code: '2-1-1-0',
      parts: [2, 1, 1, 0],
      explanation: 'A 2 s controlled descent.',
    })
    expect(parseTempo('3-0-1-1 – slow lowering')?.parts).toEqual([3, 0, 1, 1])
    expect(parseTempo('2-0-1-2 — a controlled lowering')?.code).toBe('2-0-1-2')
  })
  it('returns null without a code', () => {
    expect(parseTempo('Isometric hold — no lowering or lifting phases')).toBeNull()
  })
})

describe('splitLead', () => {
  it('splits English at the first sentence', () => {
    expect(splitLead('Flaring the elbows to 90°. This shifts stress onto the shoulder.')).toEqual([
      'Flaring the elbows to 90°.',
      'This shifts stress onto the shoulder.',
    ])
  })
  it('splits Hebrew at the colon', () => {
    expect(splitLead('מרפקים פתוחים ל-90 מעלות: מעמיס על מפרק הכתף.')).toEqual(['מרפקים פתוחים ל-90 מעלות:', 'מעמיס על מפרק הכתף.'])
  })
  it('keeps short or unbroken lines whole', () => {
    expect(splitLead('Too fast.')).toEqual([null, 'Too fast.'])
  })
})

describe('splitNumberRuns', () => {
  it('isolates degree, multiply and percent runs', () => {
    expect(splitNumberRuns('לחיצת רגליים 45°')).toEqual([
      { text: 'לחיצת רגליים ', num: false },
      { text: '45°', num: true },
    ])
    expect(splitNumberRuns('כ-15–20° שיפוע, 1.5× רוחב').filter((p) => p.num).map((p) => p.text)).toEqual(['15–20°', '1.5×'])
    expect(splitNumberRuns('no numbers')).toEqual([{ text: 'no numbers', num: false }])
  })
})

describe('noteParagraphs', () => {
  it('splits the decline-bench notes into lead paragraphs (en + he)', () => {
    const ex = getBuiltinExercise('decline-barbell-bench-press')!
    const en = noteParagraphs(ex.content!.notes!.en)
    expect(en.map((p) => p.lead)).toEqual([
      'Angle recommendation:',
      'How high to raise the seat end:',
      'Terminology:',
      'Practical recommendation:',
    ])
    expect(en[0].body.startsWith('15° decline')).toBe(true)
    const he = noteParagraphs(ex.content!.notes!.he)
    expect(he[0].lead).toBe('המלצת זווית:')
    expect(he.map((p) => p.lead)).toContain('מינוח:')
    expect(he.map((p) => p.lead)).toContain('המלצה מעשית:')
  })
  it('keeps plain text as one paragraph', () => {
    expect(noteParagraphs('Keep the seat low. Squeeze at the top.')).toEqual([
      { lead: null, body: 'Keep the seat low. Squeeze at the top.' },
    ])
  })
})

describe('sourceLabel', () => {
  it('shows host + path without www or a trailing slash', () => {
    expect(sourceLabel('https://www.strongerbyscience.com/how-to-bench/')).toBe('strongerbyscience.com/how-to-bench')
    expect(sourceLabel('https://doi.org/10.1007/s40279-015-0304-0')).toBe('doi.org/10.1007/s40279-015-0304-0')
    expect(sourceLabel('not a url')).toBe('not a url')
  })
})

describe('notePreview', () => {
  it('keeps short notes whole and cuts long ones at a sentence', () => {
    const short = noteParagraphs('One. Two.')
    expect(notePreview(short)).toBe(short)
    const ex = getBuiltinExercise('decline-barbell-bench-press')!
    const all = noteParagraphs(ex.content!.notes!.en)
    const p = notePreview(all, 280)
    expect(p).not.toBe(all)
    expect(p[0].lead).toBe('Angle recommendation:')
    expect(p[0].body.startsWith('15° decline (acceptable range 10–20°).')).toBe(true)
    expect(p.reduce((n, x) => n + x.body.length, 0)).toBeLessThan(400)
  })
})
