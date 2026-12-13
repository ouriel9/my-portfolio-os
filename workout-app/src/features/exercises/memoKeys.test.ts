import { describe, expect, it } from 'vitest'
import { getBuiltinExercise } from '@/data/library'
import { compactSummary, isNumericValue, memoKeyId, memoKeyTaken, orderMemos, prunePending, suggestedMemoKeys, wantsNumericKeyboard, withPending } from './memoKeys'

const t = { pulleySummary: (h: string) => `פולי: ${h}`, mineSummary: (v: string) => `שלי: ${v}` }

describe('memo keys', () => {
  it('recognises suggested keys in both languages and the v1 presets', () => {
    expect(memoKeyId('גובה פולי')).toBe('pulley')
    expect(memoKeyId('Pulley height')).toBe('pulley')
    expect(memoKeyId('מושב')).toBe('seat')
    expect(memoKeyId('כרית גב')).toBe('backrest')
    expect(memoKeyId('רפידה')).toBe('pad')
    expect(memoKeyId('ווים')).toBe('hooks')
    expect(memoKeyId('נקודת התחלה')).toBe('start')
    expect(memoKeyId('Start position')).toBe('start')
    expect(memoKeyId('ידית')).toBeNull()
  })

  it('suggests the pulley for cable towers and the settings a machine card names', () => {
    expect(suggestedMemoKeys(getBuiltinExercise('cable-reverse-fly'))).toEqual(['pulley'])
    expect(suggestedMemoKeys(getBuiltinExercise('rope-triceps-pushdown'))).toEqual(['pulley'])
    // Seat height, start position (arm range), handles, back pad.
    expect(suggestedMemoKeys(getBuiltinExercise('pec-deck'))).toEqual(['seat', 'backrest', 'start'])
    // Leg roller, knee alignment, start position, handles: a lying machine has no seat or backrest.
    expect(suggestedMemoKeys(getBuiltinExercise('lying-leg-curl'))).toEqual(['pad', 'start'])
    // Seat height, elbows on the pivot, handle, start position: the arm pad itself does not move.
    expect(suggestedMemoKeys(getBuiltinExercise('preacher-curl-machine'))).toEqual(['seat', 'start'])
    expect(suggestedMemoKeys(getBuiltinExercise('leg-extension'))).toEqual(['backrest', 'pad', 'start'])
    expect(suggestedMemoKeys(getBuiltinExercise('ab-crunch-machine'))).toEqual(['seat', 'pad'])
    expect(suggestedMemoKeys(getBuiltinExercise('hip-adduction-machine'))).toEqual(['start'])
    for (const id of ['lying-leg-curl', 'hip-abduction-machine', 'leg-press']) {
      expect(suggestedMemoKeys(getBuiltinExercise(id)), id).not.toContain('seat')
    }
    expect(suggestedMemoKeys(getBuiltinExercise('preacher-curl-machine'))).not.toContain('backrest')
    expect(suggestedMemoKeys({ equipment: 'cable', content: undefined })).toEqual(['pulley'])
    expect(suggestedMemoKeys({ equipment: 'machine', content: undefined })).toEqual(['seat', 'backrest', 'pad'])
    expect(suggestedMemoKeys({ equipment: 'bodyweight', content: undefined })).toEqual([])
    expect(suggestedMemoKeys(null)).toEqual([])
  })

  it('reads the setup card for benches and racks', () => {
    const curl = getBuiltinExercise('seated-dumbbell-curl')
    if (curl?.content?.setupCard?.machine?.length) expect(suggestedMemoKeys(curl)).toEqual(expect.arrayContaining(['seat', 'backrest']))
    const bench = getBuiltinExercise('barbell-bench-press')
    if (bench?.content?.setupCard?.machine?.length) expect(suggestedMemoKeys(bench)).toContain('hooks')
  })

  it('picks the numeric keyboard for numbers and known keys', () => {
    expect(isNumericValue('14')).toBe(true)
    expect(isNumericValue('12,5')).toBe(true)
    expect(isNumericValue('14L')).toBe(false)
    expect(wantsNumericKeyboard('גובה פולי', '')).toBe(true)
    expect(wantsNumericKeyboard('ידית', '')).toBe(false)
    expect(wantsNumericKeyboard('ידית', '3')).toBe(true)
    expect(wantsNumericKeyboard('מושב', 'נמוך')).toBe(false)
  })

  it('puts the pulley first and builds the focus summary', () => {
    const items = [
      { key: 'מושב', value: '3' },
      { key: 'גובה פולי', value: '14' },
    ]
    expect(orderMemos(items).map((i) => i.key)).toEqual(['גובה פולי', 'מושב'])
    expect(compactSummary('מעט מעל הכתף', items, t)).toEqual(['פולי: מעט מעל הכתף', 'שלי: 14', 'מושב: 3'])
    expect(compactSummary(null, items, t)).toEqual(['מושב: 3', 'גובה פולי: 14'])
    expect(compactSummary('הכי גבוה', [], t)).toEqual(['פולי: הכי גבוה'])
  })

  it('refuses a custom name that is empty or already used', () => {
    const items = [
      { key: 'גובה פולי', value: '14' },
      { key: 'Seat', value: '3' },
    ]
    expect(memoKeyTaken(items, 'גובה פולי')).toBe(true)
    expect(memoKeyTaken(items, '  seat ')).toBe(true) // trimmed, any case
    expect(memoKeyTaken(items, 'ידית')).toBe(false)
    expect(memoKeyTaken(items, '   ')).toBe(false) // empty is "required", not "taken"
  })

  it('shows writes in flight over the saved rows until they land', () => {
    const saved = [
      { key: 'גובה פולי', value: '14' },
      { key: 'מושב', value: '3' },
    ]
    const pending = new Map<string, string | null>([
      ['גובה פולי', '15'],
      ['מושב', null],
      ['ידית', 'חבל'],
    ])
    expect(withPending(saved, pending)).toEqual([
      { key: 'גובה פולי', value: '15' },
      { key: 'ידית', value: 'חבל' },
    ])
    expect(withPending(saved, new Map())).toBe(saved)
    // Nothing has landed yet: the same map.
    expect(prunePending(pending, saved)).toBe(pending)
    // The pulley value and the removal landed; the new row has not.
    const landed = [{ key: 'גובה פולי', value: '15' }]
    expect([...prunePending(pending, landed)]).toEqual([['ידית', 'חבל']])
  })
})
