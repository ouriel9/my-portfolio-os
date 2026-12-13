import { describe, expect, it } from 'vitest'
import { TEMPLATES } from '@/data/programs'
import { localizedFocus } from './focus'

const ab = (l: 'he' | 'en') => TEMPLATES.find((t) => t.id === 'my-ab')!.build(l)

describe('localizedFocus', () => {
  it('shows an untouched template focus line in the current language, both ways', () => {
    const he = ab('he').workouts[0].focus!
    const en = ab('en').workouts[0].focus!
    expect(localizedFocus(en, 'he')).toBe(he)
    expect(localizedFocus(he, 'en')).toBe(en)
    expect(localizedFocus(he, 'he')).toBe(he)
  })
  it('keeps a focus line the user wrote', () => {
    expect(localizedFocus('Chest day, heavy', 'he')).toBe('Chest day, heavy')
    expect(localizedFocus('', 'en')).toBe('')
    expect(localizedFocus(undefined, 'en')).toBe('')
  })
})
