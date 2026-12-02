import { describe, expect, it } from 'vitest'
import { TEMPLATES } from '@/data/programs'
import type { Program } from '@/core/types'
import { localizeProgram, localizeTemplateText } from './localize'

const myAB = TEMPLATES.find((t) => t.id === 'my-ab')!

describe('template text localization', () => {
  it('shows an English-installed template program in Hebrew, and back', () => {
    const en = myAB.build('en')
    const he = myAB.build('he')
    const shown = localizeProgram(en, 'he')
    expect(shown.name).toBe(he.name)
    expect(shown.workouts.map((w) => [w.name, w.focus])).toEqual(he.workouts.map((w) => [w.name, w.focus]))
    expect(shown.workouts.map((w) => w.id)).toEqual(en.workouts.map((w) => w.id))
    expect(localizeProgram(he, 'en').workouts[0].focus).toBe('Chest · Triceps · Shoulders · Abs')
  })

  it('returns the same object when everything is already in that language or user-typed', () => {
    const he = myAB.build('he')
    expect(localizeProgram(he, 'he')).toBe(he)
    const custom: Program = { ...he, name: 'שלי', workouts: [{ ...he.workouts[0], name: 'Push day', focus: 'Chest only' }] }
    expect(localizeProgram(custom, 'en')).toBe(custom)
  })

  it('translates only the fields that are still template text', () => {
    const en = myAB.build('en')
    const edited: Program = { ...en, name: 'Summer cut', workouts: [{ ...en.workouts[0], focus: 'Chest first' }, en.workouts[1]] }
    const shown = localizeProgram(edited, 'he')
    expect(shown.name).toBe('Summer cut')
    expect(shown.workouts[0].focus).toBe('Chest first')
    expect(shown.workouts[1].focus).toBe('גב · יד קדמית · רגליים')
  })

  it('maps every template text to one consistent translation', () => {
    for (const tpl of TEMPLATES) {
      for (const [a, b] of [
        ['he', 'en'],
        ['en', 'he'],
      ] as const) {
        const from = tpl.build(a)
        const to = tpl.build(b)
        expect(localizeTemplateText(from.name, b)).toBe(to.name)
        from.workouts.forEach((w, i) => {
          expect(localizeTemplateText(w.name, b)).toBe(to.workouts[i].name)
          expect(localizeTemplateText(w.focus!, b)).toBe(to.workouts[i].focus)
        })
      }
    }
    expect(localizeTemplateText('Something else', 'he')).toBe('Something else')
  })
})
