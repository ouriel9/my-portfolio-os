import { describe, expect, it } from 'vitest'
import type { Program } from '@/core/types'
import { TEMPLATES } from '@/data/programs'
import { relocalizeProgram } from './relocalize'

const build = (id: string, locale: 'he' | 'en') => TEMPLATES.find((t) => t.id === id)!.build(locale)

describe('relocalizeProgram', () => {
  it('rewrites an untouched A/B program into the new language, keeping ids and slots', () => {
    const he = build('my-ab', 'he')
    const en = build('my-ab', 'en')
    const out = relocalizeProgram(he, 'he', 'en')!
    expect(out.id).toBe(he.id)
    expect(out.name).toBe(en.name)
    expect(out.workouts.map((w) => w.name)).toEqual(['A', 'B'])
    expect(out.workouts.map((w) => w.focus)).toEqual(en.workouts.map((w) => w.focus))
    expect(out.workouts.map((w) => w.id)).toEqual(he.workouts.map((w) => w.id))
    expect(out.workouts[0].exercises).toBe(he.workouts[0].exercises)
  })

  it('round-trips back to the original text', () => {
    const he = build('ppl', 'he')
    const back = relocalizeProgram(relocalizeProgram(he, 'he', 'en')!, 'en', 'he')!
    expect(back.name).toBe(he.name)
    expect(back.workouts.map((w) => [w.name, w.focus])).toEqual(he.workouts.map((w) => [w.name, w.focus]))
  })

  it('translates workout names of templates that have them (Push/Pull/Legs)', () => {
    const out = relocalizeProgram(build('ppl', 'he'), 'he', 'en')!
    expect(out.workouts.map((w) => w.name)).toEqual(['Push', 'Pull', 'Legs'])
  })

  it('never touches text the user edited', () => {
    const he = build('my-ab', 'he')
    const edited: Program = {
      ...he,
      name: 'התוכנית של דנה',
      workouts: [{ ...he.workouts[0], focus: 'חזה בלבד' }, he.workouts[1]],
    }
    const out = relocalizeProgram(edited, 'he', 'en')!
    expect(out.name).toBe('התוכנית של דנה')
    expect(out.workouts[0].focus).toBe('חזה בלבד')
    expect(out.workouts[1].focus).toBe(build('my-ab', 'en').workouts[1].focus)
  })

  it('leaves programs that did not come from a template alone', () => {
    const own: Program = {
      id: 'p1',
      name: 'Strength',
      createdAt: 0,
      updatedAt: 0,
      workouts: [{ id: 'w1', name: 'A', focus: 'Heavy day', exercises: [] }],
    }
    expect(relocalizeProgram(own, 'en', 'he')).toBeNull()
  })

  it('does nothing when the language does not change or the text is already current', () => {
    const en = build('upper-lower', 'en')
    expect(relocalizeProgram(en, 'en', 'en')).toBeNull()
    expect(relocalizeProgram(en, 'he', 'en')).toBeNull()
  })
})
