import { describe, expect, it } from 'vitest'
import type { Program } from '@/core/types'
import { TEMPLATES } from '@/data/programs'
import { relocalizeProgram } from './relocalize'

/** A program as installed before templates recorded their origin (no `templateId`). */
const build = (id: string, locale: 'he' | 'en'): Program => {
  const { templateId: _origin, ...p } = TEMPLATES.find((t) => t.id === id)!.build(locale)
  return p
}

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

  it('leaves a template program alone once the user edited any of its text (no recorded origin)', () => {
    const he = build('my-ab', 'he')
    const renamed: Program = { ...he, name: 'התוכנית של דנה' }
    const refocused: Program = { ...he, workouts: [{ ...he.workouts[0], focus: 'חזה בלבד' }, he.workouts[1]] }
    expect(relocalizeProgram(renamed, 'he', 'en')).toBeNull()
    expect(relocalizeProgram(refocused, 'he', 'en')).toBeNull()
  })

  it('still follows the language when the workouts were only reordered', () => {
    const he = build('ppl', 'he')
    const out = relocalizeProgram({ ...he, workouts: [he.workouts[2], he.workouts[0], he.workouts[1]] }, 'he', 'en')!
    expect(out.workouts.map((w) => w.name)).toEqual(['Legs', 'Push', 'Pull'])
  })

  it('never renames names the user typed that happen to equal template text', () => {
    const w = (id: string, name: string, focus?: string) => ({ id, name, focus, exercises: [] })
    const split: Program = { id: 'p', name: 'My split', createdAt: 0, updatedAt: 0, workouts: [w('1', 'Upper'), w('2', 'Lower')] }
    const ppl: Program = {
      id: 'q',
      name: 'Full body',
      createdAt: 0,
      updatedAt: 0,
      workouts: [w('1', 'Push'), w('2', 'Pull'), w('3', 'Legs', 'Quads & glutes')],
    }
    // Same workout names and focus lines as the template, but the user's own program name.
    const en = build('upper-lower', 'en')
    const lookalike: Program = { ...en, name: 'Upper/Lower' }
    expect(relocalizeProgram(split, 'en', 'he')).toBeNull()
    expect(relocalizeProgram(ppl, 'en', 'he')).toBeNull()
    expect(relocalizeProgram(lookalike, 'en', 'he')).toBeNull()
  })

  it('with a recorded template origin, rewrites every string that still matches and keeps edits', () => {
    const he = build('my-ab', 'he')
    const en = build('my-ab', 'en')
    const edited = {
      ...he,
      templateId: 'my-ab',
      name: 'התוכנית של דנה',
      workouts: [{ ...he.workouts[0], focus: 'חזה בלבד' }, he.workouts[1]],
    } as Program
    const out = relocalizeProgram(edited, 'he', 'en')!
    expect(out.name).toBe('התוכנית של דנה')
    expect(out.workouts[0].focus).toBe('חזה בלבד')
    expect(out.workouts[1].focus).toBe(en.workouts[1].focus)
  })

  it('a template install records its origin, so the language still follows after a rename', () => {
    const he = TEMPLATES.find((t) => t.id === 'ppl')!.build('he')
    expect(he.templateId).toBe('ppl')
    const out = relocalizeProgram({ ...he, name: 'הפיצול שלי' }, 'he', 'en')!
    expect(out.name).toBe('הפיצול שלי')
    expect(out.workouts.map((w) => w.name)).toEqual(['Push', 'Pull', 'Legs'])
  })

  it('does nothing when the language does not change or the text is already current', () => {
    const en = build('upper-lower', 'en')
    expect(relocalizeProgram(en, 'en', 'en')).toBeNull()
    expect(relocalizeProgram(en, 'he', 'en')).toBeNull()
  })
})
