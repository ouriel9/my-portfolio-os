/**
 * The stretch items and templates (V3-SPEC §9, §11, stretching.md §5-§6): the data contract, the
 * evidence-safe copy rule (§9.1), D14 Hebrew, the no-equipment rule (decision 32), the template
 * times against the research (±5 %), weekly volume untouched.
 */
import { describe, expect, it } from 'vitest'
import { setsPerMuscle } from '@/core/stats'
import { GROUP_MAIN_MUSCLE, MUSCLES } from '@/core/types'
import { routineSeconds } from '@/features/stretching/lib/expand'
import { routineFromTemplate } from '@/features/stretching/lib/seed'
import { stretchStillItem } from '@/demo3d/still/stretchStills'
import { STRETCH_ITEMS, STRETCH_TARGETS, getStretchItem, stretchMeta } from './stretches'
import { SLEEPER_SLOT, STRETCH_TEMPLATES } from './stretchTemplates'

const texts = (): Array<[string, string]> => {
  const out: Array<[string, string]> = []
  for (const e of STRETCH_ITEMS) {
    const add = (where: string, he?: string, en?: string) => {
      if (he != null) out.push([`${e.id} ${where} he`, he])
      if (en != null) out.push([`${e.id} ${where} en`, en])
    }
    add('name', e.name.he, e.name.en)
    for (const a of e.aliases?.he ?? []) add('alias', a)
    for (const k of ['setup', 'execution', 'cues', 'mistakes'] as const) {
      for (const s of e.content?.[k].he ?? []) add(k, s)
      for (const s of e.content?.[k].en ?? []) out.push([`${e.id} ${k} en`, s])
    }
    for (const r of e.content?.richCues ?? []) {
      add('rich', r.text.he, r.text.en)
      add('rich detail', r.detail.he, r.detail.en)
    }
    if (e.content?.notes) add('notes', e.content.notes.he, e.content.notes.en)
    if (e.hold?.pnf) add('pnf', e.hold.pnf.cue.he, e.hold.pnf.cue.en)
    const m = stretchMeta(e.id)!
    add('dose', m.dose.he, m.dose.en)
    for (const s of m.stop) add('stop', s.he, s.en)
  }
  for (const tpl of STRETCH_TEMPLATES) {
    out.push([`${tpl.id} name he`, tpl.name.he], [`${tpl.id} blurb he`, tpl.blurb.he], [`${tpl.id} name en`, tpl.name.en], [`${tpl.id} blurb en`, tpl.blurb.en])
  }
  return out
}

describe('stretch items', () => {
  it('has the 30 research items with unique ids and kinds', () => {
    expect(STRETCH_ITEMS).toHaveLength(30)
    expect(new Set(STRETCH_ITEMS.map((e) => e.id)).size).toBe(30)
    expect(STRETCH_ITEMS.map((e) => stretchMeta(e.id)!.n)).toEqual(Array.from({ length: 30 }, (_, i) => i + 1))
    for (const e of STRETCH_ITEMS) {
      expect(['stretch', 'mobility', 'drill']).toContain(e.kind)
      expect(e.group).toBe('mobility')
      expect(e.logType).toBe('duration')
      expect(e.primary).toEqual([])
      expect(e.secondary).toEqual([])
      expect(e.hold?.defaultSec).toBeGreaterThan(0)
      expect(e.animation).toBeNull()
    }
  })

  it('names, cues and stop signs exist in both languages', () => {
    for (const e of STRETCH_ITEMS) {
      expect(e.name.he.length).toBeGreaterThan(2)
      expect(e.name.en.length).toBeGreaterThan(2)
      expect(e.content!.execution.he.length).toBe(e.content!.execution.en.length)
      expect(e.content!.execution.he.length).toBeGreaterThan(0)
      expect(e.content!.mistakes.he.length).toBe(e.content!.mistakes.en.length)
      expect(e.content!.mistakes.he.length).toBeGreaterThan(0)
      expect(stretchMeta(e.id)!.stop.length).toBe(e.content!.mistakes.he.length)
    }
  })

  it('a sided item names what "right" means', () => {
    for (const e of STRETCH_ITEMS) if (e.perSide) expect(e.sideRef?.he && e.sideRef.en).toBeTruthy()
    expect(getStretchItem('half-kneeling-hip-flexor')!.sideRef!.en).toMatch(/kneeling/i)
  })

  it('PNF items carry the 5 s push and its cue', () => {
    for (const id of ['half-kneeling-hip-flexor', 'supine-hamstring']) {
      const pnf = getStretchItem(id)!.hold!.pnf!
      expect(pnf.pushSec).toBe(5)
      expect(pnf.cue.he).toBeTruthy()
      expect(pnf.cue.en).toBeTruthy()
    }
  })

  it('the copy never claims injury prevention or faster recovery (§9.1)', () => {
    const bad = /מונע|מניעת|מזרז|החלמה מהירה|התאוששות מהירה|prevent|reduces? (the )?risk|faster recovery|speeds? (up )?recovery|heal faster|injur/i
    for (const [where, s] of texts()) expect(s, where).not.toMatch(bad)
  })

  it('Hebrew is gender-neutral (D14): no אתה / שלך / לך / תרגיש', () => {
    const bad = /(^|[\s"'(״׳])(אתה|שלך|שלכם|לך|לכם|אותך|תרגיש|תרגישי|תעשה|תעשי|תנשום|תנשמי)([\s.,:;!?"')״׳]|$)/
    for (const [where, s] of texts()) if (where.endsWith(' he')) expect(s, where).not.toMatch(bad)
  })

  it('no English text names equipment the owner has not got (decision 32)', () => {
    // Items may MENTION a band or a strap only to say what the no-equipment version replaces
    // (aliases and substitution notes); steps, setup, stop signs and names never ask for one.
    const gear = /\b(strap|towel(?! between)|band|bench|door ?frame|fence|bike|jump rope|goblet)\b/i
    for (const e of STRETCH_ITEMS) {
      const own = [e.name.en, ...e.content!.setup.en, ...e.content!.execution.en, ...e.content!.mistakes.en, ...e.content!.richCues?.flatMap((r) => [r.text.en, r.detail.en]) ?? []]
      for (const s of own) expect(s, `${e.id}: ${s}`).not.toMatch(gear)
    }
  })

  it('stretched muscles are real muscle ids and never counted as volume', () => {
    const ids = new Set<string>(MUSCLES)
    for (const e of STRETCH_ITEMS) for (const m of e.stretched ?? []) expect(ids.has(m)).toBe(true)
    expect(GROUP_MAIN_MUSCLE.mobility).toBeNull()
    const sets = STRETCH_ITEMS.map((e) => ({ exerciseId: e.id, done: true, kind: 'normal' as const, reps: null, durationSec: 30, weightKg: null, rpe: null }))
    const lookup = (id: string) => getStretchItem(id)
    expect(setsPerMuscle(sets as never, lookup as never)).toEqual({})
    // The same with a stretch item that lost its kind (a custom copy in group mobility, empty primary).
    expect(setsPerMuscle(sets as never, ((id: string) => ({ ...getStretchItem(id)!, kind: undefined })) as never)).toEqual({})
    expect(Object.keys(setsPerMuscle(sets as never, lookup as never))).not.toContain('undefined')
  })

  it('every item with a still resolves in the stills lookup (ids are the research slugs)', () => {
    for (const e of STRETCH_ITEMS) {
      const visual = stretchMeta(e.id)!.visual
      if (visual === 'text') expect(stretchStillItem(e.id), e.id).toBeUndefined()
      else expect(stretchStillItem(e.id), e.id).toBe(stretchMeta(e.id)!.n)
    }
  })

  it('the priority targets point at real items', () => {
    for (const t of STRETCH_TARGETS) for (const id of t.items) expect(getStretchItem(id), id).toBeTruthy()
    expect(getStretchItem('sleeper-modified') && stretchMeta('sleeper-modified')!.optIn).toBe(true)
  })
})

describe('templates', () => {
  it('five bundled routines, every item exists', () => {
    expect(STRETCH_TEMPLATES.map((t) => t.id)).toEqual(['t1-pre-tennis', 't2-a-cooldown', 't2-b-cooldown', 't3-mobility', 'quick-5'])
    for (const t of STRETCH_TEMPLATES) for (const s of t.slots) expect(getStretchItem(s.item), `${t.id} ${s.item}`).toBeTruthy()
  })

  it('times match the research script within 5 %, with the no-equipment substitutions', () => {
    for (const t of STRETCH_TEMPLATES) {
      const r = routineFromTemplate(t, 0)
      const sec = routineSeconds(r.exercises, 'right')
      expect(Math.abs(sec - t.researchSec) / t.researchSec, `${t.id}: ${sec} s vs ${t.researchSec} s`).toBeLessThan(0.05)
    }
    // The exact research figures: T1 542 s, T2-A 398 s, T2-B 415 s, T3 1128 s, Quick 5 300 s.
    expect(STRETCH_TEMPLATES.map((t) => routineSeconds(routineFromTemplate(t, 0).exercises, 'right'))).toEqual([542, 398, 415, 1128, 300])
  })

  it('T3 with the opt-in sleeper is 20.1 min, and without the raise 17.6 min', () => {
    const t3 = STRETCH_TEMPLATES.find((t) => t.id === 't3-mobility')!
    const withSleeper = routineFromTemplate(t3, 0, [], true)
    expect(withSleeper.exercises.some((s) => s.exerciseId === SLEEPER_SLOT.item)).toBe(true)
    expect(routineSeconds(withSleeper.exercises)).toBe(1203) // 20.05 min, the research's 20.1
    expect(routineSeconds(withSleeper.exercises.filter((s) => s.exerciseId !== 'raise-easy')) / 60).toBeGreaterThan(18.8)
    expect(routineSeconds(routineFromTemplate(t3, 0).exercises.filter((s) => s.exerciseId !== 'raise-easy')) / 60).toBeCloseTo(17.6, 1)
  })

  it('only T1 is guide only; only the cool-downs are offered after a workout', () => {
    expect(STRETCH_TEMPLATES.filter((t) => !t.record).map((t) => t.id)).toEqual(['t1-pre-tennis'])
    expect(STRETCH_TEMPLATES.filter((t) => t.offerFor).map((t) => [t.id, t.offerFor])).toEqual([['t2-a-cooldown', 'A'], ['t2-b-cooldown', 'B']])
  })
})
