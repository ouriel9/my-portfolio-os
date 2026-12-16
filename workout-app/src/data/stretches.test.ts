/**
 * The stretch items and templates (V3-SPEC §9, §11, stretching.md §5-§6): the data contract, the
 * evidence-safe copy rule (§9.1), D14 Hebrew, the no-equipment rule (decision 32), the template
 * times against the research (±5 %), weekly volume untouched.
 */
import { describe, expect, it } from 'vitest'
import { setsPerMuscle } from '@/core/stats'
import { GROUP_MAIN_MUSCLE, MUSCLES } from '@/core/types'
import { expandRoutine, routineMinutes, routineSeconds } from '@/features/stretching/lib/expand'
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
  it('has the 30 research items and the 4 of 3.1.0 with unique ids and kinds', () => {
    expect(STRETCH_ITEMS).toHaveLength(34)
    expect(new Set(STRETCH_ITEMS.map((e) => e.id)).size).toBe(34)
    expect(STRETCH_ITEMS.map((e) => stretchMeta(e.id)!.n)).toEqual(Array.from({ length: 34 }, (_, i) => i + 1))
    expect(STRETCH_ITEMS.slice(30).map((e) => e.id)).toEqual(['neck-side', 'overhead-triceps', 'butterfly', 'supine-twist'])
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

  it('names, cues and stop signs exist in every language', () => {
    for (const e of STRETCH_ITEMS) {
      expect(e.name.he.length).toBeGreaterThan(2)
      expect(e.name.en.length).toBeGreaterThan(2)
      expect(e.name.fr.length).toBeGreaterThan(2)
      expect(e.content!.execution.he.length).toBe(e.content!.execution.en.length)
      expect(e.content!.execution.fr.length).toBe(e.content!.execution.en.length)
      expect(e.content!.execution.he.length).toBeGreaterThan(0)
      expect(e.content!.mistakes.he.length).toBe(e.content!.mistakes.en.length)
      expect(e.content!.mistakes.fr.length).toBe(e.content!.mistakes.en.length)
      expect(e.content!.mistakes.he.length).toBeGreaterThan(0)
      expect(stretchMeta(e.id)!.stop.length).toBe(e.content!.mistakes.he.length)
    }
  })

  it('a sided item names what "right" means', () => {
    for (const e of STRETCH_ITEMS) if (e.perSide) expect(e.sideRef?.he && e.sideRef.en && e.sideRef.fr).toBeTruthy()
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
  it('six bundled routines, every item exists', () => {
    expect(STRETCH_TEMPLATES.map((t) => t.id)).toEqual(['t1-pre-tennis', 't2-a-cooldown', 't2-b-cooldown', 't3-mobility', 'quick-5', 't4-full-40'])
    for (const t of STRETCH_TEMPLATES) for (const s of t.slots) expect(getStretchItem(s.item), `${t.id} ${s.item}`).toBeTruthy()
  })

  it('an item marked "alt" (offered only when editing) is in no bundled template', () => {
    for (const t of STRETCH_TEMPLATES) for (const s of t.slots) expect(stretchMeta(s.item)!.alt, `${t.id} ${s.item}`).toBeFalsy()
  })

  it('times match the research script within 5 %, with the no-equipment substitutions', () => {
    for (const t of STRETCH_TEMPLATES) {
      const r = routineFromTemplate(t, 0)
      const sec = routineSeconds(r.exercises, 'right')
      expect(Math.abs(sec - t.researchSec) / t.researchSec, `${t.id}: ${sec} s vs ${t.researchSec} s`).toBeLessThan(0.05)
    }
    // The exact research figures: T1 542 s, T2-A 398 s, T2-B 415 s, T3 1128 s, Quick 5 300 s; T4 2385 s (stretch-40.md §4).
    expect(STRETCH_TEMPLATES.map((t) => routineSeconds(routineFromTemplate(t, 0).exercises, 'right'))).toEqual([542, 398, 415, 1128, 300, 2385])
  })

  it('T3 with the opt-in sleeper is 20.1 min, and without the raise 17.6 min', () => {
    const t3 = STRETCH_TEMPLATES.find((t) => t.id === 't3-mobility')!
    const withSleeper = routineFromTemplate(t3, 0, [], true)
    expect(withSleeper.exercises.some((s) => s.exerciseId === SLEEPER_SLOT.item)).toBe(true)
    expect(routineSeconds(withSleeper.exercises)).toBe(1203) // 20.05 min, the research's 20.1
    expect(routineSeconds(withSleeper.exercises.filter((s) => s.exerciseId !== 'raise-easy')) / 60).toBeGreaterThan(18.8)
    expect(routineSeconds(routineFromTemplate(t3, 0).exercises.filter((s) => s.exerciseId !== 'raise-easy')) / 60).toBeCloseTo(17.6, 1)
  })

  it('only T1 is guide only; only the cool-downs are offered after a workout; only T4 says what to expect', () => {
    expect(STRETCH_TEMPLATES.filter((t) => t.expect).map((t) => t.id)).toEqual(['t4-full-40'])
    expect(STRETCH_TEMPLATES.filter((t) => !t.record).map((t) => t.id)).toEqual(['t1-pre-tennis'])
    expect(STRETCH_TEMPLATES.filter((t) => t.offerFor).map((t) => [t.id, t.offerFor])).toEqual([['t2-a-cooldown', 'A'], ['t2-b-cooldown', 'B']])
  })
})

/**
 * The weekly whole-body session (V3-SPEC §9.8, docs/v31-research/stretch-40.md §3–§4): 38–42 min as
 * the runtime counts it, every region of the brief, static holds with PNF only on the hamstrings,
 * one long hold per side, standing → wall → kneeling → floor.
 */
describe('T4: the 40-minute whole-body session', () => {
  const t4 = STRETCH_TEMPLATES.find((t) => t.id === 't4-full-40')!
  const routine = routineFromTemplate(t4, 0)
  const ids = t4.slots.map((s) => s.item)

  it('runs 38–42 minutes as the runtime counts it, with or without the opt-in sleeper, for either hand', () => {
    for (const hand of ['right', 'left'] as const) {
      const sec = routineSeconds(routine.exercises, hand)
      expect(sec).toBe(2385)
      expect(sec / 60).toBeGreaterThanOrEqual(38)
      expect(sec / 60).toBeLessThanOrEqual(42)
      const withSleeper = routineSeconds(routineFromTemplate(t4, 0, [], true).exercises, hand)
      expect(withSleeper).toBe(2460)
      expect(withSleeper / 60).toBeLessThanOrEqual(42)
    }
    expect(routineMinutes(2385)).toBe(40)
    expect(routineMinutes(2460)).toBe(41)
  })

  it('covers every region of the brief', () => {
    // region -> the muscles (stretched ids) that stand for it, or the items that do
    const stretched = new Set(ids.flatMap((id) => getStretchItem(id)!.stretched ?? []))
    const byMuscle: Record<string, string> = {
      neck: 'traps',
      chest: 'chest',
      'posterior shoulder': 'rear-delts',
      lats: 'lats',
      triceps: 'triceps',
      forearms: 'forearms',
      'thoracic spine': 'upper-back',
      'lower back': 'lower-back',
      'hip flexors': 'hip-flexors',
      quads: 'quads',
      adductors: 'adductors',
      glutes: 'glutes',
      hamstrings: 'hamstrings',
      calves: 'calves',
    }
    for (const [region, muscle] of Object.entries(byMuscle)) expect(stretched.has(muscle as never), region).toBe(true)
    // the items that name the finer targets
    for (const id of ['cross-body-shoulder', 'wrist-flexor', 'wrist-extensor', 'thread-the-needle', 'figure-4', 'hip-90-90', 'calf-wall-straight', 'calf-wall-bent', 'supine-twist']) expect(ids, id).toContain(id)
    // the priority targets of the weekly line all get time
    for (const tg of STRETCH_TARGETS) expect(tg.items.some((i) => ids.includes(i)), tg.id).toBe(true)
  })

  it('holds by the research: 60 s per region, 75 s for priority targets, dominant shoulder twice, PNF only on the hamstrings', () => {
    const sets = expandRoutine(routine.exercises, 'right')
    const per = (id: string) => sets.filter((x) => x.exerciseId === id)
    // every static hold is at least 60 s; the hamstring PNF cycles are 30 s each (5 s push + 25 s)
    for (const x of sets) if (!x.pnf) expect(x.holdSec, x.exerciseId).toBeGreaterThanOrEqual(60)
    expect(per('supine-hamstring').map((x) => `${x.side}${x.pnf?.cycle}`)).toEqual(['right1', 'right2', 'right3', 'left1', 'left2', 'left3'])
    expect(sets.filter((x) => x.pnf).every((x) => x.exerciseId === 'supine-hamstring')).toBe(true)
    // priority targets 75 s per side (calves, forearms, hip flexors, hip rotators)
    for (const id of ['wrist-flexor', 'wrist-extensor', 'calf-wall-straight', 'calf-wall-bent', 'couch-stretch', 'figure-4']) expect(per(id).map((x) => x.holdSec), id).toEqual([75, 75])
    // the dominant shoulder gets 120 s, the other 60 s
    expect(per('cross-body-shoulder').map((x) => [x.side, x.holdSec])).toEqual([['right', 60], ['left', 60], ['right', 60]])
    // both adductors at once, twice
    expect(per('butterfly').map((x) => [x.side, x.holdSec])).toEqual([[null, 60], [null, 60]])
    // 89 % of the session is spent holding
    const holding = sets.reduce((n, x) => n + x.holdSec, 0)
    expect(holding).toBe(2130)
    expect(holding / 2385).toBeGreaterThan(0.88)
  })

  it('uses no dynamic drills, no raise and no Cossack squat; at most two moving items', () => {
    for (const id of ids) expect(getStretchItem(id)!.kind, id).not.toBe('drill')
    expect(ids).not.toContain('raise-easy')
    expect(ids).not.toContain('cossack-squat')
    expect(ids.filter((id) => getStretchItem(id)!.kind === 'mobility')).toEqual(['thread-the-needle', 'hip-90-90'])
    expect(ids.every((id) => !stretchMeta(id)!.optIn)).toBe(true)
  })

  // standing 0, at the wall 1, kneeling 2, on the floor 3 (the modified sleeper is side-lying)
  const PHASE: Record<string, number> = {
    'neck-side': 0, 'overhead-triceps': 0, 'cross-body-shoulder': 0, 'wrist-flexor': 0, 'wrist-extensor': 0,
    'doorway-pec-low': 1, 'calf-wall-straight': 1, 'calf-wall-bent': 1, 'couch-stretch': 1,
    'thread-the-needle': 2, 'kneeling-lat-bench': 2,
    butterfly: 3, 'hip-90-90': 3, 'supine-hamstring': 3, 'figure-4': 3, 'supine-twist': 3, 'sleeper-modified': 3,
  }

  it('goes standing → wall → kneeling → floor, once', () => {
    expect(Object.keys(PHASE).filter((id) => id !== 'sleeper-modified').sort()).toEqual([...ids].sort())
    const seq = ids.map((id) => PHASE[id])
    expect(seq).toEqual([...seq].sort((a, b) => a - b))
  })

  it('keeps that order with the opt-in sleeper on: the side-lying sleeper joins the floor part, not the standing one', () => {
    const order = routineFromTemplate(t4, 0, [], true).exercises.map((s) => s.exerciseId)
    expect(order.filter((id) => id === 'sleeper-modified')).toHaveLength(1)
    const seq = order.map((id) => PHASE[id])
    expect(seq).toEqual([...seq].sort((a, b) => a - b))
    // T3 keeps it right after the cross-body stretch, as the v3 research has it
    const t3 = routineFromTemplate(STRETCH_TEMPLATES.find((t) => t.id === 't3-mobility')!, 0, [], true).exercises.map((s) => s.exerciseId)
    expect(t3[t3.indexOf('cross-body-shoulder') + 1]).toBe('sleeper-modified')
  })

  it('is recorded, offered after no workout, and its copy says once a week honestly', () => {
    expect(t4).toMatchObject({ role: 'mobility', record: true, prepSec: 10, gapSec: 5 })
    expect(t4.offerFor).toBeUndefined()
    expect(t4.expect!.he).toMatch(/פעם בשבוע/)
    expect(t4.expect!.en).toMatch(/once a week/i)
    expect(t4.expect!.en).toMatch(/less range than/i)
    // the frequency evidence is mixed (two meta-analyses found no effect of frequency; one small
    // volume-matched trial favoured 3 sessions), so the line says "probably", not a certainty
    expect(t4.expect!.he).toMatch(/כנראה/)
    expect(t4.expect!.en).toMatch(/\bprobably\b/i)
  })
})
