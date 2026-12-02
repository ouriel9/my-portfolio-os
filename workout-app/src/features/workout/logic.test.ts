import { describe, expect, it } from 'vitest'
import type { Suggestion } from '@/core/progression'
import type { SessionExercise, SetKind, WorkoutSet } from '@/core/types'
import {
  afterTick,
  bestSet,
  compareBest,
  groupBlocks,
  liveTotals,
  matchPrevious,
  nextSetText,
  prsForLiveSet,
  resolveGhosts,
  sessionPRs,
  setNumbers,
} from './logic'

let seq = 0
function set(p: Partial<WorkoutSet> & { index: number }): WorkoutSet {
  return {
    id: p.id ?? `s${seq++}`,
    sessionId: p.sessionId ?? 'today',
    sessionExerciseId: p.sessionExerciseId ?? 'se1',
    exerciseId: p.exerciseId ?? 'bench',
    kind: (p.kind ?? 'normal') as SetKind,
    weightKg: p.weightKg ?? null,
    reps: p.reps ?? null,
    durationSec: p.durationSec ?? null,
    rpe: null,
    done: p.done ?? false,
    completedAt: p.completedAt ?? 0,
    createdAt: 0,
    index: p.index,
  }
}
const se = (id: string, group: string | null = null): SessionExercise => ({
  id,
  exerciseId: id,
  repMin: 6,
  repMax: 10,
  restSec: 120,
  supersetGroup: group,
})
const last = (rows: Array<[number, number, SetKind?]>) =>
  rows.map(([w, r, kind], i) => set({ index: i, weightKg: w, reps: r, kind, done: true, completedAt: 1000 + i, sessionId: 'prev' }))

describe('matchPrevious', () => {
  it('pairs working sets with working sets even when warm-ups were added today', () => {
    const prev = last([[60, 8], [60, 8], [60, 7]])
    const today = [set({ index: 0, kind: 'warmup' }), set({ index: 1 }), set({ index: 2 }), set({ index: 3 }), set({ index: 4 })]
    const m = matchPrevious(today, prev)
    expect(m.get(today[0].id)).toBeUndefined()
    expect(m.get(today[1].id)?.reps).toBe(8)
    expect(m.get(today[3].id)?.reps).toBe(7)
    expect(m.get(today[4].id)).toBeUndefined()
  })

  it('a drop set today only pairs with last time\'s drop set', () => {
    const prev = last([[60, 8], [60, 8], [45, 10, 'drop']])
    const today = [set({ index: 0 }), set({ index: 1, kind: 'drop' }), set({ index: 2 })]
    const m = matchPrevious(today, prev)
    expect(m.get(today[1].id)?.weightKg).toBe(45)
    expect(m.get(today[2].id)?.index).toBe(1)
  })
})

describe('resolveGhosts', () => {
  const base = { logType: 'weight_reps' as const, repMin: 6, incrementKg: 2.5, units: 'kg' as const }

  it('uses the suggestion per-set targets, else last time', () => {
    const prev = last([[80, 8], [80, 8], [80, 7], [80, 6]])
    const today = [0, 1, 2, 3, 4].map((i) => set({ index: i }))
    const suggestion: Suggestion = { kind: 'reps', weightKg: 80, reps: 7, perSet: [9, 9, 8, 7] }
    const g = resolveGhosts({ ...base, sets: today, previous: matchPrevious(today, prev), suggestion })
    expect(today.map((s) => g.get(s.id))).toEqual([
      { weightKg: 80, reps: 9, durationSec: null },
      { weightKg: 80, reps: 9, durationSec: null },
      { weightKg: 80, reps: 8, durationSec: null },
      { weightKg: 80, reps: 7, durationSec: null },
      // a 5th set (beyond last time) keeps the last per-set target
      { weightKg: 80, reps: 7, durationSec: null },
    ])
  })

  it('falls back to last time without a suggestion, and follows a weight typed today', () => {
    const prev = last([[60, 10], [60, 9]])
    const today = [set({ index: 0, weightKg: 62.5 }), set({ index: 1 }), set({ index: 2 })]
    const g = resolveGhosts({ ...base, sets: today, previous: matchPrevious(today, prev), suggestion: null })
    expect(g.get(today[1].id)).toEqual({ weightKg: 62.5, reps: 9, durationSec: null })
    expect(g.get(today[2].id)).toEqual({ weightKg: 62.5, reps: 9, durationSec: null })
  })

  it('a weight typed off-plan carries forward with the reps just done at it', () => {
    const prev = last([[70, 10], [70, 10], [70, 9]])
    const suggestion: Suggestion = { kind: 'reps', weightKg: 70, reps: 10, perSet: [10, 10, 10] }
    const today = [set({ index: 0, weightKg: 72.5, reps: 8 }), set({ index: 1 }), set({ index: 2 })]
    const g = resolveGhosts({ ...base, sets: today, previous: matchPrevious(today, prev), suggestion })
    expect(g.get(today[1].id)).toEqual({ weightKg: 72.5, reps: 8, durationSec: null })
    // typing the planned weight keeps the planned reps
    const onPlan = [set({ index: 0, weightKg: 70, reps: 10 }), set({ index: 1 })]
    const g2 = resolveGhosts({ ...base, sets: onPlan, previous: matchPrevious(onPlan, prev), suggestion })
    expect(g2.get(onPlan[1].id)).toEqual({ weightKg: 70, reps: 10, durationSec: null })
  })

  it('first time: no weight ghost, reps = bottom of the range', () => {
    const today = [set({ index: 0 })]
    const g = resolveGhosts({ ...base, sets: today, previous: new Map(), suggestion: { kind: 'new', weightKg: null, reps: 6 } })
    expect(g.get(today[0].id)).toEqual({ weightKg: null, reps: 6, durationSec: null })
  })

  it('without history the program target is the working-weight ghost; history wins once there is some', () => {
    const today = [set({ index: 0 }), set({ index: 1 })]
    const fresh = resolveGhosts({
      ...base,
      sets: today,
      previous: new Map(),
      suggestion: { kind: 'new', weightKg: null, reps: 6 },
      targetKg: 60,
    })
    expect(today.map((s) => fresh.get(s.id))).toEqual([
      { weightKg: 60, reps: 6, durationSec: null },
      { weightKg: 60, reps: 6, durationSec: null },
    ])
    // A weight typed today still leads over the target.
    const typed = [set({ index: 0, weightKg: 55 }), set({ index: 1 })]
    const g = resolveGhosts({ ...base, sets: typed, previous: new Map(), suggestion: null, targetKg: 60 })
    expect(g.get(typed[1].id)?.weightKg).toBe(55)
    // With history, the suggestion / last time lead and the target is ignored.
    const prev = last([[70, 10], [70, 10]])
    const suggestion: Suggestion = { kind: 'reps', weightKg: 70, reps: 11, perSet: [11, 11] }
    const h = resolveGhosts({ ...base, sets: today, previous: matchPrevious(today, prev), suggestion, targetKg: 60 })
    expect(h.get(today[0].id)?.weightKg).toBe(70)
    const noSugg = resolveGhosts({ ...base, sets: today, previous: matchPrevious(today, prev), suggestion: null, targetKg: 60 })
    expect(noSugg.get(today[0].id)?.weightKg).toBe(70)
  })

  it('a bodyweight target is added load', () => {
    const today = [set({ index: 0 })]
    const g = resolveGhosts({ ...base, logType: 'bodyweight_reps', sets: today, previous: new Map(), suggestion: null, targetKg: 5 })
    expect(g.get(today[0].id)?.weightKg).toBe(5)
  })

  it('drop sets snap to the lb grid for lb users', () => {
    // 100 kg ≈ 220.5 lb → 80 % ≈ 176.4 lb → floor to 5 lb = 175 lb.
    const today = [set({ index: 0, weightKg: 100, reps: 8 }), set({ index: 1, kind: 'drop' })]
    const g = resolveGhosts({ ...base, units: 'lb', sets: today, previous: new Map(), suggestion: null })
    expect((g.get(today[1].id)!.weightKg! / 0.45359237).toFixed(3)).toBe('175.000')
  })

  it('drop sets default to ~80 % of the set above, rounded down to the increment', () => {
    const today = [set({ index: 0, weightKg: 100, reps: 8 }), set({ index: 1, kind: 'drop' })]
    const g = resolveGhosts({ ...base, sets: today, previous: new Map(), suggestion: null })
    expect(g.get(today[1].id)).toEqual({ weightKg: 80, reps: 8, durationSec: null })
  })

  it('bodyweight exercises ghost 0 added load; duration exercises ghost seconds', () => {
    const today = [set({ index: 0 })]
    const bw = resolveGhosts({ ...base, logType: 'bodyweight_reps', sets: today, previous: new Map(), suggestion: null })
    expect(bw.get(today[0].id)?.weightKg).toBe(0)
    const prev = [set({ index: 0, durationSec: 45, done: true, sessionId: 'prev' })]
    const dur = resolveGhosts({ ...base, logType: 'duration', repMin: 30, sets: today, previous: matchPrevious(today, prev), suggestion: null })
    expect(dur.get(today[0].id)?.durationSec).toBe(45)
    const fresh = resolveGhosts({ ...base, logType: 'duration', repMin: 30, sets: today, previous: new Map(), suggestion: null })
    expect(fresh.get(today[0].id)?.durationSec).toBe(30)
  })
})

describe('setNumbers', () => {
  it('numbers warm-ups and working sets separately', () => {
    const s = [set({ index: 0, kind: 'warmup' }), set({ index: 1, kind: 'warmup' }), set({ index: 2 }), set({ index: 3, kind: 'drop' })]
    const n = setNumbers(s)
    expect(s.map((x) => n.get(x.id))).toEqual([1, 2, 1, 2])
  })
})

describe('groupBlocks', () => {
  it('groups consecutive exercises sharing a superset group', () => {
    const blocks = groupBlocks([se('a'), se('b', 'g'), se('c', 'g'), se('d', 'h'), se('e')])
    expect(blocks.map((b) => [b.kind, b.exercises.map((e) => e.id)])).toEqual([
      ['single', ['a']],
      ['superset', ['b', 'c']],
      ['single', ['d']],
      ['single', ['e']],
    ])
  })
})

describe('afterTick', () => {
  const build = (exs: SessionExercise[], rows: Record<string, Array<Partial<WorkoutSet>>>) => {
    const m = new Map<string, WorkoutSet[]>()
    for (const e of exs) m.set(e.id, (rows[e.id] ?? []).map((r, i) => set({ ...r, index: i, id: `${e.id}${i}`, sessionExerciseId: e.id })))
    return m
  }

  it('straight sets: rest and point at the next set', () => {
    const exs = [se('a'), se('b')]
    const m = build(exs, { a: [{ done: true }, {}], b: [{}] })
    expect(afterTick(exs, m, 'a0')).toEqual({ rest: true, focusSetId: null, nextSetId: 'a1' })
  })

  it('skips the rest before a drop set and after the final set', () => {
    const exs = [se('a'), se('b')]
    const drop = build(exs, { a: [{ done: true }, { kind: 'drop' }], b: [{}] })
    expect(afterTick(exs, drop, 'a0').rest).toBe(false)
    const final = build(exs, { a: [{ done: true }], b: [{ done: true }] })
    expect(afterTick(exs, final, 'b0')).toEqual({ rest: false, focusSetId: null, nextSetId: null })
  })

  it('superset: advance to the partner without rest, rest after the round', () => {
    const exs = [se('a', 'g'), se('b', 'g'), se('c')]
    let m = build(exs, { a: [{ done: true }, {}], b: [{}, {}], c: [{}] })
    expect(afterTick(exs, m, 'a0')).toEqual({ rest: false, focusSetId: 'b0', nextSetId: 'b0' })
    m = build(exs, { a: [{ done: true }, {}], b: [{ done: true }, {}], c: [{}] })
    expect(afterTick(exs, m, 'b0')).toEqual({ rest: true, focusSetId: 'a1', nextSetId: 'a1' })
    // last round done → continue with the next exercise after the block
    m = build(exs, { a: [{ done: true }, { done: true }], b: [{ done: true }, { done: true }], c: [{}] })
    expect(afterTick(exs, m, 'b1')).toEqual({ rest: true, focusSetId: null, nextSetId: 'c0' })
  })

  it('superset with uneven set counts falls back to the open exercise', () => {
    const exs = [se('a', 'g'), se('b', 'g')]
    const m = build(exs, { a: [{ done: true }, { done: true }, {}], b: [{ done: true }, { done: true }] })
    expect(afterTick(exs, m, 'a1')).toEqual({ rest: true, focusSetId: null, nextSetId: 'a2' })
  })
})

describe('nextSetText', () => {
  const v = (weightKg: number | null, reps: number | null, durationSec: number | null = null) => ({ weightKg, reps, durationSec })
  it('formats weight × reps in both languages (the load never wraps: no-break spaces)', () => {
    expect(nextSetText({ locale: 'en', units: 'kg', kind: 'normal', number: 3, logType: 'weight_reps', values: v(80, 8) })).toBe(
      'Set 3 · 80\u00A0kg\u00A0×\u00A08',
    )
    expect(nextSetText({ locale: 'he', units: 'kg', kind: 'normal', number: 3, logType: 'weight_reps', values: v(82.5, 6) })).toBe(
      'סט 3 · \u2067\u206682.5\u2069\u00A0ק״ג\u00A0×\u00A06\u2069',
    )
  })
  it('names the per-hand convention for dumbbells', () => {
    expect(
      nextSetText({ locale: 'en', units: 'kg', kind: 'normal', number: 2, logType: 'weight_reps', values: v(12, 12), perHand: true }),
    ).toBe('Set 2 · 12\u00A0kg/hand\u00A0×\u00A012')
  })
  it('handles lb, warm-ups, bodyweight and duration', () => {
    expect(nextSetText({ locale: 'en', units: 'lb', kind: 'normal', number: 1, logType: 'weight_reps', values: v(100, 5) })).toBe(
      'Set 1 · 220.5\u00A0lb\u00A0×\u00A05',
    )
    expect(nextSetText({ locale: 'en', units: 'kg', kind: 'warmup', number: 1, logType: 'weight_reps', values: v(20, 10) })).toBe(
      'Warm-up · 20\u00A0kg\u00A0×\u00A010',
    )
    expect(nextSetText({ locale: 'en', units: 'kg', kind: 'normal', number: 2, logType: 'bodyweight_reps', values: v(0, 8) })).toBe(
      'Set 2 · 8\u00A0reps',
    )
    expect(nextSetText({ locale: 'en', units: 'kg', kind: 'normal', number: 2, logType: 'bodyweight_reps', values: v(-15, 8) })).toBe(
      'Set 2 · −15\u00A0kg\u00A0×\u00A08',
    )
    expect(nextSetText({ locale: 'en', units: 'kg', kind: 'normal', number: 1, logType: 'duration', values: v(null, null, 45) })).toBe(
      'Set 1 · 45\u00A0sec',
    )
  })
})

describe('live PRs', () => {
  const prior = last([[80, 8], [80, 8], [80, 7]])
  it('first-ever session never produces PRs', () => {
    const s = set({ index: 0, weightKg: 100, reps: 5, done: true, completedAt: 5000 })
    expect(prsForLiveSet(s, [], [s], {})).toEqual([])
  })
  it('a heavier set is a weight PR once; repeating it today is not', () => {
    const a = set({ index: 0, weightKg: 82.5, reps: 6, done: true, completedAt: 5000 })
    const b = set({ index: 1, weightKg: 82.5, reps: 6, done: true, completedAt: 6000 })
    expect(prsForLiveSet(a, prior, [a, b], {})).toContain('weight')
    expect(prsForLiveSet(b, prior, [a, b], {})).toEqual([])
    const map = sessionPRs([a, b], prior, {})
    expect([...map.keys()]).toEqual([a.id])
  })
  it('more reps at a known load is an e1RM PR (≤ 10 reps) or a rep PR (> 10 reps)', () => {
    const a = set({ index: 0, weightKg: 80, reps: 9, done: true, completedAt: 5000 })
    expect(prsForLiveSet(a, prior, [a], {})).toEqual(['e1rm'])
    const light = [...prior, ...last([[60, 11]])]
    const b = set({ index: 1, weightKg: 60, reps: 12, done: true, completedAt: 6000 })
    expect(prsForLiveSet(b, light, [b], {})).toEqual(['reps'])
  })
})

describe('summary helpers', () => {
  it('best set and delta vs last time', () => {
    const today = [set({ index: 0, weightKg: 85, reps: 6, done: true }), set({ index: 1, weightKg: 80, reps: 8, done: true })]
    const prev = last([[80, 8], [80, 8]])
    const b = bestSet(today)
    expect(b?.weightKg).toBe(85)
    expect(compareBest(b, bestSet(prev))).toEqual({ kind: 'weight', value: 5 })
    expect(compareBest(set({ index: 0, weightKg: 80, reps: 9, done: true }), bestSet(prev))).toEqual({ kind: 'reps', value: 1 })
    expect(compareBest(b, null)).toEqual({ kind: 'first' })
  })
  it('live totals count done sets and per-hand volume', () => {
    const sets = [
      set({ index: 0, weightKg: 20, reps: 10, done: true, exerciseId: 'curl' }),
      set({ index: 1, weightKg: 20, reps: 10, kind: 'warmup', done: true, exerciseId: 'curl' }),
      set({ index: 2, weightKg: 20, reps: 10, exerciseId: 'curl' }),
    ]
    expect(liveTotals(sets, () => ({ perHand: true }), null)).toEqual({ done: 1, undone: 1, volumeKg: 400 })
  })
})
