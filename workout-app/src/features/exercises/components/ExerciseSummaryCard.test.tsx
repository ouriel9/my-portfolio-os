// @vitest-environment jsdom
/**
 * The exercise page's summary card and the snapshot it shows: the last session's working sets, each
 * an LTR isolate with the weight first, the best set in the PR colour with the estimated 1RM, the
 * bodyweight and timed variants, the empty state, and the loading box.
 */
import { act } from 'react'
import { createRoot } from 'react-dom/client'
import { afterEach, beforeAll, describe, expect, it } from 'vitest'
import type { ExerciseDef, WorkoutSet } from '@/core/types'
import { getBuiltinExercise } from '@/data/library'
import { setLocale } from '@/i18n'
import { exerciseSnapshot, setText } from '../summary'
import { ExerciseSummaryCard } from './ExerciseSummaryCard'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
let root: ReturnType<typeof createRoot> | null = null
beforeAll(() => setLocale('he'))
afterEach(() => {
  act(() => root?.unmount())
  root = null
  document.body.innerHTML = ''
})

const DAY = 864e5
const T0 = Date.UTC(2026, 11, 1, 9)
let seq = 0
function set(sessionId: string, day: number, index: number, weightKg: number | null, reps: number | null, extra: Partial<WorkoutSet> = {}): WorkoutSet {
  return {
    id: `s${++seq}`,
    sessionId,
    sessionExerciseId: `${sessionId}-x`,
    exerciseId: 'barbell-bench-press',
    index,
    kind: 'normal',
    weightKg,
    reps,
    done: true,
    completedAt: T0 + day * DAY + index * 60_000,
    createdAt: T0,
    ...extra,
  } as WorkoutSet
}

const bench = getBuiltinExercise('barbell-bench-press')!
const history = [
  set('a', 0, 0, 40, 10, { kind: 'warmup' }),
  set('a', 0, 1, 85, 5),
  set('a', 0, 2, 80, 8),
  set('b', 7, 0, 40, 10, { kind: 'warmup' }),
  set('b', 7, 2, 80, 8),
  set('b', 7, 1, 80, 9),
  set('b', 7, 3, 80, 7),
]

function render(node: React.ReactNode) {
  const el = document.createElement('div')
  document.body.append(el)
  root = createRoot(el)
  act(() => root!.render(node))
  return el
}

describe('exerciseSnapshot', () => {
  it('the newest session’s working sets in order, the heaviest set, the best e1RM, the session count', () => {
    const s = exerciseSnapshot(history)
    expect(s.last?.sessionId).toBe('b')
    expect(s.last?.sets.map((x) => `${x.weightKg}×${x.reps}`)).toEqual(['80×9', '80×8', '80×7'])
    expect(s.heaviest && `${s.heaviest.weightKg}×${s.heaviest.reps}`).toBe('85×5')
    expect(s.e1rm).toBeGreaterThan(85)
    expect(s.volume).toBeGreaterThan(0)
    expect(s.sessions).toBe(2)
  })

  it('nothing logged: no last session, no records', () => {
    const s = exerciseSnapshot([set('x', 0, 0, 60, 8, { done: false, completedAt: 0 })])
    expect(s).toMatchObject({ last: null, heaviest: null, e1rm: null, sessions: 0 })
  })

  it('bodyweight: added load is the best set, no e1RM; timed: the longest hold', () => {
    const bw = exerciseSnapshot([set('a', 0, 0, 0, 12), set('a', 0, 1, 10, 6)], { bodyweight: true })
    expect(bw.heaviest?.weightKg).toBe(10)
    expect(bw.mostReps?.reps).toBe(12)
    expect(bw.e1rm).toBeNull()
    const timed = exerciseSnapshot([set('a', 0, 0, null, null, { durationSec: 45 }), set('a', 0, 1, null, null, { durationSec: 60 })], {}, true)
    expect(timed.longest?.durationSec).toBe(60)
    expect(timed.heaviest).toBeNull()
    expect(timed.e1rm).toBeNull()
  })

  it('setText writes the weight first ("80 × 9", "+10 × 6", "12", "−20 × 5")', () => {
    const w = (kg: number) => String(kg)
    expect(setText(set('a', 0, 0, 80, 9), w)).toBe('80 × 9')
    expect(setText(set('a', 0, 0, 10, 6), w, true)).toBe('+10 × 6')
    expect(setText(set('a', 0, 0, 0, 12), w, true)).toBe('12')
    expect(setText(set('a', 0, 0, -20, 5), w, true)).toBe('−20 × 5')
  })
})

describe('ExerciseSummaryCard', () => {
  it('last session as one LTR run, weight first; the best set in the PR colour with the estimated 1RM', () => {
    const el = render(<ExerciseSummaryCard exercise={bench} snapshot={exerciseSnapshot(history)} />)
    const card = el.querySelector('[data-exercise-summary]')!
    expect(card.getAttribute('aria-label')).toBe('סיכום')
    expect(card.textContent).toContain('אימון אחרון')
    const run = el.querySelector('[data-summary-sets]')!
    expect(run.textContent).toBe('80 × 9 · 80 × 8 · 80 × 7')
    // each set is an LTR isolate, weight first, in reading order
    expect([...run.querySelectorAll('bdi')].map((b) => [b.getAttribute('dir'), b.textContent])).toEqual([
      ['ltr', '80 × 9'],
      ['ltr', '80 × 8'],
      ['ltr', '80 × 7'],
    ])
    expect(card.textContent).toContain('שיא')
    expect(card.textContent).toContain('85 × 5')
    expect(card.querySelector('.text-pr')?.textContent).toContain('שיא')
    expect(card.textContent).toContain('1RM משוער')
    expect(card.textContent).toMatch(/≈\s*\d+/)
  })

  it('more than five sets end in "…"', () => {
    const many = [0, 1, 2, 3, 4, 5].map((i) => set('m', 0, i, 60, 10 - i))
    const el = render(<ExerciseSummaryCard exercise={bench} snapshot={exerciseSnapshot(many)} />)
    expect(el.querySelector('[data-summary-sets]')!.textContent).toBe('60 × 10 · 60 × 9 · 60 × 8 · 60 × 7 · 60 × 6 · …')
  })

  it('a timed exercise lists its holds and the longest one, without an e1RM', () => {
    const plank = { ...bench, id: 'plank', logType: 'duration' } as ExerciseDef
    const holds = [set('a', 0, 0, null, null, { durationSec: 45 }), set('a', 0, 1, null, null, { durationSec: 60 })]
    const el = render(<ExerciseSummaryCard exercise={plank} snapshot={exerciseSnapshot(holds, {}, true)} />)
    const text = el.textContent ?? ''
    expect(text).toContain('ההחזקה הארוכה')
    expect(text).not.toContain('1RM')
    expect(el.querySelector('[data-summary-sets] bdi[dir="ltr"]')).toBeNull()
  })

  it('never logged: the empty state', () => {
    const el = render(<ExerciseSummaryCard exercise={bench} snapshot={exerciseSnapshot([])} />)
    expect(el.textContent).toContain('עוד לא תיעדת את התרגיל')
    expect(el.textContent).not.toContain('אימון אחרון')
  })

  it('loading: a reserved skeleton, neither the record nor the empty state', () => {
    const el = render(<ExerciseSummaryCard exercise={bench} snapshot={undefined} />)
    const text = el.querySelector('[data-exercise-summary]')!.textContent ?? ''
    expect(text).not.toContain('אימון אחרון')
    expect(text).not.toContain('עוד לא תיעדת')
  })
})
