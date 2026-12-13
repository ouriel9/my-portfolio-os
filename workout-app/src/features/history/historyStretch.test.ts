/** Stretch sessions in History (V3-SPEC §10.4 row 43): a cool-down folds under its lifting session. */
import { describe, expect, it } from 'vitest'
import type { Session } from '@/core/types'
import { stretchSummary } from '@/features/stretching/components/StretchHistory'
import { buildTimeline, calendarMarks } from './lib/timeline'

const T = (d: number, h = 10, m = 0) => new Date(2026, 11, d, h, m).getTime()
let n = 0
const session = (startedAt: number, over: Partial<Session> = {}): Session => ({
  id: `s${++n}`,
  programId: 'p',
  workoutId: 'a',
  title: 'A',
  startedAt,
  endedAt: startedAt + 3600_000,
  exercises: [],
  ...over,
})
const stretch = (startedAt: number, over: Partial<Session> = {}) =>
  session(startedAt, { kind: 'stretch', programId: null, workoutId: null, title: 'Cool-down A', endedAt: startedAt + 540_000, ...over })

describe('cool-downs in the timeline', () => {
  it('folds a cool-down under the lifting session it was started from, with no row of its own', () => {
    const lift = session(T(8, 9))
    const cool = stretch(T(8, 10, 5), { afterSessionId: lift.id })
    const items = buildTimeline([cool, lift], [])
    expect(items.map((i) => i.id)).toEqual([lift.id])
    expect(items[0].kind === 'session' && items[0].coolDowns.map((s) => s.id)).toEqual([cool.id])
  })
  it('keeps a stand-alone stretch session, and one whose lifting session is not in the list, as rows', () => {
    const lone = stretch(T(9))
    const orphan = stretch(T(7), { afterSessionId: 'gone' })
    expect(buildTimeline([lone, orphan], []).map((i) => i.id)).toEqual([lone.id, orphan.id])
  })
  it('the Lifting filter still shows the fold under its workout', () => {
    const lift = session(T(8, 9))
    const cool = stretch(T(8, 10), { afterSessionId: lift.id })
    const items = buildTimeline([cool, lift], [], { kind: 'lifting' })
    expect(items).toHaveLength(1)
    expect(items[0].kind === 'session' && items[0].coolDowns).toHaveLength(1)
  })
  it('the calendar glyphs a stand-alone stretch session but not a folded cool-down', () => {
    const lift = session(T(8, 9))
    const folded = stretch(T(8, 10), { afterSessionId: lift.id })
    const lone = stretch(T(9))
    const marks = calendarMarks([lift, folded, lone], [])
    expect([...marks.values()].map((m) => m.glyphs.length).sort()).toEqual([0, 1])
  })
})

describe('stretchSummary', () => {
  it('counts the items held, the minutes and an energy estimate', () => {
    const s = stretch(T(8), { exercises: [{ id: 'e1' } as never, { id: 'e2' } as never] })
    const sets = [
      { sessionId: s.id, sessionExerciseId: 'e1', exerciseId: 'figure-4', done: true, side: 'left' as const, durationSec: 30 },
      { sessionId: s.id, sessionExerciseId: 'e1', exerciseId: 'figure-4', done: true, side: 'right' as const, durationSec: 30 },
      { sessionId: s.id, sessionExerciseId: 'e2', exerciseId: 'wrist-flexor', done: false, side: 'left' as const, durationSec: 30 },
    ]
    const sum = stretchSummary(s, sets, 80)
    expect(sum.items).toBe(1)
    expect(sum.durationSec).toBe(540)
    expect(sum.kcal).toBeGreaterThan(0)
  })
})
