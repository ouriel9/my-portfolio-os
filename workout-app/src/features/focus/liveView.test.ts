// @vitest-environment node
/**
 * liveView (V3-WORKOUT-UX §2.2–2.3) over the cases of __fixtures__/liveViewCases.ts, and the
 * shared fixture __fixtures__/liveView.json that WorkoutLiveViewTest (native) runs too.
 *
 * Regenerate the JSON after changing a case or the selector:
 *   UPDATE_FIXTURES=1 npx vitest run src/features/focus/liveView.test.ts
 */
import { describe, expect, it } from 'vitest'
import { BASE_PLANS, LIVE_VIEW_CASES, PLAN_OPTIONS, PRESS_CASES, buildLiveViewFixture, caseInput, pressState } from './__fixtures__/liveViewCases'
import { LIVE_VIEW_KEYS, liveView, snapshotGoValues, type LiveView } from './liveView'
import { toSessionPlan, toSnapshot } from './sessionPlan'

const FILES = import.meta.glob<string>('./__fixtures__/liveView.json', { eager: true, query: '?raw', import: 'default' })
const FILE_URL = new URL('./__fixtures__/liveView.json', import.meta.url)
const fixtureText = () => JSON.stringify(buildLiveViewFixture(), null, 1) + '\n'

describe('liveView cases', () => {
  it('has at least 40 cases with unique names', () => {
    expect(LIVE_VIEW_CASES.length).toBeGreaterThanOrEqual(40)
    expect(new Set(LIVE_VIEW_CASES.map((c) => c.name)).size).toBe(LIVE_VIEW_CASES.length)
  })

  for (const c of LIVE_VIEW_CASES) {
    it(c.name, () => {
      const { plan, snapshot } = caseInput(c)
      const view = liveView(plan, snapshot, c.now)
      expect(view).toMatchObject(c.expect)
      expect(Object.keys(view).sort()).toEqual([...LIVE_VIEW_KEYS].sort())
    })
  }

  it('covers every display state and every flag, both ways', () => {
    const views = LIVE_VIEW_CASES.map((c) => {
      const { plan, snapshot } = caseInput(c)
      return liveView(plan, snapshot, c.now)
    })
    for (const s of ['go', 'rest', 'working', 'done'] as const) expect(views.some((x) => x.state === s), s).toBe(true)
    const flags = ['last10', 'late', 'intro', 'nextExercise', 'started', 'lastSet', 'superset', 'drop', 'paused', 'pr', 'justLogged'] as const satisfies readonly (keyof LiveView)[]
    for (const f of flags) {
      expect(views.some((x) => x[f] === true), `${f} true`).toBe(true)
      expect(views.some((x) => x[f] === false && x.state !== 'done'), `${f} false`).toBe(true)
    }
  })
})

describe('the start-then-done press cases (3.0.1, §2.6; replayed by WorkoutLiveViewTest too)', () => {
  it('has unique names and covers both guards both ways', () => {
    expect(new Set(PRESS_CASES.map((c) => c.name)).size).toBe(PRESS_CASES.length)
    expect(PRESS_CASES.length).toBeGreaterThanOrEqual(12)
  })

  for (const c of PRESS_CASES) {
    it(c.name, () => {
      const { after } = pressState(c)
      const base = BASE_PLANS[c.plan]
      const view = liveView(toSessionPlan(base, after, PLAN_OPTIONS), toSnapshot(base, after), c.now)
      expect(view).toMatchObject(c.expect)
    })
  }
})

describe('snapshotGoValues', () => {
  const step = { reps: 8, weightKg: 80 }
  it('uses the pending values outside a rest, the plan and `next` in a rest', () => {
    expect(snapshotGoValues(step, { phase: 'ready', pendingReps: 6, pendingWeightKg: 70 })).toEqual({ reps: 6, weightKg: 70 })
    expect(snapshotGoValues(step, { phase: 'working', pendingReps: null, pendingWeightKg: null })).toEqual({ reps: null, weightKg: null })
    // In a rest the pending values are the LOGGED set's: never used for the GO target.
    expect(snapshotGoValues(step, { phase: 'rest', pendingReps: 3, pendingWeightKg: 3 })).toEqual({ reps: 8, weightKg: 80 })
    expect(snapshotGoValues(step, { phase: 'rest', pendingReps: 3, pendingWeightKg: 3, next: { weightKg: null } })).toEqual({ reps: 8, weightKg: null })
    expect(snapshotGoValues(step, { phase: 'rest', pendingReps: 3, pendingWeightKg: 3, next: { reps: 5 } })).toEqual({ reps: 5, weightKg: 80 })
  })
})

describe('__fixtures__/liveView.json', () => {
  it('matches the cases (the file native reads)', async () => {
    const want = fixtureText()
    const env = (globalThis as { process?: { env: Record<string, string | undefined> } }).process?.env ?? {}
    if (env.UPDATE_FIXTURES) {
      const fs = (await import(/* @vite-ignore */ 'node:fs' as string)) as { writeFileSync(path: string, data: string): void }
      fs.writeFileSync(decodeURIComponent(FILE_URL.pathname), want)
      return
    }
    const have = Object.values(FILES)[0]
    expect(have, 'run UPDATE_FIXTURES=1 npx vitest run src/features/focus/liveView.test.ts').toBe(want)
  })

  it('stores every output key in every case', () => {
    const f = buildLiveViewFixture()
    for (const c of [...f.cases, ...f.presses]) {
      expect(Object.keys(c.expect), c.name).toEqual([...LIVE_VIEW_KEYS])
      expect(f.plans[c.plan], c.name).toBeDefined()
    }
  })
})
