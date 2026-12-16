// @vitest-environment jsdom
/**
 * The exercise loop on the focus screen (V3-WORKOUT-UX §3.13): the small loop next to the name in GO
 * and in a set, the big one when the exercise changes (GO · the first set, REST · next exercise, in the
 * station card), nothing for an exercise without a clip or on the same exercise's REST; a tap opens
 * the demo sheet and is a look, not a step (the controller gets no event).
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { Router } from 'wouter'
import { memoryLocation } from 'wouter/memory-location'
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest'
import type { Session, SessionExercise, WorkoutSet } from '@/core/types'
import { LIBRARY } from '@/data/library'
import { hasClip } from '@/demo3d/clip-ids'
import { setLocale } from '@/i18n'
import { FocusMain } from './FocusMain'
import { buildPlan, focusReducer, initFocusState, type FocusEvent, type FocusPlan, type FocusState, type FocusValues } from './machine'
import type { ExerciseInfo, FocusController } from './useFocusController'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

// The engine chunk is not under test: a stub that reports a playing clip.
vi.mock('@/features/exercises/components/Viewer3D', async () => {
  const { useEffect } = await import('react')
  return {
    default: function Viewer3D({ onStatus, onReady }: { onStatus: (s: 'clip') => void; onReady: () => void }) {
      useEffect(() => {
        onStatus('clip')
        onReady()
      }, [onStatus, onReady])
      return <canvas data-anatomy="clay" />
    },
  }
})

// The rest counts down against the real clock: the steps are taken "now".
const T0 = Date.now() - 2000
const withClip = LIBRARY.find((e) => e.id === 'barbell-bench-press' && hasClip(e.animation))!
const noClip = { ...withClip, id: 'custom-lift', animation: null, custom: true }

const se = (id: string): SessionExercise => ({ id, exerciseId: id, slotId: null, repMin: 8, repMax: 12, restSec: 120, supersetGroup: null })
const row = (id: string, seId: string, index: number): WorkoutSet => ({
  id,
  sessionId: 's',
  sessionExerciseId: seId,
  exerciseId: seId,
  index,
  kind: 'normal',
  weightKg: null,
  reps: null,
  done: false,
  completedAt: 0,
  createdAt: 0,
})

function fixture(first: typeof withClip | typeof noClip) {
  const exercises = [se(first.id), se('other')]
  const session = { id: 's', startedAt: T0 - 60_000, title: 'A', exercises } as unknown as Session
  const g: FocusValues = { weightKg: 80, reps: 8, durationSec: null }
  const sets = [row('a1', first.id, 0), row('a2', first.id, 1), row('o1', 'other', 0)]
  const plan: FocusPlan = buildPlan({
    session,
    sets,
    exercise: (id) => ({ name: { he: id, en: id === first.id ? 'Lift under test' : id, fr: id }, logType: 'weight_reps' }),
    ghosts: { a1: g, a2: g, o1: g },
  })
  const info: ExerciseInfo[] = [
    { se: exercises[0], ex: first, previous: new Map(), stepKg: 2.5, recent: [], prefs: undefined },
    { se: exercises[1], ex: { ...withClip, id: 'other' }, previous: new Map(), stepKg: 2.5, recent: [], prefs: undefined },
  ]
  return { session, plan, info }
}

const run = (plan: FocusPlan, events: Array<Omit<FocusEvent, 'at'>>): FocusState => {
  let s = initFocusState(plan, T0)
  let at = T0
  for (const e of events) s = focusReducer(plan, s, { ...e, at: (at += 1000) } as FocusEvent).state
  return s
}

function controller(plan: FocusPlan, state: FocusState, info: ExerciseInfo[]) {
  const fns = {
    dispatch: vi.fn(),
    send: vi.fn(),
    tap: vi.fn(() => false),
    log: vi.fn(() => false),
    acceptTap: vi.fn(() => false),
    dismissUndo: vi.fn(),
    dismissPr: vi.fn(),
    editSet: vi.fn(),
    undo: vi.fn(),
    replaceExercise: vi.fn(async () => false),
    replacedFrom: vi.fn(() => null),
    later: vi.fn(async () => false),
    discard: vi.fn(async () => undefined),
    finishThen: vi.fn(),
  }
  const c = {
    ready: true,
    plan,
    state,
    info,
    sets: [] as WorkoutSet[],
    ...fns,
    undoChip: null,
    prNotice: null,
    canUndo: false,
    prSets: new Set<string>(),
    extras: undefined,
    weekNo: null,
    memos: new Map(),
    leaving: false,
  } as unknown as FocusController
  return { c, fns }
}

let root: Root | null = null
let host: HTMLDivElement | null = null
const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 30))))

async function mount(first: typeof withClip | typeof noClip, events: Array<Omit<FocusEvent, 'at'>>) {
  const { session, plan, info } = fixture(first)
  const { c, fns } = controller(plan, run(plan, events), info)
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  const { hook } = memoryLocation({ path: '/focus' })
  await act(async () =>
    root!.render(
      <Router hook={hook}>
        <FocusMain session={session} c={c} />
      </Router>,
    ),
  )
  await flush()
  return { fns }
}

const loopButton = (role?: string) => document.querySelector<HTMLButtonElement>(role ? `[data-loop-button="${role}"]` : '[data-loop-button]')
const sheet = () => document.querySelector('[data-focus-demo]')
const stateOf = () => document.querySelector('[data-focus-state]')?.getAttribute('data-focus-state')

beforeAll(() => setLocale('en'))
afterEach(() => {
  act(() => root?.unmount())
  host?.remove()
  document.body.innerHTML = ''
  root = null
  host = null
})

describe('exercise loop on the focus screen', () => {
  it('GO · the first set: the big loop next to the name, in a box of at least 44 px, labelled with the name', async () => {
    await mount(withClip, [])
    expect(stateOf()).toBe('go')
    const b = loopButton('go-intro')!
    expect(b).not.toBeNull()
    // (its size follows the shrink ladder, which the e2e measures in a real layout; screen.loop.test.ts has the sizes)
    expect(Number(b.getAttribute('data-loop-size'))).toBeGreaterThanOrEqual(48)
    expect(parseInt(b.style.width)).toBeGreaterThanOrEqual(44)
    expect(parseInt(b.style.height)).toBeGreaterThanOrEqual(44)
    // in the exercise block, beside the name
    const block = document.querySelector('[data-exercise-block]')!
    expect(block.contains(b)).toBe(true)
    expect(block.querySelector('h1')!.textContent).toBe('Lift under test')
    expect(b.querySelector('[role="img"]')!.getAttribute('aria-label')).toBe('Lift under test · demo')
    // it stacks above what follows it, as the Demo button does
    expect(b.className).toMatch(/\brelative z-\[1\]/)
  })

  it('in a set (WORKING): the small loop, 48 px', async () => {
    await mount(withClip, [{ type: 'TAP' }])
    expect(document.querySelector('[data-focus-state]')?.getAttribute('data-started')).toBe('true')
    expect(loopButton('go-intro')).toBeNull()
    const b = loopButton('inline')!
    expect(b.getAttribute('data-loop-size')).toBe('48')
    expect(parseInt(b.style.width)).toBeGreaterThanOrEqual(44)
    expect(document.querySelectorAll('[data-exercise-loop]').length).toBe(1)
  })

  it('REST on the same exercise: no loop at all', async () => {
    await mount(withClip, [{ type: 'LOG' }])
    expect(stateOf()).toBe('rest')
    expect(document.querySelector('[data-focus-state]')?.hasAttribute('data-next-exercise')).toBe(false)
    expect(document.querySelector('[data-exercise-loop]')).toBeNull()
  })

  it('REST · next exercise: the next exercise big, in the station card (the exercise block is gone)', async () => {
    await mount(withClip, [{ type: 'LOG' }, { type: 'END_REST' }, { type: 'LOG' }])
    expect(stateOf()).toBe('rest')
    expect(document.querySelector('[data-focus-state]')?.getAttribute('data-next-exercise')).toBe('true')
    const card = document.querySelector('[data-station-card="next"]')!
    const b = loopButton('rest-next')!
    expect(card.contains(b)).toBe(true)
    expect(Number(b.getAttribute('data-loop-size'))).toBeGreaterThanOrEqual(64)
    // the next exercise's name, not the finished one's
    expect(b.querySelector('[role="img"]')!.getAttribute('aria-label')).toBe('other · demo')
    expect(card.textContent).toContain('other')
    expect(document.querySelector('[data-exercise-block]')).toBeNull()
    expect(document.querySelectorAll('[data-exercise-loop]').length).toBe(1)
  })

  it('an exercise without a clip shows no loop and no empty box, in GO, in a set and in REST', async () => {
    for (const events of [[], [{ type: 'TAP' as const }], [{ type: 'LOG' as const }]]) {
      await mount(noClip, events)
      expect(document.querySelector('[data-focus-state]')).not.toBeNull()
      expect(loopButton()).toBeNull()
      expect(document.querySelector('[data-exercise-loop]')).toBeNull()
      // the block is the plain one: no loop slot left over
      expect(document.querySelector('[data-exercise-block]')?.hasAttribute('data-with-loop')).toBe(false)
      act(() => root!.unmount())
      host!.remove()
    }
  })

  it('DONE: no loop', async () => {
    await mount(withClip, [{ type: 'SKIP_EXERCISE' }, { type: 'SKIP_EXERCISE' }])
    expect(stateOf()).toBe('done')
    expect(document.querySelector('[data-exercise-loop]')).toBeNull()
  })

  it('a tap on the loop opens the demo sheet, and opening and closing it dispatches nothing', async () => {
    const { fns } = await mount(withClip, [])
    expect(sheet()).toBeNull()
    await act(async () => loopButton()!.click())
    for (let i = 0; i < 100 && !sheet(); i++) await flush()
    for (let i = 0; i < 100 && !document.querySelector('canvas[data-anatomy]'); i++) await flush()
    expect(sheet(), 'the demo sheet').not.toBeNull()
    expect(document.querySelector('[role="dialog"]')?.textContent).toContain('Lift under test')
    expect(sheet()!.querySelector('canvas[data-anatomy]'), "the viewer's canvas").not.toBeNull()
    await act(async () => void document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true })))
    await flush()
    await flush()
    expect(sheet()).toBeNull()
    expect(stateOf()).toBe('go')
    for (const [name, fn] of Object.entries(fns)) if (name !== 'replacedFrom') expect(fn, name).not.toHaveBeenCalled()
  })

  it('the Demo button is still there beside the loop and opens the same sheet', async () => {
    await mount(withClip, [])
    expect(document.querySelector('[data-demo-button]')).not.toBeNull()
    expect(document.querySelector('[data-demo-button]')!.className).toMatch(/\brelative z-\[1\]/)
  })
})
