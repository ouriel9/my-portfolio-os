// @vitest-environment jsdom
/**
 * The "Demo" button of the focus screen (3.0.1): shown in REST and GO when the current exercise has
 * a 3D clip, never on DONE and never without a clip; a tap opens the demo sheet (the viewer, the
 * cues); opening and closing the sheet is a look, not a step: the controller gets no event at all.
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
import { focusStrings } from './strings'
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

const demoButton = () => document.querySelector<HTMLButtonElement>('[data-demo-button]')
const sheet = () => document.querySelector('[data-focus-demo]')

beforeAll(() => setLocale('en'))
afterEach(() => {
  act(() => root?.unmount())
  host?.remove()
  document.body.innerHTML = ''
  root = null
  host = null
})

describe('focus screen demo button', () => {
  it('shows in GO and in REST for an exercise with a clip, with the word and at least 44 px of touch height', async () => {
    await mount(withClip, [])
    expect(document.querySelector('[data-focus-state]')?.getAttribute('data-focus-state')).toBe('go')
    expect(demoButton()).not.toBeNull()
    expect(demoButton()!.textContent).toBe(focusStrings.en.demo)
    // A 34 px pill inside the row's gaps; its ::before (−6 px from inside the border) reaches 5 px past it
    // each way: 44 px to touch
    // (e2e/focus-demo.spec.ts probes every row of that area in a real layout).
    expect(demoButton()!.className).toMatch(/\bh-\[34px\]/)
    expect(demoButton()!.className).toMatch(/\bbefore:-inset-y-\[6px\]/)
    expect(demoButton()!.className).toMatch(/\brelative z-\[1\]/)
    expect(demoButton()!.querySelector('svg')).not.toBeNull()
    act(() => root!.unmount())
    host!.remove()

    await mount(withClip, [{ type: 'LOG' }])
    expect(document.querySelector('[data-focus-state]')?.getAttribute('data-focus-state')).toBe('rest')
    expect(demoButton()).not.toBeNull()
  })

  it('is not there for an exercise without a clip', async () => {
    await mount(noClip, [])
    expect(document.querySelector('[data-focus-state]')).not.toBeNull()
    expect(demoButton()).toBeNull()
  })

  it('is not there on DONE', async () => {
    await mount(withClip, [{ type: 'SKIP_EXERCISE' }, { type: 'SKIP_EXERCISE' }])
    expect(document.querySelector('[data-focus-state]')?.getAttribute('data-focus-state')).toBe('done')
    expect(demoButton()).toBeNull()
  })

  it('opens the demo sheet with the viewer first, then the cues; closing it dispatches nothing to the controller', async () => {
    const { fns } = await mount(withClip, [])
    expect(sheet()).toBeNull()
    await act(async () => demoButton()!.click())
    // The sheet is a lazy chunk: wait for it (a cold transform takes a moment).
    for (let i = 0; i < 100 && !sheet(); i++) await flush()
    for (let i = 0; i < 100 && !document.querySelector('canvas[data-anatomy]'); i++) await flush()
    const body = sheet()
    expect(body, 'the demo sheet').not.toBeNull()
    expect(document.querySelector('[role="dialog"]')?.textContent).toContain('Lift under test')
    expect(body!.querySelector('canvas[data-anatomy]'), "the viewer's canvas").not.toBeNull()
    // The viewer comes before the cues.
    const viewer = body!.querySelector('[data-status]')!
    const cues = body!.querySelector('[data-cue-list], ol, ul')
    if (cues) expect(viewer.compareDocumentPosition(cues) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()

    await act(async () => void document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true })))
    await flush()
    await flush()
    expect(document.querySelector('[data-focus-demo]')).toBeNull()
    // The same state is on screen and no function of the controller was called: opening a look is not a step.
    expect(document.querySelector('[data-focus-state]')?.getAttribute('data-focus-state')).toBe('go')
    // (`replacedFrom` is a read the render makes; every other function of the controller is a command.)
    for (const [name, fn] of Object.entries(fns)) if (name !== 'replacedFrom') expect(fn, name).not.toHaveBeenCalled()
  })
})
