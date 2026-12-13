// @vitest-environment jsdom
/**
 * The workout keypad's action key (V3-WORKOUT-UX §3.15): on the last field of an open set (reps,
 * or the time of a timed set) it is "✓ Log" and one tap hands the typed value to the page, which
 * ticks the set and starts the rest. The weight field and a ticked set keep "Next".
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest'
import type { ExerciseDef, WorkoutSet } from '@/core/types'
import { setLocale } from '@/i18n'
import { workoutStrings } from '../strings'
import { PadDock } from './PadDock'

vi.mock('@/core/repo', async (importOriginal) => ({ ...(await importOriginal<typeof import('@/core/repo')>()), updateSet: vi.fn(async () => undefined) }))

const t = workoutStrings.en
;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const EX = { id: 'ex', equipment: 'machine', logType: 'weight_reps', perHand: false, incrementKg: 2.5 } as unknown as ExerciseDef
const SET = { id: 's1', sessionId: 'x', sessionExerciseId: 'se', exerciseId: 'ex', index: 0, kind: 'normal', weightKg: 60, reps: null, done: false, completedAt: 0 } as unknown as WorkoutSet

let root: Root | null = null
let host: HTMLElement | null = null

beforeAll(() => {
  if (!window.matchMedia)
    window.matchMedia = ((query: string) => ({
      matches: false,
      media: query,
      onchange: null,
      addEventListener() {},
      removeEventListener() {},
      addListener() {},
      removeListener() {},
      dispatchEvent: () => false,
    })) as typeof window.matchMedia
  if (!('ResizeObserver' in window))
    (window as unknown as { ResizeObserver: unknown }).ResizeObserver = class {
      observe() {}
      disconnect() {}
    }
  // jsdom has no CSS.escape (the pad finds the edited cell with it).
  if (!globalThis.CSS?.escape) (globalThis as { CSS?: unknown }).CSS = { ...globalThis.CSS, escape: (s: string) => s.replace(/["\\]/g, '\\$&') }
  setLocale('en')
})

afterEach(async () => {
  await act(async () => root?.unmount())
  host?.remove()
  root = host = null
})

async function mount(props: Partial<React.ComponentProps<typeof PadDock>>) {
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  await act(async () =>
    root!.render(
      <PadDock
        set={SET}
        field="reps"
        ex={EX}
        exerciseName="My press"
        number={1}
        ghost={{ weightKg: 60, reps: 10, durationSec: null }}
        incrementKg={2.5}
        units="kg"
        onNext={null}
        onClose={() => undefined}
        onPlates={() => undefined}
        captureKeyboard={false}
        {...props}
      />,
    ),
  )
}

const keyNamed = (label: string) => [...document.querySelectorAll('button')].find((b) => b.textContent?.trim() === label)
async function press(label: string) {
  await act(async () => keyNamed(label)!.click())
}

describe('PadDock action key', () => {
  it('reps of an open set: "✓ Log" hands over the typed reps in one tap', async () => {
    const onLog = vi.fn()
    const onNext = vi.fn()
    await mount({ onLog, onNext })
    const key = keyNamed(t.padLog)
    expect(key).toBeTruthy()
    expect(key!.querySelector('svg')).not.toBeNull()
    expect(keyNamed(t.padNext)).toBeUndefined()
    await press('8')
    await press(t.padLog)
    expect(onLog).toHaveBeenCalledTimes(1)
    expect(onLog).toHaveBeenCalledWith({ reps: 8 })
    expect(onNext).not.toHaveBeenCalled()
  })

  it('logs the ghost as shown when nothing was typed', async () => {
    const onLog = vi.fn()
    await mount({ onLog })
    await press(t.padLog)
    expect(onLog).toHaveBeenCalledWith({ reps: 10 })
  })

  it('hands focus back to the edited cell before the pad closes', async () => {
    const row = document.createElement('div')
    row.setAttribute('data-set-id', SET.id)
    const cell = document.createElement('button')
    cell.setAttribute('data-field', 'reps')
    row.appendChild(cell)
    document.body.appendChild(row)
    try {
      let focusedAtLog: Element | null = null
      await mount({ onLog: () => (focusedAtLog = document.activeElement) })
      // The pad took focus when it opened.
      expect(host!.contains(document.activeElement)).toBe(true)
      await press(t.padLog)
      expect(focusedAtLog).toBe(cell)
      expect(document.activeElement).toBe(cell)
    } finally {
      row.remove()
    }
  })

  it('without onLog (the weight field, a ticked set) the key stays "Next"', async () => {
    const onNext = vi.fn()
    await mount({ field: 'weight', onNext, onLog: null })
    expect(keyNamed(t.padLog)).toBeUndefined()
    await press(t.padNext)
    expect(onNext).toHaveBeenCalledTimes(1)
  })
})
