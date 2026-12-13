// @vitest-environment jsdom
/**
 * The finish sheet (V3-WORKOUT-UX §3.15): two taps from the workout to the summary.
 *  - With the effort question on, the sheet holds the 0–10 scale: one tap on a chip saves the
 *    rating and finishes; "Finish without a rating" finishes without one.
 *  - The guard stays in the same sheet: sets that are not ticked are named above the choice.
 *  - With the question off, "Finish workout" is the primary and there is no scale.
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { db } from '@/core/db'
import * as repo from '@/core/repo'
import type { ExerciseDef, Session, WorkoutSet } from '@/core/types'
import { setLocale } from '@/i18n'
import { workoutStrings } from '../strings'
import { FinishSheet } from './FinishSheet'

const t = workoutStrings.en
;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const EX: ExerciseDef = {
  id: 'custom-fs1',
  name: { he: 'לחיצה שלי', en: 'My press' },
  equipment: 'machine',
  category: 'compound',
  group: 'chest',
  primary: ['chest'],
  secondary: [],
  logType: 'weight_reps',
  repRange: [8, 12],
  restSec: 90,
  incrementKg: 2.5,
  animation: null,
} as unknown as ExerciseDef

let root: Root | null = null
let host: HTMLElement | null = null
let session: Session
let sets: WorkoutSet[]

beforeAll(async () => {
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
  setLocale('en')
  await db.open()
})

beforeEach(async () => {
  await db.sessions.clear()
  await db.sets.clear()
  await repo.updateSettings({ askSessionEffort: true })
  const s = await repo.startSession({
    title: 'A',
    workout: { id: 'w', name: 'A', exercises: [{ id: 'sl', exerciseId: EX.id, sets: 3, repMin: 8, repMax: 12, restSec: 90 }] },
  })
  const [first] = await repo.getSessionSets(s.id)
  await repo.toggleSetDone(first.id, { weightKg: 60, reps: 8 })
  session = (await db.sessions.get(s.id))!
  sets = await repo.getSessionSets(s.id)
})

afterEach(async () => {
  await act(async () => root?.unmount())
  host?.remove()
  root = host = null
})

async function mount() {
  const onFinish = vi.fn(async () => undefined)
  const onDiscard = vi.fn()
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  await act(async () =>
    root!.render(
      <FinishSheet open onOpenChange={() => undefined} session={session} sets={sets} lookup={() => EX} title="A" onFinish={onFinish} onDiscard={onDiscard} />,
    ),
  )
  return { onFinish, onDiscard }
}

const radios = () => [...document.querySelectorAll<HTMLButtonElement>('[role="radiogroup"] [role="radio"]')]
function button(label: string): HTMLButtonElement {
  const b = [...document.querySelectorAll('button')].find((x) => x.textContent?.trim() === label)
  if (!b) throw new Error(`no button "${label}"`)
  return b
}
async function click(el: HTMLElement) {
  await act(async () => {
    el.click()
    await new Promise((r) => setTimeout(r, 0))
  })
}

describe('FinishSheet', () => {
  it('asks the effort in the sheet; one tap on a chip saves it and finishes', async () => {
    const { onFinish } = await mount()
    await vi.waitFor(() => expect(radios()).toHaveLength(11))
    const group = document.querySelector('[role="radiogroup"]')!
    expect(document.getElementById(group.getAttribute('aria-labelledby')!)?.textContent).toBe(t.effortTitle)
    // Not a second step: the preview and the guard are in the same sheet as the scale.
    expect(document.body.textContent).toContain(t.duration)
    expect(document.body.textContent).toContain(t.undoneMany.replace('{n}', '2'))
    await click(radios().find((r) => r.getAttribute('aria-label')?.startsWith('7'))!)
    await vi.waitFor(() => expect(onFinish).toHaveBeenCalledTimes(1))
    expect((await db.sessions.get(session.id))?.effort).toBe(7)
  })

  it('"Finish without a rating" finishes and stores no rating', async () => {
    const { onFinish } = await mount()
    await click(button(t.finishNoRating))
    await vi.waitFor(() => expect(onFinish).toHaveBeenCalledTimes(1))
    expect((await db.sessions.get(session.id))?.effort ?? null).toBeNull()
  })

  it('with the question off: "Finish workout" is the primary and there is no scale', async () => {
    await repo.updateSettings({ askSessionEffort: false })
    const { onFinish } = await mount()
    await vi.waitFor(() => expect(button(t.finishWorkout)).toBeTruthy())
    expect(radios()).toHaveLength(0)
    await click(button(t.finishWorkout))
    await vi.waitFor(() => expect(onFinish).toHaveBeenCalledTimes(1))
  })
})
