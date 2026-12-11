/**
 * The Train tab's exercise rows after a break: a weighted pull-up that restarts at bodyweight
 * reads "Bodyweight" (as every other bodyweight row does), not "0 kg".
 */
import { act } from 'react'
import { createRoot } from 'react-dom/client'
import { beforeAll, describe, expect, it } from 'vitest'
import type { SessionSets } from '@/core/progression'
import type { ExerciseDef, ProgramExercise, WorkoutSet } from '@/core/types'
import { setLocale } from '@/i18n'
import { breakRestartKg, previewSuggestions } from '../train'
import { ExercisePreview } from './TrainParts'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const DAY = 864e5
const now = new Date(2026, 11, 2, 12).getTime()
const pullUp = {
  id: 'pull-up',
  name: { en: 'Pull-up', he: 'מתח' },
  logType: 'bodyweight_reps',
  equipment: 'bodyweight',
  incrementKg: 2.5,
} as unknown as ExerciseDef
const slots = [{ id: 'slot1', exerciseId: 'pull-up', sets: 3, repMin: 8, repMax: 12 }] as unknown as ProgramExercise[]

const history = (kg: number, daysAgo: number): SessionSets[] => {
  const t = now - daysAgo * DAY
  const sets = [0, 1].map(
    (index): WorkoutSet =>
      ({ id: `s${index}`, sessionId: 's1', sessionExerciseId: 'se', exerciseId: 'pull-up', index, kind: 'normal',
        weightKg: kg, reps: 8, done: true, completedAt: t, createdAt: t }) as WorkoutSet,
  )
  return [{ sessionId: 's1', completedAt: t, sets }]
}

async function text(node: React.ReactNode) {
  const host = document.createElement('div')
  document.body.appendChild(host)
  const root = createRoot(host)
  await act(async () => root.render(node))
  const out = host.textContent ?? ''
  root.unmount()
  host.remove()
  return out
}

beforeAll(() => setLocale('en'))

describe('ExercisePreview after a break', () => {
  it('a weighted pull-up that restarts without added load reads "Bodyweight", with last time under it', async () => {
    const recent = history(2.5, 30)
    const sug = previewSuggestions(slots, () => pullUp, { 'pull-up': { recent } }, 'kg', now)
    const restart = breakRestartKg(sug.slot1, 2.5)
    expect(restart).toBe(0)
    const row = await text(
      <ExercisePreview
        slots={slots}
        lookup={() => pullUp}
        loads={{ 'pull-up': { load: 2.5, reps: 8, durationSec: null, recent } as never }}
        restart={{ slot1: restart }}
      />,
    )
    expect(row).toContain('Bodyweight')
    expect(row).toMatch(/was \+2\.5/)
    expect(row).not.toMatch(/\b0\s?kg/)
  })
})
