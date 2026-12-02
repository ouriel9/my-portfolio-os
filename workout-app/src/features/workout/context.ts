import { createContext, useContext } from 'react'
import type { LoadTraits, PRKind } from '@/core/stats'
import type { ExerciseDef, SessionExercise, Units, WorkoutSet } from '@/core/types'
import type { Suggestion } from '@/core/progression'
import type { Values } from './logic'

export type PadField = 'weight' | 'reps' | 'duration'
export interface PadTarget {
  setId: string
  field: PadField
}

/** Everything the page needs at event time about one exercise on screen (registered by its block). */
export interface ExInfo {
  se: SessionExercise
  ex: ExerciseDef
  name: string
  incrementKg: number
  traits: LoadTraits
  ghosts: Map<string, Values>
  previous: Map<string, WorkoutSet | undefined>
  numbers: Map<string, number>
  /** This exercise's done sets from other sessions (PR baseline). */
  prior: WorkoutSet[]
  suggestion: Suggestion | null
  prs: Map<string, PRKind[]>
  /** History has loaded, so ghosts are final (not a first-paint placeholder). */
  ready: boolean
}

export interface WorkoutActions {
  toggle(setId: string): void
  openPad(setId: string, field: PadField): void
  copyPrevious(setId: string): void
  deleteSet(setId: string): void
  addSet(seId: string): void
  openSetSheet(setId: string): void
  openMenu(seId: string): void
  openRest(seId: string): void
  openSetup(exerciseId: string): void
  openTechnique(exerciseId: string): void
  toggleStopwatch(setId: string): void
  register(info: ExInfo): void
}

export interface WorkoutCtx {
  sessionId: string
  units: Units
  rtl: boolean
  pad: PadTarget | null
  /** Set the lifter is on (white ring on its ✓). */
  nextUpId: string | null
  /** Set that just earned a PR (animates its mark once). */
  freshPrId: string | null
  showRpe: boolean
  stopwatch: { setId: string; startedAt: number } | null
  actions: WorkoutActions
}

export const WorkoutContext = createContext<WorkoutCtx | null>(null)

export function useWorkout(): WorkoutCtx {
  const v = useContext(WorkoutContext)
  if (!v) throw new Error('useWorkout outside WorkoutContext')
  return v
}
