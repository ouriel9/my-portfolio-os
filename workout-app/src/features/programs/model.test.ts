import { describe, expect, it } from 'vitest'
import type { Program, ProgramExercise, ProgramWorkout } from '@/core/types'
import {
  addWorkout,
  blankWorkouts,
  clampSlot,
  duplicateWorkout,
  insertSlot,
  letterFor,
  linkedWithNext,
  moveItem,
  newSlot,
  nextWorkoutName,
  normalizeSupersets,
  plateLabel,
  removeSlot,
  removeWorkout,
  renameWorkout,
  reorderSlots,
  reorderWorkouts,
  setSupersetWithNext,
  splitLabel,
} from './model'

const slot = (id: string, g: string | null = null): ProgramExercise => ({
  id,
  exerciseId: `ex-${id}`,
  sets: 4,
  repMin: 8,
  repMax: 12,
  restSec: 90,
  supersetGroup: g,
})
const wk = (id: string, name: string, exercises: ProgramExercise[] = []): ProgramWorkout => ({ id, name, focus: '', exercises })
const prog = (workouts: ProgramWorkout[]): Program => ({ id: 'p', name: 'P', workouts, createdAt: 0, updatedAt: 0 })
const groups = (w: ProgramWorkout) => w.exercises.map((e) => e.supersetGroup ?? null)

describe('names and labels', () => {
  it('letters wrap and plate labels fall back to the rotation letter', () => {
    expect(letterFor(0)).toBe('A')
    expect(letterFor(2)).toBe('C')
    expect(letterFor(26)).toBe('A')
    expect(plateLabel('B', 0)).toBe('B')
    expect(plateLabel('Push', 0)).toBe('A')
    expect(plateLabel('דחיפה', 2)).toBe('C')
  })

  it('split label uses names when short', () => {
    expect(splitLabel([{ name: 'A' }, { name: 'B' }])).toBe('A/B')
    expect(splitLabel([{ name: 'Push' }, { name: 'Pull' }, { name: 'Legs' }])).toBe('A/B/C')
  })

  it('next workout name is the first unused letter', () => {
    expect(nextWorkoutName([])).toBe('A')
    expect(nextWorkoutName([{ name: 'A' }, { name: 'B' }])).toBe('C')
    expect(nextWorkoutName([{ name: 'a' }, { name: 'C' }])).toBe('B')
    expect(nextWorkoutName([{ name: 'Push' }, { name: 'Pull' }, { name: 'Legs' }])).toBe('D')
  })

  it('blank workouts are A, B, C… and clamp to at least one', () => {
    expect(blankWorkouts(3).map((w) => w.name)).toEqual(['A', 'B', 'C'])
    expect(blankWorkouts(0)).toHaveLength(1)
  })
})

describe('workouts', () => {
  const p = prog([wk('a', 'A', [slot('1', 'g'), slot('2', 'g'), slot('3')]), wk('b', 'B')])

  it('adds with the next letter', () => {
    const { program, workout } = addWorkout(p)
    expect(workout.name).toBe('C')
    expect(program.workouts.map((w) => w.id)).toEqual(['a', 'b', workout.id])
    expect(p.workouts).toHaveLength(2) // no mutation
  })

  it('duplicates right after the source with fresh ids and a fresh superset group', () => {
    const { program, workout } = duplicateWorkout(p, 'a')
    expect(program.workouts.map((w) => w.name)).toEqual(['A', 'C', 'B'])
    expect(workout!.exercises.map((e) => e.id)).not.toContain('1')
    const g = groups(workout!)
    expect(g[0]).toBe(g[1])
    expect(g[0]).not.toBe('g')
    expect(g[2]).toBeNull()
  })

  it('removes, renames and reorders', () => {
    expect(removeWorkout(p, 'a').workouts.map((w) => w.id)).toEqual(['b'])
    const r = renameWorkout(p, 'b', '  Pull ', ' Back ')
    expect(r.workouts[1]).toMatchObject({ name: 'Pull', focus: 'Back' })
    expect(renameWorkout(p, 'b', '   ', '').workouts[1].name).toBe('B')
    expect(reorderWorkouts(p, ['b', 'a']).workouts.map((w) => w.id)).toEqual(['b', 'a'])
    expect(reorderWorkouts(p, ['a', 'b'])).toBe(p)
  })
})

describe('slots', () => {
  it('new slots take the library defaults with 3 sets', () => {
    const s = newSlot({ id: 'bench', repRange: [6, 10], restSec: 180 })
    expect(s).toMatchObject({ exerciseId: 'bench', sets: 3, repMin: 6, repMax: 10, restSec: 180 })
  })

  it('clamps bad values', () => {
    expect(clampSlot({ ...slot('x'), sets: 0, repMin: 12, repMax: 8, restSec: 97 })).toMatchObject({
      sets: 1,
      repMin: 12,
      repMax: 12,
      restSec: 90,
    })
  })

  it('moveItem moves and clamps', () => {
    expect(moveItem([1, 2, 3], 0, 2)).toEqual([2, 3, 1])
    expect(moveItem([1, 2, 3], 2, -5)).toEqual([3, 1, 2])
  })

  it('inserting and removing keeps supersets valid', () => {
    const w = wk('a', 'A', [slot('1', 'g'), slot('2', 'g'), slot('3')])
    const removed = removeSlot(w, '2')
    expect(groups(removed)).toEqual([null, null])
    const back = insertSlot(removed, slot('2', 'g'), 1)
    expect(back.exercises.map((e) => e.id)).toEqual(['1', '2', '3'])
  })

  it('reordering apart breaks a superset', () => {
    const w = wk('a', 'A', [slot('1', 'g'), slot('2', 'g'), slot('3')])
    const r = reorderSlots(w, ['1', '3', '2'])
    expect(groups(r)).toEqual([null, null, null])
    expect(reorderSlots(w, ['1', '2', '3'])).toBe(w)
  })
})

describe('supersets', () => {
  it('normalize drops singletons and splits separated runs', () => {
    const out = normalizeSupersets([slot('1', 'g'), slot('2', 'g'), slot('3'), slot('4', 'g'), slot('5', 'g'), slot('6', 'h')])
    const g = out.map((s) => s.supersetGroup)
    expect(g[0]).toBe('g')
    expect(g[1]).toBe('g')
    expect(g[2]).toBeNull()
    expect(g[3]).toBe(g[4])
    expect(g[3]).not.toBe('g')
    expect(g[5]).toBeNull()
  })

  it('links with the next slot and extends an existing group', () => {
    let w = wk('a', 'A', [slot('1'), slot('2'), slot('3')])
    w = setSupersetWithNext(w, '1', true)
    expect(linkedWithNext(w.exercises, 0)).toBe(true)
    expect(linkedWithNext(w.exercises, 1)).toBe(false)
    w = setSupersetWithNext(w, '2', true)
    const g = groups(w)
    expect(g[0]).toBe(g[1])
    expect(g[1]).toBe(g[2])
  })

  it('unlinking in the middle of a giant set keeps both halves valid', () => {
    let w = wk('a', 'A', [slot('1', 'g'), slot('2', 'g'), slot('3', 'g'), slot('4', 'g')])
    w = setSupersetWithNext(w, '2', false)
    const g = groups(w)
    expect(g[0]).toBe(g[1])
    expect(g[2]).toBe(g[3])
    expect(g[1]).not.toBe(g[2])
    expect(linkedWithNext(w.exercises, 1)).toBe(false)
  })

  it('unlinking a pair clears both', () => {
    const w = setSupersetWithNext(wk('a', 'A', [slot('1', 'g'), slot('2', 'g')]), '1', false)
    expect(groups(w)).toEqual([null, null])
  })

  it('the last slot cannot link forward', () => {
    const w = wk('a', 'A', [slot('1'), slot('2')])
    expect(setSupersetWithNext(w, '2', true)).toBe(w)
  })
})
