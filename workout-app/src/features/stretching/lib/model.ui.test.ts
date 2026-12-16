/** The Stretching screens' pure helpers: dose sentences, the list, the editor's edits. */
import { describe, expect, it } from 'vitest'
import type { StretchRoutine } from '@/core/types'
import { STRETCH_TEMPLATES } from '@/data/stretchTemplates'
import {
  addItem,
  blankRoutine,
  copyRoutine,
  hasPnf,
  hiddenRoutines,
  moveSlot,
  reorderSlots,
  insertSlotAt,
  newSlot,
  removeSlot,
  renameRoutine,
  routineMeta,
  setHold,
  setPnf,
  setPolicy,
  shownRoutines,
  slotDose,
  visibleSlots,
} from './model'
import { routineFromTemplate } from './seed'

const t3 = () => routineFromTemplate(STRETCH_TEMPLATES.find((t) => t.id === 't3-mobility')!, 1, [], true)

describe('slotDose', () => {
  it('reads plain, per side, rounds, extra, only and PNF', () => {
    expect(
      slotDose({
        id: 'a',
        exerciseId: 'wrist-flexor',
        sets: 1,
        repMin: 30,
        repMax: 30,
        restSec: 5,
      }),
    ).toEqual({ kind: 'perSide', n: 30 })
    expect(
      slotDose({
        id: 'a',
        exerciseId: 'wrist-flexor',
        sets: 2,
        repMin: 30,
        repMax: 30,
        restSec: 5,
        holdSec: 20,
      }),
    ).toEqual({ kind: 'rounds', n: 20, r: 2 })
    // an item with no side, held twice (the butterfly of the weekly whole-body session)
    expect(slotDose({ id: 'a', exerciseId: 'butterfly', sets: 2, repMin: 60, repMax: 60, restSec: 5 })).toEqual({ kind: 'plainRounds', n: 60, r: 2 })
    expect(slotDose({ id: 'a', exerciseId: 'butterfly', sets: 1, repMin: 60, repMax: 60, restSec: 5 })).toEqual({ kind: 'plain', n: 60 })
    expect(
      slotDose({
        id: 'a',
        exerciseId: 'cross-body-shoulder',
        sets: 1,
        repMin: 30,
        repMax: 30,
        restSec: 5,
        sidePolicy: 'dominant-extra',
        extraDominantSets: 1,
      }),
    ).toMatchObject({ kind: 'extra', r: 2 })
    expect(
      slotDose({
        id: 'a',
        exerciseId: 'cross-body-shoulder',
        sets: 1,
        repMin: 30,
        repMax: 30,
        restSec: 5,
        sidePolicy: 'dominant-only',
      }),
    ).toMatchObject({ kind: 'only', side: 'dominant' })
    expect(
      slotDose({
        id: 'a',
        exerciseId: 'supine-hamstring',
        sets: 1,
        repMin: 30,
        repMax: 30,
        restSec: 5,
        pnfCycles: 2,
      }),
    ).toMatchObject({ kind: 'pnf', c: 2 })
    expect(
      slotDose({
        id: 'a',
        exerciseId: 'supine-hamstring',
        sets: 1,
        repMin: 30,
        repMax: 30,
        restSec: 5,
        pnfCycles: 2,
        sidePolicy: 'dominant-only',
      }),
    ).toMatchObject({ kind: 'pnfOnly' })
  })
  it('an item with no side is a plain hold', () => {
    const plain = STRETCH_TEMPLATES.flatMap((t) => t.slots)
      .map((s) => s.item)
      .find((id) => slotDose(newSlot(id)!).kind === 'plain')
    expect(plain).toBeTruthy()
  })
})

describe('routine list and meta', () => {
  it('hides the sleeper from the meta and the slots while Settings keeps it off', () => {
    const r = t3()
    const on = routineMeta(r, 'right', true)
    const off = routineMeta(r, 'right', false)
    expect(on.items).toBe(off.items + 1)
    expect(on.min).toBeGreaterThanOrEqual(off.min)
    expect(visibleSlots(r, false).some((s) => s.exerciseId === 'sleeper-modified')).toBe(false)
  })
  it('splits shown and hidden, bundled order kept', () => {
    const rows: StretchRoutine[] = [
      { ...blankRoutine('B', 'mobility', 3) },
      { ...blankRoutine('A', 'mobility', 1), hidden: true },
      { ...blankRoutine('C', 'mobility', 2) },
    ]
    expect(shownRoutines(rows).map((r) => r.name)).toEqual(['C', 'B'])
    expect(hiddenRoutines(rows).map((r) => r.name)).toEqual(['A'])
  })
})

describe('editor edits', () => {
  const base = () => addItem(addItem(blankRoutine('Mine', 'mobility', 1), 'wrist-flexor', 2), 'supine-hamstring', 3)
  it('adds, moves, removes', () => {
    const r = base()
    expect(r.exercises.map((s) => s.exerciseId)).toEqual(['wrist-flexor', 'supine-hamstring'])
    const down = moveSlot(r, r.exercises[0].id, 1)
    expect(down.exercises.map((s) => s.exerciseId)).toEqual(['supine-hamstring', 'wrist-flexor'])
    expect(moveSlot(r, r.exercises[0].id, -1)).toBe(r)
    expect(removeSlot(r, r.exercises[0].id).exercises).toHaveLength(1)
    expect(addItem(r, 'no-such-item')).toBe(r)
  })
  it('reorders the shown slots by id and keeps the hidden ones in place; undo puts a slot back', () => {
    const r = addItem(base(), 'butterfly', 4)
    const [a, b, c] = r.exercises.map((s) => s.id)
    expect(reorderSlots(r, [c, a, b]).exercises.map((s) => s.id)).toEqual([c, a, b])
    expect(reorderSlots(r, [a, b, c])).toBe(r)
    // b is not shown (e.g. an opt-in item that is off): a and c swap around it.
    expect(reorderSlots(r, [c, a]).exercises.map((s) => s.id)).toEqual([c, b, a])
    const removed = removeSlot(r, b)
    expect(insertSlotAt(removed, r.exercises[1], 1).exercises.map((s) => s.id)).toEqual([a, b, c])
    expect(insertSlotAt(r, r.exercises[1], 0)).toBe(r)
  })
  it('clamps the hold and keeps the rep range in step', () => {
    const r = base()
    const id = r.exercises[0].id
    expect(setHold(r, id, 999).exercises[0]).toMatchObject({
      holdSec: 120,
      repMin: 120,
      repMax: 120,
    })
    expect(setHold(r, id, 1).exercises[0].holdSec).toBe(5)
  })
  it('policy and PNF: extra sets only with dominant-extra, PNF only when the item has it', () => {
    const r = base()
    const id = r.exercises[0].id
    expect(setPolicy(r, id, 'dominant-extra').exercises[0].extraDominantSets).toBe(1)
    expect(setPolicy(setPolicy(r, id, 'dominant-extra'), id, 'both').exercises[0].extraDominantSets).toBeUndefined()
    const h = r.exercises[1].id
    expect(hasPnf('supine-hamstring')).toBe(true)
    expect(setPnf(r, h, 9).exercises[1].pnfCycles).toBe(3)
    expect(setPnf(setPnf(r, h, 2), h, 0).exercises[1].pnfCycles).toBeUndefined()
  })
  it("rename keeps the bundled name when emptied or unchanged; copy is the lifter's own", () => {
    const r = t3()
    expect(renameRoutine(r, 'My mobility', 'Bundled').name).toBe('My mobility')
    expect(renameRoutine({ ...r, name: 'x' }, '  ', 'Bundled').name).toBeUndefined()
    expect(renameRoutine(r, 'Bundled', 'Bundled').name).toBeUndefined()
    const c = copyRoutine({ ...r, days: [1] }, 'Copy')
    expect(c.templateId).toBeUndefined()
    expect(c.days).toBeUndefined()
    expect(c.id).not.toBe(r.id)
    expect(new Set(c.exercises.map((s) => s.id)).size).toBe(c.exercises.length)
  })
})
