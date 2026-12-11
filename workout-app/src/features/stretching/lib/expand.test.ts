import { describe, expect, it } from 'vitest'
import type { ProgramExercise } from '@/core/types'
import { dominantSide, expandRoutine, expandSlot, routineMinutes, routineSeconds, slotSeconds } from './expand'

const slot = (over: Partial<ProgramExercise> & { exerciseId: string }): ProgramExercise => ({ id: 's', sets: 1, repMin: 30, repMax: 30, restSec: 5, ...over })
const sides = (s: ProgramExercise, dom: 'left' | 'right' = 'right') => expandSlot(s, dom).map((x) => (x.side === null ? '-' : x.side === dom ? 'D' : 'N')).join('')

describe('expandSlot', () => {
  it('both sides x2 -> D N D N', () => {
    expect(sides(slot({ exerciseId: 'wrist-flexor', sets: 2, sidePolicy: 'both' }))).toBe('DNDN')
  })
  it('dominant-extra, one round + one extra -> D N D', () => {
    expect(sides(slot({ exerciseId: 'cross-body-shoulder', sidePolicy: 'dominant-extra', extraDominantSets: 1 }))).toBe('DND')
    expect(sides(slot({ exerciseId: 'cross-body-shoulder', sidePolicy: 'dominant-extra' }))).toBe('DND')
  })
  it('dominant-only -> D (x sets)', () => {
    expect(sides(slot({ exerciseId: 'cross-body-shoulder', sidePolicy: 'dominant-only' }))).toBe('D')
    expect(sides(slot({ exerciseId: 'sleeper-modified', sets: 2, sidePolicy: 'dominant-only' }))).toBe('DD')
  })
  it('the dominant side is the settings hand, first', () => {
    const left = expandSlot(slot({ exerciseId: 'wrist-flexor' }), 'left')
    expect(left.map((x) => x.side)).toEqual(['left', 'right'])
    expect(left.map((x) => x.dominant)).toEqual([true, false])
    expect(dominantSide(undefined)).toBe('right')
    expect(dominantSide('left')).toBe('left')
  })
  it('PNF cycles run back to back per side, one set per cycle', () => {
    const sets = expandSlot(slot({ exerciseId: 'supine-hamstring', pnfCycles: 2 }), 'right')
    expect(sets.map((x) => `${x.side}${x.pnf!.cycle}/${x.pnf!.of}`)).toEqual(['right1/2', 'right2/2', 'left1/2', 'left2/2'])
    expect(sets.every((x) => x.holdSec === 30)).toBe(true)
  })
  it('an item without sides gives `sets` sets with side null', () => {
    const sets = expandSlot(slot({ exerciseId: 'raise-court', sets: 2, holdSec: 90 }))
    expect(sets.map((x) => [x.side, x.dominant, x.holdSec])).toEqual([[null, null, 90], [null, null, 90]])
  })
  it('the hold is the slot\'s, else the item\'s default, else 30', () => {
    expect(expandSlot(slot({ exerciseId: 'raise-court' }))[0].holdSec).toBe(90)
    expect(expandSlot(slot({ exerciseId: 'raise-court', holdSec: 45 }))[0].holdSec).toBe(45)
    expect(expandSlot(slot({ exerciseId: 'not-an-item' }))[0].holdSec).toBe(30)
  })
  it('sets are numbered from 0 inside the slot', () => {
    expect(expandSlot(slot({ exerciseId: 'wrist-flexor', sets: 2 })).map((x) => x.index)).toEqual([0, 1, 2, 3])
  })
})

describe('time', () => {
  it('an item takes get-ready + holds + gaps (the research script)', () => {
    // cross-body 30 s D N D at 10 s / 5 s -> 110 s; wall calf 30 s per side -> 75 s.
    expect(slotSeconds(slot({ exerciseId: 'cross-body-shoulder', sidePolicy: 'dominant-extra', transitionSec: 10 }))).toBe(110)
    expect(slotSeconds(slot({ exerciseId: 'calf-wall-bent', transitionSec: 10 }))).toBe(75)
    // T1: 5 s and 3 s.
    expect(slotSeconds(slot({ exerciseId: 'leg-swing-sagittal', holdSec: 20, transitionSec: 5, restSec: 3 }))).toBe(48)
    // PNF, 2 cycles per side: 10 + 4 x 30 + 3 x 5 = 145.
    expect(slotSeconds(slot({ exerciseId: 'half-kneeling-hip-flexor', pnfCycles: 2, transitionSec: 10 }))).toBe(145)
  })
  it('a routine is the sum; minutes round like the research', () => {
    const slots = [slot({ id: 'a', exerciseId: 'calf-wall-bent', transitionSec: 10 }), slot({ id: 'b', exerciseId: 'wrist-flexor', transitionSec: 10 })]
    expect(routineSeconds(slots)).toBe(150)
    expect(expandRoutine(slots)).toHaveLength(4)
    expect(routineMinutes(398)).toBe(7)
    expect(routineMinutes(1128)).toBe(19)
    expect(routineMinutes(20)).toBe(1)
  })
})
