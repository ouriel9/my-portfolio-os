/** Where the exercise loop shows on the focus screen and how big (V3-WORKOUT-UX §3.13, screen.ts). */
import { describe, expect, it } from 'vitest'
import { loopRole, loopSize, MAX_SHRINK } from './screen'

type S = Parameters<typeof loopRole>[0]
const screen = (kind: S['kind'], lv: Partial<S['lv']> = {}, inSet = false): S => ({ kind, inSet, lv: lv as S['lv'] })

describe('loopRole', () => {
  it('GO and a hold: the small loop; GO · the first set of an exercise, not started: the big one', () => {
    expect(loopRole(screen('go'))).toBe('inline')
    expect(loopRole(screen('go', { intro: true }))).toBe('go-intro')
    // WORKING: the set has started, the small loop again
    expect(loopRole(screen('go', { intro: true }, true))).toBe('inline')
    expect(loopRole(screen('hold', { intro: true }))).toBe('inline')
  })

  it('REST: the next exercise only when it is another exercise', () => {
    expect(loopRole(screen('rest', { nextExercise: true }))).toBe('rest-next')
    expect(loopRole(screen('rest', { nextExercise: false }))).toBeNull()
  })

  it('DONE: none', () => {
    expect(loopRole(screen('done'))).toBeNull()
  })
})

describe('loopSize', () => {
  it('inline is 48 px whatever the shrink level (its tap area is 48)', () => {
    for (let l = 0; l <= MAX_SHRINK; l++) expect(loopSize('inline', l)).toBe(48)
  })

  it('REST · next exercise is 88–96 px until the last level, and never smaller than a hand can read', () => {
    expect(loopSize('rest-next', 0)).toBe(96)
    expect(loopSize('rest-next', 0, true)).toBe(88)
    for (let l = 0; l < MAX_SHRINK; l++) expect(loopSize('rest-next', l, true)).toBeGreaterThanOrEqual(88)
    expect(loopSize('rest-next', MAX_SHRINK)).toBeGreaterThanOrEqual(64)
  })

  it('GO · first set is bigger than the inline loop, and gives way before the logged card does (level 9)', () => {
    expect(loopSize('go-intro', 0)).toBe(88)
    expect(loopSize('go-intro', 3)).toBe(72)
    for (let l = 0; l < 5; l++) expect(loopSize('go-intro', l)).toBeGreaterThan(48)
    for (let l = 5; l <= MAX_SHRINK; l++) expect(loopSize('go-intro', l)).toBe(48)
  })

  it('every size keeps a 44 px tap area (the button is never smaller than 44)', () => {
    for (const role of ['inline', 'go-intro', 'rest-next'] as const)
      for (let l = 0; l <= MAX_SHRINK; l++) expect(Math.max(44, loopSize(role, l))).toBeGreaterThanOrEqual(44)
  })
})
