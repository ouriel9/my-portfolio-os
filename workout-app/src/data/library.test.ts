import { describe, expect, it } from 'vitest'
import { LIBRARY, selectableExercises, unknownExercise } from './library'

describe('selectableExercises', () => {
  it('leaves archived custom exercises out of pickers but keeps the rest', () => {
    const kept = { ...unknownExercise('my-press'), name: { he: 'לחיצה שלי', en: 'My press', fr: 'My press' } }
    const archived = { ...unknownExercise('old-row'), archived: true }
    const out = selectableExercises([...LIBRARY, kept, archived])
    expect(out).toHaveLength(LIBRARY.length + 1)
    expect(out.some((e) => e.id === 'my-press')).toBe(true)
    expect(out.some((e) => e.id === 'old-row')).toBe(false)
  })
})
