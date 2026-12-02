// @vitest-environment node
/** Every built-in library exercise must have its own 3D clip. */
import { describe, expect, it } from 'vitest'
import { EXERCISE_META } from '@/data/exerciseMeta'
import { CLIP_IDS } from './clip-ids'

describe('clip coverage', () => {
  it('every library exercise has a registered clip', () => {
    const missing = Object.keys(EXERCISE_META).filter((id) => !CLIP_IDS.includes(id))
    expect(missing).toEqual([])
  })
})
