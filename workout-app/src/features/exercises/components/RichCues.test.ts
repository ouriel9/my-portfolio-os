import { describe, expect, it } from 'vitest'
import { hasCues } from './RichCues'

describe('hasCues', () => {
  it('is true for a library exercise with cues and false for a custom one', () => {
    expect(hasCues('cable-reverse-fly')).toBe(true)
    expect(hasCues('seated-dumbbell-curl')).toBe(true)
    // Custom exercises have no library content, so RichCues renders nothing for them.
    expect(hasCues('custom-1712345678901')).toBe(false)
  })
})
