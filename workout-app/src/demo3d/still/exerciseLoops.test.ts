// @vitest-environment node
/** The exercise loops' manifest and typed lookup (V3-WORKOUT-UX §3.13). */
import { readFileSync, readdirSync, statSync } from 'node:fs'
import { join } from 'node:path'
import { describe, expect, it } from 'vitest'
import { CLIP_IDS } from '../clip-ids'
import { listClipIds } from '../clips/registry'
import { STRETCH_STILL_ITEMS } from './stretchStills'
import { LOOP_MAX_CSS, exerciseLoop, exerciseLoopBytes, exerciseLoops, hasExerciseLoop, loadLoopUrl, stillFrame } from './exerciseLoops'

const DIR = join(__dirname, '../../assets/exercise-loops')
/** The neutral pose the viewer falls back to: not an exercise. */
const LIFTING = listClipIds().filter((id) => id !== 'idle-stand')

describe('exercise loops manifest', () => {
  it('has a strip for every lifting clip and for nothing else', () => {
    expect(LIFTING.length).toBe(44)
    expect(exerciseLoops().map((e) => e.id).sort()).toEqual([...LIFTING].sort())
    for (const e of exerciseLoops()) expect(CLIP_IDS).toContain(e.id)
  })

  it('names files that exist, with the bytes the manifest says', () => {
    const files = readdirSync(DIR).filter((f) => f.endsWith('.webp'))
    expect(files.sort()).toEqual(exerciseLoops().map((e) => e.file).sort())
    for (const e of exerciseLoops()) {
      expect(e.file).toBe(`${e.id}.webp`)
      expect(statSync(join(DIR, e.file)).size).toBe(e.bytes)
    }
  })

  it('is a real WebP strip: RIFF/WEBP, as wide as its frames and as tall as one cell', () => {
    for (const e of exerciseLoops()) {
      const b = readFileSync(join(DIR, e.file))
      expect(b.subarray(0, 4).toString()).toBe('RIFF')
      expect(b.subarray(8, 12).toString()).toBe('WEBP')
      // VP8X (alpha): canvas width / height are 24-bit little-endian minus one at 24 and 27
      expect(b.subarray(12, 16).toString()).toBe('VP8X')
      const w = (b[24] | (b[25] << 8) | (b[26] << 16)) + 1
      const h = (b[27] | (b[28] << 8) | (b[29] << 16)) + 1
      expect([w, h]).toEqual([e.frames * e.cell, e.cell])
    }
  })

  it('keeps every cell sharp at the largest CSS size at dpr 2, 8–12 frames a rep', () => {
    for (const e of exerciseLoops()) {
      expect(e.cell).toBeGreaterThanOrEqual(LOOP_MAX_CSS * 2)
      expect(e.frames).toBeGreaterThanOrEqual(8)
      expect(e.frames).toBeLessThanOrEqual(12)
    }
  })

  it('all strips together stay within 1.5 MB', () => {
    expect(exerciseLoopBytes()).toBeLessThanOrEqual(1.5 * 1024 * 1024)
    expect(exerciseLoopBytes()).toBe(exerciseLoops().reduce((n, e) => n + e.bytes, 0))
  })
})

describe('exerciseLoop lookup', () => {
  it('finds a lifting exercise by its clip id', () => {
    const loop = exerciseLoop('barbell-bench-press')
    expect(loop?.id).toBe('barbell-bench-press')
    expect(hasExerciseLoop('lat-pulldown')).toBe(true)
  })

  it('finds nothing for no clip, an unknown id, the idle pose or a stretch', () => {
    expect(exerciseLoop(null)).toBeNull()
    expect(exerciseLoop(undefined)).toBeNull()
    expect(exerciseLoop('')).toBeNull()
    expect(exerciseLoop('not-an-exercise')).toBeNull()
    expect(exerciseLoop('idle-stand')).toBeNull()
    for (const s of Object.values(STRETCH_STILL_ITEMS)) expect(exerciseLoop(s.slug)).toBeNull()
  })

  it('loads a strip URL on demand, only for the one asked', async () => {
    const url = await loadLoopUrl(exerciseLoop('pull-up')!)
    expect(url).toMatch(/pull-up.*\.webp$/)
    expect(await loadLoopUrl({ id: 'x', file: 'missing.webp', frames: 10, cell: 192, bytes: 1 })).toBeNull()
  })

  it('shows the middle of the rep when it must stand still', () => {
    expect(stillFrame(10)).toBe(5)
    expect(stillFrame(8)).toBe(4)
  })
})
