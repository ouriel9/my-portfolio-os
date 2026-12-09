/**
 * Framing the worked muscles (Muscles and Work map modes): which sheets are "worked", the box they
 * sweep through the clip, and the line-of-sight guard that keeps the clip's framing when a close
 * camera would sit behind another part of the body.
 */
import { describe, expect, it } from 'vitest'
import { clipWorkMap } from '@/data/anatomy'
import { MUSCLE_DEFS } from '@/data/anatomy/muscles'
import { getClip } from '../clips/registry'
import { clipBounds } from '../clips/evaluate'
import { presetAngles } from '../scene/fit'
import { FOCUS_MIN, focusBounds, framingFor, sightBlocked, workedDefs } from './focus'

const ids = (d: readonly { id: string }[]) => d.map((x) => x.id)

describe('worked-muscle framing', () => {
  it('takes the regions at the map\'s top level, else the primary muscles', () => {
    expect(ids(workedDefs(clipWorkMap('barbell-bench-press'), []))).toEqual(['pectoralis-major'])
    expect(ids(workedDefs(clipWorkMap('barbell-back-squat'), []))).toContain('quadriceps-femoris')
    // Muscles mode (no map): the exercise's primaries that have a sheet
    expect(ids(workedDefs(null, ['side-delts']))).toEqual(['deltoid'])
    expect(ids(workedDefs(null, ['calves']))).toEqual(['gastrocnemius', 'soleus'])
    // P5c: every v2 group has a sheet now (the forearms: the brachioradialis and the two forearm groups)
    expect(ids(workedDefs(null, ['forearms']))).toEqual(['brachioradialis', 'forearm-flexors', 'forearm-extensors'])
    expect(ids(workedDefs(null, ['biceps']))).toEqual(['biceps-brachii'])
  })

  it('frames a padded box around the worked sheets, never smaller than a chest-and-arms close-up, inside the clip\'s framing', () => {
    const clip = getClip('barbell-bench-press')!
    const pec = MUSCLE_DEFS.filter((d) => d.id === 'pectoralis-major')
    const f = focusBounds(clip, pec)!
    const all = clipBounds(clip, 12, true)
    for (let k = 0; k < 3; k++) {
      expect(f.max[k] - f.min[k]).toBeGreaterThanOrEqual(FOCUS_MIN - 1e-9)
      expect(Number.isFinite(f.min[k]) && Number.isFinite(f.max[k])).toBe(true)
    }
    // smaller than the whole scene the clay view frames (that is the point)
    const vol = (b: typeof f) => (b.max[0] - b.min[0]) * (b.max[1] - b.min[1]) * (b.max[2] - b.min[2])
    expect(vol(f)).toBeLessThan(vol(all) / 4)
    expect(focusBounds(clip, [])).toBeNull()
  })

  it('keeps the clip\'s framing where the body would hide the worked muscles from the close camera', () => {
    const bench = getClip('barbell-bench-press')!
    const pec = workedDefs(clipWorkMap(bench.id), [])
    // a lying figure seen from its feet: the knees would fill the view
    expect(framingFor(bench, pec, presetAngles('front', bench.camera))).toBeNull()
    // from the head end and from the hero three-quarter view the chest is in plain sight
    expect(framingFor(bench, pec, presetAngles('back', bench.camera))).not.toBeNull()
    expect(framingFor(bench, pec, presetAngles('three-quarter', bench.camera))).not.toBeNull()
    // free orbit: no angles to test, the box stands
    expect(framingFor(bench, pec, null)).not.toBeNull()
    const squat = getClip('barbell-back-squat')!
    const quads = workedDefs(clipWorkMap(squat.id), [])
    const f = focusBounds(squat, quads)!
    expect(sightBlocked(squat, f, presetAngles('three-quarter', squat.camera)!)).toBe(false)
  })
})
