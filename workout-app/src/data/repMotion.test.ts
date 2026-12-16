import { describe, expect, it } from 'vitest'
import repCountMc from '../../garmin/source/RepCount.mc?raw'
import { EXERCISE_META } from './exerciseMeta'
import { REP_MOTION, repMotion } from './repMotion'

describe('repMotion (D71)', () => {
  it('names a class for every lifting exercise whose hands move, and none for the rest', () => {
    const still = ['pull-up', 'hanging-leg-raise', 'leg-press', 'leg-press-calf-raise', 'leg-extension', 'seated-leg-curl', 'lying-leg-curl', 'hip-abduction-machine', 'hip-adduction-machine', 'plank']
    for (const [id, meta] of Object.entries(EXERCISE_META)) {
      if (still.includes(id)) expect(repMotion(id), id).toBe(0)
      else expect(repMotion(id), id).toBeGreaterThan(0)
      if (meta.logType === 'duration') expect(repMotion(id), id).toBe(0)
    }
  })

  it('is 0 for an exercise it does not know (one the lifter made)', () => {
    expect(repMotion('custom-123')).toBe(0)
    expect(repMotion('')).toBe(0)
  })

  it('uses the watch counter codes (RepCount.mc MV_*)', () => {
    const codes = Object.fromEntries([...repCountMc.matchAll(/const MV_(\w+) = (\d+);/g)].map((m) => [m[1].toLowerCase(), Number(m[2])]))
    for (const [name, code] of Object.entries(REP_MOTION)) expect(codes[name], name).toBe(code)
  })
})
