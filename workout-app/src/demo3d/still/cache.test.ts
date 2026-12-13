// @vitest-environment node
/** Cache keys, size buckets and the reference-counted LRU of the pose stills. */
import { describe, expect, it } from 'vitest'
import { DEFAULT_ACCENT, DEFAULT_BODY_COLOR } from '../rig/mannequin-view'
import {
  type ImageSpec,
  STILL_ACCENT,
  STILL_BODY,
  StillCache,
  dprBucket,
  imageKey,
  imagePixels,
  sizeBucket,
  splitHighlight,
  wrapPhase,
} from './cache'

const base: ImageSpec = {
  clipId: 'cable-reverse-fly',
  phase: 0.33,
  view: 'front',
  muscles: [],
  body: '#d8cec3',
  accent: '#eb7c33',
  size: 280,
  dpr: 2,
}

describe('image key', () => {
  it('changes with clip, phase, view, tinted muscles, body colour and pixel size', () => {
    const k = imageKey(base)
    expect(imageKey({ ...base, clipId: 'face-pull' })).not.toBe(k)
    expect(imageKey({ ...base, phase: 0.34 })).not.toBe(k)
    expect(imageKey({ ...base, view: 'side' })).not.toBe(k)
    expect(imageKey({ ...base, muscles: ['rear-delts'] })).not.toBe(k)
    expect(imageKey({ ...base, body: '#ffffff' })).not.toBe(k)
    expect(imageKey({ ...base, size: 320 })).not.toBe(k)
    expect(imageKey({ ...base, dpr: 1 })).not.toBe(k)
  })

  it('a tight frame is its own image, and keeps the default keys as they were', () => {
    const k = imageKey(base)
    expect(imageKey({ ...base, tight: false })).toBe(k)
    expect(imageKey({ ...base, tight: true })).not.toBe(k)
    // a frame box wins over `tight` in the engine, so it names the image
    const box = { min: [0, 0, 0], max: [1, 1, 1] } as const
    expect(imageKey({ ...base, frameBox: box, tight: true })).toBe(imageKey({ ...base, frameBox: box }))
  })

  it('includes the anatomy mode; a clay key is unchanged from v2', () => {
    const k = imageKey(base)
    expect(imageKey({ ...base, mode: 'clay' })).toBe(k)
    expect(imageKey({ ...base, mode: 'muscles' })).not.toBe(k)
    expect(imageKey({ ...base, mode: 'work' })).not.toBe(imageKey({ ...base, mode: 'muscles' }))
  })

  it('ignores what does not change the picture', () => {
    const k = imageKey(base)
    // the accent only matters when a muscle is tinted
    expect(imageKey({ ...base, accent: '#123456' })).toBe(k)
    const tinted = imageKey({ ...base, muscles: ['rear-delts'] })
    expect(imageKey({ ...base, muscles: ['rear-delts'], accent: '#123456' })).not.toBe(tinted)
    // same size bucket / dpr bucket, same phase after wrapping, muscle order and duplicates
    expect(imageKey({ ...base, size: 262 })).toBe(k)
    expect(imageKey({ ...base, dpr: 2.2 })).toBe(k)
    expect(imageKey({ ...base, phase: 1.33 })).toBe(k)
    expect(imageKey({ ...base, phase: 0.3301 })).toBe(k)
    expect(imageKey({ ...base, muscles: ['traps', 'rear-delts', 'traps'] })).toBe(imageKey({ ...base, muscles: ['rear-delts', 'traps'] }))
    expect(imageKey({ ...base, accent: '#EB7C33', muscles: ['traps'] })).toBe(imageKey({ ...base, muscles: ['traps'] }))
  })

  it('buckets sizes and device pixel ratios', () => {
    expect(sizeBucket(240)).toBe(240)
    expect(sizeBucket(241)).toBe(280)
    expect(sizeBucket(10)).toBe(80)
    expect(sizeBucket(4000)).toBe(480)
    expect(sizeBucket(Number.NaN)).toBe(240)
    expect(dprBucket(1)).toBe(1)
    expect(dprBucket(1.3)).toBe(1.5)
    expect(dprBucket(2.625)).toBe(2)
    expect(dprBucket(0.5)).toBe(1)
    expect(imagePixels(300, 2.75)).toBe(640)
    expect(wrapPhase(-0.25)).toBeCloseTo(0.75, 12)
    expect(wrapPhase(Number.NaN)).toBe(0)
  })

  it('splits highlight names into tinted muscles and ring targets', () => {
    expect(splitHighlight(['lElbow', 'biceps', 'chest', 'sternum', 'nope'])).toEqual({ muscles: ['biceps', 'chest'], targets: ['lElbow', 'sternum', 'nope'] })
    expect(splitHighlight(undefined)).toEqual({ muscles: [], targets: [] })
  })

  it("uses the viewer's clay and accent", () => {
    expect(STILL_BODY.toLowerCase()).toBe(DEFAULT_BODY_COLOR.toLowerCase())
    expect(STILL_ACCENT.toLowerCase()).toBe(DEFAULT_ACCENT.toLowerCase())
  })
})

describe('StillCache', () => {
  const make = (max = 2, bytes = 1000) => {
    const evicted: string[] = []
    const c = new StillCache<string>((v) => evicted.push(v), max, bytes)
    return { c, evicted }
  }

  it('never evicts referenced or pending entries', () => {
    const { c, evicted } = make(2)
    for (const k of ['a', 'b', 'c']) c.acquire(k)
    c.fulfil('a', 'url-a', 10)
    c.fulfil('b', 'url-b', 10)
    expect(evicted).toEqual([])
    expect(c.size).toBe(3)
    c.release('a')
    // over capacity: the released, finished one goes
    expect(evicted).toEqual(['url-a'])
    expect(c.get('a')).toBeUndefined()
    // 'c' is still pending: kept
    c.release('c')
    expect(c.get('c')).toBeDefined()
  })

  it('evicts least recently used first, by count and by bytes', () => {
    const { c, evicted } = make(3, 100)
    for (const k of ['a', 'b', 'c']) {
      c.acquire(k)
      c.fulfil(k, `url-${k}`, 30)
    }
    c.release('b')
    c.release('a')
    c.release('c')
    expect(evicted).toEqual([])
    // touching 'b' again makes 'a' the oldest
    c.acquire('b')
    c.release('b')
    c.acquire('d')
    c.fulfil('d', 'url-d', 30) // 4 entries, 120 bytes → one goes
    expect(evicted).toEqual(['url-a'])
    c.acquire('e')
    c.fulfil('e', 'url-e', 60) // 4 entries, 150 bytes → 'c' then 'b' go
    expect(evicted).toEqual(['url-a', 'url-c', 'url-b'])
  })

  it('reference counts: two holders of one key', () => {
    const { c, evicted } = make(0)
    c.acquire('a')
    c.acquire('a')
    c.fulfil('a', 'url-a', 1)
    c.release('a')
    expect(evicted).toEqual([])
    c.release('a')
    expect(evicted).toEqual(['url-a'])
    // releasing an unknown key is harmless
    c.release('zzz')
  })

  it('delete and clearUnused hand values to onEvict', () => {
    const { c, evicted } = make(10)
    c.acquire('a')
    c.fulfil('a', 'url-a', 1)
    c.acquire('b')
    c.fulfil('b', 'url-b', 1)
    c.release('b')
    c.clearUnused()
    expect(evicted).toEqual(['url-b'])
    c.delete('a')
    expect(evicted).toEqual(['url-b', 'url-a'])
    c.acquire('p')
    c.delete('p') // pending: nothing to revoke
    expect(evicted).toEqual(['url-b', 'url-a'])
  })
})
