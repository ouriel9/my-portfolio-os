/**
 * Tennis on the watch (design §5.4): the JS side of the native contract. Everything the plugin
 * returns is parsed defensively, and no call rejects.
 */
import { describe, expect, it, vi } from 'vitest'
import { createAndroidTennisWatch, parseMatchEvent, parseMatches, webTennisWatch, type TennisWatchPlugin } from './tennisWatch'

const plugin = (over: Partial<TennisWatchPlugin> = {}): TennisWatchPlugin => ({
  getTennisMatches: async () => ({ matches: [] }),
  ackTennisMatch: async () => ({ ok: true }),
  addListener: async () => ({ remove: async () => undefined }),
  ...over,
})

describe('parseMatches', () => {
  it('keeps well-formed entries, json as text or object, and the bad flag', () => {
    expect(
      parseMatches({
        matches: [
          { mid: 'tw1765432100', v: 1, json: '{"t":"tennis"}' },
          { mid: 'tw1765432200', v: 3, json: { t: 'tennis' }, bad: true },
        ],
      }),
    ).toEqual([
      { mid: 'tw1765432100', v: 1, json: '{"t":"tennis"}', bad: false },
      { mid: 'tw1765432200', v: 3, json: { t: 'tennis' }, bad: true },
    ])
  })

  it('drops entries without a match id or revision, and anything that is not a list', () => {
    const list = parseMatches({
      matches: [
        null,
        { mid: 's1', v: 1, json: '{}' },
        { mid: 'tw1765432100', v: -1, json: '{}' },
        { mid: 'tw1765432100', v: 1.5, json: '{}' },
        { mid: 'tw1765432100', v: 1000, json: '{}' },
        { mid: 'tw12', v: 1, json: '{}' },
        { v: 1, json: '{}' },
      ],
    })
    expect(list).toEqual([])
    expect(parseMatches(undefined)).toEqual([])
    expect(parseMatches({ matches: 'x' })).toEqual([])
    // A missing json reads as null (parseSummary then refuses it).
    expect(parseMatches({ matches: [{ mid: 'tw1765432100', v: 0 }] })).toEqual([{ mid: 'tw1765432100', v: 0, json: null, bad: false }])
  })
})

describe('parseMatchEvent', () => {
  it('reads { mid, v } and nothing else', () => {
    expect(parseMatchEvent({ mid: 'tw1765432100', v: 2 })).toEqual({ mid: 'tw1765432100', v: 2 })
    expect(parseMatchEvent({ mid: 'tw1765432100' })).toBeNull()
    expect(parseMatchEvent({ mid: 'x', v: 1 })).toBeNull()
    expect(parseMatchEvent('tw1765432100')).toBeNull()
  })
})

describe('createAndroidTennisWatch', () => {
  it('lists, acknowledges with { mid, v } and never rejects', async () => {
    const ack = vi.fn(async () => ({ ok: true }))
    const b = createAndroidTennisWatch(plugin({ getTennisMatches: async () => ({ matches: [{ mid: 'tw1765432100', v: 1, json: '{}' }] }), ackTennisMatch: ack }))
    expect(b.available).toBe(true)
    expect(await b.list()).toHaveLength(1)
    expect(await b.ack('tw1765432100', 1)).toBe(true)
    expect(ack).toHaveBeenCalledWith({ mid: 'tw1765432100', v: 1 })
  })

  it('an older native build (no such methods) reads as nothing; a failed ack is false', async () => {
    const missing = createAndroidTennisWatch(
      plugin({
        getTennisMatches: async () => {
          throw new Error('not implemented')
        },
        ackTennisMatch: async () => {
          throw new Error('not implemented')
        },
        addListener: async () => {
          throw new Error('not implemented')
        },
      }),
    )
    expect(await missing.list()).toEqual([])
    expect(await missing.ack('tw1765432100', 1)).toBe(false)
    const h = await missing.addListener(() => undefined)
    await expect(h.remove()).resolves.toBeUndefined()
    expect(await createAndroidTennisWatch(plugin({ ackTennisMatch: async () => ({ ok: false }) })).ack('tw1765432100', 1)).toBe(false)
  })

  it("passes on well-formed 'tennis' events only", async () => {
    let fire: (data: unknown) => void = () => undefined
    const b = createAndroidTennisWatch(
      plugin({
        addListener: async (_e, cb) => {
          fire = cb
          return { remove: async () => undefined }
        },
      }),
    )
    const seen: unknown[] = []
    await b.addListener((e) => seen.push(e))
    fire({ mid: 'tw1765432100', v: 1 })
    fire({ mid: 'nope', v: 1 })
    fire(null)
    expect(seen).toEqual([{ mid: 'tw1765432100', v: 1 }])
  })

  it('the web bridge holds nothing', async () => {
    expect(webTennisWatch.available).toBe(false)
    expect(await webTennisWatch.list()).toEqual([])
    expect(await webTennisWatch.ack('tw1765432100', 1)).toBe(false)
  })
})
