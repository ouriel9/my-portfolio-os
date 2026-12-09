import { describe, expect, it, vi } from 'vitest'
import { createAndroidWatchMetrics, parseAppStatus, parseLine, parseRead, parseUpdate, webWatchMetrics, type WatchMetricsPlugin } from './watchMetrics'

describe('watch metrics parsing (getWatchMetrics, the metrics event, getGarminStatus)', () => {
  it('keeps valid hr and rec lines in file order, one per number, and drops the rest', () => {
    const r = parseRead('s1', {
      sid: 's1',
      lines: [
        { t: 'rec', n: 2, g: 1, st: 'started', at: 1000, z: [95, 114, 133, 152, 171, 190], sp: 10, ss: 20 },
        { t: 'hr', n: 1, g: 1, o: 0, e: 5000, at: 6000, a: 1000, h: [120, 0, -3, 'x', 121.4], kc: 12 },
        { t: 'hr', n: 1, g: 1, o: 0, e: 5000, at: 6000, a: 1000, h: [1] }, // the same number again
        { t: 'hr', n: 3, g: 0, o: 0, e: 0, at: 1, h: [] }, // segment 0 is never the watch
        { t: 'rec', n: 4, g: 1, st: 'paused', at: 1 },
        { t: 'hr', n: 5, g: 1, o: -1, e: 0, at: 1, h: [] },
        null,
        { t: 'rec', n: 6, g: 1, st: 'saved', at: 9000, dur: 61000, kc: 40, ha: 120, hm: 150, laps: 3, partial: true, err: 'x'.repeat(200) },
      ],
      segments: [{ g: 1, hn: 5, anchor: 1000 }, { g: 'x' }],
      latest: { at: 5000, g: 1, bpm: 121, kcal: 12 },
      rec: { t: 'rec', g: 1, st: 'saved', at: 9000 },
      upTo: 6,
    })
    expect(r.lines.map((l) => l.n)).toEqual([1, 2, 6])
    expect(r.lines[0]).toEqual({ t: 'hr', n: 1, g: 1, o: 0, e: 5000, at: 6000, a: 1000, h: [120, 0, 0, 0, 121], kc: 12 })
    expect(r.lines[1]).toMatchObject({ t: 'rec', st: 'started', z: [95, 114, 133, 152, 171, 190], sp: 10, ss: 20 })
    expect(r.lines[2]).toMatchObject({ st: 'saved', dur: 61000, kc: 40, ha: 120, hm: 150, laps: 3, partial: true })
    expect((r.lines[2] as { err: string }).err).toHaveLength(80)
    expect(r.segments).toEqual([{ g: 1, hn: 5, anchor: 1000 }])
    expect(r.latest).toEqual({ at: 5000, g: 1, bpm: 121, kcal: 12 })
    expect(r.rec).toMatchObject({ st: 'saved', g: 1 })
    expect(r.upTo).toBe(6)
  })

  it('anything else reads as nothing', () => {
    expect(parseRead('s', null)).toEqual({ sid: 's', lines: [], segments: [], latest: null, rec: null, upTo: 0 })
    expect(parseRead('s', { lines: 'x', segments: 3 }).lines).toEqual([])
    expect(parseLine({ t: 'hello', n: 1, g: 1, at: 1 })).toBeNull()
  })

  it('an hr line without its anchor candidate computes it from at − e', () => {
    expect(parseLine({ t: 'hr', n: 1, g: 2, o: 4, e: 3000, at: 10_000, h: [100] })).toMatchObject({ a: 7000 })
  })

  it('the metrics event and the watch-app status', () => {
    expect(parseUpdate({ sid: 's', g: 2, at: 5, bpm: 130, kcal: 40 })).toEqual({ sid: 's', g: 2, at: 5, bpm: 130, kcal: 40, rec: null })
    expect(parseUpdate({ sid: 's', at: 5, rec: 'failed', bpm: 0 })).toEqual({ sid: 's', g: 1, at: 5, bpm: null, kcal: null, rec: 'failed' })
    expect(parseUpdate({ sid: 's', at: 5, bpm: 121.5 })?.bpm).toBe(122)
    expect(parseUpdate({ at: 5 })).toBeNull()
    expect(parseAppStatus({ state: 'connected', device: 'Epix', appOpen: false, watchApp: 'v3', openRequest: { sid: 's', status: 'prompt-shown', at: 9, auto: true } })).toEqual({
      known: true,
      appOpen: false,
      watchApp: 'v3',
      openRequest: { sid: 's', status: 'prompt-shown', at: 9, auto: true },
    })
    expect(parseAppStatus({ state: 'unavailable', watchApp: 'v9', openRequest: { status: 'weird', at: 1 } })).toEqual({ known: false, appOpen: null, watchApp: null, openRequest: null })
  })
})

describe('the Android bridge never rejects', () => {
  const failing: WatchMetricsPlugin = {
    getWatchMetrics: () => Promise.reject(new Error('x')),
    ackWatchMetrics: () => Promise.reject(new Error('x')),
    dropWatchMetrics: () => Promise.reject(new Error('x')),
    setGarminRecording: () => Promise.reject(new Error('x')),
    openWatchApp: () => Promise.reject(new Error('x')),
    getGarminStatus: () => Promise.reject(new Error('x')),
    addListener: () => Promise.reject(new Error('x')),
  }
  it('an older native build without the methods reads as nothing', async () => {
    const b = createAndroidWatchMetrics(failing)
    expect((await b.get('s')).lines).toEqual([])
    expect(await b.ack('s', 3)).toBeNull()
    expect(await b.drop(['a'])).toBeNull()
    await expect(b.setRecording(true)).resolves.toBeUndefined()
    expect(await b.openWatchApp()).toBe('unavailable')
    expect((await b.appStatus()).known).toBe(false)
    await expect((await b.addListener(() => undefined)).remove()).resolves.toBeUndefined()
  })

  it('passes the calls through and parses the answers', async () => {
    let listener: ((d: unknown) => void) | null = null
    const plugin: WatchMetricsPlugin = {
      getWatchMetrics: vi.fn(async () => ({ lines: [], upTo: 0 })),
      ackWatchMetrics: vi.fn(async () => ({ left: 2 })),
      dropWatchMetrics: vi.fn(async () => ({ dropped: 4 })),
      setGarminRecording: vi.fn(async () => undefined),
      openWatchApp: vi.fn(async () => ({ status: 'already-running' })),
      getGarminStatus: vi.fn(async () => ({ state: 'connected', appOpen: true })),
      addListener: vi.fn(async (_e: 'metrics', cb: (d: unknown) => void) => {
        listener = cb
        return { remove: async () => undefined }
      }),
    }
    const b = createAndroidWatchMetrics(plugin)
    expect(await b.ack('s', 0)).toBeNull() // nothing to acknowledge: no call
    expect(plugin.ackWatchMetrics).not.toHaveBeenCalled()
    expect(await b.ack('s', 7)).toBe(2)
    expect(plugin.ackWatchMetrics).toHaveBeenCalledWith({ sid: 's', upToLine: 7 })
    expect(await b.drop(['a', 'b'])).toBe(4)
    expect(plugin.dropWatchMetrics).toHaveBeenCalledWith({ keepSids: ['a', 'b'] })
    await b.setRecording(false)
    expect(plugin.setGarminRecording).toHaveBeenCalledWith({ on: false })
    expect(await b.openWatchApp()).toBe('already-running')
    expect(await b.appStatus()).toMatchObject({ known: true, appOpen: true })
    const seen: unknown[] = []
    await b.addListener((u) => seen.push(u))
    listener!({ sid: 's', at: 1, bpm: 99 })
    listener!({ junk: true })
    expect(seen).toEqual([{ sid: 's', g: 1, at: 1, bpm: 99, kcal: null, rec: null }])
  })

  it('the web bridge is a no-op', async () => {
    expect(webWatchMetrics.available).toBe(false)
    expect((await webWatchMetrics.get('s')).upTo).toBe(0)
    expect(await webWatchMetrics.openWatchApp()).toBe('unavailable')
  })
})
