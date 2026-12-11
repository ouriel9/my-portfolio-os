/**
 * Tennis on the watch (design §5.4): the JS side of the native contract. Everything the plugin
 * returns is parsed defensively, and no call rejects.
 */
import { describe, expect, it, vi } from 'vitest'
import garminJava from '../../android/app/src/main/java/app/forma/training/GarminLink.java?raw'
import storeJava from '../../android/app/src/main/java/app/forma/training/TennisStore.java?raw'
import pluginJava from '../../android/app/src/main/java/app/forma/training/WorkoutSessionPlugin.java?raw'
import watchJava from '../../android/app/src/main/java/app/forma/training/WorkoutWatch.java?raw'
import { MAX_MATCH_SEC, MAX_SPAN_SEC, MATCH_ID } from '@/core/tennisScore'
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

/** Java without comments (string literals kept). */
const code = (src: string) => src.replace(/"(?:\\.|[^"\\])*"|\/\/[^\n]*|\/\*[\s\S]*?\*\//g, (m) => (m.startsWith('"') ? m : ''))

describe('the native side of the contract (Java)', () => {
  it('the plugin has both methods and the event', () => {
    const plugin = code(pluginJava)
    const methods = ['getTennisMatches', 'ackTennisMatch'] as const satisfies readonly Exclude<keyof TennisWatchPlugin, 'addListener'>[]
    for (const m of methods) expect(plugin).toMatch(new RegExp(`@PluginMethod\\s+public void ${m}\\(PluginCall call\\)`))
    expect(plugin).toContain('call.getString("mid")')
    expect(plugin).toContain('call.getDouble("v")')
    expect(plugin).toMatch(/r\.put\("ok", /)
    expect(plugin).toMatch(/notifyListeners\("tennis", data\)/)
    expect(plugin).toMatch(/data\.put\("mid", mid\);\s*data\.put\("v", v\);/)
  })

  it('the store lists {matches: [{mid, v, json, bad?}]}', () => {
    const store = code(storeJava)
    expect(store).toContain('out.put("matches", matches)')
    expect(store).toMatch(/new JSONObject\(\)\.put\("mid", e\.mid\)\.put\("v", e\.v\)\.put\("json", e\.json\)/)
    expect(store).toMatch(/m\.put\("bad", true\)/)
  })

  it('a summary is on disk before the watch is told to delete it', () => {
    // tk makes the watch drop its only copy (tnPend), and tk follows receive() at once: the file's
    // bytes are synced before the rename, so a phone that loses power right after the ack still
    // holds the summary (a process crash alone never loses the page cache). The directory is synced
    // after the rename, so the summary is there under its name too, not only as the .tmp.
    const store = code(storeJava)
    const write = store.slice(store.indexOf('private boolean write(Entry e)'))
    expect(write).toMatch(/\.getFD\(\)\.sync\(\);[\s\S]*if \(move\(tmp, f\)\) \{\s*dirSync\.sync\(dir\);\s*return true;/)
  })

  it('native checks a summary by the same limits as parseSummary', () => {
    const watch = code(watchJava)
    // the match id: the same pattern (Java writes it without anchors, matched whole)
    const javaId = watch.match(/MATCH_ID = Pattern\.compile\("([^"]+)"\)/)?.[1].replace(/\\\\/g, '\\')
    expect(`^${javaId}$`).toBe(MATCH_ID.source)
    expect(watch).toContain('TENNIS_V_MAX = 999')
    expect(Number(watch.match(/MATCH_MAX_SEC = (\d+)L \* 3600L/)?.[1]) * 3600).toBe(MAX_MATCH_SEC)
    expect(Number(watch.match(/MATCH_SPAN_MAX_SEC = (\d+)L \* 24L \* 3600L/)?.[1]) * 24 * 3600).toBe(MAX_SPAN_SEC)
    // twelve hours bound each part; with parts listed, b − a may stretch to the span
    expect(watch).toMatch(/b - a > \(ps != null && ps\.length > 0 \? MATCH_SPAN_MAX_SEC : MATCH_MAX_SEC\)/)
    expect(watch).toMatch(/whole\(p\[1\]\) - whole\(p\[0\]\) > MATCH_MAX_SEC/)
    expect(watch).toContain('TENNIS_SETS_MAX = 3')
    expect(watch).toContain('TENNIS_LOG_MAX = 64')
    expect(watch).toContain('TENNIS_PARTS_MAX = 8')
    expect(watch).toMatch(/if \("live"\.equals\(m\.get\("st"\)\)\) return null;/)
  })

  it('the watch gets tk [mid, v, hg, hn] for 10 minutes, counted as content', () => {
    const link = code(garminJava)
    expect(link).toContain('TENNIS_ACK_MS = 10L * 60_000L')
    expect(link).toMatch(/msg\.put\("tk", l\)/)
    expect(link).toMatch(/withTennisAck\(msg, tk, /)
    expect(link).not.toMatch(/CLOCK_KEYS = [^;]*"tk"/)
  })
})
