import { afterEach, describe, expect, it, vi } from 'vitest'
import { FormaDB } from '@/core/db'
import { getHeartRate, putHeartRate } from '@/core/heartRateStore'
import type { Session } from '@/core/types'
import { webWatchMetrics, type WatchMetricsBridge, type WatchMetricsRead } from '@/native/watchMetrics'
import { applyWatchRead, createWatchDrainer, drainWatchMetrics, recentWatchSessions } from './watchSync'

const T = 1_700_000_000_000
const Z = [95, 114, 133, 152, 171, 190]

const read = (over: Partial<WatchMetricsRead> = {}): WatchMetricsRead => ({ sid: 's1', lines: [], segments: [], latest: null, rec: null, upTo: 0, ...over })

describe('applyWatchRead', () => {
  it('one series per segment from its anchor; the parts carry kcal and recorded seconds', () => {
    const r = read({
      lines: [
        { t: 'rec', n: 1, g: 1, st: 'started', at: T, z: Z, sp: 10, ss: 20 },
        { t: 'hr', n: 2, g: 1, o: 0, e: 5000, at: T + 5200, a: T + 200, h: [100, 110, 120, 130, 140], kc: 2 },
        { t: 'hr', n: 3, g: 1, o: 5, e: 10_000, at: T + 10_300, a: T + 300, h: [150, 160, 0, 0, 0], kc: 4 },
      ],
      segments: [{ g: 1, hn: 10, anchor: T + 200 }],
      upTo: 3,
    })
    const out = applyWatchRead(r, [], undefined)
    expect(out.series).toEqual([{ ownerId: 's1', owner: 'session', segment: 1, source: 'watch', t0: T + 200, stepSec: 1, bpm: [100, 110, 120, 130, 140, 150, 160] }])
    expect(out.metrics).toMatchObject({
      source: 'watch',
      kcalTotal: 4,
      hrAvg: 130,
      hrMax: 160,
      zones: Z,
      zoneSec: [2, 2, 2, 1, 0],
      garmin: { recorded: true, saved: null, segments: 1, sport: 10, subSport: 20, parts: [{ g: 1, st: 'started', kc: 4, sec: 10 }] },
    })
  })

  it('a saved summary sets the part; a second segment adds up; partial is kept', () => {
    const prev = applyWatchRead(
      read({ lines: [{ t: 'hr', n: 1, g: 1, o: 0, e: 3000, at: T + 3000, a: T, h: [100, 101, 102], kc: 30 }], segments: [{ g: 1, hn: 3, anchor: T }] }),
      [],
      undefined,
    )
    const stored = prev.series.map((s) => ({ ...s, updatedAt: 0 }))
    const next = applyWatchRead(
      read({
        lines: [
          { t: 'rec', n: 2, g: 1, st: 'saved', at: T + 9000, dur: 1_800_000, kc: 200, partial: true },
          { t: 'rec', n: 3, g: 2, st: 'started', at: T + 60_000 },
          { t: 'hr', n: 4, g: 2, o: 0, e: 2000, at: T + 62_000, a: T + 60_000, h: [130, 131], kc: 5 },
        ],
        segments: [
          { g: 1, hn: 3, anchor: T },
          { g: 2, hn: 2, anchor: T + 60_000 },
        ],
      }),
      stored,
      prev.metrics!,
    )
    expect(next.series.map((s) => s.segment)).toEqual([2])
    expect(next.metrics!.kcalTotal).toBe(205)
    expect(next.metrics!.garmin).toMatchObject({
      recorded: true,
      saved: null,
      segments: 2,
      parts: [
        { g: 1, st: 'saved', kc: 200, sec: 1800, partial: true },
        { g: 2, st: 'started', kc: 5, sec: 2 },
      ],
    })
    // Heart rate over both stored segments.
    expect(next.metrics).toMatchObject({ hrAvg: Math.round((100 + 101 + 102 + 130 + 131) / 5), hrMax: 131 })
  })

  it('a state only moves forward, and a later hr batch never overrides a saved kcal', () => {
    const m = applyWatchRead(
      read({
        lines: [
          { t: 'rec', n: 1, g: 1, st: 'saved', at: T, kc: 300, dur: 3_600_000 },
          { t: 'rec', n: 2, g: 1, st: 'started', at: T + 1 },
          { t: 'hr', n: 3, g: 1, o: 0, e: 3_700_000, at: T + 2, a: T, h: [100], kc: 999 },
        ],
      }),
      [],
      undefined,
    ).metrics!
    expect(m.garmin).toMatchObject({ saved: true, parts: [{ g: 1, st: 'saved', kc: 300, sec: 3600 }] })
  })

  it('failed: not recorded, not saved; the heart rate still streams', () => {
    const m = applyWatchRead(
      read({ lines: [{ t: 'rec', n: 1, g: 1, st: 'failed', at: T, err: 'sport' }, { t: 'hr', n: 2, g: 1, o: 0, e: 1000, at: T + 1000, a: T, h: [99] }] }),
      [],
      undefined,
    )
    expect(m.metrics!.garmin).toMatchObject({ recorded: false, saved: false })
    expect(m.series[0].bpm).toEqual([99])
  })

  it('without heart rate (streaming off) the saved summary gives the averages', () => {
    const m = applyWatchRead(read({ lines: [{ t: 'rec', n: 1, g: 1, st: 'saved', at: T, kc: 250, dur: 60_000, ha: 120, hm: 160 }] }), [], undefined).metrics!
    expect(m).toMatchObject({ hrAvg: 120, hrMax: 160, kcalTotal: 250 })
  })

  it('a backfilled summary (Garmin Strength through Health Connect) gives way to the watch', () => {
    const m = applyWatchRead(
      read({ lines: [{ t: 'hr', n: 1, g: 1, o: 0, e: 1000, at: T + 1000, a: T, h: [130], kc: 10 }] }),
      [{ ownerId: 's1', segment: 0, source: 'health-connect', t0: T, stepSec: 1, bpm: [90, 91] }],
      { source: 'health-connect', kcalTotal: 400, kcalActive: 300, hrAvg: 90, distanceM: 12 },
    ).metrics!
    expect(m).toMatchObject({ source: 'watch', kcalTotal: 10, distanceM: 12, hrMax: 130 })
    expect(m.kcalActive).toBeUndefined()
  })

  it('nothing to say: no metrics change', () => {
    expect(applyWatchRead(read(), [], undefined)).toEqual({ series: [], metrics: null })
  })
})

describe('drainWatchMetrics', () => {
  let n = 0
  const fresh = () => new FormaDB(`watch-sync-${n++}`)
  const session = (id: string): Session => ({ id, programId: null, workoutId: null, title: 'A', startedAt: T, endedAt: T + 3_600_000, exercises: [] }) as unknown as Session
  const bridge = (r: WatchMetricsRead) => {
    const ack = vi.fn(async () => 0)
    const b: WatchMetricsBridge = { ...webWatchMetrics, available: true, get: async () => r, ack }
    return { b, ack }
  }

  it('stores the series and the summary, then acknowledges the lines; idempotent', async () => {
    const d = fresh()
    await d.sessions.put(session('s1'))
    const r = read({ lines: [{ t: 'hr', n: 1, g: 1, o: 0, e: 2000, at: T + 2000, a: T, h: [120, 121], kc: 3 }], segments: [{ g: 1, hn: 2, anchor: T }], upTo: 1 })
    const { b, ack } = bridge(r)
    expect(await drainWatchMetrics('s1', { bridge: b, d, now: 5 })).toBe(1)
    expect(ack).toHaveBeenCalledWith('s1', 1)
    expect(await getHeartRate('s1', d)).toEqual([{ ownerId: 's1', owner: 'session', segment: 1, source: 'watch', t0: T, stepSec: 1, bpm: [120, 121], updatedAt: 5 }])
    expect((await d.sessions.get('s1'))!.metrics).toMatchObject({ source: 'watch', kcalTotal: 3, hrMax: 121 })
    // The same lines again (a crash before the ack): nothing doubles.
    await drainWatchMetrics('s1', { bridge: b, d, now: 6 })
    expect((await getHeartRate('s1', d))[0].bpm).toEqual([120, 121])
    d.close()
  })

  it('a session that is gone drops its lines; an imported segment 0 is never touched', async () => {
    const d = fresh()
    const { b, ack } = bridge(read({ sid: 'gone', lines: [{ t: 'hr', n: 1, g: 1, o: 0, e: 0, at: T, a: T, h: [100] }], upTo: 1 }))
    expect(await drainWatchMetrics('gone', { bridge: b, d })).toBeNull()
    expect(ack).toHaveBeenCalledWith('gone', 1)
    expect(await d.heartRate.count()).toBe(0)

    await d.sessions.put(session('s2'))
    await putHeartRate({ ownerId: 's2', owner: 'session', segment: 0, source: 'fit', t0: T, stepSec: 1, bpm: [80] }, d)
    const two = bridge(read({ sid: 's2', lines: [{ t: 'hr', n: 1, g: 1, o: 0, e: 0, at: T, a: T, h: [100] }], upTo: 1 }))
    await drainWatchMetrics('s2', { bridge: two.b, d })
    expect((await getHeartRate('s2', d)).map((s) => [s.segment, s.source, s.bpm])).toEqual([
      [0, 'fit', [80]],
      [1, 'watch', [100]],
    ])
    d.close()
  })

  it('nothing to drain, or no native side: no write, no ack', async () => {
    const d = fresh()
    const { b, ack } = bridge(read())
    expect(await drainWatchMetrics('s1', { bridge: b, d })).toBe(0)
    expect(ack).not.toHaveBeenCalled()
    expect(await drainWatchMetrics('s1', { bridge: webWatchMetrics, d })).toBe(0)
    d.close()
  })

  it('recentWatchSessions: started in the last 2 days, newest first, at most 6', async () => {
    const d = fresh()
    const now = T + 10 * 24 * 3600_000
    for (let i = 0; i < 9; i++) await d.sessions.put({ ...session(`r${i}`), startedAt: now - i * 6 * 3600_000 })
    expect(await recentWatchSessions(d, now)).toEqual(['r0', 'r1', 'r2', 'r3', 'r4', 'r5'])
    d.close()
  })
})

describe('createWatchDrainer', () => {
  afterEach(() => vi.useRealTimers())

  it('one drain per session at a time; a request during it drains once more after it', async () => {
    let release: () => void = () => undefined
    const calls: string[] = []
    const run = vi.fn(async (sid: string) => {
      calls.push(sid)
      if (calls.length === 1) await new Promise<void>((r) => (release = r))
    })
    let t = 0
    const dr = createWatchDrainer(run, 0, () => t)
    const first = dr.drain('a')
    void dr.drain('a')
    void dr.drain('a')
    release()
    await first
    await Promise.resolve()
    expect(calls).toEqual(['a', 'a'])
    t = 10
    await dr.drain('b')
    expect(calls).toEqual(['a', 'a', 'b'])
    dr.dispose()
  })

  it('spaces drains of one session by the gap; now() skips it', async () => {
    vi.useFakeTimers()
    let t = 1000
    const run = vi.fn(async () => undefined)
    const dr = createWatchDrainer(run, 2000, () => t)
    await dr.drain('a')
    expect(run).toHaveBeenCalledTimes(1)
    t = 1500
    await dr.drain('a') // too soon: scheduled
    expect(run).toHaveBeenCalledTimes(1)
    t = 3000
    await vi.advanceTimersByTimeAsync(1500)
    expect(run).toHaveBeenCalledTimes(2)
    await dr.now('a')
    expect(run).toHaveBeenCalledTimes(3)
    dr.dispose()
  })
})
