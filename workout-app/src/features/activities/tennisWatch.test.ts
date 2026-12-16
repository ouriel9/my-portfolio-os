/**
 * Tennis kept on Spotter's watch, on the phone (design §5.5–5.6, acceptance §7.6): the summary's
 * upsert order, revisions and dismissals, the FIT parts, the imports around a watch match (rule 1
 * redirect, 2w, the segment-0 merge, the dismissed span), the heart-rate drain and the backup.
 */
import Dexie from 'dexie'
import { describe, expect, it, vi } from 'vitest'
import { addActivity, deleteActivity, restoreActivity, startActivity, updateActivity } from '@/core/activities'
import { cleanV3Data } from '@/core/backupShape'
import { FormaDB } from '@/core/db'
import { metricsKcal } from '@/core/heartRate'
import { getHeartRate, getHeartRateSegment } from '@/core/heartRateStore'
import { IMPORT_HC_KEY, readCursor } from '@/core/importCursor'
import { dedupe } from '@/core/importDedupe'
import { candidateFromHealthConnect, HC_TYPE, type ImportCandidate } from '@/core/importMap'
import { updateSettings } from '@/core/repo'
import { tennisGolden } from '@/core/__fixtures__/tennisGolden'
import { fitTennis, formatFromArray, parseSummary, watchMetricsKeep, type FitTennisLap, type FitTennisSession } from '@/core/tennisScore'
import type { Backup } from '@/core/repo'
import type { Activity } from '@/core/types'
import { drainWatchMetrics } from '@/features/focus/watchSync'
import { applyCandidates, keepImported, markRemoved, reconsiderQueue } from '@/features/imports/apply'
import { getInbox } from '@/features/imports/inbox'
import type { TennisMatchEntry, TennisWatchBridge } from '@/native/tennisWatch'
import { webWatchMetrics, type WatchMetricsBridge, type WatchMetricsRead } from '@/native/watchMetrics'
import { WATCH_MATCH_WAIT_MS } from './tennisWatchDrain'
import { createTennisWatchSyncer, syncTennisWatch } from './tennisWatchSyncer'

/* ───────────────────────── fixtures ───────────────────────── */

const G = tennisGolden()
const MID = G.summary.m
const A = G.summary.a
const B = G.summary.b
const S = 1000
const H = 3600_000
const NOW = B * S + H

let n = 0
const fresh = async () => {
  const d = new FormaDB(`tennis-watch-${n++}`)
  await updateSettings({ locale: 'he', healthConnectImport: { enabled: true, auto: ['run', 'treadmill', 'tennis'], walks: false } as never }, d)
  return d
}

/** The golden summary, with changes (a later revision, another score). */
const summary = (over: Record<string, unknown> = {}) => ({ ...tennisGolden().summary, ...over })

/** The stand-in for native's tennis store: what it lists, and what JS acknowledged. */
function store(...summaries: Array<Record<string, unknown>>) {
  const entries: TennisMatchEntry[] = summaries.map((s) => ({ mid: s.m as string, v: s.v as number, json: JSON.stringify(s), bad: false }))
  const acks: Array<[string, number]> = []
  const bridge: TennisWatchBridge = {
    available: true,
    list: async () => entries.splice(0),
    ack: async (mid, v) => {
      acks.push([mid, v])
      return true
    },
    addListener: async () => ({ remove: async () => undefined }),
  }
  return { bridge, acks, entries }
}

async function sync(d: FormaDB, ...summaries: Array<Record<string, unknown>>) {
  const s = store(...summaries)
  const r = await syncTennisWatch({ bridge: s.bridge, d, now: NOW, drain: async () => undefined, reconsider: () => reconsiderQueue({ d, now: NOW }) })
  return { ...r, acks: s.acks }
}

/** A Health Connect record (heart rate every 5 s at `bpm`). */
function hc(id: string, start: number, end: number, o: { type?: number; bpm?: number; modified?: number; title?: string; kcal?: number; rest?: number } = {}): ImportCandidate {
  const t: number[] = []
  for (let x = start; x < end; x += 5000) t.push(x)
  return candidateFromHealthConnect(
    { id, start, end, type: o.type ?? HC_TYPE.TENNIS, modified: o.modified ?? end, ...(o.title ? { title: o.title } : {}) },
    { hr: { t, bpm: t.map(() => o.bpm ?? 120) }, kcalTotal: o.kcal ?? 700, ...(o.rest ? { restingBpm: o.rest } : {}) },
  )
}

const P1 = [A * S, (A + 2700) * S] as const
const P2 = [(A + 2800) * S, B * S] as const

/** A FIT file of one recording part of the golden match (Spotter's match fields). */
function fit(part: 1 | 2): ImportCandidate {
  const FORMAT = 1113 // best of 3, ad, tiebreak, match tiebreak, singles, me first
  const session: FitTennisSession =
    part === 1
      ? { setsMe: 1, setsOpp: 0, result: 0, pointsMe: 40, pointsOpp: 30, matchId: A, format: FORMAT }
      : { setsMe: 2, setsOpp: 1, result: 1, pointsMe: 78, pointsOpp: 65, matchId: A, format: FORMAT }
  const laps: FitTennisLap[] =
    part === 1
      ? [
          { gm: 6, go: 4, tbm: 0, tbo: 0 },
          { gm: 3, go: 2, tbm: 0, tbo: 0 },
        ]
      : [
          { gm: 3, go: 6, tbm: 0, tbo: 0 },
          { gm: 0, go: 0, tbm: 10, tbo: 8 },
        ]
  const [start, end] = part === 1 ? P1 : P2
  const hr = { t0: start, bpm: new Array<number>((end - start) / S).fill(part === 1 ? 125 : 145) }
  return {
    key: `fit:part${part}:${start}`,
    source: 'fit',
    kind: 'activity',
    type: 'tennis',
    startedAt: start,
    endedAt: end,
    durationSec: (end - start) / S,
    metrics: { source: 'fit', kcalTotal: part === 1 ? 380 : 430, hrAvg: 130, hrMax: 170 },
    hr,
    own: true,
    tennis: fitTennis(session, laps)!,
    origin: 'fit 8/0',
  }
}

const one = async (d: FormaDB, id: string) => (await d.activities.get(id))!
const dismissed = async (d: FormaDB) => readCursor((await d.meta.get(IMPORT_HC_KEY))?.value).dismissed
/** Segment 0's reading at `t` (ms), or null. */
async function seg0At(d: FormaDB, id: string, t: number): Promise<number | null> {
  const s = await getHeartRateSegment(id, 0, d)
  if (!s) return null
  const i = Math.round((t - s.t0) / S)
  return i >= 0 && i < s.bpm.length ? s.bpm[i] : null
}

/* ───────────────────────── the summary: upsert order ───────────────────────── */

describe('upsert of a watch summary (§5.6)', () => {
  it('6: a new match becomes an activity with id = mid, the score and the device summary; then acknowledged', async () => {
    const d = await fresh()
    const r = await sync(d, summary())
    expect(r.created).toEqual([MID])
    expect(r.acks).toEqual([[MID, 1]])
    const a = await one(d, MID)
    expect(a).toMatchObject({
      id: MID,
      type: 'tennis',
      variant: 'singles',
      mode: 'match',
      source: 'watch',
      startedAt: A * S,
      endedAt: B * S,
      durationSec: 5680,
      importKeys: [`watch:${MID}`],
      tennis: {
        result: 'won',
        score: '6-4 3-6 10-8',
        sets: G.sets,
        points: [78, 65],
        format: formatFromArray(G.fmt),
        watch: { mid: MID, v: 1, from: 'summary', parts: [[A, B, 1, 1]], pauses: [[1765435000, 1765435120]], log: G.summary.pl, n: 143 },
      },
      metrics: { source: 'watch', kcalTotal: 812, hrAvg: 141, hrMax: 178, garmin: { recorded: true, saved: true, segments: 1, sport: 8, subSport: 0 } },
    })
    // The same summary again (a resend before the acknowledgement reached the watch): nothing changes.
    const before = a.updatedAt
    expect(await sync(d, summary())).toMatchObject({ same: [MID], created: [] })
    expect((await one(d, MID)).updatedAt).toBe(before)
    expect(await d.activities.count()).toBe(1)
  })

  it('1: a deleted match: the delete dismisses its key and span; a late summary is acknowledged and dropped', async () => {
    const d = await fresh()
    await sync(d, summary())
    await deleteActivity(MID, d)
    expect(await dismissed(d)).toEqual(expect.arrayContaining([`watch:${MID}`, `wspan:${A}-${B}`]))
    const r = await sync(d, summary({ v: 2 }))
    expect(r).toMatchObject({ dropped: [MID], created: [], updated: [] })
    expect(r.acks).toEqual([[MID, 2]])
    expect(await d.activities.count()).toBe(0)
  })

  it('2: a newer revision replaces the watch fields; the lifter keeps effort, notes, variant and label', async () => {
    const d = await fresh()
    await sync(d, summary())
    await updateActivity(MID, { effort: 7, notes: 'strong serve', variant: 'doubles', label: 'Club final' }, d)
    const g = [...G.summary.g.slice(0, 2), [1, 0, 10, 6, 2]]
    const r = await sync(d, summary({ v: 2, g, pw: [78, 61], du: 5600 }))
    expect(r.updated).toEqual([MID])
    expect(await one(d, MID)).toMatchObject({
      effort: 7,
      notes: 'strong serve',
      variant: 'doubles',
      label: 'Club final',
      durationSec: 5600,
      tennis: { score: '6-4 3-6 10-6', points: [78, 61], watch: { v: 2, from: 'summary' } },
    })
    // An older revision (a resend that crossed the newer one) changes nothing.
    expect(await sync(d, summary({ v: 1 }))).toMatchObject({ same: [MID] })
    expect((await one(d, MID)).tennis?.score).toBe('6-4 3-6 10-6')
  })

  it('3: a match merged into an import (the key watch:mid) is updated where it is', async () => {
    const d = await fresh()
    await applyCandidates([hc('r1', A * S, B * S)], { d, now: NOW })
    const imported = (await d.activities.toArray())[0]
    expect(await sync(d, summary())).toMatchObject({ merged: [imported.id] })
    const r = await sync(d, summary({ v: 2, du: 5555 }))
    expect(r.updated).toEqual([imported.id])
    expect(await d.activities.count()).toBe(1)
    expect(await one(d, imported.id)).toMatchObject({ durationSec: 5555, externalKey: 'hc:r1', tennis: { watch: { v: 2 } } })
  })

  it('4: imported records inside the match: merged into the one with most overlap; the other part is absorbed with its heart rate', async () => {
    const d = await fresh()
    // A match continued after a restore: two Garmin activities, so two Health Connect records.
    await applyCandidates([hc('p1', ...P1, { bpm: 120 }), hc('p2', ...P2, { bpm: 140 })], { d, now: NOW })
    expect(await d.activities.count()).toBe(2)
    const byKey = async (k: string) => (await d.activities.where('externalKey').equals(k).first())!
    const p1 = await byKey('hc:p1')
    const p2 = await byKey('hc:p2')
    const r = await sync(d, summary())
    expect(r.merged).toEqual([p2.id])
    expect(await d.activities.get(p1.id)).toBeUndefined()
    const rows = await d.activities.toArray()
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({ id: p2.id, type: 'tennis', source: 'watch', durationSec: 5680, tennis: { score: '6-4 3-6 10-8' } })
    expect(rows[0].importKeys).toEqual(expect.arrayContaining([`watch:${MID}`, 'hc:p1']))
    // Segment 0 is a time-merge of both parts.
    expect(await seg0At(d, p2.id, P1[0] + 60 * S)).toBe(120)
    expect(await seg0At(d, p2.id, P2[0] + 60 * S)).toBe(140)
    // The absorbed row is gone with its series, and never dismissed.
    expect(await getHeartRate(p1.id, d)).toEqual([])
    expect(await dismissed(d)).not.toContain('hc:p1')
  })

  it('4: an imported part the lifter rated stays as it is', async () => {
    const d = await fresh()
    await applyCandidates([hc('p1', ...P1), hc('p2', ...P2)], { d, now: NOW })
    const p1 = (await d.activities.where('externalKey').equals('hc:p1').first())!
    await updateActivity(p1.id, { effort: 6 }, d)
    await sync(d, summary())
    expect(await d.activities.count()).toBe(2)
    expect(await one(d, p1.id)).toMatchObject({ effort: 6, source: 'health-connect' })
    expect((await one(d, p1.id)).tennis?.watch).toBeUndefined()
  })

  it('5: a hand-logged entry or a live phone timer over the match stays; the match is added next to it', async () => {
    const d = await fresh()
    const manual = await addActivity({ type: 'tennis', startedAt: A * S, durationSec: 5800, effort: 8, notes: 'by hand' }, d)
    const r = await sync(d, summary())
    expect(r.created).toEqual([MID])
    expect(await one(d, manual.id)).toMatchObject({ effort: 8, notes: 'by hand', source: 'manual' })
    expect((await one(d, manual.id)).tennis).toBeUndefined()

    const d2 = await fresh()
    const live = await startActivity({ type: 'tennis' }, d2, A * S + 60 * S)
    expect(await sync(d2, summary())).toMatchObject({ created: [MID] })
    expect((await one(d2, live.id)).endedAt).toBeNull()
    expect(await d2.activities.count()).toBe(2)
  })

  it('a malformed summary, or one under another id, stays with native (never acknowledged); a live score is ignored', async () => {
    const d = await fresh()
    const s = store()
    s.entries.push(
      { mid: MID, v: 1, json: '{"t":"tennis","m":', bad: false },
      { mid: MID, v: 1, json: JSON.stringify(summary()), bad: true },
      { mid: 'tw1765400000', v: 1, json: JSON.stringify(summary()), bad: false },
      { mid: MID, v: 3, json: JSON.stringify(summary({ v: 3, st: 'live' })), bad: false },
    )
    const r = await syncTennisWatch({ bridge: s.bridge, d, now: NOW, drain: async () => undefined, reconsider: async () => undefined })
    expect(r.bad).toEqual([MID, MID, 'tw1765400000'])
    expect(s.acks).toEqual([])
    expect(await d.activities.count()).toBe(0)
  })

  it('one sync at a time: an event during a pass queues exactly one more', async () => {
    let release: () => void = () => undefined
    const run = vi.fn(() => new Promise<void>((r) => (release = r)))
    const s = createTennisWatchSyncer(run)
    const first = s.sync()
    void s.sync()
    void s.sync()
    release()
    await vi.waitFor(() => expect(run).toHaveBeenCalledTimes(2))
    release()
    await first
    expect(run).toHaveBeenCalledTimes(2)
  })
})

/* ───────────────────────── FIT parts ───────────────────────── */

describe('the summary as the watch sends it (garmin/tools/tennis-run.test.mjs)', () => {
  it('with its run’s ws and t0: one activity; its Health Connect record and a resend from a later run add none', async () => {
    const d = await fresh()
    const sent = { ...summary(), ws: 1765432000, t0: 123456 }
    const r = await sync(d, sent)
    expect(r.acks).toEqual([[MID, 1]])
    expect(await applyCandidates([hc('r1', A * S, B * S)], { d, now: NOW })).toMatchObject({ merged: [MID], added: [] })
    const again = await sync(d, { ...sent, ws: 1765439999, t0: 999 })
    expect(again.acks).toEqual([[MID, 1]])
    const rows = (await d.activities.toArray()).filter((x) => x.type === 'tennis')
    expect(rows.map((x) => x.id)).toEqual([MID])
    expect(rows[0]).toMatchObject({ durationSec: 5680, source: 'watch', tennis: { score: '6-4 3-6 10-8', points: [78, 65] } })
  })
})

describe('the FIT file of a match (Spotter developer fields)', () => {
  it('part 1 alone → an unfinished score; part 2 → the final score; then the summary → from "summary"', async () => {
    const d = await fresh()
    expect(await applyCandidates([fit(1)], { d, now: NOW })).toMatchObject({ added: [MID] })
    expect(await one(d, MID)).toMatchObject({
      type: 'tennis',
      source: 'watch',
      externalKey: 'fit:part1:' + P1[0],
      tennis: { score: '6-4 3-2', result: 'unfinished', watch: { mid: MID, v: 0, from: 'fit' } },
    })

    expect(await applyCandidates([fit(2)], { d, now: NOW })).toMatchObject({ merged: [MID] })
    const two = await one(d, MID)
    expect(two).toMatchObject({ endedAt: P2[1], durationSec: 2700 + 3000, tennis: { score: '6-4 3-6 10-8', result: 'won', points: [78, 65], watch: { from: 'fit' } } })
    expect(two.tennis?.watch?.parts).toHaveLength(2)
    expect(two.importKeys).toContain('fit:part2:' + P2[0])
    expect(await seg0At(d, MID, P1[0] + 10 * S)).toBe(125)
    expect(await seg0At(d, MID, P2[0] + 10 * S)).toBe(145)

    // The summary has the same revision as nothing (FIT is v 0): it always wins over FIT fields.
    expect(await sync(d, summary())).toMatchObject({ updated: [MID] })
    expect(await one(d, MID)).toMatchObject({ durationSec: 5680, tennis: { score: '6-4 3-6 10-8', watch: { from: 'summary', v: 1 } } })
    expect(await d.activities.count()).toBe(1)
  })

  it('FIT parts only: the parts’ kcal add up and the HR maximum is the higher one', async () => {
    const d = await fresh()
    await applyCandidates([fit(1)], { d, now: NOW })
    await applyCandidates([fit(2)], { d, now: NOW })
    const a = await one(d, MID)
    expect(a.metrics).toMatchObject({ kcalTotal: 380 + 430, hrMax: 170, hrAvg: 130, garmin: { segments: 2 } })
    expect(metricsKcal(a.metrics, 75, a.durationSec)?.raw).toBe(810)
  })

  it('a FIT of a match the summary made: its key and heart rate join, the score stays', async () => {
    const d = await fresh()
    await sync(d, summary())
    expect(await applyCandidates([fit(2)], { d, now: NOW })).toMatchObject({ merged: [MID], added: [] })
    const a = await one(d, MID)
    expect(a).toMatchObject({ durationSec: 5680, endedAt: B * S, tennis: { score: '6-4 3-6 10-8', watch: { from: 'summary' } }, metrics: { kcalTotal: 812 } })
    expect(a.importKeys).toContain('fit:part2:' + P2[0])
  })

  it('a FIT of a deleted match is not brought back', async () => {
    const d = await fresh()
    await sync(d, summary())
    await deleteActivity(MID, d)
    expect(await applyCandidates([fit(1)], { d, now: NOW })).toMatchObject({ added: [], skipped: 1 })
    expect(await d.activities.count()).toBe(0)
  })
})

/* ───────────────────────── imports around a watch match ───────────────────────── */

describe('imports around a watch match (2w, rule 1 redirect, dismissed span)', () => {
  it('2w: a Health Connect tennis record of the match joins it; kcal and duration stay the watch’s, its resting HR fills in once', async () => {
    const d = await fresh()
    await sync(d, summary())
    const before = await one(d, MID)
    expect(await applyCandidates([hc('r1', A * S, B * S, { kcal: 999, rest: 54 })], { d, now: NOW })).toMatchObject({ merged: [MID], added: [] })
    const a = await one(d, MID)
    expect(a.importKeys).toEqual(expect.arrayContaining([`watch:${MID}`, 'hc:r1']))
    expect(a).toMatchObject({ durationSec: 5680, source: 'watch', metrics: { kcalTotal: 812, hrRest: 54, garmin: before.metrics!.garmin } })
    expect(await seg0At(d, MID, A * S + 30 * S)).toBe(120)
    await applyCandidates([hc('r1', A * S, B * S, { kcal: 999, rest: 61, modified: B * S + 1 })], { d, now: NOW })
    expect((await one(d, MID)).metrics?.hrRest).toBe(54)
  })

  it('2w: a generic record of the match ("other workout") joins it too, also from the review queue', async () => {
    const d = await fresh()
    // Before the summary: a generic record waits for review (not an auto type).
    expect(await applyCandidates([hc('g1', A * S + 60 * S, B * S - 60 * S, { type: HC_TYPE.OTHER_WORKOUT })], { d, now: NOW })).toMatchObject({ queued: 1 })
    await sync(d, summary())
    expect((await getInbox(d)).review).toEqual([])
    expect((await one(d, MID)).importKeys).toContain('hc:g1')
    expect(await d.activities.count()).toBe(1)
  })

  it('a record that only touches the match, or another sport during it, is its own entry', async () => {
    const d = await fresh()
    await sync(d, summary())
    // A run during the match (unrelated), and tennis mostly after it.
    await applyCandidates([hc('run1', A * S + 600 * S, A * S + 1200 * S, { type: HC_TYPE.RUNNING }), hc('t2', B * S - 600 * S, B * S + 3000 * S)], { d, now: NOW })
    expect(await d.activities.count()).toBe(3)
    expect((await one(d, MID)).importKeys).toEqual([`watch:${MID}`])
  })

  it('rule 1 redirect: a re-read of a known key with later changes keeps the watch’s duration, source and device summary', async () => {
    const d = await fresh()
    await applyCandidates([hc('r1', A * S, B * S, { modified: B * S })], { d, now: NOW })
    const id = (await d.activities.toArray())[0].id
    await sync(d, summary())
    const merged = await one(d, id)
    expect(merged).toMatchObject({ externalKey: 'hc:r1', source: 'watch', durationSec: 5680 })
    // Garmin Connect changed the record (a later lastModifiedTime, more heart rate).
    const c = hc('r1', A * S, B * S, { modified: B * S + H, bpm: 150, kcal: 650 })
    const decision = dedupe(c, { activities: [merged], sessions: [], dismissed: [], now: NOW })
    expect(decision).toMatchObject({ action: 'backfill-activity' })
    await applyCandidates([c], { d, now: NOW })
    const after = await one(d, id)
    expect(after).toMatchObject({ durationSec: 5680, source: 'watch', metrics: { kcalTotal: 812, garmin: merged.metrics!.garmin, modifiedAt: B * S + H } })
    expect(await seg0At(d, id, A * S + 30 * S)).toBe(150)
    // The same record once more, unchanged: skipped.
    expect(await applyCandidates([c], { d, now: NOW })).toMatchObject({ skipped: 1 })
  })

  it('segment 0 merge: the two part records after the summary keep both parts’ heart rate', async () => {
    const d = await fresh()
    await sync(d, summary())
    await applyCandidates([hc('p1', ...P1, { bpm: 118 })], { d, now: NOW })
    await applyCandidates([hc('p2', ...P2, { bpm: 152 })], { d, now: NOW })
    expect(await seg0At(d, MID, P1[0] + 100 * S)).toBe(118)
    expect(await seg0At(d, MID, P2[0] + 100 * S)).toBe(152)
    expect((await one(d, MID)).importKeys).toEqual(expect.arrayContaining(['hc:p1', 'hc:p2']))
  })

  it('dismissal by span: a deleted match’s record is skipped; after undo it backfills', async () => {
    const d = await fresh()
    await sync(d, summary())
    const snap = await deleteActivity(MID, d)
    expect(await applyCandidates([hc('r1', A * S, B * S)], { d, now: NOW })).toMatchObject({ skipped: 1, added: [] })
    expect(await d.activities.count()).toBe(0)
    expect(await restoreActivity(snap!, d)).toBe(true)
    expect(await dismissed(d)).not.toContain(`watch:${MID}`)
    expect(await applyCandidates([hc('r1', A * S, B * S)], { d, now: NOW })).toMatchObject({ merged: [MID] })
    expect((await one(d, MID)).importKeys).toContain('hc:r1')
  })

  it('a "Spotter Tennis" record before its summary carries the open-on-watch hint; the summary then merges into it', async () => {
    const d = await fresh()
    await applyCandidates([hc('r1', A * S, B * S, { title: 'Spotter Tennis' })], { d, now: NOW })
    const a = (await d.activities.toArray())[0]
    expect(a.tennis).toEqual({ watchPending: true })
    await sync(d, summary())
    const after = await one(d, a.id)
    expect(after.tennis?.watchPending).toBeUndefined()
    expect(after.tennis?.score).toBe('6-4 3-6 10-8')
  })
})

/* ───────────────────────── heart-rate drain ───────────────────────── */

/** The watch's 1 Hz lines for `sid`, `seconds` long from `anchor`, one line a minute. */
function hrRead(sid: string, anchor: number, seconds: number, bpm = 130): WatchMetricsRead {
  const lines: WatchMetricsRead['lines'] = []
  for (let o = 0, k = 1; o < seconds; o += 60, k++) {
    const h = new Array<number>(Math.min(60, seconds - o)).fill(bpm)
    lines.push({ t: 'hr', n: k, g: 1, o, e: (o + h.length) * S, at: anchor + (o + h.length) * S, a: anchor, h, kc: Math.round(((o + h.length) / 60) * 8) })
  }
  return { sid, lines, segments: [{ g: 1, hn: seconds, anchor }], latest: null, rec: null, upTo: lines.length }
}

function metricsBridge(reads: Record<string, WatchMetricsRead>) {
  const acks: Array<[string, number]> = []
  const bridge: WatchMetricsBridge = {
    ...webWatchMetrics,
    available: true,
    get: async (sid) => reads[sid] ?? { sid, lines: [], segments: [], latest: null, rec: null, upTo: 0 },
    ack: async (sid, upTo) => {
      acks.push([sid, upTo])
      return 0
    },
  }
  return { bridge, acks }
}

describe('heart-rate drain of a watch match', () => {
  it('a session id: stored under the session, as before', async () => {
    const d = await fresh()
    await d.sessions.add({ id: 's1', title: 'A', startedAt: A * S, endedAt: B * S, exercises: [] })
    const { bridge, acks } = metricsBridge({ s1: hrRead('s1', A * S, 120) })
    expect(await drainWatchMetrics('s1', { bridge, d, now: NOW })).toBe(2)
    expect((await getHeartRate('s1', d))[0]).toMatchObject({ owner: 'session', segment: 1 })
    expect(acks).toEqual([['s1', 2]])
  })

  it('the match id of an activity: its watch segment; Garmin’s kcal of the match is never lowered', async () => {
    const d = await fresh()
    await sync(d, summary())
    const { bridge, acks } = metricsBridge({ [MID]: hrRead(MID, A * S, 600) })
    expect(await drainWatchMetrics(MID, { bridge, d, now: NOW })).toBe(10)
    const [seg] = await getHeartRate(MID, d)
    expect(seg).toMatchObject({ ownerId: MID, owner: 'activity', segment: 1, source: 'watch', t0: A * S })
    expect(seg.bpm).toHaveLength(600)
    expect((await one(d, MID)).metrics?.kcalTotal).toBe(812)
    expect(acks).toEqual([[MID, 10]])
  })

  it('a match merged into an import: found by its key watch:mid', async () => {
    const d = await fresh()
    await applyCandidates([hc('r1', A * S, B * S)], { d, now: NOW })
    const id = (await d.activities.toArray())[0].id
    await sync(d, summary())
    const { bridge } = metricsBridge({ [MID]: hrRead(MID, A * S, 120) })
    expect(await drainWatchMetrics(MID, { bridge, d, now: NOW })).toBe(2)
    expect((await getHeartRate(id, d)).map((s) => s.segment)).toEqual([0, 1])
  })

  it('a match id with no activity yet: kept, not acknowledged; after 3 days dropped', async () => {
    const d = await fresh()
    const { bridge, acks } = metricsBridge({ [MID]: hrRead(MID, A * S, 120) })
    expect(await drainWatchMetrics(MID, { bridge, d, now: NOW })).toBe(0)
    expect(acks).toEqual([])
    expect(await drainWatchMetrics(MID, { bridge, d, now: A * S + 120 * S + WATCH_MATCH_WAIT_MS + 1 })).toBeNull()
    expect(acks).toEqual([[MID, 2]])
    expect(await d.heartRate.count()).toBe(0)
  })

  it('anything else is dropped as before', async () => {
    const d = await fresh()
    const { bridge, acks } = metricsBridge({ gone: hrRead('gone', A * S, 60) })
    expect(await drainWatchMetrics('gone', { bridge, d, now: NOW })).toBeNull()
    expect(acks).toEqual([['gone', 1]])
  })
})

/* ───────────────────────── backup ───────────────────────── */

describe('backup', () => {
  it('a restore keeps the watch metrics of sessions, activities and matches (keepSids)', () => {
    const keep = watchMetricsKeep(['s1'], [{ id: 'a1' }, { id: 'hc-row', tennis: { watch: { mid: MID } } }, { id: MID, tennis: { watch: { mid: MID } } }])
    expect(keep.sort()).toEqual(['a1', 'hc-row', 's1', MID].sort())
  })

  it('a malformed tennis field is dropped from the file and counted; the rest of the match stays', () => {
    const a = {
      id: MID,
      type: 'tennis',
      startedAt: A * S,
      endedAt: B * S,
      durationSec: 5680,
      source: 'watch',
      createdAt: 1,
      updatedAt: 1,
      tennis: { result: 'won', score: '6-4 3-6 10-8', sets: [[6, 4, 0, 0, 0]], watch: { mid: 5, v: 'x' }, points: [78, 'x'] },
    } as unknown as Activity
    const ok = { ...a, id: 'ok', tennis: { result: 'won', score: '6-4', sets: [[6, 4, 0, 0, 0]], watch: { mid: MID, v: 1, from: 'summary', parts: [[A, B, 1, 1]] } } } as unknown as Activity
    const { data, repairs } = cleanV3Data({ sessions: [], activities: [a, ok], heartRate: [] } as unknown as Backup['data'])
    expect(repairs.droppedTennisFields).toBe(1)
    const fixed = data.activities!.find((x) => x.id === MID)!
    expect(fixed.tennis).toEqual({ result: 'won', score: '6-4 3-6 10-8', sets: [[6, 4, 0, 0, 0]] })
    expect(data.activities!.find((x) => x.id === 'ok')!.tennis?.watch?.mid).toBe(MID)
  })
})

/* ───────────────────────── review: holes found after the build ───────────────────────── */

/** The golden match as part 1 only (a summary sent when part 1 was saved): v 1, [A, P1 end]. */
const part1Summary = () => summary({ b: P1[1] / S, du: 2700, ps: [[A, P1[1] / S, 1, 1]], pz: [], g: [[6, 4, 0, 0, 0], [3, 2, 0, 0, 3]], r: 0, pw: [40, 30], pl: [], pn: 0 })
/** The whole match after part 2, as revision 2. */
const fullSummary = () => summary({ v: 2, ps: [[A, P1[1] / S, 1, 1], [P2[0] / S, B, 2, 1]] })

describe('review: no duplicate when the match grows over a part imported on its own', () => {
  it('a revision covering part 2 absorbs the Health Connect row part 2 made meanwhile', async () => {
    const d = await fresh()
    expect(await sync(d, part1Summary())).toMatchObject({ created: [MID] })
    // Part 2's record arrives before the revision: outside the match as it stood, so its own entry.
    expect(await applyCandidates([hc('p2', ...P2, { bpm: 150, title: 'Spotter Tennis' })], { d, now: NOW })).toMatchObject({ added: [expect.any(String)] })
    expect(await d.activities.count()).toBe(2)
    const r = await sync(d, fullSummary())
    expect(r.updated).toEqual([MID])
    expect(await d.activities.count()).toBe(1)
    const a = await one(d, MID)
    expect(a).toMatchObject({ endedAt: B * S, tennis: { score: '6-4 3-6 10-8', watch: { v: 2 } } })
    expect(a.importKeys).toContain('hc:p2')
    expect(await seg0At(d, MID, P2[0] + 60 * S)).toBe(150)
  })

  it('a later FIT part absorbs the Health Connect row of that part', async () => {
    const d = await fresh()
    await applyCandidates([fit(1)], { d, now: NOW })
    await applyCandidates([hc('p2', ...P2, { bpm: 150 })], { d, now: NOW })
    expect(await d.activities.count()).toBe(2)
    expect(await applyCandidates([fit(2)], { d, now: NOW })).toMatchObject({ merged: [MID] })
    expect(await d.activities.count()).toBe(1)
    expect((await one(d, MID)).importKeys).toEqual(expect.arrayContaining(['hc:p2', 'fit:part2:' + P2[0]]))
  })

  it('a part the lifter rated stays as it is', async () => {
    const d = await fresh()
    await sync(d, part1Summary())
    await applyCandidates([hc('p2', ...P2)], { d, now: NOW })
    const p2 = (await d.activities.where('externalKey').equals('hc:p2').first())!
    await updateActivity(p2.id, { notes: 'second half' }, d)
    await sync(d, fullSummary())
    expect(await one(d, p2.id)).toMatchObject({ notes: 'second half', source: 'health-connect' })
  })
})

describe('review: "Keep" after Garmin removed the record of a merged match', () => {
  it('the row stays the watch’s: a revision updates it (no second entry) and its heart rate still finds it', async () => {
    const d = await fresh()
    await applyCandidates([hc('r1', A * S, B * S)], { d, now: NOW })
    const id = (await d.activities.toArray())[0].id
    await sync(d, summary())
    expect(await markRemoved(['r1'], d, NOW)).toBe(1)
    await keepImported(id, d, NOW)
    const kept = await one(d, id)
    expect(kept.source).toBe('watch')
    expect(kept.externalKey).toBeUndefined()
    expect(kept.importKeys).toEqual([`watch:${MID}`])
    expect(await sync(d, summary({ v: 2, du: 5600 }))).toMatchObject({ updated: [id], created: [] })
    expect(await d.activities.count()).toBe(1)
    const { bridge } = metricsBridge({ [MID]: hrRead(MID, A * S, 120) })
    expect(await drainWatchMetrics(MID, { bridge, d, now: NOW })).toBe(2)
    expect((await getHeartRate(id, d)).map((x) => x.segment)).toContain(1)
  })

  it('a row an older "Keep" left with watch:mid as its key is still found', async () => {
    const d = await fresh()
    await applyCandidates([hc('r1', A * S, B * S)], { d, now: NOW })
    const id = (await d.activities.toArray())[0].id
    await sync(d, summary())
    await updateActivity(id, { externalKey: `watch:${MID}`, importKeys: undefined }, d)
    expect(await sync(d, summary({ v: 2 }))).toMatchObject({ updated: [id], created: [] })
    expect(await d.activities.count()).toBe(1)
  })
})

describe('review: the drain keeps the match’s whole-match numbers', () => {
  it('a part of the live stream never replaces the summary’s HR average and maximum', async () => {
    const d = await fresh()
    await sync(d, summary())
    // Ten minutes of the stream reached the phone, at 100 bpm.
    const { bridge } = metricsBridge({ [MID]: hrRead(MID, A * S, 600, 100) })
    await drainWatchMetrics(MID, { bridge, d, now: NOW })
    expect((await one(d, MID)).metrics).toMatchObject({ kcalTotal: 812, hrAvg: 141, hrMax: 178 })
  })

  it('the calories on screen stay Garmin’s whole-match kcal after part of the stream was drained', async () => {
    const d = await fresh()
    await sync(d, summary())
    // Ten minutes of the stream: its parts carry 80 kcal so far.
    const { bridge } = metricsBridge({ [MID]: hrRead(MID, A * S, 600) })
    await drainWatchMetrics(MID, { bridge, d, now: NOW })
    const a = await one(d, MID)
    expect(metricsKcal(a.metrics, 75, a.durationSec)?.raw).toBe(812)
    // The parts keep their state and seconds.
    expect(a.metrics?.garmin?.parts?.[0]).toMatchObject({ g: 1, st: 'saved' })
  })

  it('a FIT-made match drained keeps the FIT file’s kcal on screen', async () => {
    const d = await fresh()
    await applyCandidates([fit(1)], { d, now: NOW })
    const { bridge } = metricsBridge({ [MID]: hrRead(MID, A * S, 600) })
    await drainWatchMetrics(MID, { bridge, d, now: NOW })
    const a = await one(d, MID)
    expect(metricsKcal(a.metrics, 75, a.durationSec)?.raw).toBe(380)
  })

  it('a match merged into a Health Connect record keeps the record’s modifiedAt (no re-merge on every read)', async () => {
    const d = await fresh()
    await applyCandidates([hc('r1', A * S, B * S, { modified: B * S })], { d, now: NOW })
    const id = (await d.activities.toArray())[0].id
    await sync(d, summary())
    const { bridge } = metricsBridge({ [MID]: hrRead(MID, A * S, 120) })
    await drainWatchMetrics(MID, { bridge, d, now: NOW })
    expect((await one(d, id)).metrics?.modifiedAt).toBe(B * S)
    expect(await applyCandidates([hc('r1', A * S, B * S, { modified: B * S })], { d, now: NOW })).toMatchObject({ skipped: 1, merged: [] })
  })

  it('without the summary’s numbers the stream fills them', async () => {
    const d = await fresh()
    const s = summary()
    delete s.ha
    delete s.hm
    await sync(d, s)
    const { bridge } = metricsBridge({ [MID]: hrRead(MID, A * S, 600, 100) })
    await drainWatchMetrics(MID, { bridge, d, now: NOW })
    expect((await one(d, MID)).metrics).toMatchObject({ hrAvg: 100, hrMax: 100 })
  })
})

describe('review: a deleted "Spotter Tennis" record waiting for its score stays deleted', () => {
  it('the summary, a FIT part and the record of the other part are dropped; undo brings the merge back', async () => {
    const d = await fresh()
    await applyCandidates([hc('r1', A * S, B * S, { title: 'Spotter Tennis' })], { d, now: NOW })
    const pending = (await d.activities.toArray())[0]
    expect(pending.tennis?.watchPending).toBe(true)
    const snap = await deleteActivity(pending.id, d)
    expect(await dismissed(d)).toContain(`wspan:${A}-${B}`)
    const r = await sync(d, summary())
    expect(r).toMatchObject({ dropped: [MID], created: [] })
    expect(r.acks).toEqual([[MID, 1]])
    expect(await applyCandidates([fit(1)], { d, now: NOW })).toMatchObject({ added: [], skipped: 1 })
    expect(await d.activities.count()).toBe(0)
    expect(await restoreActivity(snap!, d)).toBe(true)
    expect(await dismissed(d)).not.toContain(`wspan:${A}-${B}`)
    expect(await sync(d, summary({ v: 2 }))).toMatchObject({ merged: [pending.id] })
  })

  it('deleting an ordinary imported tennis entry dismisses no span', async () => {
    const d = await fresh()
    await applyCandidates([hc('r1', A * S, B * S)], { d, now: NOW })
    await deleteActivity((await d.activities.toArray())[0].id, d)
    expect((await dismissed(d)).some((k) => k.startsWith('wspan:'))).toBe(false)
  })
})

describe('review: rule 3 never overwrites a watch match', () => {
  it('a longer record of the same family over the match backfills it instead of replacing its time and summary', async () => {
    const d = await fresh()
    await applyCandidates([hc('r1', A * S, B * S)], { d, now: NOW })
    const id = (await d.activities.toArray())[0].id
    await sync(d, summary())
    const match = await one(d, id)
    // Less than half of this record lies inside the match (not 2w), but it covers all of it (rule 3).
    const long = hc('long', A * S - 6000 * S, B * S, { kcal: 1500 })
    expect(dedupe(long, { activities: [match], sessions: [], dismissed: [], now: NOW })).toMatchObject({ action: 'backfill-activity' })
    await applyCandidates([long], { d, now: NOW })
    expect(await one(d, id)).toMatchObject({ startedAt: A * S, durationSec: 5680, source: 'watch', metrics: { kcalTotal: 812 } })
  })
})

describe('review: a match continued hours after a restore is matched by its parts', () => {
  // Part 1 for 2 h; the app closed; "continue" 10.5 h on (under the watch's 12 h) for 1.5 h more:
  // 14 h from start to end. A tennis record between the parts is another match.
  const C1 = [A, A + 7200] as const
  const C2 = [A + 45_000, A + 50_400] as const
  const GAP = [A + 20_000, A + 23_600] as const
  const LATER = C2[1] * S + H
  const ms = (p: readonly [number, number]) => [p[0] * S, p[1] * S] as const
  const continued = (over: Record<string, unknown> = {}) => summary({ b: C2[1], du: 12_480, ps: [[...C1, 1, 1], [...C2, 2, 1]], ...over })
  const syncAt = async (d: FormaDB, now: number, ...summaries: Array<Record<string, unknown>>) => {
    const s = store(...summaries)
    return { ...(await syncTennisWatch({ bridge: s.bridge, d, now, drain: async () => undefined, reconsider: () => reconsiderQueue({ d, now }) })), acks: s.acks }
  }
  const byKey = async (d: FormaDB, k: string) => d.activities.where('externalKey').equals(k).first()

  it('the summary is logged with its parts, and the records of each part join it; one between them stays its own entry', async () => {
    const d = await fresh()
    await applyCandidates([hc('c1', ...ms(C1), { bpm: 120 }), hc('gap', ...ms(GAP)), hc('c2', ...ms(C2), { bpm: 140 })], { d, now: LATER })
    expect(await d.activities.count()).toBe(3)
    const c1 = (await byKey(d, 'hc:c1'))!
    const r = await syncAt(d, LATER, continued())
    expect(r).toMatchObject({ merged: [c1.id], bad: [] })
    expect(r.acks).toEqual([[MID, 1]])
    expect(await one(d, c1.id)).toMatchObject({ startedAt: A * S, endedAt: C2[1] * S, durationSec: 12_480, tennis: { watch: { parts: [[...C1, 1, 1], [...C2, 2, 1]] } } })
    expect((await one(d, c1.id)).importKeys).toEqual(expect.arrayContaining([`watch:${MID}`, 'hc:c2']))
    const gap = await byKey(d, 'hc:gap')
    expect(gap?.tennis?.watch).toBeUndefined()
    expect(await d.activities.count()).toBe(2)
  })

  it('a record between the parts is its own entry after the match merged into an import (2w and rule 3); the part 2 record joins', async () => {
    const d = await fresh()
    await applyCandidates([hc('c1', ...ms(C1))], { d, now: LATER })
    const id = (await d.activities.toArray())[0].id
    await syncAt(d, LATER, continued())
    const match = await one(d, id)
    const ctx = { activities: [match], sessions: [], dismissed: [], now: LATER }
    expect(dedupe(hc('gap', ...ms(GAP)), ctx)).toMatchObject({ action: 'new' })
    expect(dedupe(hc('g2', ...ms(GAP), { type: HC_TYPE.OTHER_WORKOUT }), ctx)).toMatchObject({ action: 'new' })
    expect(dedupe(hc('c2', ...ms(C2)), ctx)).toMatchObject({ action: 'backfill-activity' })
    expect(await applyCandidates([hc('gap', ...ms(GAP)), hc('c2', ...ms(C2))], { d, now: LATER })).toMatchObject({ merged: [id] })
    expect(await d.activities.count()).toBe(2)
    expect((await one(d, id)).importKeys).toContain('hc:c2')
  })

  it('a record of a part continued days later still finds the match', async () => {
    const d = await fresh()
    const D2 = [A + 2 * 86_400, A + 2 * 86_400 + 3600] as const
    const now = D2[1] * S + H
    await syncAt(d, now, summary({ b: D2[1], ps: [[A, B, 1, 1], [...D2, 2, 1]] }))
    expect(await applyCandidates([hc('d2', ...ms(D2))], { d, now })).toMatchObject({ merged: [MID], added: [] })
    expect((await one(d, MID)).importKeys).toContain('hc:d2')
  })

  it('a deleted match dismisses each part’s span, not the hours between them', async () => {
    const d = await fresh()
    await syncAt(d, LATER, continued())
    await deleteActivity(MID, d)
    const keys = await dismissed(d)
    expect(keys).toEqual(expect.arrayContaining([`watch:${MID}`, `wspan:${C1[0]}-${C1[1]}`, `wspan:${C2[0]}-${C2[1]}`]))
    expect(keys).not.toContain(`wspan:${A}-${C2[1]}`)
    expect(await applyCandidates([hc('c2', ...ms(C2))], { d, now: LATER })).toMatchObject({ skipped: 1, added: [] })
    expect((await applyCandidates([hc('gap', ...ms(GAP))], { d, now: LATER })).added).toHaveLength(1)
  })

  it('the deleted "Spotter Tennis" record of part 1 drops the continued summary (most of its time played)', async () => {
    const d = await fresh()
    await applyCandidates([hc('c1', ...ms(C1), { title: 'Spotter Tennis' })], { d, now: LATER })
    await deleteActivity((await d.activities.toArray())[0].id, d)
    const r = await syncAt(d, LATER, continued())
    expect(r).toMatchObject({ dropped: [MID], created: [], merged: [] })
    expect(await d.activities.count()).toBe(0)
  })
})

describe('review: the summary pass is robust', () => {
  it('a listed revision that is not the summary’s is never acknowledged', async () => {
    const d = await fresh()
    const s = store()
    s.entries.push({ mid: MID, v: 2, json: JSON.stringify(summary()), bad: false })
    const r = await syncTennisWatch({ bridge: s.bridge, d, now: NOW, drain: async () => undefined, reconsider: async () => undefined })
    expect(r.bad).toEqual([MID])
    expect(s.acks).toEqual([])
    expect(await d.activities.count()).toBe(0)
  })

  it('a summary that cannot be written is left for the next pass; the others still go in', async () => {
    const d = await fresh()
    const other = summary({ m: 'tw1765500000', a: 1765500000, b: 1765505800, ps: [[1765500000, 1765505800, 1, 1]], pz: [] })
    const s = store(summary(), other)
    const add = d.activities.add.bind(d.activities)
    const spy = vi.spyOn(d.activities, 'add').mockImplementation(((row: Activity) => (row.id === MID ? Promise.reject(new Error('disk full')) : add(row))) as never)
    const r = await syncTennisWatch({ bridge: s.bridge, d, now: NOW, drain: async () => undefined, reconsider: async () => undefined })
    spy.mockRestore()
    expect(r.created).toEqual(['tw1765500000'])
    expect(s.acks).toEqual([['tw1765500000', 1]])
  })

  it('parseSummary: moving time is at most the span; a part with segment 0 is refused', () => {
    expect(parseSummary(summary({ du: 9000 }))?.du).toBe(B - A)
    expect(parseSummary(summary({ ps: [[A, B, 0, 1]] }))).toBeNull()
  })
})

describe('review: backup', () => {
  it('a tennis result the screens do not know is dropped and counted (its name lookup would throw)', () => {
    const a = { id: 'x', type: 'tennis', startedAt: 1, endedAt: 2, durationSec: 1, source: 'manual', createdAt: 1, updatedAt: 1, tennis: { result: 'draw', score: '6-6' } } as unknown as Activity
    const { data, repairs } = cleanV3Data({ sessions: [], activities: [a], heartRate: [] } as unknown as Backup['data'])
    expect(repairs.droppedTennisFields).toBe(1)
    expect(data.activities![0].tennis).toEqual({ score: '6-6' })
  })
})

describe('review: upgrade from 3.0.1 (the same Dexie v3 schema)', () => {
  it('a 3.0.1 database opens with its tennis entries, heart rate and dismissals intact, and takes a watch match', async () => {
    const name = `tennis-upgrade-${n++}`
    // The schema exactly as 3.0.1 shipped it (db.ts versions 1–3); rows in 3.0.1's shapes.
    const old = new Dexie(name)
    old.version(1).stores({
      programs: 'id, updatedAt',
      sessions: 'id, startedAt, endedAt, workoutId, programId',
      sets: 'id, sessionId, sessionExerciseId, exerciseId, completedAt, [exerciseId+completedAt]',
      bodyweights: 'id, &day',
      customExercises: 'id',
      settings: 'id',
      exercisePrefs: 'exerciseId',
    })
    old.version(2).stores({ exerciseMemos: 'exerciseId', meta: 'key' })
    old.version(3).stores({ activities: 'id, startedAt, type, sessionId, &externalKey', heartRate: '[ownerId+segment], ownerId', routines: 'id' })
    await old.open()
    const typed = { id: 'typed', type: 'tennis', variant: 'doubles', mode: 'match', startedAt: A * S - 3 * 24 * H, endedAt: A * S - 3 * 24 * H + H, durationSec: 3600, source: 'manual', effort: 6, tennis: { result: 'lost', score: '4-6 6-7(5)' }, createdAt: 1, updatedAt: 1 }
    const imported = { id: 'hc-row', type: 'tennis', startedAt: A * S, endedAt: B * S, durationSec: 5800, source: 'health-connect', externalKey: 'hc:r1', metrics: { source: 'health-connect', kcalTotal: 700 }, createdAt: 1, updatedAt: 1 }
    await old.table('activities').bulkPut([typed, imported])
    await old.table('heartRate').put({ ownerId: 'hc-row', owner: 'activity', segment: 0, source: 'health-connect', t0: A * S, stepSec: 1, bpm: [120, 121, 122], updatedAt: 1 })
    await old.table('meta').put({ key: IMPORT_HC_KEY, value: { changesToken: 'tok', lastRunAt: 5, dismissed: ['hc:gone'] }, updatedAt: 1 })
    old.close()

    const d = new FormaDB(name)
    await d.open()
    expect(d.verno).toBe(4)
    expect(await d.activities.get('typed')).toEqual(typed)
    expect(await getHeartRateSegment('hc-row', 0, d)).toMatchObject({ bpm: [120, 121, 122] })
    expect(await dismissed(d)).toEqual(['hc:gone'])
    // The typed entry passes the backup check unchanged.
    expect(cleanV3Data({ sessions: [], activities: [typed as unknown as Activity], heartRate: [] } as unknown as Backup['data']).repairs.droppedTennisFields).toBe(0)
    // The watch's summary merges into the 3.0.1 import, keeps its heart rate, and leaves the typed entry alone.
    expect(await sync(d, summary())).toMatchObject({ merged: ['hc-row'] })
    expect(await one(d, 'hc-row')).toMatchObject({ externalKey: 'hc:r1', source: 'watch', tennis: { score: '6-4 3-6 10-8' } })
    expect(await getHeartRateSegment('hc-row', 0, d)).toMatchObject({ bpm: [120, 121, 122] })
    expect(await d.activities.get('typed')).toEqual(typed)
    d.close()
  })
})
