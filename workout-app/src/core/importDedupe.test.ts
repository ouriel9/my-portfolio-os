import { describe, expect, it } from 'vitest'
import { activityFromCandidate, dedupe, hasKey, isImported, mergeImported, mergeIntoManual, type DedupeContext } from './importDedupe'
import { IMPORT_LABELS, type ImportCandidate } from './importMap'
import type { Activity, Session } from './types'

const H = 3600_000
const T = Date.UTC(2026, 10, 10, 6, 0)

const cand = (o: Partial<ImportCandidate> = {}): ImportCandidate => ({
  key: 'hc:r1',
  source: 'health-connect',
  kind: 'activity',
  type: 'run',
  startedAt: T,
  endedAt: T + H,
  durationSec: 3600,
  metrics: { source: 'health-connect', kcalTotal: 600 },
  origin: 'hc 56',
  ...o,
})

const act = (o: Partial<Activity> = {}): Activity => ({
  id: 'a1',
  type: 'run',
  startedAt: T,
  endedAt: T + H,
  durationSec: 3600,
  source: 'manual',
  createdAt: T,
  updatedAt: T,
  ...o,
})

const ses = (o: Partial<Session> = {}): Session => ({ id: 's1', title: 'A', startedAt: T, endedAt: T + H, exercises: [], ...o })

const ctx = (o: Partial<DedupeContext> = {}): DedupeContext => ({ activities: [], sessions: [], dismissed: [], now: T + 5 * H, ...o })

describe('dedupe rules, in order (§7.5)', () => {
  it('1. a known key (externalKey or importKeys) or a dismissed key is skipped', () => {
    const stored = { source: 'health-connect' as const, kcalTotal: 600 }
    expect(dedupe(cand(), ctx({ activities: [act({ externalKey: 'hc:r1', source: 'health-connect', metrics: stored })] }))).toEqual({ action: 'skip', reason: 'known' })
    expect(dedupe(cand(), ctx({ activities: [act({ externalKey: 'fit:x:1', importKeys: ['hc:r1'], source: 'fit' })] }))).toEqual({ action: 'skip', reason: 'known' })
    expect(dedupe(cand(), ctx({ dismissed: ['hc:r1'] }))).toEqual({ action: 'skip', reason: 'dismissed' })
    expect(dedupe(cand(), ctx({ dismissed: new Set(['hc:r1']) }))).toEqual({ action: 'skip', reason: 'dismissed' })
  })

  it('1. (W3-A15) a known Health Connect id that is newer or richer merges; FIT keys and rows read from FIT never do', () => {
    const stored = { source: 'health-connect' as const, kcalTotal: 600, modifiedAt: T + H }
    const row = act({ externalKey: 'hc:r1', source: 'health-connect', metrics: stored })
    const withHr = (n: number) => ({ t0: T, bpm: Array.from({ length: n }, () => 130) })
    // Newer.
    const later = cand({ metrics: { ...stored, modifiedAt: T + 2 * H } })
    expect(dedupe(later, ctx({ activities: [row] }))).toEqual({ action: 'merge', target: row })
    // The same record: skipped, with or without the stored heart-rate count.
    expect(dedupe(cand({ metrics: stored, hr: withHr(3) }), ctx({ activities: [row], hrSamples: new Map([['a1', 3]]) }))).toEqual({ action: 'skip', reason: 'known' })
    // More readings than stored.
    expect(dedupe(cand({ metrics: stored, hr: withHr(5) }), ctx({ activities: [row], hrSamples: new Map([['a1', 3]]) }))).toEqual({ action: 'merge', target: row })
    // Kcal the row lacks.
    expect(dedupe(cand({ metrics: stored }), ctx({ activities: [act({ externalKey: 'hc:r1', source: 'health-connect', metrics: { source: 'health-connect', modifiedAt: T + H } })] })).action).toBe('merge')
    // A FIT key is a content hash; a row read from its FIT file keeps FIT's numbers.
    const fit = act({ externalKey: 'fit:x:1', source: 'fit', metrics: { source: 'fit' } })
    expect(dedupe(cand({ key: 'fit:x:1', source: 'fit', metrics: { source: 'fit', kcalTotal: 1 } }), ctx({ activities: [fit] }))).toEqual({ action: 'skip', reason: 'known' })
    expect(dedupe(later, ctx({ activities: [act({ externalKey: 'fit:x:1', importKeys: ['hc:r1'], source: 'fit', metrics: { source: 'fit' } })] }))).toEqual({ action: 'skip', reason: 'known' })
  })

  it("2. Spotter's own recording coming back (≥ 50 % of a recorded session) only backfills it", () => {
    const s = ses({ metrics: { source: 'watch', garmin: { recorded: true, saved: true, segments: 1 } } })
    const own = cand({ kind: 'strength', type: 'other', startedAt: T + 0.2 * H, endedAt: T + 1.1 * H })
    expect(dedupe(own, ctx({ sessions: [s] }))).toEqual({ action: 'backfill', session: s, own: true })
    // Less than half of the session: not its recording.
    expect(dedupe(cand({ startedAt: T + 0.7 * H, endedAt: T + 2 * H }), ctx({ sessions: [s] })).action).toBe('new')
  })

  it("2. a FIT file with Spotter's developer data: backfill its session, or skip when the session is gone", () => {
    const s = ses()
    const own = cand({ key: 'fit:h:1', source: 'fit', own: true, kind: 'strength', type: 'other' })
    expect(dedupe(own, ctx({ sessions: [s] }))).toEqual({ action: 'backfill', session: s, own: true })
    expect(dedupe(own, ctx())).toEqual({ action: 'skip', reason: 'own-orphan' })
  })

  it("decision 16 (ד): Garmin Strength over a lifting session backfills it and never makes an activity", () => {
    const lifting = ses()
    const strength = cand({ kind: 'strength', type: 'other', label: IMPORT_LABELS.strength, startedAt: T - 5 * 60_000, endedAt: T + H + 5 * 60_000 })
    expect(dedupe(strength, ctx({ sessions: [lifting] }))).toEqual({ action: 'backfill', session: lifting, own: false })
    // A stretch session is not a lifting session: Strength over it is offered as "other".
    expect(dedupe(strength, ctx({ sessions: [ses({ kind: 'stretch' })] })).action).toBe('new')
    // Garmin stretching over a Spotter stretch session backfills it.
    const stretch = cand({ kind: 'stretch', type: 'other', label: IMPORT_LABELS.stretching })
    expect(dedupe(stretch, ctx({ sessions: [ses({ kind: 'stretch' })] })).action).toBe('backfill')
    // A run during a lifting session is not backfill.
    expect(dedupe(cand(), ctx({ sessions: [lifting] })).action).toBe('new')
  })

  it('3. imported vs imported: ≥ 80 % overlap of the shorter one, same family, merges', () => {
    const hc = act({ id: 'hc', externalKey: 'hc:old', source: 'health-connect' })
    const fit = cand({ key: 'fit:h:1', source: 'fit', startedAt: T + 60_000, endedAt: T + H + 60_000 })
    expect(dedupe(fit, ctx({ activities: [hc] }))).toEqual({ action: 'merge', target: hc })
    // Another family (tennis vs run) is a different activity.
    expect(dedupe(cand({ key: 'hc:t', type: 'tennis' }), ctx({ activities: [hc] })).action).toBe('new')
    // A generic workout (type unknown) matches any family.
    expect(dedupe(cand({ key: 'hc:g', type: null }), ctx({ activities: [hc] })).action).toBe('merge')
    // Under 80 %: not the same one.
    expect(dedupe(cand({ key: 'hc:n', startedAt: T + 0.3 * H, endedAt: T + 1.3 * H }), ctx({ activities: [hc] })).action).toBe('new')
  })

  it('the live phone-timer activity of the family waits until it ends', () => {
    const live = act({ id: 'live', endedAt: null, source: 'phone', startedAt: T + 10 * 60_000 })
    expect(dedupe(cand(), ctx({ activities: [live] }))).toEqual({ action: 'wait', live })
    expect(dedupe(cand({ type: 'tennis' }), ctx({ activities: [live] })).action).toBe('new')
  })

  it('4. a soft match with a hand-logged entry: close start and duration, or ≥ 80 % overlap', () => {
    const manual = act({ startedAt: T + 8 * 60_000, endedAt: T + 8 * 60_000 + 55 * 60_000, durationSec: 55 * 60 })
    expect(dedupe(cand(), ctx({ activities: [manual] }))).toEqual({ action: 'soft', target: manual })
    // Start 12 min apart and the overlap under 80 %: no match.
    const far = act({ startedAt: T + 25 * 60_000, endedAt: T + 25 * 60_000 + 30 * 60_000, durationSec: 30 * 60 })
    expect(dedupe(cand(), ctx({ activities: [far] })).action).toBe('soft') // 100 % of the shorter one overlaps
    const apart = act({ startedAt: T + 50 * 60_000, endedAt: T + 50 * 60_000 + 60 * 60_000, durationSec: 3600 })
    expect(dedupe(cand(), ctx({ activities: [apart] })).action).toBe('new')
    // An imported entry is never a soft target.
    const imported = act({ externalKey: 'hc:zzz', source: 'health-connect', startedAt: T + 50 * 60_000, endedAt: T + 110 * 60_000 })
    expect(dedupe(cand(), ctx({ activities: [imported] })).action).toBe('new')
  })

  it('rule order: own recording beats imported-vs-imported and soft', () => {
    const s = ses({ metrics: { source: 'watch', garmin: { recorded: true, saved: true, segments: 1 } } })
    const hc = act({ id: 'hc', externalKey: 'hc:old', source: 'health-connect' })
    expect(dedupe(cand(), ctx({ sessions: [s], activities: [hc] })).action).toBe('backfill')
  })
})

describe('merges', () => {
  it('rule 3: FIT replaces Health Connect fields; the lifter fields stay; keys collect', () => {
    const hc = act({ id: 'hc', externalKey: 'hc:old', source: 'health-connect', effort: 7, notes: 'windy', distanceM: 5000, metrics: { source: 'health-connect', kcalTotal: 500 } })
    const fit = cand({ key: 'fit:h:1', source: 'fit', distanceM: 5100, metrics: { source: 'fit', kcalTotal: 520 }, startedAt: T + 1000, hr: { t0: T, bpm: [100] } })
    const { patch, takeHeartRate } = mergeImported(hc, fit)
    expect(patch).toMatchObject({ importKeys: ['fit:h:1'], distanceM: 5100, source: 'fit', startedAt: T + 1000, metrics: { source: 'fit', kcalTotal: 520 } })
    expect(patch).not.toHaveProperty('effort')
    expect(patch).not.toHaveProperty('notes')
    expect(patch).not.toHaveProperty('externalKey')
    expect(takeHeartRate).toBe(true)
  })

  it('rule 3: a Health Connect copy of an activity read from its FIT file adds only its key', () => {
    const fitRow = act({ externalKey: 'fit:h:1', source: 'fit', distanceM: 5100 })
    const { patch, takeHeartRate } = mergeImported(fitRow, cand({ key: 'hc:new', distanceM: 4900, hr: { t0: T, bpm: [1] } }))
    expect(patch).toEqual({ importKeys: ['hc:new'] })
    expect(takeHeartRate).toBe(false)
    expect(hasKey({ ...fitRow, ...patch }, 'hc:new')).toBe(true)
    expect(isImported(fitRow)).toBe(true)
    expect(isImported(act())).toBe(false)
  })

  it('rule 4 accepted: device time and numbers; effort, notes and a typed treadmill distance kept', () => {
    const manual = act({ type: 'treadmill', effort: 6, notes: 'hot', distanceM: 4000, kcal: 300, hrAvg: 150, tennis: undefined })
    const p = mergeIntoManual(manual, cand({ type: 'treadmill', distanceM: 4300, startedAt: T + 60_000 }))
    expect(p).toMatchObject({ startedAt: T + 60_000, externalKey: 'hc:r1', kcal: null, hrAvg: null, hrMax: null, source: 'health-connect' })
    expect(p).not.toHaveProperty('distanceM')
    expect(p).not.toHaveProperty('effort')
    expect(mergeIntoManual(act(), cand({ distanceM: 10_000 })).distanceM).toBe(10_000)
  })

  it('a new activity from a candidate: label in the lifter language for "other", no effort', () => {
    const c = cand({ type: 'other', kind: 'stretch', label: IMPORT_LABELS.yoga, jumps: 300 })
    const a = activityFromCandidate(c, 'other', 'he')
    expect(a).toMatchObject({ type: 'other', label: 'יוגה', externalKey: 'hc:r1', source: 'health-connect', durationSec: 3600 })
    expect(a).not.toHaveProperty('effort')
    expect(a).not.toHaveProperty('jumps')
    expect(activityFromCandidate(cand({ jumps: 300 }), 'jump-rope', 'en').jumps).toEqual({ count: 300 })
    expect(activityFromCandidate(cand({ variant: 'run' }), 'treadmill', 'en').variant).toBe('run')
    expect(activityFromCandidate(cand(), 'tennis', 'en', { variant: 'doubles' }).variant).toBe('doubles')
  })
})
