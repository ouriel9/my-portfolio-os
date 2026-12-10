/**
 * Tennis kept on Spotter's watch app: where a match goes in the log (tennis-on-the-watch design §5.6,
 * upsert steps 2–6). One path for the watch's summary and for a FIT file with the match fields:
 *  2. the activity with the match id: a newer revision replaces the watch's fields;
 *  3. the activity that holds the key `watch:<mid>` (a match merged into an import): the same;
 *  4. imported tennis or generic activities with ≥ 50 % of their own span inside the match: the
 *     watch's fields go into the one with the most overlap (its id stays, `watch:<mid>` joins its
 *     keys); each other one holding none of the lifter's fields is absorbed (its keys join, its heart
 *     rate merges into segment 0, the row goes). One the lifter rated, noted or named stays as it is;
 *  5. a hand-logged or live phone-timer tennis entry over the match does not stop it: the match is
 *     added next to it (the lifter's entry is never changed here);
 *  6. otherwise a new activity with id = mid.
 * The watch owns the score, result, sets, points, format, the match's parts, times, duration and the
 * device summary; the lifter owns notes, effort, intensity, variant, mode and label.
 * Step 1 (a deleted match) is the caller's. Runs inside the import turn (`inImportTurn`).
 */
import { addActivity, updateActivity } from '@/core/activities'
import type { FormaDB } from '@/core/db'
import { getHeartRateSegment, IMPORTED_SEGMENT, mergeImportedHeartRate } from '@/core/heartRateStore'
import { IMPORT_LABELS, overlapMs, type ImportCandidate } from '@/core/importMap'
import { formatScore, mergeFitSets, watchKey, type TennisSummary } from '@/core/tennisScore'
import type { Activity, ActivityTennis, GarminPart, ID, SessionMetrics } from '@/core/types'

/** What a match brings, from a summary or a FIT file. */
export interface WatchMatch {
  mid: string
  v: number
  from: 'summary' | 'fit'
  startedAt: number
  endedAt: number
  durationSec: number
  /** The watch's tennis fields (with `watch`). */
  tennis: ActivityTennis
  variant?: 'singles' | 'doubles'
  /** The device summary, given what the row holds. */
  metrics: (current: SessionMetrics | undefined) => SessionMetrics
  /** A FIT file's key: the new row's `externalKey` (rule 1 then knows the file). */
  externalKey?: string
}

export type PlaceOutcome =
  | { action: 'created'; id: ID; absorbed: ID[] }
  | { action: 'updated'; id: ID; absorbed: ID[] }
  | { action: 'merged'; id: ID; absorbed: ID[] }
  /** The row already holds this revision (or a newer one): nothing changed. */
  | { action: 'same'; id: ID; absorbed: ID[] }

/* ───────────────────────── From a summary, from a FIT file ───────────────────────── */

/** Recording parts as the device summary's `parts`, keeping what the heart-rate drain already knows. */
function partsOf(watchParts: ReadonlyArray<[number, number, number, 0 | 1]>, current: SessionMetrics | undefined): GarminPart[] {
  const known = new Map((current?.garmin?.parts ?? []).map((p) => [p.g, p]))
  return watchParts.map(([a, b, g, fs]) => ({ ...known.get(g), g, st: fs ? 'saved' : 'failed', sec: known.get(g)?.sec ?? Math.max(0, b - a) }))
}

/**
 * The device summary of a match: Garmin's kcal (resting included; made active on read, X4) and heart
 * rate from the watch, the recording's parts. What the row had from an import stays where the watch
 * has nothing (kcal only when the watch sent none).
 */
export function matchMetrics(s: Pick<TennisSummary, 'kc' | 'ha' | 'hm' | 'parts' | 'a' | 'b'>, current: SessionMetrics | undefined): SessionMetrics {
  const m: SessionMetrics = { ...(current ?? {}), source: 'watch' }
  if (s.kc != null) {
    m.kcalTotal = s.kc
    delete m.kcalActive
  }
  if (s.ha != null) m.hrAvg = s.ha
  if (s.hm != null) m.hrMax = s.hm
  const parts = partsOf(s.parts.length ? s.parts : [[s.a, s.b, 1, 1]], current)
  m.garmin = { recorded: true, saved: parts.every((p) => p.st === 'saved'), segments: parts.length, sport: 8, subSport: 0, parts }
  return m
}

export function matchFromSummary(s: TennisSummary, tennis: ActivityTennis): WatchMatch {
  return {
    mid: s.mid,
    v: s.v,
    from: 'summary',
    startedAt: s.a * 1000,
    endedAt: s.b * 1000,
    durationSec: s.du,
    tennis,
    variant: s.format.doubles ? 'doubles' : 'singles',
    metrics: (current) => matchMetrics(s, current),
  }
}

/** A FIT file of a match that no row holds: the match as that one part shows it (§5.6). */
export function matchFromFit(c: ImportCandidate & { tennis: NonNullable<ImportCandidate['tennis']> }): WatchMatch {
  const t = c.tennis
  const sets = mergeFitSets(undefined, t)
  const a = Math.round(c.startedAt / 1000)
  const b = Math.round(c.endedAt / 1000)
  const tennis: ActivityTennis = {
    result: t.result,
    score: sets ? formatScore(sets) || null : null,
    ...(sets ? { sets } : {}),
    ...(t.format ? { format: t.format } : {}),
    ...(t.points ? { points: t.points } : {}),
    watch: { mid: t.mid, v: 0, from: 'fit', parts: [[a, b, 1, 1]] },
  }
  return {
    mid: t.mid,
    v: 0,
    from: 'fit',
    startedAt: c.startedAt,
    endedAt: c.endedAt,
    durationSec: c.durationSec,
    tennis,
    ...(t.format ? { variant: t.format.doubles ? ('doubles' as const) : ('singles' as const) } : {}),
    metrics: (current) => {
      const m: SessionMetrics = { ...c.metrics, ...(current?.modifiedAt != null ? { modifiedAt: current.modifiedAt } : {}) }
      m.garmin = { recorded: true, saved: true, segments: 1, sport: 8, subSport: 0, parts: [{ g: 1, st: 'saved', sec: c.durationSec }] }
      return m
    },
    externalKey: c.key,
  }
}

/**
 * A later FIT part of a match whose score came from FIT (`watch.from == 'fit'`): its sets continue
 * the stored ones, its result and points are the match's so far, and the match now ends with it.
 * Null when the file adds nothing (an earlier part, or the score came from the summary).
 */
export function laterFitPart(a: Activity, c: ImportCandidate): Partial<Activity> | null {
  const w = a.tennis?.watch
  if (!c.tennis || !w || w.from !== 'fit' || c.tennis.mid !== w.mid) return null
  if (a.endedAt != null && c.endedAt <= a.endedAt) return null
  const t = c.tennis
  const sets = mergeFitSets(a.tennis?.sets, t)
  const parts = [...w.parts, [Math.round(c.startedAt / 1000), Math.round(c.endedAt / 1000), w.parts.length + 1, 1] as [number, number, number, 0 | 1]]
  const tennis: ActivityTennis = {
    ...a.tennis,
    result: t.result,
    ...(sets ? { sets, score: formatScore(sets) || null } : {}),
    ...(t.points ? { points: t.points } : {}),
    ...(t.format ? { format: t.format } : {}),
    watch: { ...w, parts },
  }
  return { tennis, endedAt: c.endedAt, durationSec: a.durationSec + c.durationSec }
}

/* ───────────────────────── Placing ───────────────────────── */

const isGeneric = (a: Activity) => a.type === 'other' && (!a.label || a.label === IMPORT_LABELS.workout.he || a.label === IMPORT_LABELS.workout.en)

/** True when the row holds a field the lifter gave it (an absorbed duplicate must hold none; a generic import's label is not one). */
const hasOwnerFields = (a: Activity) => a.effort != null || !!a.notes?.trim() || (!!a.label?.trim() && !isGeneric(a))
const isImportKey = (k: string | undefined) => !!k && (k.startsWith('hc:') || k.startsWith('fit:'))

/** The share of the activity's own span inside [a0, a1). */
function ownShare(a: Activity, a0: number, a1: number): number {
  const end = a.endedAt ?? a.startedAt
  const span = end - a.startedAt
  return span > 0 ? overlapMs(a.startedAt, end, a0, a1) / span : 0
}

const withKey = (a: Pick<Activity, 'externalKey' | 'importKeys'>, ...keys: Array<string | undefined>): string[] => {
  const set = new Set(a.importKeys ?? [])
  for (const k of keys) if (k && k !== a.externalKey) set.add(k)
  return [...set]
}

/** The watch's fields as a patch over a row (the lifter's fields are not in it). */
function watchPatch(m: WatchMatch, current: Activity | undefined): Partial<Activity> {
  const tennis: ActivityTennis = { ...current?.tennis, ...m.tennis }
  delete tennis.watchPending
  return {
    startedAt: m.startedAt,
    endedAt: m.endedAt,
    durationSec: m.durationSec,
    tennis,
    metrics: m.metrics(current?.metrics),
    source: 'watch',
  }
}

/** Is `m` news for a row that holds a match already? */
function newer(m: WatchMatch, a: Activity): boolean {
  const w = a.tennis?.watch
  if (!w || w.mid !== m.mid) return true
  if (m.v > w.v) return true
  return m.v === w.v && m.from === 'summary' && w.from === 'fit'
}

/** Moves a duplicate's keys and imported heart rate into the match's row and deletes it (never dismissed). */
async function absorb(target: Activity, dup: Activity, d: FormaDB, now: number): Promise<string[]> {
  const seg = await getHeartRateSegment(dup.id, IMPORTED_SEGMENT, d)
  if (seg) await mergeImportedHeartRate(target.id, 'activity', { t0: seg.t0, bpm: seg.bpm, source: seg.source }, d, now)
  await d.transaction('rw', d.activities, d.heartRate, async () => {
    await d.activities.delete(dup.id)
    await d.heartRate.where('ownerId').equals(dup.id).delete()
  })
  return [dup.externalKey, ...(dup.importKeys ?? [])].filter((k): k is string => !!k)
}

/** Steps 2–6 for one match. */
export async function placeWatchMatch(m: WatchMatch, d: FormaDB, now: number): Promise<PlaceOutcome> {
  const key = watchKey(m.mid)

  // 2–3. The row that holds the match.
  const held = (await d.activities.get(m.mid)) ?? (await d.activities.filter((a) => !!a.importKeys?.includes(key)).first())
  if (held) {
    if (!newer(m, held)) return { action: 'same', id: held.id, absorbed: [] }
    await updateActivity(held.id, { ...watchPatch(m, held), importKeys: withKey(held, key, m.externalKey) }, d, now)
    return { action: 'updated', id: held.id, absorbed: [] }
  }

  // 4. Imported tennis or generic rows mostly inside the match.
  const DAY = 24 * 3600_000
  const around = await d.activities.where('startedAt').between(m.startedAt - DAY, m.endedAt, true, true).toArray()
  const inside = around
    .filter((a) => a.endedAt != null && !a.tennis?.watch && (a.type === 'tennis' || isGeneric(a)) && isImportKey(a.externalKey))
    .map((a) => ({ a, f: ownShare(a, m.startedAt, m.endedAt), ms: overlapMs(a.startedAt, a.endedAt!, m.startedAt, m.endedAt) }))
    .filter((x) => x.f >= 0.5)
    .sort((x, y) => y.ms - x.ms)
  if (inside.length) {
    const target = inside[0].a
    const absorbed: ID[] = []
    const keys: string[] = []
    for (const { a } of inside.slice(1)) {
      if (hasOwnerFields(a)) continue
      keys.push(...(await absorb(target, a, d, now)))
      absorbed.push(a.id)
    }
    const patch = watchPatch(m, target)
    await updateActivity(target.id, { ...patch, type: 'tennis', ...(target.type !== 'tennis' ? { label: undefined } : {}), ...(target.variant || !m.variant ? {} : { variant: m.variant }), importKeys: withKey(target, key, m.externalKey, ...keys) }, d, now)
    return { action: 'merged', id: target.id, absorbed }
  }

  // 5–6. A new activity (next to any hand-logged or live entry).
  try {
    await addActivity(
      {
        id: m.mid,
        type: 'tennis',
        ...(m.variant ? { variant: m.variant } : {}),
        mode: 'match',
        startedAt: m.startedAt,
        endedAt: m.endedAt,
        durationSec: m.durationSec,
        tennis: m.tennis,
        metrics: m.metrics(undefined),
        importKeys: [key],
        ...(m.externalKey ? { externalKey: m.externalKey } : {}),
        source: 'watch',
      },
      d,
      now,
    )
    return { action: 'created', id: m.mid, absorbed: [] }
  } catch (e) {
    if ((e as { name?: string })?.name !== 'ConstraintError') throw e
    // Another write added it meanwhile: it is the row of step 2 now.
    const again = await d.activities.get(m.mid)
    if (!again) throw e
    if (newer(m, again)) await updateActivity(again.id, { ...watchPatch(m, again), importKeys: withKey(again, key, m.externalKey) }, d, now)
    return { action: 'updated', id: again.id, absorbed: [] }
  }
}
