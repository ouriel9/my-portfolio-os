/**
 * Tennis kept on Spotter's watch app: where a match goes in the log (tennis-on-the-watch design §5.6,
 * upsert steps 2–6). One path for the watch's summary and for a FIT file with the match fields:
 *  2. the activity with the match id: a newer revision replaces the watch's fields;
 *  3. the activity that holds the key `watch:<mid>` (a match merged into an import): the same;
 *     after 2 or 3 the imported records the match now covers (a part continued after a restore,
 *     added on its own before the revision) are absorbed as in 4;
 *  4. imported tennis or generic activities with ≥ 50 % of their own span inside the match's parts: the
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
import { hasKey } from '@/core/importDedupe'
import { IMPORT_LABELS, type ImportCandidate } from '@/core/importMap'
import { formatScore, matchSpans, mergeFitSets, overlapSpans, watchKey, type Span, type TennisSummary } from '@/core/tennisScore'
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
  const durationSec = a.durationSec + c.durationSec
  return { tennis, endedAt: c.endedAt, durationSec, ...(a.metrics ? { metrics: withLaterPart(a.metrics, a.durationSec, c, parts.length) } : {}) }
}

/**
 * The device summary of a FIT-made match with one more part: Garmin's kcal restart with each
 * recording, so the parts' kcal add up; the maximum is the higher one and the average is weighted by
 * the parts' moving time. A number only one of them has stays as it was (never a part passed as the whole).
 */
function withLaterPart(m: SessionMetrics, sec: number, c: ImportCandidate, g: number): SessionMetrics {
  const p = c.metrics
  const out: SessionMetrics = { ...m }
  if (m.kcalTotal != null && p.kcalTotal != null) out.kcalTotal = m.kcalTotal + p.kcalTotal
  if (m.kcalActive != null && p.kcalActive != null) out.kcalActive = m.kcalActive + p.kcalActive
  else delete out.kcalActive
  if (m.hrMax != null && p.hrMax != null) out.hrMax = Math.max(m.hrMax, p.hrMax)
  if (m.hrAvg != null && p.hrAvg != null && sec + c.durationSec > 0) out.hrAvg = Math.round((m.hrAvg * sec + p.hrAvg * c.durationSec) / (sec + c.durationSec))
  if (m.garmin) out.garmin = { ...m.garmin, segments: g, parts: [...(m.garmin.parts ?? []), { g, st: 'saved', sec: c.durationSec, ...(p.kcalTotal != null ? { kc: p.kcalTotal } : {}) }] }
  return out
}

/* ───────────────────────── Placing ───────────────────────── */

const isGeneric = (a: Activity) => a.type === 'other' && (!a.label || a.label === IMPORT_LABELS.workout.he || a.label === IMPORT_LABELS.workout.en)

/** True when the row holds a field the lifter gave it (an absorbed duplicate must hold none; a generic import's label is not one). */
const hasOwnerFields = (a: Activity) => a.effort != null || !!a.notes?.trim() || (!!a.label?.trim() && !isGeneric(a))
const isImportKey = (k: string | undefined) => !!k && (k.startsWith('hc:') || k.startsWith('fit:'))

/** The share of the activity's own span inside the spans (a match's parts). */
function ownShare(a: Activity, spans: readonly Span[]): number {
  const end = a.endedAt ?? a.startedAt
  const span = end - a.startedAt
  return span > 0 ? overlapSpans(spans, a.startedAt, end) / span : 0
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

/**
 * Imported tennis or generic rows (other than `exclude`) with ≥ 50 % of their own span inside the
 * match's parts (`matchSpans`: never the hours between two parts), most overlap first.
 */
async function importedInside(spans: readonly Span[], d: FormaDB, exclude?: ID): Promise<Activity[]> {
  const DAY = 24 * 3600_000
  const a0 = Math.min(...spans.map((p) => p[0]))
  const a1 = Math.max(...spans.map((p) => p[1]))
  const around = await d.activities.where('startedAt').between(a0 - DAY, a1, true, true).toArray()
  return around
    .filter((a) => a.id !== exclude && a.endedAt != null && !a.tennis?.watch && (a.type === 'tennis' || isGeneric(a)) && isImportKey(a.externalKey))
    .map((a) => ({ a, f: ownShare(a, spans), ms: overlapSpans(spans, a.startedAt, a.endedAt!) }))
    .filter((x) => x.f >= 0.5)
    .sort((x, y) => y.ms - x.ms)
    .map((x) => x.a)
}

/** Absorbs each row that holds none of the lifter's fields into `target` (one the lifter rated, noted or named stays). */
async function absorbAll(target: Activity, rows: readonly Activity[], d: FormaDB, now: number): Promise<{ keys: string[]; absorbed: ID[] }> {
  const keys: string[] = []
  const absorbed: ID[] = []
  for (const a of rows) {
    if (hasOwnerFields(a)) continue
    keys.push(...(await absorb(target, a, d, now)))
    absorbed.push(a.id)
  }
  return { keys, absorbed }
}

/**
 * The match's row after it grew (a newer revision, a later FIT part): Health Connect or FIT rows of
 * the new part that were added on their own before (2w could not know them yet) join it as in step 4.
 * Returns the ids absorbed.
 */
export async function absorbIntoMatch(id: ID, d: FormaDB, now: number): Promise<ID[]> {
  const row = await d.activities.get(id)
  if (!row?.tennis?.watch || row.endedAt == null) return []
  const { keys, absorbed } = await absorbAll(row, await importedInside(matchSpans(row.tennis.watch, row.startedAt, row.endedAt), d, id), d, now)
  if (keys.length) await updateActivity(id, { importKeys: withKey(row, ...keys) }, d, now)
  return absorbed
}

/**
 * The row holding a match: id = mid, or the key `watch:<mid>` (in `importKeys`; an older "keep" of
 * a row whose Garmin record was removed may have left it as the `externalKey`).
 */
export async function heldMatchRow(mid: string, d: FormaDB): Promise<Activity | undefined> {
  const key = watchKey(mid)
  return (await d.activities.get(mid)) ?? (await d.activities.filter((a) => hasKey(a, key)).first())
}

/** Steps 2–6 for one match. */
export async function placeWatchMatch(m: WatchMatch, d: FormaDB, now: number): Promise<PlaceOutcome> {
  const key = watchKey(m.mid)

  // 2–3. The row that holds the match.
  const held = await heldMatchRow(m.mid, d)
  if (held) {
    if (!newer(m, held)) return { action: 'same', id: held.id, absorbed: [] }
    await updateActivity(held.id, { ...watchPatch(m, held), importKeys: withKey(held, key, m.externalKey) }, d, now)
    // A revision may cover more of the match (a part continued after a restore): that part's records join.
    return { action: 'updated', id: held.id, absorbed: await absorbIntoMatch(held.id, d, now) }
  }

  // 4. Imported tennis or generic rows mostly inside the match.
  const inside = await importedInside(matchSpans(m.tennis.watch, m.startedAt, m.endedAt), d)
  if (inside.length) {
    const target = inside[0]
    const { keys, absorbed } = await absorbAll(target, inside.slice(1), d, now)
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
    if (!newer(m, again)) return { action: 'same', id: again.id, absorbed: [] }
    await updateActivity(again.id, { ...watchPatch(m, again), importKeys: withKey(again, key, m.externalKey) }, d, now)
    return { action: 'updated', id: again.id, absorbed: [] }
  }
}
