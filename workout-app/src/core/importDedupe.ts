/**
 * v3 (b, phase 2a): the one dedupe module for imported Garmin records (V3-SPEC §7.5 "Dedupe", §14 risk
 * 9). Pure: the caller reads the rows around the record and writes what the decision says.
 *
 * The rules, in this order:
 *  1. a known key: the record's `externalKey` (`hc:<id>`, `fit:<hash>:<start>`) is already an
 *     activity's `externalKey` or one of its `importKeys`, or the lifter dismissed it → skip. Except a
 *     Health Connect record that changed in Garmin Connect under the same id (a later
 *     `lastModifiedTime`, late heart rate or kcal): newer or richer, it merges into that row (W3-A15);
 *  2. Spotter's own recording coming back: the record overlaps ≥ 50 % of a Spotter session whose
 *     `metrics.garmin.recorded` is set (or the FIT file carries Spotter's developer data) → no
 *     activity; its heart rate only fills that session's segment 0 (X17). The same backfill path takes
 *     Garmin's own Strength (and stretching) activity that overlaps a Spotter session (X14, decision
 *     16 (ד)): heart rate and kcal go to the session, never a duplicate activity;
 *  3. imported vs imported: an imported activity of the same family overlapping ≥ 80 % of the shorter
 *     one is the same Garmin activity (Health Connect and a FIT file, or a new Health Connect id after
 *     an edit in Garmin Connect) → merge into it automatically (`mergeImported`);
 *  the live phone-timer activity: a record overlapping it waits until it ends (then rule 4 offers the
 *     merge), so a stopwatch left running never doubles a Garmin recording;
 *  4. a soft match with a hand-logged activity (manual or phone timer) of the same family:
 *     |Δstart| ≤ 10 min and |Δduration| ≤ 15 %, or ≥ 80 % overlap → offered as "Merge with the manual
 *     log?" (`mergeIntoManual`).
 * Anything else is new.
 *
 * Tennis kept on Spotter's watch (tennis-on-the-watch design §5.6) adds, in this order after rule 1:
 *  - rule 1 redirect: a refreshing known key on an activity with `tennis.watch` backfills it (2w)
 *    instead of merging, so a re-read never replaces the watch's moving time or `metrics.garmin`;
 *  - the FIT file of a match (Spotter's match fields): the activity with its match id (or the key
 *    `watch:<mid>`) is backfilled (2w); with none, and `watch:<mid>` not dismissed, the activity is made
 *    from the FIT fields (`watch-fit`) instead of `own-orphan`;
 *  - 2w: a tennis or generic record with ≥ 50 % of its own span inside a watch match → backfill
 *    (`backfill-activity`): its key and heart rate join the match, kcal only where missing;
 *  - the dismissed span: such a record mostly inside a deleted watch match (`wspan:`) → skip;
 *  - rule 3 on a watch match backfills it too (never `merge`, which would replace its time and summary).
 * A watch match is where its recording parts are (`matchSpans`): a part continued after a restore may
 * start hours later, and a record in between is not the match's.
 */
import { ACTIVITY_CATALOG, type ActivityFamily } from '@/data/activities'
import { activityTypeOf } from './kinds'
import { overlapMs, type ImportCandidate } from './importMap'
import { inDismissedSpan, matchSpans, overlapSpans, spansMs, watchKey, type Span } from './tennisScore'
import type { Activity, ActivitySource, ActivityTypeId, ID, Locale, Session } from './types'

export const OWN_OVERLAP = 0.5
export const SAME_IMPORT_OVERLAP = 0.8
export const SOFT_START_MS = 10 * 60_000
export const SOFT_DURATION = 0.15

export type DedupeDecision =
  | { action: 'skip'; reason: 'known' | 'dismissed' | 'own-orphan' }
  /** Rule 2 and X14: heart rate (segment 0) and, when the session has no device summary, kcal. */
  | { action: 'backfill'; session: Session; own: boolean }
  /** 2w: a record of a match kept on the watch: its key, its heart rate merged into segment 0, kcal only where missing. */
  | { action: 'backfill-activity'; target: Activity }
  /** The FIT file of a watch match no activity holds yet: the activity is made from its match fields. */
  | { action: 'watch-fit' }
  /** Rule 3: the same Garmin activity, imported before. */
  | { action: 'merge'; target: Activity }
  /** The live phone-timer activity overlaps: decide once it has ended. */
  | { action: 'wait'; live: Activity }
  /** Rule 4: offered as "Merge with the manual log?". */
  | { action: 'soft'; target: Activity }
  | { action: 'new' }

export interface DedupeContext {
  /** Activities around the record (a day either side is plenty). The live one may be among them. */
  activities: readonly Activity[]
  /** Sessions around the record. */
  sessions: readonly Session[]
  /** Keys the lifter dismissed in review (`import.hc` `dismissed`). */
  dismissed: ReadonlySet<string> | readonly string[]
  /** Heart-rate samples (readings above 0) stored as segment 0, by activity id: tells a richer re-read from the same one. */
  hrSamples?: ReadonlyMap<ID, number>
  now?: number
}

/** True when an activity holds this key (its `externalKey` or one of its `importKeys`). */
export const hasKey = (a: Pick<Activity, 'externalKey' | 'importKeys'>, key: string) => a.externalKey === key || !!a.importKeys?.includes(key)

/** An activity that came from Garmin (Health Connect or a FIT file), merged or not. */
export const isImported = (a: Pick<Activity, 'source' | 'externalKey'>) => a.source === 'health-connect' || a.source === 'fit' || !!a.externalKey

const isHandLogged = (a: Pick<Activity, 'source' | 'externalKey'>) => (a.source === 'manual' || a.source === 'phone') && !a.externalKey

const familyOf = (type: ActivityTypeId | null): ActivityFamily | null => (type ? ACTIVITY_CATALOG[type].family : null)

/** Same family, or the record's type is not known yet (a generic workout matches any family). */
function sameFamily(c: ImportCandidate, a: Activity): boolean {
  const fc = familyOf(c.type)
  if (fc == null) return true
  return fc === ACTIVITY_CATALOG[activityTypeOf(a)].family
}

const ended = (a: Activity, now: number) => a.endedAt ?? now
/** Where an activity took place: its span, or a watch match's recording parts (never the hours between them). */
const spansOf = (a: Activity, now: number): Span[] => matchSpans(a.tennis?.watch, a.startedAt, ended(a, now))
/** Overlap of [a0, a1) with the spans, as a fraction of the shorter of the two. */
function shorterOverlap(a0: number, a1: number, spans: readonly Span[]): number {
  const shorter = Math.min(a1 - a0, spansMs(spans))
  return shorter > 0 ? overlapSpans(spans, a0, a1) / shorter : 0
}

const readings = (c: ImportCandidate) => c.hr?.bpm.reduce((n, x) => n + (x > 0 ? 1 : 0), 0) ?? 0

/**
 * A known Health Connect id whose record changed in Garmin Connect: a later `lastModifiedTime`, or
 * more heart-rate readings, or kcal the row lacks. A FIT key is a content hash (never changes), and a
 * row already read from its FIT file keeps the FIT numbers.
 */
function refreshes(known: Activity, c: ImportCandidate, storedReadings: number | undefined): boolean {
  if (c.source !== 'health-connect' || hasFit(known)) return false
  const later = (c.metrics.modifiedAt ?? 0) > (known.metrics?.modifiedAt ?? 0)
  const moreHr = storedReadings != null && readings(c) > storedReadings
  const moreKcal = c.metrics.kcalTotal != null && known.metrics?.kcalTotal == null
  return later || moreHr || moreKcal
}

/** A match kept on Spotter's watch (its summary or its FIT fields). */
export const isWatchMatch = (a: Pick<Activity, 'tennis'>) => !!a.tennis?.watch

/** A record that may be part of a tennis match: tennis, or Garmin's generic workout (the CIQ → Health Connect type is unverified). */
const tennisLike = (c: ImportCandidate) => c.kind === 'activity' && (c.type === 'tennis' || c.type == null)

/** The share of the record's own span inside the spans. */
const ownShare = (c: ImportCandidate, spans: readonly Span[]) => {
  const span = c.endedAt - c.startedAt
  return span > 0 ? overlapSpans(spans, c.startedAt, c.endedAt) / span : 0
}

/** The decision for one record (the rules above, in order). */
export function dedupe(c: ImportCandidate, ctx: DedupeContext): DedupeDecision {
  const now = ctx.now ?? Date.now()
  const dismissed = ctx.dismissed instanceof Set ? ctx.dismissed : new Set(ctx.dismissed as readonly string[])

  // 1. Known key (a refreshing key on a watch match backfills it instead: the redirect).
  const known = ctx.activities.find((a) => hasKey(a, c.key))
  if (known) {
    if (!refreshes(known, c, ctx.hrSamples?.get(known.id))) return { action: 'skip', reason: 'known' }
    return isWatchMatch(known) ? { action: 'backfill-activity', target: known } : { action: 'merge', target: known }
  }
  if (dismissed.has(c.key)) return { action: 'skip', reason: 'dismissed' }

  // The FIT file of a match kept on the watch: found by its match id, else made from its fields.
  if (c.tennis) {
    const mid = c.tennis.mid
    const target = ctx.activities.find((a) => a.id === mid || hasKey(a, watchKey(mid)))
    if (target) return { action: 'backfill-activity', target }
    if (dismissed.has(watchKey(mid)) || inDismissedSpan(dismissed, c.startedAt, c.endedAt)) return { action: 'skip', reason: 'dismissed' }
    return { action: 'watch-fit' }
  }

  // 2w. A record mostly inside a match kept on the watch.
  if (tennisLike(c)) {
    const match = ctx.activities
      .filter((a) => a.endedAt != null && isWatchMatch(a))
      .map((a) => ({ a, f: ownShare(c, spansOf(a, now)) }))
      .filter((x) => x.f >= OWN_OVERLAP)
      .sort((x, y) => y.f - x.f)[0]
    if (match) return { action: 'backfill-activity', target: match.a }
    // A deleted watch match: its records stay out.
    if (inDismissedSpan(dismissed, c.startedAt, c.endedAt)) return { action: 'skip', reason: 'dismissed' }
  }

  // 2. Spotter's own recording, and Garmin Strength / stretching over a Spotter session (X14).
  const sessionEnd = (s: Session) => s.endedAt ?? Math.max(s.startedAt, c.endedAt)
  const byOverlap = [...ctx.sessions]
    .map((s) => ({ s, ms: overlapMs(c.startedAt, c.endedAt, s.startedAt, sessionEnd(s)) }))
    .filter((x) => x.ms > 0)
    .sort((a, b) => b.ms - a.ms)
  const recorded = byOverlap.find(({ s, ms }) => !!s.metrics?.garmin?.recorded && ms >= OWN_OVERLAP * Math.max(1, sessionEnd(s) - s.startedAt))
  if (recorded) return { action: 'backfill', session: recorded.s, own: true }
  if (c.own) {
    const s = byOverlap.find(({ s, ms }) => ms >= OWN_OVERLAP * Math.max(1, sessionEnd(s) - s.startedAt))
    return s ? { action: 'backfill', session: s.s, own: true } : { action: 'skip', reason: 'own-orphan' }
  }
  if (c.kind === 'strength' || c.kind === 'stretch') {
    const wanted = (s: Session) => (c.kind === 'strength' ? !s.kind : s.kind === 'stretch')
    const s = byOverlap.find(({ s, ms }) => wanted(s) && ms >= OWN_OVERLAP * Math.max(1, Math.min(sessionEnd(s) - s.startedAt, c.endedAt - c.startedAt)))
    if (s) return { action: 'backfill', session: s.s, own: false }
  }

  // 3. Imported vs imported.
  const same = ctx.activities
    .filter((a) => a.endedAt != null && isImported(a) && sameFamily(c, a))
    .map((a) => ({ a, f: shorterOverlap(c.startedAt, c.endedAt, spansOf(a, now)) }))
    .filter((x) => x.f >= SAME_IMPORT_OVERLAP)
    .sort((x, y) => y.f - x.f)[0]
  // A watch match is never overwritten by a record (its moving time, source and device summary are the watch's).
  if (same) return isWatchMatch(same.a) ? { action: 'backfill-activity', target: same.a } : { action: 'merge', target: same.a }

  // The live activity.
  const live = ctx.activities.find((a) => a.endedAt == null && sameFamily(c, a) && overlapMs(c.startedAt, c.endedAt, a.startedAt, now) > 0)
  if (live) return { action: 'wait', live }

  // 4. Soft match with a hand-logged entry.
  const dur = c.durationSec
  const soft = ctx.activities
    .filter((a) => a.endedAt != null && isHandLogged(a) && sameFamily(c, a))
    .filter((a) => {
      const closeStart = Math.abs(a.startedAt - c.startedAt) <= SOFT_START_MS
      const closeDuration = Math.abs(a.durationSec - dur) <= SOFT_DURATION * Math.max(a.durationSec, dur)
      return (closeStart && closeDuration) || shorterOverlap(c.startedAt, c.endedAt, spansOf(a, now)) >= SAME_IMPORT_OVERLAP
    })
    .sort((x, y) => Math.abs(x.startedAt - c.startedAt) - Math.abs(y.startedAt - c.startedAt))[0]
  if (soft) return { action: 'soft', target: soft }

  return { action: 'new' }
}

/* ───────────────────────── Writes (pure patches) ───────────────────────── */

const isFitKey = (k: string | undefined) => !!k?.startsWith('fit:')
const hasFit = (a: Pick<Activity, 'source' | 'externalKey' | 'importKeys'>) => a.source === 'fit' || isFitKey(a.externalKey) || !!a.importKeys?.some(isFitKey)

/** The device's fields of a record, as an activity patch. */
function deviceFields(c: ImportCandidate, keep?: Pick<Activity, 'jumps'>): Partial<Activity> {
  const p: Partial<Activity> = {
    startedAt: c.startedAt,
    endedAt: c.endedAt,
    durationSec: c.durationSec,
    metrics: c.metrics,
    source: c.source,
  }
  if (c.distanceM != null) p.distanceM = c.distanceM
  if (c.elevationGainM != null) p.elevationGainM = c.elevationGainM
  if (c.jumps != null) p.jumps = { ...keep?.jumps, count: keep?.jumps?.count ?? c.jumps }
  return p
}

export interface MergePatch {
  patch: Partial<Activity>
  /** The record's heart rate replaces the stored segment 0. */
  takeHeartRate: boolean
}

/**
 * Rule 3 merge: the record is the same Garmin activity as `existing` (also imported). FIT fields
 * replace Health Connect fields (FIT is richer); otherwise the newer record's fields win. The lifter's
 * own fields (effort, notes, tennis, variant, mode, label, intensity, typed numbers, the link to a
 * workout) are never touched. The row keeps its first `externalKey`; the record's key joins
 * `importKeys`.
 */
export function mergeImported(existing: Activity, c: ImportCandidate): MergePatch {
  const keys = new Set(existing.importKeys ?? [])
  if (existing.externalKey !== c.key) keys.add(c.key)
  const importKeys = [...keys]
  // A Health Connect copy of an activity already read from its FIT file adds only its key.
  const takeDevice = !(c.source === 'health-connect' && hasFit(existing))
  const patch: Partial<Activity> = { importKeys, ...(takeDevice ? deviceFields(c, existing) : {}) }
  if (!existing.externalKey) patch.externalKey = c.key
  return { patch, takeHeartRate: takeDevice && !!c.hr }
}

/**
 * Rule 4 accepted ("Merge with the manual log?"): keeps the lifter's effort, notes, tennis result and
 * choices, label, a typed treadmill distance and segments; takes the device's time, heart rate and
 * kcal (a typed kcal or heart rate gives way to the device's numbers).
 */
export function mergeIntoManual(manual: Activity, c: ImportCandidate): Partial<Activity> {
  const p = deviceFields(c, manual)
  const type = activityTypeOf(manual)
  // A treadmill distance read off the machine's display is the lifter's; a run's comes from the watch.
  if (type === 'treadmill' && manual.distanceM != null) delete p.distanceM
  return { ...p, kcal: null, hrAvg: null, hrMax: null, externalKey: c.key }
}

/** A new activity from a record (no `effort`: the one-tap effort chip asks for it, §7.5). */
export function activityFromCandidate(
  c: ImportCandidate,
  type: ActivityTypeId,
  locale: Locale,
  opts: { variant?: string } = {},
): Omit<Activity, 'id' | 'createdAt' | 'updatedAt' | 'endedAt'> & { endedAt: number } {
  const variant = opts.variant ?? c.variant
  const label = type === 'other' ? (c.label?.[locale] ?? c.title) : undefined
  const source: ActivitySource = c.source
  return {
    type,
    ...(label ? { label } : {}),
    ...(variant ? { variant } : {}),
    startedAt: c.startedAt,
    endedAt: c.endedAt,
    durationSec: c.durationSec,
    ...(c.distanceM != null ? { distanceM: c.distanceM } : {}),
    ...(c.elevationGainM != null ? { elevationGainM: c.elevationGainM } : {}),
    ...(c.jumps != null && type === 'jump-rope' ? { jumps: { count: c.jumps } } : {}),
    metrics: c.metrics,
    externalKey: c.key,
    source,
  }
}
