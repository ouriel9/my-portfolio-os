/**
 * v3 (b, phase 2a): writes imported Garmin records (V3-SPEC §7.5, §7.6, X14, X17, decision 11). Both
 * routes (Health Connect and FIT / ZIP files) hand their candidates to `applyCandidates`, which reads
 * the rows around each record, asks `@/core/importDedupe`, and does what the decision says:
 *  - skip: nothing;
 *  - backfill: the record's heart rate becomes the Spotter session's segment 0 and its device summary
 *    fills what the session lacks (Spotter's own recording coming back, or Garmin's Strength under
 *    decision 16 (ד)). Never a second activity;
 *  - merge (imported vs imported): the existing row takes the record's fields (`mergeImported`);
 *  - soft (a hand-logged entry): queued as "Merge with the manual log?";
 *  - wait (the live phone-timer activity): queued until it ends;
 *  - new: added at once when its type is in `healthConnectImport.auto` (run, treadmill, tennis by
 *    default), else queued for "Add" / "Dismiss". A generic workout always waits for its type; a walk
 *    is imported only when walks are on.
 */
import { addActivity, deleteActivity, getActivity, updateActivity, type ActivitySnapshot } from '@/core/activities'
import { db, type FormaDB } from '@/core/db'
import { getHeartRateSegment, IMPORTED_SEGMENT, isPendingOwner, mergeImportedHeartRate, PENDING_PREFIX, pendingOwner, putHeartRate } from '@/core/heartRateStore'
import { IMPORT_HC_KEY, readCursor, withDismissed } from '@/core/importCursor'
import { activityFromCandidate, dedupe, hasKey, mergeImported, mergeIntoManual } from '@/core/importDedupe'
import type { ImportCandidate } from '@/core/importMap'
import { getSettings, updateSession } from '@/core/repo'
import { MAX_SPAN_SEC } from '@/core/tennisScore'
import type { Activity, ActivityTypeId, HeartRateOwner, ID, Session, SessionMetrics, Settings } from '@/core/types'
import { lastTennisChoice } from '@/features/activities/lib/recent'
import { absorbIntoMatch, laterFitPart, matchFromFit, placeWatchMatch } from '@/features/activities/tennisWatchMatch'
import { getInbox, pruneSkipped, updateInbox, withoutReview, withReview, type ImportInbox, type ReviewItem } from './inbox'

const DAY = 24 * 60 * 60_000

export interface ApplyResult {
  /** Activities added (auto types, or the lifter's "Add"). */
  added: ID[]
  /** Activities that took a record's fields (imported vs imported). */
  merged: ID[]
  /** Sessions that took heart rate or kcal (segment 0). */
  backfilled: ID[]
  /** Records queued for the lifter (review, merge offer, waiting). */
  queued: number
  /** Records already known, dismissed, or not imported (walks off, own recording without its session). */
  skipped: number
}

export interface ApplyOptions {
  d?: FormaDB
  now?: number
  /** Defaults to the stored settings. */
  settings?: Pick<Settings, 'locale' | 'healthConnectImport'>
}

const emptyResult = (): ApplyResult => ({ added: [], merged: [], backfilled: [], queued: 0, skipped: 0 })

/* ───────────────────────── Context ───────────────────────── */

async function contextFor(c: ImportCandidate, d: FormaDB, dismissed: readonly string[], now: number) {
  const from = c.startedAt - DAY
  const to = c.endedAt + DAY
  const [activities, sessions] = await Promise.all([
    // A watch match continued after a restore starts up to MAX_SPAN_SEC before the record of its last part (2w).
    d.activities.where('startedAt').between(from - MAX_SPAN_SEC * 1000, to, true, true).toArray(),
    d.sessions.where('startedAt').between(from, to, true, true).toArray(),
  ])
  // A key may live on an activity outside the window (rare: an edited start); look it up directly.
  const byKey = await d.activities.where('externalKey').equals(c.key).first()
  if (byKey && !activities.some((a) => a.id === byKey.id)) activities.push(byKey)
  // The live activity is found by scan (no index on a null end).
  const live = await d.activities.filter((a) => a.endedAt == null).first()
  if (live && !activities.some((a) => a.id === live.id)) activities.push(live)
  // What the known row already holds of heart rate: a re-read of its Health Connect id with more readings is richer.
  const hrSamples = new Map<ID, number>()
  const known = activities.find((a) => hasKey(a, c.key))
  if (known) {
    const seg = await getHeartRateSegment(known.id, IMPORTED_SEGMENT, d)
    hrSamples.set(known.id, seg ? seg.bpm.reduce((n, x) => n + (x > 0 ? 1 : 0), 0) : 0)
  }
  return { activities, sessions, dismissed, hrSamples, now }
}

/* ───────────────────────── Writes ───────────────────────── */

/** The record's heart rate as an owner's segment 0. FIT beats Health Connect: an HC series never replaces a FIT one. */
async function putImportedHeartRate(ownerId: ID, owner: HeartRateOwner, c: ImportCandidate, d: FormaDB, now: number): Promise<boolean> {
  if (!c.hr || !c.hr.bpm.some((x) => x > 0)) return false
  const current = await getHeartRateSegment(ownerId, IMPORTED_SEGMENT, d)
  if (current && current.source === 'fit' && c.source !== 'fit') return false
  await putHeartRate({ ownerId, owner, segment: IMPORTED_SEGMENT, source: c.source, t0: c.hr.t0, stepSec: 1, bpm: c.hr.bpm }, d, now)
  return true
}

/**
 * A session's device summary after a backfill: a watch summary (Spotter's own recording) keeps its
 * values and only gains what it lacks; an imported one is replaced by a FIT one, never by Health
 * Connect over FIT; the `garmin` recording status always stays.
 */
export function backfilledMetrics(current: SessionMetrics | undefined, c: ImportCandidate): SessionMetrics {
  const incoming: SessionMetrics = { ...c.metrics }
  delete incoming.garmin
  if (!current) return incoming
  const keepCurrent = current.source === 'watch' || (current.source === 'fit' && c.source !== 'fit')
  const merged: SessionMetrics = keepCurrent ? { ...incoming, ...stripUndefined(current) } : { ...current, ...incoming }
  if (current.garmin) merged.garmin = current.garmin
  merged.source = keepCurrent ? current.source : c.source
  return merged
}

function stripUndefined<T extends object>(o: T): Partial<T> {
  const out: Partial<T> = {}
  for (const [k, v] of Object.entries(o)) if (v !== undefined) (out as Record<string, unknown>)[k] = v
  return out
}

async function backfillSession(session: Session, c: ImportCandidate, d: FormaDB, now: number): Promise<void> {
  await putImportedHeartRate(session.id, 'session', c, d, now)
  await updateSession(session.id, { metrics: backfilledMetrics(session.metrics, c) }, d)
}

/**
 * Tennis on the watch, rule 2w (design §5.6): a record of a match kept on the watch. Its key joins the
 * match's row, its heart rate merges into segment 0 by time (a match in two parts has two records),
 * and its kcal and Garmin's resting heart rate fill in only when the row has none. Score, result,
 * sets, effort, notes, variant, mode, times, duration and source stay, except a later FIT part of a
 * match whose score came from FIT.
 */
async function backfillMatch(target: Activity, c: ImportCandidate, d: FormaDB, now: number): Promise<void> {
  const current = (await getActivity(target.id, d)) ?? target
  const keys = new Set(current.importKeys ?? [])
  if (current.externalKey !== c.key) keys.add(c.key)
  const later = laterFitPart(current, c)
  const patch: Partial<Activity> = { importKeys: [...keys], ...later }
  // A later FIT part already added its numbers (laterFitPart); the fill below builds on them.
  const m = patch.metrics ?? current.metrics
  if (m?.kcalTotal == null && m?.kcalActive == null && (c.metrics.kcalTotal != null || c.metrics.kcalActive != null)) {
    patch.metrics = {
      ...(m ?? { source: c.source }),
      ...(c.metrics.kcalTotal != null ? { kcalTotal: c.metrics.kcalTotal } : {}),
      ...(c.metrics.kcalActive != null ? { kcalActive: c.metrics.kcalActive } : {}),
    }
  }
  if (c.metrics.modifiedAt != null && (m?.modifiedAt ?? 0) < c.metrics.modifiedAt) patch.metrics = { ...(patch.metrics ?? m ?? { source: c.source }), modifiedAt: c.metrics.modifiedAt }
  // Garmin's resting heart rate of the day: the match's zones and effort take it when the profile has none.
  if (c.metrics.hrRest != null && m?.hrRest == null) patch.metrics = { ...(patch.metrics ?? m ?? { source: c.source }), hrRest: c.metrics.hrRest }
  await updateActivity(target.id, patch, d, now)
  if (c.hr) await mergeImportedHeartRate(target.id, 'activity', { t0: c.hr.t0, bpm: c.hr.bpm, source: c.source }, d, now)
  // The match now reaches into a later part: that part's records, added on their own before, join it.
  if (later) await absorbIntoMatch(target.id, d, now)
}

/** A Spotter watch recording seen by its title ("Spotter Tennis"): its score comes with the summary. */
const SPOTTER_TITLE = /spotter/i

/** Adds a record as a new activity (with its heart rate). Tennis takes the last singles / doubles choice. */
async function addFromCandidate(
  c: ImportCandidate,
  type: ActivityTypeId,
  locale: Settings['locale'],
  d: FormaDB,
  now: number,
  variant?: string,
): Promise<Activity | null> {
  let chosen = variant
  let mode: string | undefined
  if (type === 'tennis' && !chosen) {
    const recent = await d.activities.where('type').equals('tennis').toArray()
    const last = lastTennisChoice(recent)
    chosen = last.variant ?? undefined
    mode = last.mode ?? undefined
  }
  const pending = type === 'tennis' && !!c.title && SPOTTER_TITLE.test(c.title)
  const input = { ...activityFromCandidate(c, type, locale, { variant: chosen }), ...(mode ? { mode } : {}), ...(pending ? { tennis: { watchPending: true } } : {}) }
  try {
    const a = await addActivity(input, d, now)
    await putImportedHeartRate(a.id, 'activity', c, d, now)
    return a
  } catch (e) {
    // The unique key is already there (a run that raced this one): nothing to add.
    if ((e as { name?: string })?.name === 'ConstraintError') return null
    throw e
  }
}

/* ───────────────────────── Serial writes, parked heart rate ───────────────────────── */

/**
 * W3-A16: every write of imported records runs one at a time. Health Connect and a FIT file of the
 * same run, picked at once (or a review answer during a background read), would otherwise both read
 * "no such activity" and both add it. A module-level promise chain: one webview, one writer. The
 * public entry points take their turn; the helpers they share call the `*Now` versions, so a nested
 * call never waits for itself.
 */
let turn: Promise<unknown> = Promise.resolve()
function inTurn<T>(fn: () => Promise<T>): Promise<T> {
  const run = turn.then(fn, fn)
  turn = run.catch(() => undefined)
  return run
}

/**
 * Runs `fn` in the import turn: the watch's tennis summaries (tennisWatchSyncer) take their turn with
 * the imports, so a summary and the Health Connect record of the same match never both add it. `fn`
 * must not call the public entry points above (they would wait for it).
 */
export const inImportTurn = <T>(fn: () => Promise<T>): Promise<T> => inTurn(fn)

/**
 * A record for the review inbox: its heart rate (a 1 Hz series, easily 10 000 numbers) waits in the
 * `heartRate` table under the record's key instead of inside the inbox row, which every inbox read and
 * write would parse. `unparkHeartRate` gives it back when the lifter answers.
 */
async function parkHeartRate(c: ImportCandidate, d: FormaDB, now: number): Promise<ImportCandidate> {
  if (!c.hr) return c
  const { hr, ...rest } = c
  if (hr.bpm.some((x) => x > 0)) {
    await putHeartRate({ ownerId: pendingOwner(c.key), owner: 'activity', segment: IMPORTED_SEGMENT, source: c.source, t0: hr.t0, stepSec: 1, bpm: hr.bpm }, d, now)
  }
  return rest
}

/** The record with its parked heart rate back (a record queued before this had it inline). */
async function unparkHeartRate(c: ImportCandidate, d: FormaDB): Promise<ImportCandidate> {
  if (c.hr) return c
  const seg = await getHeartRateSegment(pendingOwner(c.key), IMPORTED_SEGMENT, d)
  return seg ? { ...c, hr: { t0: seg.t0, bpm: seg.bpm } } : c
}

/** Parked series whose record left the inbox (added, merged, dismissed, dropped) go. */
async function sweepParked(d: FormaDB): Promise<void> {
  const parked = await d.heartRate.where('ownerId').startsWith(PENDING_PREFIX).primaryKeys()
  if (!parked.length) return
  const waiting = new Set((await getInbox(d)).review.map((r) => pendingOwner(r.key)))
  const gone = parked.filter(([ownerId]) => isPendingOwner(ownerId) && !waiting.has(ownerId))
  if (gone.length) await d.heartRate.bulkDelete(gone)
}

/* ───────────────────────── The pipeline ───────────────────────── */

/** True when a record of this kind and type is added without review (decision 11). */
export function isAuto(c: ImportCandidate, auto: readonly string[]): c is ImportCandidate & { type: ActivityTypeId } {
  return c.kind === 'activity' && c.type != null && auto.includes(c.type)
}

/** Writes a batch of records (oldest first), one batch at a time. */
export const applyCandidates = (candidates: readonly ImportCandidate[], opts: ApplyOptions = {}): Promise<ApplyResult> => inTurn(() => applyNow(candidates, opts))

async function applyNow(candidates: readonly ImportCandidate[], opts: ApplyOptions): Promise<ApplyResult> {
  const d = opts.d ?? db
  const now = opts.now ?? Date.now()
  const settings = opts.settings ?? (await getSettings(d))
  const cfg = settings.healthConnectImport
  const out = emptyResult()
  const cursor = readCursor((await d.meta.get(IMPORT_HC_KEY))?.value)
  const queue: ReviewItem[] = []
  const unqueue: string[] = []
  /** Rows a record merged into: if one was listed as removed in Garmin Connect, it came back. */
  const relinked: ID[] = []
  const queued = new Set((await getInbox(d)).review.map((r) => r.key))

  for (const c of [...candidates].sort((a, b) => a.startedAt - b.startedAt)) {
    if (c.kind === 'walk' && !cfg.walks) {
      out.skipped++
      continue
    }
    const decision = dedupe(c, await contextFor(c, d, cursor.dismissed, now))
    switch (decision.action) {
      case 'skip':
        out.skipped++
        if (queued.has(c.key)) unqueue.push(c.key)
        break
      case 'backfill':
        await backfillSession(decision.session, c, d, now)
        out.backfilled.push(decision.session.id)
        if (queued.has(c.key)) unqueue.push(c.key)
        break
      case 'backfill-activity':
        await backfillMatch(decision.target, c, d, now)
        out.merged.push(decision.target.id)
        relinked.push(decision.target.id)
        if (queued.has(c.key)) unqueue.push(c.key)
        break
      case 'watch-fit': {
        // The score survives without the summary: the match is made from the FIT fields (§5.6).
        const placed = await placeWatchMatch(matchFromFit(c as ImportCandidate & { tennis: NonNullable<ImportCandidate['tennis']> }), d, now)
        if (c.hr) await mergeImportedHeartRate(placed.id, 'activity', { t0: c.hr.t0, bpm: c.hr.bpm, source: c.source }, d, now)
        ;(placed.action === 'created' ? out.added : out.merged).push(placed.id)
        if (queued.has(c.key)) unqueue.push(c.key)
        break
      }
      case 'merge': {
        const { patch, takeHeartRate } = mergeImported(decision.target, c)
        await updateActivity(decision.target.id, patch, d, now)
        if (takeHeartRate) await putImportedHeartRate(decision.target.id, 'activity', c, d, now)
        out.merged.push(decision.target.id)
        relinked.push(decision.target.id)
        if (queued.has(c.key)) unqueue.push(c.key)
        break
      }
      case 'soft':
        queue.push({ key: c.key, kind: 'merge', candidate: await parkHeartRate(c, d, now), targetId: decision.target.id, queuedAt: now })
        out.queued++
        break
      case 'wait':
        queue.push({ key: c.key, kind: 'wait', candidate: await parkHeartRate(c, d, now), targetId: decision.live.id, queuedAt: now })
        out.queued++
        break
      case 'new':
        if (isAuto(c, cfg.auto)) {
          const a = await addFromCandidate(c, c.type, settings.locale, d, now)
          if (a) out.added.push(a.id)
          else out.skipped++
          if (queued.has(c.key)) unqueue.push(c.key)
        } else {
          queue.push({ key: c.key, kind: 'new', candidate: await parkHeartRate(c, d, now), queuedAt: now })
          out.queued++
        }
        break
    }
  }
  if (queue.length || unqueue.length || relinked.length) {
    await updateInbox((inbox) => {
      const next = queue.reduce(withReview, withoutReview(inbox, unqueue))
      return relinked.length ? { ...next, removed: next.removed.filter((id) => !relinked.includes(id)) } : next
    }, d)
  }
  if (queue.length || unqueue.length || queued.size) await sweepParked(d)
  return out
}

/**
 * Queued records whose situation changed (the live activity ended, the hand-logged entry was deleted
 * or got a key): each is decided again. Records still waiting for a running activity, and merge
 * offers whose target still matches, stay as they are.
 */
export const reconsiderQueue = (opts: ApplyOptions = {}): Promise<ApplyResult> => inTurn(() => reconsiderNow(opts))

async function reconsiderNow(opts: ApplyOptions): Promise<ApplyResult> {
  const d = opts.d ?? db
  const now = opts.now ?? Date.now()
  const inbox = await getInbox(d)
  const dismissed = readCursor((await d.meta.get(IMPORT_HC_KEY))?.value).dismissed
  const stale: ReviewItem[] = []
  for (const r of inbox.review) {
    if (r.kind === 'wait') {
      // Still waiting while the live activity runs; decided again once it ended (or is gone).
      const live = r.targetId ? await getActivity(r.targetId, d) : undefined
      if (!live || live.endedAt != null) stale.push(r)
    } else if (r.kind === 'merge') {
      const target = r.targetId ? await getActivity(r.targetId, d) : undefined
      if (!target || target.externalKey) stale.push(r)
    } else if (dedupe(r.candidate, await contextFor(r.candidate, d, dismissed, now)).action !== 'new') {
      // A waiting record whose activity is in the log by now (another copy of it was added, from a
      // FIT file or the other review row, or a restore brought it back): merged or dropped, never
      // left to be added a second time.
      stale.push(r)
    }
  }
  if (!stale.length) return emptyResult()
  // Their heart rate is read back before the rows leave the inbox (and the parked series with them).
  const again = await Promise.all(stale.map((r) => unparkHeartRate(r.candidate, d)))
  await updateInbox((i) => withoutReview(i, stale.map((r) => r.key)), d)
  const out = await applyNow(again, opts)
  await sweepParked(d)
  return out
}

/* ───────────────────────── The lifter's answers ───────────────────────── */

export type ReviewAnswer =
  /** Add as a new activity; `type` for a generic workout, `variant` for tennis. */
  | { action: 'add'; type?: ActivityTypeId; variant?: string }
  /** Accept "Merge with the manual log?". */
  | { action: 'merge' }
  /** Not this record: never offered again. */
  | { action: 'dismiss' }

/** Applies the lifter's answer to a queued record. Returns the activity it added or merged into. */
export const answerReview = (key: string, answer: ReviewAnswer, opts: ApplyOptions = {}): Promise<ID | null> => inTurn(() => answerNow(key, answer, opts))

async function answerNow(key: string, answer: ReviewAnswer, opts: ApplyOptions): Promise<ID | null> {
  const d = opts.d ?? db
  const now = opts.now ?? Date.now()
  const item = (await getInbox(d)).review.find((r) => r.key === key)
  if (!item) return null
  const c = await unparkHeartRate(item.candidate, d)
  let id: ID | null = null
  if (answer.action === 'dismiss') {
    await d.transaction('rw', d.meta, async () => {
      const cursor = readCursor((await d.meta.get(IMPORT_HC_KEY))?.value)
      await d.meta.put({ key: IMPORT_HC_KEY, value: withDismissed(cursor, [key]), updatedAt: now })
    })
  } else if (answer.action === 'merge') {
    const target = item.targetId ? await getActivity(item.targetId, d) : undefined
    if (!target || target.externalKey) {
      // The hand-logged entry was deleted or took another record meanwhile: the record is decided
      // again (added, queued or merged as any other), never dropped.
      await updateInbox((i) => withoutReview(i, [key]), d)
      const r = await applyNow([c], opts)
      await sweepParked(d)
      return r.added[0] ?? r.merged[0] ?? null
    }
    await updateActivity(target.id, mergeIntoManual(target, c), d, now)
    await putImportedHeartRate(target.id, 'activity', c, d, now)
    id = target.id
  } else {
    const settings = opts.settings ?? (await getSettings(d))
    const type = answer.type ?? c.type ?? 'other'
    // The same Garmin activity may have reached the log since this record was queued (its FIT file,
    // or another review row of it): merge into that row rather than add it twice.
    const typed: ImportCandidate = { ...c, type }
    const cursor = readCursor((await d.meta.get(IMPORT_HC_KEY))?.value)
    const decision = dedupe(typed, await contextFor(typed, d, cursor.dismissed, now))
    if (decision.action === 'merge') {
      const { patch, takeHeartRate } = mergeImported(decision.target, typed)
      await updateActivity(decision.target.id, patch, d, now)
      if (takeHeartRate) await putImportedHeartRate(decision.target.id, 'activity', typed, d, now)
      id = decision.target.id
    } else if (decision.action === 'backfill-activity') {
      // Part of a match kept on the watch (2w): it joins the match instead of a second entry.
      await backfillMatch(decision.target, typed, d, now)
      id = decision.target.id
    } else {
      const known = await d.activities.where('externalKey').equals(key).first()
      if (!known) {
        const a = await addFromCandidate(c, type, settings.locale, d, now, answer.variant)
        id = a?.id ?? null
      } else id = known.id
    }
  }
  await updateInbox((i) => withoutReview(i, [key]), d)
  await sweepParked(d)
  // Another waiting copy of this activity (Health Connect and FIT) now merges into it.
  if (id) await reconsiderNow({ ...opts, d, now })
  return id
}

/* ───────────────────────── Removed in Garmin Connect ───────────────────────── */

/**
 * Health Connect deleted these records (`DeletionChange`): matching activities (by `hc:<id>` in
 * `externalKey` or `importKeys`) are listed for "Remove here too?", never deleted silently. Queued
 * records with those keys simply leave the queue. Returns how many activities were listed.
 */
export async function markRemoved(recordIds: readonly string[], d: FormaDB = db, now = Date.now()): Promise<number> {
  if (!recordIds.length) return 0
  const keys = recordIds.map((id) => `hc:${id}`)
  const gone = new Set(keys)
  const linked = await d.activities.filter((a) => [a.externalKey, ...(a.importKeys ?? [])].some((k) => !!k && gone.has(k))).toArray()
  const hits: ID[] = []
  for (const a of linked) {
    const left = [a.externalKey, ...(a.importKeys ?? [])].filter((k): k is string => !!k && !gone.has(k))
    if (left.some((k) => k.startsWith('hc:'))) {
      // Garmin wrote this activity again under a new record (an edit or a re-sync in Garmin
      // Connect), and that record already merged into the row (rule 3): only the old link goes.
      const [externalKey, ...rest] = left
      await updateActivity(a.id, { externalKey, importKeys: rest.length ? rest : undefined }, d, now)
    } else hits.push(a.id)
  }
  await updateInbox((i) => ({ ...withoutReview(i, keys), removed: [...new Set([...i.removed, ...hits])] }), d)
  await sweepParked(d)
  return hits.length
}

/** "Remove": deletes the activity (and its heart rate). Returns the snapshot for an undo. */
export async function removeImported(id: ID, d: FormaDB = db): Promise<ActivitySnapshot | null> {
  const snap = await deleteActivity(id, d)
  await updateInbox((i) => ({ ...i, removed: i.removed.filter((x) => x !== id) }), d)
  return snap
}

/**
 * "Keep": the Health Connect link goes (V3-SPEC §7.5): the `hc:` keys leave `externalKey` and
 * `importKeys`. A FIT key, if any, becomes the row's key; with none left, the activity is a manual copy.
 * A match kept on the watch stays the watch's (`source 'watch'`, `watch:<mid>` among `importKeys`).
 */
export async function keepImported(id: ID, d: FormaDB = db, now = Date.now()): Promise<void> {
  const a = await getActivity(id, d)
  if (a) {
    const rest = [a.externalKey, ...(a.importKeys ?? [])].filter((k): k is string => !!k && !k.startsWith('hc:'))
    // A match kept on the watch: its `watch:<mid>` key stays an import key (the summary's revisions and
    // its heart rate find the row by it) and the row stays the watch's.
    const watch = rest.filter((k) => k.startsWith('watch:'))
    const [externalKey, ...importKeys] = rest.filter((k) => !k.startsWith('watch:'))
    importKeys.push(...watch)
    await updateActivity(
      id,
      {
        externalKey,
        importKeys: importKeys.length ? importKeys : undefined,
        ...(a.tennis?.watch ? { source: 'watch' as const } : externalKey ? { source: 'fit' as const } : { source: 'manual' as const }),
      },
      d,
      now,
    )
  }
  await updateInbox((i) => ({ ...i, removed: i.removed.filter((x) => x !== id) }), d)
}

/* ───────────────────────── Effort chip ───────────────────────── */

/** The one-tap effort answer (0–10). */
export async function rateImported(id: ID, effort: number, d: FormaDB = db, now = Date.now()): Promise<void> {
  await updateActivity(id, { effort: Math.max(0, Math.min(10, Math.round(effort))) }, d, now)
}

/** "Skip": the chip goes for this activity. Old skipped ids are pruned on the way. */
export async function skipEffort(id: ID, d: FormaDB = db, now = Date.now()): Promise<ImportInbox> {
  const recent = await d.activities.where('startedAt').above(now - 8 * DAY).toArray()
  return updateInbox((i) => ({ ...i, skipped: pruneSkipped([...i.skipped, id], recent, now) }), d)
}
