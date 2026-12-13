/**
 * v3 (c): activities data layer (V3-SPEC §4.1, §4.3, §6.5). Every write to the `activities` table
 * goes through here, so its invariants live in one place:
 *  - at most one live activity (endedAt null), checked inside the write transaction;
 *  - `externalKey` is omitted, never null or empty (the unique index `&externalKey`);
 *  - `updatedAt` bumps on every write;
 *  - a deleted activity takes its heart-rate series and live pauses with it, and comes back with
 *    them on undo (`restoreActivity`).
 * Estimates (kcal, pace) are never stored: the catalog computes them on read.
 */
import { db, type FormaDB } from './db'
import { IMPORT_HC_KEY, readCursor, withDismissed, withoutDismissed } from './importCursor'
import type { MetaRow } from './migrations'
import { uid } from './id'
import { matchSpans, watchKey, watchSpanKey } from './tennisScore'
import type { Activity, ActivitySource, HeartRateSeries, ID } from './types'

/* ───────────────────────── Normalising ───────────────────────── */

/**
 * The activity as it may be stored: a null, empty or non-string `externalKey` is removed (the
 * unique index must never see it). Returns the same object when nothing changes.
 */
export function normalizeActivity<T extends Partial<Activity>>(a: T): T {
  const key = (a as { externalKey?: unknown }).externalKey
  if (!('externalKey' in a) || (typeof key === 'string' && key !== '')) return a
  const out = { ...a }
  delete out.externalKey
  return out
}

/* ───────────────────────── Reads ───────────────────────── */

export async function getActivity(id: ID, d: FormaDB = db): Promise<Activity | undefined> {
  return d.activities.get(id)
}

/** Activities that started in [start, end), oldest first. */
export async function activitiesInRange(start: number, end: number, d: FormaDB = db): Promise<Activity[]> {
  if (!(end > start)) return []
  return d.activities.where('startedAt').between(start, end, true, false).toArray()
}

/** The activities linked to a lifting session ("Add cardio" warm-ups), oldest first. */
export async function activitiesForSession(sessionId: ID, d: FormaDB = db): Promise<Activity[]> {
  const list = await d.activities.where('sessionId').equals(sessionId).toArray()
  return list.sort((a, b) => a.startedAt - b.startedAt)
}

/** The live phone-timer activity (newest start with endedAt null), found by scan (null is not indexable). */
export async function getLiveActivity(d: FormaDB = db): Promise<Activity | undefined> {
  return d.activities
    .orderBy('startedAt')
    .reverse()
    .filter((a) => a.endedAt == null)
    .first()
}

/** Thrown when a write would leave two live activities. */
export class ActivityError extends Error {
  constructor(public code: 'live-exists' | 'not-found') {
    super(code)
  }
}

/* ───────────────────────── Logging ───────────────────────── */

/** A finished activity to log: id, timestamps and source are filled in; endedAt defaults to start + duration. */
export type NewActivity = Omit<Activity, 'id' | 'createdAt' | 'updatedAt' | 'source' | 'endedAt'> & {
  id?: ID
  source?: ActivitySource
  /** Defaults to startedAt + durationSec. Live activities start with `startActivity`. */
  endedAt?: number
}

/** Logs a finished activity (source 'manual' unless given). Returns the stored row. */
export async function addActivity(input: NewActivity, d: FormaDB = db, now = Date.now()): Promise<Activity> {
  const a = normalizeActivity<Activity>({
    ...input,
    id: input.id ?? uid(),
    endedAt: input.endedAt ?? input.startedAt + Math.round(input.durationSec * 1000),
    source: input.source ?? 'manual',
    createdAt: now,
    updatedAt: now,
  })
  await d.activities.add(a)
  return a
}

/**
 * Merges `patch` into an activity and bumps `updatedAt`. A null or empty `externalKey` in the patch
 * removes the key. Setting `endedAt: null` (back to live) is refused while another activity is live.
 * Returns the stored row, or undefined when the activity does not exist.
 */
export async function updateActivity(
  id: ID,
  patch: Partial<Omit<Activity, 'id' | 'createdAt'>>,
  d: FormaDB = db,
  now = Date.now(),
): Promise<Activity | undefined> {
  return d.transaction('rw', d.activities, async () => {
    const current = await d.activities.get(id)
    if (!current) return undefined
    if (patch.endedAt === null && current.endedAt != null) {
      const live = await getLiveActivity(d)
      if (live && live.id !== id) throw new ActivityError('live-exists')
    }
    const next = normalizeActivity<Activity>({ ...current, ...patch, id, updatedAt: now })
    await d.activities.put(next)
    return next
  })
}

/** Links an activity to a lifting session (a warm-up), or unlinks it (null). */
export async function linkActivity(id: ID, sessionId: ID | null, d: FormaDB = db, now = Date.now()) {
  return updateActivity(id, { sessionId }, d, now)
}

/**
 * Unlinks every activity of a session (the "Keep" answer when a linked session is deleted).
 * Returns their ids, so an undo can link them again with `linkActivity`. Joins the caller's
 * transaction when its scope includes `activities`.
 */
export async function unlinkSessionActivities(sessionId: ID, d: FormaDB = db, now = Date.now()): Promise<ID[]> {
  return d.transaction('rw', d.activities, async () => {
    const linked = await d.activities.where('sessionId').equals(sessionId).toArray()
    await d.activities.bulkPut(linked.map((a) => ({ ...a, sessionId: null, updatedAt: now })))
    return linked.map((a) => a.id)
  })
}

/**
 * Moves a session's linked activities by `deltaMs` ([act §11] 14: moving a session moves its
 * warm-ups). Joins the caller's transaction when its scope includes `activities`.
 */
export async function moveSessionActivities(sessionId: ID, deltaMs: number, d: FormaDB = db, now = Date.now()) {
  if (!deltaMs) return
  await d.transaction('rw', d.activities, async () => {
    const linked = await d.activities.where('sessionId').equals(sessionId).toArray()
    await d.activities.bulkPut(
      linked.map((a) => ({
        ...a,
        startedAt: a.startedAt + deltaMs,
        endedAt: a.endedAt == null ? null : a.endedAt + deltaMs,
        updatedAt: now,
      })),
    )
  })
}

/* ───────────────────────── Delete + undo ───────────────────────── */

/** What `deleteActivity` took out, for undo. */
export interface ActivitySnapshot {
  activity: Activity
  heartRate: HeartRateSeries[]
  /** The pauses of a live activity (meta `activity.live:<id>`), when it had any. */
  live?: LiveActivityState
}

/**
 * Deletes an activity with its heart-rate series and live pauses. Returns what undo needs (null: not
 * found). An activity imported from Health Connect leaves its record keys among the import's
 * dismissed keys (`import.hc`), so a later time-range re-read (an expired changes token, a restore)
 * does not bring back what the lifter deleted. A FIT key is not dismissed: picking that file again
 * is the lifter's own choice. Undo needs nothing more: a restored row is a known key again.
 *
 * A match kept on the watch (`tennis.watch`) also leaves `watch:<mid>` (a late summary of it is
 * dropped) and its span `wspan:<startSec>-<endSec>`, one per recording part (a Health Connect record
 * of it is skipped, tennis-on-the-watch design §5.6; a record between two parts is not the match's).
 * `restoreActivity` takes those back.
 */
export async function deleteActivity(id: ID, d: FormaDB = db): Promise<ActivitySnapshot | null> {
  return d.transaction('rw', d.activities, d.heartRate, d.meta, async () => {
    const activity = await d.activities.get(id)
    if (!activity) return null
    const heartRate = await d.heartRate.where('ownerId').equals(id).toArray()
    const liveRow = await d.meta.get(activityLiveKey(id))
    await d.activities.delete(id)
    await d.heartRate.where('ownerId').equals(id).delete()
    await d.meta.delete(activityLiveKey(id))
    const hcKeys = [activity.externalKey, ...(activity.importKeys ?? [])].filter((k): k is string => typeof k === 'string' && k.startsWith('hc:'))
    const keys = [...hcKeys, ...watchMatchKeys(activity)]
    if (keys.length) {
      const cursor = readCursor((await d.meta.get(IMPORT_HC_KEY))?.value)
      await d.meta.put({ key: IMPORT_HC_KEY, value: withDismissed(cursor, keys), updatedAt: Date.now() })
    }
    const snap: ActivitySnapshot = { activity, heartRate }
    if (liveRow) snap.live = liveRow.value as LiveActivityState
    return snap
  })
}

/**
 * The dismissal keys of a watch match: `watch:<mid>` and the span of each recording part
 * (`matchSpans`). An imported "Spotter Tennis" record still waiting for its score (`watchPending`)
 * leaves its span, so the match does not come back when the summary or the FIT file arrives. None for
 * any other activity.
 */
function watchMatchKeys(a: Activity): string[] {
  const w = a.tennis?.watch
  const keys = w && typeof w.mid === 'string' ? [watchKey(w.mid)] : []
  if ((keys.length || a.tennis?.watchPending === true) && a.endedAt != null && a.endedAt > a.startedAt) {
    for (const [start, end] of matchSpans(w, a.startedAt, a.endedAt)) keys.push(watchSpanKey(start / 1000, end / 1000))
  }
  return keys
}

/**
 * Undo for `deleteActivity`: puts the activity, its series and pauses back exactly as they were.
 * Refuses (false) when it was live and another activity is live now, or when an import added its
 * `externalKey` in the meantime.
 */
export async function restoreActivity(snap: ActivitySnapshot, d: FormaDB = db): Promise<boolean> {
  try {
    return await d.transaction('rw', d.activities, d.heartRate, d.meta, async () => {
      if (snap.activity.endedAt == null) {
        const live = await getLiveActivity(d)
        if (live && live.id !== snap.activity.id) return false
      }
      await d.activities.put(normalizeActivity(snap.activity))
      if (snap.heartRate.length) await d.heartRate.bulkPut(snap.heartRate)
      if (snap.live) await d.meta.put({ key: activityLiveKey(snap.activity.id), value: snap.live, updatedAt: Date.now() })
      // A watch match is back: its summary and its Health Connect records are welcome again.
      const watchKeys = watchMatchKeys(snap.activity)
      if (watchKeys.length) {
        const row = await d.meta.get(IMPORT_HC_KEY)
        if (row) await d.meta.put({ key: IMPORT_HC_KEY, value: withoutDismissed(readCursor(row.value), watchKeys), updatedAt: Date.now() })
      }
      return true
    })
  } catch (e) {
    if ((e as { name?: string })?.name === 'ConstraintError') return false
    throw e
  }
}

/* ───────────────────────── Live phone-timer activity (§6.5) ───────────────────────── */

/** Meta key of a live activity's pauses (device state, not backed up). */
export const activityLiveKey = (id: ID) => `activity.live:${id}`

/** The pauses of a live activity. An open pause has `to: null`. */
export interface LiveActivityState {
  pauses: Array<{ from: number; to: number | null }>
}

/** Moving seconds of a live (or just ended) activity at `at`: wall time minus pauses, never negative. */
export function liveElapsedSec(startedAt: number, pauses: LiveActivityState['pauses'] = [], at = Date.now()): number {
  let paused = 0
  for (const p of pauses) {
    const from = Math.max(p.from, startedAt)
    const to = Math.min(p.to ?? at, at)
    if (to > from) paused += to - from
  }
  return Math.max(0, Math.floor((at - startedAt - paused) / 1000))
}

/**
 * The live pauses on this device (meta `activity.live:*`). Meta is not in a backup, so the undo of
 * a restore takes them before and puts them back after (`putLiveStates`), or a live activity would
 * come back with its pauses counted as moving time.
 */
export async function liveStates(d: FormaDB = db): Promise<MetaRow[]> {
  return d.meta.where('key').startsWith(activityLiveKey('')).toArray()
}

/** Puts back what `liveStates` took (only for activities that exist again). */
export async function putLiveStates(rows: readonly MetaRow[], d: FormaDB = db): Promise<void> {
  if (!rows.length) return
  await d.transaction('rw', d.activities, d.meta, async () => {
    const ids = new Set((await d.activities.filter((a) => a.endedAt == null).primaryKeys()) as ID[])
    const keep = rows.filter((r) => ids.has(r.key.slice(activityLiveKey('').length)))
    if (keep.length) await d.meta.bulkPut(keep)
  })
}

/** True while the live activity is paused (its last pause is open). */
export const isPaused = (state: LiveActivityState | undefined) => !!state?.pauses.length && state.pauses[state.pauses.length - 1].to == null

/**
 * Starts the phone stopwatch for an activity (source 'phone', endedAt null). A live activity
 * already running is returned instead, so a double tap never creates two. The check runs inside
 * the write transaction.
 */
export async function startActivity(
  args: Pick<Activity, 'type'> & Partial<Pick<Activity, 'variant' | 'mode' | 'label' | 'sessionId'>>,
  d: FormaDB = db,
  now = Date.now(),
): Promise<Activity> {
  return d.transaction('rw', d.activities, d.meta, async () => {
    const existing = await getLiveActivity(d)
    if (existing) return existing
    const a: Activity = {
      ...args,
      id: uid(),
      startedAt: now,
      endedAt: null,
      durationSec: 0,
      source: 'phone',
      createdAt: now,
      updatedAt: now,
    }
    await d.activities.add(a)
    await d.meta.put({ key: activityLiveKey(a.id), value: { pauses: [] } satisfies LiveActivityState, updatedAt: now })
    return a
  })
}

export async function getLiveState(id: ID, d: FormaDB = db): Promise<LiveActivityState> {
  const row = await d.meta.get(activityLiveKey(id))
  return (row?.value as LiveActivityState | undefined) ?? { pauses: [] }
}

/** Pauses the live activity (no-op when it is already paused or not live). */
export async function pauseActivity(id: ID, d: FormaDB = db, now = Date.now()) {
  await d.transaction('rw', d.activities, d.meta, async () => {
    const a = await d.activities.get(id)
    if (!a || a.endedAt != null) return
    const state = await getLiveState(id, d)
    if (isPaused(state)) return
    await d.meta.put({ key: activityLiveKey(id), value: { pauses: [...state.pauses, { from: now, to: null }] }, updatedAt: now })
  })
}

/** Resumes the live activity (no-op when it is not paused). */
export async function resumeActivity(id: ID, d: FormaDB = db, now = Date.now()) {
  await d.transaction('rw', d.activities, d.meta, async () => {
    const a = await d.activities.get(id)
    if (!a || a.endedAt != null) return
    const state = await getLiveState(id, d)
    if (!isPaused(state)) return
    const pauses = state.pauses.map((p, i) => (i === state.pauses.length - 1 ? { ...p, to: now } : p))
    await d.meta.put({ key: activityLiveKey(id), value: { pauses }, updatedAt: now })
  })
}

/**
 * Ends a live activity and saves the log form's values in one write: `endedAt` defaults to `now`
 * and `durationSec` to the moving time (pauses excluded); `values` override both. The pauses row is
 * removed. Also works as a plain update for an activity that is not live. Returns the stored row.
 */
export async function finishActivity(
  id: ID,
  values: Partial<Omit<Activity, 'id' | 'createdAt' | 'source'>> = {},
  d: FormaDB = db,
  now = Date.now(),
): Promise<Activity> {
  return d.transaction('rw', d.activities, d.meta, async () => {
    const a = await d.activities.get(id)
    if (!a) throw new ActivityError('not-found')
    const endedAt = values.endedAt ?? a.endedAt ?? now
    const state = a.endedAt == null ? await getLiveState(id, d) : null
    const durationSec = values.durationSec ?? (state ? liveElapsedSec(a.startedAt, state.pauses, endedAt) : a.durationSec)
    const next = normalizeActivity<Activity>({ ...a, ...values, id, endedAt, durationSec, updatedAt: now })
    await d.activities.put(next)
    await d.meta.delete(activityLiveKey(id))
    return next
  })
}
