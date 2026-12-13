/**
 * v3 (b): storage of heart-rate series (table `heartRate`, key [ownerId+segment]; V3-SPEC X3, X17,
 * §4.1). One 1 Hz series per (owner, segment); the owner is a session or an activity, which share
 * one id space. Segment 0 is an imported or backfilled series (never 'watch'); watch segments
 * start at 1. The pure maths (merge, anchor, stats, zones, resample) is phase 2b's `@/core/heartRate`.
 */
import { db, type FormaDB } from './db'
import type { HeartRateSeries, ID } from './types'

/**
 * The owner id a queued import record's heart rate waits under (W3-A16): the review inbox keeps the
 * record's numbers only, never its 1 Hz series. Not an activity or a session, so a backup leaves it out.
 */
export const PENDING_PREFIX = 'pending:'
export const pendingOwner = (key: string): ID => `${PENDING_PREFIX}${key}`
export const isPendingOwner = (ownerId: ID) => ownerId.startsWith(PENDING_PREFIX)

/** Segment 0: an imported or backfilled series of a session or activity (X17). */
export const IMPORTED_SEGMENT = 0

export class HeartRateError extends Error {
  constructor(public code: 'watch-segment-0' | 'bad-series') {
    super(code)
  }
}

/** Throws when a series breaks the table's rules (segment 0 from the watch, a bad step or segment). */
export function assertSeriesOk(s: Pick<HeartRateSeries, 'segment' | 'source' | 'stepSec' | 'bpm'>) {
  if (s.segment === IMPORTED_SEGMENT && s.source === 'watch') throw new HeartRateError('watch-segment-0')
  if (!Number.isInteger(s.segment) || s.segment < 0 || !(s.stepSec > 0) || !Array.isArray(s.bpm)) throw new HeartRateError('bad-series')
}

/** Stores (or replaces) one series, stamping `updatedAt`. Returns the stored row. */
export async function putHeartRate(
  series: Omit<HeartRateSeries, 'updatedAt'> & { updatedAt?: number },
  d: FormaDB = db,
  now = Date.now(),
): Promise<HeartRateSeries> {
  assertSeriesOk(series)
  const row: HeartRateSeries = { ...series, updatedAt: now }
  await d.heartRate.put(row)
  return row
}

/** Every series of an owner, by segment (0 = imported first, then the watch segments). */
export async function getHeartRate(ownerId: ID, d: FormaDB = db): Promise<HeartRateSeries[]> {
  const rows = await d.heartRate.where('ownerId').equals(ownerId).toArray()
  return rows.sort((a, b) => a.segment - b.segment)
}

export async function getHeartRateSegment(ownerId: ID, segment: number, d: FormaDB = db): Promise<HeartRateSeries | undefined> {
  return d.heartRate.get([ownerId, segment])
}

/**
 * Two imported 1 Hz series of one owner as one (tennis on the watch, design §5.6): a match recorded in
 * two parts has a Health Connect record (or FIT file) per part, and the second must not erase the
 * first. The span covers both; a second takes the incoming reading where it has one, else keeps the
 * stored one. A FIT series is never overwritten by Health Connect readings, only filled.
 */
export function mergeImportedSeries(
  current: Pick<HeartRateSeries, 't0' | 'stepSec' | 'bpm' | 'source'> | undefined,
  incoming: { t0: number; bpm: readonly number[]; source: HeartRateSeries['source'] },
): { t0: number; bpm: number[]; source: HeartRateSeries['source'] } {
  if (!current || !current.bpm.length || current.stepSec !== 1) return { t0: incoming.t0, bpm: [...incoming.bpm], source: incoming.source }
  const t0 = Math.min(current.t0, incoming.t0)
  const end = Math.max(current.t0 + current.bpm.length * 1000, incoming.t0 + incoming.bpm.length * 1000)
  const out = new Array<number>(Math.max(1, Math.ceil((end - t0) / 1000))).fill(0)
  const paint = (t: number, bpm: readonly number[], onlyGaps: boolean) => {
    const at = Math.round((t - t0) / 1000)
    bpm.forEach((v, i) => {
      if (v > 0 && (!onlyGaps || !(out[at + i] > 0))) out[at + i] = v
    })
  }
  const fitFirst = current.source === 'fit' && incoming.source !== 'fit'
  paint(current.t0, current.bpm, false)
  paint(incoming.t0, incoming.bpm, fitFirst)
  return { t0, bpm: out, source: current.source === 'fit' || incoming.source === 'fit' ? 'fit' : incoming.source }
}

/** Merges an imported series into an owner's segment 0 (`mergeImportedSeries`). False when it has no reading. */
export async function mergeImportedHeartRate(
  ownerId: ID,
  owner: HeartRateSeries['owner'],
  incoming: { t0: number; bpm: readonly number[]; source: HeartRateSeries['source'] },
  d: FormaDB = db,
  now = Date.now(),
): Promise<boolean> {
  if (!incoming.bpm.some((x) => x > 0) || incoming.source === 'watch') return false
  const current = await getHeartRateSegment(ownerId, IMPORTED_SEGMENT, d)
  const merged = mergeImportedSeries(current, incoming)
  await putHeartRate({ ownerId, owner, segment: IMPORTED_SEGMENT, source: merged.source, t0: merged.t0, stepSec: 1, bpm: merged.bpm }, d, now)
  return true
}

/** The next watch segment of an owner: 1, or one past the highest stored watch segment. */
export async function nextWatchSegment(ownerId: ID, d: FormaDB = db): Promise<number> {
  const rows = await d.heartRate.where('ownerId').equals(ownerId).toArray()
  return rows.reduce((n, r) => (r.segment >= n ? r.segment + 1 : n), 1)
}

/** Deletes every series of an owner. Returns them, so an undo can put them back (`d.heartRate.bulkPut`). */
export async function deleteHeartRate(ownerId: ID, d: FormaDB = db): Promise<HeartRateSeries[]> {
  return d.transaction('rw', d.heartRate, async () => {
    const rows = await d.heartRate.where('ownerId').equals(ownerId).toArray()
    await d.heartRate.where('ownerId').equals(ownerId).delete()
    return rows
  })
}
