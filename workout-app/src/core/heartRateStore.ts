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
