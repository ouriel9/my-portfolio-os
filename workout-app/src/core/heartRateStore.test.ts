import { describe, expect, it } from 'vitest'
import { FormaDB } from './db'
import { assertSeriesOk, deleteHeartRate, getHeartRate, getHeartRateSegment, HeartRateError, nextWatchSegment, putHeartRate } from './heartRateStore'

let i = 0
const fresh = () => new FormaDB(`hr-${i++}`)

describe('heart-rate series storage', () => {
  it('put / get by owner, ordered by segment; one row per (owner, segment)', async () => {
    const d = fresh()
    await putHeartRate({ ownerId: 's1', owner: 'session', segment: 2, source: 'watch', t0: 2000, stepSec: 1, bpm: [130] }, d, 5)
    await putHeartRate({ ownerId: 's1', owner: 'session', segment: 0, source: 'health-connect', t0: 0, stepSec: 1, bpm: [90, 0, 95] }, d, 5)
    await putHeartRate({ ownerId: 's1', owner: 'session', segment: 1, source: 'watch', t0: 1000, stepSec: 1, bpm: [120] }, d, 5)
    await putHeartRate({ ownerId: 'a1', owner: 'activity', segment: 0, source: 'fit', t0: 0, stepSec: 1, bpm: [150] }, d, 5)
    // Replacing segment 1 keeps one row.
    await putHeartRate({ ownerId: 's1', owner: 'session', segment: 1, source: 'watch', t0: 1000, stepSec: 1, bpm: [120, 121] }, d, 6)
    const rows = await getHeartRate('s1', d)
    expect(rows.map((r) => r.segment)).toEqual([0, 1, 2])
    expect(rows[1]).toMatchObject({ bpm: [120, 121], updatedAt: 6 })
    expect((await getHeartRateSegment('a1', 0, d))?.bpm).toEqual([150])
    expect(await getHeartRateSegment('a1', 1, d)).toBeUndefined()
    expect(await nextWatchSegment('s1', d)).toBe(3)
    expect(await nextWatchSegment('a1', d)).toBe(1) // segment 0 is never a watch segment
    expect(await nextWatchSegment('none', d)).toBe(1)

    const removed = await deleteHeartRate('s1', d)
    expect(removed).toHaveLength(3)
    expect(await getHeartRate('s1', d)).toEqual([])
    expect(await getHeartRate('a1', d)).toHaveLength(1)
    d.close()
  })

  it('segment 0 is never a watch series, and a bad step or segment is refused', async () => {
    const d = fresh()
    await expect(putHeartRate({ ownerId: 's', owner: 'session', segment: 0, source: 'watch', t0: 0, stepSec: 1, bpm: [] }, d)).rejects.toBeInstanceOf(HeartRateError)
    expect(() => assertSeriesOk({ segment: -1, source: 'fit', stepSec: 1, bpm: [] })).toThrow(HeartRateError)
    expect(() => assertSeriesOk({ segment: 1.5, source: 'watch', stepSec: 1, bpm: [] })).toThrow(HeartRateError)
    expect(() => assertSeriesOk({ segment: 1, source: 'watch', stepSec: 0, bpm: [] })).toThrow(HeartRateError)
    expect(() => assertSeriesOk({ segment: 1, source: 'watch', stepSec: 1, bpm: [] })).not.toThrow()
    expect(await d.heartRate.count()).toBe(0)
    d.close()
  })
})
