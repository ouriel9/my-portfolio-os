/**
 * The Health Connect bridge (V3-SPEC §7.5) through a stand-in plugin: the resting heart-rate read is
 * one of the reads asked for and reported granted, and `readDetails` passes Garmin's resting heart
 * rate on only when it is a number.
 */
import { afterEach, describe, expect, it } from 'vitest'
import { getHealthConnect, HC_READS, type HealthConnectApi, webHealthConnect } from './healthConnect'

const stand = (details: unknown, granted: unknown[]): HealthConnectApi => ({
  ...webHealthConnect,
  getStatus: async () => ({ sdk: 'available', granted }) as never,
  readDetails: async () => details as never,
})

afterEach(() => {
  delete window.__spotterHealthConnect
})

describe('Health Connect bridge', () => {
  it('asks for the resting heart-rate read and reports it granted', async () => {
    expect(HC_READS).toContain('restingHeartRate')
    window.__spotterHealthConnect = stand({}, ['exercise', 'restingHeartRate', 'steps'])
    expect((await getHealthConnect().getStatus()).granted).toEqual(['exercise', 'restingHeartRate'])
  })

  it('readDetails: the resting heart rate when it is a number, nothing otherwise', async () => {
    window.__spotterHealthConnect = stand({ hr: { t: [1, 2], bpm: [120] }, restingBpm: 52 }, [])
    expect(await getHealthConnect().readDetails({ start: 0, end: 1 })).toEqual({ hr: { t: [1], bpm: [120] }, restingBpm: 52 })
    window.__spotterHealthConnect = stand({ hr: { t: [], bpm: [] }, restingBpm: '52' }, [])
    expect(await getHealthConnect().readDetails({ start: 0, end: 1 })).toEqual({ hr: { t: [], bpm: [] } })
  })
})
