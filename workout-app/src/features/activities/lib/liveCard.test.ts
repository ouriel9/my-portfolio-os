import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { finishActivity, getLiveState, pauseActivity, startActivity } from '@/core/activities'
import { FormaDB } from '@/core/db'
import type { Activity } from '@/core/types'
import { applyLiveCommands, cardType, liveCardArgs, pausedParts } from './liveCard'

const T = 1_700_000_000_000
const MIN = 60_000
let n = 0
let d: FormaDB

beforeEach(async () => {
  d = new FormaDB(`live-card-${n++}`)
  await d.open()
})
afterEach(() => d.close())

const past = (type: Activity['type'], min: number, i: number) => ({ type, startedAt: T - (i + 1) * 86_400_000, endedAt: T - (i + 1) * 86_400_000 + min * MIN, durationSec: min * 60 })

describe('the card', () => {
  it('glyph keys', () => {
    expect(['run', 'treadmill', 'tennis', 'jump-rope', 'other', 'padel'].map(cardType)).toEqual(['run', 'treadmill', 'tennis', 'jumprope', 'other', 'other'])
  })

  it('paused time before the open pause, and its start', () => {
    expect(pausedParts({ pauses: [] })).toEqual({ pausedMs: 0, pausedAt: null })
    expect(pausedParts({ pauses: [{ from: 10, to: 40 }, { from: 100, to: null }] })).toEqual({ pausedMs: 30, pausedAt: 100 })
    expect(pausedParts({ pauses: [{ from: 10, to: 40 }] })).toEqual({ pausedMs: 30, pausedAt: null })
  })

  it('label with the variant and mode, and "Still going?" from the median of past ones', () => {
    const a: Activity = { id: 'a', type: 'tennis', variant: 'doubles', mode: 'match', startedAt: T, endedAt: null, durationSec: 0, source: 'phone', createdAt: T, updatedAt: T }
    const history = [past('tennis', 80, 0), past('tennis', 90, 1), past('tennis', 100, 2), { ...a }]
    const args = liveCardArgs(a, { pauses: [] }, history, 'he', 'card')
    expect(args).toMatchObject({ sid: 'a', type: 'tennis', startedAt: T, pausedMs: 0, pausedAt: null, checkAt: T + 135 * MIN, locale: 'he', notificationStyle: 'card' })
    expect(args.label).toMatch(/^טניס · /)
    expect(liveCardArgs(a, undefined, [], 'en').checkAt).toBe(T + 300 * MIN)
  })
})

describe('applyLiveCommands', () => {
  it('pauses and resumes at the time pressed; repeats and finished activities change nothing', async () => {
    const a = await startActivity({ type: 'run' }, d, T)
    const changed = await applyLiveCommands(
      [
        { sid: a.id, c: 'pause', at: T + 10 * MIN },
        { sid: a.id, c: 'pause', at: T + 11 * MIN },
        { sid: a.id, c: 'resume', at: T + 12 * MIN },
        { sid: 'gone', c: 'pause', at: T },
      ],
      d,
      T + 20 * MIN,
    )
    expect(changed).toBe(2)
    expect((await getLiveState(a.id, d)).pauses).toEqual([{ from: T + 10 * MIN, to: T + 12 * MIN }])
    await finishActivity(a.id, {}, d, T + 30 * MIN)
    expect(await applyLiveCommands([{ sid: a.id, c: 'pause', at: T + 31 * MIN }], d, T + 40 * MIN)).toBe(0)
  })

  it('a press dated before the start or after now is clamped; a resume never ends a pause before it began', async () => {
    const a = await startActivity({ type: 'tennis' }, d, T)
    await applyLiveCommands([{ sid: a.id, c: 'pause', at: T - MIN }], d, T + MIN)
    expect((await getLiveState(a.id, d)).pauses).toEqual([{ from: T, to: null }])
    await applyLiveCommands([{ sid: a.id, c: 'resume', at: T - 5 * MIN }], d, T + MIN)
    expect((await getLiveState(a.id, d)).pauses).toEqual([{ from: T, to: T }])
    await pauseActivity(a.id, d, T + 2 * MIN)
    await applyLiveCommands([{ sid: a.id, c: 'resume', at: T + 99 * MIN }], d, T + 3 * MIN)
    expect((await getLiveState(a.id, d)).pauses.at(-1)).toEqual({ from: T + 2 * MIN, to: T + 3 * MIN })
  })
})
