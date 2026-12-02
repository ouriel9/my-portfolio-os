import { describe, expect, it } from 'vitest'
import {
  isFreshFinish,
  planAdopt,
  planPush,
  planReconcile,
  pushKey,
  resolveAlertMode,
  type NativeSnapshot,
  type TimerSnapshot,
} from './nativeSync'
import { readClock } from './useRestClock'

const NOW = 1_800_000_000_000
const meta = { label: 'Bench press', next: 'Next: set 3 · 80 kg × 8' }

const idle: TimerSnapshot = { endsAt: null, pausedLeftSec: null, totalSec: 0, meta: null, finishedAt: null, startedAt: null }
const running = (over: Partial<TimerSnapshot> = {}): TimerSnapshot => ({
  endsAt: NOW + 90_000,
  pausedLeftSec: null,
  totalSec: 120,
  meta,
  finishedAt: null,
  startedAt: NOW - 30_000,
  ...over,
})
const native = (over: Partial<NativeSnapshot> = {}): NativeSnapshot => ({
  active: true,
  paused: false,
  endsAt: NOW + 90_000,
  pausedLeftSec: null,
  totalSec: 120,
  sessionId: 7,
  version: 10,
  lastAction: 'plus',
  lastActionSource: 'native',
  finishedAt: null,
  ...over,
})

describe('resolveAlertMode', () => {
  it.each([
    ['standard', true, true, 'standard', true],
    ['standard', true, false, 'sound', false],
    ['standard', false, true, 'vibrate', true],
    ['standard', false, false, 'silent', false],
    ['alarm', true, true, 'alarm', true],
    ['alarm', true, false, 'alarm', false],
    ['alarm', false, true, 'vibrate', true],
    ['alarm', false, false, 'silent', false],
    ['vibrate', true, true, 'vibrate', true],
    ['vibrate', false, true, 'vibrate', true],
    ['vibrate', true, false, 'silent', false],
  ] as const)('%s + sound=%s vibration=%s → %s', (mode, sound, vib, expected, vibrate) => {
    expect(resolveAlertMode(mode, sound, vib)).toEqual({ alertMode: expected, vibrate })
  })
})

describe('planPush', () => {
  it('starts a new rest with the absolute end time', () => {
    const s = running()
    expect(planPush(s, idle, NOW)).toEqual({ kind: 'start', endsAt: s.endsAt, totalSec: 120, meta, pauseAfter: null })
  })

  it('treats a rest with a different startedAt as new even when one was running', () => {
    const prev = running()
    const s = running({ startedAt: NOW, endsAt: NOW + 120_000 })
    expect(planPush(s, prev, NOW).kind).toBe('start')
  })

  it('updates on ±15 within the same rest', () => {
    const prev = running()
    const s = running({ endsAt: prev.endsAt! + 15_000, totalSec: 135 })
    expect(planPush(s, prev, NOW)).toEqual({ kind: 'update', endsAt: s.endsAt, pausedLeftSec: null, totalSec: 135, meta })
  })

  it('pauses and resumes as updates', () => {
    const prev = running()
    const paused = running({ endsAt: null, pausedLeftSec: 90 })
    expect(planPush(paused, prev, NOW)).toMatchObject({ kind: 'update', endsAt: null, pausedLeftSec: 90 })
    const resumed = running({ endsAt: NOW + 90_000 })
    expect(planPush(resumed, paused, NOW)).toMatchObject({ kind: 'update', endsAt: NOW + 90_000, pausedLeftSec: null })
  })

  it('starts a paused rest that native does not know as running + pauseAfter', () => {
    const s = running({ endsAt: null, pausedLeftSec: 40 })
    expect(planPush(s, null, NOW)).toEqual({ kind: 'start', endsAt: NOW + 40_000, totalSec: 120, meta, pauseAfter: 40 })
  })

  it('does not start a rest that is already over', () => {
    expect(planPush(running({ endsAt: NOW + 100 }), null, NOW)).toEqual({ kind: 'none' })
  })

  it('stops without "finished" on skip, with it on a natural finish', () => {
    const prev = running()
    expect(planPush({ ...idle, totalSec: 120 }, prev, NOW)).toEqual({ kind: 'stop', finished: false, finishedAt: null })
    const done = { ...running(), endsAt: null, finishedAt: NOW }
    expect(planPush(done, prev, NOW)).toEqual({ kind: 'stop', finished: true, finishedAt: NOW })
  })

  it('does nothing for an idle → idle change', () => {
    expect(planPush(idle, idle, NOW)).toEqual({ kind: 'none' })
  })

  it('dedupe key ignores fields native does not care about', () => {
    expect(pushKey(running())).toBe(pushKey({ ...running(), finishedAt: 5 }))
    expect(pushKey(running())).not.toBe(pushKey(running({ endsAt: NOW + 1 })))
  })
})

describe('planAdopt', () => {
  it('adopts a native +15 for the known session', () => {
    const r = planAdopt(native({ endsAt: NOW + 105_000, totalSec: 135 }), running(), 9, 7)
    expect(r.patch).toEqual({ endsAt: NOW + 105_000, pausedLeftSec: null, totalSec: 135 })
    expect(r.lastVersion).toBe(10)
  })

  it('adopts a native pause state', () => {
    const r = planAdopt(native({ paused: true, endsAt: null, pausedLeftSec: 50 }), running(), 0, 7)
    expect(r.patch).toEqual({ endsAt: null, pausedLeftSec: 50, totalSec: 120 })
  })

  it('ignores stale versions, JS echoes and other sessions', () => {
    expect(planAdopt(native({ version: 9 }), running(), 9, 7).patch).toBeNull()
    expect(planAdopt(native({ lastActionSource: 'js' }), running(), 0, 7).patch).toBeNull()
    expect(planAdopt(native({ sessionId: 6 }), running(), 0, 7).patch).toBeNull()
    expect(planAdopt(native(), running(), 0, null).patch).toBeNull()
    // …but the version is still consumed
    expect(planAdopt(native({ sessionId: 6 }), running(), 0, 7).lastVersion).toBe(10)
  })

  it('finishes with the native finish time and keeps meta (for "rest over")', () => {
    const cur = running()
    const r = planAdopt(native({ active: false, lastAction: 'finished', finishedAt: cur.endsAt! + 1000 }), cur, 0, 7)
    expect(r.patch).toEqual({ endsAt: null, pausedLeftSec: null, finishedAt: cur.endsAt! + 1000 })
    expect(r.lateBySec).toBeNull()
  })

  it('reports a late alert (battery tip evidence)', () => {
    const cur = running()
    const r = planAdopt(native({ active: false, lastAction: 'finished', finishedAt: cur.endsAt! + 45_000 }), cur, 0, 7)
    expect(r.lateBySec).toBe(45)
  })

  it('clears the rest on native skip or minus-past-zero', () => {
    for (const lastAction of ['skip', 'minus']) {
      const r = planAdopt(native({ active: false, lastAction }), running(), 0, 7)
      expect(r.patch).toEqual({ endsAt: null, pausedLeftSec: null, meta: null })
    }
  })

  it('does nothing when the store has already finished on its own', () => {
    expect(planAdopt(native({ active: false, lastAction: 'finished' }), idle, 0, 7).patch).toBeNull()
  })
})

describe('planReconcile', () => {
  it('re-arms native after a reboot / force-stop', () => {
    expect(planReconcile(native({ active: false }), running(), 7)).toBe('start')
    expect(planReconcile(native(), running(), 6)).toBe('start') // native has another rest
  })
  it('stops a native rest the store no longer has', () => {
    expect(planReconcile(native(), idle, 7)).toBe('stop-native')
  })
  it('updates drifted values of the same rest', () => {
    expect(planReconcile(native({ endsAt: NOW + 80_000 }), running(), 7)).toBe('update')
  })
  it('is quiet when both agree', () => {
    expect(planReconcile(native(), running(), 7)).toBe('none')
    expect(planReconcile(native({ active: false }), idle, 7)).toBe('none')
  })
})

describe('isFreshFinish / readClock', () => {
  it('only treats a finish < 3 s old as fresh (no replay on resume)', () => {
    expect(isFreshFinish(NOW - 500, NOW)).toBe(true)
    expect(isFreshFinish(NOW - 3000, NOW)).toBe(false)
    expect(isFreshFinish(null, NOW)).toBe(false)
  })

  it('shows ceil seconds and the remaining share', () => {
    const c = readClock({ endsAt: NOW + 89_400, pausedLeftSec: null, totalSec: 120, meta, finishedAt: null }, NOW)
    expect(c.remainingSec).toBe(90)
    expect(c.fraction).toBeCloseTo(0.745, 3)
    expect(readClock({ endsAt: NOW + 200, pausedLeftSec: null, totalSec: 60, meta, finishedAt: null }, NOW).remainingSec).toBe(1)
    expect(readClock({ endsAt: NOW - 5, pausedLeftSec: null, totalSec: 60, meta, finishedAt: null }, NOW).remainingSec).toBe(0)
    const p = readClock({ endsAt: null, pausedLeftSec: 30, totalSec: 60, meta, finishedAt: null }, NOW)
    expect(p).toMatchObject({ paused: true, running: false, active: true, remainingSec: 30, fraction: 0.5 })
  })
})
