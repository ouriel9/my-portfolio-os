import { afterEach, describe, expect, it, vi } from 'vitest'
import { db } from '@/core/db'
import { getWorkoutSession, setWorkoutSession, webWorkoutSession, type WorkoutSessionBridge } from '@/native/workoutSession'
import { stopStaleWorkoutSession } from './nativeSession'

const fakeBridge = () => {
  const stop = vi.fn(async () => undefined)
  const bridge: WorkoutSessionBridge = { ...webWorkoutSession, available: true, stop }
  return { bridge, stop }
}

afterEach(async () => {
  setWorkoutSession(webWorkoutSession)
  await db.sessions.clear()
})

describe('stopStaleWorkoutSession', () => {
  it('stops the native session when no workout is open', async () => {
    const { bridge, stop } = fakeBridge()
    setWorkoutSession(bridge)
    expect(await stopStaleWorkoutSession()).toBe(true)
    expect(stop).toHaveBeenCalledTimes(1)
  })

  it('leaves it running while a workout is open', async () => {
    const { bridge, stop } = fakeBridge()
    setWorkoutSession(bridge)
    await db.sessions.put({ id: 'live', programId: null, title: 'A', startedAt: Date.now(), endedAt: null, exercises: [] })
    expect(await stopStaleWorkoutSession()).toBe(false)
    expect(stop).not.toHaveBeenCalled()
  })

  it('does nothing on the web', async () => {
    expect(getWorkoutSession().available).toBe(false)
    expect(await stopStaleWorkoutSession()).toBe(false)
  })
})
