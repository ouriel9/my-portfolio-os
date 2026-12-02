import { beforeEach, describe, expect, it } from 'vitest'
import { FormaDB } from '@/core/db'
import { removeSet } from '@/core/repo'
import type { Session, WorkoutSet } from '@/core/types'
import { addPastSet, moveSession, restoreSession, restoreSet, setSessionDuration, snapshotSession } from './data'

let d: FormaDB
const T0 = new Date(2026, 10, 20, 18, 0).getTime()

const session: Session = {
  id: 's1',
  title: 'A',
  startedAt: T0,
  endedAt: T0 + 60 * 60_000,
  exercises: [{ id: 'se1', exerciseId: 'bench', repMin: 6, repMax: 10, restSec: 120 }],
}
const mk = (i: number, kg: number, reps: number): WorkoutSet => ({
  id: `x${i}`,
  sessionId: 's1',
  sessionExerciseId: 'se1',
  exerciseId: 'bench',
  index: i,
  kind: 'normal',
  weightKg: kg,
  reps,
  rpe: null,
  done: true,
  completedAt: T0 + (i + 1) * 180_000,
  createdAt: T0,
})

beforeEach(async () => {
  d = new FormaDB(`test-${Math.random()}`)
  await d.sessions.put(session)
  await d.sets.bulkPut([mk(0, 60, 8), mk(1, 60, 8), mk(2, 62.5, 6)])
})

const ordered = async () => (await d.sets.where('sessionExerciseId').equals('se1').toArray()).sort((a, b) => a.index - b.index)

describe('history writes', () => {
  it('addPastSet appends a done copy of the last set after it', async () => {
    const s = await addPastSet('s1', 'se1', d)
    expect(s).toMatchObject({ index: 3, weightKg: 62.5, reps: 6, done: true })
    expect(s!.completedAt).toBeGreaterThan(mk(2, 0, 0).completedAt)
  })

  it('restoreSet puts a deleted set back at its old index', async () => {
    const snap = (await d.sets.get('x1'))!
    await removeSet('x1', d)
    expect((await ordered()).map((x) => x.id)).toEqual(['x0', 'x2'])
    await restoreSet(snap, d)
    const after = await ordered()
    expect(after.map((x) => x.id)).toEqual(['x0', 'x1', 'x2'])
    expect(after.map((x) => x.index)).toEqual([0, 1, 2])
  })

  it('moveSession shifts the session and every set by the same offset', async () => {
    const day = 864e5
    await moveSession('s1', T0 - 2 * day, d)
    const s = (await d.sessions.get('s1'))!
    expect(s.startedAt).toBe(T0 - 2 * day)
    expect(s.endedAt! - s.startedAt).toBe(60 * 60_000)
    expect((await ordered())[0].completedAt).toBe(mk(0, 0, 0).completedAt - 2 * day)
  })

  it('setSessionDuration moves the end time', async () => {
    await setSessionDuration('s1', 75, d)
    expect((await d.sessions.get('s1'))!.endedAt).toBe(T0 + 75 * 60_000)
  })

  it('snapshot + restoreSession undoes a delete', async () => {
    const snap = (await snapshotSession('s1', d))!
    await d.sets.where('sessionId').equals('s1').delete()
    await d.sessions.delete('s1')
    await restoreSession(snap.session, snap.sets, d)
    expect(await d.sessions.get('s1')).toBeTruthy()
    expect(await d.sets.where('sessionId').equals('s1').count()).toBe(3)
  })
})
