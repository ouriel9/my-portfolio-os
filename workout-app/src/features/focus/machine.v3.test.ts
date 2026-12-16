/**
 * v3 reducer (V3-WORKOUT-UX §2.5–2.7, AC-U1 and AC-U2): LOG, SET_NEXT, set start times, the
 * guards, id-checked commands and undo that resumes the old rest. The v2 TAP behaviour stays
 * covered by machine.test.ts.
 */
import { describe, expect, it } from 'vitest'
import type { SessionExercise, WorkoutSet } from '@/core/types'
import {
  EARLY_SET_EST_SEC,
  LOG_GUARD_MS,
  SET_GUARD_MS,
  SET_WINDOW_MAX_SEC,
  START_GUARD_MS,
  UNDO_GUARD_MS,
  buildPlan,
  focusReducer,
  goValues,
  initFocusState,
  nativeToEvent,
  setStartAt,
  type FocusEffect,
  type FocusEvent,
  type FocusPlan,
  type FocusState,
  type LogSource,
  type NativeCommand,
} from './machine'
import { parseCommands } from '@/native/workoutSession.android'

const T0 = 2_000_000_000
const se = (id: string, restSec: number, group: string | null = null): SessionExercise => ({ id, exerciseId: id, repMin: 8, repMax: 12, restSec, supersetGroup: group })
const row = (id: string, seId: string, index: number): WorkoutSet => ({
  id,
  sessionId: 's',
  sessionExerciseId: seId,
  exerciseId: seId,
  index,
  kind: 'normal',
  weightKg: null,
  reps: null,
  done: false,
  completedAt: 0,
  createdAt: 0,
})

/** bench: b1, b2, b3 (80 × 8, rest 120 s); curl: c1 (12 × 10, rest 90 s); plank: p1 (45 s hold). */
const plan: FocusPlan = buildPlan({
  session: { id: 's', startedAt: T0 - 60_000, title: 'A', exercises: [se('bench', 120), se('curl', 90), se('plank', 60)] },
  sets: [row('b1', 'bench', 0), row('b2', 'bench', 1), row('b3', 'bench', 2), row('c1', 'curl', 0), row('p1', 'plank', 0)],
  exercise: (id) => ({ name: { he: id, en: id, fr: id }, logType: id === 'plank' ? 'duration' : 'weight_reps' }),
  ghosts: {
    b1: { weightKg: 80, reps: 8, durationSec: null },
    b2: { weightKg: 80, reps: 8, durationSec: null },
    b3: { weightKg: 80, reps: 8, durationSec: null },
    c1: { weightKg: 12, reps: 10, durationSec: null },
    p1: { weightKg: null, reps: null, durationSec: 45 },
  },
})

const run = (s: FocusState, ...events: FocusEvent[]) => {
  const effects: FocusEffect[] = []
  for (const ev of events) {
    const r = focusReducer(plan, s, ev)
    s = r.state
    effects.push(...r.effects)
  }
  return { state: s, effects }
}
const logSets = (effects: FocusEffect[]) => effects.filter((e): e is Extract<FocusEffect, { type: 'logSet' }> => e.type === 'logSet')
const LOG = (at: number, setId?: string, more: { reps?: number; source?: 'app' | 'notification' | 'watch' | 'media' } = {}): FocusEvent => ({ type: 'LOG', at, setId, ...more })

/** b1 logged by LOG from ready at T0 + 40 s: rest before b2 until T0 + 160 s. */
const afterB1 = () => run(initFocusState(plan, T0), LOG(T0 + 40_000, 'b1')).state

describe('LOG (AC-U1)', () => {
  it('from ready: starts and logs in one step, starts the next rest, one undo entry', () => {
    const s0 = initFocusState(plan, T0)
    const { state, effects } = run(s0, LOG(T0 + 40_000, 'b1', { source: 'notification' }))
    expect(effects).toEqual([
      { type: 'logSet', setId: 'b1', values: { weightKg: 80, reps: 8, durationSec: null }, completedAt: T0 + 40_000, startedAt: T0 },
      { type: 'startRest', seconds: 120, endsAt: T0 + 160_000, setId: 'b2' },
    ])
    expect(state.cursor).toMatchObject({ phase: 'rest', setId: 'b2', restEndsAt: T0 + 160_000, restSec: 120, logged: { setId: 'b1' } })
    expect(state.status.b1).toBe('done')
    expect(state.history).toHaveLength(1)
    expect(state.history[0]).toMatchObject({ logged: ['b1'], at: T0 + 40_000, source: 'notification' })
    expect(state.lastLogAt).toBe(T0 + 40_000)
  })

  it('startedAt follows §2.7: working start; GO time bounded by 90 s; a cut rest bounded by 45 s', () => {
    // explicitly started (TAP → working), then LOG ends it: the working start, exactly
    const w = run(initFocusState(plan, T0), { type: 'TAP', at: T0 + 5_000 }, LOG(T0 + 50_000, 'b1'))
    expect(logSets(w.effects)[0].startedAt).toBe(T0 + 5_000)
    // ready long ago: at − 90 s
    const late = run(initFocusState(plan, T0), LOG(T0 + 300_000, 'b1'))
    expect(logSets(late.effects)[0].startedAt).toBe(T0 + 300_000 - SET_WINDOW_MAX_SEC * 1000)
    // a rest that is over: the rest end (GO) when within 90 s
    const go = run(afterB1(), LOG(T0 + 200_000, 'b2'))
    expect(logSets(go.effects)[0].startedAt).toBe(T0 + 160_000)
    // the rest cut short: at − 45 s, not before the rest began
    const cut = run(afterB1(), LOG(T0 + 100_000, 'b2'))
    expect(logSets(cut.effects)[0].startedAt).toBe(T0 + 100_000 - EARLY_SET_EST_SEC * 1000)
    const quick = run(afterB1(), LOG(T0 + 60_000, 'b2'))
    expect(logSets(quick.effects)[0].startedAt).toBe(T0 + 40_000)
    expect(quick.effects[0]).toEqual({ type: 'stopRest' }) // the rest is stopped first
    expect(setStartAt({ cursor: { ...afterB1().cursor } }, T0 + 30_000)).toBeLessThanOrEqual(T0 + 30_000) // never after `at`
  })

  it('within 2 s of the last log does nothing; 2 s later it logs', () => {
    const s = afterB1()
    expect(run(s, LOG(T0 + 40_000 + LOG_GUARD_MS - 1, 'b2')).state).toBe(s)
    expect(logSets(run(s, LOG(T0 + 40_000 + LOG_GUARD_MS, 'b2')).effects)).toHaveLength(1)
  })

  it("a LOG with the previous set's id 6 s later does nothing (a stale surface)", () => {
    const s = afterB1()
    const r = run(s, LOG(T0 + 46_000, 'b1'))
    expect(r.state).toBe(s)
    expect(r.effects).toEqual([])
    expect(run(s, LOG(T0 + 46_000, 'c1')).state).toBe(s) // a set further on: also not this one
  })

  it('a LOG once done does nothing', () => {
    const done = run(initFocusState(plan, T0), { type: 'FINISH', at: T0 + 1_000 }).state
    expect(run(done, LOG(T0 + 10_000)).state).toBe(done)
  })

  it('reps override the planned reps', () => {
    expect(logSets(run(initFocusState(plan, T0), LOG(T0 + 40_000, 'b1', { reps: 6 })).effects)[0].values).toEqual({ weightKg: 80, reps: 6, durationSec: null })
    // in working too
    const w = run(initFocusState(plan, T0), { type: 'TAP', at: T0 }, LOG(T0 + 30_000, 'b1', { reps: 11 }))
    expect(logSets(w.effects)[0].values.reps).toBe(11)
  })

  it('correcting the logged reps in rest to 7, then LOG: the next set logs its planned 8', () => {
    const r = run(afterB1(), { type: 'SET_REPS', reps: 7, at: T0 + 45_000 }, LOG(T0 + 100_000, 'b2'))
    expect(r.effects[0]).toEqual({ type: 'updateSet', setId: 'b1', values: { reps: 7 } })
    expect(logSets(r.effects)).toEqual([expect.objectContaining({ setId: 'b2', values: { weightKg: 80, reps: 8, durationSec: null } })])
  })

  it('a LOG on a timed set starts the hold exactly like TAP', () => {
    const atPlank = run(initFocusState(plan, T0), { type: 'JUMP_TO', exerciseIndex: 2, at: T0 + 1_000 }).state
    const viaLog = focusReducer(plan, atPlank, LOG(T0 + 5_000, 'p1'))
    const viaTap = focusReducer(plan, atPlank, { type: 'TAP', at: T0 + 5_000 })
    expect(viaLog).toEqual(viaTap)
    expect(viaLog.state.cursor.phase).toBe('working')
    // row 3b: the second press of a bouncy double tap does not end the hold at once
    expect(focusReducer(plan, viaLog.state, LOG(T0 + 5_000 + LOG_GUARD_MS - 1, 'p1')).state).toBe(viaLog.state)
    const ended = focusReducer(plan, viaLog.state, LOG(T0 + 50_000, 'p1'))
    expect(logSets(ended.effects)[0]).toMatchObject({ setId: 'p1', values: { durationSec: 45 }, startedAt: T0 + 5_000 })
  })
})

describe('3.0.1: start, then done, from the app and the card (§2.5, §2.6)', () => {
  const TAP = (at: number, setId?: string, source?: LogSource): FocusEvent => ({ type: 'TAP', at, setId, source })

  it('start, then done after the 3 s set guard, logs exactly one set; done inside the guard does nothing', () => {
    for (const source of ['app', 'notification'] as const) {
      const started = run(initFocusState(plan, T0), TAP(T0 + 10_000, 'b1', source)).state
      expect(started.cursor).toMatchObject({ phase: 'working', setId: 'b1', phaseStartedAt: T0 + 10_000 })
      expect(run(started, LOG(T0 + 10_000 + SET_GUARD_MS - 1, 'b1', { source })).state).toBe(started)
      expect(run(started, TAP(T0 + 10_000 + SET_GUARD_MS - 1, 'b1', source)).state).toBe(started)
      const done = run(started, LOG(T0 + 10_000 + SET_GUARD_MS, 'b1', { source }))
      expect(logSets(done.effects)).toEqual([expect.objectContaining({ setId: 'b1', startedAt: T0 + 10_000, completedAt: T0 + 10_000 + SET_GUARD_MS })])
      expect(done.state.cursor).toMatchObject({ phase: 'rest', setId: 'b2' })
      expect(done.state.history.at(-1)).toMatchObject({ logged: ['b1'], source })
    }
  })

  it('a start within 2 s of a log does nothing; at 2 s it ends the rest and starts the next set', () => {
    const s = afterB1()
    for (const source of ['app', 'notification'] as const) {
      expect(run(s, TAP(T0 + 40_000 + START_GUARD_MS - 1, 'b2', source)).state).toBe(s)
      const r = run(s, TAP(T0 + 40_000 + START_GUARD_MS, 'b2', source))
      expect(r.state.cursor).toMatchObject({ phase: 'working', setId: 'b2', phaseStartedAt: T0 + 40_000 + START_GUARD_MS })
      expect(r.effects).toContainEqual({ type: 'stopRest' })
      expect(logSets(r.effects)).toHaveLength(0)
    }
  })

  it('a double tap 300 ms apart logs nothing: start then done, and done then the next start', () => {
    const r = run(initFocusState(plan, T0), TAP(T0 + 10_000, 'b1', 'app'), LOG(T0 + 10_300, 'b1', { source: 'app' }))
    expect(logSets(r.effects)).toHaveLength(0)
    expect(r.state.cursor).toMatchObject({ phase: 'working', setId: 'b1' })
    const d = run(r.state, LOG(T0 + 20_000, 'b1', { source: 'app' }), TAP(T0 + 20_300, 'b2', 'app'))
    expect(logSets(d.effects)).toHaveLength(1)
    expect(d.state.cursor).toMatchObject({ phase: 'rest', setId: 'b2' })
  })

  it('the watch and the music buttons are exempt: one-press LOG from REST and GO, LOG 2 s into a set, LAP right after a log', () => {
    const s = afterB1()
    // The menu's "already done" (D38) from REST (rest still running) and from GO (the rest is over): start and log in one press.
    expect(logSets(run(s, LOG(T0 + 40_000 + LOG_GUARD_MS, 'b2', { source: 'watch' })).effects)).toHaveLength(1)
    expect(logSets(run(s, LOG(T0 + 200_000, 'b2', { source: 'watch' })).effects)).toHaveLength(1)
    // A set started on the phone is logged by the watch after LOG_GUARD_MS, not the set guard.
    const started = run(initFocusState(plan, T0), TAP(T0 + 10_000, 'b1', 'app')).state
    expect(logSets(run(started, LOG(T0 + 10_000 + LOG_GUARD_MS, 'b1', { source: 'watch' })).effects)).toHaveLength(1)
    expect(logSets(run(started, LOG(T0 + 10_000 + LOG_GUARD_MS, 'b1', { source: 'media' })).effects)).toHaveLength(1)
    // The watch's LAP (start) half a second after a log starts the next set.
    expect(run(s, TAP(T0 + 40_500, 'b2', 'watch')).state.cursor.phase).toBe('working')
  })

  it('a start naming another set does nothing; the v2 TAP without a source is unguarded', () => {
    const s = afterB1()
    expect(run(s, TAP(T0 + 50_000, 'b1', 'app')).state).toBe(s)
    expect(run(s, TAP(T0 + 40_500)).state.cursor.phase).toBe('working')
  })
})

describe('D38, watch sync v4: wg, the start entry, Cancel set and End rest by set (design §5.4–5.5)', () => {
  const TAP = (at: number, setId?: string, source?: LogSource, wg?: 1): FocusEvent => ({ type: 'TAP', at, setId, source, ...(wg ? { wg } : {}) })
  const W = { source: 'watch' as const, wg: 1 as const }

  it('a start records the set it started in its undo entry; a log records none', () => {
    const started = run(afterB1(), TAP(T0 + 50_000, 'b2', 'watch')).state
    expect(started.history.at(-1)).toMatchObject({ logged: [], start: 'b2', at: T0 + 50_000 })
    const logged = run(started, LOG(T0 + 90_000, 'b2', { source: 'watch' })).state
    expect(logged.history.at(-1)).toMatchObject({ logged: ['b2'] })
    expect(logged.history.at(-1)).not.toHaveProperty('start')
    // A LOG on a timed set starts its hold through TAP: a start entry too.
    const hold = run(initFocusState(plan, T0), { type: 'JUMP_TO', exerciseIndex: 2, at: T0 + 1_000 }, LOG(T0 + 2_000, 'p1')).state
    expect(hold.history.at(-1)).toMatchObject({ logged: [], start: 'p1' })
  })

  it('wg: a watch done 1 s after its start logs (the watch measured its own 3 s); without wg it does nothing', () => {
    const started = run(afterB1(), TAP(T0 + 50_000, 'b2', 'watch', 1)).state
    expect(run(started, LOG(T0 + 51_000, 'b2', { source: 'watch' })).state).toBe(started)
    const done = run(started, LOG(T0 + 51_000, 'b2', W))
    expect(logSets(done.effects)).toEqual([expect.objectContaining({ setId: 'b2', startedAt: T0 + 50_000, completedAt: T0 + 51_000 })])
    expect(done.state.cursor).toMatchObject({ phase: 'rest', setId: 'b3', phaseStartedAt: T0 + 51_000 })
  })

  it('wg skips the start guard, LOG_GUARD_MS, the card guards and UNDO_GUARD_MS, but never the set binding or the phase', () => {
    const s = afterB1() // b1 logged at T0 + 40 s
    // A start 100 ms after the log, a one-step log 100 ms after the log.
    expect(run(s, TAP(T0 + 40_100, 'b2', 'notification')).state).toBe(s)
    expect(run(s, TAP(T0 + 40_100, 'b2', 'notification', 1)).state.cursor).toMatchObject({ phase: 'working', setId: 'b2' })
    expect(run(s, LOG(T0 + 40_100, 'b2', { source: 'watch' })).state).toBe(s)
    expect(logSets(run(s, LOG(T0 + 40_100, 'b2', W)).effects)).toHaveLength(1)
    // UNDO {id} of b1 100 ms after its log.
    expect(run(s, { type: 'UNDO', at: T0 + 40_100, setId: 'b1' }).state).toBe(s)
    expect(run(s, { type: 'UNDO', at: T0 + 40_100, setId: 'b1', wg: 1 }).state.cursor).toMatchObject({ phase: 'ready', setId: 'b1' })
    // Binding and phase stay: another set, or a start while the set already runs, does nothing.
    expect(run(s, TAP(T0 + 50_000, 'b3', 'watch', 1)).state).toBe(s)
    expect(run(s, LOG(T0 + 50_000, 'b1', W)).state).toBe(s)
    expect(run(s, { type: 'UNDO', at: T0 + 50_000, setId: 'b2', wg: 1 }).state).toBe(s)
    const started = run(s, TAP(T0 + 50_000, 'b2', 'watch', 1)).state
    expect(nativeToEvent({ c: 'start', id: 'b2', at: T0 + 50_200, seq: 9, source: 'watch', wg: 1 }, started.cursor.phase)).toBeNull()
  })

  it("UNDO {setId, uk: 'start'} (Cancel set N) undoes only that set's start and resumes the old rest", () => {
    const s = afterB1() // rest before b2 until T0 + 160 s
    const started = run(s, TAP(T0 + 60_000, 'b2', 'watch', 1)).state
    const r = run(started, { type: 'UNDO', at: T0 + 61_000, setId: 'b2', uk: 'start', wg: 1 })
    expect(r.state.cursor).toMatchObject({ phase: 'rest', setId: 'b2', restEndsAt: T0 + 160_000, logged: { setId: 'b1' } })
    expect(r.effects).toEqual([{ type: 'startRest', seconds: 99, endsAt: T0 + 160_000, setId: 'b2' }])
    expect(r.state.history).toHaveLength(s.history.length)
    // Another set, no set, or a newest entry that logged a set: nothing.
    expect(run(started, { type: 'UNDO', at: T0 + 61_000, setId: 'b1', uk: 'start', wg: 1 }).state).toBe(started)
    expect(run(started, { type: 'UNDO', at: T0 + 61_000, uk: 'start', wg: 1 }).state).toBe(started)
    const logged = run(started, LOG(T0 + 90_000, 'b2', W)).state
    expect(run(logged, { type: 'UNDO', at: T0 + 91_000, setId: 'b2', uk: 'start', wg: 1 }).state).toBe(logged)
    // The card's undo pill of a set (a log) never undoes a start.
    expect(run(started, { type: 'UNDO', at: T0 + 70_000, setId: 'b2' }).state).toBe(started)
    // Without wg the undo guard counts from the start.
    expect(run(started, { type: 'UNDO', at: T0 + 60_000 + UNDO_GUARD_MS - 1, setId: 'b2', uk: 'start' }).state).toBe(started)
    expect(run(started, { type: 'UNDO', at: T0 + 60_000 + UNDO_GUARD_MS, setId: 'b2', uk: 'start' }).state.cursor.phase).toBe('rest')
  })

  it('END_REST {setId} ends only the rest before that set', () => {
    const s = afterB1()
    expect(run(s, { type: 'END_REST', at: T0 + 50_000, setId: 'b3' }).state).toBe(s)
    expect(run(s, { type: 'END_REST', at: T0 + 50_000, setId: 'b1' }).state).toBe(s)
    const r = run(s, { type: 'END_REST', at: T0 + 50_000, setId: 'b2' })
    expect(r.state.cursor).toMatchObject({ phase: 'rest', setId: 'b2', restEndsAt: T0 + 50_000 })
    expect(r.effects).toEqual([{ type: 'stopRest' }])
    expect(run(s, { type: 'END_REST', at: T0 + 50_000 }).state.cursor.restEndsAt).toBe(T0 + 50_000) // no id: as before
  })

  it('maps wg, uk and the endRest id of native commands', () => {
    const cmd = (c: Omit<NativeCommand, 'at' | 'seq' | 'source'>): NativeCommand => ({ ...c, at: 5, seq: 1, source: 'watch' })
    expect(nativeToEvent(cmd({ c: 'start', id: 'b2', wg: 1 }), 'rest')).toEqual({ type: 'TAP', at: 5, setId: 'b2', source: 'watch', wg: 1 })
    expect(nativeToEvent(cmd({ c: 'finish', id: 'b2', wg: 1 }), 'working')).toEqual({ type: 'TAP', at: 5, setId: 'b2', source: 'watch', wg: 1 })
    expect(nativeToEvent(cmd({ c: 'log', id: 'b2', wg: 1 }), 'working')).toEqual({ type: 'LOG', at: 5, setId: 'b2', source: 'watch', wg: 1 })
    expect(nativeToEvent(cmd({ c: 'undo', id: 'b2', uk: 'start', wg: 1 }), 'working')).toEqual({ type: 'UNDO', at: 5, setId: 'b2', uk: 'start', wg: 1 })
    expect(nativeToEvent(cmd({ c: 'undo', id: 'b1' }), 'rest')).toEqual({ type: 'UNDO', at: 5, setId: 'b1' })
    expect(nativeToEvent(cmd({ c: 'endRest', id: 'b2' }), 'rest')).toEqual({ type: 'END_REST', at: 5, setId: 'b2' })
    expect(nativeToEvent(cmd({ c: 'endRest' }), 'rest')).toEqual({ type: 'END_REST', at: 5 })
  })

  it('a watch batch replayed through NATIVE: start then done 1 s apart, then Cancel of the next start', () => {
    const s = afterB1()
    const commands: NativeCommand[] = [
      { c: 'start', id: 'b2', at: T0 + 60_000, seq: 1, source: 'watch', wg: 1 },
      { c: 'log', id: 'b2', at: T0 + 61_000, seq: 2, source: 'watch', wg: 1 },
      { c: 'start', id: 'b3', at: T0 + 62_000, seq: 3, source: 'watch', wg: 1 },
      { c: 'undo', id: 'b3', uk: 'start', at: T0 + 62_500, seq: 4, source: 'watch', wg: 1 },
    ]
    const r = run(s, { type: 'NATIVE', commands, at: T0 + 63_000 })
    expect(logSets(r.effects).map((e) => [e.setId, e.startedAt, e.completedAt])).toEqual([['b2', T0 + 60_000, T0 + 61_000]])
    expect(r.state.cursor).toMatchObject({ phase: 'rest', setId: 'b3', phaseStartedAt: T0 + 61_000, restEndsAt: T0 + 181_000 })
    expect(r.state.nativeSeq).toBe(4)
  })

  it('the same batch as the native queue holds it (WorkoutSessionJson.command), through the Android bridge', () => {
    // JS gets the queue only through parseCommands: wg and uk must survive it, or JS replays the
    // done 1 s after its start with the phone's guards and Cancel set as an undo of a log (no-ops
    // both), and its next snapshot takes back what the native mirror already showed the watch.
    const s = afterB1()
    const queue = JSON.parse(
      JSON.stringify([
        { c: 'start', id: 'b2', wg: 1, at: T0 + 60_000, seq: 1, source: 'watch' },
        { c: 'log', id: 'b2', wg: 1, at: T0 + 61_000, seq: 2, source: 'watch' },
        { c: 'start', id: 'b3', wg: 1, at: T0 + 62_000, seq: 3, source: 'watch' },
        { c: 'undo', id: 'b3', wg: 1, uk: 'start', at: T0 + 62_500, seq: 4, source: 'watch' },
      ]),
    ) as unknown
    const r = run(s, { type: 'NATIVE', commands: parseCommands(queue), at: T0 + 63_000 })
    expect(logSets(r.effects).map((e) => [e.setId, e.startedAt, e.completedAt])).toEqual([['b2', T0 + 60_000, T0 + 61_000]])
    expect(r.state.cursor).toMatchObject({ phase: 'rest', setId: 'b3', phaseStartedAt: T0 + 61_000, restEndsAt: T0 + 181_000 })
    expect(r.state.nativeSeq).toBe(4)
  })
})

describe('SET_NEXT and goValues (AC-U1)', () => {
  it('in rest: the logged set is unchanged and the next LOG logs the override', () => {
    const s = afterB1()
    const r = run(s, { type: 'SET_NEXT', at: T0 + 50_000, setId: 'b2', reps: 6, weightKg: 82.5 })
    expect(r.effects).toEqual([]) // an edit, no write
    expect(r.state.history).toHaveLength(s.history.length) // no undo entry
    expect(r.state.cursor).toMatchObject({ pendingReps: 8, pendingWeight: 80, next: { reps: 6, weightKg: 82.5 } })
    expect(goValues(r.state, plan.exercises[0].sets[1])).toEqual({ reps: 6, weightKg: 82.5 })
    const logged = run(r.state, LOG(T0 + 100_000, 'b2'))
    expect(logSets(logged.effects)[0].values).toEqual({ weightKg: 82.5, reps: 6, durationSec: null })
    expect(logged.state.cursor.next).toBeUndefined() // a new cursor
  })

  it('in rest: another set, or no change, is a no-op', () => {
    const s = afterB1()
    expect(run(s, { type: 'SET_NEXT', at: T0 + 50_000, setId: 'b3', reps: 6 }).state).toBe(s)
    const once = run(s, { type: 'SET_NEXT', at: T0 + 50_000, reps: 6 }).state
    expect(run(once, { type: 'SET_NEXT', at: T0 + 51_000, reps: 6 }).state).toBe(once)
  })

  it('in ready it edits the pending values, like SET_REPS / SET_WEIGHT', () => {
    const r = run(initFocusState(plan, T0), { type: 'SET_NEXT', at: T0 + 1_000, setId: 'b1', reps: 5, weightKg: 85 })
    expect(r.state.cursor).toMatchObject({ phase: 'ready', pendingReps: 5, pendingWeight: 85 })
    expect(r.state.cursor.next ?? null).toBeNull()
  })

  it('TAP from rest uses goValues', () => {
    const r = run(afterB1(), { type: 'SET_NEXT', at: T0 + 50_000, reps: 9, weightKg: 77.5 }, { type: 'TAP', at: T0 + 100_000 })
    expect(r.state.cursor).toMatchObject({ phase: 'working', setId: 'b2', pendingReps: 9, pendingWeight: 77.5 })
  })

  it('skip and jump in rest drop `next`; +30 s keeps it', () => {
    const withNext = run(afterB1(), { type: 'SET_NEXT', at: T0 + 50_000, reps: 9 }).state
    expect(run(withNext, { type: 'ADJUST_REST', deltaSec: 30, at: T0 + 51_000 }).state.cursor.next).toEqual({ reps: 9 })
    expect(run(withNext, { type: 'SKIP_SET', at: T0 + 51_000 }).state.cursor.next).toBeUndefined()
    expect(run(withNext, { type: 'SKIP_EXERCISE', at: T0 + 51_000 }).state.cursor.next).toBeUndefined()
    expect(run(withNext, { type: 'JUMP_TO', exerciseIndex: 1, at: T0 + 51_000 }).state.cursor.next).toBeUndefined()
  })
})

describe('id-checked edits', () => {
  it('SET_REPS {setId} in rest edits only the logged set; ADJUST_REST {setId} only the cursor set', () => {
    const s = afterB1()
    expect(run(s, { type: 'SET_REPS', reps: 7, at: T0 + 45_000, setId: 'b2' }).state).toBe(s)
    expect(run(s, { type: 'SET_REPS', reps: 7, at: T0 + 45_000, setId: 'b1' }).effects).toEqual([{ type: 'updateSet', setId: 'b1', values: { reps: 7 } }])
    expect(run(s, { type: 'ADJUST_REST', deltaSec: 30, at: T0 + 45_000, setId: 'b1' }).state).toBe(s)
    expect(run(s, { type: 'ADJUST_REST', deltaSec: 30, at: T0 + 45_000, setId: 'b2' }).state.cursor.restEndsAt).toBe(T0 + 190_000)
  })

  it('maps the v3 native commands', () => {
    const cmd = (c: Omit<NativeCommand, 'at' | 'seq' | 'source'>): NativeCommand => ({ ...c, at: 5, seq: 1, source: 'notification' })
    expect(nativeToEvent(cmd({ c: 'log', id: 'b2', r: 7 }), 'rest')).toEqual({ type: 'LOG', at: 5, setId: 'b2', reps: 7, source: 'notification' })
    expect(nativeToEvent(cmd({ c: 'next', id: 'b2', r: 9, w: null }), 'rest')).toEqual({ type: 'SET_NEXT', at: 5, setId: 'b2', reps: 9, weightKg: null })
    expect(nativeToEvent(cmd({ c: 'next', id: 'b2' }), 'rest')).toBeNull()
    expect(nativeToEvent(cmd({ c: 'undo', id: 'b1' }), 'rest')).toMatchObject({ type: 'UNDO', setId: 'b1' })
    expect(nativeToEvent(cmd({ c: 'reps', v: 6, id: 'b1' }), 'rest')).toMatchObject({ type: 'SET_REPS', reps: 6, setId: 'b1' })
    expect(nativeToEvent(cmd({ c: 'adjustRest', v: 30, id: 'b2' }), 'rest')).toMatchObject({ type: 'ADJUST_REST', deltaSec: 30, setId: 'b2' })
  })

  it('a card LOG replayed through NATIVE logs once, with its source', () => {
    const s = afterB1()
    const commands: NativeCommand[] = [
      { c: 'log', id: 'b2', at: T0 + 100_000, seq: 1, source: 'notification' },
      { c: 'log', id: 'b2', at: T0 + 100_400, seq: 2, source: 'notification' }, // the bounce
    ]
    const r = run(s, { type: 'NATIVE', commands, at: T0 + 101_000 })
    expect(logSets(r.effects).map((e) => e.setId)).toEqual(['b2'])
    expect(r.state.history[r.state.history.length - 1]).toMatchObject({ logged: ['b2'], source: 'notification' })
    expect(r.state.nativeSeq).toBe(2)
  })
})

describe('undo resumes the old rest (AC-U2)', () => {
  it('the old rest still running: REST with the same restEndsAt', () => {
    const s = afterB1() // rest to T0 + 160 s
    const logged = run(s, LOG(T0 + 60_000, 'b2')).state
    const r = run(logged, { type: 'UNDO', at: T0 + 70_000, setId: 'b2' })
    expect(r.state.cursor).toMatchObject({ phase: 'rest', setId: 'b2', restEndsAt: T0 + 160_000, logged: { setId: 'b1' } })
    expect(r.effects).toEqual([
      { type: 'restoreSet', setId: 'b2', values: { weightKg: null, reps: null, durationSec: null } },
      { type: 'startRest', seconds: 90, endsAt: T0 + 160_000, setId: 'b2' },
    ])
    expect(r.state.lastLogAt).toBe(T0 + 40_000) // the window closes with the undo
  })

  it('the old rest over: GO · late (the past end), no startRest', () => {
    const logged = run(afterB1(), LOG(T0 + 170_000, 'b2')).state
    const r = run(logged, { type: 'UNDO', at: T0 + 180_000, setId: 'b2' })
    expect(r.state.cursor).toMatchObject({ phase: 'rest', setId: 'b2', restEndsAt: T0 + 160_000 })
    expect(r.effects.some((e) => e.type === 'startRest')).toBe(false)
    expect(r.effects).toContainEqual({ type: 'stopRest' })
  })

  it('UNDO {id} with a wrong id, or within 2 s of its LOG, does nothing', () => {
    const logged = run(afterB1(), LOG(T0 + 60_000, 'b2')).state
    expect(run(logged, { type: 'UNDO', at: T0 + 70_000, setId: 'b1' }).state).toBe(logged)
    expect(run(logged, { type: 'UNDO', at: T0 + 60_000 + UNDO_GUARD_MS - 1, setId: 'b2' }).state).toBe(logged)
    expect(run(logged, { type: 'UNDO', at: T0 + 60_000 + UNDO_GUARD_MS, setId: 'b2' }).state.cursor.setId).toBe('b2')
    // without an id (the app's own button, a v2 watch): undoes the newest entry at once
    expect(run(logged, { type: 'UNDO', at: T0 + 60_500 }).state.cursor).toMatchObject({ setId: 'b2', logged: { setId: 'b1' } })
  })

  it('a fresh LOG right after an undo is not blocked by the guard', () => {
    const logged = run(afterB1(), LOG(T0 + 60_000, 'b2')).state
    const undone = run(logged, { type: 'UNDO', at: T0 + 63_000, setId: 'b2' }).state
    expect(logSets(run(undone, LOG(T0 + 63_500, 'b2')).effects)).toHaveLength(1)
  })
})

describe('REOPEN (W3-A13): back to the skipped sets from DONE', () => {
  /** skip b1, b2; skip curl and plank as whole exercises; log b3 last → DONE, newest history step is a log. */
  const doneAfterLog = () => {
    let s = initFocusState(plan, T0)
    s = run(s, { type: 'SKIP_SET', at: T0 + 1_000 }, { type: 'SKIP_SET', at: T0 + 2_000 }).state
    s = run(s, { type: 'JUMP_TO', exerciseIndex: 1, at: T0 + 3_000 }, { type: 'SKIP_EXERCISE', at: T0 + 4_000 }).state
    s = run(s, { type: 'SKIP_EXERCISE', at: T0 + 5_000 }).state
    return run(s, LOG(T0 + 20_000, 'b3')).state
  }

  it('skip 2, log the last → DONE; REOPEN lands on the first skipped set, ready, one undo entry', () => {
    const done = doneAfterLog()
    expect(done.cursor.phase).toBe('done')
    expect(done.history[done.history.length - 1].logged).toEqual(['b3'])
    const r = focusReducer(plan, done, { type: 'REOPEN', at: T0 + 30_000, setId: 'b1' })
    expect(r.effects).toEqual([])
    expect(r.state.cursor).toMatchObject({ phase: 'ready', setId: 'b1', exerciseIndex: 0, setIndex: 0 })
    expect(r.state.status.b1).toBeUndefined()
    expect(r.state.status.b2).toBe('skipped')
    expect(r.state.status.b3).toBe('done')
    expect(r.state.history).toHaveLength(done.history.length + 1)
    // Undo goes back to DONE.
    const back = focusReducer(plan, r.state, { type: 'UNDO', at: T0 + 31_000 }).state
    expect(back.cursor.phase).toBe('done')
    expect(back.status.b1).toBe('skipped')
  })

  it('after the reopened set the next skipped one is offered by DONE again (the first skipped stays the rule)', () => {
    const done = doneAfterLog()
    let s = focusReducer(plan, done, { type: 'REOPEN', at: T0 + 30_000, setId: 'b1' }).state
    s = run(s, LOG(T0 + 40_000, 'b1')).state
    expect(s.cursor.phase).toBe('done')
    expect(s.status.b2).toBe('skipped')
  })

  it('does nothing outside DONE, for a set that is not skipped, or for an unknown set', () => {
    const live = initFocusState(plan, T0)
    expect(focusReducer(plan, live, { type: 'REOPEN', at: T0, setId: 'b1' }).state).toBe(live)
    const done = doneAfterLog()
    expect(focusReducer(plan, done, { type: 'REOPEN', at: T0 + 30_000, setId: 'b3' }).state).toBe(done)
    expect(focusReducer(plan, done, { type: 'REOPEN', at: T0 + 30_000, setId: 'nope' }).state).toBe(done)
  })
})

describe('SKIP_EXERCISE repeated (the stretch screen\'s "finish now")', () => {
  /** The screen counts the exercises that still have an open set and dispatches that many skips. */
  const exercisesLeft = (s: FocusState) => plan.exercises.filter((e) => e.sets.some((x) => !s.status[x.setId])).length
  const finishNow = (s: FocusState) => {
    const events: FocusEvent[] = []
    for (let i = 0; i < exercisesLeft(s); i++) events.push({ type: 'SKIP_EXERCISE', at: T0 + 10_000 + i * 1_000 })
    return run(s, ...events).state
  }

  it('from the first set: every exercise is skipped, one history step each, and the cursor is DONE', () => {
    const s0 = initFocusState(plan, T0)
    expect(exercisesLeft(s0)).toBe(3)
    const s = finishNow(s0)
    expect(s.cursor.phase).toBe('done')
    for (const id of ['b1', 'b2', 'b3', 'c1', 'p1']) expect(s.status[id]).toBe('skipped')
    expect(s.history).toHaveLength(s0.history.length + 3)
  })

  it('half way: what was logged stays logged, a finished exercise is not counted, and an extra skip past DONE changes nothing', () => {
    // bench logged in full, then finish now with curl and plank left
    let s = initFocusState(plan, T0)
    s = run(s, LOG(T0 + 40_000, 'b1'), LOG(T0 + 170_000, 'b2'), LOG(T0 + 300_000, 'b3')).state
    expect(exercisesLeft(s)).toBe(2)
    const done = finishNow(s)
    expect(done.cursor.phase).toBe('done')
    expect(done.status.b1).toBe('done')
    expect(done.status.b3).toBe('done')
    expect(done.status.c1).toBe('skipped')
    expect(done.status.p1).toBe('skipped')
    expect(focusReducer(plan, done, { type: 'SKIP_EXERCISE', at: T0 + 400_000 }).state).toBe(done)
  })
})
