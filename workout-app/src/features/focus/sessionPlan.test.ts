import { describe, expect, it } from 'vitest'
import type { SessionExercise, WorkoutSet } from '@/core/types'
import { setIdForStepKey, stepKey, watchCommandToNative } from '@/native/workoutSession'
import { buildPlan, focusReducer, initFocusState, type FocusState } from './machine'
import { cutAtWord, memoText, toSessionPlan, toSnapshot, toWatchState, weekNumber, weightLabel } from './sessionPlan'

const T0 = 5_000_000
const se = (id: string, restSec: number, group: string | null = null): SessionExercise => ({ id, exerciseId: id, repMin: 8, repMax: 12, restSec, supersetGroup: group })
const row = (id: string, seId: string, index: number, kind: WorkoutSet['kind'] = 'normal'): WorkoutSet => ({
  id, sessionId: 's', sessionExerciseId: seId, exerciseId: seId, index, kind, weightKg: null, reps: null, done: false, completedAt: 0, createdAt: 0,
})
const names: Record<string, { he: string; en: string; fr: string }> = { bench: { he: 'לחיצת חזה', en: 'Bench', fr: 'Bench' }, curl: { he: 'כפיפה', en: 'Curl', fr: 'Curl' } }
const plan = buildPlan({
  session: { id: 's', startedAt: T0 - 600_000, title: 'A', exercises: [se('bench', 120), se('curl', 90)] },
  sets: [row('w1', 'bench', 0, 'warmup'), row('b1', 'bench', 1), row('b2', 'bench', 2), row('c1', 'curl', 0)],
  exercise: (id) => ({ name: names[id], logType: 'weight_reps', perHand: id === 'curl' }),
  ghosts: { w1: { weightKg: 40, reps: 8, durationSec: null }, b1: { weightKg: 80, reps: 8, durationSec: null }, b2: { weightKg: 80, reps: 8, durationSec: null }, c1: { weightKg: 12.5, reps: 10, durationSec: null } },
})
const opts = { units: 'kg' as const, locale: 'he' as const, watchLanguage: 'en' as const, mediaControl: false, garmin: true }
const tap = (s: FocusState, at: number) => focusReducer(plan, s, { type: 'TAP', at }).state

describe('weightLabel', () => {
  it('renders loads in every language', () => {
    expect(weightLabel(80, 'weight_reps', false, 'kg')).toEqual({ he: '80 ק״ג', en: '80 kg', fr: '80 kg' })
    expect(weightLabel(12.5, 'weight_reps', true, 'kg')).toEqual({ he: '12.5 ק״ג לכל יד', en: '12.5 kg/hand', fr: '12,5 kg/main' })
    // Rule B3: no signed number in Hebrew.
    expect(weightLabel(5, 'bodyweight_reps', false, 'kg')).toEqual({ he: 'תוספת 5 ק״ג', en: '+5 kg', fr: '+5 kg' })
    expect(weightLabel(-10, 'bodyweight_reps', false, 'kg')).toEqual({ he: 'סיוע 10 ק״ג', en: '−10 kg', fr: '−10 kg' })
    expect(weightLabel(0, 'bodyweight_reps', false, 'kg')).toEqual({ he: '', en: '', fr: '' })
    expect(weightLabel(null, 'weight_reps', false, 'kg')).toEqual({ he: '', en: '', fr: '' })
    expect(weightLabel(45.36, 'weight_reps', false, 'lb').en).toBe('100 lb')
  })
})

describe('toSessionPlan / toSnapshot', () => {
  it('walks the remaining sets from the cursor with the rest after each', () => {
    const s = initFocusState(plan, T0)
    const p = toSessionPlan(plan, s, opts)
    expect(p.steps.map((x) => [x.setId, x.setNo, x.setCount, x.restAfterSec])).toEqual([
      ['w1', 1, 1, 120],
      ['b1', 1, 2, 120],
      ['b2', 2, 2, 120],
      ['c1', 1, 1, 0],
    ])
    expect(p.steps[3]).toMatchObject({ exercise: names.curl, exerciseNo: 2, exerciseCount: 2, weightLabel: { en: '12.5 kg/hand' }, reps: 10 })
    expect(p).toMatchObject({ setsTotal: 4, exerciseCount: 2, sessionId: 's', title: 'A', watchLanguage: 'en' })
    expect(toSnapshot(plan, s)).toMatchObject({ phase: 'ready', stepIndex: 0, setsDone: 0, setsTotal: 4, exerciseNo: 1, restEndsAt: null, logged: null })
  })

  it('in rest the plan starts at the upcoming set and the snapshot names the logged one', () => {
    const s = tap(tap(initFocusState(plan, T0), T0), T0 + 30_000)
    const p = toSessionPlan(plan, s, opts)
    expect(p.steps[0].setId).toBe('b1')
    const snap = toSnapshot(plan, s)
    expect(snap).toMatchObject({ phase: 'rest', restEndsAt: T0 + 150_000, restSec: 120, logged: { setId: 'w1', setNo: 1, setCount: 1 }, setsDone: 1 })
    const watch = toWatchState(p, snap, T0 + 60_000)
    expect(watch).toMatchObject({ t: 'state', p: 1, ph: 'rest', ex: 'Bench', sn: 1, sc: 2, rl: 90, el: 30, r: 8, nx: 'Bench · 80 kg × 8', sd: 1, st: 4, rv: snap.rev })
    expect(toSnapshot(plan, { ...s, cursor: { ...s.cursor, phase: 'done' } }).stepIndex).toBe(-1)
  })
})

describe('toSessionPlan exerciseSets (native progress segments)', () => {
  it('counts sets per exercise, without skipped ones', () => {
    expect(toSessionPlan(plan, initFocusState(plan, T0), opts).exerciseSets).toEqual([
      { total: 3, done: 0 },
      { total: 1, done: 0 },
    ])
    let s = tap(tap(initFocusState(plan, T0), T0), T0 + 1000) // warm-up logged
    s = focusReducer(plan, s, { type: 'SKIP_SET', at: T0 + 2000 }).state // b1 skipped
    expect(toSessionPlan(plan, s, opts).exerciseSets).toEqual([
      { total: 2, done: 1 },
      { total: 1, done: 0 },
    ])
  })
})

describe('timed sets on the watch (k / d)', () => {
  const timedPlan = (doneHeld: number | null = null) =>
    buildPlan({
      session: { id: 't', startedAt: T0 - 60_000, title: 'B', exercises: [se('plank', 60), se('bench', 90)] },
      sets: [
        { ...row('p1', 'plank', 0), ...(doneHeld != null ? { durationSec: doneHeld, done: true, completedAt: T0 + 47_000 } : {}) },
        row('p2', 'plank', 1),
        row('b1', 'bench', 0),
      ],
      exercise: (id) => (id === 'plank' ? { name: { he: 'פלאנק', en: 'Plank', fr: 'Plank' }, logType: 'duration' } : { name: names.bench, logType: 'weight_reps' }),
      ghosts: { p1: { weightKg: null, reps: null, durationSec: 45 }, p2: { weightKg: null, reps: null, durationSec: 45 }, b1: { weightKg: 80, reps: 8, durationSec: null } },
    })
  const watch = (tp: ReturnType<typeof timedPlan>, s: FocusState, now: number) => toWatchState(toSessionPlan(tp, s, opts), toSnapshot(tp, s), now)

  it('sends the target seconds before and during a timed set', () => {
    const tp = timedPlan()
    const ready = initFocusState(tp, T0)
    expect(watch(tp, ready, T0)).toMatchObject({ ph: 'ready', ex: 'Plank', r: 0, k: 'time', d: 45 })
    const working = focusReducer(tp, ready, { type: 'TAP', at: T0 }).state
    expect(watch(tp, working, T0 + 10_000)).toMatchObject({ ph: 'working', k: 'time', d: 45, el: 10 })
  })

  it('sends the time held in the rest after it, then the stored value once written', () => {
    const tp = timedPlan()
    const working = focusReducer(tp, initFocusState(tp, T0), { type: 'TAP', at: T0 }).state
    const rest = focusReducer(tp, working, { type: 'TAP', at: T0 + 47_400 }).state
    // The write is still in flight: what the TAP logged (47.4 s → 47).
    expect(toSnapshot(tp, rest).logged).toMatchObject({ setId: 'p1', durationSec: 47 })
    const w = watch(tp, rest, T0 + 50_000)
    expect(w).toMatchObject({ ph: 'rest', r: 0, k: 'time', d: 47, nx: 'Plank · 45s', sn: 2 })
    // Written, then corrected to 50 s in the details screen: the stored value wins.
    const written = timedPlan(50)
    expect(toSnapshot(written, rest).logged?.durationSec).toBe(50)
    expect(watch(written, rest, T0 + 50_000)).toMatchObject({ k: 'time', d: 50 })
  })

  it('leaves both keys out for a reps set', () => {
    let s = initFocusState(plan, T0)
    expect(watch(plan, s, T0)).not.toHaveProperty('k')
    s = tap(s, T0)
    expect(watch(plan, s, T0 + 1000)).not.toHaveProperty('d')
    s = tap(s, T0 + 30_000)
    expect(toSnapshot(plan, s).logged).not.toHaveProperty('durationSec')
    const w = watch(plan, s, T0 + 31_000)
    expect(w.k).toBeUndefined()
    expect(w.d).toBeUndefined()
    expect(w.r).toBe(8)
  })
})

describe('3.2.0 rep counting on the watch (mv, D71)', () => {
  const ids = ['barbell-bench-press', 'leg-extension', 'push-up']
  const rp = buildPlan({
    session: { id: 'r', startedAt: T0 - 60_000, title: 'R', exercises: ids.map((id) => se(id, 90)) },
    sets: [row('b1', ids[0], 0), row('b2', ids[0], 1), row('l1', ids[1], 0), row('p1', ids[2], 0)],
    // push-up is timed here, to show a hold is never counted even when its exercise has a class.
    exercise: (id) => ({ name: { he: id, en: id, fr: id }, logType: id === 'push-up' ? 'duration' : 'weight_reps' }),
    ghosts: {
      b1: { weightKg: 80, reps: 8, durationSec: null },
      b2: { weightKg: 80, reps: 8, durationSec: null },
      l1: { weightKg: 40, reps: 12, durationSec: null },
      p1: { weightKg: null, reps: null, durationSec: 30 },
    },
  })
  const on = { ...opts, repCount: true }
  const watch = (s: FocusState, now: number, o: Parameters<typeof toSessionPlan>[2] = on) => toWatchState(toSessionPlan(rp, s, o), toSnapshot(rp, s), now, { plan: rp, state: s, opts: o })
  const go = (s: FocusState, n: number, at: number) => {
    for (let i = 0; i < n; i++) s = focusReducer(rp, s, { type: 'TAP', at: at + i * 1000 }).state
    return s
  }

  it('marks each counted set with its class, only when the switch is on', () => {
    const ready = initFocusState(rp, T0)
    expect(toSessionPlan(rp, ready, on).steps.map((x) => x.mv)).toEqual([1, 1, undefined, undefined])
    expect(toSessionPlan(rp, ready, opts).steps.every((x) => !('mv' in x))).toBe(true)
  })

  it('sends mv for the cursor set in READY, WORKING and the rest before it, and in nn', () => {
    const ready = initFocusState(rp, T0)
    expect(watch(ready, T0)).toMatchObject({ ph: 'ready', mv: 1, nn: { mv: 1 } })
    expect(watch(go(ready, 1, T0), T0 + 2_000)).toMatchObject({ ph: 'working', mv: 1 })
    const rest = go(ready, 2, T0) // b1 logged, rest before b2
    const w = watch(rest, T0 + 5_000)
    expect(w).toMatchObject({ ph: 'rest', sk: 1, mv: 1 })
    // The rest after b2 leads to the leg extension: the preview carries no class.
    expect(w.nn).toBeDefined()
    expect(w.nn).not.toHaveProperty('mv')
    expect(watch(rest, T0 + 5_000, opts)).not.toHaveProperty('mv')
  })

  it('sends no mv for a set the watch does not count (still hands, a hold)', () => {
    let s = go(initFocusState(rp, T0), 4, T0) // b1, b2 logged: READY or REST on l1
    expect(watch(s, T0 + 10_000)).toMatchObject({ sk: 100 })
    expect(watch(s, T0 + 10_000)).not.toHaveProperty('mv')
    s = go(s, 2, T0 + 20_000) // l1 logged: on the push-up hold
    expect(watch(s, T0 + 30_000)).toMatchObject({ sk: 200 })
    expect(watch(s, T0 + 30_000)).not.toHaveProperty('mv')
  })
})

describe('watchCommandToNative', () => {
  it('maps watch buttons to native commands', () => {
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'skip', rv: 1 })).toEqual({ c: 'endRest' })
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'reps', v: 9, rv: 1 })).toEqual({ c: 'reps', v: 9 })
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'reps', rv: 1 })).toBeNull()
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'finish', rv: 1 })).toEqual({ c: 'finish' })
  })
})

describe('v3: memo, week number', () => {
  it('cuts at a word boundary', () => {
    expect(cutAtWord('מושב 3 · אחיזה רחבה', 40)).toBe('מושב 3 · אחיזה רחבה')
    expect(cutAtWord('מושב 3 · אחיזה רחבה', 12)).toBe('מושב 3') // never ends on the separator
    expect(cutAtWord('Seat 3 · wide grip', 14)).toBe('Seat 3 · wide')
    expect(cutAtWord('Supercalifragilistic', 10)).toBe('Supercalif') // one long word: a hard cut
    expect(cutAtWord('  a  ', 10)).toBe('a')
  })

  it('joins the memo items "key value" with " · "', () => {
    expect(memoText([{ key: 'מושב', value: '3' }, { key: 'אחיזה', value: 'רחבה' }])).toBe('מושב 3 · אחיזה רחבה')
    expect(memoText([{ key: '', value: 'V' }, { key: 'pin', value: '' }, { key: ' ', value: ' ' }])).toBe('V · pin')
    expect(memoText(undefined)).toBe('')
    const long = Array.from({ length: 8 }, (_, i) => ({ key: `item${i}`, value: 'value' }))
    expect(memoText(long).length).toBeLessThanOrEqual(40)
  })

  it('counts this lifting workout in its week', () => {
    const week = 1_000_000
    const others = [
      { id: 'a', startedAt: week + 10 },
      { id: 'b', startedAt: week + 20, kind: 'stretch' }, // a stretch session does not count
      { id: 'c', startedAt: week - 5 }, // last week
      { id: 'd', startedAt: week + 500 }, // later than this one
      { id: 'self', startedAt: week + 100 },
    ]
    expect(weekNumber(week + 100, week, others, 'self')).toBe(2)
    expect(weekNumber(week, week, [], 'self')).toBe(1)
  })
})

describe('v3: plan and snapshot fields', () => {
  const v3 = {
    ...opts,
    notificationStyle: 'card' as const,
    debugForceLive: true,
    garminRecord: false,
    earbudChime: true,
    weekNo: 3,
    memos: new Map([['bench', [{ key: 'מושב', value: '3' }]]]),
    incrementKg: [2.5, 1],
  }

  it('sends the settings, the week, and per step the memo, superset, targetReps and incrementKg', () => {
    const p = toSessionPlan(plan, initFocusState(plan, T0), v3)
    expect(p).toMatchObject({ notificationStyle: 'card', debugForceLive: true, garminRecord: false, earbudChime: true, weekNo: 3 })
    expect(p.steps[0]).toMatchObject({ setId: 'w1', memo: 'מושב 3', superset: false, targetReps: 12, incrementKg: 2.5 })
    expect(p.steps[3]).toMatchObject({ setId: 'c1', superset: false, targetReps: 12, incrementKg: 1 })
    expect(p.steps[3]).not.toHaveProperty('memo')
    // Without the v3 options the plan is what v2 sent (plus the always-derived step fields).
    const old = toSessionPlan(plan, initFocusState(plan, T0), opts)
    for (const k of ['notificationStyle', 'debugForceLive', 'garminRecord', 'earbudChime', 'weekNo', 'watchHeartRate', 'openWatchApp', 'activityKind']) expect(old).not.toHaveProperty(k)
    expect(old.steps[0].incrementKg).toBeNull()
  })

  it('Garmin 2b: the heart-rate stream and the open request go as set; only a stretching session names its kind', () => {
    const p = toSessionPlan(plan, initFocusState(plan, T0), { ...opts, watchHeartRate: false, openWatchApp: true, activityKind: 'strength' })
    expect(p).toMatchObject({ watchHeartRate: false, openWatchApp: true })
    expect(p).not.toHaveProperty('activityKind')
    expect(toSessionPlan(plan, initFocusState(plan, T0), { ...opts, activityKind: 'stretch' })).toMatchObject({ activityKind: 'stretch' })
  })

  it('3.2.0: the rest display and the watch fields go to the plan and, as rd / wf, to every v3 watch state', () => {
    const p = toSessionPlan(plan, initFocusState(plan, T0), { ...opts, restDisplay: 3, watchFields: [6, 1, 2] })
    expect(p).toMatchObject({ restDisplay: 3, watchFields: [6, 1, 2] })
    const w = toWatchState(p, toSnapshot(plan, initFocusState(plan, T0)), T0)
    expect(w).toMatchObject({ sid: 's', rd: 3, wf: [6, 1, 2] })
    // The default rest display is not sent; an empty list is (every field off); no list, no `wf`.
    const none = toSessionPlan(plan, initFocusState(plan, T0), { ...opts, restDisplay: 0, watchFields: [] })
    expect(none).not.toHaveProperty('restDisplay')
    const wn = toWatchState(none, toSnapshot(plan, initFocusState(plan, T0)), T0)
    expect(wn).not.toHaveProperty('rd')
    expect(wn.wf).toEqual([])
    expect(toWatchState(toSessionPlan(plan, initFocusState(plan, T0), opts), toSnapshot(plan, initFocusState(plan, T0)), T0)).not.toHaveProperty('wf')
  })

  it('marks the step after a 0 s superset transition, not a drop set or an exercise change', () => {
    const ss = buildPlan({
      session: { id: 'ss', startedAt: T0, title: 'B', exercises: [se('bench', 60, 'g'), se('curl', 60, 'g')] },
      sets: [row('a1', 'bench', 0), row('a2', 'bench', 1), row('c1', 'curl', 0), row('c2', 'curl', 1, 'drop')],
      exercise: (id) => ({ name: names[id], logType: 'weight_reps' }),
      ghosts: {},
    })
    const ready = toSessionPlan(ss, initFocusState(ss, T0), opts)
    expect(ready.steps.map((x) => [x.setId, x.restAfterSec, x.superset])).toEqual([
      ['a1', 0, false],
      ['c1', 60, true],
      ['a2', 0, false],
      ['c2', 0, false], // a drop set: its own 0 s
    ])
    // In the 0 s rest after a1, the first step (c1) is the superset partner.
    let s = initFocusState(ss, T0)
    s = focusReducer(ss, focusReducer(ss, s, { type: 'TAP', at: T0 }).state, { type: 'TAP', at: T0 + 20_000 }).state
    expect(toSessionPlan(ss, s, opts).steps[0]).toMatchObject({ setId: 'c1', superset: true })
  })

  it('timed exercises have no targetReps and no weight step', () => {
    const tp = buildPlan({
      session: { id: 't', startedAt: T0, title: 'B', exercises: [se('plank', 60)] },
      sets: [row('p1', 'plank', 0)],
      exercise: () => ({ name: { he: 'פלאנק', en: 'Plank', fr: 'Plank' }, logType: 'duration' }),
      ghosts: { p1: { weightKg: null, reps: null, durationSec: 45 } },
    })
    expect(toSessionPlan(tp, initFocusState(tp, T0), { ...opts, incrementKg: [2.5] }).steps[0]).toMatchObject({ targetReps: null, incrementKg: null, durationSec: 45 })
  })

  it('the snapshot carries lastLogAt, the GO target in rest, and the logged set in full', () => {
    let s = tap(tap(initFocusState(plan, T0), T0), T0 + 30_000) // w1 logged: rest before b1
    s = focusReducer(plan, s, { type: 'SET_NEXT', at: T0 + 35_000, setId: 'b1', reps: 6 }).state
    const snap = toSnapshot(plan, s)
    expect(snap.lastLogAt).toBe(T0 + 30_000)
    expect(snap.next).toEqual({ reps: 6 })
    expect(snap.logged).toEqual({ setId: 'w1', exercise: names.bench, setNo: 1, setCount: 1, exerciseIndex: 0, reps: 8, weightKg: 40 })
    expect(snap).not.toHaveProperty('prCount')
    // A LOG from the card: its source; the app's moments when they are about this set.
    s = focusReducer(plan, s, { type: 'LOG', at: T0 + 60_000, setId: 'b1', source: 'notification' }).state
    const logged = toSnapshot(plan, s, { setId: 'b1', pr: true, moment: 'moreKg', momentValue: 2.5, prCount: 2 })
    expect(logged.logged).toMatchObject({ setId: 'b1', reps: 6, weightKg: 80, source: 'notification', pr: true, moment: 'moreKg', momentValue: 2.5 })
    expect(logged.prCount).toBe(2)
    expect(logged).not.toHaveProperty('next') // a new cursor: the GO edit was logged with b1
    expect(toSnapshot(plan, s, { setId: 'w1', pr: true }).logged).not.toHaveProperty('pr') // about another set
    // Outside a rest: no next, no logged.
    const ready = toSnapshot(plan, initFocusState(plan, T0))
    expect(ready.lastLogAt).toBeNull()
    expect(ready).not.toHaveProperty('next')
  })
})

describe('v3: watch keys (V3-WORKOUT-UX §2.8)', () => {
  const v3 = { ...opts, memos: new Map([['curl', [{ key: 'Cable', value: 'low, rope attachment' }]]]) }
  const watch = (s: FocusState, now: number, extras?: Parameters<typeof toSnapshot>[2]) => toWatchState(toSessionPlan(plan, s, v3), toSnapshot(plan, s, extras), now)

  it('sends ot and sk in every state with a cursor set; nr, gn and pr in rest', () => {
    const ready = initFocusState(plan, T0)
    const w0 = watch(ready, T0)
    expect(w0).toMatchObject({ ot: 1, sk: 0 }) // w1: exercise 0, set 0
    expect(w0).not.toHaveProperty('nr')
    expect(w0).not.toHaveProperty('gn')
    let s = tap(tap(ready, T0), T0 + 30_000)
    s = focusReducer(plan, s, { type: 'SET_NEXT', at: T0 + 35_000, setId: 'b1', reps: 7 }).state
    const rest = watch(s, T0 + 40_000, { setId: 'w1', pr: true })
    expect(rest).toMatchObject({ ot: 1, sk: 1, nr: 7, gn: 1, pr: 1, r: 8 }) // r: the logged set's reps (v2)
    expect(rest).not.toHaveProperty('mm') // the same exercise: no station card
  })

  it('sends the memo in REST · next exercise and GO · intro, cut to 24 characters', () => {
    let s = tap(tap(initFocusState(plan, T0), T0), T0 + 30_000)
    s = focusReducer(plan, s, { type: 'LOG', at: T0 + 200_000, setId: 'b1' }).state
    s = focusReducer(plan, s, { type: 'LOG', at: T0 + 330_000, setId: 'b2' }).state // rest before c1
    const rest = watch(s, T0 + 340_000)
    expect(rest).toMatchObject({ ph: 'rest', sk: 100, mm: 'Cable low, rope' })
    expect(rest.mm!.length).toBeLessThanOrEqual(24)
    expect(watch(s, T0 + 460_000).mm).toBe('Cable low, rope') // GO · intro after the rest
    const skipped = focusReducer(plan, initFocusState(plan, T0), { type: 'SKIP_EXERCISE', at: T0 + 1_000 }).state
    expect(watch(skipped, T0 + 2_000)).toMatchObject({ ph: 'ready', sk: 100, mm: 'Cable low, rope' })
  })

  it('sends ot but no sk once done', () => {
    let s = initFocusState(plan, T0)
    s = focusReducer(plan, s, { type: 'FINISH', at: T0 + 1_000 }).state
    const w = watch(s, T0 + 2_000)
    expect(w.ot).toBe(1)
    expect(w).not.toHaveProperty('sk')
  })
})

describe('v3: watch commands log / nreps', () => {
  const p = toSessionPlan(plan, initFocusState(plan, T0), opts)
  it('maps the step key to the set id through the plan', () => {
    expect(stepKey(p.steps[2])).toBe(2) // b2: exercise 0, set 2
    expect(setIdForStepKey(p, 100)).toBe('c1')
    expect(setIdForStepKey(p, 5)).toBeNull()
    expect(setIdForStepKey(p, '1')).toBeNull()
    expect(setIdForStepKey(null, 1)).toBeNull()
  })

  it('turns log and nreps into log / next of that set, and drops a key the plan does not know', () => {
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'log', rv: 3, sk: 1 }, p)).toEqual({ c: 'log', id: 'b1' })
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'nreps', v: 7.4, rv: 3, sk: 100 }, p)).toEqual({ c: 'next', id: 'c1', r: 7 })
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'log', rv: 3, sk: 999 }, p)).toBeNull() // stale watch
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'log', rv: 3 }, p)).toBeNull()
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'log', rv: 3, sk: 1 })).toBeNull() // no plan
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'nreps', rv: 3, sk: 1 }, p)).toBeNull()
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'nreps', v: -1, rv: 3, sk: 1 }, p)).toBeNull()
    // v2 commands are unchanged
    expect(watchCommandToNative({ t: 'cmd', p: 1, c: 'start', rv: 3 }, p)).toEqual({ c: 'start' })
  })
})
