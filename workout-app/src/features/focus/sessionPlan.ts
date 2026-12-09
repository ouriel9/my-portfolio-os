/**
 * Pure converters from the focus state machine to the native session contract
 * (src/native/workoutSession.ts) and the Garmin watch message. Unit-tested in sessionPlan.test.ts.
 *
 *   bridge.start(toSessionPlan(plan, state, opts), toSnapshot(plan, state))
 *   bridge.update(toSnapshot(plan, state))
 */
import { formatWeight } from '@/core/units'
import type { ExerciseMemoItem, Locale, LocalizedText, LogType, NotificationStyle, Units } from '@/core/types'
import { common } from '@/i18n/common'
import { stepKey, type SessionPlan, type SessionPlanStep, type SessionSnapshot, type SnapshotLogged, type WatchStateMessage } from '@/native/workoutSession'
import { liveView } from './liveView'
import { currentSet, nextAfter, prefill, progress, type FocusPlan, type FocusState, type FocusValues, type PlanSet } from './machine'

export interface SessionPlanOptions {
  units: Units
  locale: Locale
  watchLanguage: Locale
  mediaControl: boolean
  garmin: boolean
  /* ── v3 (docs/V3-CONTRACTS.md §11.2), all optional ── */
  notificationStyle?: NotificationStyle
  debugForceLive?: boolean
  garminRecord?: boolean
  earbudChime?: boolean
  watchHeartRate?: boolean
  openWatchApp?: boolean
  /** 'stretch' for a stretching session; strength is the default and is not sent. */
  activityKind?: 'strength' | 'stretch'
  /** This lifting workout's number in its week, from 1 (`weekNumber`). */
  weekNo?: number | null
  /** Station memo items per exerciseId (`exerciseMemos`). */
  memos?: ReadonlyMap<string, readonly ExerciseMemoItem[]>
  /** The weight step of each exercise, kg, by exercise index (the steppers' `stepKg`). */
  incrementKg?: readonly (number | null | undefined)[]
}

/** The step memo's length (V3-WORKOUT-UX §6.2) and the watch's `mm` (§2.8). */
export const STEP_MEMO_MAX = 40
export const WATCH_MEMO_MAX = 24

/** `text` cut to at most `max` characters at a word boundary (a hard cut for one long word). */
export function cutAtWord(text: string, max: number): string {
  const t = text.trim()
  if (t.length <= max) return t
  const head = t.slice(0, max + 1)
  const sp = head.lastIndexOf(' ')
  const cut = sp > 0 ? head.slice(0, sp) : t.slice(0, max)
  return cut.replace(/[\s·,;:–—-]+$/u, '')
}

/** A station memo as one line: "key value" items joined " · ", cut at a word boundary. */
export function memoText(items: readonly ExerciseMemoItem[] | undefined, max = STEP_MEMO_MAX): string {
  const line = (items ?? [])
    .map((i) => [i.key.trim(), i.value.trim()].filter(Boolean).join(' '))
    .filter(Boolean)
    .join(' · ')
  return cutAtWord(line, max)
}

/**
 * This lifting workout's number in its week (1 = the first), for the DONE text: the lifting
 * sessions started from the week's start up to this one, this one included. `others` are the
 * other sessions' start times and kinds (a stretch session does not count).
 */
export function weekNumber(startedAt: number, weekStart: number, others: ReadonlyArray<{ id: string; startedAt: number; kind?: string }>, selfId: string): number {
  return 1 + others.filter((o) => o.id !== selfId && o.kind !== 'stretch' && o.startedAt >= weekStart && o.startedAt <= startedAt).length
}

const PER_HAND: LocalizedText = { he: 'לכל יד', en: '/hand' }

/** "80 kg" / "80 ק״ג", "12 kg/hand" / "12 ק״ג לכל יד", "+5 kg", "−10 kg" (assisted), "" for none. */
export function weightLabel(kg: number | null, logType: LogType, perHand: boolean, units: Units): LocalizedText {
  if (kg == null || (logType !== 'weight_reps' && kg === 0)) return { he: '', en: '' }
  const n = formatWeight(Math.abs(kg), units)
  const sign = logType === 'weight_reps' ? (kg < 0 ? '−' : '') : kg < 0 ? '−' : '+'
  const out = {} as LocalizedText
  for (const l of ['he', 'en'] as const) {
    const unit = units === 'kg' ? common[l].kg : common[l].lb
    const hand = perHand && logType === 'weight_reps' ? (l === 'he' ? ` ${PER_HAND.he}` : PER_HAND.en) : ''
    // Rule B3 (V3-WORKOUT-UX §4.19): no signed number in Hebrew; an assisted / added load in words.
    out[l] = l === 'he' && sign ? `${sign === '−' ? 'סיוע' : 'תוספת'} ${n} ${unit}${hand}` : `${sign}${n} ${unit}${hand}`
  }
  return out
}

function step(plan: FocusPlan, set: PlanSet, values: FocusValues, restAfterSec: number, opts: SessionPlanOptions, superset: boolean): SessionPlanStep {
  const units = opts.units
  const ex = plan.exercises[set.exerciseIndex]
  const memo = memoText(opts.memos?.get(ex.exerciseId))
  const inc = opts.incrementKg?.[set.exerciseIndex]
  return {
    setId: set.setId,
    exerciseIndex: set.exerciseIndex,
    setIndex: set.setIndex,
    exerciseId: ex.exerciseId,
    exercise: ex.name,
    exerciseNo: set.exerciseIndex + 1,
    exerciseCount: plan.exercises.length,
    setNo: set.number,
    setCount: set.of,
    kind: set.kind,
    weightKg: values.weightKg,
    weightLabel: weightLabel(values.weightKg, ex.logType, ex.perHand, units),
    reps: ex.logType === 'duration' ? null : values.reps,
    durationSec: ex.logType === 'duration' ? values.durationSec : null,
    restAfterSec,
    ...(memo ? { memo } : {}),
    superset,
    targetReps: ex.logType !== 'duration' && ex.repMax > 0 ? ex.repMax : null,
    incrementKg: ex.logType === 'weight_reps' && inc != null && inc > 0 ? inc : null,
  }
}

/** The transition from `prev` into `set` is 0 s inside a superset group (not a drop set, §2.2). */
function supersetInto(plan: FocusPlan, prev: PlanSet | null | undefined, prevRestSec: number | null | undefined, set: PlanSet): boolean {
  if (!prev || prevRestSec !== 0 || set.kind === 'drop' || prev.exerciseIndex === set.exerciseIndex) return false
  const g = plan.exercises[set.exerciseIndex]?.supersetGroup
  return g != null && plan.exercises[prev.exerciseIndex]?.supersetGroup === g
}

const planSetOf = (plan: FocusPlan, ref: { exerciseIndex: number; setIndex: number } | null | undefined) =>
  ref ? plan.exercises[ref.exerciseIndex]?.sets[ref.setIndex] : undefined

/** Per exercise in plan order: sets not skipped, and sets logged (the native progress segments). */
export type ExerciseSetCounts = NonNullable<SessionPlan['exerciseSets']>

/**
 * The remaining walk from the cursor (what the native mirror steps through on its own), plus
 * `exerciseSets` (always filled here) for exact Android 16 progress segments.
 */
export function toSessionPlan(plan: FocusPlan, state: FocusState, opts: SessionPlanOptions): SessionPlan {
  const steps: SessionPlanStep[] = []
  const status = { ...state.status }
  let cur = currentSet(plan, state)
  const c = state.cursor
  const limit = plan.exercises.reduce((n, e) => n + e.sets.length, 0)
  // Into the first step: from the set just logged (a rest), with the rest the machine started.
  let prev = c.phase === 'rest' ? planSetOf(plan, c.logged) : undefined
  let prevRest = c.phase === 'rest' ? c.restSec : null
  while (cur && steps.length < limit) {
    const values =
      steps.length === 0 && (c.phase === 'ready' || c.phase === 'working')
        ? { ...cur.target, weightKg: c.pendingWeight, reps: c.pendingReps }
        : prefill(state, cur)
    status[cur.setId] = 'done'
    const next = nextAfter(plan, status, cur)
    steps.push(step(plan, cur, values, next?.restSec ?? 0, opts, supersetInto(plan, prev, prevRest, cur)))
    prev = cur
    prevRest = next?.restSec ?? 0
    cur = next?.set ?? null
  }
  const p = progress(plan, state)
  return {
    v: 1,
    sessionId: plan.sessionId,
    title: plan.title,
    startedAt: plan.startedAt,
    units: opts.units,
    locale: opts.locale,
    watchLanguage: opts.watchLanguage,
    steps,
    setsTotal: p.setsTotal,
    exerciseCount: p.exerciseCount,
    mediaControl: opts.mediaControl,
    garmin: opts.garmin,
    exerciseSets: plan.exercises.map((ex): ExerciseSetCounts[number] => ({
      total: ex.sets.filter((x) => state.status[x.setId] !== 'skipped').length,
      done: ex.sets.filter((x) => state.status[x.setId] === 'done').length,
    })),
    ...(opts.notificationStyle ? { notificationStyle: opts.notificationStyle } : {}),
    ...(opts.debugForceLive ? { debugForceLive: true } : {}),
    ...(opts.garminRecord != null ? { garminRecord: opts.garminRecord } : {}),
    ...(opts.earbudChime != null ? { earbudChime: opts.earbudChime } : {}),
    ...(opts.watchHeartRate != null ? { watchHeartRate: opts.watchHeartRate } : {}),
    ...(opts.openWatchApp != null ? { openWatchApp: opts.openWatchApp } : {}),
    ...(opts.activityKind === 'stretch' ? { activityKind: 'stretch' as const } : {}),
    ...(opts.weekNo != null && opts.weekNo > 0 ? { weekNo: opts.weekNo } : {}),
  }
}

/**
 * Rest after a timed set: the time it was logged with. The stored value once the write has landed
 * (`done` on the plan, which also carries a later correction); while the write is in flight, what
 * the TAP logged (`logValues` in machine.ts: working start → rest start). Null for a reps set.
 */
function heldSec(plan: FocusPlan, state: FocusState, lg: PlanSet): number | null {
  if (plan.exercises[lg.exerciseIndex]?.logType !== 'duration') return null
  if (lg.done && lg.draft.durationSec != null) return lg.draft.durationSec
  const last = state.history[state.history.length - 1]
  const before = last?.before.cursor
  if (last?.logged.includes(lg.setId) && before?.phase === 'working' && before.setId === lg.setId)
    return Math.max(0, Math.round((state.cursor.phaseStartedAt - before.phaseStartedAt) / 1000))
  return lg.draft.durationSec
}

/**
 * What the app knows about the logged set beyond the machine (the moments of §3.6): a record, more
 * reps or more load than last time, and the records of the workout so far. Applied when `setId`
 * is the logged set.
 */
export interface SnapshotExtras {
  setId?: string
  pr?: boolean
  moment?: SnapshotLogged['moment']
  momentValue?: number
  prCount?: number
}

/** The cursor as the native side needs it. */
export function toSnapshot(plan: FocusPlan, state: FocusState, extras?: SnapshotExtras): SessionSnapshot {
  const c = state.cursor
  const p = progress(plan, state)
  const lg = c.phase === 'rest' && c.logged ? plan.exercises[c.logged.exerciseIndex]?.sets[c.logged.setIndex] : undefined
  const held = lg ? heldSec(plan, state, lg) : null
  const timed = lg ? plan.exercises[lg.exerciseIndex]?.logType === 'duration' : false
  const top = state.history[state.history.length - 1]
  const source = lg && top?.logged.includes(lg.setId) ? top.source : undefined
  const mine = lg && extras && (extras.setId == null || extras.setId === lg.setId) ? extras : undefined
  return {
    rev: state.rev,
    nativeSeq: state.nativeSeq,
    phase: c.phase,
    stepIndex: c.phase === 'done' ? -1 : 0,
    phaseStartedAt: c.phaseStartedAt,
    restEndsAt: c.phase === 'rest' ? (c.restEndsAt ?? null) : null,
    restSec: c.phase === 'rest' ? (c.restSec ?? null) : null,
    pendingReps: c.pendingReps,
    pendingWeightKg: c.pendingWeight,
    logged: lg
      ? {
          setId: lg.setId,
          exercise: plan.exercises[lg.exerciseIndex].name,
          setNo: lg.number,
          setCount: lg.of,
          ...(held != null ? { durationSec: held } : {}),
          exerciseIndex: lg.exerciseIndex,
          // In rest the pending values are the logged set's (machine.ts header).
          reps: timed ? null : c.pendingReps,
          weightKg: c.pendingWeight,
          ...(source ? { source } : {}),
          ...(mine?.pr ? { pr: true } : {}),
          ...(mine?.moment ? { moment: mine.moment, ...(mine.momentValue != null ? { momentValue: mine.momentValue } : {}) } : {}),
        }
      : null,
    setsDone: p.setsDone,
    setsTotal: p.setsTotal,
    exerciseNo: p.exerciseNo,
    updatedAt: state.updatedAt,
    lastLogAt: state.lastLogAt ?? null,
    ...(c.phase === 'rest' && c.next ? { next: c.next } : {}),
    ...(extras?.prCount ? { prCount: extras.prCount } : {}),
  }
}

/**
 * The watch 'state' message for a plan + snapshot at phone time `now` (what the Android
 * companion sends; kept here so both sides share one tested definition).
 */
export function toWatchState(plan: SessionPlan, snap: SessionSnapshot, now: number): WatchStateMessage {
  const l = plan.watchLanguage
  const cur = snap.stepIndex >= 0 ? plan.steps[snap.stepIndex] : undefined
  const ts = Math.floor(now / 1000)
  const base: WatchStateMessage = {
    t: 'state',
    p: 1,
    ts,
    ph: snap.phase,
    ex: cur?.exercise[l] ?? '',
    sn: cur?.setNo ?? 0,
    sc: cur?.setCount ?? 0,
    en: cur?.exerciseNo ?? snap.exerciseNo,
    ec: plan.exerciseCount,
    w: cur?.weightLabel[l] ?? '',
    r: (snap.phase === 'rest' ? snap.pendingReps : (snap.pendingReps ?? cur?.reps)) ?? 0,
    el: Math.max(0, Math.floor((now - snap.phaseStartedAt) / 1000)),
    sd: snap.setsDone,
    st: snap.setsTotal,
    wt: Math.max(0, Math.floor((now - plan.startedAt) / 1000)),
    rv: snap.rev,
  }
  // A timed set (k / d, additive): the cursor set's target before / during it, the logged set's
  // held time in the rest after it. Sent only with its seconds (the watch shows nothing else for it).
  const timedSec = snap.phase === 'rest' ? snap.logged?.durationSec : snap.phase === 'ready' || snap.phase === 'working' ? cur?.durationSec : null
  if (timedSec != null) {
    base.k = 'time'
    base.d = Math.max(0, Math.round(timedSec))
  }
  if (snap.phase === 'rest' && cur) {
    base.rl = snap.restEndsAt == null ? 0 : Math.round((snap.restEndsAt - now) / 1000)
    const load = cur.weightLabel[l]
    const what = cur.durationSec != null ? `${cur.durationSec}s` : `${cur.reps ?? ''}`
    // In rest the cursor (ex / sn / w) is the UPCOMING set; `r` holds the logged set's reps.
    base.nx = `${cur.exercise[l]} · ${load ? `${load} × ` : ''}${what}`.trim()
  }
  // v3 (V3-WORKOUT-UX §2.8): the one-tap map and its keys. Still `p: 1`; a v2 watch ignores them.
  base.ot = 1
  if (cur && snap.phase !== 'done') base.sk = stepKey(cur)
  if (snap.phase === 'rest' && cur) {
    const lv = liveView(plan, snap, now)
    if (lv.go?.reps != null) base.nr = lv.go.reps
    if (snap.logged) base.gn = snap.logged.setNo
    if (snap.logged?.pr) base.pr = 1
  }
  if (cur?.memo) {
    const lv = liveView(plan, snap, now)
    if ((lv.state === 'rest' && lv.nextExercise) || (lv.state === 'go' && lv.intro)) base.mm = cutAtWord(cur.memo, WATCH_MEMO_MAX)
  }
  return base
}
