/**
 * Pure converters from the focus state machine to the native session contract
 * (src/native/workoutSession.ts) and the Garmin watch message. Unit-tested in sessionPlan.test.ts.
 *
 *   bridge.start(toSessionPlan(plan, state, opts), toSnapshot(plan, state))
 *   bridge.update(toSnapshot(plan, state))
 */
import { formatWeight } from '@/core/units'
import type { ExerciseMemoItem, Locale, LocalizedText, LogType, NotificationStyle, Units } from '@/core/types'
import { repMotion } from '@/data/repMotion'
import { common } from '@/i18n/common'
import { LOCALES } from '@/i18n'
import {
  stepKey,
  type SessionPlan,
  type SessionPlanStep,
  type SessionSnapshot,
  type SnapshotLogged,
  type WatchNextPreview,
  type WatchStateMessage,
  type WatchStateV4,
} from '@/native/workoutSession'
import { isAutoStep, liveView } from './liveView'
import { currentSet, focusReducer, nextAfter, prefill, progress, type FocusPlan, type FocusState, type FocusValues, type PlanSet } from './machine'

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
  /** 3.2.0 (D57): Settings.restCountUp / restShowTotal, as `rd` bits (restDisplayBits). */
  restDisplay?: number
  /** 3.2.0 (D56): Settings.watchFields, as codes (watchFieldCodes). */
  watchFields?: readonly number[]
  /** 'stretch' for a stretching session; strength is the default and is not sent. */
  activityKind?: 'strength' | 'stretch'
  /** This lifting workout's number in its week, from 1 (`weekNumber`). */
  weekNo?: number | null
  /** Station memo items per exerciseId (`exerciseMemos`). */
  memos?: ReadonlyMap<string, readonly ExerciseMemoItem[]>
  /** The weight step of each exercise, kg, by exercise index (the steppers' `stepKg`). */
  incrementKg?: readonly (number | null | undefined)[]
  /** 3.2.0 (D71, `watchRepCount`): each set the watch can count carries its movement class `mv`. */
  repCount?: boolean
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

const PER_HAND: LocalizedText = { he: 'לכל יד', en: '/hand', fr: '/main' }

/** "80 kg" / "80 ק״ג" / "82,5 kg", "12 kg/hand" / "12 ק״ג לכל יד", "+5 kg", "−10 kg" (assisted), "" for none. */
export function weightLabel(kg: number | null, logType: LogType, perHand: boolean, units: Units): LocalizedText {
  if (kg == null || (logType !== 'weight_reps' && kg === 0)) return { he: '', en: '', fr: '' }
  const sign = logType === 'weight_reps' ? (kg < 0 ? '−' : '') : kg < 0 ? '−' : '+'
  const out = {} as LocalizedText
  for (const l of LOCALES) {
    const n = formatWeight(Math.abs(kg), units, l)
    const unit = units === 'kg' ? common[l].kg : common[l].lb
    const hand = perHand && logType === 'weight_reps' ? (l === 'he' ? ` ${PER_HAND.he}` : PER_HAND[l]) : ''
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
  const mv = opts.repCount && ex.logType !== 'duration' ? repMotion(ex.exerciseId) : 0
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
    // Phase 4 (V3-CONTRACTS §14.1): only on a stretch step, so a lifting step is the v3 step key for key.
    ...(set.side === 'left' || set.side === 'right' ? { side: set.side } : {}),
    ...(ex.pace ? { pace: ex.pace } : {}),
    ...(set.cueAt?.length ? { cueAt: [...set.cueAt] } : {}),
    ...(mv > 0 ? { mv } : {}),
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
    ...(opts.restDisplay ? { restDisplay: opts.restDisplay } : {}),
    ...(opts.watchFields ? { watchFields: [...opts.watchFields] } : {}),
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
  // A hold ended while paused (auto pace) counted up to the pause (`logValues`).
  if (last?.logged.includes(lg.setId) && before?.phase === 'working' && before.setId === lg.setId)
    return Math.max(0, Math.round((Math.min(state.cursor.phaseStartedAt, before.pausedAt ?? Infinity) - before.phaseStartedAt) / 1000))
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
    // Phase 4 (V3-CONTRACTS §14.1): a paused hold or countdown, a hold's target with any +10 s.
    ...(c.pausedAt != null && (c.phase === 'working' || c.phase === 'rest') ? { pausedAt: c.pausedAt } : {}),
    ...(c.holdSec != null && c.phase === 'working' ? { holdSec: c.holdSec } : {}),
  }
}

/** The hold's target (`WorkoutMirror.holdTarget`): the snapshot's +10 s, else the step's planned hold. */
export const holdTargetOf = (snap: Pick<SessionSnapshot, 'holdSec'>, step: Pick<SessionPlanStep, 'durationSec'>): number | null => snap.holdSec ?? step.durationSec

const sideKey = (side: SessionPlanStep['side']): 'l' | 'r' | undefined => (side === 'left' ? 'l' : side === 'right' ? 'r' : undefined)

/** `wkg` (WorkoutWatch.loadKg): the load of the set `r` describes, rounded to 0.01 kg; none for bodyweight, assisted and DONE. */
function loadKg(snap: SessionSnapshot, cur: SessionPlanStep | undefined): number | undefined {
  const kg =
    snap.phase === 'rest' ? (snap.logged?.weightKg ?? null) : snap.phase === 'ready' || snap.phase === 'working' ? (snap.pendingWeightKg ?? cur?.weightKg ?? null) : null
  if (kg == null || !Number.isFinite(kg) || kg <= 0) return undefined
  return Math.round(kg * 100) / 100
}

/** What `nn` is built from: the machine's own state (design §5.3: run the reducer on a copy). */
export interface WatchFocusSource {
  plan: FocusPlan
  state: FocusState
  opts: SessionPlanOptions
}

/**
 * The watch 'state' message for a plan + snapshot at phone time `now` (what the Android
 * companion sends; kept here so both sides share one tested definition).
 *
 * D38, sync v4 (design §5.3; WorkoutWatch.state adds the same keys): `cy` always; `ps` the phase
 * start and `re` the rest end in phone session ms (epoch − plan.startedAt); `pu` the pause (auto
 * pace); `nd` the cursor set's seconds in manual READY / REST (GO) when it is timed; `nn` in manual
 * READY / REST / WORKING, the preview of the REST after the cursor set is done. `nn` needs the
 * machine's state (`focus`): the reducer runs on a copy (TAP when not working, then TAP) and the
 * preview takes `sk ex sn sc en w nr nx mm nd` from that state's message and `rl`, the rest after
 * the set, in seconds; `{ ph: 'done' }` when that set ends the workout. Without `focus` there is
 * no `nn`. GarminLink strips the v4 keys for an older watch (`stripWatchV4`) and adds `tp`, `aw`,
 * `aq`, `ad`, `tw`, `tr` at send (`withWatchSync`).
 */
export function toWatchState(plan: SessionPlan, snap: SessionSnapshot, now: number, focus?: WatchFocusSource): WatchStateV4 {
  const l = plan.watchLanguage
  const cur = snap.stepIndex >= 0 ? plan.steps[snap.stepIndex] : undefined
  const ts = Math.floor(now / 1000)
  // Auto pace: a paused hold or countdown is frozen at the pause (pz, V3-CONTRACTS §14.3).
  const auto = !!cur && snap.phase !== 'done' && isAutoStep(snap, cur)
  const at = auto && snap.pausedAt != null ? Math.min(now, snap.pausedAt) : now
  const base: WatchStateV4 = {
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
    el: Math.max(0, Math.floor((at - snap.phaseStartedAt) / 1000)),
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
    base.rl = snap.restEndsAt == null ? 0 : Math.round((snap.restEndsAt - at) / 1000)
    // In rest the cursor (ex / sn / w) is the UPCOMING set; `r` holds the logged set's reps.
    base.nx = nextLine(cur, l)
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
  // Garmin phase 2b (V3-SPEC §5.2, WorkoutWatch.putSession): sid tells the watch the phone speaks v3.
  if (plan.sessionId) {
    base.sid = plan.sessionId
    if (plan.garminRecord) base.rec = 1
    if (plan.watchHeartRate === false) base.hs = 0
    if (plan.activityKind && plan.activityKind !== 'strength') base.ak = plan.activityKind
    // 3.2.0 (D56, D57): how the watch counts a rest, and its fields.
    if (plan.restDisplay) base.rd = plan.restDisplay
    if (plan.watchFields) base.wf = [...plan.watchFields]
  }
  // 3.2 (D76): the watch picks its own strings by this, not by the watch's system language.
  base.lg = l
  const kg = loadKg(snap, cur)
  if (kg != null) base.wkg = kg
  if (auto && cur) putAuto(base, plan, snap, cur)
  putSyncV4(base, plan, snap, cur, auto, now, focus)
  return base
}

/** The keys of `nn` (WatchNextPreview), in this order. */
const PREVIEW_KEYS = ['sk', 'ex', 'sn', 'sc', 'en', 'w', 'nr', 'nx', 'mm', 'rl', 'nd', 'mv'] as const

/** D38, sync v4 (design §5.3): cy, ps, re, pu, nd, mv (D71) and nn. */
function putSyncV4(m: WatchStateV4, plan: SessionPlan, snap: SessionSnapshot, cur: SessionPlanStep | undefined, auto: boolean, now: number, focus?: WatchFocusSource): void {
  m.cy = 1
  if (!cur || snap.phase === 'done') return
  m.ps = snap.phaseStartedAt - plan.startedAt
  if (snap.phase === 'rest' && snap.restEndsAt != null) m.re = snap.restEndsAt - plan.startedAt
  if (auto) {
    if (snap.pausedAt != null) m.pu = snap.pausedAt - plan.startedAt
    return
  }
  if ((snap.phase === 'ready' || snap.phase === 'rest') && cur.durationSec != null) m.nd = Math.max(0, cur.durationSec)
  // 3.2.0 (D71): the cursor set's movement class: the watch counts its reps and logs the count.
  if (cur.mv && cur.durationSec == null) m.mv = cur.mv
  if (focus) {
    const nn = nextPreview(focus, now)
    if (nn) m.nn = nn
  }
}

/** `nn`: the machine run on a copy to the end of the cursor set (TAP if not working, then TAP). */
function nextPreview(focus: WatchFocusSource, now: number): WatchNextPreview | undefined {
  const { plan: base, opts } = focus
  let s = focus.state
  const phase = s.cursor.phase
  if (phase === 'done') return undefined
  if (phase === 'ready' || phase === 'rest') s = focusReducer(base, s, { type: 'TAP', at: now }).state
  if (s.cursor.phase !== 'working') return undefined
  s = focusReducer(base, s, { type: 'TAP', at: now }).state
  if (s.cursor.phase === 'done') return { ph: 'done' }
  const after = toWatchState(toSessionPlan(base, s, opts), toSnapshot(base, s), now)
  const out: Record<string, unknown> = {}
  for (const k of PREVIEW_KEYS) {
    const v = k === 'rl' ? Math.max(0, Math.round(((s.cursor.restEndsAt ?? now) - now) / 1000)) : after[k]
    if (v !== undefined) out[k] = v
  }
  return out as WatchNextPreview
}

/**
 * Stretch auto pace (V3-CONTRACTS §14.3, WorkoutWatch.putAuto): `au`, the side `lr`, the cues `cu`,
 * `pz` while paused, `sw` for a side switch; in a hold the target `d`, the countdown after it `nrs`,
 * the next hold's line `nx` and side `nlr`; in a countdown the next hold's target `nd`.
 */
function putAuto(m: WatchStateMessage, plan: SessionPlan, snap: SessionSnapshot, cur: SessionPlanStep): void {
  const l = plan.watchLanguage
  m.au = 1
  const lr = sideKey(cur.side)
  if (lr) m.lr = lr
  if (cur.cueAt?.length) m.cu = [...cur.cueAt]
  if (snap.pausedAt != null) m.pz = 1
  if (snap.phase === 'rest') {
    if (snap.logged != null && snap.logged.exerciseIndex === cur.exerciseIndex) m.sw = 1
    if (cur.durationSec != null) m.nd = Math.max(0, cur.durationSec)
    return
  }
  const target = holdTargetOf(snap, cur)
  if (target != null) {
    m.k = 'time'
    m.d = Math.max(0, target)
  }
  // The plan is the remaining walk from the cursor: the next open step is the one after it.
  const i = snap.stepIndex
  const next = plan.steps[i + 1]
  if (!next) return
  m.nx = nextLine(next, l)
  const nlr = sideKey(next.side)
  if (nlr) m.nlr = nlr
  if (next.exerciseIndex === cur.exerciseIndex) m.sw = 1
  m.nrs = next.kind === 'drop' ? 0 : Math.max(0, plan.steps[i].restAfterSec)
}

/** The watch's next-set line "Bench · 80 kg × 8" / "Calf · 30s" (WorkoutWatch.nextLine). */
function nextLine(s: SessionPlanStep, l: Locale): string {
  const load = s.weightLabel[l]
  const what = s.durationSec != null ? `${s.durationSec}s` : `${s.reps ?? ''}`
  return `${s.exercise[l]} · ${load ? `${load} × ` : ''}${what}`.trim()
}
