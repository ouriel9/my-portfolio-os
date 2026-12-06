/**
 * Pure converters from the focus state machine to the native session contract
 * (src/native/workoutSession.ts) and the Garmin watch message. Unit-tested in sessionPlan.test.ts.
 *
 *   bridge.start(toSessionPlan(plan, state, opts), toSnapshot(plan, state))
 *   bridge.update(toSnapshot(plan, state))
 */
import { formatWeight } from '@/core/units'
import type { Locale, LocalizedText, LogType, Units } from '@/core/types'
import { common } from '@/i18n/common'
import type { SessionPlan, SessionPlanStep, SessionSnapshot, WatchStateMessage } from '@/native/workoutSession'
import { currentSet, nextAfter, prefill, progress, type FocusPlan, type FocusState, type FocusValues, type PlanSet } from './machine'

export interface SessionPlanOptions {
  units: Units
  locale: Locale
  watchLanguage: Locale
  mediaControl: boolean
  garmin: boolean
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
    out[l] = `${sign}${n} ${unit}${hand}`
  }
  return out
}

function step(plan: FocusPlan, set: PlanSet, values: FocusValues, restAfterSec: number, units: Units): SessionPlanStep {
  const ex = plan.exercises[set.exerciseIndex]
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
  }
}

/** The remaining walk from the cursor (what the native mirror steps through on its own). */
/** Per exercise in plan order: sets not skipped, and sets logged (the native progress segments). */
export type ExerciseSetCounts = Array<{ total: number; done: number }>

/**
 * `exerciseSets` is the optional field NATIVE reads for exact Android 16 progress segments
 * (docs/v2-requests/native.md §1); typed here until the SessionPlan interface carries it.
 */
export function toSessionPlan(plan: FocusPlan, state: FocusState, opts: SessionPlanOptions): SessionPlan & { exerciseSets: ExerciseSetCounts } {
  const steps: SessionPlanStep[] = []
  const status = { ...state.status }
  let cur = currentSet(plan, state)
  const c = state.cursor
  const limit = plan.exercises.reduce((n, e) => n + e.sets.length, 0)
  while (cur && steps.length < limit) {
    const values =
      steps.length === 0 && (c.phase === 'ready' || c.phase === 'working')
        ? { ...cur.target, weightKg: c.pendingWeight, reps: c.pendingReps }
        : prefill(state, cur)
    status[cur.setId] = 'done'
    const next = nextAfter(plan, status, cur)
    steps.push(step(plan, cur, values, next?.restSec ?? 0, opts.units))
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
    exerciseSets: plan.exercises.map((ex) => ({
      total: ex.sets.filter((x) => state.status[x.setId] !== 'skipped').length,
      done: ex.sets.filter((x) => state.status[x.setId] === 'done').length,
    })),
  }
}

/** The cursor as the native side needs it. */
export function toSnapshot(plan: FocusPlan, state: FocusState): SessionSnapshot {
  const c = state.cursor
  const p = progress(plan, state)
  const lg = c.phase === 'rest' && c.logged ? plan.exercises[c.logged.exerciseIndex]?.sets[c.logged.setIndex] : undefined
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
    logged: lg ? { setId: lg.setId, exercise: plan.exercises[lg.exerciseIndex].name, setNo: lg.number, setCount: lg.of } : null,
    setsDone: p.setsDone,
    setsTotal: p.setsTotal,
    exerciseNo: p.exerciseNo,
    updatedAt: state.updatedAt,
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
  if (snap.phase === 'rest' && cur) {
    base.rl = snap.restEndsAt == null ? 0 : Math.round((snap.restEndsAt - now) / 1000)
    const load = cur.weightLabel[l]
    const what = cur.durationSec != null ? `${cur.durationSec}s` : `${cur.reps ?? ''}`
    // In rest the cursor (ex / sn / w) is the UPCOMING set; `r` holds the logged set's reps.
    base.nx = `${cur.exercise[l]} · ${load ? `${load} × ` : ''}${what}`.trim()
  }
  return base
}
