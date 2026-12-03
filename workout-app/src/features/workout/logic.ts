/**
 * Pure logic for the workout logger (unit-tested in logic.test.ts):
 *  - previous-set matching and the ghost-value resolver,
 *  - the warm-up sets the exercise menu adds,
 *  - superset blocks and what happens after a set is ticked (focus, rest, "next"),
 *  - the plain-text "next set" line for the rest timer / notification,
 *  - live PR detection and best-set deltas for the summary.
 */
import { bestSetOf, prsForSet, isWorkingSet, setVolume, type LoadTraits, type PRKind } from '@/core/stats'
import { repTarget, type Suggestion } from '@/core/progression'
import { warmupRamp, type WarmupSet } from '@/core/lifting'
import { formatWeight, snapForeignLoadKg, snapLoadKg } from '@/core/units'
import { formatNum } from '@/ui/Num'
import type { Equipment, Locale, LogType, SessionExercise, SetKind, Units, WorkoutSet } from '@/core/types'
import { common } from '@/i18n/common'
import { workoutStrings } from './strings'
import { tplText } from './tpl'

export interface Values {
  weightKg: number | null
  reps: number | null
  durationSec: number | null
}

export const EMPTY_VALUES: Values = { weightKg: null, reps: null, durationSec: null }

const byIndex = (a: WorkoutSet, b: WorkoutSet) => a.index - b.index
const isWarm = (s: Pick<WorkoutSet, 'kind'>) => s.kind === 'warmup'

/* ───────────────────────── Previous + ghosts ───────────────────────── */

/**
 * Pair each set with last session's set at the same position. Warm-ups pair
 * with warm-ups, drop sets with drop sets and working sets with working sets,
 * so adding warm-ups today never shifts the PREVIOUS column of the working sets.
 */
export function matchPrevious(sets: WorkoutSet[], lastSets: WorkoutSet[] | undefined): Map<string, WorkoutSet | undefined> {
  const out = new Map<string, WorkoutSet | undefined>()
  // Warm-ups pair with warm-ups, drop sets with drop sets, everything else by position.
  const cls = (s: WorkoutSet) => (s.kind === 'warmup' || s.kind === 'drop' ? s.kind : 'work')
  const last = [...(lastSets ?? [])].filter((s) => s.done).sort(byIndex)
  const pools = new Map<string, WorkoutSet[]>()
  for (const s of last) pools.set(cls(s), [...(pools.get(cls(s)) ?? []), s])
  const seen = new Map<string, number>()
  for (const s of [...sets].sort(byIndex)) {
    const k = cls(s)
    const i = seen.get(k) ?? 0
    seen.set(k, i + 1)
    out.set(s.id, pools.get(k)?.[i])
  }
  return out
}

/** Value actually typed, else the ghost. */
export function effective(set: Pick<WorkoutSet, 'weightKg' | 'reps' | 'durationSec'>, ghost: Values | undefined): Values {
  return {
    weightKg: set.weightKg ?? ghost?.weightKg ?? null,
    reps: set.reps ?? ghost?.reps ?? null,
    durationSec: set.durationSec ?? ghost?.durationSec ?? null,
  }
}

/**
 * Ghost (placeholder) values for every set of one session exercise.
 *
 * Working sets, load: a weight typed on an earlier set today, else the plan, else last time,
 * else the program slot's target weight (the target only leads when there is no history).
 * The plan is the suggestion's load when last time's working sets all used one load; when
 * they used several (`suggestion.mixed`: a top set and back-offs, pull-ups at +5 / bodyweight /
 * assisted) every set keeps its own previous load, and a weight typed today only carries to
 * later sets that had the same load as the set it was typed on.
 *
 * Working sets, reps: the suggestion's target for this set from its own previous reps
 * (`repTarget`), else last time. Never fewer than last time at the same load, unless the
 * suggestion is a deload or a break.
 *
 * Warm-ups: last time's warm-up. Drop sets: last time's drop set, else ~80 % of the set above
 * (on the user's unit grid). Duration sets: last time's seconds, else the bottom of the range.
 */
export function resolveGhosts(args: {
  sets: WorkoutSet[]
  previous: Map<string, WorkoutSet | undefined>
  suggestion: Suggestion | null | undefined
  logType: LogType
  repMin: number
  repMax: number
  incrementKg: number
  units: Units
  /** Program slot target (kg; added load for bodyweight). Used only without history. */
  targetKg?: number | null
}): Map<string, Values> {
  const { previous, suggestion, logType, repMin, repMax, incrementKg, units } = args
  const target = args.targetKg ?? null
  const sets = [...args.sets].sort(byIndex)
  const out = new Map<string, Values>()
  const bw = logType === 'bodyweight_reps'
  const sugg = suggestion && suggestion.kind !== 'new' ? suggestion : null
  const mixed = !!sugg?.mixed
  // Deloads and breaks may ask for fewer reps than last time; nothing else may.
  const mayDrop = !!sugg && (sugg.kind === 'deload' || sugg.reason === 'break')
  let workIdx = 0
  let above: Values = EMPTY_VALUES
  // Latest working set today with a typed weight (and its reps, if typed too), with that set's previous load.
  let typed: { weightKg: number; reps: number | null; prevKg: number | null } | null = null

  for (const s of sets) {
    const prev = previous.get(s.id)
    let g: Values
    if (logType === 'duration') {
      g = {
        weightKg: prev?.weightKg ?? null,
        reps: null,
        durationSec: prev?.durationSec ?? above.durationSec ?? repMin,
      }
    } else if (isWarm(s)) {
      g = { weightKg: prev?.weightKg ?? null, reps: prev?.reps ?? null, durationSec: null }
    } else if (s.kind === 'drop') {
      const fromAbove =
        above.weightKg != null && above.weightKg > 0 ? snapLoadKg(above.weightKg * 0.8, units, incrementKg, 'floor') : null
      g = {
        weightKg: prev?.kind === 'drop' ? prev.weightKg : (fromAbove ?? above.weightKg),
        reps: prev?.kind === 'drop' ? prev.reps : above.reps,
        durationSec: null,
      }
    } else {
      // Bodyweight sets logged before strict sets stored 0 had no weight at all.
      const prevKg = prev ? (prev.weightKg ?? (bw ? 0 : null)) : null
      const prevReps = prev?.reps != null && prev.reps > 0 ? prev.reps : null
      const carry = typed != null && (!mixed || prevKg == null || sameLoad(typed.prevKg, prevKg)) ? typed : null
      const plannedKg = mixed ? prevKg : (sugg?.weightKg ?? null)
      const weightKg = carry?.weightKg ?? plannedKg ?? prevKg ?? target ?? above.weightKg ?? (bw ? 0 : null)
      // A weight typed today that departs from the plan → aim for what was just done at it.
      const offPlan = carry != null && carry.reps != null && !sameLoad(carry.weightKg, plannedKg)
      let reps =
        (offPlan ? carry!.reps : null) ??
        (sugg && prevReps != null ? repTarget(sugg, prevReps, repMin, repMax) : null) ??
        (sugg?.perSet?.length ? (sugg.perSet[workIdx] ?? sugg.perSet[sugg.perSet.length - 1]) : null) ??
        sugg?.reps ??
        prev?.reps ??
        above.reps ??
        (suggestion?.kind === 'new' ? (suggestion.reps ?? repMin) : null)
      // Re-doing last time at the same load never asks for fewer reps.
      if (!mayDrop && reps != null && prevReps != null && sameLoad(s.weightKg ?? weightKg, prevKg)) reps = Math.max(reps, prevReps)
      g = { weightKg, reps, durationSec: null }
    }
    // Loads from the other unit (a unit switch, an imported backup) are offered on this unit's grid.
    if (g.weightKg != null) g = { ...g, weightKg: snapForeignLoadKg(g.weightKg, units, incrementKg) }
    out.set(s.id, g)
    const eff = effective(s, g)
    if (!isWarm(s)) {
      above = eff
      if (s.kind !== 'drop') {
        workIdx++
        if (s.weightKg != null) {
          const prevKg = prev ? (prev.weightKg ?? (bw ? 0 : null)) : null
          typed = { weightKg: s.weightKg, reps: s.reps, prevKg }
        }
      }
    }
  }
  return out
}

const sameLoad = (a: number | null | undefined, b: number | null | undefined) =>
  a != null && b != null && Math.abs(a - b) < 0.05

/* ───────────────────────── Warm-ups ───────────────────────── */

/**
 * Warm-up sets before a working weight (core `warmupRamp`): null without a working weight, [] when
 * it is too light to need any. Only a barbell starts from the empty bar: the bar setting is an
 * Olympic bar, so EZ-bar and Smith work (lighter bars that vary) ramp by percentage alone.
 */
export function warmupsFor(
  workingKg: number | null | undefined,
  opts: { reps: number; equipment: Equipment; barKg: number; stepKg: number; units: Units },
): WarmupSet[] | null {
  if (workingKg == null || !(workingKg > 0)) return null
  return warmupRamp(workingKg, { ...opts, equipment: opts.equipment === 'barbell' ? 'barbell' : 'other' })
}

/* ───────────────────────── Numbering ───────────────────────── */

/** 1-based number of each set: warm-ups count among warm-ups, the rest among the rest. */
export function setNumbers(sets: WorkoutSet[]): Map<string, number> {
  const out = new Map<string, number>()
  let w = 0
  let k = 0
  for (const s of [...sets].sort(byIndex)) out.set(s.id, isWarm(s) ? ++w : ++k)
  return out
}

/* ───────────────────────── Supersets ───────────────────────── */

export type Block = { kind: 'single'; exercises: [SessionExercise] } | { kind: 'superset'; group: string; exercises: SessionExercise[] }

/** Consecutive exercises sharing a non-empty `supersetGroup` form one block. */
export function groupBlocks(exercises: SessionExercise[]): Block[] {
  const out: Block[] = []
  for (const e of exercises) {
    const g = e.supersetGroup || null
    const last = out[out.length - 1]
    if (g && last && last.kind === 'superset' && last.group === g) last.exercises.push(e)
    else if (g) out.push({ kind: 'superset', group: g, exercises: [e] })
    else out.push({ kind: 'single', exercises: [e] })
  }
  // A "superset" of one exercise is just a single exercise.
  return out.map((b) => (b.kind === 'superset' && b.exercises.length < 2 ? { kind: 'single', exercises: [b.exercises[0]] } : b))
}

/** Every set in workout order (exercise order, then set index). */
export function workoutOrder(exercises: SessionExercise[], setsBySe: Map<string, WorkoutSet[]>): WorkoutSet[] {
  return exercises.flatMap((e) => [...(setsBySe.get(e.id) ?? [])].sort(byIndex))
}

export interface AfterTick {
  /** Start the rest timer. */
  rest: boolean
  /** Set the UI should move to (superset partner); null = stay. */
  focusSetId: string | null
  /** The set coming up next (for the timer's "next" line). */
  nextSetId: string | null
}

/**
 * What happens after `tickedSetId` was marked done. `setsBySe` must already
 * reflect the tick.
 *  - Straight sets: rest unless the next set is a drop set or nothing is left after this set.
 *  - Superset: move to the next partner with an open set and don't rest; after
 *    the last exercise of the round, rest and go back to the first open exercise.
 */
export function afterTick(exercises: SessionExercise[], setsBySe: Map<string, WorkoutSet[]>, tickedSetId: string): AfterTick {
  const order = workoutOrder(exercises, setsBySe)
  const ticked = order.find((s) => s.id === tickedSetId)
  if (!ticked) return { rest: false, focusSetId: null, nextSetId: null }
  const firstOpen = (seId: string) => [...(setsBySe.get(seId) ?? [])].sort(byIndex).find((s) => !s.done) ?? null

  const block = groupBlocks(exercises).find((b) => b.exercises.some((e) => e.id === ticked.sessionExerciseId))
  if (block && block.kind === 'superset') {
    const members = block.exercises
    const p = members.findIndex((e) => e.id === ticked.sessionExerciseId)
    for (let q = p + 1; q < members.length; q++) {
      const open = firstOpen(members[q].id)
      if (open) return { rest: false, focusSetId: open.id, nextSetId: open.id }
    }
    // End of the round: back to the first exercise with an open set.
    for (const m of members) {
      const open = firstOpen(m.id)
      if (open)
        return {
          rest: open.kind !== 'drop',
          focusSetId: open.sessionExerciseId === ticked.sessionExerciseId ? null : open.id,
          nextSetId: open.id,
        }
    }
    const lastOfBlock = members[members.length - 1]
    const lastSet = order.filter((s) => s.sessionExerciseId === lastOfBlock.id).pop()
    const next = lastSet ? forwardOpen(order, lastSet.id) : null
    return { rest: !!next && next.kind !== 'drop', focusSetId: null, nextSetId: next?.id ?? null }
  }

  const next = forwardOpen(order, tickedSetId)
  return { rest: !!next && next.kind !== 'drop', focusSetId: null, nextSetId: next?.id ?? null }
}

function forwardOpen(order: WorkoutSet[], afterId: string): WorkoutSet | null {
  const i = order.findIndex((s) => s.id === afterId)
  for (let j = i + 1; j < order.length; j++) if (!order[j].done) return order[j]
  return null
}

/* ───────────────────────── Next-set text ───────────────────────── */

const LRI = '\u2066'
const RLI = '\u2067'
const PDI = '\u2069'
const NBSP = '\u00A0'

/**
 * "Set 3 · 80 kg × 8" for the rest timer and its notification (plain text).
 * Hebrew follows the reading direction like <Num> does ("80 ק״ג": unit to the
 * left of the number): the load is a right-to-left isolate and each signed
 * number inside it a left-to-right isolate, so nothing reorders.
 */
export function nextSetText(args: {
  locale: Locale
  units: Units
  kind: SetKind
  number: number
  logType: LogType
  values: Values
  /** Dumbbell exercises: the unit reads "kg/hand" / "ק״ג לכל יד". */
  perHand?: boolean
}): string {
  const { locale, units, kind, number, logType, values, perHand } = args
  const t = workoutStrings[locale]
  const c = common[locale]
  const he = locale === 'he'
  const baseUnit = units === 'kg' ? c.kg : c.lb
  const unit = perHand ? t.unitPerHand(baseUnit) : baseUnit
  const ltr = (v: string | number) => (he ? `${LRI}${v}${PDI}` : String(v))
  // Same thousands grouping as <Num> ("9,999").
  const num = (v: number) => formatNum(v)
  let load: string
  if (logType === 'duration') {
    load = tplText(t.nextSec, { sec: num(values.durationSec ?? 0) })
  } else if (values.weightKg == null || (logType === 'bodyweight_reps' && values.weightKg === 0)) {
    load = tplText(t.nextReps, { reps: num(values.reps ?? 0) })
  } else {
    const w = formatNum(formatWeight(Math.abs(values.weightKg), units))
    const signed = logType === 'bodyweight_reps' ? `${values.weightKg < 0 ? '−' : '+'}${w}` : values.weightKg < 0 ? `−${w}` : w
    load = `${ltr(signed)} ${unit} × ${num(values.reps ?? 0)}`
  }
  // One unbreakable run: "70 ק״ג" / "× 10" must never wrap apart (scoreboard at large text).
  load = load.replace(/ /g, NBSP)
  if (he) load = `${RLI}${load}${PDI}`
  return kind === 'warmup' ? tplText(t.nextWarmup, { load }) : tplText(t.nextSet, { n: number, load })
}

/* ───────────────────────── PRs ───────────────────────── */

/**
 * PRs of a set just logged. `prior` = this exercise's sets from OTHER sessions;
 * `session` = this session's sets (sets ticked earlier today count as history,
 * so a repeat of today's best is not a second PR). An exercise's first-ever
 * session never produces PRs.
 */
export function prsForLiveSet(candidate: WorkoutSet, prior: WorkoutSet[], session: WorkoutSet[], traits: LoadTraits): PRKind[] {
  if (!prior.some(isWorkingSet)) return []
  const earlier = session.filter(
    (s) =>
      s.id !== candidate.id &&
      s.done &&
      (s.completedAt < candidate.completedAt || (s.completedAt === candidate.completedAt && s.index < candidate.index)),
  )
  return prsForSet(candidate, [...prior, ...earlier], traits)
}

/** PR kinds for every done set of one exercise in this session (in tick order). */
export function sessionPRs(sessionSets: WorkoutSet[], prior: WorkoutSet[], traits: LoadTraits): Map<string, PRKind[]> {
  const out = new Map<string, PRKind[]>()
  if (!prior.some(isWorkingSet)) return out
  const done = sessionSets.filter((s) => s.done)
  for (const s of done) {
    const kinds = prsForLiveSet(s, prior, done, traits)
    if (kinds.length) out.set(s.id, kinds)
  }
  return out
}

/* ───────────────────────── Summary ───────────────────────── */

/**
 * Best working set, ranked like Progress and the Library (`bestSetOf`: estimated strength for
 * loaded exercises, added load then reps for bodyweight); timed exercises: the longest hold.
 */
export function bestSet(sets: WorkoutSet[], traits: LoadTraits = {}, logType: LogType = 'weight_reps'): WorkoutSet | null {
  if (logType === 'duration') {
    const done = sets.filter((s) => s.done && s.kind !== 'warmup')
    return done.reduce<WorkoutSet | null>((b, s) => ((s.durationSec ?? 0) > (b?.durationSec ?? -1) ? s : b), null)
  }
  return bestSetOf(sets, traits)
}

export type Delta = { kind: 'first' } | { kind: 'same' } | { kind: 'weight'; value: number } | { kind: 'reps'; value: number } | { kind: 'time'; value: number }

/** Compare today's best set with last time's: weight first, then reps (or seconds). */
export function compareBest(today: WorkoutSet | null, last: WorkoutSet | null, logType: LogType = 'weight_reps'): Delta | null {
  if (!today) return null
  if (!last) return { kind: 'first' }
  if (logType === 'duration') {
    const d = (today.durationSec ?? 0) - (last.durationSec ?? 0)
    return d === 0 ? { kind: 'same' } : { kind: 'time', value: d }
  }
  const dw = Number(((today.weightKg ?? 0) - (last.weightKg ?? 0)).toFixed(3))
  if (Math.abs(dw) >= 0.05) return { kind: 'weight', value: dw }
  const dr = (today.reps ?? 0) - (last.reps ?? 0)
  return dr === 0 ? { kind: 'same' } : { kind: 'reps', value: dr }
}

/** Live totals for the finish sheet. Working sets (incl. timed ones) and their volume (per-hand ×2, bodyweight + added). */
export function liveTotals(
  sets: WorkoutSet[],
  traitsFor: (exerciseId: string) => LoadTraits,
  bodyweightKg: number | null,
): { done: number; undone: number; volumeKg: number } {
  let done = 0
  let undone = 0
  let volumeKg = 0
  for (const s of sets) {
    if (!s.done) {
      undone++
      continue
    }
    if (isWorkingSet(s)) done++
    volumeKg += setVolume(s, traitsFor(s.exerciseId), bodyweightKg)
  }
  return { done, undone, volumeKg }
}
