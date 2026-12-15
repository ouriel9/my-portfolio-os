/**
 * The plan of a day (3.2, requests §6). Pure: no React, no Dexie, `now` never read.
 *
 *  - The weekly plan (`WeekPlanDay`, one row per weekday) holds any activity type, stretch
 *    routines and the position of the lifting workout, several a day, in order. The lifting
 *    workout itself comes from the active program's fixed days (`Program.schedule`), so each
 *    program keeps its own lifting days and rotation mode plans no lifting on a day.
 *  - A date can have its own list (`DayPlan`): an addition, a swap or a skip for that date only.
 *    The weekly plan is left as it is.
 *  - What was done closes the planned items of that day (`closeItems`): a finished lifting session
 *    closes the lifting item, a stretch session its routine's item (else the first open routine),
 *    a stand-alone activity the first open item of its type (a tennis match from the watch closes
 *    today's planned tennis). What closes nothing is listed as extra.
 */
import { activityTypeOf } from '@/core/kinds'
import type { ActivityTypeId, DayPlan, ID, PlanItem, Program, StretchRoutine, WeekPlanDay, WeekdayIndex } from '@/core/types'
import { planDays, scheduleOf } from './schedule'

/** The weekly lifting item's key when the plan has no lifting item for the day (its workout goes first). */
export const LIFTING_KEY = 'lifting'

export type DayItemKind = PlanItem['kind']

/** An item as a day shows it. */
export interface DayItem {
  /** The PlanItem id (`LIFTING_KEY` for a lifting workout with no item of its own). */
  key: string
  kind: DayItemKind
  /** lifting: the workout of that day. */
  workoutId?: ID
  /** routine: the stretch routine. */
  routineId?: ID
  /** activity: the catalog type it reads as (an unknown stored type reads 'other'). */
  type?: ActivityTypeId
  label?: string
  /** On a date with its own list: not in that weekday's weekly plan. */
  oneOff?: boolean
  /** On a date with its own list: the weekly item it stands in for (a swap). */
  replaces?: string
}

type ProgramLike = Pick<Program, 'schedule' | 'workouts'>
type RoutineLike = Pick<StretchRoutine, 'id' | 'hidden'>

export interface PlanSource {
  /** The weekly plan rows (any order; a missing weekday has no items). */
  week?: readonly WeekPlanDay[]
  /** Dates with their own list, by 'YYYY-MM-DD'. */
  dates?: Readonly<Record<string, Pick<DayPlan, 'items'> & Partial<DayPlan>>>
  /** The routines (a routine item whose routine is gone or hidden is left out). Missing = keep all. */
  routines?: readonly RoutineLike[]
}

/** The weekly items of a weekday, in order. */
export const weekItems = (week: readonly WeekPlanDay[] | undefined, weekday: WeekdayIndex): PlanItem[] =>
  week?.find((r) => r.weekday === weekday)?.items ?? []

const validWorkout = (program: ProgramLike | null | undefined, id: ID | null | undefined): ID | null =>
  id && program?.workouts.some((w) => w.id === id) ? id : null

/** The lifting workout the program plans on a weekday (fixed days only), else null. */
export function weeklyWorkout(program: ProgramLike | null | undefined, weekday: WeekdayIndex): ID | null {
  if (!program) return null
  const s = scheduleOf(program)
  return s.mode === 'weekdays' ? validWorkout(program, planDays(s)[weekday]) : null
}

function toDayItem(item: PlanItem & { replaces?: ID }, workoutId?: ID): DayItem {
  const base = { key: item.id, kind: item.kind, ...(item.replaces ? { replaces: item.replaces } : {}) }
  if (item.kind === 'lifting') return { ...base, workoutId }
  if (item.kind === 'routine') return { ...base, routineId: item.routineId }
  return { ...base, type: activityTypeOf({ type: item.type }), ...(item.label ? { label: item.label } : {}) }
}

/**
 * The weekly plan of a weekday as a day shows it: its items in order, with the program's lifting
 * workout at its item's place (first when the plan has no lifting item). A lifting item on a day
 * without a workout, and a routine that is gone or hidden, are left out.
 */
export function weeklyDay(program: ProgramLike | null | undefined, weekday: WeekdayIndex, plan: PlanSource = {}): DayItem[] {
  const workoutId = weeklyWorkout(program, weekday)
  const items = weekItems(plan.week, weekday)
  const routineOk = routineFilter(plan.routines)
  const out: DayItem[] = []
  let placed = false
  for (const item of items) {
    if (item.kind === 'lifting') {
      if (workoutId && !placed) {
        out.push(toDayItem(item, workoutId))
        placed = true
      }
      continue
    }
    if (item.kind === 'routine' && !routineOk(item.routineId)) continue
    out.push(toDayItem(item))
  }
  if (workoutId && !placed) out.unshift({ key: LIFTING_KEY, kind: 'lifting', workoutId })
  return out
}

function routineFilter(routines: readonly RoutineLike[] | undefined) {
  if (!routines) return () => true
  const ok = new Set(routines.filter((r) => !r.hidden).map((r) => r.id))
  return (id: ID) => ok.has(id)
}

/**
 * The items planned on a date ('YYYY-MM-DD', its weekday): the date's own list when it has one,
 * else the weekly plan. Rotation mode plans no lifting on a date.
 */
export function itemsOn(program: ProgramLike | null | undefined, day: string, weekday: WeekdayIndex, plan: PlanSource = {}): DayItem[] {
  const own = plan.dates?.[day]
  if (!own) return weeklyDay(program, weekday, plan)
  const fixed = !!program && scheduleOf(program).mode === 'weekdays'
  const weekly = new Set(weeklyDay(program, weekday, plan).map((i) => i.key))
  const routineOk = routineFilter(plan.routines)
  const out: DayItem[] = []
  for (const item of own.items) {
    if (item.kind === 'lifting') {
      const w = fixed ? validWorkout(program, item.workoutId) : null
      if (!w || out.some((x) => x.kind === 'lifting')) continue
      out.push({ ...toDayItem(item, w), ...(weekly.has(item.id) ? {} : { oneOff: true }) })
      continue
    }
    if (item.kind === 'routine' && !routineOk(item.routineId)) continue
    out.push({ ...toDayItem(item), ...(weekly.has(item.id) ? {} : { oneOff: true }) })
  }
  return out
}

/** The weekly items a date's own list leaves out (skipped, or swapped for another: `replaces`). */
export function skippedOn(program: ProgramLike | null | undefined, day: string, weekday: WeekdayIndex, plan: PlanSource = {}): DayItem[] {
  if (!plan.dates?.[day]) return []
  const kept = new Set(itemsOn(program, day, weekday, plan).map((i) => i.key))
  return weeklyDay(program, weekday, plan).filter((i) => !kept.has(i.key))
}

/** The lifting workout planned on a date, else null. */
export const liftingOnDate = (program: ProgramLike | null | undefined, day: string, weekday: WeekdayIndex, plan: PlanSource = {}): ID | null =>
  itemsOn(program, day, weekday, plan).find((i) => i.kind === 'lifting')?.workoutId ?? null

/** The routines planned on a date, in order. */
export const routinesOnDate = (program: ProgramLike | null | undefined, day: string, weekday: WeekdayIndex, plan: PlanSource = {}): ID[] =>
  itemsOn(program, day, weekday, plan)
    .filter((i) => i.kind === 'routine')
    .map((i) => i.routineId!)

/* ───────────────────────── Done closes planned ───────────────────────── */

/** What was done (or runs now) on the day, each in start order. */
export interface DoneOnDay {
  /** Lifting sessions started that day. */
  lifting?: ReadonlyArray<{ id: ID; startedAt: number; active: boolean }>
  /** Stretch sessions started that day. */
  stretch?: ReadonlyArray<{ id: ID; routineId?: ID; startedAt: number; active: boolean }>
  /** Stand-alone activities started that day (a warm-up linked to a workout is part of it). */
  activities?: ReadonlyArray<{ id: ID; type: ActivityTypeId; label?: string; startedAt: number; live: boolean }>
}

export type ItemStatus = 'open' | 'live' | 'done'

export interface DayItemState extends DayItem {
  status: ItemStatus
  /** The session or activity that closed it (or runs it). */
  doneId?: ID
}

export interface ExtraDone {
  kind: DayItemKind
  id: ID
  type?: ActivityTypeId
  label?: string
  routineId?: ID
  active: boolean
}

const byStart = <T extends { startedAt: number }>(xs: readonly T[] | undefined): T[] => [...(xs ?? [])].sort((a, b) => a.startedAt - b.startedAt)

/**
 * Each planned item with its status: done when something of its kind finished that day, live while
 * one runs. One thing closes one item: the first open item it matches, in plan order (a routine's
 * own session first, then any open routine item; an activity of the same type, 'other' by label
 * when both have one). Whatever closes nothing comes back as `extra`.
 */
export function closeItems(items: readonly DayItem[], done: DoneOnDay): { items: DayItemState[]; extra: ExtraDone[] } {
  const out: DayItemState[] = items.map((i) => ({ ...i, status: 'open' }))
  const extra: ExtraDone[] = []
  const take = (match: (i: DayItemState) => boolean, id: ID, active: boolean): boolean => {
    const hit = out.find((i) => i.status === 'open' && match(i))
    if (!hit) return false
    hit.status = active ? 'live' : 'done'
    hit.doneId = id
    return true
  }
  for (const s of byStart(done.lifting)) if (!take((i) => i.kind === 'lifting', s.id, s.active)) extra.push({ kind: 'lifting', id: s.id, active: s.active })
  for (const s of byStart(done.stretch)) {
    const own = s.routineId != null && take((i) => i.kind === 'routine' && i.routineId === s.routineId, s.id, s.active)
    if (!own && !take((i) => i.kind === 'routine', s.id, s.active)) extra.push({ kind: 'routine', id: s.id, routineId: s.routineId, active: s.active })
  }
  for (const a of byStart(done.activities)) {
    const sameLabel = (i: DayItemState) => a.type !== 'other' || !i.label || !a.label || i.label.trim().toLowerCase() === a.label.trim().toLowerCase()
    if (!take((i) => i.kind === 'activity' && i.type === a.type && sameLabel(i), a.id, a.live))
      extra.push({ kind: 'activity', id: a.id, type: a.type, ...(a.label ? { label: a.label } : {}), active: a.live })
  }
  return { items: out, extra }
}

/* ───────────────────────── Editing a list (pure) ───────────────────────── */

export type NewPlanItem =
  | { kind: 'lifting'; workoutId?: ID }
  | { kind: 'routine'; routineId: ID }
  | { kind: 'activity'; type: string; label?: string }

/** `items` with `item` added at the end; a lifting item replaces the list's lifting item in its place. */
export function addItem<T extends PlanItem>(items: readonly T[], item: T): T[] {
  if (item.kind === 'lifting') {
    const at = items.findIndex((i) => i.kind === 'lifting')
    if (at >= 0) return items.map((x, i) => (i === at ? item : x))
  }
  return [...items, item]
}

export const removeItem = <T extends PlanItem>(items: readonly T[], id: ID): T[] => items.filter((i) => i.id !== id)

/** `items` with the item `id` moved one place up (−1) or down (+1); unchanged at an end. */
export function moveItem<T extends PlanItem>(items: readonly T[], id: ID, delta: -1 | 1): T[] {
  const from = items.findIndex((i) => i.id === id)
  const to = from + delta
  if (from < 0 || to < 0 || to >= items.length) return [...items]
  const next = [...items]
  ;[next[from], next[to]] = [next[to], next[from]]
  return next
}

/**
 * A day's items as a stored list (the weekly lifting position becomes a real item). For a date's
 * own list, `dated` keeps each lifting item's workout; the weekly plan stores the position only.
 */
export function toPlanItems(items: readonly DayItem[], dated: boolean): Array<PlanItem & { replaces?: ID }> {
  return items.map((i) => {
    const extra = i.replaces ? { replaces: i.replaces } : {}
    if (i.kind === 'lifting') return { id: i.key, kind: 'lifting', ...(dated && i.workoutId ? { workoutId: i.workoutId } : {}), ...extra }
    if (i.kind === 'routine') return { id: i.key, kind: 'routine', routineId: i.routineId!, ...extra }
    return { id: i.key, kind: 'activity', type: i.type ?? 'other', ...(i.label ? { label: i.label } : {}), ...extra }
  })
}

/** Two day lists plan the same things in the same order (a date's list that matches its weekday is dropped). */
export function sameItems(a: readonly DayItem[], b: readonly DayItem[]): boolean {
  if (a.length !== b.length) return false
  return a.every((x, i) => {
    const y = b[i]
    return x.kind === y.kind && x.workoutId === y.workoutId && x.routineId === y.routineId && x.type === y.type && (x.label ?? '') === (y.label ?? '')
  })
}

/**
 * What a weekly plan holds, for a one-line summary: the strength days (null in rotation mode, which
 * plans no lifting on a day) and how many other items (activities and routines) a week has.
 */
export function weekSummary(program: ProgramLike | null | undefined, plan: PlanSource = {}): { liftingDays: number | null; others: number } {
  const fixed = !!program && scheduleOf(program).mode === 'weekdays'
  let liftingDays = 0
  let others = 0
  for (let d = 0; d < 7; d++) {
    for (const item of weeklyDay(program, d as WeekdayIndex, plan)) {
      if (item.kind === 'lifting') liftingDays++
      else others++
    }
  }
  return { liftingDays: fixed ? liftingDays : null, others }
}

/** The weekdays whose weekly plan holds a routine (Sunday = 0, ascending). */
export function routineWeekdays(week: readonly WeekPlanDay[] | undefined, routineId: ID): WeekdayIndex[] {
  return (week ?? [])
    .filter((r) => r.items.some((i) => i.kind === 'routine' && i.routineId === routineId))
    .map((r) => r.weekday)
    .sort((a, b) => a - b)
}

const LEAD_ORDER: Record<DayItemKind, number> = { lifting: 0, activity: 1, routine: 2 }

/**
 * The item a day leads with (Today's hero, 3.2): the first open one by weight (a strength workout,
 * then an activity, then a routine), in plan order within a kind. Null when nothing is left open.
 */
export function leadItem<T extends DayItemState>(items: readonly T[]): T | null {
  let best: T | null = null
  for (const i of items) if (i.status === 'open' && (!best || LEAD_ORDER[i.kind] < LEAD_ORDER[best.kind])) best = i
  return best
}
