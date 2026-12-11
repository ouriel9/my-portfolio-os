/**
 * v3 History (§10.1 row 11): one timeline of sessions and activities, newest first.
 *  - A warm-up linked to a session in the list is folded into that session (`warmups`), as on the
 *    week strip; one whose session is not in the list shows on its own.
 *  - Live activities stay on the Train tab (only finished ones are listed).
 *  - Filters: All · Lifting · Activities · a type (Tennis …) · a tennis variant (Doubles …). With an
 *    activity filter a warm-up shows on its own, with `linkedTo` naming its session.
 *  - The calendar marks a day with its lifting sessions (plate colour) and up to 3 glyphs for stretch
 *    sessions and activities, then "+n".
 */
import { dayKey } from '@/core/dates'
import { activityTypeOf, isLifting, isStretch } from '@/core/kinds'
import type { Activity, ActivityTypeId, Session } from '@/core/types'
import { ACTIVITY_ORDER } from '@/data/activities'

export type TimelineSession = Pick<Session, 'id' | 'kind' | 'startedAt' | 'endedAt'> & Partial<Pick<Session, 'afterSessionId'>>

export type TimelineItem<S extends TimelineSession = Session> =
  /** `coolDowns`: stretch sessions started from this session's done view, folded under it (like `warmups`). */
  | { kind: 'session'; id: string; t: number; session: S; warmups: Activity[]; coolDowns: S[] }
  | { kind: 'activity'; id: string; t: number; activity: Activity; linkedTo: S | null }

/* ───────────────────────── Filters ───────────────────────── */

export type HistoryFilter =
  | { kind: 'all' }
  | { kind: 'lifting' }
  | { kind: 'activities' }
  | { kind: 'type'; type: ActivityTypeId; variant?: 'singles' | 'doubles' }

export const ALL: HistoryFilter = { kind: 'all' }

/** The stored form: 'all' | 'lifting' | 'activities' | 'type:tennis' | 'type:tennis:doubles'. */
export function historyFilterKey(f: HistoryFilter): string {
  if (f.kind !== 'type') return f.kind
  return f.variant ? `type:${f.type}:${f.variant}` : `type:${f.type}`
}

/** Parses a stored filter; anything unknown (a newer build's filter, junk) is "All". */
export function parseHistoryFilter(s: unknown): HistoryFilter {
  if (s === 'lifting' || s === 'activities' || s === 'all') return { kind: s }
  if (typeof s !== 'string' || !s.startsWith('type:')) return ALL
  const [, type, variant] = s.split(':')
  if (!(ACTIVITY_ORDER as readonly string[]).includes(type)) return ALL
  const f: HistoryFilter = { kind: 'type', type: type as ActivityTypeId }
  if (type === 'tennis' && (variant === 'singles' || variant === 'doubles')) f.variant = variant
  return f
}

export const HISTORY_FILTER_KEY = 'forma.history.filter'

/** The last filter on this device ("All" when nothing is stored or storage is blocked). */
export function loadHistoryFilter(): HistoryFilter {
  try {
    return parseHistoryFilter(localStorage.getItem(HISTORY_FILTER_KEY))
  } catch {
    return ALL
  }
}

export function saveHistoryFilter(f: HistoryFilter): void {
  try {
    localStorage.setItem(HISTORY_FILTER_KEY, historyFilterKey(f))
  } catch {
    /* private mode or blocked storage: the filter lasts for this visit */
  }
}

/**
 * The chips to offer: All, Lifting, Activities, then each activity type present (picker order),
 * and the tennis variants when both occur.
 */
export function historyFilterChips(activities: ReadonlyArray<Pick<Activity, 'type' | 'variant' | 'endedAt'>>): HistoryFilter[] {
  const done = activities.filter((a) => a.endedAt != null)
  const types = new Set(done.map(activityTypeOf))
  const chips: HistoryFilter[] = [ALL, { kind: 'lifting' }]
  if (!done.length) return chips
  chips.push({ kind: 'activities' })
  for (const type of ACTIVITY_ORDER) {
    if (!types.has(type)) continue
    chips.push({ kind: 'type', type })
    if (type === 'tennis') {
      const variants = new Set(done.filter((a) => activityTypeOf(a) === 'tennis').map((a) => a.variant))
      if (variants.has('singles') && variants.has('doubles')) chips.push({ kind: 'type', type, variant: 'singles' }, { kind: 'type', type, variant: 'doubles' })
    }
  }
  return chips
}

const matchesType = (a: Activity, f: Extract<HistoryFilter, { kind: 'type' }>) =>
  activityTypeOf(a) === f.type && (!f.variant || a.variant === f.variant)

/* ───────────────────────── Timeline ───────────────────────── */

/**
 * Sessions and activities as one list, newest first (a session before an activity that started
 * at the same moment). Pass sessions and activities of the same time range.
 */
export function buildTimeline<S extends TimelineSession>(
  sessions: readonly S[],
  activities: readonly Activity[],
  filter: HistoryFilter = ALL,
): TimelineItem<S>[] {
  const byId = new Map(sessions.map((s) => [s.id, s]))
  const done = activities.filter((a) => a.endedAt != null)
  const items: TimelineItem<S>[] = []

  if (filter.kind === 'all' || filter.kind === 'lifting') {
    const warmups = new Map<string, Activity[]>()
    for (const a of done) {
      if (a.sessionId && byId.has(a.sessionId)) {
        const list = warmups.get(a.sessionId) ?? []
        list.push(a)
        warmups.set(a.sessionId, list)
      }
    }
    // A cool-down (a stretch session with `afterSessionId` of a session in the list) is folded under it.
    const coolDowns = new Map<string, S[]>()
    for (const s of sessions) {
      if (isStretch(s) && s.afterSessionId && byId.has(s.afterSessionId)) coolDowns.set(s.afterSessionId, [...(coolDowns.get(s.afterSessionId) ?? []), s])
    }
    for (const s of sessions) {
      if (filter.kind === 'lifting' && !isLifting(s)) continue
      if (isStretch(s) && s.afterSessionId && byId.has(s.afterSessionId)) continue
      items.push({
        kind: 'session',
        id: s.id,
        t: s.startedAt,
        session: s,
        warmups: (warmups.get(s.id) ?? []).sort((a, b) => a.startedAt - b.startedAt),
        coolDowns: (coolDowns.get(s.id) ?? []).sort((a, b) => a.startedAt - b.startedAt),
      })
    }
    if (filter.kind === 'all') {
      for (const a of done) if (!(a.sessionId && byId.has(a.sessionId))) items.push({ kind: 'activity', id: a.id, t: a.startedAt, activity: a, linkedTo: null })
    }
  } else {
    for (const a of done) {
      if (filter.kind === 'type' && !matchesType(a, filter)) continue
      items.push({ kind: 'activity', id: a.id, t: a.startedAt, activity: a, linkedTo: (a.sessionId && byId.get(a.sessionId)) || null })
    }
  }

  return items.sort((a, b) => b.t - a.t || (a.kind === b.kind ? 0 : a.kind === 'session' ? -1 : 1))
}

/* ───────────────────────── Calendar ───────────────────────── */

export type DayGlyph = { kind: 'stretch'; sessionId: string } | { kind: 'activity'; type: ActivityTypeId; activityId: string }

export const MAX_DAY_GLYPHS = 3

export interface DayMarks<S extends TimelineSession = Session> {
  /** Lifting sessions (plate colour), oldest first. */
  lifting: S[]
  /** Up to 3 glyphs for stretch sessions and stand-alone activities, oldest first. */
  glyphs: DayGlyph[]
  /** Glyphs beyond the first 3 ("+n"). */
  more: number
  /** Everything the day holds, for its accessible label. */
  activities: Activity[]
}

/**
 * Marks per local day ('YYYY-MM-DD', the day each entry STARTED). Linked warm-ups are part of
 * their workout and get no glyph; live activities are left out.
 */
export function calendarMarks<S extends TimelineSession>(sessions: readonly S[], activities: readonly Activity[]): Map<string, DayMarks<S>> {
  const out = new Map<string, DayMarks<S>>()
  const sessionIds = new Set(sessions.map((s) => s.id))
  type Entry = { t: number; glyph?: DayGlyph; session?: S; activity?: Activity }
  const perDay = new Map<string, Entry[]>()
  const push = (k: string, e: Entry) => {
    const list = perDay.get(k)
    if (list) list.push(e)
    else perDay.set(k, [e])
  }
  for (const s of sessions) {
    // A folded cool-down is part of its workout and gets no glyph (like a linked warm-up).
    if (isStretch(s) && s.afterSessionId && sessionIds.has(s.afterSessionId)) continue
    push(dayKey(s.startedAt), isStretch(s) ? { t: s.startedAt, glyph: { kind: 'stretch', sessionId: s.id } } : isLifting(s) ? { t: s.startedAt, session: s } : { t: s.startedAt })
  }
  for (const a of activities) {
    if (a.endedAt == null || (a.sessionId && sessionIds.has(a.sessionId))) continue
    push(dayKey(a.startedAt), { t: a.startedAt, glyph: { kind: 'activity', type: activityTypeOf(a), activityId: a.id }, activity: a })
  }
  for (const [k, list] of perDay) {
    list.sort((a, b) => a.t - b.t)
    const glyphs = list.flatMap((e) => (e.glyph ? [e.glyph] : []))
    out.set(k, {
      lifting: list.flatMap((e) => (e.session ? [e.session] : [])),
      glyphs: glyphs.slice(0, MAX_DAY_GLYPHS),
      more: Math.max(0, glyphs.length - MAX_DAY_GLYPHS),
      activities: list.flatMap((e) => (e.activity ? [e.activity] : [])),
    })
  }
  return out
}
