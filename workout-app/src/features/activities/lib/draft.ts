/**
 * v3 log form model (§6.1, §10.1 rows 3 and 5). One draft serves the three ways in:
 *  - a new log (`newDraft`): start = now − duration until the lifter picks a time;
 *  - the end of a live phone-timer activity (`draftFromActivity` with its pauses): start fixed,
 *    duration = the moving time, prefilled;
 *  - an edit of a stored entry (`draftFromActivity`).
 * The draft holds canonical units (s, m, km/h, %, bpm, kcal); the screen converts for display.
 * `draftValues` turns it into the stored fields (core/activities `addActivity`, `updateActivity`,
 * `finishActivity`), and `draftEnergy` feeds the live calorie placeholder.
 */
import { activityEnergy, type ActivityEnergy, type EnergyContext } from '@/core/activityEnergy'
import { liveElapsedSec, type LiveActivityState } from '@/core/activities'
import { fillRun, paceOf, type RunField } from '@/core/distance'
import { clampEffort } from '@/core/effort'
import { activityTypeOf } from '@/core/kinds'
import type { Activity, ActivityIntensity, ActivityTypeId, ID } from '@/core/types'
import type { TennisResult } from '@/data/activities'
import { lastTennisChoice, type RepeatLast } from './recent'
import { addSegment, draftSegmentsOf, emptySegment, normalizeSegments, removeSegment, segmentComplete, type DraftSegment } from './treadmill'
import { checkActivity, FUTURE_SLACK_MS, type ActivityCheck } from './validate'

export interface ActivityDraft {
  /** Stored type; an unknown type from a newer backup keeps its id (shown as "other"). */
  type: string
  /** The entry being edited or ended; null for a new log. */
  id: ID | null
  /** True while ending a live phone-timer activity. */
  live: boolean
  startedAt: number
  /** Until the lifter picks a time, the start follows `endAnchor − duration` (§6.1). */
  startTouched: boolean
  endAnchor: number
  /** Paused milliseconds between start and end (a phone-timer entry), kept on edits. */
  pausedMs: number
  durationSec: number | null
  /** Run: distance, time and pace, any two filling the third (`setRunField`). Also treadmill / other distance. */
  distanceM: number | null
  paceSecPerKm: number | null
  /** The run fields the lifter edited, newest first. */
  runEdits: RunField[]
  elevationGainM: number | null
  /** Treadmill: at least one row. */
  segments: DraftSegment[]
  variant: string | null
  mode: string | null
  result: TennisResult | null
  score: string
  rounds: number | null
  skips: number | null
  workSec: number | null
  doubleUnders: boolean
  label: string
  intensity: ActivityIntensity | null
  hrAvg: number | null
  hrMax: number | null
  /** Typed active kcal (overrides every estimate). */
  kcal: number | null
  effort: number | null
  notes: string
  /** "Part of today's workout" (`linkableSession`). */
  sessionId: ID | null
}

const pos = (v: number | null | undefined): v is number => typeof v === 'number' && Number.isFinite(v) && v > 0
const nn = <T>(v: T | null | undefined): T | null => (v === undefined ? null : v)

export interface NewDraftOptions {
  now?: number
  /** Recent activities (any order): the tennis form preselects the last choice (decision 13). */
  recent?: ReadonlyArray<Pick<Activity, 'type' | 'variant' | 'mode' | 'startedAt'>>
  /** An "other" label chip from the type picker. */
  label?: string
  /** "Add cardio" from a live workout: linked from the start. */
  sessionId?: ID | null
  /** "Repeat last" from the "+" sheet: the last entry's choices and duration. */
  repeat?: Pick<RepeatLast, 'variant' | 'mode' | 'intensity' | 'durationSec'> | null
}

/** An empty log form for a catalog type. */
export function newDraft(type: ActivityTypeId, opts: NewDraftOptions = {}): ActivityDraft {
  const now = opts.now ?? Date.now()
  const r = opts.repeat
  const last = type === 'tennis' && opts.recent ? lastTennisChoice(opts.recent) : { variant: null, mode: null }
  const tennis = { variant: r?.variant ?? last.variant, mode: r?.mode ?? last.mode }
  const draft: ActivityDraft = {
    type,
    id: null,
    live: false,
    startedAt: now,
    startTouched: false,
    endAnchor: now,
    pausedMs: 0,
    durationSec: null,
    distanceM: null,
    paceSecPerKm: null,
    runEdits: [],
    elevationGainM: null,
    segments: [emptySegment()],
    variant: tennis.variant,
    mode: tennis.mode,
    result: null,
    score: '',
    rounds: null,
    skips: null,
    workSec: null,
    doubleUnders: false,
    label: opts.label?.trim() ?? '',
    intensity: r?.intensity ?? null,
    hrAvg: null,
    hrMax: null,
    kcal: null,
    effort: null,
    notes: '',
    sessionId: opts.sessionId ?? null,
  }
  // A repeated entry: its duration, its end at now (the start follows until a time is picked).
  return r?.durationSec ? setDuration(draft, r.durationSec) : draft
}

/**
 * The form for a stored entry. A live one (endedAt null) is being ended: pass its pauses and the
 * end time (`at`, default now); the duration is the moving time.
 */
export function draftFromActivity(a: Activity, opts: { live?: LiveActivityState; at?: number } = {}): ActivityDraft {
  const isLive = a.endedAt == null
  const end = isLive ? (opts.at ?? Date.now()) : a.endedAt!
  const durationSec = isLive ? liveElapsedSec(a.startedAt, opts.live?.pauses ?? [], end) : a.durationSec
  const pausedMs = Math.max(0, end - a.startedAt - durationSec * 1000)
  const t = activityTypeOf(a)
  return {
    type: a.type,
    id: a.id,
    live: isLive,
    startedAt: a.startedAt,
    startTouched: true,
    endAnchor: end,
    pausedMs,
    durationSec: durationSec > 0 ? durationSec : null,
    distanceM: nn(a.distanceM),
    paceSecPerKm: paceOf(a.distanceM, durationSec),
    runEdits: pos(a.distanceM) ? ['distance', 'duration'] : ['duration'],
    elevationGainM: nn(a.elevationGainM),
    segments: t === 'treadmill' ? draftSegmentsOf({ segments: a.segments, durationSec }) : [emptySegment()],
    variant: a.variant ?? null,
    mode: a.mode ?? null,
    result: a.tennis?.result ?? null,
    score: a.tennis?.score ?? '',
    rounds: nn(a.jumps?.rounds),
    skips: nn(a.jumps?.count),
    workSec: nn(a.jumps?.workSec),
    doubleUnders: !!a.jumps?.doubleUnders,
    label: a.label ?? '',
    intensity: a.intensity ?? null,
    hrAvg: nn(a.hrAvg),
    hrMax: nn(a.hrMax),
    kcal: nn(a.kcal),
    effort: nn(a.effort),
    notes: a.notes ?? '',
    sessionId: a.sessionId ?? null,
  }
}

/* ───────────────────────── Edits (pure: each returns a new draft) ───────────────────────── */

/** The start follows `endAnchor − duration` until the lifter picks a time. */
function follow(d: ActivityDraft): ActivityDraft {
  if (d.startTouched) return d
  const sec = draftDurationSec(d)
  return { ...d, startedAt: d.endAnchor - (sec ?? 0) * 1000 - d.pausedMs }
}

export function setDuration(d: ActivityDraft, sec: number | null): ActivityDraft {
  const next = { ...d, durationSec: pos(sec) ? Math.round(sec) : null }
  return follow(activityTypeOf(d) === 'run' ? refillRun(next, 'duration') : next)
}

/** The lifter picked a date and time. */
export const setStart = (d: ActivityDraft, startedAt: number): ActivityDraft => ({ ...d, startedAt, startTouched: true })

function refillRun(d: ActivityDraft, edited: RunField): ActivityDraft {
  const runEdits = [edited, ...d.runEdits.filter((f) => f !== edited)]
  const r = fillRun({ distanceM: d.distanceM, durationSec: d.durationSec, paceSecPerKm: d.paceSecPerKm }, runEdits)
  return {
    ...d,
    runEdits,
    distanceM: r.distanceM,
    durationSec: r.durationSec != null && r.durationSec > 0 ? r.durationSec : d.durationSec,
    paceSecPerKm: r.paceSecPerKm,
  }
}

/** Run: distance (m), duration (s) or pace (s/km) typed; the third fills in (§6.1). */
export function setRunField(d: ActivityDraft, field: RunField, value: number | null): ActivityDraft {
  const v = pos(value) ? value : null
  const next =
    field === 'distance' ? { ...d, distanceM: v } : field === 'pace' ? { ...d, paceSecPerKm: v } : { ...d, durationSec: v != null ? Math.round(v) : null }
  return follow(refillRun(next, field))
}

/** Treadmill: edit one segment (speed in km/h, incline %, time s). */
export function setSegment(d: ActivityDraft, i: number, patch: Partial<DraftSegment>): ActivityDraft {
  const segments = d.segments.map((s, j) => (j === i ? { ...s, ...patch } : s))
  return follow(withSegmentDuration({ ...d, segments }))
}

/** Treadmill "+ segment". */
export const addDraftSegment = (d: ActivityDraft): ActivityDraft => follow(withSegmentDuration({ ...d, segments: addSegment(d.segments, d.durationSec) }))

/** Removes a segment. Back to one segment, the entry's duration becomes that segment's own time (when it has one). */
export function removeDraftSegment(d: ActivityDraft, i: number): ActivityDraft {
  const segments = removeSegment(d.segments, i)
  const only = segments.length === 1 && pos(segments[0].durationSec) && multiSegmentSec(d.segments) != null ? segments[0].durationSec : null
  return follow(withSegmentDuration({ ...d, segments, durationSec: only ?? d.durationSec }))
}

/** With two or more timed segments, the entry's duration is their sum. */
function withSegmentDuration(d: ActivityDraft): ActivityDraft {
  const sum = multiSegmentSec(d.segments)
  return sum != null ? { ...d, durationSec: sum } : d
}

function multiSegmentSec(segs: readonly DraftSegment[]): number | null {
  const complete = segs.filter((s) => segmentComplete(s, false))
  return segs.length > 1 && complete.length > 1 ? complete.reduce((t, s) => t + s.durationSec!, 0) : null
}

/** The duration the entry will be saved with (two or more treadmill segments: their sum). */
export function draftDurationSec(d: ActivityDraft): number | null {
  if (activityTypeOf(d) === 'treadmill') {
    const sum = multiSegmentSec(d.segments)
    if (sum != null) return sum
  }
  return pos(d.durationSec) ? d.durationSec : null
}

/* ───────────────────────── Out ───────────────────────── */

/** The stored fields of a draft: what `addActivity` / `updateActivity` / `finishActivity` take. */
export type ActivityValues = Omit<Activity, 'id' | 'createdAt' | 'updatedAt' | 'source'>

/**
 * The fields to store. Only the common fields and the type's own are set; a field the lifter
 * cleared is written as null / undefined so an edit removes it. Fields this form does not show
 * (device metrics, import keys, an unknown type's own) are left out, so an edit keeps them.
 * Null while the duration is missing.
 */
export function draftValues(d: ActivityDraft): ActivityValues | null {
  const durationSec = draftDurationSec(d)
  if (durationSec == null) return null
  const t = activityTypeOf(d)
  const startedAt = d.startedAt
  const v: ActivityValues = {
    type: d.type,
    startedAt,
    endedAt: startedAt + durationSec * 1000 + d.pausedMs,
    durationSec,
    hrAvg: pos(d.hrAvg) ? Math.round(d.hrAvg) : null,
    hrMax: pos(d.hrMax) ? Math.round(d.hrMax) : null,
    kcal: d.kcal != null && Number.isFinite(d.kcal) && d.kcal >= 0 ? Math.round(d.kcal) : null,
    effort: clampEffort(d.effort),
    notes: d.notes.trim() || undefined,
    sessionId: d.sessionId,
    label: d.label.trim().replace(/\s+/g, ' ') || undefined,
  }
  if (t === 'run') {
    v.distanceM = pos(d.distanceM) ? Math.round(d.distanceM) : null
    v.elevationGainM = pos(d.elevationGainM) ? Math.round(d.elevationGainM) : null
  } else if (t === 'treadmill') {
    v.segments = normalizeSegments(d.segments, durationSec)
    v.distanceM = pos(d.distanceM) ? Math.round(d.distanceM) : null
  } else if (t === 'tennis') {
    v.variant = d.variant ?? undefined
    v.mode = d.mode ?? undefined
    const score = d.score.trim()
    v.tennis = d.result || score ? { result: d.result, score: score || null } : undefined
  } else if (t === 'jump-rope') {
    const jumps = {
      count: pos(d.skips) ? Math.round(d.skips) : null,
      rounds: pos(d.rounds) ? Math.round(d.rounds) : null,
      workSec: pos(d.workSec) ? Math.round(d.workSec) : null,
      doubleUnders: d.doubleUnders,
    }
    v.jumps = jumps.count || jumps.rounds || jumps.workSec || jumps.doubleUnders ? jumps : undefined
  } else if (d.type === 'other') {
    v.intensity = d.intensity
    v.distanceM = pos(d.distanceM) ? Math.round(d.distanceM) : null
  }
  return v
}

/**
 * An imported activity's edit: the device's fields (time, distance, elevation, segments, heart rate,
 * calories) are not part of the patch, so the next import merge never finds them changed (§7.5 rule 3);
 * the lifter's own fields (effort, notes, label, variant, mode, result, jumps, link) are.
 */
export function withoutDeviceFields(v: ActivityValues): Partial<ActivityValues> {
  const { startedAt: _s, endedAt: _e, durationSec: _d, hrAvg: _h, hrMax: _m, kcal: _k, distanceM: _dm, elevationGainM: _el, segments: _sg, ...own } = v
  void [_s, _e, _d, _h, _m, _k, _dm, _el, _sg]
  return own
}

/**
 * A tennis edit keeps what the form does not show of `tennis` (the watch's sets, points, format,
 * match id, the open-on-watch hint): the typed result and score replace only those two (design
 * §5.5). A retyped score hides the per-set rows, since they no longer match it.
 */
export function keepTennisDetail<T extends Partial<ActivityValues>>(v: T, base: Pick<Activity, 'tennis'> | undefined): T {
  if (v.type !== 'tennis' || !base?.tennis) return v
  const { result: _r, score: _s, ...detail } = base.tennis
  void [_r, _s]
  if (Object.keys(detail).length === 0) return v
  return { ...v, tennis: { ...detail, result: v.tennis?.result ?? null, score: v.tennis?.score ?? null } }
}

/**
 * The entry as it is saved when it would end in the future (more than a minute ahead of `now`): the
 * start moves back so it ends now; the duration stays (validate.ts, `ends-in-future`).
 */
export function clampEndToNow<T extends Pick<ActivityValues, 'startedAt' | 'endedAt'>>(v: T, now: number = Date.now()): T {
  if (v.endedAt == null || v.endedAt <= now + FUTURE_SLACK_MS) return v
  const shift = v.endedAt - now
  return { ...v, startedAt: v.startedAt - shift, endedAt: now }
}

/** The form's checks (blocking errors and soft warnings) for the current draft. */
export function checkDraft(d: ActivityDraft, now: number = Date.now()): ActivityCheck {
  const v = draftValues(d)
  return checkActivity({ ...(v ?? { type: d.type, label: d.label, variant: d.variant ?? undefined }), durationSec: draftDurationSec(d), segments: d.segments }, now)
}

/**
 * The live calorie placeholder ("≈ 555 kcal · from pace"): the estimate the saved entry would get.
 * Null until there is a duration. `base` keeps an edited entry's device metrics in the estimate.
 */
export function draftEnergy(d: ActivityDraft, ctx: EnergyContext = {}, base?: Pick<Activity, 'metrics' | 'source'>): ActivityEnergy | null {
  const v = draftValues(d)
  if (!v) return null
  const a: Activity = { ...v, id: d.id ?? 'draft', source: base?.source ?? 'manual', metrics: base?.metrics, createdAt: 0, updatedAt: 0 }
  return activityEnergy(a, ctx)
}

