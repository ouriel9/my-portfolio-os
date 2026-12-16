/**
 * Field-level check of a backup's records. Import replaces everything, so a
 * file that parses but would crash the screens (a session without endedAt
 * counts as the active workout; one without exercises breaks every list) is
 * rejected before anything is touched. Used by repo.validateBackup.
 *
 * Referential integrity (`dropOrphanSets`): a set whose workout (sessionId) is not in
 * the file is dropped (and counted) rather than imported or failing the whole file. Such
 * a set is invisible in History, but it would still count as an extra workout in Progress
 * and feed records, charts and PREVIOUS. The rest of a hand-trimmed or partial backup is
 * still worth restoring, so the file is not rejected for it; the import summary can say
 * how many sets were left out (repo.checkBackup → droppedSets).
 * A set whose workout exists but no longer lists its exercise is kept: it still belongs
 * to a logged workout, and dropping it could destroy real data left by an older version.
 *
 * v3 (V3-SPEC §4.4): the optional `activities`, `heartRate` and `routines` arrays are checked the
 * same way (`activityOk`, `heartRateOk`, `routineOk`; at most one live activity per file), and
 * `cleanV3Data` then repairs what a hand-edited or merged file may hold instead of failing the
 * restore: duplicate `externalKey`s (the unique index would abort the whole import), orphan links
 * and orphan heart-rate series. Each repair is counted for the import summary.
 */
import type { Backup } from './repo'
import type { Activity, HeartRateSeries, Session, WorkoutSet } from './types'

type Rec = Record<string, unknown>
const isRec = (v: unknown): v is Rec => !!v && typeof v === 'object' && !Array.isArray(v)
const str = (v: unknown) => typeof v === 'string'
const num = (v: unknown) => typeof v === 'number' && Number.isFinite(v)
const numOrNull = (v: unknown) => v === null || num(v)
const optNumOrNull = (v: unknown) => v === undefined || numOrNull(v)
const optStrOrNull = (v: unknown) => v == null || str(v)
const optRec = (v: unknown) => v == null || isRec(v)
const numArray = (v: unknown) => Array.isArray(v) && v.every(num)
const arrOf = (v: unknown, ok: (r: Rec) => boolean) => Array.isArray(v) && v.every((r) => isRec(r) && ok(r))
const withId = (ok: (r: Rec) => boolean) => (r: Rec) => str(r.id) && ok(r)

const programOk = withId(
  (p) =>
    str(p.name) &&
    arrOf(p.workouts, (w) => str(w.id) && str(w.name) && arrOf(w.exercises, slotOk)),
)
const sessionOk = withId(
  (s) =>
    str(s.title) &&
    num(s.startedAt) &&
    'endedAt' in s &&
    numOrNull(s.endedAt) &&
    arrOf(s.exercises, (e) => str(e.id) && str(e.exerciseId)),
)
const setOk = withId(
  (s) =>
    str(s.sessionId) &&
    str(s.sessionExerciseId) &&
    str(s.exerciseId) &&
    str(s.kind) &&
    num(s.index) &&
    typeof s.done === 'boolean' &&
    num(s.completedAt) &&
    optNumOrNull(s.weightKg) &&
    optNumOrNull(s.reps) &&
    optNumOrNull(s.durationSec),
)
const bodyweightOk = withId((b) => str(b.day) && num(b.kg))
const exerciseOk = withId(
  (e) =>
    isRec(e.name) &&
    str(e.name.he) &&
    str(e.name.en) &&
    str(e.group) &&
    str(e.logType) &&
    Array.isArray(e.primary) &&
    Array.isArray(e.secondary) &&
    Array.isArray(e.repRange),
)
/** The v2 program-slot check, shared by programs and stretch routines. */
const slotOk = (e: Rec) => str(e.id) && str(e.exerciseId) && num(e.sets)
const settingsOk = (s: Rec) => s.id === 'app'
const prefsOk = (p: Rec) => str(p.exerciseId)
const memoOk = (m: Rec) => str(m.exerciseId) && arrOf(m.items, (i) => str(i.key) && str(i.value))

/* v3 */
const ACTIVITY_NUMBERS = ['distanceM', 'elevationGainM', 'hrAvg', 'hrMax', 'kcal', 'effort'] as const
const ACTIVITY_STRINGS = ['label', 'variant', 'mode', 'notes', 'source', 'externalKey', 'sessionId', 'intensity'] as const
export const activityOk = withId(
  (a) =>
    str(a.type) &&
    num(a.startedAt) &&
    num(a.durationSec) &&
    'endedAt' in a &&
    numOrNull(a.endedAt) &&
    ACTIVITY_NUMBERS.every((k) => optNumOrNull(a[k])) &&
    ACTIVITY_STRINGS.every((k) => optStrOrNull(a[k])) &&
    optNumOrNull(a.createdAt) &&
    optNumOrNull(a.updatedAt) &&
    (a.segments == null || arrOf(a.segments, (g) => num(g.durationSec) && num(g.speedKmh) && num(g.inclinePct))) &&
    (a.jumps == null || (isRec(a.jumps) && optNumOrNull(a.jumps.count) && optNumOrNull(a.jumps.rounds) && optNumOrNull(a.jumps.workSec))) &&
    (a.tennis == null || (isRec(a.tennis) && optStrOrNull(a.tennis.result) && optStrOrNull(a.tennis.score))) &&
    (a.importKeys == null || (Array.isArray(a.importKeys) && a.importKeys.every(str))) &&
    optRec(a.metrics),
)
/**
 * Tennis on the watch (tennis-on-the-watch design §5.5): the watch's tennis fields, each checked on
 * its own, and the result (one of the three the screens name). A malformed one is dropped by
 * `cleanV3Data` (counted), never failing the restore: the rest of the entry still comes back.
 */
const finiteRow = (v: unknown, len?: number) => Array.isArray(v) && (len == null || v.length === len) && v.every(num)
const TENNIS_CHECKS: Record<'result' | 'sets' | 'format' | 'points' | 'watch', (v: unknown) => boolean> = {
  // A result the screens do not know (a hand-edited file) would throw where its name is looked up.
  result: (v) => v === 'won' || v === 'lost' || v === 'unfinished',
  sets: (v) => Array.isArray(v) && v.length <= 5 && v.every((r) => finiteRow(r, 5)),
  format: (v) => isRec(v) && (v.sets === 1 || v.sets === 3) && ['ad', 'tb', 'mtb', 'doubles'].every((k) => typeof v[k] === 'boolean') && (v.first === 'me' || v.first === 'opp'),
  points: (v) => finiteRow(v, 2),
  watch: (v) =>
    isRec(v) &&
    str(v.mid) &&
    num(v.v) &&
    (v.from === 'summary' || v.from === 'fit') &&
    Array.isArray(v.parts) &&
    v.parts.every((p) => finiteRow(p, 4)) &&
    (v.pauses == null || (Array.isArray(v.pauses) && v.pauses.every((p) => finiteRow(p, 2)))) &&
    (v.log == null || finiteRow(v.log)) &&
    optNumOrNull(v.n),
}

/** The tennis fields of an activity that fail their check (none for a clean or a typed-only entry). */
export function badTennisFields(a: Rec): Array<keyof typeof TENNIS_CHECKS | 'watchPending'> {
  const t = a.tennis
  if (!isRec(t)) return []
  const out: Array<keyof typeof TENNIS_CHECKS | 'watchPending'> = []
  for (const k of Object.keys(TENNIS_CHECKS) as Array<keyof typeof TENNIS_CHECKS>) if (t[k] != null && !TENNIS_CHECKS[k](t[k])) out.push(k)
  if (t.watchPending != null && typeof t.watchPending !== 'boolean') out.push('watchPending')
  return out
}

export const heartRateOk = (h: Rec) =>
  str(h.ownerId) &&
  num(h.segment) &&
  num(h.t0) &&
  num(h.stepSec) &&
  (h.stepSec as number) > 0 &&
  numArray(h.bpm) &&
  (h.owner == null || h.owner === 'session' || h.owner === 'activity') &&
  optStrOrNull(h.source)
export const routineOk = withId((r) => str(r.role) && arrOf(r.exercises, slotOk) && (r.days == null || numArray(r.days)))
/** 3.2: a plan item (`PlanItem`); an unknown kind from a newer build is kept and left out on read. */
const planItemOk = withId((i) => str(i.kind) && optStrOrNull(i.workoutId) && optStrOrNull(i.routineId) && optStrOrNull(i.type) && optStrOrNull(i.label))
export const weekPlanOk = (r: Rec) => num(r.weekday) && (r.weekday as number) >= 0 && (r.weekday as number) <= 6 && arrOf(r.items, planItemOk)
export const dayPlanOk = (r: Rec) => str(r.day) && /^\d{4}-\d{2}-\d{2}$/.test(r.day as string) && arrOf(r.items, planItemOk)

/** True when every record has the fields the app reads without a fallback. */
export function backupShapeOk(d: Backup['data']): boolean {
  return (
    arrOf(d.programs, programOk) &&
    arrOf(d.sessions, sessionOk) &&
    d.sessions.filter((s) => s.endedAt === null).length <= 1 &&
    arrOf(d.sets, setOk) &&
    arrOf(d.bodyweights, bodyweightOk) &&
    arrOf(d.customExercises, exerciseOk) &&
    arrOf(d.settings, settingsOk) &&
    (d.exercisePrefs == null || arrOf(d.exercisePrefs, prefsOk)) &&
    (d.exerciseMemos == null || arrOf(d.exerciseMemos, memoOk)) &&
    // v3: optional; a file made before v3 has none of them.
    (d.activities == null || (arrOf(d.activities, activityOk) && d.activities.filter((a) => a.endedAt === null).length <= 1)) &&
    (d.heartRate == null || arrOf(d.heartRate, heartRateOk)) &&
    (d.routines == null || arrOf(d.routines, routineOk)) &&
    // 3.2: optional; a file made before 3.2 has the routines' weekday slots instead (`importBackup`).
    (d.weekPlan == null || arrOf(d.weekPlan, weekPlanOk)) &&
    (d.dayPlans == null || arrOf(d.dayPlans, dayPlanOk))
  )
}

/**
 * Splits off sets that point to no workout in the file (unknown sessionId). Run after
 * `backupShapeOk`, so every record has the fields read here.
 */
export function dropOrphanSets(d: Backup['data']): { data: Backup['data']; dropped: WorkoutSet[] } {
  const sessionIds = new Set(d.sessions.map((s) => s.id))
  const kept: WorkoutSet[] = []
  const dropped: WorkoutSet[] = []
  for (const set of d.sets) (sessionIds.has(set.sessionId) ? kept : dropped).push(set)
  return { data: dropped.length ? { ...d, sets: kept } : d, dropped }
}

/** What `cleanV3Data` repaired (all 0 for a clean file and for every v2 file). */
export interface V3Repairs {
  /** Activities dropped because another row in the file has the same `externalKey` (the newest `updatedAt` is kept). */
  duplicateActivities: number
  /** Activities whose `sessionId` pointed to no workout in the file: the link is cleared, the activity kept. */
  clearedActivityLinks: number
  /** Heart-rate series whose owner (session or activity) is not in the file: dropped. */
  droppedHeartRate: number
  /** Sessions whose `afterSessionId` pointed to no workout in the file: the link is cleared. */
  clearedAfterSession: number
  /** Tennis activities whose result or watch fields (sets, format, points, the watch's match) were malformed: those fields are left out. */
  droppedTennisFields: number
}

/** Fills what a hand-edited file may lack, and removes a null / empty `externalKey` (omit, never null). */
function tidyActivity(a: Activity): Activity {
  const raw = a as unknown as Rec
  let out: Rec | null = null
  const edit = () => (out ??= { ...raw })
  if ('externalKey' in raw && !(str(raw.externalKey) && raw.externalKey !== '')) delete edit().externalKey
  for (const k of ['label', 'variant', 'mode', 'notes'] as const) if (raw[k] === null) delete edit()[k]
  if (!str(raw.source)) edit().source = 'manual'
  if (!num(raw.createdAt)) edit().createdAt = raw.startedAt
  if (!num(raw.updatedAt)) edit().updatedAt = num(raw.createdAt) ? raw.createdAt : raw.startedAt
  return (out ?? raw) as unknown as Activity
}

/**
 * The v3 repairs of a validated file (run after `backupShapeOk` and `dropOrphanSets`):
 *  - activities are tidied (`tidyActivity`), then de-duplicated by `externalKey`: the row with the
 *    newest `updatedAt` stays (a tie keeps the later row in the file), because `bulkPut` on the
 *    unique index would throw ConstraintError and abort the whole restore;
 *  - an `Activity.sessionId` that points nowhere is cleared (null), not dropped: the activity is
 *    real data on its own;
 *  - a heart-rate series whose owner is missing is dropped (its `owner`, when set, says which
 *    table; a series without one may belong to either);
 *  - an orphan `Session.afterSessionId` is cleared;
 *  - a tennis activity's malformed watch fields (`badTennisFields`) are left out, the activity kept.
 * Returns the same `data` object when nothing changed.
 */
export function cleanV3Data(d: Backup['data']): { data: Backup['data']; repairs: V3Repairs } {
  const repairs: V3Repairs = { duplicateActivities: 0, clearedActivityLinks: 0, droppedHeartRate: 0, clearedAfterSession: 0, droppedTennisFields: 0 }
  const sessionIds = new Set(d.sessions.map((s) => s.id))
  let changed = false

  let activities = d.activities
  if (activities) {
    const tidy = activities.map(tidyActivity).map((a) => {
      const bad = badTennisFields(a as unknown as Rec)
      if (!bad.length) return a
      repairs.droppedTennisFields++
      const tennis = { ...(a.tennis as Rec) }
      for (const k of bad) delete tennis[k]
      return { ...a, tennis } as Activity
    })
    if (tidy.some((a, i) => a !== activities![i])) changed = true
    // externalKey → index of the row kept.
    const keep = new Map<string, number>()
    tidy.forEach((a, i) => {
      if (a.externalKey == null) return
      const j = keep.get(a.externalKey)
      if (j === undefined || (a.updatedAt ?? 0) >= (tidy[j].updatedAt ?? 0)) keep.set(a.externalKey, i)
    })
    const out: Activity[] = []
    tidy.forEach((a, i) => {
      if (a.externalKey != null && keep.get(a.externalKey) !== i) {
        repairs.duplicateActivities++
        return
      }
      if (a.sessionId != null && !sessionIds.has(a.sessionId)) {
        repairs.clearedActivityLinks++
        out.push({ ...a, sessionId: null })
        return
      }
      out.push(a)
    })
    if (repairs.duplicateActivities || repairs.clearedActivityLinks) changed = true
    activities = changed ? out : activities
  }

  let heartRate = d.heartRate
  if (heartRate) {
    const activityIds = new Set((activities ?? []).map((a) => a.id))
    const ownerExists = (h: HeartRateSeries) =>
      h.owner === 'session' ? sessionIds.has(h.ownerId) : h.owner === 'activity' ? activityIds.has(h.ownerId) : sessionIds.has(h.ownerId) || activityIds.has(h.ownerId)
    const kept = heartRate.filter(ownerExists)
    repairs.droppedHeartRate = heartRate.length - kept.length
    // A series without `owner` or `updatedAt` (a hand-edited file) gets them: the owner from the
    // table that holds its id (sessions first), updatedAt from t0.
    const tidy = kept.map((h) => {
      if (h.owner != null && num(h.updatedAt)) return h
      const owner = h.owner ?? (sessionIds.has(h.ownerId) ? 'session' : 'activity')
      return { ...h, owner, updatedAt: num(h.updatedAt) ? h.updatedAt : h.t0 }
    })
    if (repairs.droppedHeartRate || tidy.some((h, i) => h !== kept[i])) {
      heartRate = tidy
      changed = true
    }
  }

  let sessions = d.sessions
  if (sessions.some((s) => s.afterSessionId != null && !sessionIds.has(s.afterSessionId))) {
    sessions = sessions.map((s) => {
      if (s.afterSessionId == null || sessionIds.has(s.afterSessionId)) return s
      repairs.clearedAfterSession++
      const next: Session = { ...s }
      delete next.afterSessionId
      return next
    })
    changed = true
  }

  if (!changed) return { data: d, repairs }
  const data: Backup['data'] = { ...d, sessions }
  if (activities) data.activities = activities
  if (heartRate) data.heartRate = heartRate
  return { data, repairs }
}
