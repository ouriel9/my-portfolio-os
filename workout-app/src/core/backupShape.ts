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
 */
import type { Backup } from './repo'
import type { WorkoutSet } from './types'

type Rec = Record<string, unknown>
const isRec = (v: unknown): v is Rec => !!v && typeof v === 'object' && !Array.isArray(v)
const str = (v: unknown) => typeof v === 'string'
const num = (v: unknown) => typeof v === 'number' && Number.isFinite(v)
const numOrNull = (v: unknown) => v === null || num(v)
const optNumOrNull = (v: unknown) => v === undefined || numOrNull(v)
const arrOf = (v: unknown, ok: (r: Rec) => boolean) => Array.isArray(v) && v.every((r) => isRec(r) && ok(r))
const withId = (ok: (r: Rec) => boolean) => (r: Rec) => str(r.id) && ok(r)

const programOk = withId(
  (p) =>
    str(p.name) &&
    arrOf(p.workouts, (w) => str(w.id) && str(w.name) && arrOf(w.exercises, (e) => str(e.id) && str(e.exerciseId) && num(e.sets))),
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
const settingsOk = (s: Rec) => s.id === 'app'
const prefsOk = (p: Rec) => str(p.exerciseId)
const memoOk = (m: Rec) => str(m.exerciseId) && arrOf(m.items, (i) => str(i.key) && str(i.value))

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
    (d.exerciseMemos == null || arrOf(d.exerciseMemos, memoOk))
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
