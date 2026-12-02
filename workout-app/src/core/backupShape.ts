/**
 * Field-level check of a backup's records. Import replaces everything, so a
 * file that parses but would crash the screens (a session without endedAt
 * counts as the active workout; one without exercises breaks every list) is
 * rejected before anything is touched. Used by repo.validateBackup.
 */
import type { Backup } from './repo'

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
    (d.exercisePrefs == null || arrOf(d.exercisePrefs, prefsOk))
  )
}
