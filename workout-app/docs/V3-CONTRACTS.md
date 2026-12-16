# Spotter v3: contracts

The binding code interfaces for the v3 build. Product spec: `docs/V3-SPEC.md` (it wins on
behaviour); this file is the code each lane builds on. For everything v3 does not change,
`docs/V2-CONTRACTS.md` stays binding. Paths are relative to `workout-app/`. Need a change in a
path you do not own? Append it to `docs/v3-requests/<your-role>.md` (what, where, why, the exact
proposal); the integrator applies it.

Status: written by FOUNDATION (phase 1 foundation + the X1 tables for later phases; commits
"Spotter v3 foundation: …"). Everything below is in `src/core/**` and tested
(`npx vitest run src/core`).

## 0. Ownership map (this build)

| Role | Owns |
|---|---|
| FOUNDATION (done, ran alone first) | `src/core/**` and its tests, this file, `docs/v3-requests/` |
| ACT (phase 1; owns `src/core/**` from now on) | `src/core/**`, `src/data/activities.ts`, `src/data/compendium.ts`, `src/features/activities/**` (new), `src/features/{home,history,progress,schedule,settings,workout,focus,programs,onboarding,timer,tools}/**` (only what phase 1 needs), `src/app/**`, `src/ui/**` (additive), `e2e/activities*.spec.ts` and e2e changes for phase-1 copy |
| ANA (anatomy prototype, phase 3 P0 + P1) | `src/demo3d/**`, `src/data/anatomy/**` (new), `src/features/exercises/**` (viewer mode control, region sheet, muscle list), `src/features/settings/components/AnatomySettings.tsx` + `src/features/settings/anatomyStrings.ts` (new; the integrator mounts them), `e2e/anatomy*.spec.ts`. Never edits `src/core/**` (request it) |
| INTEGRATOR | `package.json`, `package-lock.json`, `android/**`, `garmin/**`, `.github/**`, `src/data/exercises.generated.ts` (anyone may regenerate it locally, never commit it), mounting, final wiring |

## 1. Types (`@/core/types`, all additive)

Every new field is optional or lives in a new table; no stored v1 / v2 row changes shape.

- `Session` gains `kind?: SessionKind` (`'stretch'`; missing = lifting), `routineId?`,
  `templateId?`, `afterSessionId?`, `effort?: number | null` (0–10 modified CR-10, never the set
  RPE), `metrics?: SessionMetrics`.
- `WorkoutSet` gains `startedAt?: number` (start of the working phase, focus mode) and
  `side?: 'left' | 'right' | null`.
- `ExerciseKind = 'strength' | 'stretch' | 'mobility' | 'drill'`. `ExerciseDef` gains `kind?`
  (missing = strength), `perSide?`, `sideRef?`, `stretched?: MuscleId[]`,
  `hold?: { defaultSec; pnf?: { pushSec; cue } }`, `equipmentNote?`.
- `ProgramExercise` gains `pace?: 'manual' | 'auto'`, `holdSec?`, `transitionSec?`,
  `sidePolicy?: 'both' | 'dominant-extra' | 'dominant-only'`, `extraDominantSets?`.
- **`ProgramWorkout` is unchanged** (X10), pinned by a type-level test (`core/contracts.test.ts`).
- **`MuscleGroup` is unchanged**: `'mobility'` comes in phase 4 (it changes `GROUP_MAIN_MUSCLE` to
  `Record<MuscleGroup, MuscleId | null>`; `setsPerMuscle` already treats a group without a main
  muscle as "counts nothing").
- New: `WeekdayIndex` (0 = Sunday; same as `features/schedule` `WeekdayIndex`, which may re-export
  it), `StretchRole`, `StretchRoutine`, `MetricsSource`, `SessionMetrics`, `HeartRateOwner`,
  `HeartRateSeries`, `ACTIVITY_TYPES` (`['run', 'treadmill', 'tennis', 'jump-rope', 'other']`),
  `ActivityTypeId`, `ActivitySource`, `ActivityIntensity`, `TreadmillSegment`, `Activity`
  (V3-SPEC §4.1 with `importKeys`), `DistanceUnit`, `SpeedUnit`, `Profile`.
- `Activity.type` is a plain `string`: read it through `activityTypeOf` (§4), never cast it.
- Canonical storage units: seconds, metres, km/h, %, bpm, kcal (active, typed only). Estimates
  are computed on read, never stored.

## 2. Dexie v3 (`@/core/db`)

One block, no `upgrade()` (X1). Later phases add no version unless they need a new index.

```ts
this.version(3).stores({
  activities: 'id, startedAt, type, sessionId, &externalKey',
  heartRate: '[ownerId+segment], ownerId',
  routines: 'id',
})
```

- `db.activities: EntityTable<Activity, 'id'>`, `db.heartRate: Table<HeartRateSeries, [string, number]>`,
  `db.routines: EntityTable<StretchRoutine, 'id'>`.
- **`externalKey`: omit, never null or `''`.** The `@/core/activities` writers strip it; write
  activities only through them.
- The live activity (`endedAt == null`) is found by scan (null is not indexable).
- `Session.kind` / `metrics` / `effort` / `afterSessionId`, `WorkoutSet.side` / `startedAt`: no index,
  filter in JS.
- "Delete all data" (`wipeAllData`, clears `d.tables`) covers the new tables with no change (tested).

**3.2: Dexie v4 (D48).**

- The version adds `weekPlan: 'weekday'` (`WeekPlanDay`) and `dayPlans: 'day'` (`DayPlan`, key a
  local `YYYY-MM-DD`). Both types are in `@/core/types`, `PlanItem` with them.
- The upgrade is `migrateRoutineDaysToPlan` (`@/core/migrations`). It runs once, behind a `meta`
  flag, and does two things:
  - it writes each visible routine's `days` into `weekPlan`, warm-ups before a lifting position item
    and the others after it, and skips a weekday that already has a row;
  - it removes `days` from every routine.

  Tested in `core/schemaV4.test.ts`.
- Writes go through `@/features/schedule/planData`:
  - `saveWeekday`;
  - `saveWeekdayWithLifting`, which also sets the active program's fixed day;
  - `saveDate(day, items | null)`, where null drops the date's own list.

## 3. Settings (`@/core/repo`)

| Key | Type | Default | Notes |
|---|---|---|---|
| `distanceUnit` | `'km' \| 'mi'` | from `units`: kg → km, lb → mi | Follows `units` until the lifter picks one: `updateSettings` does not store the derived value |
| `treadmillSpeedUnit` | `'kmh' \| 'mph'` | `'kmh'` | §17 decision 8: km and km/h, with a per-entry toggle |
| `profile` | `Profile` (`{ sex?, birthYear?, restingHr?, maxHr? }`) | `{}` | In every backup file (the settings row is exported). Never invent values |
| `askSessionEffort` | boolean | `true` | §17 decision 6 |
| `volumeFromWorkMap` | boolean | `false` | §17 / X7 (ANA reads it) |
| `showReasoningSplits` | boolean | `false` | ANA reads it |

- `withSettingsDefaults(row?): Settings` is the one merge rule (defaults, the derived distance unit,
  a wrong-typed v3 value read as its default, a fresh `profile` object). `getSettings` uses it.
- `distanceUnitFor(units): DistanceUnit`.
- **ACT must wire**: `src/app/settings.ts` (`useSettings`, `setSettings`, `initial`) and
  `src/features/timer/sync.ts` still merge `{ ...DEFAULT_SETTINGS, ...row }` themselves. Replace that
  with `withSettingsDefaults(row)`, or lb users read `distanceUnit: 'km'`. (`DEFAULT_SETTINGS.profile`
  is frozen, so code that mutates a settings object's profile fails loudly; build a new object.)
- Suggestion for ACT: `displayAfterImport` (`features/settings/backup.ts`) keeps the device's
  `locale`, `units`, `theme`; `distanceUnit` and `treadmillSpeedUnit` are display units too and could
  be kept the same way.

## 4. Core APIs

### `@/core/kinds`
- `isLifting(s: { kind? }): boolean`: `!s.kind` (missing, null or empty). **The only lifting test**:
  never compare `kind` with a literal, so a kind a newer build adds stays out of lifting paths.
- `isStretch(s)`, `liftingOnly(sessions)`, `finishedLifting(sessions)` (order kept).
- `isActivityTypeId(x)`, `activityTypeOf(a): ActivityTypeId` (unknown type → `'other'`, the stored
  `type` is not rewritten), `isLiveActivity(a)`.

### `@/core/activities` (every write to `activities` goes through here)
```ts
normalizeActivity<T>(a: T): T                                   // strips a null / '' externalKey
getActivity(id, d?)                                              // Promise<Activity | undefined>
activitiesInRange(start, end, d?)                                // started in [start, end), oldest first
activitiesForSession(sessionId, d?)                              // linked warm-ups, oldest first
getLiveActivity(d?)                                              // newest endedAt == null, by scan
addActivity(input: NewActivity, d?, now?)                        // finished entry; source 'manual'; endedAt = start + duration
updateActivity(id, patch, d?, now?)                              // merge + updatedAt; endedAt:null refused while another is live (ActivityError 'live-exists')
linkActivity(id, sessionId | null, d?, now?)
unlinkSessionActivities(sessionId, d?, now?): Promise<ID[]>       // "Keep" when a linked session is deleted; joins the caller's tx
moveSessionActivities(sessionId, deltaMs, d?, now?)              // moving a session moves its warm-ups; joins the caller's tx
deleteActivity(id, d?): Promise<ActivitySnapshot | null>          // takes its HR series and live pauses along
restoreActivity(snap, d?): Promise<boolean>                       // undo; false if another is live now or its externalKey was taken
startActivity({ type, variant?, mode?, label?, sessionId? }, d?, now?)  // source 'phone', endedAt null; returns the live one if any (at most one)
getLiveState(id, d?): Promise<LiveActivityState>                 // { pauses: { from, to | null }[] }
pauseActivity(id, d?, now?) / resumeActivity(id, d?, now?)       // idempotent
liveElapsedSec(startedAt, pauses, at): number                    // moving seconds, pure
isPaused(state): boolean
finishActivity(id, values?, d?, now?): Promise<Activity>          // ends + saves the form in one write; endedAt ?? now, durationSec ?? moving time; drops the pauses row
activityLiveKey(id) = `activity.live:${id}`                       // meta key (not backed up)
```
`ActivityError` codes: `'live-exists'`, `'not-found'`. The [act §11] form rules (under 1 min
rejected, soft warnings, `maxMin` "Still going?") are ACT's, in the form / catalog.

### `@/core/heartRateStore` (phase 2b fills it; pure maths is phase 2b's `@/core/heartRate`)
```ts
IMPORTED_SEGMENT = 0
putHeartRate(series, d?, now?)          // validates (segment 0 never 'watch', integer segment >= 0, stepSec > 0), stamps updatedAt
getHeartRate(ownerId, d?)               // all segments, ascending
getHeartRateSegment(ownerId, segment, d?)
nextWatchSegment(ownerId, d?)           // 1, or one past the highest stored segment
deleteHeartRate(ownerId, d?)            // returns the rows for undo
assertSeriesOk(s) / HeartRateError ('watch-segment-0' | 'bad-series')
```

### `@/core/routines` (stub; phase 4 seeds, hides and schedules)
`getRoutines(d?)` (oldest first, hidden included), `getRoutine(id, d?)`, `saveRoutine(r, d?, now?)`,
`deleteRoutine(id, d?)`. Nothing here reads or writes `programs`.

### `@/core/importCursor` (the `import.hc` meta row; phase 2a uses it)
`IMPORT_HC_KEY = 'import.hc'`, `HcImportCursor { changesToken: string | null; lastRunAt: number | null; dismissed: string[] }`,
`HC_REREAD_MS` (2 days), `isHealthConnectActivity(a)` (source `health-connect`, or an `hc:` key in
`externalKey` / `importKeys`), `cursorAfterRestore(current, fileActivities)` (pure).

### `@/core/energy` additions
- `estimateSessionEnergy({ …, kind?, excludeSec? })`: null for a non-lifting `kind` (phase 4 adds
  the stretch rule, §9.3); `excludeSec` removes linked warm-up seconds from the duration.
- `linkedWarmupSec(session, activities, now?)`: seconds of `sessionId`-linked activities inside the
  session window, each capped at its `durationSec` ([act §4.10]).
- `deviceActiveKcal(metrics, bodyweightKg, durationSec)`: `kcalActive`, else `kcalTotal − kg × h`
  (floored at 0; 75 kg default), else null (X4). The header comment no longer says watches show
  active kcal.

### `@/core/stats`, `@/core/rotation`
- `setsPerMuscle`: only `kind` missing or `'strength'` counts; a group with no main muscle adds
  nothing (no `undefined` key).
- `nextWorkout`: finished **lifting** sessions only.

## 5. Backup (`@/core/repo`, `@/core/backupShape`)

- `BACKUP_FORMAT` stays `'forma-backup'`, **`BACKUP_VERSION` stays 1**.
- `Backup['data']` gains `activities?: Activity[]`, `heartRate?: HeartRateSeries[]` (kept, §17
  decision 9), `routines?: StretchRoutine[]`. `exportBackup` always writes all three.
- Checks (a failure rejects the file, `BackupError('shape')`): `activityOk` (id, type, startedAt,
  durationSec, endedAt number | null, optional numbers number | null, optional strings string |
  null, segments numeric triples, jumps / tennis records, importKeys strings, metrics a record),
  `heartRateOk` (ownerId, segment, t0, stepSec > 0, bpm a number array, owner `session` |
  `activity` | missing), `routineOk` (id, role, slots passing the v2 slot check, days numbers), at
  most one live activity per file. Sessions with a `kind` pass the v2 `sessionOk` unchanged.
- Repairs (`cleanV3Data`, never failing the restore), counted on `CheckedBackup`:

  | Field | Meaning |
  |---|---|
  | `droppedSets` | v2: sets of a workout not in the file |
  | `duplicateActivities` | rows dropped for a repeated `externalKey` (the newest `updatedAt` stays; a tie keeps the later row) |
  | `clearedActivityLinks` | `Activity.sessionId` pointing nowhere, set to null (the activity is kept) |
  | `droppedHeartRate` | series whose owner is not in the file |
  | `clearedAfterSession` | `Session.afterSessionId` pointing nowhere, removed |

  A null / empty `externalKey` and a null label / variant / mode / notes are removed, a missing
  `source` reads `'manual'`, missing `createdAt` / `updatedAt` read `startedAt`. A series without
  `owner` takes it from the table that holds its id (sessions first), a missing `updatedAt` reads
  `t0`. A clean file (and every v2 file) comes back as the same object with every count 0.
- `importImpact(backup, d?): Promise<ImportImpact>` (read-only, for the confirmation, §10.1 row 16):
  `activitiesRemoved` (phone activities the file does not hold by id or by `externalKey` /
  `importKeys`), `liveActivityRemoved`, `heartRateRemoved`, `routinesRemoved`.
- `importBackup` (replace-all, one transaction): also clears and refills `activities`, `heartRate`,
  `routines`; keeps `activity.live:<id>` pauses only for a live activity the file holds; resets
  `import.hc` (`cursorAfterRestore`: token cleared, `lastRunAt` = newest Health Connect start in the
  file − 2 days or null, `dismissed` kept; no row written when there is nothing to keep).
- A real Spotter 2.0 export, `src/core/fixtures/v2-backup.json` (written by the v2 code before any v3
  change), restores unchanged (`core/backupV3.test.ts`).
- **3.2:**
  - `Backup['data']` gains `weekPlan?: WeekPlanDay[]` and `dayPlans?: DayPlan[]`. `exportBackup`
    writes both, and they are checked by `weekPlanOk` and `dayPlanOk`.
  - `importBackup` clears and refills both tables. For a file without `weekPlan` (from before 3.2),
    it builds the weekly plan from the routines' `days` (`planFromRoutines`) and stores the routines
    without `days`.
- **TODO (phase 2b, not code yet):** after a restore, pending native watch files
  (`files/watch/<sid>.jsonl`, V3-SPEC §7.4) whose session is not in the file must be deleted, so a
  later drain cannot attach heart rate to a session that no longer exists. Plan: the settings import
  flow calls the plugin's `dropWatchMetrics(keepSids)` with the file's session ids right after
  `importBackup` resolves (it is native state, outside the Dexie transaction).
- `meta` is still not backed up.

## 6. The §4.5 "kind" checklist

Done in `src/core` (each with a test in `core/kinds.test.ts` or `core/contracts.test.ts`):

| Path | Rule | Test |
|---|---|---|
| `rotation.nextWorkout` | lifting only (explicit `isLifting`) | "a stretch session never moves the rotation" |
| `stats.setsPerMuscle` | strength items only; null main muscle counts nothing | "a mobility item with an empty primary adds nothing" |
| `energy.estimateSessionEnergy` | lifting only; linked warm-up seconds removed | "is for lifting sessions only", "removes the minutes of a linked warm-up" |
| `repo.getActiveSession` / `startSession` | unchanged: one live session of any kind; v2 signature (kind and routine come in phase 4). A live activity never blocks a workout (separate table) | v2 tests |
| `repo.finishSession` | unchanged (stretch holds are sets) | `contracts.test.ts` finishes a stretch session |
| programs (X10) | routines never touch `programs` rows; `ProgramWorkout` gains no field | `contracts.test.ts` |

**For ACT** (feature paths; each needs a test, V3-SPEC §12.1):

| Path (today) | v3 rule |
|---|---|
| `features/home/train.ts` `lastRotationSession`, `breakDays`, `breakNote`, `buildWeek`, `weekSessionCount`; `useTrain.ts` (last finished, durations per workout, week streak, starts) | lifting only (`isLifting` / `finishedLifting`); `buildWeek` takes optional `activities` and returns `activities: ActivityRef[]` per day; "+ n" clause (§6.3). Week streak lifting only (§17 decision 5) |
| `features/schedule/schedule.ts` `trainedDays`, `trainedOn`, `missedWorkout`, `scheduleWeek`, `weekProgress`, `trainedWorkout` | phase 1: `scheduleWeek` takes optional `activities` → `activities` per day; `DayState`, `weekProgress`, `missedWorkout` unchanged (activities are not sessions). Filter sessions with `isLifting` before `trainedOn` so a newer backup's stretch session never marks a lifting day (the phase 4 `trainedOn(sessions, day, kind)` comes later) |
| `src/native/reminders.ts` `reminderPlan` | lifting days only: no change in phase 1 (it reads program days, never sessions or activities) |
| `features/progress/data.ts` `useTrainingData`, `buildIndex`, `useWeekSessions`, `sessionEnergy`; `progress/lib/weeks.ts` `weekWorkouts`; `prFeed.ts`; `WeeklyMuscleSets`, `TrainedExercises` | lifting only for counts, PRs, e1RM, PREVIOUS, hard sets; `sessionEnergy` passes `kind` and `excludeSec: linkedWarmupSec(session, activities)`; the week card adds activities and their kcal (lifting + activities, active) |
| `features/history/HistoryPage.tsx`, `components/MonthCalendar.tsx`, `history/data.ts` | merged timeline with activities; plate colour only for lifting, glyphs for activities / stretch; activities linked to a session fold into it |
| `history/data.ts` `moveSession` | also `moveSessionActivities(sessionId, delta)` in the same transaction (add `d.activities` to its scope) |
| session delete (`repo.deleteSession` + history undo) | core does not touch linked activities or heart rate. The history flow asks (§6.5): Keep (default) → `unlinkSessionActivities` (undo: `linkActivity` each id); Delete → `deleteActivity` each (undo: `restoreActivity`). Phase 2b adds the session's heart-rate rows to the session snapshot (`deleteHeartRate` / `bulkPut`) |
| `workout/data.ts`, `workout/components/FinishSheet.tsx` | finish sheet: optional effort 0–10 when `askSessionEffort` (writes `Session.effort` via `updateSession`); never mixed with set RPE |
| `features/settings/backup.ts` `summarizeBackup`, `components/DataSection.tsx` | show `importImpact(...).activitiesRemoved` (§10.1 row 16) and the new `CheckedBackup` counts beside `droppedSets` |
| Focus mode, native session bridge, watch `state` | lifting and stretch sessions, never activities (unchanged in phase 1) |

## 7. What each lane wires

- **ACT**: everything in §6 "For ACT"; `src/app/settings.ts` and `features/timer/sync.ts` to
  `withSettingsDefaults` (§3); the activities feature on `@/core/activities` (never write
  `db.activities` directly); the catalog and Compendium in `src/data/activities.ts` /
  `src/data/compendium.ts` (calorie maths may live in `src/core` too, which ACT now owns); Settings
  rows for distance unit and profile (§10.1 row 15); the import confirmation counts (row 16).
- **ANA**: read `volumeFromWorkMap` / `showReasoningSplits` through `useSettings()` (`@/app/settings`);
  writes go through `setSettings`. The viewer mode is per device: `forma.demo3d.mode` in
  localStorage (try / catch, working default). No core change is needed for P0 / P1; request one if
  it is.
- **INTEGRATOR**: mount ANA's `AnatomySettings` in `SettingsPage`; apply `docs/v3-requests/*`.

## 8. Keys

- `meta` (device state, not backed up): `activity.live:<id>` (`LiveActivityState`), `import.hc`
  (`HcImportCursor`), plus the v2 rows.
- localStorage: `forma.demo3d.mode`, `forma.history.filter` (V3-SPEC §4.1); every new key uses the
  `forma.` prefix.

## 9. Not built here (by design)

Phase 2a / 2b / 4 / 5 / 6 logic: the Health Connect and FIT import and `@/core/importDedupe`,
`@/core/heartRate` maths, the watch recorder, routine seeding / hiding / weekday slots,
`trainedOn(…, kind)`, `startSession` with `kind` / `routine`, `MuscleGroup` `'mobility'`, the
phase 2a / 2b / 4 settings keys (`healthConnectImport`, `garminRecord`, `watchHeartRate`,
`openWatchApp`, `dominantHand`, `backhand`, `guidedTicks`, `guidedVoice`).

## 10. Native (FOCUS-NATIVE, V3-WORKOUT-UX §6.2 open details)

Decided by the FOCUS-NATIVE lane for the workout card, the rest timer and the live activity. The
TypeScript side (`src/native/**`, owned by FOCUS-APP) mirrors these shapes; everything is additive
and optional, so an older JS build keeps working.

### 10.1 Plan, step and snapshot fields native reads

| Field | Native use | Missing → |
|---|---|---|
| `plan.notificationStyle` | the §4.2 choice, remade on `start()` when it changes and on `refreshCard()` | `'auto'` |
| `plan.debugForceLive` (new, optional) | the hidden developer setting of §4.2 (s25) | `false` |
| `plan.garminRecord` | "השעון לא מקליט" (`ws_sub_norec`, `ws_c_norec`) until the watch says `hello` | `false` |
| `plan.earbudChime` | the route-NONE chime (§4.10) | `true` |
| `plan.weekNo` | DONE text "אימון שלישי השבוע" | no week part |
| `step.memo` (≤ 40), `step.superset`, `step.kind`, `step.targetReps`, `step.incrementKg` | §4.6 copy and actions | no memo; `targetReps` falls back to `step.reps`; no weight steps |
| `snapshot.lastLogAt` | both 2 s guards and the 3.0.1 start guard (§2.6) | no guard |
| `snapshot.next {reps, weightKg}` | `goValues` in rest | planned values |
| `snapshot.logged.{exerciseIndex, setNo, reps, weightKg, pr, moment, momentValue, source}` | REST copy, the reps action, `pr` | `reps` falls back to `pendingReps` in rest |
| `snapshot.prCount` | DONE title | 0 |
| `snapshot.pausedAt`, `snapshot.pace` (phase 4, optional) | WORKING · paused | not paused |

`intro` (§2.2) is computed natively from `plan.exerciseSets[step.exerciseIndex].done` (plus the
sets logged natively since the snapshot) when `exerciseSets` is sent, otherwise from
`logged.exerciseIndex` and `step.setIndex == 0`. Send `exerciseSets` (indexed by `exerciseIndex`)
for exact parity.

### 10.2 Commands (queue entries, `drainEvents()` and the `'event'` listener)

`{ c, v?, id?, r?, w?, at, seq, source }`. `w` is present only when the command carries a weight
(`null` = bodyweight). New names: `log {id, r?}`, `next {id, r?, w?}`. `reps {v, id?}`,
`adjustRest {v, id?}` and `undo {id?}` gain the optional id; 3.0.1: so do `start {id?}` (the card's "▶ התחלת סט") and `finish {id?}`. The mirror applies the §2.5 / §2.6
rules; decisions where the spec leaves room:

- The undo id rules (newest undo entry logged that set; no-op within `UNDO_GUARD_MS` = 2 s of that
  LOG) apply only when `id` is given. A v2 watch's BACK (no id) undoes the newest native entry, as
  in v2.
- A native undo restores the whole before-cursor, `lastLogAt` included, so a fresh LOG or start right
  after an undo is not blocked by a guard.
- The start / done bounce guards (3.0.1, UX §2.6), for `source: 'notification'` only (the watch and the
  music buttons are exempt): a `start` within `START_GUARD_MS` (2 s) of `lastLogAt`, and a `log` or
  `finish` within `SET_GUARD_MS` (3 s) of `phaseStartedAt` in `working`, change nothing
  (`WorkoutMirror.tapAllowed`, row 3b of the log path; an auto-paced hold keeps `LOG_GUARD_MS`, as
  `endGuardMs` on both sides). A `start` or `finish` naming another set does
  nothing. 3.0.1 removed the 15 s undo window: the card never offers undo outside DONE.
- Every press is queued, also a no-op one (JS decides with the real reducer), except presses
  dropped by the receiver's set-id check before they reach the mirror: none are. The mirror's
  no-op still queues the command so JS sees what the owner pressed.
- `logged.startedAt` (native only, not sent to JS) is `setStartAt` of §2.7; JS computes its own.

### 10.3 Plugin `WorkoutSession` (Android)

```ts
start(plan, snapshot): Promise<void>                       // unchanged; remakes the §4.2 choice when
                                                           // plan.notificationStyle / debugForceLive changed
update(snapshot): Promise<{ accepted: boolean; needsStart: boolean }>   // unchanged
stop(o?: { nativeSeq?: number; reason?: 'save' | 'discard' | 'end' }): Promise<void>
refreshCard(): Promise<{ liveCard: 'promoted' | 'classic' | 'none' }>
openPromotionSettings(): Promise<{ opened: boolean }>       // falls back to the app's notification settings
openSettings(): Promise<{ opened: boolean }>                // the app's notification settings
restore(): Promise<{
  active: boolean                 // a live (not SAVED) session is held natively
  pendingSave: boolean            // nativeSave() ran: replay `commands` onto `snapshot`, write, finish
  sessionId?: string
  plan?: SessionPlan              // as JS last sent it
  snapshot?: SessionSnapshot      // the last JS snapshot (not the derived native state)
  commands?: NativeCommand[]      // every unacknowledged command, oldest first (not marked delivered)
  savedAt?: number                // when nativeSave() ran
}>
checkPermissions() / requestPermissions(): { notifications, promoted?, exactAlarm?, liveCard }
addListener('card', (e: { liveCard: 'promoted' | 'classic' | 'none' }) => void)
```

- **Acknowledgement.** `stop()` clears the plan, snapshot and queue only when the queue is empty or
  `o.nativeSeq` is at or past the last queued `seq`. Otherwise it ends the card and the service and
  keeps them for `restore()` (`active: false`, `commands` non-empty). `stop({reason: 'save',
  nativeSeq})` after a pending-save replay also cancels the SAVED card. A plain `start()` /
  `update()` acknowledges through `snapshot.nativeSeq` as in v2.
- **`liveCard`** is what is shown: `'promoted'` only after the `FLAG_PROMOTED_ONGOING` check;
  `'none'` when no card can be posted (notifications off or no session).

### 10.4 Live activity (same plugin; `src/native/liveActivity.ts` wraps it)

```ts
activityStart(a: { sid: string; type: 'tennis' | 'run' | 'treadmill' | 'jumprope' | string
                 ; label: string; startedAt: number; pausedAt?: number | null; pausedMs: number
                 ; checkAt: number; locale?: 'he' | 'en' | 'fr'; notificationStyle?: 'auto' | 'card' | 'live' }): Promise<void>
activityUpdate(a: Partial<same> & { sid: string }): Promise<void>
activityStop(o: { sid: string }): Promise<void>
activityDrain(): Promise<{ commands: { sid: string; c: 'pause' | 'resume'; at: number }[] }>  // returns and clears
addListener('activity', (e: { commands: { sid; c; at }[] }) => void)      // the same entries, as they happen
```

- `label` is the full title ("טניס · זוגות"); the PAUSED title appends " · בהשהיה" natively.
- Card 7404 and "Still going?" 7405 open the route `/activity/live`; their End button opens
  `/activity/live/end` (the End form; a path, because wouter keeps a hash query in the path). Both need an unlock.
- `checkAt` arms an inexact alarm for 7405; `activityStop` cancels 7404, 7405 and the alarm.

### 10.5 Rest timer (`RestTimer` plugin)

- The start / update patch gains optional `locale: 'he' | 'en' | 'fr'` (the action and channel labels come
  from the `rt_*` resources in that locale; without it, a Hebrew letter in the title picks `he`),
  and optional `notificationStyle` / `debugForceLive` (the §4.2 choice; default CLASSIC).
- The shade's buttons are fixed at `+30 s` / `−15 s` (§4.17), whatever `stepSec` says. A resume from
  the PAUSED card emits the action name `'resume'` (adopted like any native change).
- Titles and bodies are shown with every bidi control removed (B2, the E6 fix).

### 10.6 Watch idle after a native save (V3-WORKOUT-UX §4.12, V3-SPEC §5.2)

The idle `state` gains `ls` (the session id that just ended) and `le: 'save' | 'discard'` for 10
minutes after `nativeSave()`. The phone parses `{t: 'rec', p: 1, sid, st: 'started' | 'saved' |
'discarded' | 'failed'}`; `saved`, `discarded` or `failed` for that `sid` ends the save grace early.

### 10.7 Constants (`WorkoutNotifications`)

`AUTO_LIVE_VERIFIED`, `AUTO_LIVE_SAMSUNG`, `CLASSIC_COMPACT_ACTIONS`, `NATIVE_REST_CUE`: all
`false` in this build. Flipped only by the checks named in V3-WORKOUT-UX §4.2–4.10.

### 10.8 Card geometry (owner directive, CLASSIC)

| Part | Size |
|---|---|
| Expanded | 16 dp padding; hero 56 dp (GO load by glyph count: ≤ 4 → 56, 5 → 48, 6 → 42, 7 → 36, 8+ → 32) beside a column of title (18 sp, ≤ 2 lines) and text (15 sp, 1 line); title and text follow the font scale up to 1.2× (sized in dp at run time) so the card stays ≤ 252 dp at 1.3 and 2.0; primary button full width × 64 dp, label 20 dp; up to two secondary buttons, 56 dp tall (two: half width each; one: full width), labels 17 dp; 8 dp gaps. About 236 dp with three buttons |
| Collapsed | 48 dp row: hero 28 dp (GO load: ≤ 4 glyphs → 28, 5–6 → 22, 7+ → 18; max 72 dp wide); title 14 dp bold / text 12 dp; pill 48 dp tall, at least 96 dp wide, label 16 dp bold; 6 dp gaps |
| Collapsed width budget | text column = content width − hero − 96 − 12. 411 dp: 288 → REST ≈ 124 / GO ≥ 108; 384 dp: 261 → 97 / ≥ 81 (One UI ≈ 245 → 81 / ≥ 65); 360 dp: 237 → 73 / ≥ 57. s21 asserts the title view ≥ 56 dp wide, the pill ≥ 96 × 48 dp, the primary button ≥ 64 dp tall at the full content width, secondary buttons ≥ 56 dp, and the expanded view ≤ 252 dp |
| Heads-up 7302 | ≤ 88 dp: title / text beside one big button (56 dp tall, ≥ 112 dp wide). The `+30 s` action is carried as a wearable action (`WearableExtender`), so the phone shows only the big button |

## 11. Workout screen (FOCUS-APP, V3-WORKOUT-UX §2, §6.2–6.4)

Frozen by the FOCUS-APP lane. The TypeScript shapes are in `src/native/workoutSession.ts`,
`src/native/liveActivity.ts` and `src/features/focus/machine.ts`; they match §10 field for field.

### 11.1 Reducer (`machine.ts`)

- Events: `LOG {at, setId?, reps?, source?}`, `SET_NEXT {at, setId?, reps?, weightKg?}`; `UNDO`,
  `SET_REPS` and `ADJUST_REST` gain an optional `setId`. Constants `LOG_GUARD_MS = UNDO_GUARD_MS =
  2000`, `SET_WINDOW_MAX_SEC = 90`, `EARLY_SET_EST_SEC = 45`. Exported pure helpers: `goValues(state,
  set)`, `setStartAt(state, at)`.
- `REOPEN {at, setId}` (W3-A13, DONE only): the skipped set `setId` is open again and the cursor goes to
  it (`ready`), one undo entry. The DONE view's "Back to the skipped sets" sends it with the first
  skipped set when the newest step was a log (when the newest steps were skips it still undoes them).
  App-only: no notification, music button or watch sends it, so the native mirror has no command for
  it; it takes the result from the next snapshot (cursor step and counts).
- LOG follows the §2.5 table, plus **row 3b**: in `working`, a LOG within `LOG_GUARD_MS` of
  `phaseStartedAt` does nothing (a bouncy double tap on "start hold" cannot end the hold at once);
  3.0.1: from the card or the app (`source` `notification` / `app`) the guard is `SET_GUARD_MS`
  (3 s), except on an auto-paced hold (`endGuardMs`, UX §2.6). The mirror applies the same row.
- `state.lastLogAt` is set by every LOG that logs a set and by a TAP that ends a set; an undo restores
  the before-state's value. Every undo entry carries `at` and, for a log, `source`.
- `SET_NEXT` in `ready` and `working` edits the pending values (as `SET_REPS` / `SET_WEIGHT`); in
  `rest` it merges into `cursor.next`. `reconcile`, skip and jump in rest drop `next`.
- `NativeCommand` gains `id?`, `r?`, `w?` (`w: null` = bodyweight); names `log` → LOG, `next` →
  SET_NEXT (dropped when it carries neither `r` nor `w`); `reps {id}`, `adjustRest {id}`, `undo {id}`
  pass the id on. The Android parser drops `log` / `next` without an `id`.
- The `logSet` effect gains `startedAt` (§2.7), written to `WorkoutSet.startedAt`; `restoreSet`
  clears it. A timed set is `logType === 'duration'` in JS and `step.durationSec != null` natively:
  the same set unless a timed exercise has no target time at all.

### 11.2 Snapshot and plan fields (all optional)

| Field | Set by `toSessionPlan` / `toSnapshot` |
|---|---|
| `plan.notificationStyle`, `debugForceLive`, `garminRecord`, `earbudChime` | the settings of §11.5 |
| `plan.weekNo` | this lifting workout's number in its week, from 1 |
| `plan.restDisplay`, `plan.watchFields` | 3.2.0: `restDisplayBits(settings)` (absent when 0) and `watchFieldCodes(settings.watchFields)` (`features/timer/restDisplay.ts`, `core/watchFields.ts`); native parses them in `WorkoutSessionJson.plan` |
| `step.memo` | the station memo "key value" items joined " · ", cut to 40 characters at a word boundary |
| `step.superset` | the step after a 0 s transition inside a superset group (not a drop set) |
| `step.targetReps` | the slot's `repMax`; null for a timed set |
| `step.mv` | 3.2.0 (D71): with `watchRepCount`, the exercise's movement class (`repMotion`); absent for a timed set and an exercise without one. Native keeps 1–6, else 0 (`WorkoutSessionJson.step`) |
| `step.incrementKg` | the exercise's weight step; null for bodyweight and timed sets |
| `snapshot.lastLogAt`, `next`, `prCount`, `pausedAt`, `pace` | from the focus state |
| `snapshot.logged.exerciseIndex`, `reps`, `weightKg`, `source`, `pr`, `moment`, `momentValue` | the logged set; `pr` / `moment*` / `prCount` come from the caller (the moments of §3.6) |

`stepIndex` stays 0 (the plan's steps are the remaining walk from the cursor) and `exerciseSets` is
always sent: `intro` reads it.

### 11.3 `liveView(plan, snapshot, now)` (`src/features/focus/liveView.ts`)

Output, every key always present: `{state: 'go' | 'rest' | 'working' | 'done', setId,
loggedSetId, last10, late, intro, nextExercise, started, lastSet, superset, drop, paused, pr,
justLogged, go: {reps, weightKg} | null, goAt, restLeftMs, lateMs}` (3.0.1: no `undoWindow`); numbers are epoch
or milliseconds, `null` when they do not apply. Decisions beyond the §2.3 pseudo-code:

- `done` when the phase is `done` or the cursor step is missing; every flag false, all values null.
- A rest is "zero" when `restSec` is null or ≤ 0, or `restEndsAt` is null: GO at once, never late.
- `intro` (GO only): `plan.exerciseSets[step.exerciseIndex].done === 0`; without `exerciseSets`,
  `step.setIndex === 0` and the logged set is not of the same exercise.
- `justLogged`: `0 ≤ now − lastLogAt < 2000`, false in `done`. (3.0.1 removed `undoWindow`.)
- `lastSet`: `step.kind !== 'warmup' && step.setNo === step.setCount`.
- `superset` / `drop` (GO after a 0 s transition, `logged` set): `drop` when the step's kind is
  `drop`; `superset` otherwise, unless `step.superset === false` (an exercise whose own rest is 0 s).
- `pr`: `logged.pr === true`. `nextExercise` (REST only): `logged.exerciseIndex` is known and differs.
- `started`: phase `working` on a set that is not timed and not auto-paced (shown as GO).
  `paused`: WORKING with `pausedAt` set.
- `go` = `goValues` (null in WORKING and DONE); `goAt` = `restEndsAt` in a rest, `phaseStartedAt` in
  `ready` and GO · started; `restLeftMs` in REST; `lateMs` = `now − restEndsAt` in GO after a counted
  rest (`late` when ≥ 1000).

**Fixture** `src/features/focus/__fixtures__/liveView.json`: `{version: 1, constants: {LOG_GUARD_MS,
START_GUARD_MS, SET_GUARD_MS, LAST10_MS, LATE_MS}, plans: {<key>: SessionPlan}, cases: [{name, plan: <key>,
snapshot, now, expect: <the output above>}], presses: [{name, plan: <key>, snapshot, commands: [{c, at, id,
source, r?}], now, expect}]}` (3.0.1 added `presses`: the commands are replayed in order on the snapshot, by
the reducer in JS and by `WorkoutMirror.press` in Java, and the resulting view must equal `expect`).
Generated from `liveViewCases.ts` (`UPDATE_FIXTURES=1 npx vitest run src/features/focus/liveView.test.ts`);
the JS test fails when the file and the generator differ.

### 11.4 Watch keys (`toWatchState`) and commands

- `ot: 1` in every non-idle state. `sk` (exerciseIndex × 100 + setIndex) whenever there is a cursor
  step (not in `done`). `nr` (the GO target's reps), `gn` (the logged set's number) and `pr: 1` (the
  logged set is a record) in rest. `mm` (the memo, ≤ 24 characters at a word boundary) in REST · next
  exercise and GO · intro.
- `log {sk}` → `{c: 'log', id}`; `nreps {v, sk}` → `{c: 'next', id, r: v}`. `sk` maps to a set id
  through the plan the phone holds; a key the plan does not know drops the command
  (`watchCommandToNative(msg, plan)`).
- D38: `start {sk}` → `{c: 'start', id}` (a 3.0.x phone ignores `sk`). Sync v4 (§15):
  `toWatchState(plan, snapshot, now, focus?)` returns `WatchStateV4` with `cy`, `ps`, `re`, `pu`, `nd`
  and, given `focus`, `nn`; `NativeCommand` gains `wg: 1`, `uk: 'start'` and an `id` on `endRest`
  (`nativeToEvent` maps them to the machine's TAP / LOG / UNDO / END_REST).

### 11.5 Settings (`@/core/repo`) and repository operations

- `screenAwake: 'smart' | 'always' | 'off'` (default `'smart'`), `notificationStyle: 'auto' | 'card' |
  'live'` (`'auto'`), `earbudChime` (true), `debugForceLive` (false, hidden), `garminRecord` (true).
- 3.2.0: `restCountUp` (false), `restShowTotal` (false) (D57); `watchFields: WatchFieldId[]` (default
  `['time', 'set', 'hr', 'sync']`, unknown and repeated entries dropped on read, D56). Phone screens that
  show a rest count read them through `restClock(leftSec, totalSec, settings)` → `{count, total}`
  (`features/timer/restDisplay.ts`); the phone draws it with `features/timer/RestCount` (D64).
- 3.2.0: `watchRepCount` (false, D71): each counted step carries `mv` (`SessionPlanOptions.repCount`).
- Migration (§6.4): a stored `screenAwake` wins; otherwise the old `keepScreenOn` true → `'always'`,
  false → `'off'`, absent → `'smart'`. `keepScreenOn` is always written back as `screenAwake !==
  'off'`, so an older build and an older backup keep working.
- `replaceSessionExerciseAt(sessionId, exerciseIndex, exerciseId)` → `{session, undo} | null`;
  `undoReplaceSessionExercise(undo)`: the open sets come back with their values; sets logged since
  stay under the new exercise. (The v2 `replaceSessionExercise(sessionId, seId, ex)` is unchanged.)
- `moveSessionExerciseToEnd(sessionId, exerciseIndex)` → `{session, order} | null` (the whole
  superset block moves); `restoreSessionExerciseOrder(sessionId, order)`.

### 11.6 Live activity (`src/native/liveActivity.ts`)

`getLiveActivity()` → `{available, start(a), update(a), stop(sid), drain(), addListener(cb)}` over the
§10.4 plugin methods; a web no-op elsewhere. Calls never reject; `drain()` parses defensively.

## 12. Garmin 2a: Health Connect and FIT / ZIP import (GARMIN-2A, V3-SPEC §7.5, §7.6, §10.2 rows 22–25, 46)

### 12.1 Android plugin `HealthConnect` (Kotlin, `android/app/src/main/java/app/forma/training/health/`)

- `HealthConnectPlugin.kt` (`@CapacitorPlugin(name = "HealthConnect")`, registered in `MainActivity`),
  `HealthConnectRules.kt` (pure rules, unit tested), `HealthPermissionsRationaleActivity.kt` and
  `res/layout/hc_rationale.xml`, `res/values{,-iw,-night}/health_connect*.xml`. Client
  `androidx.health.connect:connect-client` 1.1.0; the app module builds Kotlin; `minSdk` 26.
- Manifest: exactly eight reads (`READ_EXERCISE`, `READ_HEART_RATE`, `READ_TOTAL_CALORIES_BURNED`,
  `READ_ACTIVE_CALORIES_BURNED`, `READ_DISTANCE`, `READ_SPEED`, `READ_RESTING_HEART_RATE`,
  `READ_HEALTH_DATA_HISTORY`); no
  background read, no route, no write. `<queries>` for `com.google.android.apps.healthdata`; the
  rationale activity on `androidx.health.ACTION_SHOW_PERMISSIONS_RATIONALE`; the Android 14+
  `activity-alias` `.ViewPermissionUsageActivity` (`VIEW_PERMISSION_USAGE` +
  `HEALTH_PERMISSIONS`, guarded by `START_VIEW_PERMISSION_USAGE`) pointing at the same activity.
- Methods (all resolve JSON; errors reject with `code` `UNAVAILABLE | PERMISSION | RATE_LIMITED | IO |
  INVALID_ARGUMENT | FAILED`):
  - `getStatus()` → `{sdk: 'available' | 'update-required' | 'unavailable', androidSdk, builtIn,
    providerInstalled, garminInstalled, historyAvailable, granted: HcPermission[], error?}`;
    `HcPermission = 'exercise' | 'heartRate' | 'totalCalories' | 'activeCalories' | 'distance' | 'speed'
    | 'history'`.
  - `requestAccess({history})` → `{granted}`: Health Connect's own permission screen for the six reads
    (plus history when offered and asked), then the grants are read again. (Named so because
    Capacitor's `Plugin` already has `requestPermissions`.)
  - `open({target: 'settings' | 'store' | 'garmin'})` → `{opened}`.
  - `getChangesToken()` → `{token}` (exercise sessions + the record types read).
  - `getChanges({token})` → `{upserts: HcSession[], deletions: string[], nextToken?, hasMore,
    expired}`; an expired or unknown token resolves `expired: true` (never rejects for it). Upserts are
    Garmin-origin `ExerciseSessionRecord`s only.
  - `readSessions({start, end, pageToken?})` → `{sessions, pageToken?}` (data origin
    `com.garmin.android.apps.connectmobile`, page size 100, oldest first).
  - `readDetails({start, end})` → `{hr: {t[], bpm[]}, kcalTotal?, kcalActive?, distanceM?, speedMps?}`;
    each metric only when its read is granted; heart rate 25–250 bpm, sorted, at most 50 pages.
  - `HcSession = {id, start, end, type, title?, origin, modified, zoneOffsetSec?, segments: {start, end,
    type}[], laps}` (epoch ms; `type` = `EXERCISE_TYPE_*`; segment type 39 = pause).
- JS bridge `src/native/healthConnect.ts`: `getHealthConnect()` → the plugin (Android), else
  `window.__spotterHealthConnect` (an e2e stand-in, web builds only), else a no-op whose status is
  `unavailable`. Results are checked (`normalizeStatus`), errors become `HealthConnectError(code)`.
  `HC_READS`, `HC_REQUIRED` (`exercise`), `BUILT_IN_HC_SDK` (34).

### 12.2 Pipeline

- Mapping `@/core/importMap`: `candidateFromHealthConnect(session, details)` and (FIT)
  `@/core/fit/candidates.candidatesFromFit(name, bytes)` both yield `ImportCandidate {key, source,
  kind: 'activity' | 'strength' | 'stretch' | 'walk', type | null, label?, startedAt, endedAt,
  durationSec (moving), distanceM?, metrics (raw device summary, X4), hr? (1 Hz), own?, origin,
  title?}`. Keys: `hc:<metadata.id>`, `fit:<fnv1a of the file>:<start s>`. The §7.5 table: run,
  treadmill (no variant), tennis; generic workout / HIIT → `type: null` (the lifter picks); stretching,
  yoga, other named sports → `other` with a label; walks only with `walks`; Strength → backfill only.
- FIT: in-house decoder `@/core/fit/decode` (developer fields, compressed timestamps, chained files,
  CRC and truncation reported, never thrown); ZIP via `fflate` 0.8.3 (`@/core/fit/zip`: 32 MB per
  entry, 128 MB in all, 500 entries); both load as their own chunk only when a file is picked.
  Spotter's own watch recording is recognised by its developer data (app id
  `d486cfd73e2443ad9edf33c6edf910d5`, D17).
- Dedupe `@/core/importDedupe.dedupe(candidate, ctx)` in §7.5 order: known key or dismissed → skip;
  overlap ≥ 50 % with a session Spotter recorded → backfill; own recording without its session →
  skip; imported vs imported, same family, overlap ≥ 80 % of the shorter → merge (FIT beats Health
  Connect; the lifter's fields stay; the other key goes to `importKeys`); a hand-logged entry of the
  same family with |Δstart| ≤ 10 min and |Δduration| ≤ 15 % → "Merge with the manual log?"; overlap
  with the live stopwatch activity → wait; otherwise new.
- Writes `src/features/imports/apply.ts`: `applyCandidates(cands, {d?, now?, settings?})` →
  `{added, merged, backfilled, queued, skipped}`. Backfill (X14 / X17, decision 16 (ד) for Garmin
  Strength): the record's heart rate becomes the session's segment 0 (a Health Connect series never
  replaces a FIT one; watch segments are never touched) and its summary fills `metrics` (a watch
  summary keeps its values; `metrics.garmin` always stays). New records of a type in
  `healthConnectImport.auto` are added at once (tennis takes the last singles / doubles answer);
  others are queued. A re-import of a backfilled record applies the backfill again (idempotent).
  Answers: `answerReview(key, {action: 'add', type?, variant?} | {action: 'merge'} | {action:
  'dismiss'})`; `reconsiderQueue()` (a waiting record once the stopwatch ended, a merge offer whose log
  went); `markRemoved(recordIds)`, `removeImported(id)` → snapshot (undo with `restoreActivity`),
  `keepImported(id)` (the `hc:` keys go; a FIT key stays as the row's key, else the row becomes
  `manual`); `rateImported(id, effort)`, `skipEffort(id)`.
- Run `src/features/imports/healthConnectRun.ts`: `runHealthConnectImport({force?})` → `{status:
  'done', result, removed, sessions, fallback} | {status: 'skipped', reason: 'disabled' | 'not-due' |
  'unavailable' | 'no-permission' | 'busy'} | {status: 'failed', code}`. One run at a time; at most
  every 15 min unless forced ("Import now"); with a token, every page of changes; with none or an
  expired one, a fresh token first, then a range read from `lastRunAt − 2 days` (30 days on a first
  run); the cursor moves only when every step went through.
- Files `src/features/imports/fileImport.ts`: `importFiles(files)` → `{found, result, problems: {name,
  problem}[], partial: string[]}`; problems `not-fit | damaged | not-activity | empty | unsupported |
  bad-zip | no-fit-in-zip | too-large | read-failed`.

### 12.3 State and settings

- `Settings.healthConnectImport = {enabled: false, auto: ['run', 'treadmill', 'tennis'], walks:
  false}` (decision 11; checked on read by `withSettingsDefaults`). Backed up with the settings.
- `meta` rows (device state, not backed up): `import.hc` (`HcImportCursor` + `lastAttemptAt`,
  `lastError`, `lastCounts`; `dismissed` holds dismissed keys, at most 500) and `import.inbox`
  (`{review: {key, kind: 'new' | 'merge' | 'wait', candidate, targetId?, queuedAt}[], removed: ID[],
  skipped: ID[]}`).
- The effort question is derived, not stored: an imported activity (`health-connect` / `fit` source or
  a key), ended, `effort == null`, started within 7 days and not skipped (`effortPrompts`). Unrated
  imports stay in the §6.4 "no rating" line.

### 12.4 Screens

- Settings: "Import from Garmin" group after the watch group (`GarminImportSection`; the bare rows are
  `GarminImportRows` for a lane that folds them into "Watch and controls"). Route `/settings/imports`
  (`ImportsPage`): the import switch (through `PermissionSheet`, the in-app rationale, then Health
  Connect's screen), "Import now", errors, the auto types, walks, Health Connect / store / Garmin
  links, the file route with what the last files held, and the count waiting in History.
- `AutoImport` (in `App.tsx`, inside the router): a run on open and on every return to the front while
  the import is on; nothing in the background.
- History: `ImportInbox` above the calendar (review, merge offer, waiting, removed, effort questions).
  Train: `TrainEffortPrompt` (the newest effort question) under the live-activity slot. Activity
  detail: `ImportedHeartRate` (chart, average / maximum, time in zones with `zoneMaxHr(profile)`), and
  the source line reads "From Garmin Connect via Health Connect" / "From a Garmin FIT file".
- e2e: `e2e/imports.spec.ts` installs `window.__spotterHealthConnect` with `page.addInitScript`; FIT
  bytes come from `src/core/fit/testing/fitWriter.ts` (no path aliases, importable from Playwright).

## 13. Garmin 2b: the watch recording, heart rate and the watch's own map (FOCUS-NATIVE, V3-SPEC §5, §7.1–7.4, §7.9; V3-WORKOUT-UX §2.7, §2.8, owner directive 2)

Code: `garmin/source/` (watch), `android/.../WorkoutWatch.java`, `GarminLink.java`, `WatchMetrics.java`,
`WorkoutSessionPlugin.java` (phone). `p` stays 1 on both sides; unknown keys are ignored.

### 13.1 Messages (as built)

| Direction | Message | Notes |
|---|---|---|
| watch → phone | `{t:'hello', p:1, av:3}` | `av`: the watch app's level (3 = this build; 4 with sync v4, §15). The phone keeps it per device (`GarminLink.Levels`); `getGarminStatus().watchApp` reports the watch heard last |
| watch → phone | `{t:'cmd', c:'start', rv, sk}` | D38: START, a tap or LAP in READY, GO or REST (one-tap map). A 3.0.x phone ignores `sk` |
| watch → phone | `{t:'cmd', c:'log', rv, sk}` | D38: done (START, a tap or LAP in WORKING) and the menu's "Set N already done" in READY, GO or REST. The phone acts only while the cursor is on the set `sk` names. A done on a set whose `sk` the watch does not know goes as `finish` without `sk` |
| watch → phone | `{t:'cmd', c:'nreps', v, rv, sk}` | UP / DOWN on GO: the GO target's reps, absolute. A newer `nreps` replaces a queued one |
| watch → phone | `{t:'cmd', c:'pause' \| 'resume', rv}` | auto pace only (`au` in the last state); the phone side is phase 4 |
| watch → phone | `{t:'hr', p:1, sid, g, o, h[], e, kc?}` | every 5 s while nothing is in flight or queued and no button or menu press in the last 5 s (`HR_QUIET_MS`, D38); at most 120 samples (`0` = no reading); `o` = offset (s) of `h[0]` in segment `g`; `e` = ms since the segment began, at send |
| watch → phone | `{t:'rec', p:1, sid, g, st, sp?, ss?, z?, partial?, err?, dur?, kc?, ha?, hm?, laps?}` | `st`: `started` (with `sp` / `ss` used and the 6 zone bounds `z`) / `saved` (with `dur` timer ms, `kc`, `ha`, `hm`, `laps`; `partial: true` when the app closed mid-workout) / `discarded` / `failed` (`err: 'create'`) |
| phone → watch | `state` keys `sid`, `rec`, `hs`, `ak`, `wkg` | in every non-idle state from a v3 phone (V3-SPEC §5.2) |
| phone → watch | `state` keys `rd`, `wf` (3.2.0) | next to `sid`: `rd` (D57) only when not 0; `wf` (D56) whenever the plan carries `watchFields` (an empty list too). `toWatchState` and `WorkoutWatch.putSession` add them from `plan.restDisplay` / `plan.watchFields` |
| phone → watch | `state` key `lg` (3.2.0) | in every non-idle state (with or without `sid`): `plan.watchLanguage`, `'he'` \| `'en'` \| `'fr'`, the language of the watch's own words (`ex`, `w`, `nx` already come in it). `toWatchState` and `WorkoutWatch.putSession` add it |
| phone → watch | `state` keys `hg`, `hn` | the store's acknowledgement for segment `hg`: offsets below `hn` are stored (exclusive end of the contiguous range) |
| phone → watch | idle `state` keys `ls`, `le` | §10.6: the watch saves (`save`) or discards (`discard`) the recording of `ls` |
| phone → watch | `state` keys `au`, `pz` | read by the watch (auto-pace map, Pause / Resume label); not sent by the phone yet (phase 4) |

**Heart-rate resend.** The watch keeps a 2 h ring (one byte per second, segment-relative). After an
ack it rewinds its send position to `hn` only when `hn + 10 < sent`, `hn` is still in the ring, nothing
is in flight, and `hn` changed or 60 s passed since the last rewind. A new segment (`g + 1`, stored in
`Application.Storage` `hrSid` / `hrG`) starts when the app reopens mid-workout.

### 13.2 The recording (`Recorder.mc`)

- **Start:** a non-idle state with `sid`, `rec: 1` and an active phase, received less than 60 s after
  the phone sent it (a mailbox replay starts nothing). `Sensor.setEnabledSensors([HR])`, then
  `ActivityRecording.createSession` with name `Spotter`: `ak: stretch` tries (10, 19) flexibility,
  then (10, 43) yoga where the firmware has it; otherwise (10, 20) strength; then (10, 0) and (0, 0).
  The fields are created before `start()`; a session whose `start()` fails is discarded. Every attempt
  failing sends `rec failed err:create` and heart rate still streams from `Sensor`.
- **Laps (§2.7):** a lap opens when the watch's own rest count reaches 0, when the watch logs in REST
  (or a REST state arrives for a new `sk`), when a set starts (START / LAP, or a READY / WORKING state
  on a new `sk`). At most one lap per `sk`; an undo never removes a lap. The logged set's fields are
  written on the lap it belongs to.
- **Never `stop()`** in rests, overtime or a phone pause (CIQQA-981); `stop()` is called in one
  function only (`close`), straight before `save()` / `discard()` (checked by `tools/check.mjs`). A
  session found not recording is restarted (checked every 5 s).
- **End:** idle `ls` = this `sid`: `le: save` → write the lap and session fields, `stop()`, `save()`,
  `rec saved`; `le: discard` → `stop()`, `discard()`, `rec discarded`. App closing while recording
  (Exit app, edge swipe, glance, `onStop`) → saved, `rec saved partial:true` best effort.
- **FIT developer fields (ids frozen):**

  | id | name | type | message | unit |
  |---|---|---|---|---|
  | 1 | `exercise` (exercise number in the plan) | UINT8 | lap | |
  | 2 | `set` | UINT8 | lap | |
  | 3 | `reps` | UINT16 | lap | |
  | 4 | `load` (`wkg`; 0 for bodyweight) | FLOAT | lap | kg |
  | 5 | `seconds` (held time of a timed set) | UINT16 | lap | s |
  | 10 | `sets` | UINT16 | session | |
  | 11 | `total_reps` | UINT16 | session | |
  | 12 | `volume` | UINT32 | session | kg |

  Labels live in `resources/fit_contributions/fit_contributions.xml` (ASCII, never translated). The
  session totals count the sets logged during the recording; an undo is not subtracted.

### 13.3 Phone store and plugin (`WatchMetrics.java`, `WorkoutSessionPlugin`)

- Files under `files/watch/`: `<sid>.jsonl`, one line per message, each with a running `n`:
  `{n, t:'hr', g, o, e, at, a, h[], kc?, dm?}` (`at` receive time, `a = at − e`, the segment's
  candidate anchor) or `{n, t:'rec', g, st, at, sp?, ss?, z?, partial?, err?, dur?, kc?, ha?, hm?,
  laps?}`; `<sid>.meta.json` keeps per segment the anchor (the minimum `a`) and the received ranges,
  and the latest bpm / kcal. At most 5000 lines per session; files untouched for 30 days are deleted.
- `getWatchMetrics({sid}) → {sid, lines[], segments: {g, anchor?, hn}[], latest?: {at, g, bpm?, kcal?},
  rec?, upTo}`; `ackWatchMetrics({sid, upToLine}) → {left}` drops the stored lines up to `upToLine`
  (anchors and ranges stay); `dropWatchMetrics({keepSids}) → {dropped}` (after a backup restore);
  `setGarminRecording({on})` (Settings.garminRecord changed mid-workout); `openWatchApp() → {status}`.
- Event `'metrics'`: `{sid, g, at, bpm?, kcal?, rec?}` after each stored `hr` / `rec`.
- `getGarminStatus()` gains `watchApp` (the `av` level the watch said hello with), `appOpen` (a watch
  message within 75 s) and `openRequest` (`{status, at, auto}` of the last open request).
- The card's subtext shows a bpm at most 15 s old.
- **Open request (V3-SPEC §7.9, decision 21):** 20 s after a focus session starts with no message from
  the watch app, `ConnectIQ.openApplication` once for that session (looked at again up to 3 times while
  the SDK is not ready); `openWatchApp()` asks on demand.

### 13.4 The watch's buttons, menu and START hint

**Since the watch redesign (D45)** the menu and its confirms are drawn by the app (`Menus.mc`
`Modal`, rows from `MenuModel.rows`, keys in `MainDelegate`), not Menu2 and the system confirm: the
first row is "Back to workout" ("Back" outside a workout and on DONE), then the state's actions, "Keys",
End workout, Exit app, and the undo row last in red; at most 6 rows, 4 in view, no wrap. The START hint
is the bottom action line (y 0.83). The current key map is in `GARMIN.md` "כפתורים". Where the bullets
below differ (the menu's order, the START hint), this paragraph wins.

- **Buttons:** `ButtonMap.cmd(button, phase, countdownOver, ot, au)` (pure; every cell in
  `tools/button-map.test.mjs`). With `ot` (D38): START and LAP (a short BACK) start the set in READY,
  GO and REST (`A_START`) and mark it done in WORKING (`A_DONE`, 12); in DONE START confirms the end
  and LAP shows the undo hint; no button returns `A_LOG` any more (the menu's "already done" does);
  UP / DOWN are `reps` in REST and `nreps` on GO. The press table is V3-WORKOUT-UX §2.8. Without `ot`: the v2 map. With `au` (before DONE): START pause / resume,
  DOWN skip (`finish` in a hold, `start` in a countdown), BACK undo; UP's +10 s is phase 4.
- **Menu (owner directive 2):** `MenuModel.items(active, phase, logged, au, paused, recording, ot,
  repsSet)`, in order and only what applies: Undo last set (`sd > 0`; in one-tap WORKING "Cancel set N",
  `I_CANCEL_SET`, instead), "Set N already done" (`I_ALREADY_DONE`: one-tap READY, GO or REST on a set
  counted in reps), End rest (REST), Pause / Resume (`au`,
  before DONE), End workout (one confirmation, then `end`; the recording is saved by the idle `ls` /
  `le`), Exit app (during a workout with the sub-label "The workout goes on on the phone"; while
  recording it asks "Exit? The recording so far is saved" first). Outside a workout: Exit app alone.
  Hold UP or hold BACK opens it in every state (touch does nothing since D53).
- **START hint:** `MenuModel.startLabel(...)` names `ButtonMap.cmd(START, ...)`: Start / Done (`A_DONE`,
  drawn in the dim ink while `Session.startHintDim` holds the 3 s done guard) / End set (a v2 phone) /
  Finish / Pause / Resume (at most 8 characters, both languages), drawn in the accent colour inside the
  START arc at 30°. A menu sign (three lines, ≥ 18 px, secondary text colour) sits at 9 o'clock beside
  UP on every screen. Both are keep-out boxes: a text row that crosses one is narrowed on that side and
  nudged off it, so neither covers the countdown.
- **UP** is tracked by press and release: one press acts once, on the first of `onKey` and the
  release; a hold (≥ 700 ms, or the firmware's menu behaviour during the press) opens the menu and
  never also changes reps.

## 14. Stretch auto pace, native side (FOCUS-NATIVE, V3-SPEC §5.2, §5.4, §9.4–9.6; V3-WORKOUT-UX §4.6)

Built by the STRETCH part 2 native lane. Every branch below sits behind auto pace: the cursor step's
`pace === 'auto'` (or, when the step carries no `pace`, `snapshot.pace === 'auto'`). Manual pace and
strength sessions keep their exact v3 behaviour. The JS reducer (`machine.ts`, FOCUS-APP) matches
these rules; the requests are in `docs/v3-requests/focus-app.md`.

### 14.1 Plan, step and snapshot fields (all optional)

| Field | Meaning | Missing → |
|---|---|---|
| `step.side` | `'left'` \| `'right'` \| null: the side of this hold (`PlanSet.side`) | no side |
| `step.pace` | `'auto'` \| `'manual'`: the slot's pace | `snapshot.pace` |
| `step.cueAt` | sub-cue offsets inside the hold, seconds (PNF: `[5]`) | none |
| `step.durationSec` | the planned hold (seconds), as for any timed set | (an auto step without it is treated as manual) |
| `step.restAfterSec` | the countdown after this hold: the slot's `restSec` between sides, `transitionSec` before a new item (§9.4 rule 4, computed by `toSessionPlan`) | 0 |
| `snapshot.pausedAt` | epoch ms the hold or countdown was paused | not paused |
| `snapshot.holdSec` | the current hold's target in seconds, any +10 s included | `step.durationSec` |
| `plan.activityKind` | `'stretch'` for a stretch session: the subtext counts items and holds; the watch records flexibility | `'strength'` |
| `plan.garminRecord` | `false` for a guide-only routine (T1: `routine.record === false`), so Garmin's own Tennis activity can start right after | `false` |

### 14.2 Commands

`NativeCommand` names (queued like every press; `id` = the set id; `at` = the press time):

| `c` | Fields | Mirror rule (auto pace only; otherwise a no-op that is still queued) |
|---|---|---|
| `pause` | — | working or rest, not paused → `pausedAt = at`. No undo entry |
| `resume` | — | paused → `phaseStartedAt` and `restEndsAt` move by `at − pausedAt`; `pausedAt` cleared. No undo entry |
| `setHold` | `v` (total seconds, 1–3600), `id`, optional `ph` (`'w'` \| `'r'`) | cursor on `id`; with `ph`, only in that phase (`'w'` working, `'r'` rest), else a no-op; working → `holdSec = v`; rest → `restSec = v`, `restEndsAt = phaseStartedAt + v·1000`. Equal value → no-op. No undo entry |
| `autoEnd` | `id` | cursor on `id`, working, not paused → TAP's finish (one undo entry, as TAP) at `min(at, phaseStartedAt + target·1000)` |
| `autoStart` | `id` | cursor on `id`, rest, not paused → TAP's start at `min(at, restEndsAt)` |

- The queued command's `at` is already clamped to that due time, so JS's `AUTO {at, setId, edge}`
  logs exactly the target (`durationSec` = target, net of pauses).
- Every other transition (`log`, `start`, `finish`, `skipSet`, `skipExercise`, `end`) clears a pause.
  A hold ended while paused counts its time up to `pausedAt`, never the paused time.
- A new phase clears `holdSec`.
- An undo back into an auto-paced hold or countdown comes back paused at the moment the undone step
  happened (`min(before.pausedAt ?? entry.at, at)`), so it does not run out at once; Resume goes on.
- The two quick UP presses of §9.4 rule 7 arrive as `hold 50` then `hold 60`: both apply and the target
  ends at 60 s; a repeated `hold 60` within 1.5 s is dropped by the dedupe (same `c`, `v`, `sk`, `rv`).

### 14.3 Watch messages (`WorkoutWatch`, `GarminLink`)

- **phone → watch** (auto pace, any non-idle, non-DONE state): `au: 1`, `lr: 'l' | 'r'` (the side of
  the step `sk` names), `cu` (that step's `cueAt`), `pz: 1` while paused (then `el` / `rl` are frozen at
  `pausedAt`), `sw: 1` when the countdown is a side switch (the logged hold and the next one are the
  same item) or, in a hold, when the next hold is the same item. In a hold also `d` (the target,
  `holdSec ?? durationSec`), `nx` (the next hold's line), `nlr` (its side) and `nrs` (the countdown that
  follows, seconds); in a countdown `nd` (the next hold's target). With `nrs` / `nd` the watch rolls over
  one boundary on its own while its `ae` / `as` is on the way (not into a countdown of 0 s, nor a hold
  of unknown length). A countdown it rolled into sends no `as` of its own: its `sk` is the phone's to
  name. No `nx` / `nrs` after the last hold.
- **watch → phone**: `pause`, `resume` → the commands of the same name; `hold {v, sk, ph}` → `setHold {v,
  id, ph}` (`ph`: `'w'` when UP was pressed in the hold, `'r'` in the countdown before it; a +10 s
  meant for the countdown that arrives after the phone auto-started that hold changes nothing, and
  the other way round; a watch app without `ph` keeps the cursor-phase rule; the watch's queue
  coalesces only a newer `hold` for the same `sk` and `ph`); `ae {sk}` → `autoEnd {id}`; `as {sk}` → `autoStart {id}`. `sk` maps to the set id through the
  plan the phone holds; an unknown `sk` drops the command. `rv` drops duplicates as before.

### 14.4 The card (WorkoutCopy, CLASSIC and LIVE)

| State | Title | Text | Buttons (primary first) | Pill |
|---|---|---|---|---|
| Hold | "מותח כופף ירך · ימין" (item · side) | "הבא: שמאל" (same item), "הבא: {item}", "החזקה אחרונה"; paused: "בהשהיה · " first | [השהיה] [דילוג] | השהיה |
| Countdown | "החלפת צד · שמאל" (same item) or "הבא: {item}" | "{item} · 0:30" or "{side} · 0:30"; paused: "בהשהיה · " first | [השהיה] [דילוג] | השהיה |
| Paused (either) | as above | as above | [המשך] [דילוג] | המשך |
| GO (ready, or a countdown nobody started) | item · side | the hold's length | [▶ החזקה N] | ▶ החזקה N |

- The hero counts the hold down to `phaseStartedAt + target·1000` and the countdown to `restEndsAt`;
  paused, it shows the frozen time left. CLASSIC keeps §10.8's geometry: the primary button full width ×
  64 dp, Skip full width × 56 dp. Labels carry no emoji (the pause and skip glyphs render as emoji on
  some phones); the buttons' own icons are drawables.
- Skip is `log {id}` of the cursor set: it ends the hold now (logging the time held) or starts the next
  hold now. Pause / Resume use request code 7427 (`REQ_PAUSE`), Skip 7425 (`REQ_SKIP`).
- Countdowns are quiet: no rest-end alert, no chime, no heads-up. The end-of-rest alarm still re-renders
  the card. Without the watch, native does not advance on its own (phase 6).
- Subtext for a stretch session: "פריט 3/8 · 11/32 החזקות" (`ws_sub_progress_stretch`).

### 14.5 The watch (Monkey C)

- **Buttons with `au`:** START pause / resume (READY: start), DOWN skip (`finish` in a hold, `start` in a
  countdown), UP +10 s (`hold` with the local target + 10, applied locally at once), BACK undo, hold BACK
  (or UP) the menu.
- **Local countdown:** the watch counts from the last state (`el`, `rl`, `d`). At zero it vibrates
  (§9.5), waits 1.5 s for a state that moves past that boundary, then sends `ae {sk}` (hold) or `as {sk}`
  (countdown) once per `sk` and phase. A state after that send that still shows the same `sk` and
  phase (the edge was lost on the way) sends it again 5 s after the last send, 3 sends in all
  (`source/AutoEdge.mc`, run in Node by `tools/auto-edge.test.mjs`).
- **Vibration (§9.5, D54):** a hold starts → 1 short, the next side and a new item alike (as a set
  starts); a PNF cue offset → 1 short; a hold ends → 2 short (as a set ends); session done → 3 long (at
  the last hold's 0, once; the DONE state then adds none). A boundary the phone crosses first (its count
  ran ahead, or a press on the phone) vibrates the same, once; the watch's own skip (DOWN) gives its
  press's own buzz instead, the same patterns. Vibration only: no tone, no backlight.
- **Recorder (`ak: stretch`):** one lap per item (`sk / 100`), not per hold; the lap's `seconds` sums the
  item's holds. A cool-down is its own session (`sid`), so it records as its own short flexibility
  activity. Mobility and Quick 5 record as flexibility. No `rec: 1` (T1) records nothing.

## 15. Watch sync v4 (D38; V3-WORKOUT-UX §2.8)

The watch sends one cumulative, acknowledged list of presses; the phone applies each press once,
back-dated to when it was pressed, bound to the set the watch showed and only in the phase it was meant
for, and answers every batch at once. Phone states carry absolute anchors in phone session ms, which the
watch converts with a clock offset bounded from both sides, so the two screens' timers agree within half a
second. The watch takes the phone's state as the base and replays its unacknowledged presses on top, so a
state the watch has already seen past cannot flip the screen back.

**What is built.** Both waves are built:

| Part | Wave 1 | Wave 2 |
|---|---|---|
| JS (`src/native/workoutSession.ts`, `src/features/focus/`) | The machine's `wg`, `uk: 'start'` and End rest by `id` (§15.4); the v4 types, `WATCH_V4_KEYS`, `stripWatchV4`, `withWatchSync`, `watchAckOnMessage` / `watchAckOnSnapshot`, `isWatchEntry`, `watchEntryToNative` and `resolveWatchBatch`, the tested reference of §15.4–15.6; `toWatchState` adds `cy`, `ps`, `re`, `pu`, `nd` and `nn` (test-only, the reference for Java); the fixture's `pressesV4` and `watch` sections (§15.8) | the radio simulation (`watchCycle.sim.test.ts`, §15.13); the ack's `pws` and DONE's undo while one is deferred (§15.4, §15.6) |
| Phone Java (`GarminLink`, `WorkoutWatch`, `WorkoutSession`) | The send path of §15.7: the watch state goes out first on every change, stamped at send; older states dropped by `rv`; retries; a 6 s send timeout; unchanged states skipped; the heartbeat after the last delivery; the level per device (`GarminLink.Levels`, set by hello); every watch message answered | `WorkoutMirror` `wg` / `uk` / End rest by id and `afterDone`; the v4 keys and `nn` in `WorkoutWatch.state`; parsing `cs`; `WatchSync` (`WatchAck`, the entry table, back-dating) and `pressWatchBatch`; the deferred undo (`ad`, pinned to each state); `outgoing` per device (strip the v4 keys below level 4, add `aw/aq/ad/tw/tr/tp`; `sendLevel` after a restart); `WorkoutWatchSyncTest` replaying the fixture; the lock-free `WatchMetrics` reads; the Lane's lost-status fix (§15.7) |
| Watch (`garmin/source`) | D38 on the legacy path (§15.9); the pure modules `Clock.mc`, `Sync.mc` and `Cycle.mc` with their Node tests | `Protocol.mc` v4 builders and `APP_LEVEL` 4; `ws`, `t0`; the v4 branches of `Session.press` / `applyState` through Sync and Cycle; the `cs` slot in Link; persistence (`syncP`, `syncT`); the Recorder gate; the `syncLate` dot; auto pace through `cs`; `tools/watch-cases.test.mjs` replaying the fixture through Session (§15.12) |

A watch runs sync v4 only with a phone whose states carry `cy` (wave 2); with a 3.0.x phone, or a
wave-1 build, it runs the legacy path (§15.9).

### 15.1 Versions and detection

- **`p` stays 1** (`Proto.VERSION`): a 3.0.x phone answers another `p` with WATCH_OLD / PHONE_OLD. The
  watch app level `Proto.APP_LEVEL` goes from 3 to **4** (`WATCH_SYNC_LEVEL`).
- **The phone keeps a level per device** (`GarminLink.Levels`, wave 1). A hello sets the device's level to
  its `av`; wave 2: any message carrying `ws` sets it to at least 4, so a lost hello does not matter.
  Levels live in memory. A device with no level yet but a stored `WatchAck` (§15.6; only a v4 message
  makes one) is sent as level 4 (`GarminLink.sendLevel`): after the phone's process restarts, a v4 watch
  keeps getting `cy` instead of dropping to legacy until its next message. A hello always decides. A
  message the SDK delivers without a device, with one watch known, counts as that watch's.
- The phone sends the v4 keys (§15.3) only to devices at level ≥ 4. For an older device it strips
  `WATCH_V4_KEYS` = `cy aw aq ad tp tw tr ps re pu nn mv`, and `nd` when the state has no `au` (auto pace
  already sends `nd` to every watch, §14.3), so a 3.0.x watch receives exactly what it did.
- **The watch's mode follows the states it receives:** `cy` ≥ 1 → v4. A state without `cy` → legacy
  (§15.9) at once when no press is pending, with one hello to ask again. While presses are pending,
  states without `cy` are taken for a v4 phone that forgot this watch's level: the presses stay, their
  list goes again at once (it carries `ws`, which raises the level), and only after `LEGACY_WAIT_MS` =
  10 s of such states does the watch go legacy and drop them (a minutes-old press is not turned into an
  undated legacy `cmd`). A state without `cy` whose `ts` is not newer than the last state shown crossed
  it on the way and is ignored. Before the first state of a run the watch shows no workout, so it
  accepts no press; only presses restored from `syncP` (§15.6) wait for it, and a state with another
  `sid` drops them.

| Watch | Phone | Result |
|---|---|---|
| 4 | v4 | the full design |
| 4 | 3.0.x, or wave 1 | legacy (§15.9): D38 with the watch's guards and haptics, the degraded rest, the expectation guard |
| 3.0.x | v4 | today's protocol, plus the send path of §15.7 |
| v2 (no `ot`) | any | the v2 map |

### 15.2 Watch → phone

All messages keep `t` and `p: 1`.

| Message | Keys |
|---|---|
| `hello` | `{t:'hello', p:1, av:4, ws, t0}` |
| `cmd` (v4) | `{t:'cmd', p:1, ws, t0, rv, sid, cs:[E, ...]}` |
| `hr`, `rec` | the existing keys, plus `ws` and `t0` |
| `bye` | unchanged |
| `cmd` (legacy) | as today (`Proto.cmd` / `Proto.cmdSk`); D38's `start` also carries `sk` (−1 when the watch does not know the set), which a 3.0.x phone ignores. End workout stays the legacy `{c:'end'}` in v4 too (`cs` has no `end`); it goes once the phone has acknowledged every press made before it (§15.12) |

- `ws` (Number): the watch run id, `(Time.now().value() % 1000000) * 1000 + (System.getTimer() % 1000 +
  1000) % 1000` at app start (no `Math.rand`, below 2^31), restored with any pending entries (§15.6).
- `t0` (Number): the watch's `System.getTimer()` at **transmit**, stamped by Link on every message that has
  the key, retries included.
- `rv`: the last phone `rv` the watch saw (logs and legacy). `sid`: the phone session the presses were made
  on; the pending list is cleared when it changes, so every entry of one message shares it.
- `cs`: at most **16** entries (`WATCH_CS_MAX`), oldest first, every entry not yet acknowledged.

Entry `E = [q, c, sk, v, pt, x, pl]` (`WatchEntry`):

| Index | Field | Type | Meaning |
|---|---|---|---|
| 0 | `q` | Number ≥ 1 | sequence within `ws`, +1 per entry |
| 1 | `c` | String | `start`, `log`, `reps`, `nreps`, `skip`, `undo`, `pause`, `resume`, `hold`, `ae`, `as`, and `finish` (auto pace's skip in a hold only; manual pace never sends it) |
| 2 | `sk` | Number | the stepKey of the cursor set **shown on the watch** at the press; −1 = "the cursor" (degraded) |
| 3 | `v` | Number | the absolute value for `reps` / `nreps`, the new total seconds for `hold`; for `log`, the reps the watch counted (3.2.0, D71), else 0; otherwise 0 |
| 4 | `pt` | Number | press time in phone session ms (`pl + offD`, not clamped); **−1** when the watch's clock is not tight (`Clock.tight`: both bounds known and at most 2 s apart; a lower bound from a state that waited in the mailbox can be seconds low), so the phone dates the press by its age; any other negative value is a time (a slightly slow watch clock near the start) |
| 5 | `x` | String | undo: `'l'` the logged set, `'s'` the started set; `hold`: the phase `'w'` / `'r'`; otherwise `''` |
| 6 | `pl` | Number | press time on the watch (`System.getTimer()`) |

### 15.3 Phone → watch

Every legacy state key stays. `ts`, `el`, `rl` and `wt` are **restamped at send** (wave 1,
`WorkoutWatch.stamp` with the state's `Anchors`), so every watch benefits. New keys, only to devices at
level ≥ 4 (`WatchStateV4`):

| Key | When present | Meaning |
|---|---|---|
| `cy` | every v4 state | `1`: the phone speaks sync v4 |
| `aw` | once this device has sent a v4 message | the `ws` that `aq` and `ad` refer to |
| `aq` | with `aw` | every entry of `aw` with `q ≤ aq` is handled (applied or rejected) and in this state, except a deferred undo |
| `ad` | while an undo is deferred | the `q` of an undo the phone accepted but JS must still apply |
| `tp` | when there is a plan | phone session ms at send (`now − plan.startedAt`), stamped in GarminLink |
| `tw`, `tr` | once a message from `aw` was received in this plan | echo: the last `t0` received from `aw`, and its receipt time in session ms |
| `ps` | a cursor set, not DONE | the phase start, session ms |
| `re` | REST with `restEndsAt` | the rest end, session ms |
| `pu` | auto pace, paused | the pause, session ms |
| `nd` | manual READY, GO or REST on a timed cursor set | the cursor set's seconds |
| `nn` | manual pace, READY, REST or WORKING | the preview of the state after the cursor set is done |
| `mv` | manual pace, a reps cursor set the watch counts (3.2.0, D71) | the set's movement class 1–6 (`src/data/repMotion.ts`, `RepCount.mc`); absent = not counted |

`nn` (`WatchNextPreview`) is `{sk, ex, sn, sc, en, w, nr, nx, mm, rl, nd, mv}`, or `{ph: 'done'}` when the
cursor set is the last one. The phone builds it by running its own logic on a copy (JS: the reducer, TAP
if not working, then TAP; Java: `WorkoutMirror.afterDone`, the same code as `finishLogged`), then the
watch state of the copy; `rl` is the rest after the cursor set (0: GO at once). Nothing is
reimplemented. The watch fills in the rest of the predicted REST from its own record: `gn` = its `sn`,
`r` = its `r`, `sd + 1`, `ps` = the press, `re = ps + rl·1000`. `pr` is not predicted.

### 15.4 How the phone resolves entries (`resolveWatchBatch`; Java `WorkoutSession.pressWatchBatch`)

One LOCK, one `refreshLocked`, one **forced** reply to that device, even when every entry was a duplicate
or rejected. Entries are taken in ascending `q`; each `q` at most once, also when it repeats inside one
message; any `q ≤ ack.lastQ` is skipped. After every entry `ack.lastQ = q`.

- A message whose `sid` is not the plan's: every entry is **rejected** and still acknowledged.
- `id(sk)` = `setIdForStepKey(plan, sk)` (the plan's steps); "the cursor" is the snapshot's cursor set.
- Every applied command is marked `wg: 1`: the watch enforced the guards on its own screen, so JS and the
  mirror skip `SET_GUARD_MS`, `START_GUARD_MS`, `LOG_GUARD_MS`, the end guard and `UNDO_GUARD_MS` for it.
  The set binding and the phase checks stay; a legacy watch sends no `wg`, and its guards stay as before.

| `c` | `x` | Valid when | Applied as |
|---|---|---|---|
| start | | `sk ≠ −1`, `id(sk)` = cursor, phase READY or REST | `start {id}` (`TAP`) |
| start | | `sk = −1`, phase READY or REST | `start {id: cursor}` |
| log | | `sk ≠ −1`, `id(sk)` = cursor, phase READY, REST or WORKING | `log {id, r: v > 0 ? v : none}`; from READY / REST the one-step start + log |
| log | | `sk = −1`, phase WORKING | `log {id: cursor}` |
| reps | | phase REST, `id(sk)` = cursor, a logged set | `reps {id: logged, v}` |
| nreps | | `id(sk)` = cursor, `v ≥ 0` | `next {id, r: v}` |
| skip | | phase REST, `id(sk)` = cursor | `endRest {id}`: a no-op unless the cursor is that set (new) |
| undo | `l` | phase REST, `id(sk)` = cursor, a logged set | `undo {id: logged}` |
| undo | `l` | `sk = −1`, phase DONE | the plain `undo` (the DONE screen has no set) |
| undo | `s` | phase WORKING, `id(sk)` = cursor | `undo {id, uk: 'start'}`: Cancel set; undoes only that set's start entry when it logged nothing, and the old rest resumes (new) |
| finish | | phase WORKING, `id(sk)` = cursor | `finish {id}` |
| pause, resume | | `id(sk)` = cursor | as today |
| hold | | `id(sk)` = cursor, `v ≥ 1` | `setHold {id, v, ph: x}` |
| ae, as | | `id(sk)` = cursor | `autoEnd` / `autoStart {id}` |
| anything else | | an unknown set, another set, or the wrong phase | **rejected**: nothing applied, still acknowledged |

**The deferred undo.** A valid undo can leave the native state unchanged, because the last JS snapshot
cleared the native undo stack. Then `ack.dq = q`, `ack.dseq` = its command's seq, and the state carries
`ad = q`; once a JS snapshot with `nativeSeq ≥ dseq` is accepted, `dq` is cleared and that device gets a
forced push (`watchAckOnSnapshot`). Java settles it in `update()` and in `start()`, which JS calls
whenever the plan changes (an undo changes it); a new session clears it. While `dseq` waits, an undo
that names no set (DONE's) is rejected, also from the next run of the watch app (a new `ws` keeps
`dseq`): it was pressed on the screen the first one undoes, and would undo a second set. The push is the normal refresh:
`ad` is content (§15.7). Java pins the acks to each state when it is built (`WorkoutWatch.pinAcks`), and a
send keeps the `ad` that was open then (`WatchSync.asBuilt`): `update()` settles on the plugin thread
before the state that shows the undo reaches the main thread, and an older state sent in between without
`ad` would tell the watch "Not undone".

### 15.5 Back-dating

For entry `i` of a message received at epoch `R`, with the message's `t0` and `startedAt = plan.startedAt`:

```
age_i   = t0 missing ? 0 : max(0, (t0 − pl_i) as a 32-bit difference)   // Java: Math.max(0, (int) (t0 − pl))
hi_i    = R − age_i                       // the press cannot be later than this
lo_i    = hi_i − 15000                    // up to 15 s of transit and queues (WATCH_TRANSIT_MAX_MS)
raw_i   = pt_i ≠ −1 ? startedAt + pt_i : hi_i
over    = max(0, max over the new valid entries of (raw_i − R))   // one shift keeps the gaps between presses
floor_i = max(phaseStartedAt, lastLogAt ?? 0, ack.lastAt, startedAt)   // read after entry i−1 is applied
at_i    = max(max(lo_i, floor_i), min(raw_i − over, hi_i))   // the lower bound wins: never before floor
```

- `ack.lastAt = at_i` after each applied entry, so the times of watch commands never go back.
- `touchedAt` stays the receipt time `R`.
- No command is dated after its receipt; a clamp that squeezes two presses closer cannot reject one,
  because `wg` skips the phone's guards.

### 15.6 Acks and duplicates

- **`WatchAck`**, per device id, persisted (Java: SharedPreferences `watchAck.<id>` with `apply()`):
  `{ws, lastQ, dq, dseq, lastAt, echoT0, echoAt, pws}`. A different `ws` resets `lastQ` and `dq`
  (`dseq` stays until JS answers its undo) and keeps the old run as `pws`: a late message of that run
  (the radio repeats or reorders) changes nothing, so its presses are never resolved twice;
  every message with `t0` updates the echo (`watchAckOnMessage`). Java writes it only when a field other
  than the echo changes: the echo alone (every message, an `hr` batch every 5 s) stays in memory, so the
  prefs file with the plan, snapshot and queue is not rewritten every 5 s; after a restart the next
  message brings the echo back.
- A `cmd` with `cs` bypasses `isDuplicate`: the list repeats entries by design and `lastQ` decides.
- Re-applying is safe anyway: a start is phase-checked; log, undo and skip are bound to the set, and the
  cursor has moved on after the first time; reps and nreps carry absolute values. Persisting the ack is
  defence in depth.
- The watch (`Sync`): `reps`, `nreps` and `hold` replace their own pending entry with a **new** `q`; at 16
  pending entries a press is refused (nope, "Phone not connected"); `ack(aq)` runs only when `aw == ws`
  and keeps the entries with `q > aq`; a `sid` change clears the list; while entries wait and no state
  advanced `aq`, the list is resent after 1, 2, 4 s, then every 5 s, each time built afresh, and a new
  press sends at once. Undo: none → sent → deferred (`ad == undoQ`) → resolved (`aq ≥ undoQ`,
  `ad != undoQ`), blocking cycle presses for at most 10 s. `Session.appStopping` stores
  `[ws, nextQ, sid, p]` under `syncP` when entries wait (also on the exit after `bye`, for a press made
  while it went out), and the next start restores and resends them with the same `ws`; an undo among
  them still blocks presses up to 10 s after its press. Leaving also stores `[sid, tp]` of the last state
  under `syncT`, so the next run skips a state older than it (a mailbox state, or one that crossed it).
  A state without `cy` whose `ts` is not newer than the last state shown crossed it on the way and is
  ignored (it neither shows nor leaves v4). Each list is dated again before it goes: from a tight clock
  every entry, otherwise this run's. Link gives a failed list no retry while a newer one waits.

### 15.7 The phone's send path (built in wave 1, for every watch)

- `WorkoutSession.refreshLocked` calls `h.watch(...)` right after the `rv` bump and the prefs write,
  before the alarm, the card, the service and the media.
- `GarminLink.onSessionChanged` runs inline on the main thread (posted otherwise); every path (session
  change, hello, heartbeat, reply) goes through `Latest.offer`, which drops a state with an older `rv`
  and accepts an equal one.
- **At send** each state is copied, stamped (`WorkoutWatch.stamp`: `ts`, `el`, `rl`, `wt` from the
  anchors, with the same helpers as `state()`), and given the HR ack. One message is in flight per
  device. A failed send is retried twice, 500 ms apart, unless a newer state waits, which goes instead
  with its own tries. `SEND_TIMEOUT_MS` = 6 000 ms, enforced by a timer. The SDK reports a send's status
  without saying which send it is about, so each status is credited to the oldest send still owed one;
  a status missing after `STATUS_LOST_MS` = 20 000 ms is given up. When the send in flight times out
  after a status went to an older send that had already ended, that status was its own (statuses come
  in order) and it is owed none any more: one lost status does not shift every later one onto the send
  before it. A forced send survives the wait and the retries.
- **Content suppression:** a non-forced state whose content equals the last one delivered to that
  device is not sent. The content ignores `CLOCK_KEYS` (`ts el rl wt rv tp tw tr hg hn`) but includes
  the state's anchors, so time passing is not a change and a moved rest end is. It is the content of what
  that device receives (its level, its ack), so `aw`, `aq` and `ad` count: a new ack goes out.
- **Under LOCK on the main thread:** `refreshLocked` reaches the send inline. Nothing there waits:
  `sendMessage` is a one-way binder call, the WatchAck and the HR ack (`WatchMetrics.ackFor`, and the
  notification's `liveBpm`) are lock-free reads; only the first HR ask for a session in a process reads
  its file. Measured on the JVM: a batch (resolve, press, queue, state with `nn`) about 30 µs, 56 µs with
  50 commands queued; `outgoing` plus the content key about 5 µs per device.
- **Heartbeat:** forced, per device, `HEARTBEAT_MS` = 30 s after the last delivery or the last heartbeat
  attempt.
- **Replies:** a command (applied, rejected, an unknown `sk`, a duplicate), a hello and a `rec` are
  answered with a forced state, unless a send to that device started while the message was handled (the
  press's own refresh is then the answer); an `hr` batch is answered at most every `HR_REPLY_MS` = 15 s,
  and only when nothing else went to that watch meanwhile; `bye` gets nothing. A device reconnect and
  the app-info answer are forced too.

### 15.8 The shared fixture (`liveView.json`)

`liveViewCases.ts` generates two new sections (`UPDATE_FIXTURES=1 npx vitest run
src/features/focus/liveView.test.ts`):

- `pressesV4`: four press cases for `wg` (a done 1 s after its start is accepted), Cancel set
  (`uk: 'start'`, back to the old rest) and End rest naming another set or the cursor. Kept apart from
  `presses`; `WorkoutLiveViewTest` replays both (wave 2).
- `watch`: `{about, constants, cases}`, 31 cases: WC1–WC25 (WC24 as WC24a and WC24b) plus WC17b (a
  deferred Cancel set), WC20b, WC22b, WC25b and WC25c. Each case gives the plan and the phone history, the watch's presses (`b`, `at` in watch ms) with
  the clock offset `off`, the state the phone sent before them, and expects the exact `cs` entries
  (`sent`), the refused presses (`blocked`), the watch's predicted record (`display`), the phone's state
  after the batch (`phone_after`) and whether the watch buzzes (`override`). JS checks `display ⊆
  phone_after` on the predicted keys (with `ps` / `re` within the case's `gap`) except the cases it lists
  as not confirmed; Java (`WorkoutWatchSyncTest`) replays every case that is not `legacy` through
  `pressWatchBatch`, the hand-written `phoneOnly` WC20b included, and then the `js` step through `start()`; the watch's pure modules (wave 2) replay them through Node. The shape is documented
  at the top of `liveViewCases.ts`.

### 15.9 The watch on the legacy path (D38, wave 1; a phone without `cy`)

- START / LAP / tap send `start {sk}` from READY, GO and REST and `log {sk}` from WORKING; a done on a
  set started on the degraded rest (`sk` unknown) sends `finish` without `sk`. The menu's "already done"
  sends `log {sk}`; "Cancel set" and Undo send the plain `undo` (not resent after a timeout: a second
  plain undo would undo a second step). "Cancel set" stays in the menu for a 3.0.x phone, as a plain
  undo of the set's start (V3-WORKOUT-UX §2.8.5); with a v4 phone it is `undo {sk, x:'s'}` (§15.12).
- Done predicts the **degraded rest** (the countdown "--", "Next set"). The **expectation guard**
  (`EXPECT_MS` = 8 000 ms) ignores states that predate a press, then sends one hello and lets a
  contradicting state win with the override haptic.
- The link (`Link.mc`) sends the next message when a transmit completes; a start, log, finish, skip or
  end is retried after 0.7, 1.4, 2.8 s, then every 5 s, for up to 30 s (`CYCLE_MAX_MS`, legacy only: a
  v4 list gets one Link retry and Session resends the pending presses with no time limit, §15.12), and
  never evicted; a log or finish goes out at least
  2.2 s after the last start or log the phone received (`LOG_GAP_MS`); a hello is dropped while a press
  is queued or in flight and replaces a queued hello; `hasRoom()` false refuses a press with "Phone not
  connected". `HR_QUIET_MS` is 5 000 ms.
- `tools/session.test.mjs` and `tools/link.test.mjs` run `Session.mc` and `Link.mc` as JavaScript
  (`tools/mc-class.mjs`, `tools/watch-sim.mjs`) and are part of `tools/check.mjs`.

### 15.10 The watch's pure modules (built in wave 1)

`source/Clock.mc`, `Sync.mc` and `Cycle.mc` follow the pure-module rules that `tools/mc-module.mjs`
enforces (no `and` / `or` / `has` / `instanceof` / `new`, no method calls but `.add`, `.size()` and
other modules' functions, numbers only, dictionaries built key by key), so `tools/clock.test.mjs`,
`sync.test.mjs` and `cycle.test.mjs` run them in Node from `check.mjs`.

- **Clock** `c = [hasL, L, lAt, hasU, U, uAt, hasD, offD, dAt]`: on a state with `tp` received at `t3`,
  `L = max(L − drift, tp − t3)`; with this run's echo, `U = min(U + drift, tr − tw)`; drift is 100 ppm
  (`div(dt, 10000)`); L > U (the phone's clock jumped) restarts the bounds. The estimate is the midpoint
  (`L + div(U − L, 2)`), or L + 500 ms without U. The screen's offset slews toward it by at most 100 ms a
  second and jumps past 1.5 s. `pressTime(c, pl) = pl + offD`, the same offset the screen uses, or −1
  while the clock is unknown; it is not clamped (a watch clock behind the phone's can give a press just
  after the start a negative time; a real −1 becomes −2). `tight(c)`: both bounds known and at most
  `SPREAD_MS` = 2 s apart, the only clock whose press times go to the phone (§15.2). All comparisons
  are by difference, so they survive the timer's wrap.
- **Sync**: the entry list of §15.6 with numeric `c` / `x` codes (`C_*`, `X_*`); `Protocol.cmdV4` maps
  them to the strings of §15.2 (`C_NAMES`, `X_NAMES`). `stamp(p, c, fromQ)` dates the entries again
  before each list goes; `restored(s, p, now)` makes an undo restored from `syncP` wait again.
- **Cycle**: the display record (the state's keys, `ph` as a code, `rk` "rest known"), the guards
  (`G_BUSY`, `G_EARLY` at 3 000 ms for done and 2 000 ms for a start or "already done" from a rest), the
  predictions (start; done from `nn`, DONE, or the degraded rest; "already done" as start + log, or only
  the hold's start on a timed set; reps, nreps in every phase of its set, End rest only while the
  countdown runs, pause / resume), `replay(base, pending)` (idempotent), `key(d)` for the order
  invariant and `moved(a, b)` for the override (phase and sets done, and the set only when both records
  know it).

### 15.11 Examples

The watch, in REST before set b1 (stepKey 1), presses START, then done 34 s later:

```
{"t":"cmd","p":1,"ws":482113907,"t0":5034120,"rv":57,"sid":"s-9f2",
 "cs":[[12,"start",1,0,60000,"",4998120],[13,"log",1,0,94000,"",5032120]]}
```

The phone's forced reply, abridged:

```
{"t":"state","p":1,"ph":"rest","sk":2,"sn":2,"sc":4,"en":1,"gn":1,"r":8,"rl":120,...,
 "cy":1,"aw":482113907,"aq":13,"tp":95812,"tw":5034120,"tr":95790,
 "ps":94000,"re":214000,"nn":{"sk":3,"ex":"Bench","sn":3,"sc":4,"en":1,"w":"80 kg","nr":8,"nx":"...","rl":120}}
```

On the watch the start showed WORKING b1 at once (`ps` 60 000), the done showed REST b2 from `nn` at
once (`ps` 94 000, `re` 214 000); the reply has `aq` 13 and the same phase, set and sets done, so nothing
on the screen changes and nothing buzzes.

### 15.12 The watch on sync v4 (wave 2)

`Session.mc` keeps every v4 field and helper in its `// ---- Sync v4 ----` region (before `// ---- Timer
----`); the screens read only the public queries (`restKnown`, `startHintDim`, `pendingUndo`, `syncLate`,
the timers). `tools/watch-cases.test.mjs` replays the fixture's watch cases (§15.8) through the real
Session, Link, Clock, Sync and Cycle (the `phoneOnly` case skipped, the `legacy` ones on the legacy path).

- **A press** (`entry`): `Cycle.guard`, then `Sync.add`, then `Cycle.apply` on the display record, the
  haptic and the redraw, then the whole list goes (`Proto.cmdV4`). Refused with nope: while an undo
  waits ("Undoing..."), a bounce (the guards of §15.10, measured on the phone's time through the Clock;
  while no state with `tp` has come there is no time to guard with, and they pass), 16 pending entries
  ("Phone not connected"), and on a rest the watch only guessed (`sk` −1) anything the phone could not
  bind: only a start, a done and DONE's undo may go with `sk` −1 (§15.4), so reps, End rest, Undo,
  Cancel set, `finish` and pause / resume give "Not now". End rest in overtime gives "Not now".
- **Which entry each press is:** START / LAP / tap `start` or `log`; "Set N already done" `log`; UP /
  DOWN `reps` (REST, the shown `sk`) or `nreps`; End rest `skip`; "Undo last set" `undo {x:'l'}` with the
  shown `sk` (in DONE `sk` −1, the phone's plain undo); "Cancel set N" `undo {x:'s'}`; Undo in WORKING
  "Not now" (the menu offers Cancel set there). Auto pace: pause / resume, `hold` (UP, the new total),
  `finish` (DOWN in a hold), `start` (DOWN in a countdown), LAP in a hold `undo {x:'s'}`, and `ae` / `as`
  once per edge, `EDGE_WAIT_MS` = 1.5 s after the local 0 (AutoEdge's own resend is off: the list's
  resend replaces it).
- **Predicted** at once (`Cycle.apply`): start, done (the REST from `nn`, DONE, or the degraded REST),
  "already done", reps, nreps, End rest, pause / resume and hold; `finish`, `ae` and `as` show with the
  phone's state. **Undo is not predicted:** "Undoing..." until the phone answers ("Undone" / "Not
  undone", §15.6), at most 10 s; then the toast "Undo waits for phone" / "הביטול ממתין לטלפון", presses
  work again and the entry stays in the list.
- **A state** (`applyV4`): a new `sid` resets the clock and clears the list (and a waiting
  End workout); a `tp` older than the last is ignored; `tp` sets the clock's lower bound and the echo
  (`tw` / `tr`, only when `aw` is this run's `ws`) the upper; the acks drop the entries with `q ≤ aq`; the
  display is the state's record with the pending entries replayed on top, so a state sent before the
  phone saw a press cannot flip the screen back. The override (350 ms and "Phone: <phase>") fires only
  when the state acknowledged a start, done or End rest and shows another phase, set or sets done; the
  first state of a run with restored presses never buzzes. A string where a number belongs is dropped
  (text only in `ex`, `w`, `nx`, `mm`; a dictionary only in `nn`).
- **Timers:** `elapsed`, `elapsedMs` and `rlMs` read `ps`, `re` and `pu` through the Clock; a paused
  hold freezes at `pu`.
- **End workout** stays the legacy `{c:'end'}`. While presses are pending it records the last `q`,
  resends the list and goes with the first state whose `aq` covers it, so it never overtakes the last
  set's log (which the phone would refuse on an ended plan). A new `sid` cancels it; going legacy sends
  it.
- **Link:** one v4 list waits at most; a newer one replaces it (even during its retry), never the one in
  flight. A list gets one retry, none while a newer one waits, and is never evicted to make room; Session
  resends the pending entries 1, 2, 4 s after a send, then every 5 s, with no time limit (a new press
  sends at once). `t0` is stamped at every transmit, retries and heart-rate batches included. The legacy
  rules of §15.9 stay for legacy messages.
- **Persistence:** `syncP` and `syncT` as in §15.6. A run restored with presses goes legacy only after
  10 s of states without `cy` (§15.1), keeps `syncP` when it exits again before any state, and makes a
  restored undo wait again (`Sync.restored`).
- **Recorder gate:** `Link.cmdWaits` is true while the oldest pending press is 0 to 10 s old; `sendBatch`
  holds the heart-rate batch meanwhile (a static rule in `check.mjs` checks it, since the Recorder does
  not run in Node). `hr` and `rec` carry `ws` (`Link.ws`) and `t0`.
- **The late dot:** `syncLate(now)` is true while a press has waited more than `SYNC_LATE_MS` = 5 s;
  MainView draws a small hollow grey circle at the top, beside the red recording dot.
- **Not built:** `PARALLEL_CMD` (a list going out while a heart-rate batch is in flight; optional in the
  design, off by default).
- **Size:** the `.prg` is 237 116 bytes on epix2pro51mm, 47mm and 42mm (the D38 build before wave 2:
  221 468), about 30 % of the 786 432-byte limit; the simulator's peak memory in the gallery is 103 280
  of 781 888 bytes (13.2 %, at step 47, the WORKING menu). The gallery logs the peak at each shot
  ("MEMORY peak", `System.getSystemStats`).

### 15.13 The radio simulation (`src/features/focus/watchCycle.sim.test.ts`)

The real watch code (Session, Link, Clock, Sync, Cycle run as JavaScript by `garmin/tools/watch-sim.mjs`,
`makeRadioWatch`) against the phone's sync definition (the focus machine as the native mirror, JS
replaying the native queue later, `resolveWatchBatch`, `toWatchState` + `withWatchSync`, and a port of
`GarminLink.Lane`), over a radio that loses, repeats, delays (50–3 000 ms each way) and reorders
messages, with a 60 s disconnect, app restarts on either side, JS asleep for up to 25 s and the watch's
clock ±5 s and ±40 ppm off. Each seed is a whole random workout; 4 000 seeds run in the suite (about
30 s). The invariants: I1 every accepted press handled exactly once, across restarts too; I2 the phone's
final log equals the intended one (times within the clock error); I3 the first reply after the radio
heals leaves nothing pending, and the watch ends on the phone's state; I4 once synced, the timers
within 1 s; I5 no snap-back and no override buzz unless an undo waited past 10 s; I6 the clock's bounds
hold the true offset, no back-dated time is later than its receipt, the watch never leaves v4.

- `SIM_SEEDS`, `SIM_FIRST` move the range, `SIM_SEED=<n>` replays one seed with its trace,
  `SIM_NO_MAILBOX=1` turns the watch's mailbox off, `SIM_LOST_STATUS=1` makes every seed lose SDK send
  statuses (every fourth seed does by default). At wave 2's merge 32 000 seeds passed (default,
  no mailbox, lost statuses).
- The sim's Lane is a port of `GarminLink.Lane`: a change to the Java Lane must be copied into it.
- Not modelled: presses before the first v4 state (they go the legacy way), and the notification
  card's presses.

## 16. Tennis on the watch (D40–D44; V3-SPEC §7.10)

Code: `garmin/source/TennisRun.mc`, `Tennis.mc`, `Recorder.mc` (watch); `android/.../WorkoutWatch.java`,
`TennisStore.java`, `GarminLink.java`, `WatchMetrics.java`, `WorkoutSessionPlugin.java` (phone native);
`src/native/tennisWatch.ts`, `src/core/tennisScore.ts`, `src/features/activities/tennisWatch*.ts` (JS).
`p` stays 1. The summary layout as the watch sends it, and the key map: `GARMIN.md` "Tennis on the watch".

### 16.1 Messages (as built)

| Direction | Message | Notes |
|---|---|---|
| watch → phone | `{t:'tennis', p:1, ws, t0, m, v, st, a, b, du, f, g, r, pw, pl, pn, ps, pz, kc?, ha?, hm?}` | the match summary (D42), bounds in §16.2. Gets the D38 `ws` / `t0` echo like every level-4 message, then a forced state in reply (the idle state when no phone workout runs) |
| watch → phone | `{t:'hr', p:1, sid, g, …}`, `{t:'rec', p:1, sid, g, st, …}` | as §13.1, with `sid` = the match id and `g` = the part. Keyed by `sid` in `WatchMetrics`; `WorkoutSession.onWatchRec` ignores a `tw…` sid |
| watch → phone | `{t:'rec', p:1, sid, st:'failed', err:'busy'}` | a phone session's `rec: 1` while a match records, once per `sid` |
| watch → phone | `tn: 1` on any message | tennis is on the watch's screen. Old phones ignore it |
| phone → watch | `state` key `tk: [mid, v, hg, hn]` | §16.3 |

**`watchHeardAt`** (`GarminLink.showsWorkout`) is not refreshed by a summary, an `hr` or `rec` whose
`sid` is `^tw\d+$`, `rec failed err:'busy'`, or any message with `tn: 1`, so the phone keeps its own
rest-end alert for a phone workout running under a match. Everything else refreshes it as before.

### 16.2 The summary as native reads it (`WorkoutWatch.parse`)

The rules are those of `parseSummary` in `src/core/tennisScore.ts`, so JS can read any body native keeps
as good (`tennisWatch.test.ts` checks the shared limits).

| Key | Rule |
|---|---|
| `m` | `^tw\d{9,11}$`: "tw" and the start in epoch seconds (10 digits until 2286). Otherwise not a message: no store, no ack |
| `v` | a whole number 1–999 (1 for the first save, + 1 per continued part). Otherwise not a message |
| `st` | absent or `"end"`. `"live"` is not a message: not stored, not acknowledged |
| `a`, `b` | whole epoch seconds ≥ 1; 0 < b − a ≤ 7 days when `ps` is listed, else ≤ 12 h |
| `f` | ≥ 6 numbers `[sets 1 or 3, ad, tb, mtb, first, dbl]`, the last five 0 or 1 |
| `g` | ≤ 3 rows of exactly 5 whole numbers 0–99 `[gm, go, tbm, tbo, kind]`, kind ≤ 3 |
| `r` | 0 unfinished, 1 won, 2 lost |
| `pw` | 2 numbers 0–9999 |
| `pl`, `pn` | `pl` ≤ 64 numbers 0–2³¹−1 (base 4, 15 codes each); `pn` ≤ 15 × the length of `pl` |
| `ps` | ≤ 8 rows `[start, end, g ≥ 1, saved 0 or 1]`, start ≤ end ≤ start + 12 h: each part ≤ 12 h |
| `pz` | ≤ 8 rows `[a, b ≥ a]` |
| `du`, `kc`, `ha`, `hm`, `ws`, `t0` | not checked, kept only as numbers; JS clamps `du` to b − a and drops a `kc`, `ha` or `hm` out of range |

- Only these keys are stored: `t p ws t0 m v st a b du f g r pw pl pn ps pz kc ha hm`.
- A body that fails a rule with a valid `m` and `v` is still a tennis message: flagged `bad` with the
  first key that failed (`why`), stored as it came within bounds (depth 6, 1,024 values, strings cut to
  256 characters, at most 8 KB of JSON, beyond that only `{t, m, v, cut}`) and acknowledged to the
  watch, so the watch stops sending it.
- `parse` never throws: any input gives null or a tennis message (a `RuntimeException` gives null).

### 16.3 Phone store, ack and plugin (`TennisStore`, `GarminLink`, `WorkoutSessionPlugin`)

- **File** `files/tennis/<mid>.json`: `{mid, v, at, json, bad?}` (`json` the summary as text, `at` the
  receive time in epoch ms), written to a temp file and renamed.
- **Receive**, in this order:
  1. `v` ≤ the match's tombstone → acknowledged again with the tombstone's `v`; not stored, no event;
  2. `v` ≤ the stored `v` → acknowledged again with the stored `v`; no event;
  3. a malformed `v` over a good stored one JS has not taken → acknowledged with its own `v` and
     dropped (once JS has taken the good one, a malformed revision is stored for diagnostics);
  4. otherwise written, and the event `'tennis'` `{mid, v}` fires;
  5. a write that fails gets no acknowledgement, so the watch sends it again.
- **`tk: [mid, v, hg, hn]`** goes on the forced reply and on every state sent to the device that sent the
  summary (every known device when the SDK named none) for **10 minutes** after the last store or re-ack
  (`TENNIS_ACK_MS`). `v` is the highest revision the phone holds or has finished for the match (the
  incoming one, the stored one or the tombstone). `hg` / `hn` are `WatchMetrics.ackFor(mid)` at the
  send, or `-1, -1` when nothing is stored. One `tk` per device (the newest), in memory only (after a
  process restart the watch's next resend brings it back), not stripped for a watch below level 4. In
  `contentKey`, `tk` counts by `[mid, v]`, so an idle state equal to the last one still goes out when
  `tk` is new. The watch drops every pending summary with `m == mid` and `v ≤ tk.v` and ignores
  `hg < 1`; a repeated or stale `tk` is a no-op.
- **`getTennisMatches() → {matches: [{mid, v, json, bad?, why?}]}`**, the oldest match first (by the start
  in its id); `json` is always text; `why` is for diagnostics only.
- **`ackTennisMatch({mid, v}) → {ok}`**: deletes the file only when the stored `v` ≤ `v` (a newer
  revision stored between the list and the ack survives) and sets the tombstone to `max(tombstone,
  v)`. `{ok: false}` when `mid` is not a match id or `v` is not a whole number 1–999.
- **Event `'tennis'`** `{mid, v}`: a new summary or revision was stored.
- **Tombstones:** SharedPreferences `spotter_tennis`, key `tombs`, `[[mid, v], …]` oldest first; the
  newest 200 are kept, and a re-ack makes one the newest again. An unreadable value counts as none.
- **Caps and expiry**, when the store opens and after each write; each summary dropped this way leaves
  its tombstone: malformed summaries 7 days and at most 10; all summaries 60 days and at most 50;
  unreadable files and leftover `.tmp` files are deleted.
- **`WatchMetrics`:** a match id is a valid `sid`; `dropWatchMetrics({keepSids})` keeps every `tw…` id;
  a `tw…` id's files go 7 days after their last write (`TENNIS_STALE_MS`; a session's after 30 days).

### 16.4 JS (`src/native/tennisWatch.ts`)

- `getTennisWatch() → {available, list(), ack(mid, v), addListener(fn)}` over the three calls above.
  Everything is parsed defensively and no call rejects: an older native build without the methods, the
  web and iOS read as "nothing". JS's `parseMatches` also takes `v` 0, which native never lists. The
  e2e stand-in is `window.__spotterTennisWatch` (web builds only).
- The sync pass (`tennisWatchSyncer.ts`) acknowledges with the `v` native listed, after the row is
  written, and only when the summary's own `m` and `v` equal the listed ones; a mismatch waits for the
  next pass. It never acknowledges a `bad` entry, one that fails `parseSummary`, or `st: "live"`. One
  summary that fails to write is skipped; the others still go through.
- The heart-rate drain (`tennisWatchDrain.ts`) leaves the lines of a match id with no activity
  unacknowledged for up to 3 days (`WATCH_MATCH_WAIT_MS`), then drops them.
- Restore: `dropWatchMetrics` gets the session ids, every activity id and every `tennis.watch.mid`
  (`watchMetricsKeep`); native also keeps every `tw…` id, for a match whose summary has not arrived.
