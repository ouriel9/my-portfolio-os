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
