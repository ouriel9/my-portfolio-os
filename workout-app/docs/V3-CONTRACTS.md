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
                 ; checkAt: number; locale?: 'he' | 'en'; notificationStyle?: 'auto' | 'card' | 'live' }): Promise<void>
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

- The start / update patch gains optional `locale: 'he' | 'en'` (the action and channel labels come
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
| `step.memo` | the station memo "key value" items joined " · ", cut to 40 characters at a word boundary |
| `step.superset` | the step after a 0 s transition inside a superset group (not a drop set) |
| `step.targetReps` | the slot's `repMax`; null for a timed set |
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

### 11.5 Settings (`@/core/repo`) and repository operations

- `screenAwake: 'smart' | 'always' | 'off'` (default `'smart'`), `notificationStyle: 'auto' | 'card' |
  'live'` (`'auto'`), `earbudChime` (true), `debugForceLive` (false, hidden), `garminRecord` (true).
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
- Manifest: exactly seven reads (`READ_EXERCISE`, `READ_HEART_RATE`, `READ_TOTAL_CALORIES_BURNED`,
  `READ_ACTIVE_CALORIES_BURNED`, `READ_DISTANCE`, `READ_SPEED`, `READ_HEALTH_DATA_HISTORY`); no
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
| watch → phone | `{t:'hello', p:1, av:3}` | `av`: the watch app's level (3 = this build). The phone keeps it for `getGarminStatus().watchApp` |
| watch → phone | `{t:'cmd', c:'log', rv, sk}` | START in REST or GO (one-tap map). The phone acts only while the cursor is on the set `sk` names |
| watch → phone | `{t:'cmd', c:'nreps', v, rv, sk}` | UP / DOWN on GO: the GO target's reps, absolute. A newer `nreps` replaces a queued one |
| watch → phone | `{t:'cmd', c:'pause' \| 'resume', rv}` | auto pace only (`au` in the last state); the phone side is phase 4 |
| watch → phone | `{t:'hr', p:1, sid, g, o, h[], e, kc?}` | every 5 s while nothing is in flight or queued and no button was pressed in the last 2 s; at most 120 samples (`0` = no reading); `o` = offset (s) of `h[0]` in segment `g`; `e` = ms since the segment began, at send |
| watch → phone | `{t:'rec', p:1, sid, g, st, sp?, ss?, z?, partial?, err?, dur?, kc?, ha?, hm?, laps?}` | `st`: `started` (with `sp` / `ss` used and the 6 zone bounds `z`) / `saved` (with `dur` timer ms, `kc`, `ha`, `hm`, `laps`; `partial: true` when the app closed mid-workout) / `discarded` / `failed` (`err: 'create'`) |
| phone → watch | `state` keys `sid`, `rec`, `hs`, `ak`, `wkg` | in every non-idle state from a v3 phone (V3-SPEC §5.2) |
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

- **Buttons:** `ButtonMap.cmd(button, phase, countdownOver, sd, ot, au)` (pure; every cell in
  `tools/button-map.test.mjs`). With `ot`: START logs in REST and GO, starts the first set, ends a set
  in WORKING, confirms the end in DONE; LAP (a short BACK) starts / ends a set; UP / DOWN are `reps`
  in REST and `nreps` on GO. Without `ot`: the v2 map. With `au` (before DONE): START pause / resume,
  DOWN skip (`finish` in a hold, `start` in a countdown), BACK undo; UP's +10 s is phase 4.
- **Menu (owner directive 2):** `MenuModel.items(active, phase, logged, au, paused, recording)`, in
  order and only what applies: Undo last set (`sd > 0`), End rest (REST), Pause / Resume (`au`,
  before DONE), End workout (one confirmation, then `end`; the recording is saved by the idle `ls` /
  `le`), Exit app (during a workout with the sub-label "The workout goes on on the phone"; while
  recording it asks "Exit? The recording so far is saved" first). Outside a workout: Exit app alone.
  Hold UP, hold BACK or touch and hold opens it in every state.
- **START hint:** `MenuModel.startLabel(...)` names `ButtonMap.cmd(START, ...)`: Start / Done / End set /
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
- **Vibration (§9.5):** hold starts → 1 short; a PNF cue offset → 1 short; hold ends before a side switch
  → 2 short; countdown ends into a new item → 1 long; session done → 3 long (at the last hold's 0, once;
  the DONE state then adds none). A boundary the phone crosses first (its count ran ahead, or a press on
  the phone) vibrates the same, once; the watch's own presses do not. Vibration only: no tone, no
  backlight.
- **Recorder (`ak: stretch`):** one lap per item (`sk / 100`), not per hold; the lap's `seconds` sums the
  item's holds. A cool-down is its own session (`sid`), so it records as its own short flexibility
  activity. Mobility and Quick 5 record as flexibility. No `rec: 1` (T1) records nothing.
