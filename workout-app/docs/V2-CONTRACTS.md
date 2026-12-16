# Spotter v2 — contracts

The binding interfaces every v2 agent codes against. Spec: `docs/V2-SPEC.md` (product), this
file (code). All paths are relative to `workout-app/`. If you need a change to something listed
here that you do not own, write it to `docs/v2-requests/<your-role>.md`; the integrator handles it.

## 0. Ownership map

| Role | Owns |
|---|---|
| CONTENT-PROGRAM | `docs/research/cues/<program exercise ids>.json` + the entries of `seated-dumbbell-curl`, `seated-hammer-curl`, `cable-reverse-fly`, `overhead-cable-triceps-extension` inside `docs/research/exercises-*.json` |
| CONTENT-LIBRARY | `docs/research/cues/<all other ids>.json` |
| CLIPS | `src/demo3d/**` (incl. `still/PoseStill` implementation) |
| CUE-UI | `src/features/exercises/**` (incl. `useExerciseMemos.ts` from now on), `src/ui/diagrams/**` |
| SCHEDULE | `src/features/programs/**`, `src/features/home/**`, `src/features/schedule/**`, `src/native/reminders.ts` |
| FOCUS | `src/features/focus/**` (may extend `machine.ts` additively, with tests), `src/features/settings/**` (v2 toggles), minimal hooks in `src/features/workout/**` to link classic ↔ focus |
| NATIVE | `android/**`, `src/native/workoutSession*.ts` implementation (keep the interface), `src/features/timer/**` only if required |
| GARMIN | `garmin/**`, `/.github/workflows/garmin-watch.yml` (repo root), `docs/GARMIN.md` |
| INTEGRATOR | everything else, incl. `src/data/exercises.generated.ts` (regenerated at the end), `src/app/**`, `e2e/**` |

Files marked `// V2-STUB owner: <ROLE>` have their final signatures; the owner replaces the body.

## 1. Data model (`src/core/types.ts`, `src/core/db.ts`, `src/core/repo.ts`)

### Types (all exported from `@/core/types`)
- `PulleyHeight` = `'floor' | 'shin' | 'knee' | 'hip' | 'navel' | 'chest' | 'shoulder' | 'above-shoulder' | 'forehead' | 'above-head' | 'top'` (also the runtime list `PULLEY_HEIGHTS`, low → high).
  Relative to the lifter's body: floor = lowest setting; shin ≈ mid-shin; hip = hip crease; navel; chest = nipple line; shoulder = acromion; above-shoulder ≈ 5–12 cm above the acromion; forehead; above-head = just above the head; top = highest setting.
- `SetupCard { pulley?: { height: PulleyHeight; towers: 1 | 2; attachment: LocalizedText; note?: LocalizedText }; stance?: LocalizedText; position?: LocalizedText; machine?: Array<{ label: LocalizedText; value: LocalizedText }> }`
- `RichCue { id: string; text: LocalizedText; detail: LocalizedText; diagram?: DiagramSpec }`
- `DiagramSpec`, `PoseOverlay`, `PoseView`, `ArrowDir`, `LevelAt`, `AngleSubject`, `PathShape`, `DiagramKind` (+ runtime lists `POSE_VIEWS`, `ARROW_DIRS`, `LEVEL_AT`, `ANGLE_SUBJECTS`, `PATH_SHAPES`, `DIAGRAM_KINDS`) — see §3.
- `ExerciseContent` gains `richCues?: RichCue[]` and `setupCard?: SetupCard`. The flat `cues` stays as the fallback for an exercise without a cue file.
- `ExerciseMemo { exerciseId: ID; items: ExerciseMemoItem[]; updatedAt: number }`, `ExerciseMemoItem { key: string; value: string }`.
- `Program.schedule?: ProgramSchedule`:
  `ProgramSchedule = { mode: 'rotation' } | { mode: 'weekdays'; days: WeekdayPlan; reminder?: { enabled: boolean; time: 'HH:MM' } }`,
  `WeekdayPlan` = a 7-tuple of `ID | null` (workout id or rest), **index 0 = Sunday … 6 = Saturday**. Missing schedule = rotation (v1 behaviour).
- `Settings` gains (defaults in `DEFAULT_SETTINGS`, `@/core/repo`):

  | key | type | default | meaning |
  |---|---|---|---|
  | `defaultStartMode` | `'focus' \| 'classic'` (`StartMode`) | `'focus'` | what Start / Resume opens |
  | `watchMediaControl` | `boolean` | `false` | music buttons control sets / rest (MediaSession) |
  | `garminEnabled` | `boolean` | `true` | talk to the Connect IQ watch app |
  | `watchEnglish` | `boolean` | `false` | 3.2 (D76): the whole watch in English; off, the watch follows `locale`. The plan's `watchLanguage` is `'en'` when on, else the app's language. The old `watchLanguage` setting is ignored |

  Read with `useSettings()` / write with `setSettings(patch)` (`@/app/settings`), like every other setting.

### Dexie schema v2 (`src/core/db.ts`)
- New tables: `exerciseMemos` (pk `exerciseId`) and `meta` (pk `key`; rows `MetaRow { key; value; updatedAt }` from `@/core/migrations`).
- Upgrade v1 → v2 runs `migrateToV2` (`src/core/migrations.ts`), once per install, each step guarded by a flag in `meta`:
  - `migration.v2.reverseFlySlots`: every program slot with `exerciseId === 'face-pull'` → `'cable-reverse-fly'` (slot id, sets, reps, rest, notes, target kept). Sessions (incl. an unfinished live one) and sets are NOT touched. Fresh installs never need it (template already updated).
  - `migration.v2.setupMemos`: legacy `ExercisePrefs.setup` rows copied into `exerciseMemos`.
- Template `my-ab` workout A slot 7 is now `['cable-reverse-fly', 4, 12, 20, 60]` (`src/data/programs.ts`). Face pull stays in the library (and in the PPL template).

### Repo helpers (`@/core/repo`)
- `getExerciseMemo(exerciseId): Promise<ExerciseMemo | undefined>`
- `setExerciseMemo(exerciseId, items): Promise<ExerciseMemo | null>` — trims, drops empty rows, `[]` deletes. Mirrored into `ExercisePrefs.setup` (label = key) so the classic workout card shows the same notes; `saveExercisePrefs({ setup })` mirrors the other way.
- `cleanMemoItems(items)`
- `getMeta<T>(key)`, `setMeta<T>(key, value)`, `deleteMeta(key)`
- `activateProgram(programId | null)`: sets `settings.activeProgramId` and writes the `schedule.active` record (`{ programId, since }`) in one transaction; does nothing when the program is already active. Every path that changes the active program records it: through this helper (`deleteProgram`'s fallback, seed / `installTemplate(…, makeActive)`, onboarding's program choice) or the programs feature's equivalents in the same transaction (`setActiveProgram`, `archiveProgram`, `restoreProgram` in `src/features/programs/data.ts`, whose undo puts the old record back).
- `duplicateProgram(pid, nameSuffix)` copies the fixed days (remapped to the copy's workout ids) and the plan history rows (`schedule.since:` / `schedule.changed:`), so the copy's week reads like the source's.
- `focusStateKey(sessionId)` = `` `focus:${sessionId}` `` — where FOCUS persists `FocusState`. `finishSession` / `discardSession` delete it; backup import clears all `focus:*` rows.
- Backup: `exerciseMemos` is exported / imported (older backups rebuild memos from `exercisePrefs[].setup`). `meta` is not backed up.
- Backup format id: `BACKUP_FORMAT` stays `'forma-backup'` after the rename to Spotter, in new exports too: every backup saved before the rename carries it, and an older build can restore a new backup only while it stays. Only the offered file name changed (`spotter-backup-<day>.json`, `spotter-sets-<day>.csv`); import never looks at the name. Test: `src/features/settings/backup.test.ts` ("backups made before the rename to Spotter").

### Hook (`@/features/exercises/useExerciseMemos`, owner CUE-UI from now on)
```ts
const { items, memo, loading, save, setValue } = useExerciseMemos(exerciseId)
await save([{ key: 'גובה פולי', value: '14' }])   // replace all rows
await setValue('מושב', '3')                        // upsert one key; an empty value removes that row
```

## 2. Routes and start mode (`src/app`)
- `routes.focus = '/focus'`, `routes.focusDetails = '/focus/details'` (route `/focus/:view?` → `@/features/focus/FocusPage`, lazy). The tab bar is hidden on `/focus*`.
- `liveWorkoutRoute(mode)` (`@/app/routes`) and `useLiveWorkoutRoute()` (`@/app/liveRoute`): `/focus` unless `defaultStartMode === 'classic'` (then `/workout`).
- Already wired: Train "Start workout" + "Resume", the active-workout bar, History / Progress "start first workout", the in-progress session detail "Open workout". Classic `/workout` stays reachable (focus "full log" link) and both screens edit the same session.
- e2e: `onboard(page)` now sets `defaultStartMode: 'classic'` (raw IndexedDB write + reload, `setStartMode(page, mode)` in `e2e/support.ts`) so the v1 suite keeps driving the classic list. Focus tests call `onboard(page, { startMode: 'focus' })`.

## 3. Cue files (`docs/research/cues/<exercise-id>.json`)

One file per exercise (names starting with `_` are references, never merged). Merged by
`node scripts/build-exercises.mjs` into `content.richCues` / `content.setupCard` of
`src/data/exercises.generated.ts`. Validate with **`node scripts/build-exercises.mjs --check`**
(writes nothing, exit 1 on problems; run it after every file you write). The same rules run in
`npx vitest run src/data/exercises.cues.test.ts` (shared module `scripts/cue-rules.mjs`). An
invalid file is left out of the build (the exercise falls back to its flat cues).

```jsonc
{
  "id": "cable-reverse-fly",              // must equal the file name and be a library exercise id
  "cues": [ /* 6–10 RichCue */ ],
  "setupCard": { /* optional SetupCard */ },
  "sources": ["…"],                        // optional, appended to content.sources
  "mistakes_detail": { }                   // optional, free-form, not merged yet
}
```
Complete worked example: `docs/research/cues/_example.json` (pulley, pose with overlays, compare,
path, tempo, angle diagrams + a setup card).

### Rules (enforced)
- 6–10 cues; cue `id` kebab-case and unique in the file; no unknown keys anywhere.
- `text.he` / `text.en`: non-empty, **≤ 56 characters in Hebrew and ≤ 60 in English** since 3.2 (D65): two lines of the cue row at 360 px. `node scripts/cue-lines.mjs` renders every line in the app font and lists any that needs a third.
- `detail.he` / `detail.en`: **≥ 2 sentences** each (aim for 3–6: what, why, how it feels, self-check / analogy, the common mistake).
- Every LocalizedText has both languages; Hebrew text that has letters has Hebrew letters; English has none.
- Hebrew is the gender-neutral infinitive (D14): no masculine imperative at a clause start ("סגור את…"), no "אל ת…" (except "אל תוך"), **no 2nd-person pronouns: אתה, שלך, לך, ממך, אליך, אותך, עצמך, עליך, מאחוריך**. Write "לשמור על הגב", "הכרית נוגעת בגב", not "הגב שלך".
- Diagram fields valid as below; pose names from the list below; phases in [0, 1]; an arrow is anchored at a joint / landmark, never at a muscle id (`chest` → `sternum`), and `in` / `out` start at a left / right name.
- Every library exercise has a cue file (`REQUIRE_ALL` in `src/data/exercises.cues.test.ts`).
- `setupCard` valid (pulley height in `PULLEY_HEIGHTS`, towers 1 | 2, attachment in both languages), not empty.

### DiagramSpec semantics
| kind | fields | meaning |
|---|---|---|
| `pose` | `phase`, `view`, `highlight?`, `overlays?` | A still of THIS exercise's 3D clip. `view` ∈ front, side, back, top, three-quarter (the 3D viewer presets; three-quarter = the clip's hero camera). |
| `angle` | `from`, `to` (degrees), `label`, `subject` | `bench`: 0 = flat, 90 = upright (0–90). `torso`: lean from vertical, 0 = upright, + forward, − back (−90–90). `joint`: interior angle, 180 = straight (0–180). `cable`: cable line at the hands vs horizontal, + = rising toward the pulley (−90–90). `from === to` = one angle; otherwise a range. |
| `path` | `shape` ∈ vertical, j-curve, arc, diagonal; `label` | Hand / bar path. |
| `pulley` | `height`, `towers` | Pulley height relative to a standing figure; 2 = both towers. |
| `tempo` | `phases: [{ label, sec }]` (1–6, 0–10 s each) | Rep rhythm, e.g. out 1 s · hold 0.5 s · back 2.5 s. |
| `compare` | `good`, `bad`, `goodLabel`, `badLabel` | Good / bad pair; neither side may be a compare. Use non-pose kinds (or a pose for "good" only) — the clips only show correct technique. |

**Pose `phase`** is the normalised clip time `t ∈ [0, 1]` passed to `clip.frame(t)` (`src/demo3d/clips/types.ts`); one loop = one rep. `t = 0` is the rep's START position (where the loop begins and ends: bench = lockout, curl = arms extended, reverse fly = hands crossed in front at the end of the stretch pause). Clips are built with `rep()` (`src/demo3d/clips/timing.ts`): segment 1 moves from the start to the TURNAROUND (progress 0 → 1), an optional pause holds the turnaround, segment 3 returns, an optional pause holds the start. The segment start times of every clip are in **`docs/research/cues/_clip-phases.json`** (generated from the clips; CLIPS may retime, re-check in the dev harness `#/dev/…`). For a held position pick the middle of a pause segment; for mid-range the middle of a moving segment. Example (cable-reverse-fly): `0` out · `0.282` squeeze (T position) · `0.388` in · `0.929` stretch → T position ≈ 0.33, crossed ≈ 0.96.

**`overlays`**: `{ type: 'angle', joint }` (joint ∈ angle joints below; draws the interior angle + "165°"), `{ type: 'level', at: 'pulley' | 'shoulder' | 'hip' }` (horizontal reference line: `shoulder` = through the shoulder-joint centres, a few cm below the acromion, where hands "at shoulder height" meet it; `hip` = through the hip joints; `pulley` = the clip's mean pulley height, cable clips only), `{ type: 'arrow', joint, dir }` (dir ∈ up, down, forward, back, in, out; joint ∈ joints or landmarks, never a muscle id).

**Arrow frame (decided in integration, from content-L1 §5 Q1 and clips §3).** Arrows use a half body frame, the one `lifterDir` in `src/demo3d/still/overlay.ts` draws:
- `up` / `down` = **world vertical** (toward the ceiling / the floor) for every pose, lying ones included. Never "toward the head / feet".
- `forward` / `back` = the lifter's horizontal heading (where the chest faces, square to the shoulders or hips; a standing hinge such as the RDL keeps the horizontal heading). For a **lying** lifter (supine or prone, `isLying`) forward is the chest normal, which is vertical, so cue files use `up` / `down` there and **never `forward` / `back`**.
- `in` / `out` = along the body's left–right axis, toward / away from the midline, **only from a left / right point** (`l…` / `r…`); the midline has no "in".

**`highlight`**: joint or landmark names draw a ring; muscle ids (`MUSCLES`) tint that muscle and draw no ring.
- **`chest` is both a muscle id and a rig landmark: in cue files it is always the muscle** (the pecs, a tint). A ring at the chest uses the **`sternum`** landmark (keep `chest` too when the tint should show), and so does an arrow at the chest (an arrow is never anchored at a muscle id). This is what the still code does (`splitHighlight` in `src/demo3d/still/cache.ts`, `buildOverlays`).
- A tint shows only on the side of the body that faces the camera (no traps or rear delts from the front, no glutes on a seat): pick a view that shows the muscle, or use rings.

Both rules are enforced: `scripts/cue-rules.mjs` (an arrow at a muscle id; `in` / `out` from a midline point) and `src/data/exercises.diagrams.test.ts` (every cue file against the still code: `chest` tints and gets no ring, `up` / `down` arrows are world vertical, no `forward` / `back` arrow on a lying lifter).

### Valid pose names (`src/demo3d/rig/landmarks.ts`: `POSE_JOINTS`, `POSE_LANDMARKS`, `POSE_TARGETS`, `ANGLE_JOINTS`; JSON copy `docs/research/cues/_pose-names.json`)
`l` = the lifter's LEFT, `r` = RIGHT.
- Joints: `pelvis`, `lumbar`, `thorax`, `neckBase`, `headPivot`, `lShoulder`, `rShoulder`, `lElbow`, `rElbow`, `lWrist`, `rWrist`, `lGrip`, `rGrip`, `lHip`, `rHip`, `lKnee`, `rKnee`, `lAnkle`, `rAnkle`, `lHeel`, `rHeel`, `lToe`, `rToe`.
- Landmarks: `sitBones`, `sacrum`, `lowerBack`, `upperBack`, `chest` (rig only: in cue files `chest` is the muscle, see `highlight`), `sternum` (the point on the front of the chest for rings and arrows), `belly`, `hipFront`, `headBack`, and per side (`l…`/`r…`): `Palm`, `Sole`, `Ball`, `ShinFront`, `CalfBack`, `KneeFront`, `ThighFront`, `UpperThigh`, `ThighBack`, `UpperArmBack`, `ElbowBack`, `ForearmBack` (e.g. `lShinFront`).
- Angle joints (angle overlays only): `l/rShoulder` (thorax axis ↔ upper arm), `l/rElbow` (upper arm ↔ forearm), `l/rWrist` (forearm ↔ hand), `l/rHip` (torso ↔ thigh), `l/rKnee` (thigh ↔ shank), `l/rAnkle` (shank ↔ foot).
- Muscles (highlight only): `chest`, `upper-chest`, `front-delts`, `side-delts`, `rear-delts`, `triceps`, `biceps`, `brachialis`, `forearms`, `lats`, `upper-back`, `traps`, `lower-back`, `abs`, `obliques`, `glutes`, `abductors`, `adductors`, `quads`, `hamstrings`, `calves`, `hip-flexors`.

## 4. Components (stubs with final signatures)
| Import | Props | Owner |
|---|---|---|
| `@/demo3d/still/PoseStill` → `PoseStill` | `{ exerciseId; phase; view: PoseView; highlight?: string[]; overlays?: PoseOverlay[]; size?: number (px, default 240); label?: string; className? }` | CLIPS |
| `@/ui/diagrams/DiagramView` → `DiagramView` | `{ spec: DiagramSpec; exerciseId; size?: number; className? }` | CUE-UI |
| `@/features/exercises/components/RichCues` → `RichCues` | `{ exerciseId; cues?: RichCue[]; limit?: number; compact?: boolean; className? }` — each row has a 44 px "?" opening `CueSheet`; falls back to flat cues. Also exports `hasCues(exerciseId)`: whether a cue file or flat cues exist (callers skip their Technique section without them) | CUE-UI |
| `@/features/exercises/components/CueSheet` → `CueSheet` | `{ exerciseId; cue: RichCue \| null; open; onOpenChange }` | CUE-UI |
| `@/features/exercises/components/SetupCardView` → `SetupCardView` | `{ exerciseId; compact?: boolean; editableMemo?: boolean (default true); heading?: boolean (default true: its own "Setup" heading); className? }` — setup card + memos, one tap to edit; `heading={false}` inside a caller's titled section | CUE-UI |
| `@/features/focus/FocusPage` (default export) | route component for `/focus/:view?` (`view = 'details'` → details screen) | FOCUS |

## 5. Focus mode state machine (`@/features/focus/machine`)

Pure, fully unit-tested (`machine.test.ts`). Every event carries its own time `at` (epoch ms);
side effects come back as data. FOCUS's controller: build the plan → `initFocusState` or
`reconcile` the persisted state (`getMeta(focusStateKey(id))`) → dispatch events → perform effects
→ persist the new state (`setMeta`) → push to the native bridge.

### Plan
```ts
buildPlan({ session, sets, exercise: (id) => ({ name, logType, perHand? }), ghosts }): FocusPlan
```
- `ghosts`: `Map | Record<setId, { weightKg, reps, durationSec }>` = exactly what the classic logger shows as placeholders: per session exercise, `suggestNext(recent, repMin, repMax, increment, { units, barKg, deloadFloor })` (core/progression) → `matchPrevious(sets, recent[0].sets)` → `resolveGhosts({ … targetKg })` (features/workout/logic) — see `features/workout/components/ExerciseBlock.tsx` for the exact inputs. A set's `target` = the value typed on the row, else the ghost.
- `FocusPlan { sessionId, startedAt, title, exercises: PlanExercise[] }`; `PlanExercise { sessionExerciseId, exerciseId, name, logType, perHand, restSec (slot rest), repMin, repMax, supersetGroup, sets: PlanSet[] }`; `PlanSet { setId, exerciseIndex, setIndex, kind, number, of (warm-ups numbered apart), target, draft, done }`.
- Rebuild the plan whenever the session, its sets or the ghosts change, then `reconcile(plan, state, now)`.

### State
```ts
FocusState { v: 1; sessionId; rev; cursor: FocusCursor; status: Record<setId, 'done' | 'skipped'>; carry; nativeSeq; history: FocusUndoEntry[]; updatedAt }
FocusCursor { exerciseIndex; setIndex; setId | null; phase: 'ready' | 'working' | 'rest' | 'done'; phaseStartedAt; restEndsAt?; restSec?; pendingReps; pendingWeight; logged?: SetRef | null }
```
- `ready`: only at the very start and after a user-made change (skip / jump). TAP → `working`.
- `working`: set timer from `phaseStartedAt`. TAP → logs the cursor set with `pendingWeight` / `pendingReps` (duration exercises: the measured hold) → `rest` before the next open set, or `done` after the last one.
- `rest`: the cursor already points at the UPCOMING set; `logged` = the set just logged and `pendingReps` / `pendingWeight` are ITS values (quick entry → `updateSet`). Countdown to `restEndsAt`, overtime after it (`restRemainingSec`, `overtimeSec`). TAP → `working` of the cursor set, its values from `prefill` (target; a load the lifter changed carries to later sets of the exercise that planned the same load). After an exercise's last set the rest already shows the next exercise (render its intro: name, setup card, memos); the TAP goes straight into its set 1 — no extra `ready`.
- `done`: everything logged / skipped, or FINISH. TAP does nothing.
- Order = the classic logger's (`nextAfter`): straight sets in session order; supersets alternate partners with 0 s rest and rest after the round; no rest before a drop set (0 s rests start no timer, `restEndsAt = at`); after the last exercise the walk wraps to sets left open earlier (after a jump).

### Events (`focusReducer(plan, state, event) → { state, effects }`)
`TAP`, `UNDO`, `SET_REPS { reps }`, `SET_WEIGHT { weightKg }`, `SKIP_SET`, `SKIP_EXERCISE`, `JUMP_TO { exerciseIndex }`, `ADJUST_REST { deltaSec }` (from max(restEndsAt, now)), `END_REST` (countdown ends now, stays in rest), `FINISH`, `NATIVE { commands: NativeCommand[] }` — all with `at`.
- Skips in `ready` / `working` → `ready` on the next set; in `rest` the rest keeps running and the cursor moves on. JUMP_TO → first open set of that exercise (`ready`, or stays `rest`).
- UNDO reverts the last TRANSITION (tap / skip / jump), incl. a logged set (`restoreSet`) and the rest timer (`startRest` with what is left, or `stopRest`). Value edits are not undo steps. Stack ≤ 30, persisted with the state.

### Effects (perform in order)
| effect | controller does |
|---|---|
| `{ type: 'logSet', setId, values: { weightKg, reps, durationSec }, completedAt }` | `updateSet(setId, { ...values, done: true, completedAt })` (+ PR banner / haptics as the classic logger) |
| `{ type: 'updateSet', setId, values }` | `updateSet(setId, values)` |
| `{ type: 'restoreSet', setId, values }` | `updateSet(setId, { ...values, done: false, completedAt: 0 })` |
| `{ type: 'startRest', seconds, endsAt, setId }` | start the existing rest timer (features/timer `startRest`) ending at `endsAt`; `setId` = upcoming set for the "next" line |
| `{ type: 'stopRest' }` | `skipRest()` / clear |
| `{ type: 'finish' }` | `finishSession(sessionId)` → summary |

### Selectors / helpers
`currentSet`, `upcoming` (preview of what follows the cursor set), `progress → { exerciseNo, exerciseCount, setsDone, setsTotal }` (skipped sets leave the total), `prefill`, `nextAfter`, `firstOpenSet`, `restRemainingSec`, `overtimeSec`, `restTimerAt(state, now)`, `initFocusState(plan, now)`, `reconcile(plan, state, now)` (follows ticks / unticks / reorders from the classic view; keeps a set focus just logged while its write is in flight; drops the undo history only when sets it refers to are gone; returns the same object when nothing changed).

### Native commands and replay
```ts
NativeCommand { c: 'start' | 'finish' | 'undo' | 'reps' | 'weight' | 'adjustRest' | 'endRest' | 'skipSet' | 'skipExercise' | 'end'; v?: number; at: number; seq: number; source: 'notification' | 'media' | 'watch' }
```
- `start` applies only in ready / rest, `finish` only in working (double presses are harmless); `reps` / `weight` carry absolute values; `adjustRest` ± seconds; `end` = FINISH.
- `{ type: 'NATIVE', commands, at }` applies them sorted by `seq`, skipping `seq ≤ state.nativeSeq` (so event + drain double delivery is harmless), each at its own `at`. Timer effects collapse into ONE that matches the final state at `at` (`startRest` with what is left, or `stopRest`). `nativeToEvent(cmd, phase)` is exported.

## 6. Native session bridge (`@/native/workoutSession`)
```ts
interface WorkoutSessionBridge {
  readonly available: boolean
  start(plan: SessionPlan, snapshot: SessionSnapshot): Promise<void>   // (re)start + replace the plan
  update(snapshot: SessionSnapshot): Promise<void>
  stop(): Promise<void>
  drainEvents(): Promise<NativeCommand[]>                               // returns AND clears the queue
  addListener('event', cb: ({ commands }) => void): Promise<{ remove() }>
  setMediaControl(enabled: boolean): Promise<void>
  setGarminEnabled(enabled: boolean): Promise<void>
  getGarminStatus(): Promise<GarminStatus>   // unavailable | disabled | searching | app-missing{device} | connected{device}
  openGarminApp?(): Promise<void>
  requestPermissions(): Promise<{ notifications: 'granted' | 'denied' | 'prompt'; promoted?: 'granted' | 'denied' | 'unsupported' }>
}
getWorkoutSession(): WorkoutSessionBridge     // web / iOS / tests: webWorkoutSession (no-op, available = false)
setWorkoutSession(bridge)                     // NATIVE installs the Android implementation (Capacitor plugin 'WorkoutSession')
```
- `SessionPlan { v: 1; sessionId; title; startedAt; units; locale; watchLanguage; steps: SessionPlanStep[]; setsTotal; exerciseCount; mediaControl; garmin; exerciseSets? }`. `exerciseSets?: Array<{ total; done }>` (additive): per exercise in plan order, the sets not skipped and the sets logged; Android 16 sizes its progress segments with it (`toSessionPlan` always fills it).
  `steps` = the remaining open sets in the order a straight run performs them, starting with the cursor set (in rest: the upcoming set). `SessionPlanStep { setId; exerciseIndex; setIndex; exerciseId; exercise: {he, en}; exerciseNo; exerciseCount; setNo; setCount; kind; weightKg; weightLabel: {he, en} ("80 ק״ג" / "80 kg", "12.5 kg/hand", "+5 kg", ""); reps; durationSec; restAfterSec }`.
- `SessionSnapshot { rev; nativeSeq; phase; stepIndex (0, or −1 when done); phaseStartedAt; restEndsAt; restSec; pendingReps; pendingWeightKg; logged: { setId; exercise; setNo; setCount; durationSec? } | null; setsDone; setsTotal; exerciseNo; updatedAt }`. `logged.durationSec` (additive): the time held when the set just logged is timed (a `duration` exercise), absent for a reps set; the native mirror fills it the same way when it logs a step that has a `durationSec` target (`at − phaseStartedAt`, rounded).
- Pure converters (FOCUS uses them; unit-tested): `toSessionPlan(plan, state, { units, locale, watchLanguage, mediaControl, garmin })`, `toSnapshot(plan, state)`, `toWatchState(sessionPlan, snapshot, now)`, `weightLabel(kg, logType, perHand, units)` in `@/features/focus/sessionPlan`.
- **When JS calls what:** `start` when a focus session opens and whenever the plan changes (skip, jump, reconcile, exercise edits, settings change); `update` after every other state change; `stop` on finish / discard. On app resume and on every `'event'`: `drainEvents()` → dispatch `{ type: 'NATIVE', commands, at: Date.now() }` → perform effects → `update`.
- **Native mirror (while JS is paused):** keep `plan` + `snapshot`; handle notification / music / watch presses exactly like the reducer, walking `steps`: `finish` (working) → logged = steps[i], i + 1, phase rest with `restEndsAt = at + steps[i].restAfterSec·1000` (or done after the last step); `start` (ready / rest) → working of steps[i], `phaseStartedAt = at`, pending = the step's targets; `reps v` (rest: the logged set; else pending); `adjustRest v`, `endRest`, `undo` (own snapshot stack), `skipSet` (i + 1), `skipExercise` (to the first step of another exercise), `end`. Append every press to a persisted queue with `at` and a per-session increasing `seq` (starting above the snapshot's `nativeSeq`), emit `'event'` when the bridge is alive. Ignore a snapshot whose `rev` is older than the one held. Load shown natively is the plan target (JS's carry may differ; JS wins on drain).
- Notification (spec §6): working → [סיום סט]; rest → [התחלת סט] [+30] [דלג] where דלג = `endRest`. Rest-end alert: separate auto-cancelling high-importance notification "המנוחה נגמרה · סט 3/4" / "לחיצת חזה · 80 ק״ג × 8".
- Music buttons (opt-in `watchMediaControl`): play / pause = `start` or `finish` by phase, next = `endRest`.
- **Reserved Android notification ids and PendingIntent request codes** (`src/core/notificationIds.ts`; `notificationIds.test.ts` reads every Java source and fails on a number outside its owner's block). Each owner takes ids AND request codes from its own block only (a reused id replaces the notification; a reused request code with an equal intent is the same PendingIntent):

  | owner | block | used for |
  |---|---|---|
  | rest timer (`RestTimerNotifications.java`, `features/timer/sync.ts` on iOS) | 7300–7319 | ids 7301 countdown, 7302 finished (iOS 7301); request codes 7310–7316 |
  | workout session (`WorkoutNotifications` / `WorkoutMedia` / `WorkoutSession.java`) | 7400–7499 | id 7401 ongoing (the rest-end alert reuses 7302 on purpose); request codes 7420–7431 (7431 = the stale-session alarm, `WorkoutSession.REQ_STALE`) |
  | training-day reminders (`src/native/reminders.ts`) | 7600–7631 | notification ids AND the plugin's tap request codes (same number) |

## 7. Garmin Connect IQ watch protocol (v1)

- **Connect IQ app id (UUID): `d486cfd7-3e24-43ad-9edf-33c6edf910d5`** — `garmin/manifest.xml` `<iq:application id=…>` and the phone side `IQApp` (constant `CONNECT_IQ_APP_ID` in `@/native/workoutSession`).
- Target device: `epix2pro51mm` (Epix Pro Gen 2, 51 mm; verify the id against the SDK device list). Transport: Connect IQ `Communications` dictionaries; the phone is the source of truth.
- Every message has `t` (type) and `p: 1` (protocol version). A side receiving an unknown `p` ignores the message (the watch shows "update the app"). Time fields are seconds relative to the phone clock at send (`ts`), never absolute watch time.

**phone → watch `state`** (on every snapshot change, on `hello`, and 30 s after the last delivery while a workout is active (v3, D38: `ts` / `el` / `rl` / `wt` stamped at send, V3-CONTRACTS §15.7); `ph: 'idle'` when none). Keys a side does not know are ignored, and optional keys may be missing, so additive keys keep `p: 1`:

| key | type | meaning |
|---|---|---|
| `t` | `"state"` | |
| `p` | number | 1 |
| `ts` | number | phone epoch seconds when sent |
| `ph` | string | `ready` \| `working` \| `rest` \| `done` \| `idle` |
| `ex` | string | exercise name of the cursor set (watch language) |
| `sn`, `sc` | number | set n / N of the cursor set (in rest: the upcoming set) |
| `en`, `ec` | number | exercise n / M |
| `w` | string | load label, "" when none ("80 kg") |
| `r` | number | reps: target (ready / working) or the just-logged set's reps (rest; UP / DOWN edit it) |
| `k` | `"time"`? | additive: present only when the set `r` describes is timed, always with `d` (a timed set whose seconds are unknown is sent without both, which the watch shows the same way) |
| `d` | number? | with `k`: that set's seconds: the target (`durationSec` of the cursor step) in ready / working, the time held (`logged.durationSec`) in rest |
| `el` | number | seconds since the phase started (set timer / time resting) |
| `rl` | number? | rest only: seconds left, negative = overtime |
| `nx` | string? | rest only: "Bench · 80 kg × 8" (upcoming set) |
| `sd`, `st` | number | sets done / total |
| `wt` | number | workout elapsed seconds |
| `rv` | number | state revision (echoed in commands) |

**watch → phone `cmd`**: `{ t: 'cmd', p: 1, c, v?, rv }` with `c` ∈ `start` (START in ready / rest), `finish` (START in working), `skip` (end the rest countdown = `endRest`), `reps` (`v` = absolute reps, UP / DOWN in rest), `undo` (BACK), `end` (long-press BACK → menu → end workout). The phone maps it with `watchCommandToNative(msg)` and queues it like a notification press (source `'watch'`).

The phone drops a `cmd` equal to the previous one (same `c`, `v`, `rv`) within 1.5 s as a copy (GarminLink `DEDUPE_MS`). So the watch does not send, or show "Undo" for, a BACK within 2 s of its last undo while its `rv` is unchanged; once the first undo's `state` is on screen (new `rv`), the next BACK is sent.

**watch → phone `hello`**: `{ t: 'hello', p: 1 }` on app start, and at least every 30 s while a workout is shown → the phone answers with `state`. Any `hello` / `cmd` tells the phone the watch app is open: for 75 s after one (or until a `bye`) it posts no rest-end alert, which Garmin Connect would mirror to the wrist next to the watch app's own buzz.

**watch → phone `bye`**: `{ t: 'bye', p: 1 }` when the watch app is left with Exit app (sent first; the app exits once it is out, or after 1 s) and best effort from onStop on any other exit → the phone stops counting the watch app as open (watchHeardAt = 0) and posts the rest-end alert itself again at once. Phones that do not know `bye` ignore it (unknown `t`).

Watch UX (spec §7): screens active set (big set timer), rest (ring countdown + next set), exercise intro; vibrate at rest end (when `rl` crosses 0 locally, counting down from the last `state`).

## 8. Schedule (`@/features/schedule/schedule`, owner SCHEDULE)
Pure; weekday 0 = Sunday (local time).
- `scheduleOf(program) → ProgramSchedule` (default rotation), `weekdayOf(t)`.
- `todayPlan(program, now?) → { mode: 'rotation' } | { mode: 'weekdays'; day: 'YYYY-MM-DD'; weekday; workoutId: ID | null }` (null = rest day).
- `nextTrainingDay(program, from?, { includeToday? = true }) → { day; weekday; workoutId; daysAway } | null`.
- "Trained on a day" = a finished session of **any** program that started that local day (`trainedOn`). One rule for the week strip's `done`, the Train hero's "today's workout is done" and `missedWorkout`, so the strip and the hero never disagree, and a lifter who switched programs is not told a workout "is still waiting".
- **v3 (V3-SPEC §6.3, §8; implemented in `schedule.ts`):** `trainedOn(sessions, day, kind = 'lifting')` is still one rule shared by the week strip, the hero and `missedWorkout`, now applied per kind. The lifting `DayState` uses `'lifting'` (a finished session without `kind: 'stretch'`), so a stretch session never marks a lifting day; `'stretch'` marks a stretch slot (`StretchDay.done`), which is never "missed". Activities (a separate table) never reach `trainedOn`: they add only the "+ n activities" clause (`activityClause`, counting activities and finished stretch sessions).
- `missedWorkout(program, sessions, now?, lookbackDays = 1, history?: PlanHistory) → ScheduledDay (daysAway < 0) | null` — a scheduled day in the lookback on which nothing was trained, with nothing trained since. The 5th parameter (`PlanHistory = { since?, changed? }`) is additive: days the plan did not cover yet never count.
- `weekProgress(days)` ("N/M workouts this week") = days trained, one per day, capped at the planned days; the line is hidden when no day is planned.

## 9. Quality gates for every agent
`npx tsc -b` clean for your files · `npx vitest run <your tests>` · content: `node scripts/build-exercises.mjs --check` · UI: Playwright screenshots looked at (he / en, dark / light, 360 / 412). Commit only your paths, never push, never merge PR #1.
