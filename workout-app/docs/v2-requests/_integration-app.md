# Integration ledger: app

This ledger covers the app lane of the v2 integration. That lane owns:
- `src/**`, except `src/native/**`, `src/features/focus/sessionPlan.ts` (and its test) and `src/data/**`;
- `src/main.tsx`, `index.html`;
- `e2e/**`.

It lists every request item that was considered. Each item has one of four outcomes:
- **done**, with the commit and how it was done;
- **already done before**, with the evidence;
- **declined**, with the reason;
- **HANDOFF**, saying who it goes to and the exact proposal.

Commits made in this lane:
- `6fa9b46`: duplicates keep their fixed days; every path records the active program.
- `3139b65`: reminders start with the app; the native session follows the full log.
- `0b41c72`: focus drains every press; details headings; an unknown load shows a dash.
- `cedef70`: watch icon, sideload help and timed focus rests in the Settings copy.
- `fa5cd2f`: reserved Android notification id blocks, enforced by a test.
- `f4a20fa`: types pin the pose overlay frame the stills draw.
- `5cd5b54`: deep links survive a reload's step back; focus clears the tab bar.
- `59812dd`: the regressions e2e follows the 65° curl name and waits for settled toasts.
- `95ac571`: segmented labels wrap at large text before the row scrolls.
- `c26d61b`: an unknown rest load has no minus beside its dash.
- `908c1d8`: this ledger.
- (next): the watch gets a corrected time held at once (INT-NATIVE's HANDOFF), and this ledger's update.

## schedule.md

| Item | Outcome |
|---|---|
| §1 Start the reminder sync at app start | **Done** in `3139b65`. `src/main.tsx` calls `initReminders()` (idempotent) right after the first render, on every platform; it does nothing where local notifications are not available. |
| §2 `repo.duplicateProgram` keeps the fixed days | **Done** in `6fa9b46`. `duplicateProgram` runs in one transaction over `programs` + `meta`: it builds the old → new workout id map, remaps `schedule.days` with `remapSchedule`, and copies both plan history rows (`schedule.since:` and `schedule.changed:`) to the copy's id. `duplicateProgramKeepingDays` (`src/features/programs/data.ts`) is now a plain call to it, so every caller gets the same copy. Tests in `src/core/repo.test.ts` ("programs: fixed days and the active-program record"). The e2e "a duplicated program keeps its fixed days" (`e2e/schedule.spec.ts`) passes. |
| §3 Plan history on the weekdays schedule instead of `meta` | **Declined.** The request marks it "not needed for v2". It would change the `ProgramSchedule` type, the backup format and the schedule role's history code for no user-visible change. The `meta` rows work, and duplicates now copy them (§2). |
| §4 V2-CONTRACTS §8 note on what "trained" means | **HANDOFF** to the owner of `docs/V2-CONTRACTS.md` (not in this lane's paths). Proposal: replace the `missedWorkout` bullet in §8 with the text of schedule.md §4, verbatim: "Trained on a day" = a finished session of **any** program that started that local day (`trainedOn`); one rule for the week strip's `done`, the Train hero's "today's workout is done" and `missedWorkout`; `missedWorkout(program, sessions, now?, lookbackDays = 1, history?: PlanHistory)` with the additive 5th parameter `{ since?, changed? }`; `weekProgress` = days trained, one per day, capped at the planned days, hidden when no day is planned. The code already behaves this way. |
| §5 Reserved notification ids and request codes | **Done** in `fa5cd2f` (code and test). `src/core/notificationIds.ts` exports `NOTIFICATION_ID_BLOCKS` (rest timer 7300–7319, workout session 7400–7499, reminders 7600–7631) and `IOS_REST_NOTIFICATION_ID = 7301`, which `src/features/timer/sync.ts` now uses. `src/core/notificationIds.test.ts` reads every Java file under `android/app/src/main/java` and fails if a 7xxx literal falls outside its owner's block (`RestTimer*` files → rest timer, the rest → workout session). It also checks that the reminder base and count from `src/native/reminders.ts` stay inside 7600–7631. The contract text was the open part: INT-NATIVE added the id-block table to V2-CONTRACTS §6 in `1271ca4`, pointing at `src/core/notificationIds.ts` and its test (**already done**, no HANDOFF left). **Optional HANDOFF** to INT-NATIVE: `src/native/reminders.ts` may import `NOTIFICATION_ID_BLOCKS.reminders` instead of its own base; the test already holds both to the same block. |
| §6 Week start of the fixed-days views | **Declined** (no change). V2-SPEC §4 sets the editor chips to start on Sunday in Hebrew and Monday in English (display only). The Train week strip already follows `weekStartFor`, like History and Progress. |
| §7 Record a program becoming active outside the programs feature | **Done** in `6fa9b46`. New `activateProgram(programId \| null)` in `src/core/repo.ts`: one transaction that sets `activeProgramId` and writes the `schedule.active` record `{ programId, since }`, and does nothing when the program is already active. It is now used by `deleteProgram` (the fallback is the most recently edited program that is not archived), `doSeed` and `installTemplate(…, makeActive)` (`src/app/seed.ts`), and the keep-A/B path of `applyProgramChoice` (`src/features/onboarding/programChoice.ts`). `deleteProgram` also deletes the deleted program's plan history rows. Tests: `repo.test.ts`, `seed.test.ts`, `programChoice.test.ts`. **HANDOFF** to the owner of `docs/V2-CONTRACTS.md`: under §1 "Repo helpers", add "`activateProgram(programId \| null)`: sets `settings.activeProgramId` and writes the `schedule.active` record in one transaction; every path that changes the active program goes through it" and "`duplicateProgram(pid)` copies the fixed days (remapped to the copy's workout ids) and the plan history rows". |

## focus.md

| Item | Outcome |
|---|---|
| §1 Mount `<FocusNativeSync />` outside focus mode | **Done** in `3139b65`. `src/app/AppShell.tsx` lazy-loads it and mounts it only while the bridge is available (Android) and the route is not `#/focus` or `#/focus/…` (`isFocusRoute`, exported). Tests in `src/app/AppShell.test.tsx`: mounted on Android off focus routes, not on focus routes, never on web. |
| §2 Stop the native session at app start when no workout is active | **Done** in `3139b65`. `src/app/nativeSession.ts` `stopStaleWorkoutSession()` calls `bridge.stop()` when the bridge is available and `getActiveSession()` finds nothing. `src/main.tsx` imports it lazily on native only, after the first render. Tests in `src/app/nativeSession.test.ts`. |
| §3 NATIVE: declare `exerciseSets` on `SessionPlan` | **Already done before.** NATIVE declared it in `src/native/workoutSession.ts`, and INT-NATIVE dropped the intersection type in `8476fbe` ("toSessionPlan returns plain SessionPlan"). Neither file is in this lane's paths. |
| §4 A watch icon | **Done** in `cedef70`. `src/ui/icons.ts` exports `WatchIcon` (Phosphor `Watch`, regular), and the Garmin row in `WatchSection.tsx` uses it. Checked in screenshots (he / en, dark / light). |
| §5 Timer strings: focus mode always times its rests | **Done** in `cedef70`, using the proposed text verbatim in `src/features/timer/strings.ts` `autoStartHint` (en + he). |

## native.md

| Item | Outcome |
|---|---|
| §1 FOCUS: `SessionPlan.exerciseSets` | **Already done before.** The status in the file says so, and see focus.md §3. |
| §2 FOCUS: `stop()` wherever a session ends | **Already done before** for the classic finish / discard, backup import and delete-all (`2356d34`, `DataSection.tsx`). The app-start hole is focus.md §2, **done** in `3139b65`. |
| §3 FOCUS: wire the bridge's status calls | **Already done before.** `WatchSection.tsx` uses `getGarminStatus`, `openGarminApp`, `setGarminEnabled` and `setMediaControl`. |
| §4 INTEGRATOR: run the JUnit tests in CI | **Already done before** by INT-NATIVE in `56a4fc3` (`.github/workflows/forma-android.yml` runs `testDebugUnitTest` before the APK build). That file is not in this lane's paths. |
| §5 Keep the session in sync outside focus mode | **Done** in `3139b65`. It is the same change as focus.md §1. |
| §6 FOCUS: a `'commands'` event during a drain is dropped | **Done** in `0b41c72`. The fix was already inline in `useFocusController.ts` but had no test. It is now `createDrainer(read, apply)` in `src/features/focus/controller.ts`: one drain at a time, and an event during a drain makes the loop read again after it. A failed read ends the run. The hook uses it for every drain (mount, `'event'`, resume). Tests: "createDrainer (native commands)" in `controller.test.ts` (an event in flight, many events folding into one re-read, a failing read). |
| §7 Settings: `openGarminApp()` opens Garmin Connect | **Done.** The label already read "Open Garmin Connect" / "פתיחת Garmin Connect". The help text was changed in `cedef70`, together with garmin.md §2, to say how the app really gets onto the watch, without the brand name or a repo path: en "The watch app is not in the Connect IQ store: it is copied to GARMIN/APPS on the watch over USB." / he "אפליקציית השעון לא נמצאת בחנות Connect IQ: היא מועתקת בכבל USB לתיקייה GARMIN/APPS בשעון." |
| §8 INTEGRATOR: an emulator screenshot of the notification in CI | Not in this lane's paths (`.github/workflows/**`). INT-NATIVE, who edits that workflow in this round, recorded it as **declined** in `docs/NATIVE-V2.md` (`1271ca4`). |

## garmin.md

| Item | Outcome |
|---|---|
| §1 NATIVE: no mirrored rest-end alert while the watch app is in use | **Already done** by INT-NATIVE in `d1a5c0f` (`GarminLink.java`, `WorkoutSession.java`, JUnit). Not in this lane's paths. V2-CONTRACTS §7 describes the 75 s window. |
| §2 Settings: the watch app is sideloaded | **Done** in `cedef70`. The help text is in native.md §7. The proposal's "forma.prg" and "docs/GARMIN.md" were left out on purpose: no old brand name in new UI text, and no repo path in the app. |
| §3 Say when a set is timed (`k` / `d`) | **Already done before** by INT-NATIVE in `8476fbe`: `WatchStateMessage` `k` / `d`, `toWatchState`, `toSnapshot` (`logged.durationSec`), `WorkoutWatch.state`, the JUnit and vitest cases, and V2-CONTRACTS §6 / §7. None of it is in this lane's paths, and the `toSnapshot` / `toWatchState` signatures did not change. INT-NATIVE's ledger then handed one small follow-up to this lane, **done** (see "HANDOFFs received" below). |
| §4 A per-press id `n` in `cmd` | **Not acted on in this lane.** It is all in `src/native/workoutSession.ts`, Java and the watch app, and INT-NATIVE **declined** it (`_integration-native.md`, garmin.md row 4). No HANDOFF to this lane. |

## cue-ui.md

| Item | Outcome |
|---|---|
| §1 Keep focused controls clear of the fixed tab bar | **Done** in `5cd5b54`. In `src/styles/index.css`, `html` gets `scroll-padding-block-end` = max(tab bar + rest dock + keypad dock, safe area) + 0.5rem, and `scroll-padding-block-start` = max(top bar, safe area) + 0.5rem. Each uses the runtime-measured variables. e2e `e2e/navigation.spec.ts` (third test): below-the-fold controls on Settings, focused or scrolled into view "nearest", end above the tab bar. It fails without the change. |
| §2 A hash change right after a reload can be undone | **Done** in `5cd5b54`. In `src/app/navigation.ts`, when a fresh entry (a deep link) lands while the startup stale-overlay `history.back()` is still pending, its URL is kept. After the back lands, it is pushed again. Chrome drops that fresh entry when the pending back commits, so a forward would land on the stale overlay entry. e2e `navigation.spec.ts` (first test): a deep link that overtakes the startup back lands on the exercise, and Back then goes to Train. It fails without the change. The same commit also fixes onboarding: it pushed an overlay entry over Train while it finished. `OnboardingPage.tsx` now releases its layer with `flushSync` before `navigate('/', { replace: true })` (second test). |
| §3 Note: "My numbers" replaced the setup rows | **No action needed.** A grep of `e2e/**` finds no spec using the old "ההגדרות שלי" rows. |
| §4 Content: two cue details name "My setup" | Content lane: **done** in `3322b89` (see `_integration-content.md`). |
| §5 FOCUS: no second heading over the setup card | **Done** in `0b41c72`. `FocusDetails.tsx` renders `<SetupCardView … heading={false} />` under its own section heading. That heading now reads "Setup and position" / "כיוון והתמקמות". Checked in screenshots: one heading. |
| §6 Note: the tempo diagram is HTML | **No action needed.** It is CUE-UI's documented exception, and nothing in this lane depends on it. |
| §7 FOCUS: skip Technique for an exercise without cues | **Done** in `0b41c72`. In `FocusDetails.tsx`, the Technique section renders only when `hasCues(exercise.exerciseId)`. |
| §8 Note: new memo key "Start position" | **Already done before.** `MEMO_KEY_IDS` in `src/features/exercises/memoKeys.ts` has `'start'`, and its strings are "Start position" / "נקודת התחלה". |
| Contract text for §5 / §7 | **HANDOFF** to the owner of `docs/V2-CONTRACTS.md`. In the §4 table, the `SetupCardView` props should read `{ exerciseId; compact?: boolean; editableMemo?: boolean (default true); heading?: boolean (default true: its own "Setup" heading); className? }`. The `RichCues` row should add "`hasCues(exerciseId)`: whether a cue file or flat cues exist (callers skip their Technique section without them)". |

## clips.md and content-*.md

These belong to the content lane, and `_integration-content.md` records each item. This lane did one of them:

| Item | Outcome |
|---|---|
| clips.md §4: `src/core/types.ts` overlay comment | **Done** in `f4a20fa`. The `PoseOverlay` comment now says: `up` / `down` are world vertical; `forward` is the chest normal for a lying lifter; the shoulder level is the line through the shoulder-joint centres; and `chest` in `highlight` is the muscle (use `sternum` for a ring). It agrees with V2-CONTRACTS §3 as the content lane wrote it in `5d1d647`. |
| content-P1 / P2 / L1 / L2, clips.md §1–§3 and fix rounds | Content lane. They touch nothing in this lane's paths. |

## HANDOFFs received

| From | Item | Outcome |
|---|---|---|
| INT-NATIVE (`_integration-native.md`, "HANDOFF") | The native push in `useFocusController.ts` sent `update` only when the `FocusState` object changed, so a time held corrected in the details screen during the rest (a DB write only) reached the watch at the next state change | **Done** in the commit after `908c1d8`. The push now keeps the last plan JSON, snapshot JSON and state. It sends `start` on a new plan, and `update` on a new state **or** a changed snapshot. The decision is the pure `nativePush(last, plan, snap, state)` in `src/features/focus/controller.ts`, and the hook calls it. Tests: "nativePush (what the native session is sent)" in `controller.test.ts`. |
| INT-NATIVE | schedule.md §5 contract table and `reminders.ts` on the reserved block | INT-NATIVE did both itself (`1271ca4`, `fea1d4a`). |

## Known gaps given to this lane

| Item | Outcome |
|---|---|
| The rest panel's weight stepper showed 0 for a set logged without a weight | **Done** in `0b41c72` and `c26d61b`. A loaded set with no weight (a press on the notification or the watch) shows "—", spoken "No weight logged" / "לא נרשם משקל". Its first + puts in the exercise's starting load (`startingLoadKg`: the empty bar on a barbell, else 10 kg / 20 lb), and − is not drawn while the value is unknown, so it does not read as a second dash. Bodyweight work stays "BW" at 0. Tests: `controller.test.ts` (`startingLoadKg`) and `RestPanel.test.tsx`. Screenshots: he / en, dark / light, 360 / 412. |
| SegmentedControl at 200 % text scrolled instead of wrapping | **Done** in `95ac571`. There is a new `wrap` fit. When the labels do not fit side by side but each label's longest word fits an equal share, the segments keep equal shares and the labels wrap, with the row growing taller (at least 44 / 56 px). The row scrolls only when one word is too wide for its share. The fit is measured from the labels' one-line and longest-word widths, so it cannot flip back and forth. e2e in `schedule.spec.ts`: at 360 px and 200 % text, "Rotation \| Fixed days" has equal halves, "Fixed days" on two lines, no row scroll and no page scroll. |
| e2e `regressions.spec.ts:72`: curl renamed | **Done** in `59812dd`. `CURL` is the 65° name "כפיפת מרפקים בישיבה בשיפוע קל". |
| e2e `regressions.spec.ts:21`: flaky | **Done** in `59812dd`. The overlap checks poll (`expect.poll`). The editor helper waits for its links and "Add exercise". Each loop pass waits for the removal dialog, the hidden sheet and zero edit rows before it measures. It passed 4 / 4 on repeated runs. |

## Checks run

- `npx tsc -b`: clean (after the push follow-up).
- `npx vitest run` (full suite, after the push follow-up): 81 files, 1020 tests passed.
- e2e against a production build of `c26d61b` on port 5195 (`--project phone-390`), 31 passed. The push follow-up only runs where the native bridge is available (Android), so the web e2e cannot see it; its unit tests cover it. Results: `navigation` 3, `regressions` 4, `schedule` 6, `focus` 4, `cues` 2, `programs` 1, `onboarding` 1, `settings` 1, `workout` 4, `workout-flow` 5.
- Screenshots looked at (he / en, dark / light, 360 / 412): the program editor's mode control at 200 % text, Settings at 200 % text, Settings watch rows and the timer hint, focus details, and the focus rest panel with an unknown load (before and after the first +).
