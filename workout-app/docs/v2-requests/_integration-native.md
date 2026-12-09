# Integration ledger: INT-NATIVE (Android native, Garmin watch app, CI, the TS bridge)

Lane paths: `android/**`, `garmin/**`, `/.github/workflows/**`, `src/native/**`,
`src/features/focus/sessionPlan.ts` (+ test), `docs/GARMIN.md`, the native docs (`docs/NATIVE-V2.md`,
V2-CONTRACTS §6 / §7). Every request file in this folder was read. Items that belong to another lane
are listed at the end with their owner.

## Commits

| commit | what |
|---|---|
| `56a4fc3` | CI: "Native unit tests" step before "Build debug APK" (+ test report upload on failure) |
| `8476fbe` | Watch protocol: timed sets (`k` / `d`), `SessionSnapshot.logged.durationSec`, Java + TS + tests + docs |
| `d1a5c0f` | No phone rest-end alert while the watch app is open; watch keepalive hello; JUnit + docs |
| `1271ca4` | Native docs follow the integrated app; notification id table in V2-CONTRACTS §6 |
| `32199f5` | This ledger |
| (next) | Reminder ids come from the reserved block (INT-APP's optional HANDOFF) |

## native.md

| § | item | outcome |
|---|---|---|
| 1 | FOCUS: `SessionPlan.exerciseSets` for exact progress segments | **Already done before**: declared in `src/native/workoutSession.ts` (`9ffbfcc`), filled by `toSessionPlan` (`b766ade`), read by `WorkoutSessionJson.plan` / `WorkoutProgress`. In `8476fbe` `toSessionPlan` returns plain `SessionPlan` (the intersection type is gone) and V2-CONTRACTS §6 lists the field. |
| 2 | FOCUS: `stop()` wherever an active session ends | **Already done before**: classic finish / discard (`2356d34`), backup import and delete-all (`b766ade`), app-start check `src/app/nativeSession.ts` called from `main.tsx` (`3139b65`), and `FocusNativeSync` stops it when the workout ends while mounted. NATIVE-V2 §2 updated in `1271ca4`. |
| 3 | FOCUS (Settings): wire `getGarminStatus` / `openGarminApp` / `requestPermissions` / `setGarminEnabled` / `setMediaControl` | **Already done before**: `src/features/settings/components/WatchSection.tsx` (`79606f2`, `8a5bc97`, `cedef70`). |
| 4 | INTEGRATOR: run the JUnit tests in CI | **Done** in `56a4fc3`: `./gradlew --no-daemon testDebugUnitTest` in `workout-app/android` right before "Build debug APK" (plus an "Upload native test report" step on failure). The Telegram step and its trigger are untouched. YAML parsed with Python `yaml.safe_load`; step order checked. See "Verification" for why the tests also pass on Gradle's mockable `android.jar`. |
| 5 | FOCUS / INTEGRATOR: keep the session in sync outside focus mode | **Already done before**: `<FocusNativeSync />` mounted in `src/app/AppShell.tsx` outside `#/focus*` (`3139b65`); it starts / updates / drains like focus mode. NATIVE-V2 §4 / §10 no longer call it open (`1271ca4`). |
| 6 | FOCUS: an `'event'` during a drain is dropped | **Already done before**: `createDrainer` in `useFocusController` drains again after an in-flight drain (`0b41c72`). |
| 7 | FOCUS (Settings): `openGarminApp()` opens Garmin Connect | **Already done before**: label "Open Garmin Connect" / "פתיחת Garmin Connect" and the USB guide hint (`8a5bc97`, `cedef70`). |
| 8 | INTEGRATOR: emulator screenshot of the notification in CI | **Declined.** Neither cheap nor robust: an emulator job on GitHub runners needs KVM and boots slowly (about 10 min per API level, flaky boots and ANR dialogs). Reaching the notification means driving the real app: onboarding, a program, starting focus mode and logging a set, all through `adb` taps against a WebView with no stable ids, in Hebrew and dark mode, on API 34 and 36. It would be a second e2e suite that only one person looks at, for a check the first install on the owner's phone gives anyway. NATIVE-V2 §10 item 6 says so (`1271ca4`). |

## garmin.md

| § | item | outcome |
|---|---|---|
| 1 | NATIVE: no mirrored rest-end alert while the watch app is in use | **Done** in `d1a5c0f`, stronger than proposed. `GarminLink` records when a `hello` or `cmd` from the watch app last arrived (`watchHeardAt`); the app counts as open for `WATCH_APP_OPEN_MS` = 75 s after one. The proposal's other signal, "a `sendMessage` succeeded", is not used: a message also succeeds into a closed app's mailbox. The watch app now says `hello` at least every 30 s during a workout (`garmin/source/Session.mc` `ALIVE_MS`), so the phone keeps hearing from it. `WorkoutSession.alertRoute(appVisible, watchAppOpen)` returns `ALERT_NONE` while the app is open, so the phone posts **no** 7302 alert. The proposal was `setLocalOnly(true)` + the quiet channel, but a Garmin developer-forum bug report ("should respect setLocalOnly flag for notifications") says Garmin ignores that flag today, and a quiet notification is still mirrored. The ongoing notification still turns to overtime, and the in-app cue plays when Forma is on screen. Without the watch app, alerts are unchanged (loud in the background, quiet on screen). JUnit: `noPhoneRestAlertWhileTheWatchAppIsOpen`, `theWatchAppCountsAsOpenForAWhileAfterItsLastMessage`; vitest source check ties `WATCH_APP_OPEN_MS ≥ 2 × ALIVE_MS`. Known edge: a watch app closed less than 75 s before a rest end means no phone alert for that rest end. |
| 2 | FOCUS (Settings): the watch app is sideloaded, not in the store | **Already done before** (`cedef70`, sideload help in `watchStrings.ts`). |
| 3 | FOCUS + NATIVE + INTEGRATOR (contract §7): say when a set is timed | **Done** in `8476fbe`. The names the watch already reads are used: `WatchStateMessage.k?: 'time'` and `d?: number`, still `p: 1`. `k` and `d` are sent together, only when the seconds are known: ready / working → the cursor step's `durationSec` target; rest → the logged set's time held. `SessionSnapshot.logged.durationSec?` (additive): `toSnapshot` takes the stored value once the write has landed (`PlanSet.done`, which also carries a later correction), else what the TAP logged (from the undo entry: working start → rest start, rounded like `logValues`). Java side: `WorkoutMirror.Logged.durationSec`, filled when the mirror finishes a step with a `durationSec` target itself. `WorkoutSessionJson` reads the field, and `WorkoutWatch.state` sends `k` / `d` like `toWatchState`. Compatibility: an old watch ignores unknown keys; the new watch shows a missing `k` as before (`r` = 0 → no reps row); an old phone never sends them. The watch UI already shows them (READY / WORKING target "45 sec", REST time held without chevrons, `MainView.drawRest`). No Monkey C change was needed. No focus-controller change was needed: a TAP makes a new state, which the controller pushes with `update`. Tests: `sessionPlan.test.ts` ("timed sets on the watch"), `WorkoutWatchTest` (`timedSetSendsItsTargetThenTheTimeHeld`, `timedSetKeysFollowTheJsSnapshot`, reps sets carry neither key), and a source check that every `WatchStateMessage` key is sent by `WorkoutWatch.java` and read by `Session.mc`. Docs: V2-CONTRACTS §6 / §7, NATIVE-V2 §7, GARMIN.md. |
| 4 | NATIVE + INTEGRATOR: a per-press id `n` in `cmd` | **Declined.** The only command it helps is `undo`: every other command is already harmless to repeat (phase-gated `start` / `finish`, absolute `reps`, `skip`, `end`). Retrying `undo` safely needs more than `n`. The ids must be unique across watch-app runs, because a fresh run restarts its counter and must not be dropped as a repeat of the last run. The watch must also know the phone drops repeats before it retries `undo`, or an older APK would undo twice. That means a capability or ack key in `state` (e.g. the phone echoing the last applied `n`) plus new retry logic in `Link.mc`. That watch code could not be compiled or run here: the Connect IQ SDK and device files need a Garmin login, and `tools/check.mjs` only checks syntax and symbols. The failure it fixes is rare and visible (an undo that timed out shows "Phone not connected"; BACK again). Design for a later round: `n` seeded per run, the phone keeps the last ~16 `n` per device for a few minutes and echoes `an` (last applied `n`) in `state`, and the watch retries `undo` only once it has seen `an`. |

## focus.md

| § | item | outcome |
|---|---|---|
| 1 | INTEGRATOR: mount `<FocusNativeSync />` | **Already done before** (`3139b65`, `src/app/AppShell.tsx`, lane INT-APP). |
| 2 | INTEGRATOR: stop the native session at app start | **Already done before** (`3139b65`, `src/app/nativeSession.ts`, `main.tsx`). |
| 3 | NATIVE: declare `exerciseSets` on `SessionPlan` | **Already done before** (`9ffbfcc`). In `8476fbe` the intersection type in `sessionPlan.ts` is dropped (`toSessionPlan(): SessionPlan`, `ExerciseSetCounts` derived from the interface). |
| 4 | UI: a watch icon | Not this lane (INT-APP); done in `cedef70`. |
| 5 | Timer strings: focus mode always times its rests | Not this lane (INT-APP); done in `cedef70`. |
| status | NATIVE §1 / §2 / §3 / §5 / §6 / §7 | Confirmed above. |

## schedule.md

| § | item | outcome |
|---|---|---|
| 5 | V2-CONTRACTS §6: reserved Android notification ids and request codes | Code and test **already done before** (`fa5cd2f`: `src/core/notificationIds.ts` + test, whose comment points to V2-CONTRACTS §6). The §6 table itself was missing; **done** in `1271ca4`. The table matches every 7xxx literal in the Java sources: 7301, 7302, 7310–7316, 7401, 7420–7428, 7430. This lane's commits add no new id or request code; `notificationIds.test.ts` passes. |
| 1–4, 6, 7 | reminders start, duplicate keeps days, plan history, §8 note, week start, active record | Not this lane (INT-APP / schedule paths). |
| 5 (HANDOFF from INT-APP, optional) | `src/native/reminders.ts` takes its ids from `NOTIFICATION_ID_BLOCKS.reminders` | **Done** in the commit "reminder ids come from the reserved block". `REMINDER_ID_BASE` = `reminders.from` (7600), `REMINDER_ID_COUNT` = `to − from + 1` (32), so the values do not change. `notificationIds.test.ts` and `src/native` tests pass. |

## Other request files (read, nothing for this lane)

- `clips.md` §1–4, `content-L1.md` §1–5, `content-L2.md` §1–5, `content-P1.md` §1–5,
  `content-P2.md` §1–3: 3D clips and cue content (INT-CONTENT; see `_integration-content.md`).
- `cue-ui.md` §1–8: styles, navigation race, memo notes, focus details (INT-APP / INT-CONTENT).

## HANDOFF

- **To INT-APP (optional, small).** `src/features/focus/useFocusController.ts`, the "native bridge: push" effect, pushes `update(snap)` only when the `FocusState` object changes. A time held that is corrected in the details screen during the rest (a DB write only, no state change) reaches the watch at the next state change, not at once. Proposal: keep the last pushed snapshot JSON and also push when `JSON.stringify(snap)` differs:
  ```ts
  const lastSnapKey = useRef<string | null>(null)
  // … inside the effect, after computing `snap` and `key`:
  const snapKey = JSON.stringify(snap)
  if (key !== lastPlanKey.current) { lastPlanKey.current = key; lastSnapKey.current = snapKey; void bridge.start(sp, snap).catch(noop) }
  else if (lastPushed.current !== state || snapKey !== lastSnapKey.current) { lastSnapKey.current = snapKey; void bridge.update(snap).catch(noop) }
  ```
  Without it nothing breaks: the stored value is used from the next state change on.

## Verification

- **JUnit (55 tests, was 51)**, the NATIVE builder's harness (`javac --release 21`) against:
  - Robolectric `android-all` 36;
  - the Connect IQ 2.4.0 `classes.jar`;
  - Capacitor / androidx stubs and a throwaway `R.java`;
  - JUnit 4.13.2.

  All app Java compiles and all tests pass. Gradle cannot run here: `dl.google.com` (Google Maven, AGP) is blocked.
- **The CI step's environment, simulated.** `testDebugUnitTest` runs on AGP's *mockable* `android.jar`, where every framework method throws "not mocked" and static initialisers do nothing. A jar built the same way (ASM over `android-all` 36: method bodies throw, `<clinit>` empty) runs all 55 tests green. A probe confirmed the jar throws (`Color.parseColor`, `JSONObject.put`) and gives `SDK_INT` = 0. So the tests touch no Android or `org.json` code at runtime. `WorkoutSessionJson` (org.json) was checked separately against the real `org.json`: `logged.durationSec` as int, as double, as null, missing, negative, and as a string.
- **TS:** `npx tsc -b` clean; `npx vitest run src/native src/features/focus` green; full `npx vitest run`: 81 files, 1016 tests passed.
- **Watch app:**
  - `node garmin/tools/check.mjs` passes, and `check-mutations.mjs` catches all 28 mutations.
  - No Connect IQ SDK here (it needs a Garmin login), so `Session.mc` was not compiled. The only Monkey C change is the keepalive condition in `onTick`, a new class constant and a local `var`, checked by reading.
  - The `garmin-watch` workflow runs on this push: the self-check always, and a full build only if the Garmin secrets exist.
- **Not verified on a device:** whether Garmin Connect mirrors the ongoing notification's overtime update (out of scope), and the 30 s keepalive's effect on the watch battery (one small message per 30 s, like the phone's heartbeat).
