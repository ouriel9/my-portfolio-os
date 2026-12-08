# NATIVE → requests to other roles

From the Android live-workout session work (`docs/NATIVE-V2.md`). Nothing here blocks the
build: the native side works without each item and says what falls back.

## 1. FOCUS: optional `SessionPlan.exerciseSets` for exact progress segments (nice to have)

**Status: done.** FOCUS fills it (`toSessionPlan`), and NATIVE declared the optional field on
`SessionPlan` in `src/native/workoutSession.ts` (FOCUS request 3), so FOCUS can drop its
intersection type.

**Why.** On Android 16 the notification shows `Notification.ProgressStyle`: one segment per
exercise, sized by its sets, with the sets logged as progress. `SessionPlan.steps` only holds the
*remaining* sets, so natively the sets already logged collapse into one leading segment.

**Request (additive, optional field).**

```ts
// SessionPlan (src/native/workoutSession.ts)
/** Per exercise in plan order: sets not skipped, and sets logged (progress segments). */
exerciseSets?: Array<{ total: number; done: number }>
```

Filled in `toSessionPlan()` from `plan.exercises[i].sets` and `state.status` (skipped sets left
out of `total`). Index = `exerciseIndex`. `WorkoutSessionJson.plan()` already reads it, and
`WorkoutProgress` uses it when it is there (`WorkoutProgressTest.exactCountsWhenThePlanCarriesThem`).
Without it, the fallback stays in use.

## 2. FOCUS: call `getWorkoutSession().stop()` wherever an active session ends (should do)

`useFocusController` calls `stop()` on finish / discard in focus mode. A session can also end
in other places: the classic workout view's finish / discard, the Train page, or a backup import
that replaces the data. In those cases the native notification keeps showing the old workout.
Native drops a session after 12 h without any start / update / press, but that is only a
safety net.

**Status.** Done: the classic view's finish / discard (commit 2356d34, `WorkoutPage.tsx`), a
backup import and delete-all (`DataSection.tsx`). Still open: the app-start check (FOCUS request
2 to the INTEGRATOR has the code). Native now drops an untouched session after 3 h (was 12 h).

**Request.** Call `void getWorkoutSession().stop().catch(() => {})` in those places. Or, once at
app start, call it when there is no active session. It is cheap and does nothing when nothing
is running.

## 3. FOCUS (Settings, v2 toggles): wire the bridge's status calls (should do)

The bridge has these calls, but no screen uses them yet:
- `getGarminStatus()` returns `unavailable` / `disabled` / `searching` / `app-missing {device}` /
  `connected {device}`. Use it for a status line under the Garmin toggle.
- `openGarminApp()` opens the watch app's Connect IQ store page in Garmin Connect. If that
  fails, it opens Garmin Connect or its store listing. Use it for the `app-missing` case.
- `requestPermissions()` returns `{ notifications, promoted }`. On Android 13+ the ongoing
  notification needs POST_NOTIFICATIONS. The rest timer's prompt already asks for the same
  permission, so this only matters when someone uses focus mode before any rest timer.
- `setGarminEnabled(on)` / `setMediaControl(on)` apply at once. Without them, the change
  waits for the next `start()` (the plan carries both flags).

## 4. INTEGRATOR: run the JUnit tests in CI (should do)

`android/app/src/test/java/app/forma/training/` has 51 JUnit 4 tests: the native reducer
mirror, the watch protocol, the progress segments, and the Hebrew bidi helper. CI only runs
`assembleDebug`.

**Request.** In `.github/workflows/forma-android.yml`, add before "Build debug APK":

```yaml
      - name: Native unit tests
        working-directory: workout-app/android
        run: ./gradlew --no-daemon testDebugUnitTest
```

They run on the JVM. `WorkoutBidiTest` loads `WorkoutNotifications` (Android types on the
classpath), but it only calls string code, so the android.jar stubs are fine.

## 5. FOCUS / INTEGRATOR: keep the session in sync outside focus mode (should do)

**Why.** The native session is started, updated and drained only while `FocusPage` is mounted.
The classic `/workout` view and focus mode edit the same workout, and the user can leave focus
mode with the workout still open (the full log, the Train page, any tab). Then the ongoing
notification and the watch keep showing the last focus state, and its buttons act on that.

**What native does now (fix round 2).** A rest set in the classic view (log a set, `+15`,
pause) that the session does not claim within 1.5 s suspends the session
(`WorkoutSession.yieldToRestTimer`, `docs/NATIVE-V2.md` §4). Its notification, alarm, service
and music buttons go away, the watch shows idle, and its presses are ignored. The rest timer's
countdown and "rest over" are then the one ongoing notification and the one alert. The next
`start()` (every focus mount) or `update()` resumes the session. So the two-notification case
and the replay of stale presses are covered natively.

**Still open (only JS can see it):** a change in the classic view that sets no rest (editing a
set, logging one with auto-rest off, reordering) leaves the session's last focus state on the
notification and the watch, and presses on it wait in the queue until focus mode opens again,
where the reducer replays them against the reconciled workout. Native cannot detect these
edits.

**Request.** Either of:
- (preferred) FOCUS request 1's headless `<FocusNativeSync />` in `AppShell`, mounted while a
  workout is open and the route is not `#/focus*`. To cover this it should also drain
  (`drainEvents()` on mount, on `'event'` and on resume → `{ type: 'NATIVE', commands }` →
  perform the effects, incl. `startRest` / `stopRest` on the rest timer → `update`), not only
  push snapshots. Then the notification, the watch and the classic view stay one workout.
- (minimum) when `FocusPage` unmounts with the workout still open, call
  `void getWorkoutSession().stop().catch(() => {})`, and let the next focus mount `start()` it
  again (it already does). The notification then disappears outside focus mode, and the classic
  view's rests use the rest timer's countdown as in v1.

## 6. FOCUS: a `'commands'` event during a drain is dropped (should do)

**Where.** `src/features/focus/useFocusController.ts`, `drain()` (~line 528).

**Why.** `drain()` returns at once while `draining.current` is true. An `'event'` (a
notification or watch press) that arrives while a drain is in flight is therefore not applied
until the next unrelated event or resume. Native keeps it queued, so nothing is lost, but the
screen lags behind the press.

**Proposal.**

```ts
const draining = useRef(false)
const drainAgain = useRef(false)
const drain = useCallback(async () => {
  if (!bridge.available || !stateRef.current) return
  if (draining.current) {
    drainAgain.current = true
    return
  }
  draining.current = true
  try {
    do {
      drainAgain.current = false
      const commands = await bridge.drainEvents()
      if (commands.length) run({ type: 'NATIVE', commands, at: Date.now() })
    } while (drainAgain.current)
  } catch {
    /* nothing queued */
  } finally {
    draining.current = false
  }
}, [bridge, run])
```

## 7. FOCUS (Settings): `openGarminApp()` now opens Garmin Connect (nice to have)

**Why.** The watch app is sideloaded, not on the Connect IQ Store. `ConnectIQ.openStore()`
reports success as soon as Garmin Connect opens, even on an empty store page, so the old
fallback never ran. `openGarminApp()` now opens Garmin Connect itself (else its Play listing).
The store page comes back once the app is published (`GarminLink.STORE_LISTED`).

**Where.** `src/features/settings/watchStrings.ts` (`openWatchApp`, `openWatchAppHelp`).

**Proposal.** Match the label to what opens, and point `app-missing` to the sideload guide:
- en: `openWatchApp: 'Open Garmin Connect'`, `openWatchAppHelp: 'Install Forma on the watch over USB (see the watch app guide)'`
- he: `openWatchApp: 'פתיחת Garmin Connect'`, `openWatchAppHelp: 'התקנת Forma בשעון דרך USB (לפי המדריך לאפליקציית השעון)'`

## 8. INTEGRATOR: an emulator screenshot of the notification in CI (nice to have)

**Why.** There is no Android SDK or system image in the build environment
(dl.google.com is blocked), so the notification's look was checked on an HTML mock only
(`docs/NATIVE-V2.md` §10 item 6). OEM skins aside, a stock emulator would show the real
RemoteViews (Android 14) and the ProgressStyle template (Android 16).

**Proposal.** An optional, manually dispatched job in `.github/workflows/forma-android.yml`
(or a new workflow) using `reactivecircus/android-emulator-runner@v2` with `api-level: 34`
and `36`, `target: google_apis`, that installs the debug APK, opens it in Hebrew with the
system dark theme, starts focus mode, logs one set, opens the shade
(`adb shell cmd statusbar expand-notifications`) and uploads
`adb exec-out screencap -p` as an artifact. It needs no secrets; it is slow (about 10 min), so
`workflow_dispatch` only.
