# NATIVE → requests to other roles

From the Android live-workout session work (`docs/NATIVE-V2.md`). Nothing here blocks the
build: the native side works without each item and says what falls back.

## 1. FOCUS: optional `SessionPlan.exerciseSets` for exact progress segments (nice to have)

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

**Status.** The classic view's finish / discard is done (commit 2356d34, `WorkoutPage.tsx`).
Still open: the Train page, a backup import, and the app-start check.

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

`android/app/src/test/java/app/forma/training/` has 40 JUnit 4 tests: the native reducer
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
