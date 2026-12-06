# Forma v2 — Android live-workout session (NATIVE)

How the native side of focus mode works: one ongoing workout notification, the rest-end alert,
optional music-button control, and the Garmin Connect IQ watch link. Contract:
`docs/V2-CONTRACTS.md` §6 (bridge) and §7 (watch protocol). Requests to other roles:
`docs/v2-requests/native.md`.

## 1. Files

| File (`android/app/src/main/java/app/forma/training/`) | Role |
| --- | --- |
| `WorkoutSessionPlugin.java` | Capacitor plugin `WorkoutSession` (registered in `MainActivity`). Parses calls, tracks visibility (`handleOnResume` / `handleOnStop`), sends `'event'`, opens `#/focus` on a notification tap. |
| `WorkoutSession.java` | Session controller: persistence (SharedPreferences `forma_workout_session`), lock, rendering pipeline, end-of-rest alarm, stale-session guard. |
| `WorkoutMirror.java` | Plain-Java mirror of `machine.ts` (no Android types; JUnit-tested). |
| `WorkoutSessionJson.java` | JSON ⇄ model, defensive (numbers as Integer / Long / Double, `JSONObject.NULL`). |
| `WorkoutNotifications.java` | Builds the ongoing notification and the alert (resources in the plan's language, bidi). |
| `WorkoutProgress.java` | Progress segments / points (plain Java, JUnit-tested). |
| `WorkoutSessionService.java` | `specialUse` foreground service that keeps the process alive. |
| `WorkoutSessionReceiver.java` | Notification buttons, swipe-away, end-of-rest alarm (not exported). |
| `WorkoutMedia.java` | Opt-in platform `MediaSession` (music buttons). |
| `WorkoutWatch.java` | Watch protocol v1 (`toWatchState` in Java, command parser; JUnit-tested). |
| `GarminLink.java` | Connect IQ Mobile SDK 2.4.0 (WIRELESS through Garmin Connect). |

Resources: `res/layout/notif_workout_{collapsed,expanded}.xml`, `res/drawable/ws_chip_bg{,_ink}.xml`,
`res/values{,-iw}/workout_session.xml` (English / Hebrew strings),
`res/values{,-night}/workout_session_colors.xml`.
JS: `src/native/workoutSession.android.ts`. `getWorkoutSession()` installs it on first use when
`Capacitor.getPlatform() === 'android'` and the plugin is registered.

## 2. Data flow

- **JS is the source of truth.** The focus controller calls `start(plan, snapshot)` when the plan
  changes (after every set) and `update(snapshot)` for everything else.
- **Native state is derived.** It is the last JS snapshot plus every queued command JS has not
  acknowledged yet, replayed in `seq` order (`WorkoutMirror.rebuild`). So a JS snapshot that
  arrives before JS has drained the queue does not undo presses on screen.
- **Presses.** Notification buttons, MediaSession and the watch all go through
  `WorkoutSession.press`. The command gets `seq = max(lastSeq, snapshot.nativeSeq) + 1` and is
  appended to the persisted queue. It is applied to the derived state (the notification updates
  at once) and sent as `'event'` `{commands:[cmd]}` when the bridge is alive. Every press is
  queued, even one that changes nothing natively: the real reducer decides.
- **`drainEvents()`** returns the commands this JS context has not been given yet. They stay
  queued until a snapshot's `nativeSeq` covers them (that is the acknowledgement). Delivery
  resets whenever a new JS context begins: when the plugin loads (app start) and on every page
  start in the same bridge (`WebViewListener.onPageStarted`: `location.reload()` in the app, a
  renderer restart). So commands an old page drained but never acknowledged come again. The
  reducer skips `seq ≤ nativeSeq`, so a double delivery is harmless. Contract
  deviation: "clears" means "never returned twice to the same JS context". The entries stay on
  disk until acknowledged, so a crash between drain and apply loses nothing.
- **Old snapshots.** A snapshot with a lower `rev` that is also not newer in time (`updatedAt`)
  is ignored. A JS-side reset (rev back to 0 with a newer `updatedAt`) is accepted. A new
  `sessionId` always starts over.
- **Native undo** covers the presses since the last JS snapshot (JS keeps its own history).
- **Watch `rv`** is a persisted counter: `max(previous + 1, derived rev)` on every render. It
  never goes back, even when a JS snapshot carries a lower rev than the native derived state.
- **Process death.** Plan, last snapshot, queue, seq, rv, flags, alert / dismissal markers and
  the last-touch time are all in SharedPreferences. Receivers, the alarm and a reboot
  (`RestTimerReceiver` `BOOT_COMPLETED` → `WorkoutSession.onBoot`) restore from them.
- **Stale guard.** With no start / update / press for 3 h (phone clock), the session is
  dropped. Focus mode touches it on every set and rest, so this only ends a workout that ended
  where JS sent no `stop()` (request 2) or was left open outside focus mode.

## 3. The ongoing notification (id 7401)

- Channel `forma_workout_session`: LOW importance, silent, no badge, public on the lock screen.
  Name and description are in the app language.
- `setColor(accent)` uses the rest timer's accent (`#F6D236`).
- **Colourised on Android 8-15** while it is the foreground service's notification (the
  platform colours no other one): `setColorized(true)`, so the whole notification is the brand
  yellow. The system draws its header and buttons in contrast colours; the custom views get ink
  from `workout_session_colors.xml` (`ws_ink` 12.0:1 and `ws_ink_secondary` 7.3:1 on
  `#F6D236`, checked again at runtime by `WorkoutNotifications.Ink`, which skips colourising
  below 4.5:1), an ink chip with yellow letters (`ws_chip_bg_ink`) and an ink progress bar
  (`ws_progress_ink`: a ProgressBar tint cannot be set remotely before Android 12, so the layout
  has both bars). A plain (non-service) post is never colourised, so its theme text colours stay
  right. **Android 16 is not colourised**: a promoted Live Update must not be.
- Tapping it opens `MainActivity` with extra `ROUTE=/focus` (singleTask). A running app gets
  `handleOnNewIntent`. On a cold start it is applied in `onPageLoaded`. Either way JS sets
  `location.hash = '/focus'` unless already on `#/focus…`.

| Phase | Title | Text | Progress text | Timer | Buttons |
| --- | --- | --- | --- | --- | --- |
| working | exercise | `סט 2/4 · 80 ק״ג × 8` (warm-up: `חימום 1/2 …`) | `תרגיל 3/8 · 11/32` | counts up from `phaseStartedAt` | [סיום סט] |
| rest | `מנוחה · {next exercise}` | `הבא: סט 3/4 · 80 ק״ג × 8` | progress | counts down to `restEndsAt` (system chronometer, shows overtime as −0:12) | [התחלת סט] [+30] [דילוג]; in overtime without [דילוג] |
| ready | exercise | set line | progress | workout time since `startedAt` | [התחלת סט] |
| done (chip `הושלם`) | `כל הסטים נרשמו` / `האימון הסתיים` (after `end`) | `הקשה לפתיחה וסיום האימון` / `…ושמירת האימון` | `סטים 11/32` | — | [ביטול] (undo) while native undo exists |

- **Android 16+ (API 36):** `Notification.ProgressStyle`. Segments are exercises sized by set
  counts (`WorkoutProgress`, merged to ≤ 10 because the platform collapses more into one bar),
  points are set boundaries of the current exercise (≤ 4 nearest the progress), progress is
  sets done. Plus the extra `android.requestPromotedOngoing = true`. That is the documented
  Live Update request (`Notification.EXTRA_REQUEST_PROMOTED_ONGOING`, API 36.1). It is set as
  a raw extra because the platform setter is not in the API 36 SDK. It is a standard template,
  ongoing, has a title, and is not colorized, which matches the promotion rules. The progress
  text is the sub text and the timer is the header's system chronometer.
- **Below 36:** `DecoratedCustomViewStyle` with a collapsed view (exercise + timer, set line) and
  an expanded view (phase chip, exercise + timer, set line, next up, progress text + bar). The
  custom views carry the timer and the progress text, so the decorated header has no sub text,
  no `when` and no chronometer (otherwise Android 7-11, and the expanded view on 12-15, showed a
  second timer and a second "11/32"). Uncolourised text uses the platform notification text
  appearances, so it follows the shade's light / dark theme; accent colours have `values-night`
  variants.
- **Language and direction.** Strings come from `createConfigurationContext` with the plan's
  locale (`iw-IL` / English), not the system language. The custom views get
  `setLayoutDirection` from that locale. Hebrew text needs only one bidi fix:
  `isolateSigned()` wraps signed numbers (`+30`, `+5 ק״ג`, `−10 ק״ג`) in LRI…PDI so the sign
  stays on the left. Plain numbers and fractions (`2/4`, `11/32`) already render correctly.
  Wrapping each number separately would turn `2/4` into `4/2`. Keeping control characters to a
  minimum also helps watches that mirror notification text.
- **Swipe-away** (possible from Android 14): the `deleteIntent` records the phase key. The
  notification stays away until the phase or cursor set changes. The foreground service keeps
  running.
- **Deviation from the spec wording:** the skip button says `דילוג` (verbal noun, gender-neutral
  rule D14) instead of `דלג` (imperative).

## 4. Rest-end alert and no duplicates

Focus mode runs the rest timer too (`startRest` effect → features/timer, aligned to `restEndsAt`
within 50 ms). The session takes over only the rests it actually shows:

- `WorkoutSession.coversRest(ctx, timerEndsAt)` (lock-free prefs read; decision in the pure,
  JUnit-tested `covers`): a session is open, touched in the last 3 h, and the rest timer's
  running rest ends within 2 s of either the rest the notification shows (derived state,
  persisted as `restEndsAt` on every render) or the rest of the last accepted JS snapshot
  (`jsRestEndsAt`). The second one keeps the rest covered after a press JS has not applied yet
  ([+30] or [התחלת סט] in the notification while the timer still runs to the old end).
- For a covered rest: `RestTimerNotifications.render()` cancels its countdown (7301) and
  `finishLocked()` posts no "rest over". The session's render also cancels 7301 once its
  snapshot claims the rest. The timer's state and end alarm keep running, so JS still gets
  `finished`. Result: exactly one ongoing notification, plus one alert.
- A rest the session does not show (started or changed in the classic `/workout` view, or after
  leaving focus mode, where nothing keeps the session in sync) keeps the rest timer's own
  countdown and alert, as in v1. The session's alarm then posts nothing
  (`timerOwnsCue`: a rest timer rest is running or paused that the session does not cover), so
  there is still one alert, at the real end. Until JS syncs the session again its notification
  shows its last state (request 5 asks focus to keep it in sync outside focus mode).
- JS sends the timer and the session calls in either order. While a session is open, a countdown
  that a JS `start` / `update` would post waits 1.5 s (`SESSION_CLAIM_MS`) and is posted only if
  the session has not claimed the rest by then, so no second notification flashes up. Native
  paths (its own buttons, boot, the permission grant) post at once.
- `WorkoutSession` arms its own exact alarm at `restEndsAt` (`setExactAndAllowWhileIdle` when
  "Alarms & reminders" allows; same permission story as the rest timer: `USE_EXACT_ALARM` on
  13+, `SCHEDULE_EXACT_ALARM` ≤ 32; else inexact). It is re-armed whenever the rest changes,
  including from the notification or the watch (+30, skip), and cancelled when the rest ends
  or the phase changes. An alarm that fires early because the rest was extended re-arms itself.
- When the alarm fires, one alert per rest end (persisted `alertedEndsAt`, no alert more than
  2 min late):
  - id 7302, the same id as the rest timer's "rest over". So the timer's next start and JS's
    `dismissFinished` also clear it, and the two can never both show.
  - Title `המנוחה נגמרה · סט 3/4`, text `לחיצת חזה · 80 ק״ג × 8`, buttons [התחלת סט] [+30].
  - Auto-cancel, 5 min timeout, CATEGORY_ALARM.
  - **Forma not visible:** loud, on the rest timer's channel for the user's alert mode
    (`RestTimerNotifications.alertChannel`: standard / sound / alarm stream / vibrate /
    silent), with the same direct alarm-usage vibration for the opt-in modes and the same
    API 24-25 sound / vibration. So the in-app "rest alert" setting applies unchanged.
  - **Forma visible:** quiet channel `forma_workout_rest_quiet` (DEFAULT importance, no sound,
    no vibration). The in-app cue plays, and a watch that mirrors phone notifications still
    gets a notice.
  - The alert is cancelled when the next set starts or the rest is extended into the future.

## 5. Foreground service

- `WorkoutSessionService`, `foregroundServiceType="specialUse"`, with the
  `PROPERTY_SPECIAL_USE_FGS_SUBTYPE` explanation in the manifest. Permissions:
  `FOREGROUND_SERVICE`, `FOREGROUND_SERVICE_SPECIAL_USE`.
- Started only while Forma is visible (`handleOnResume` → `onAppVisible`), because Android 12+
  forbids starting one from the background. Otherwise the same notification is posted as a
  plain one, and the service starts on the next resume. When `startForeground` throws (a sticky
  restart after process death while Forma is in the background), the service stops and
  `WorkoutSession.onServiceStartFailed` posts the notification again as a plain one, re-arms
  the alarm and reconnects the watch, without trying the service again. `startForeground(id, n, SPECIAL_USE)`
  on 34+, the two-argument form below. `FOREGROUND_SERVICE_IMMEDIATE` on 31+.
- Stopping before `startForeground` crashes the app (Android 9+). So `stop()` leaves a
  not-yet-started service alone: `onStartCommand` finds no session, briefly shows a
  placeholder, then stops itself. `START_STICKY`. A sticky restart from the background that
  may not go foreground stops quietly.
- **Play Store note:** `specialUse` needs a justification in Play Console. For the sideloaded
  APK nothing more is needed. Alternative types were considered: `health` needs body sensors
  or activity recognition, and `mediaPlayback` would be dishonest.

## 6. Music buttons (MediaSession, opt-in) and Garmin music controls: limits

- **What it does.** With `Settings.watchMediaControl` on, a platform `MediaSession`
  ("FormaWorkout") is active:
  - Metadata: title = exercise, artist = `סט 2/4`, album = workout name (watch language, no
    bidi controls).
  - State: working = PLAYING (position = set time), ready / rest = PAUSED (rest: duration =
    planned rest, position = time resting), done = STOPPED.
  - Buttons: play / pause / play-pause = start the set (ready, rest) or finish it (working).
    Next = end the rest. Each press is queued with source `'media'`.
- **Not verified on the owner's phone and watch.** Limits from how Android routes media
  controls:
  1. **Which session gets the buttons.** Media-key events (headset, car, a watch that sends
     key events) go to the session that most recently *played audio* (Android 8+). Forma plays
     no audio, so with Spotify or YouTube Music used recently, the keys go to the music app.
  2. **Which session a controller app shows.** Garmin Connect (with notification access)
     controls the *active session it picks*, normally the top of
     `MediaSessionManager.getActiveSessions()`. That list is ordered by recent playback
     activity. In rest Forma is PAUSED, so a playing music app wins: the watch's music
     controls show and control the music, not the workout. In a set Forma is PLAYING and may
     take the controls from the music app.
  3. **So it fights with real music.** That is why it is off by default and labelled as an
     opt-in. It is most useful without music, or with music from a source with no session.
  4. Garmin's music controls offer play / pause, next / previous and volume. Previous is
     unused. Volume changes the phone volume (Forma does not handle it).
  5. The Epix Pro (Gen 2) can also put music controls on a hot key / in the controls menu.
     What it shows (title / artist) depends on Garmin Connect's reading of the metadata.
- **Recommended route for the watch:** the Connect IQ app (§7). It talks to Forma directly and
  does not compete with music.

## 7. Garmin Connect IQ companion

- **Dependency:** `com.garmin.connectiq:ciq-companion-app-sdk:2.4.0@aar` (Maven Central,
  `garminCiqVersion` in `variables.gradle`). Facts below come from the AAR itself (decompiled
  with `javap`); developer.garmin.com was not reachable from the build environment.
  - The POM has no dependencies. Two SDK classes use the Kotlin stdlib, which is already on the
    runtime classpath (androidx.core / androidx.annotation are Kotlin; the
    local-notifications plugin applies Kotlin too).
  - Java 17 bytecode (D8 handles it).
  - The AAR manifest brings `<queries>` for Garmin Connect and an exported
    `IQGarminBindingService`. The app manifest declares the `<queries>` again explicitly.
  - Its receiver is registered `RECEIVER_EXPORTED` on 33+, so there is no Android 14 issue.
  - `minifyEnabled` is false. ProGuard keep rules for `com.garmin.**` are in place for when
    it is turned on.
- **Lifecycle** (`GarminLink`, main thread only, process singleton):
  - Started when the plugin loads (app start) if the toggle is on, so a watch app opened with no
    workout open gets `{ph:'idle'}` in reply to `hello`. Also on every session change, toggle-on
    and status call.
  - Garmin Connect must be installed: checked with `getPackageInfo` *before* `initialize`.
    Without it the SDK would report an error after registering its receiver, and with autoUI
    it would show a dialog. Then `initialize(app, autoUI=false, listener)` in WIRELESS mode.
  - `onSdkReady`: for each known device, `registerForDeviceEvents`, `registerForAppEvents`
    (device, app `d486cfd7-…`) and `getApplicationInfo`.
  - Any exception, `LinkageError`, `onInitializeError` or a start that does not reach
    `onSdkReady` in 60 s → status `unavailable`, retried with exponential backoff (30 s, 60 s, …
    5 min) from the 30 s heartbeat, every session change and the Settings status poll. If
    Garmin Connect was missing, it is retried as soon as it is installed.
  - Every retry first tears the old attempt down (`ConnectIQ.shutdown`: its receiver and
    binding; `initialize` registers a new receiver each time, so a bare re-initialize would
    double message delivery). A generation counter drops callbacks of an older attempt.
  - Garmin Connect's service going away (`onSdkShutDown` from the SDK's
    `onServiceDisconnected`, e.g. an update) → `searching`. The SDK keeps its auto-create
    binding, which normally reconnects (`onSdkReady` again); the 60 s start timeout covers the
    rest.
  - Turning the toggle off → `shutdown` (which also unregisters all events).
- **Messages:** classic broadcast delivery (per-device `registerForAppEvents`).
  - `registerAppToUseBinderService` exists in 2.4.0 but is **not** used. It unregisters the
    broadcast receiver. With a Garmin Connect build that does not know the binder call, the
    call can silently succeed (AIDL ignores unknown transactions), and then no message would
    arrive. If a future Garmin Connect stops broadcasting, that is the switch to try.
  - Messages arrive only while Forma's process is alive and the SDK is initialized. The
    foreground service covers the workout. The SDK's binding service also only dispatches to
    an initialized instance.
- **Protocol v1** (`WorkoutWatch`):
  - Phone → watch: `{t:'state'}` (same fields and formulas as `toWatchState`, numbers as
    Integer). Sent on every session change, on the watch's `hello`, and every 30 s while
    active (fresh `ts` / `el` / `rl` / `wt`). `{ph:'idle'}` is sent when the workout ends.
  - At most one message in flight per device; the newest state is sent next, with a 10 s
    timeout.
  - Watch → phone: `{t:'cmd'}` is mapped by `watchCommandToNative` (`skip` → `endRest`,
    `reps` needs `v`). Unknown `p` is ignored. An identical `(c, v, rv)` within 1.5 s counts as
    a duplicate delivery. Commands are queued with source `'watch'`.
- **Status** (`getGarminStatus`): `disabled` (toggle off) → `unavailable` (no or too old Garmin
  Connect, SDK error) → `searching` (starting, no connected watch, app info pending) →
  `app-missing {device}` → `connected {device}`. `openGarminApp()` opens Garmin Connect (where
  the watch's Connect IQ apps are managed), else its Play listing. `ConnectIQ.openStore(appId)`
  is used only once the watch app has a store listing (`GarminLink.STORE_LISTED`, false while
  it is sideloaded): the SDK reports success as soon as Garmin Connect opens, even on an empty
  store page, so the fallback would never run.
- **Limits:**
  - Connect IQ messaging needs the Forma watch app *running* on the watch. Background delivery
    to a CIQ app is limited, so the watch app should send `hello` on start.
  - BLE through Garmin Connect is slow (hundreds of ms per message) and can drop while the
    phone is in deep sleep. The 30 s heartbeat resynchronises.
  - The status cannot tell "watch app not installed" from "Garmin Connect has not answered
    yet" until `getApplicationInfo` replies; until then it reads `searching`.

## 8. Permissions

The plugin's `requestPermissions()` / `checkPermissions()` resolve
`{ notifications, promoted, exactAlarm }`. The JS bridge returns `{ notifications, promoted }`
(the contract type):
- `notifications`: POST_NOTIFICATIONS on 13+ (`prompt-with-rationale` reads as `prompt`;
  granted but turned off in Settings reads as `denied`).
- `promoted`: Android 16+ `NotificationManagerCompat.canPostPromotedNotifications()`, else
  `unsupported`. On 36.0 without the API this is caught and also reads as `unsupported`.
- `exactAlarm`: information only. The rest timer's settings flow grants it.

After a grant the session notification is posted at once. `POST_PROMOTED_NOTIFICATIONS` was
already declared.

## 9. Verification (no Android SDK in the build environment)

- **JUnit (JVM):** 46 tests in `android/app/src/test/java/app/forma/training/`:
  - `WorkoutMirrorTest`: the `machine.test.ts` scenarios plus queue, ack, replay, restore.
  - `WorkoutWatchTest`: the `toWatchState` / `watchCommandToNative` expectations.
  - `WorkoutSessionRulesTest`: which rest timer rests the session covers (focus mode, presses
    JS has not applied, classic-view rests, stale session), who gives the rest-over cue, and the
    ink / accent contrast.
  - `WorkoutProgressTest`, `WorkoutBidiTest`.

  Run locally with:
  ```sh
  javac -d out -cp junit-4.13.2.jar:android-all-36.jar app/src/main/java/app/forma/training/*.java app/src/test/java/app/forma/training/*.java   # plus stubs for Capacitor / androidx
  java -cp out:junit-4.13.2.jar:hamcrest-core-1.3.jar:android-all-36.jar org.junit.runner.JUnitCore app.forma.training.WorkoutMirrorTest app.forma.training.WorkoutWatchTest app.forma.training.WorkoutSessionRulesTest app.forma.training.WorkoutProgressTest app.forma.training.WorkoutBidiTest
  ```
  In Gradle: `./gradlew testDebugUnitTest` (request 4 adds it to CI).
- **Compile check:** every app Java file was compiled with `javac --release 21` against:
  - Robolectric's `android-all` 36 (the real framework classes);
  - the Connect IQ AAR's `classes.jar`;
  - Capacitor stubs with the real signatures (copied from `node_modules/@capacitor/android`);
  - androidx stubs generated from the androidx.core API file;
  - a throwaway `R.java` generated from `res/`.

  `android-all` also contains hidden and later-flagged APIs, so every platform call was also
  checked by hand against its public API level and guarded:
  - `ProgressStyle` 36, `CATEGORY_WORKOUT` 30, `setForegroundServiceBehavior` 31,
    `startForeground(…, type)` 34, `canScheduleExactAlarms` 31, channels 26,
    `setChronometerCountDown` 24.
  - The 36.1-only setters (`setRequestPromotedOngoing`, `setShortCriticalText`,
    `NotificationManager.canPostPromotedNotifications`) are not called directly.
- **Resources:** a script checked that every `@string` / `@color` / `@drawable` / `@id` and every
  `R.*` reference resolves, that the Java only touches ids that exist in the layout it inflates,
  that the platform styles / attributes used are public (`android.R`), and that the English and
  Hebrew strings have the same names and format arguments.
- **JSON:** `WorkoutSessionJson` was run against Android's real `org.json` (from `android-all`)
  with a plan / snapshot in the exact `toSessionPlan` shape. Checks: integer vs fractional
  numbers, JSON nulls, queue round trip, junk entries.
- **JS:** `src/native/workoutSession.android.test.ts`. It tests the mocked plugin: parsing,
  failures, listeners, install on web. It also runs source checks of the Java contract: plugin
  name and methods, command names, app id, manifest entries, string parity, no second-person
  Hebrew.

## 10. Residual risks (only a device or CI build can settle these)

1. The first real Gradle build with the Connect IQ AAR: dependency resolution (`@aar`), the
   merged manifest, and that the Kotlin stdlib really is on the runtime classpath.
2. RemoteViews on OEM skins (One UI, MIUI): custom-view height on Android 12+ (the decorated
   area is about 48 dp collapsed); Chronometer `fontFeatureSettings`; how a skin draws a
   colourised decorated custom view (the ink text assumes the background really is the accent).
3. Android 16 promotion: whether the system promotes the notification (it needs the user's
   Live Updates permission) and how ProgressStyle points look with the accent colour.
4. Garmin: message delivery with the owner's Garmin Connect version (broadcast vs binder), and
   what Garmin Connect shows for the MediaSession.
5. The FGS start / stop race handling (Android 9+ rule), tested only by reading AOSP behaviour.
