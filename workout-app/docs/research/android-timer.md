# Android rest timer: research and reference implementation

**Status:** research done; code below compiles; not yet run on a device · **Date:** 2026-12-02
**Scope:** Forma on Capacitor 8.3.7 (Android: compileSdk/targetSdk 36, minSdk 24, androidx.core 1.17.0, AGP 8.13.0, Gradle 8.14.3, Java 21).
**Goal:** keep the rest timer running and visible with a live countdown in the notification shade and lock screen while the app is in the background or killed. Ring and vibrate when rest ends. Add −15s / +15s / Skip buttons. Tapping opens the app. JS keeps an absolute `endsAt` (epoch ms), and the native side never needs per-second updates.

> **How this was verified.** The Java files below were compiled with `javac --release 21` against two things. The first is the Android 16 (API 36) framework jar (`org.robolectric:android-all:16-robolectric-13921718`). The second is a set of stubs generated mechanically from the **androidx.core 1.17.0 API signature file** (`core/core/api/1.17.0-beta01.txt`; the API is frozen at beta) plus the real Capacitor 8.3.7 annotation, `JSObject` and `PermissionState` sources from `node_modules`. The compile reported 0 errors and 0 warnings in Forma sources. `src/native/restTimer.ts` passed `tsc` with the project's strict settings against the real `timerStore.ts` and node_modules. The manifest and vector XML pass `xmllint`, and the workflow YAML parses. **Not done:** a Gradle/AGP build with the real AARs (Google Maven is blocked from this sandbox) and any run on a device. §6 has the device test plan.

---

## 0. Decisions (TL;DR)

| # | Topic | Decision | Why (short) |
|---|---|---|---|
| 1 | Plugin form | **Local plugin in the app module** (`RestTimerPlugin`, `@CapacitorPlugin(name="RestTimer")`), registered with `registerPlugin()` in `MainActivity` **before** `super.onCreate()`. JS uses `registerPlugin<RestTimerPlugin>('RestTimer')`. | `BridgeActivity.onCreate()` builds the bridge from `bridgeBuilder` + `initialPlugins`, so anything registered later is ignored (verified in `BridgeActivity.java` 8.3.7). No npm package is needed. |
| 2 | Live countdown | **One ongoing notification** on a `IMPORTANCE_LOW` channel with `setUsesChronometer(true)` + `setChronometerCountDown(true)` + `setWhen(endsAt)` + `setShowWhen(true)` + `setOnlyAlertOnce(true)` + `setTimeoutAfter(remaining+10 min)`. | SystemUI's `Chronometer` ticks it, so there are **zero app updates per second**. Repost only when the user changes something (±15s, pause, title). |
| 3 | End of rest | **A separate "Rest over" notification** (id 7302) on an `IMPORTANCE_HIGH` channel, `CATEGORY_ALARM`, auto-cancel, `setTimeoutAfter(5 min)`. The countdown (id 7301) is cancelled at the same moment. | After zero the chronometer just counts negative ("−0:05"). A fresh notification on a high channel guarantees heads-up + sound + vibration, which updating the silent one would not. |
| 4 | Precise end in background | **AlarmManager, no foreground service.** `setExactAndAllowWhileIdle(RTC_WAKEUP, endsAt)` when `canScheduleExactAlarms()`, else `setAndAllowWhileIdle` (never early, may be late). The `PendingIntent` targets a non-exported `BroadcastReceiver`. | The alarm and the notification are system-owned and survive process death. An FGS adds a Play declaration, type restrictions (`shortService` ≈ 3 min < 5-min rests) and no extra precision. |
| 5 | Exact-alarm permission | **Sideloaded APK (now):** `USE_EXACT_ALARM` + `SCHEDULE_EXACT_ALARM maxSdkVersion=32` (`tools:node="replace"`), so the user never sees a prompt. **Play listing (later):** drop `USE_EXACT_ALARM`; `SCHEDULE_EXACT_ALARM` + an in-context "Alarms & reminders" deep link + inexact fallback. Never `setAlarmClock`. | `USE_EXACT_ALARM` is meant for apps whose *core* function is alarms/calendar and is Play-policy-gated. A workout logger is a weak fit. `SCHEDULE_EXACT_ALARM` is denied by default for new installs on Android 14+. |
| 6 | Android 16 Live Updates | **Yes, guarded:** `NotificationCompat.Builder.setRequestPromotedOngoing(true)` (androidx.core **1.17.0 has it**) + manifest `POST_PROMOTED_NOTIFICATIONS`. No `setShortCriticalText` while running, so the status-bar chip shows the live chronometer. | It is harmless where unsupported (it is just an extra). The platform `Notification.Builder.setRequestPromotedOngoing()` is **36.1-only**, so it can't be called with compileSdk 36. |
| 7 | Notification permission | `@Permission(alias="notifications", strings=POST_NOTIFICATIONS)`; `checkPermissions/requestPermissions` overridden to also return `exactAlarm`, `promoted` and `batteryUnrestricted`. Request **in context** (first rest), not at launch. | If denied, the timer still works in-app and the alarm still runs. Only the shade/lock-screen UI is missing, and JS is told (`notificationsEnabled:false`). |
| 8 | Sound / vibration / silent | Three user-selectable `alertMode`s, each with its own channel. **`standard` (default)** follows ringer mode. **`alarm`** uses the ALARM stream and rings on silent. **`vibrate`** vibrates even on silent, using a direct `USAGE_ALARM` vibration only when DND allows alarms and the channel isn't blocked. Sound is always played **by the system via the channel**, never by the app. **No full-screen intent.** | The platform rules are in §2.7. Android 17 silences app-played background audio without an FGS (all apps), but notification sounds are played by system_server. A full-screen intent is restricted to calling and alarm-clock apps on Android 14+. |
| 9 | State and sync | State lives in `SharedPreferences` (`active, endsAt, pausedLeftSec, totalSec, title, sessionId, version, lastAction/source…`). The receiver mutates it even when the app is dead. JS listens to the `action` event and calls `getState()` on startup and on every `resume`. | JS is the source of truth in the foreground and native is the source of truth in the background. `version`/`sessionId` stop echo loops and stale-session adoption. |
| 10 | iOS / PWA | iOS: schedule a local notification at `endsAt` with the existing `@capacitor/local-notifications` (`interruptionLevel:'timeSensitive'`). Live Activities come later (they need a Swift widget extension). PWA: best effort only (Wake Lock + in-page cue). There are no scheduled notifications on the web. | §2.9, §2.10 |

---

## 1. Architecture and ownership

```
 JS (WebView)                                   Native (app process — may be dead)          System
 ─────────────                                  ─────────────────────────────────           ──────
 useTimer (zustand, endsAt)  ──push──▶ RestTimer.start/update/stop ──▶ RestTimerNotifications
        ▲                                         │   (SharedPreferences: state)
        │                                         ├─▶ NotificationManager: #7301 countdown  ─▶ SystemUI chronometer
        │                                         │                          (+ Live Update chip on 16)
        │                                         └─▶ AlarmManager @ endsAt ───────────────┐
        │                                                                                  │
        │   'action' event (bridge alive)        RestTimerReceiver ◀── −15 / +15 / Skip ◀──┤ (notification buttons)
        └──────────── getState() on resume ◀──── (exported=false)   ◀── ALARM ◀────────────┘
                                                      │
                                                      └─▶ #7302 "Rest over" (HIGH channel: sound/vibration)
                                                          or, if the app is on screen, just the event → in-app cue
```

**Contract**

- **The app is open.** Every store change is pushed (`start` for a new rest, `update` for ±/pause/resume/title, `stop` for skip/finish). The in-app ticker may finish the rest first and call `stop({finished:true})`. If the native alarm fires while the activity is **visible** (resumed, until `onStop`, which is when Capacitor's `appStateChange` turns false), native does *not* post the system alert. It emits `finished` and the web UI plays its own cue (`store.finishedAt` changed and is less than ~3 s old).
- **The app is backgrounded or dead.** Only the notification buttons and the alarm change state. Each change bumps `version`, stamps `lastActionSource:'native'`, and is emitted if the bridge is alive. On every `resume` (and at startup) JS calls `getState()` and adopts native changes for the **same `sessionId`** only.
- **The rest is ended natively:** `finished` sets `finishedAt` (alert posted); `skip` or `minus` past zero ends it with no alert (this mirrors `timerStore.adjust`).
- **Edge cases:** after a reboot or force-stop the alarms and notifications are gone, but the native prefs still say the rest is active. Native re-arms a still-running rest itself: `onBoot()` after a reboot, `RestTimerPlugin.load()` once per process after a force-stop. On the next `getState()` an overdue rest is finalized as finished. `reconcile()` re-starts a store rest only when native does not know it.
- **Settings or language change mid-rest:** the bridge re-sends the running rest (`update`), so the end alert and the notification text follow at once.

---

## 2. Research notes (with sources)

### 2.1 Capacitor 8 local plugin (verified in `node_modules/@capacitor/android` 8.3.7)

- `@CapacitorPlugin(name, permissions = @Permission(strings, alias))`, `@PluginMethod`, `PluginCall`, `JSObject`, `notifyListeners(event, data[, retain])` and the `addListener/removeListener` plumbing all come from `com.getcapacitor.Plugin`.
- **Registration:** `BridgeActivity.onCreate()` calls `load()`, which builds the bridge from `bridgeBuilder.addPlugins(initialPlugins)`, and `registerPlugin(Class)` adds to `bridgeBuilder`. So `registerPlugin(RestTimerPlugin.class)` must run **before** `super.onCreate()` (Capacitor docs, `android/custom-code.md`). Overriding the `protected onCreate` as `public` is legal and is what the docs show.
- **JS:** `registerPlugin<T>('RestTimer')` from `@capacitor/core`. The name must equal the annotation `name`. `Capacitor.isPluginAvailable('RestTimer')` guards web and iOS.
- **Overriding `checkPermissions`/`requestPermissions`:** `PluginHandle.indexMethods()` uses `getMethods()` + `getAnnotation(PluginMethod.class)`. Annotations are not inherited on overriding methods, so **the override must carry `@PluginMethod` itself**. `@PermissionCallback`/`@ActivityCallback` methods are found through `getDeclaredMethods()` across the class chain and invoked reflectively, so they may be `private`.
- **Pitfall:** `PluginCall.getLong()` returns non-null only if org.json parsed the value as `Long`. A fractional number (e.g. from `performance.now()` arithmetic) arrives as `Double` and is silently dropped. The plugin reads numbers as `Number`.
- **Threads:** plugin methods run on Capacitor's plugin thread (`Bridge.execute` → `taskHandler`), and receivers run on the main thread. All state mutations share one lock.
- **Notifying JS from a receiver:** a static `WeakReference<RestTimerPlugin>` is set in `load()` and cleared in `handleOnDestroy()`. If it is null (the process was started just for the receiver), nothing is sent and JS reconciles on resume. `retainUntilConsumed` is **false** so stale events don't replay later.

### 2.2 The countdown notification

- `NotificationCompat.Builder.setChronometerCountDown(boolean)` exists since core 1.2.0 and is `@RequiresApi(24)`, which equals minSdk 24, so no guard is needed. `setUsesChronometer(true)` shows `when` as a running chronometer; with count-down it shows the time **until** `when` (developer.android.com, `NotificationCompat.Builder`).
- **Past zero it counts negative.** AOSP `Chronometer.updateText()` computes `seconds = round((mBase − now − 499)/1000)` and, if negative, formats it with `R.string.negative_duration` ("−0:05"). That is why the end is handled by replacing the notification. When the alarm is inexact and late, the negative value honestly shows overtime until it fires.
- `setOnlyAlertOnce(true)` and a LOW channel (no sound, no peek, still a status-bar icon) mean reposting on ±15s is silent. **Not** `setSilent(true)`: in compat it puts the notification into a synthetic "silent" group with `GROUP_ALERT_SUMMARY`, which is unnecessary here.
- `IMPORTANCE_MIN` is avoided because it hides the status-bar icon and also disqualifies Live Updates.
- `setCategory(CATEGORY_ALARM)` is used because the platform doc for `CATEGORY_ALARM` reads **"alarm or timer"**. It ranks the timer near the top and lets it through DND when the user allows alarms (`ZenModeFiltering.isAlarm()` = category ALARM or usage ALARM).
- `VISIBILITY_PUBLIC` keeps the lock screen readable (nothing sensitive). `setTimeoutAfter(remaining + 10 min)` is a safety net that removes a zombie countdown if no alarm ever runs.
- **Android 14+:** `setOngoing` notifications can be swiped away on an unlocked device (the `Notification.Builder.setOngoing` doc names only calls, device management and media as exceptions). We set a `deleteIntent`, keep the alarm armed, and **don't re-post** that session's countdown. That matches the Live Update guidance "Don't repost Live Updates that the user dismissed".

### 2.3 Android 16 "Live Updates" (promoted ongoing, status-bar chip)

Requirements, from developer.android.com/develop/ui/views/notifications/live-update:
1. Standard style (or BigText/Call/Progress/Metric) and **no custom RemoteViews**.
2. Manifest `android.permission.POST_PROMOTED_NOTIFICATIONS`. It is non-runtime, "normal|appops", **added in platform 36.1**, and required *in addition to* POST_NOTIFICATIONS.
3. Request promotion with `EXTRA_REQUEST_PROMOTED_ONGOING` or `NotificationCompat.Builder#setRequestPromotedOngoing`.
4. It must be `ongoing`, have a `contentTitle`, not be a group summary, and not be `setColorized(true)` (`setColor` is fine).
5. The channel must not be `IMPORTANCE_MIN`.
6. The user can turn it off per app. Check with `NotificationManager.canPostPromotedNotifications()` (API 36) and deep-link with `Settings.ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS` (API 36; "a matching Activity may not exist").
7. OEMs may add criteria.

**Chip content precedence** (`setShortCriticalText` doc): shortCriticalText > MetricStyle metric > `when`. "If `setUsesChronometer` is true, the chip content will be a chronometer, if that is positive." So we **don't** set shortCriticalText while running, and the chip ticks. While paused we set it to the frozen `m:ss`.

**androidx.core versions** (release notes + 1.17.0 API file):
- **1.17.0 (2025-08-13)** added `NotificationCompat.ProgressStyle` and `Builder.setRequestPromotedOngoing()`. The 1.17.0 API surface also has `Builder.setShortCriticalText(String)`, `NotificationCompat.hasPromotableCharacteristics/isRequestPromotedOngoing/getShortCriticalText` and `NotificationManagerCompat.canPostPromotedNotifications()`. **1.17.0 is enough.**
- In compat, `setRequestPromotedOngoing` just puts the boolean extra `android.requestPromotedOngoing`, so it is safe on every API. `setShortCriticalText` is applied only on SDK ≥ 36. `canPostPromotedNotifications()` returns false below 36.
- The platform `Notification.Builder.setRequestPromotedOngoing()` and `EXTRA_REQUEST_PROMOTED_ONGOING` are **"added in version 36.1"**. The API-36 framework jar indeed has `setShortCriticalText` but not `setRequestPromotedOngoing`, so **use the compat method** with compileSdk 36.
- **Don't bump androidx.core to 1.18+** without moving compileSdk to 36.1: 1.18.0 (2026-03-11) changed its compileSdk from 36 to 36.1. The latest stable is 1.19.1.

### 2.4 Ending the rest precisely in the background

**AlarmManager options** (AlarmManager reference + "Schedule alarms" guide):

| API | Permission (target ≥31) | Doze | Verdict |
|---|---|---|---|
| `setExactAndAllowWhileIdle` | SCHEDULE_EXACT_ALARM or USE_EXACT_ALARM | fires in Doze (while-idle quota: "about every minute", "such as 15 minutes" in deep idle) | **primary** |
| `setAlarmClock` | same | always exact, exits idle | **rejected**: it shows an alarm icon and "next alarm" UI, is meant for alarm clocks, and has no permission advantage |
| `setAndAllowWhileIdle` | none | fires in Doze | **fallback**: "never goes off before the trigger time"; on 12+ "within one hour" (typically seconds to about a minute while the device is awake) |
| `setWindow` | none | – | rejected: windows < 10 min are typically clipped to 10 min on 12+ |
| `setExact(…, OnAlarmListener, …)` | not needed on 14+ | – | **rejected**: "Starting with Android 14 the system will explicitly drop any alarms set via this API when the calling app goes out of lifecycle". A backgrounded app soon becomes cached, so it is useless exactly when needed (same for the API-37 listener variant) |

One while-idle alarm per rest, set by a user who just tapped the phone, is well within the quota. Deep Doze needs the device to be stationary with the screen off for a long time.

**Permissions:**
- `SCHEDULE_EXACT_ALARM` (API 31) is "special app access", user/system-revocable, and **not pre-granted to fresh installs on Android 14+ for apps targeting 33+**. It is pre-granted on 12/13. Revoking it kills the app and deletes its exact alarms. Grant is announced by `ACTION_SCHEDULE_EXACT_ALARM_PERMISSION_STATE_CHANGED`, which is delivered to manifest receivers too; we re-arm on it. The deep link is `Settings.ACTION_REQUEST_SCHEDULE_EXACT_ALARM` with `package:` data.
- `USE_EXACT_ALARM` (API 33) is granted at install, cannot be revoked, and is "**only intended for use by apps that rely on exact alarms for their core functionality**… app stores may enforce policies". Android 14 docs: "Calendar and alarm clock apps should declare USE_EXACT_ALARM… Apps will not be able to publish a version of their app with this permission in the manifest unless they qualify based on the policy language". The manifest doc says to declare only one per device: `SCHEDULE_EXACT_ALARM android:maxSdkVersion="32"` + `USE_EXACT_ALARM`.
- `canScheduleExactAlarms()` is also true for apps on the battery-optimization allowlist ("Unrestricted"). That is one more reason the battery tip in §2.8 helps.

**Recommendation:**
- **(a) Sideloaded APK (GitHub Actions, now).** Declare `USE_EXACT_ALARM` + `SCHEDULE_EXACT_ALARM maxSdk 32`, and override the uncapped `SCHEDULE_EXACT_ALARM` that `@capacitor/local-notifications` merges in with `tools:node="replace"`. Result: exact on every API level with no prompt.
- **(b) Future Play listing.** Remove `USE_EXACT_ALARM` (a strength-training logger is unlikely to pass as "core functionality = alarm/timer"; the Play policy page could not be fetched from this sandbox, so re-check it then). Keep `SCHEDULE_EXACT_ALARM`. On the first rest on Android 14+, if `exactAlarm === 'denied'`, show a one-time sheet and call `openExactAlarmSettings()`. Otherwise the inexact fallback is used silently, and the countdown still shows the true time and overtime.
- **(b′) Both from one codebase.** Add a `play` product flavor whose manifest removes `USE_EXACT_ALARM` (§4.11).

**Foreground service? No.**
- Notifications and alarms are system-owned, survive process death, and need no running code. The countdown is drawn by SystemUI.
- FGS types on 14/15/16+: `shortService` (no permission, but it times out after about 3 minutes and then the app gets an ANR, which is too short for 5-min rests). `specialUse` needs a free-text Play review. `health` needs ACTIVITY_RECOGNITION / body-sensor / health-connect runtime permissions, an odd prompt for a rest timer. `dataSync`/`mediaPlayback` would be misuse. Every FGS type needs a Play Console declaration for target ≥ 34.
- An FGS would still need a wake lock or an alarm to end precisely. It wouldn't make the notification non-dismissable either (14+).
- **When to revisit:** if Forma later plays its own background audio (TTS "3-2-1", music ducking). Android 17 requires an FGS with while-in-use capability for app-played background audio (§2.7).

### 2.5 POST_NOTIFICATIONS (Android 13+)

- It is a runtime permission (dangerous), and new installs start with notifications **off**. Request it in context: the first time the user starts a rest, call `ensureRestTimerPermissions()`. Two denials make the system stop showing the prompt; Capacitor caches `denied` vs `prompt-with-rationale` (`Bridge.validatePermissions`). After that, `openNotificationSettings()`.
- Below 33 there is nothing to request. Report `areNotificationsEnabled()` as granted/denied (same approach as `@capacitor/local-notifications`).
- **Degradation:** `start()` still persists state and arms the alarm, and `post()` silently no-ops. The returned state has `notificationsEnabled:false` so the UI can show a hint. In-app timing is unaffected.

### 2.6 Receiver, PendingIntents, persistence, JS sync

- **One receiver**, `exported="false"`. System broadcasts and our own PendingIntents still reach it (the same pattern `@capacitor/local-notifications` uses for BOOT_COMPLETED). Explicit intents (`new Intent(ctx, RestTimerReceiver.class).setAction(…)`) mean the Android 14 implicit-intent restrictions don't apply.
- **PendingIntents** use `FLAG_IMMUTABLE | FLAG_UPDATE_CURRENT` (FLAG_IMMUTABLE/MUTABLE is mandatory on 12+). There is one request code per action, and `sessionId` is an extra that the receiver checks, so a tap on a stale notification is ignored. Cancel uses `FLAG_NO_CREATE` + `AlarmManager.cancel(pi)` + `pi.cancel()`; extras don't affect `filterEquals`.
- **Content intent:** an explicit `MainActivity` intent with `ACTION_MAIN`/`CATEGORY_LAUNCHER` and `NEW_TASK|RESET_TASK_IF_NEEDED`. `launchMode="singleTask"` brings the existing task forward.
- **Persistence:** `SharedPreferences.apply()` updates memory immediately and is flushed before a receiver's process can be reaped (QueuedWork). No `goAsync()` is needed because the work is tiny.
- **±15s semantics** copy `timerStore.adjust()`: `endsAt += Δ`, `totalSec = max(totalSec+Δ, ceil(left))`; if the new left is ≤ 0.5 s, the rest ends with **no** alert (`lastAction:'minus'`). Paused: `pausedLeftSec = max(1, left+Δ)`.
- **JS sync** (§4.9): a zustand `subscribe` pushes changes, compared by a key to avoid duplicates. `adopt()` applies only `version > lastVersion`, `lastActionSource==='native'` and `sessionId === knownSession` (persisted in localStorage when `start()` resolves). `reconcile()` runs at startup and on `App 'resume'`.

### 2.7 Sound, vibration, silent mode, DND: what is allowed

The platform rules below come from AOSP `NotificationAttentionHelper`, `VibrationSettings` and `ZenModeFiltering`, plus the Android 17 docs:
- A notification **sound** plays only if the volume of its stream is non-zero. Silent and vibrate ringer modes zero the *notification/ring* streams, not the **alarm** stream. So a channel whose sound has `USAGE_ALARM` rings on silent, at alarm volume.
- A notification's **vibration** is never played in **SILENT** ringer mode (`!ringerModeSilent` gate), whatever the usage.
- A **direct** `Vibrator.vibrate(..., USAGE_ALARM)` from a background app is allowed: USAGE_ALARM is in `BACKGROUND_PROCESS_USAGE_ALLOWLIST` and in the battery-saver allowlist. Only RINGTONE/NOTIFICATION usages are muted by silent mode. It still respects the user's "alarm vibration" intensity setting.
- **DND:** "Total silence" blocks everything. "Alarms only" passes `CATEGORY_ALARM`/`USAGE_ALARM` notifications. "Priority" passes them if the policy allows alarms (the default). We check this ourselves before any direct vibration (`getCurrentInterruptionFilter`, `Policy.PRIORITY_CATEGORY_ALARMS`).
- **Android 17** (all apps): background audio *playback by the app* without a visible activity or a non-short FGS fails silently. If you target 37, a while-in-use FGS is required unless you hold the exact-alarm permission and use `USAGE_ALARM`. **Notification sounds are played by the system, not the app, so routing all sound through channels avoids this entirely.**
- **Full-screen intent:** on Android 14+ (target ≥ 34) `USE_FULL_SCREEN_INTENT` is limited to calling and alarm-clock apps, and Play revokes it otherwise. **Not used.**

**Behaviour per `alertMode`:**

| | `standard` (default) | `alarm` (opt-in "ring even on silent") | `vibrate` (opt-in "vibrate even on silent") |
|---|---|---|---|
| Channel | `forma_rest_done_v2`: notification-usage sound + channel vibration | `forma_rest_done_alarm_v2`: alarm-usage sound, no channel vibration | `forma_rest_done_vibrate`: no sound, no channel vibration |
| Ringer normal | sound + vibration | sound (alarm volume) + direct vibration | direct vibration |
| Ringer vibrate | vibration | sound (alarm volume) + direct vibration | direct vibration |
| Ringer silent | heads-up only | sound (alarm volume) + direct vibration | direct vibration |
| DND priority, alarms allowed (default) | passes (CATEGORY_ALARM) | passes | passes |
| DND priority, alarms off / total silence | silent, stays in shade | silent, no direct vibration | no vibration |
| User blocks the channel | respected | respected | respected (direct vibration skipped) |

Notes:
- The alarm stream can route to the **speaker even with headphones connected**, which is why `alarm` is opt-in.
- If you want the default to be stricter under DND, change `MODE_STANDARD`'s finished category to `CATEGORY_REMINDER` (one line).
- **Channel settings are immutable after creation.** To change a sound or pattern, ship a new channel id and `deleteNotificationChannel` the old one. This was done once (`_v2`): v1 froze the sound as a numeric resource id (`android.resource://pkg/<id>`), which a later build can repoint, so the sound is now named (`android.resource://pkg/raw/rest_done`).
- Ship a short sound as `res/raw/rest_done.wav` (generator in §4.8), otherwise the default notification sound is used. On the alarm channel a long alarm ringtone would be annoying, so the code deliberately never uses `TYPE_ALARM`.

### 2.8 Battery, OEM killers, and what to tell users

- **Stock Android:** nothing to do. Swiping from Recents kills the process, but notifications and alarms survive.
- **Force-stop** (Settings, or some OEM "swipe = force stop") removes our notifications and alarms. On the next launch `RestTimerPlugin.load()` re-arms a still-running rest, and `getState()` finalizes an overdue one.
- **Aggressive OEMs** (Xiaomi/HyperOS autostart + battery saver, Huawei/Honor app launch, Samsung "Sleeping/Deep sleeping apps", OnePlus/Oppo/Realme/Vivo background restrictions) can delay or drop alarms. The cure is the user setting battery usage to **Unrestricted**. That also makes `canScheduleExactAlarms()` true. `openBatterySettings()` and `batteryUnrestricted` support a help screen. Link dontkillmyapp.com for model-specific steps.
- **Show the tip only on evidence.** In `adopt()`, if `n.finishedAt − previousEndsAt > 30 s`, the alert was late, so offer the tip once. Do **not** request `REQUEST_IGNORE_BATTERY_OPTIMIZATIONS` (Play-restricted). Use the settings list screen.

Suggested copy (have a native speaker check the Hebrew against the real Settings labels):

| Key | EN | HE |
|---|---|---|
| notif rationale | Show the rest timer on your lock screen? Forma shows a live countdown and alerts you when rest is over. | להציג את טיימר המנוחה במסך הנעילה? Forma תציג ספירה לאחור חיה ותתריע כשהמנוחה נגמרת. |
| exact alarm (Play build) | For the alert to arrive exactly on time, allow Forma under "Alarms & reminders". | כדי שההתראה תגיע בדיוק בזמן, אפשרו ל-Forma בהגדרה "שעונים מעוררים ותזכורות". |
| battery tip | Alert late or missing? Some phones pause apps in the background. Set Forma's battery usage to "Unrestricted". | ההתראה מאחרת או לא מגיעה? יש טלפונים שעוצרים אפליקציות ברקע. הגדירו את השימוש בסוללה של Forma ל"ללא הגבלה". |
| buttons | −15s · +15s · Skip | ‎−15 שנ׳ · ‎+15 שנ׳ · דלג |

### 2.9 iOS (short)

- **Minimal path:** keep JS as the timer. On start/adjust, (re)schedule **one** local notification at `endsAt` with the already-installed `@capacitor/local-notifications` 8.3.1: `schedule({notifications:[{id: 7301, title, body, schedule:{at: new Date(endsAt)}, interruptionLevel:'timeSensitive'}]})`. On skip or finish, `cancel({notifications:[{id:7301}]})`. iOS delivers it even when the app is suspended or killed.
- `interruptionLevel` is supported since plugin 8.1.0 (verified in its Swift source). `timeSensitive` needs the **Time Sensitive Notifications** capability, and the user can still disallow it per Focus.
- The ring/silent switch mutes notification sounds. Only "critical alerts" bypass it, and those need an Apple entitlement that a fitness app won't get. Vibration follows the system settings.
- **No live countdown in Notification Center.** Action buttons are possible (`registerActionTypes`), but handling them while the WebView is suspended is unreliable. Use tap-to-open.
- **Live Activities** (`Text(timerInterval:)` on the Lock Screen / Dynamic Island, ticking without updates) need an ActivityKit Widget Extension in Swift and a small native plugin. That is out of scope for now and is the natural next step on iOS.

### 2.10 PWA (short)

- `registration.showNotification(title, {body, tag, timestamp: endsAt, actions, vibrate, requireInteraction})` shows a notification **now**. `timestamp` only labels it; it is not a countdown or a schedule (MDN). Actions arrive in the service worker's `notificationclick`.
- **There is no way to schedule a notification for `endsAt`.** Notification Triggers (`TimestampTrigger`) never shipped (origin trial only, absent from MDN browser-compat-data). Service workers are terminated when idle, so `setTimeout` there is unreliable.
- **Web Push** from a server at `endsAt` is the only reliable background alert. It needs a backend, and on iOS it only works for Home-Screen web apps (16.4+). It doesn't fit the offline-first design.
- **Background throttling:** hidden tabs get timers clamped to ≥ 1 s. Chrome's intensive throttling aligns chained timers to 1 min after 5 min hidden, and mobile browsers freeze or discard hidden pages. (This is long-standing Chrome behaviour; it could not be re-fetched here.) Forma already derives time from `endsAt`, which is correct.
- **Honest UX:**
  - Offer a "Keep screen on during workout" toggle via the **Screen Wake Lock API**: Chrome 84+, Firefox 126+, Safari 16.4+; inside an installed iOS Home-Screen app only from **iOS 18.4** (MDN BCD).
  - While visible, play a WebAudio beep + `navigator.vibrate` (Android browsers only).
  - On `visibilitychange` back to visible, show "Rest ended 0:42 ago".
  - Tell the user: *"In the browser the alert only works while Forma is open. Install the Android app for lock-screen alerts."*

---

## 3. Integration checklist (for the lead)

| # | File | Change |
|---|---|---|
| 1 | `android/app/build.gradle` | add `implementation "androidx.core:core:$androidxCoreVersion"` (§4.1). **Required**: the 1.17-only methods must be on the *app's* compile classpath (Capacitor declares core as `implementation`, so it isn't exported). |
| 2 | `android/app/src/main/AndroidManifest.xml` | replace with §4.2 (adds `xmlns:tools`, the receiver, permissions). |
| 3 | `android/app/src/main/java/app/forma/training/MainActivity.java` | §4.3 |
| 4 | `…/RestTimerNotifications.java`, `RestTimerPlugin.java`, `RestTimerReceiver.java` | new, §4.4–4.6 |
| 5 | `android/app/src/main/res/drawable/ic_stat_forma.xml` | new, §4.7. **It also fixes an existing gap:** `capacitor.config.ts` already points `LocalNotifications.smallIcon` at `ic_stat_forma`, which doesn't exist yet. |
| 6 | `android/app/src/main/res/raw/rest_done.wav` | optional, generate with §4.8 |
| 7 | `src/native/restTimer.ts` | new, §4.9. Wire it in `main.tsx` (§4.10). Implement the in-app cue on `finishedAt` (≤ 3 s old) and the permission sheet. |
| 8 | `.github/workflows/forma-android.yml` | new, §4.12. **`workout-app/android/` must be committed** (it holds the custom Java); it is currently untracked. Add `*.jks`/`*.keystore` to the root `.gitignore` (the repo is public). |
| 9 | Settings UI | an "Alert when rest ends" choice: Standard / Ring even on silent / Vibrate only, passed as `alertMode`. |

Don't use `@capacitor/local-notifications` for the rest end on Android any more (duplicate alerts); keep it for iOS (§2.9).

---

## 4. Code

### 4.1 `android/app/build.gradle` (dependencies block; one added line)

```groovy
dependencies {
    implementation fileTree(include: ['*.jar'], dir: 'libs')
    implementation "androidx.appcompat:appcompat:$androidxAppCompatVersion"
    implementation "androidx.core:core:$androidxCoreVersion" // NEW: NotificationCompat 1.17 (Live Updates API) on the app's compile classpath
    implementation "androidx.coordinatorlayout:coordinatorlayout:$androidxCoordinatorLayoutVersion"
    implementation "androidx.core:core-splashscreen:$coreSplashScreenVersion"
    implementation project(':capacitor-android')
    // … unchanged …
}
```

### 4.2 `android/app/src/main/AndroidManifest.xml` (full file; sideload variant)

```xml
<?xml version="1.0" encoding="utf-8"?>
<manifest xmlns:android="http://schemas.android.com/apk/res/android"
    xmlns:tools="http://schemas.android.com/tools">

    <application
        android:allowBackup="true"
        android:icon="@mipmap/ic_launcher"
        android:label="@string/app_name"
        android:roundIcon="@mipmap/ic_launcher_round"
        android:supportsRtl="true"
        android:theme="@style/AppTheme">

        <activity
            android:configChanges="orientation|keyboardHidden|keyboard|screenSize|locale|smallestScreenSize|screenLayout|uiMode|navigation|density"
            android:name=".MainActivity"
            android:label="@string/title_activity_main"
            android:theme="@style/AppTheme.NoActionBarLaunch"
            android:launchMode="singleTask"
            android:exported="true">

            <intent-filter>
                <action android:name="android.intent.action.MAIN" />
                <category android:name="android.intent.category.LAUNCHER" />
            </intent-filter>

        </activity>

        <provider
            android:name="androidx.core.content.FileProvider"
            android:authorities="${applicationId}.fileprovider"
            android:exported="false"
            android:grantUriPermissions="true">
            <meta-data
                android:name="android.support.FILE_PROVIDER_PATHS"
                android:resource="@xml/file_paths"></meta-data>
        </provider>

        <!-- Rest timer: end-of-rest alarm + notification buttons (−15s / +15s / Skip / swipe-away).
             Not exported: only this app's PendingIntents and the system can reach it. -->
        <receiver
            android:name=".RestTimerReceiver"
            android:exported="false">
            <intent-filter>
                <!-- Sent by the system when the user grants "Alarms & reminders" (API 31+). -->
                <action android:name="android.app.action.SCHEDULE_EXACT_ALARM_PERMISSION_STATE_CHANGED" />
            </intent-filter>
        </receiver>
    </application>

    <!-- Permissions -->

    <uses-permission android:name="android.permission.INTERNET" />

    <!-- Rest timer -->
    <uses-permission android:name="android.permission.POST_NOTIFICATIONS" />
    <uses-permission android:name="android.permission.VIBRATE" />
    <!-- Android 16 Live Updates (platform 36.1+, normal|appop); ignored by older platforms. -->
    <uses-permission android:name="android.permission.POST_PROMOTED_NOTIFICATIONS" />

    <!-- Exact end-of-rest alarm, SIDELOADED build (current GitHub Actions APK):
         USE_EXACT_ALARM is granted at install on API 33+, SCHEDULE_EXACT_ALARM (pre-granted on 12/12L)
         covers API 31-32. tools:node="replace" overrides the un-capped SCHEDULE_EXACT_ALARM that
         @capacitor/local-notifications merges in (docs: request only one of the two per device). -->
    <uses-permission android:name="android.permission.USE_EXACT_ALARM" />
    <uses-permission
        android:name="android.permission.SCHEDULE_EXACT_ALARM"
        android:maxSdkVersion="32"
        tools:node="replace" />
    <!-- PLAY STORE build: remove the two elements above (a workout app is unlikely to qualify for
         USE_EXACT_ALARM) and keep only:
    <uses-permission android:name="android.permission.SCHEDULE_EXACT_ALARM" />
    -->
</manifest>
```

### 4.3 `MainActivity.java`

```java
package app.forma.training;

import android.os.Bundle;
import com.getcapacitor.BridgeActivity;

public class MainActivity extends BridgeActivity {

    @Override
    public void onCreate(Bundle savedInstanceState) {
        // Local (in-app) plugins must be registered before super.onCreate(), which builds the bridge.
        registerPlugin(RestTimerPlugin.class);
        super.onCreate(savedInstanceState);
    }
}
```

### 4.4 `RestTimerNotifications.java` (state, channels, notifications, alarm)

```java
package app.forma.training;

import android.Manifest;
import android.annotation.SuppressLint;
import android.app.AlarmManager;
import android.app.Notification;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.ContentResolver;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.content.pm.PackageManager;
import android.media.AudioAttributes;
import android.media.AudioManager;
import android.media.RingtoneManager;
import android.net.Uri;
import android.os.Build;
import android.os.VibrationAttributes;
import android.os.VibrationEffect;
import android.os.Vibrator;
import android.os.VibratorManager;
import androidx.annotation.NonNull;
import androidx.annotation.Nullable;
import androidx.core.app.AlarmManagerCompat;
import androidx.core.app.NotificationChannelCompat;
import androidx.core.app.NotificationCompat;
import androidx.core.app.NotificationManagerCompat;
import androidx.core.content.ContextCompat;
import com.getcapacitor.JSObject;
import java.util.Locale;
import org.json.JSONObject;

/**
 * Native half of the Forma rest timer.
 *
 * <p>Owns the persisted timer state (SharedPreferences), the ongoing countdown notification
 * (system-rendered chronometer, so no per-second updates), the "rest over" alert notification
 * and the AlarmManager alarm that ends the rest while the app is backgrounded or dead.
 *
 * <p>Every mutation goes through {@link #LOCK}: plugin calls arrive on Capacitor's plugin
 * thread, notification actions and the alarm arrive on the main thread.
 */
final class RestTimerNotifications {

    private RestTimerNotifications() {}

    // ---- Notification ids and channels -----------------------------------------------------
    static final int ID_COUNTDOWN = 7301;
    static final int ID_FINISHED = 7302;

    static final String CH_COUNTDOWN = "forma_rest_countdown";
    static final String CH_DONE = "forma_rest_done";
    static final String CH_DONE_ALARM = "forma_rest_done_alarm";
    static final String CH_DONE_VIBRATE = "forma_rest_done_vibrate";

    // ---- Explicit broadcasts handled by RestTimerReceiver -------------------------------------
    static final String ACTION_ALARM = "app.forma.training.resttimer.ALARM";
    static final String ACTION_MINUS = "app.forma.training.resttimer.MINUS";
    static final String ACTION_PLUS = "app.forma.training.resttimer.PLUS";
    static final String ACTION_SKIP = "app.forma.training.resttimer.SKIP";
    static final String ACTION_DISMISSED = "app.forma.training.resttimer.DISMISSED";
    /** Same value as AlarmManager.ACTION_SCHEDULE_EXACT_ALARM_PERMISSION_STATE_CHANGED (API 31). */
    static final String ACTION_EXACT_ALARM_PERMISSION_CHANGED =
        "android.app.action.SCHEDULE_EXACT_ALARM_PERMISSION_STATE_CHANGED";
    static final String EXTRA_SESSION = "sessionId";

    private static final int REQ_ALARM = 7310;
    private static final int REQ_MINUS = 7311;
    private static final int REQ_PLUS = 7312;
    private static final int REQ_SKIP = 7313;
    private static final int REQ_DISMISSED = 7314;
    private static final int REQ_OPEN = 7315;
    private static final int REQ_OPEN_FINISHED = 7316;

    // ---- Alert modes (chosen in-app, passed from JS) ------------------------------------------
    /** Default notification sound + vibration on the notification stream; follows ringer mode. */
    static final String MODE_STANDARD = "standard";
    /** Sound on the ALARM stream (plays in silent ringer mode) + alarm-usage vibration. Opt-in. */
    static final String MODE_ALARM = "alarm";
    /** No sound, alarm-usage vibration that also works in silent ringer mode. Opt-in. */
    static final String MODE_VIBRATE = "vibrate";

    private static final int ACCENT = 0xFFFF6A2B;
    private static final long[] VIBRATION = {0L, 350L, 150L, 350L, 150L, 600L};
    /** The countdown auto-cancels this long after endsAt, in case the end alarm never runs. */
    private static final long COUNTDOWN_GRACE_MS = 10L * 60_000L;
    private static final long FINISHED_TIMEOUT_MS = 5L * 60_000L;
    /** An alarm delivered earlier than endsAt - this is treated as stale and re-armed. */
    private static final long EARLY_TOLERANCE_MS = 1_000L;
    private static final String RAW_SOUND_NAME = "rest_done"; // optional res/raw/rest_done.(ogg|wav)

    private static final String PREFS = "forma_rest_timer";
    private static final Object LOCK = new Object();

    // =========================================================================================
    // State
    // =========================================================================================

    static final class State {
        boolean active;
        long endsAt;
        int pausedLeftSec = -1;
        int totalSec;
        String title = "";
        String body = "";
        String alertMode = MODE_STANDARD;
        int stepSec = 15;
        // Optional UI strings from JS (the in-app language may differ from the system language).
        String sMinus, sPlus, sSkip, sFinishedTitle, sFinishedBody;
        String chCountdown, chDone, chDoneAlarm, chDoneVibrate;
        long sessionId;
        long version;
        String lastAction;
        String lastSource;
        long lastActionAt;
        long finishedAt;
        boolean dismissed;
        boolean exactAlarm;

        boolean paused() {
            return active && pausedLeftSec > 0;
        }

        boolean running() {
            return active && pausedLeftSec <= 0;
        }

        void mark(String action, String source) {
            version++;
            lastAction = action;
            lastSource = source;
            lastActionAt = System.currentTimeMillis();
        }

        JSObject toJs(Context ctx) {
            long now = System.currentTimeMillis();
            JSObject o = new JSObject();
            o.put("active", active);
            o.put("running", running());
            o.put("paused", paused());
            o.put("endsAt", running() ? (Object) endsAt : JSONObject.NULL);
            o.put("remainingMs", running() ? (Object) (endsAt - now) : JSONObject.NULL);
            o.put("pausedLeftSec", paused() ? (Object) pausedLeftSec : JSONObject.NULL);
            o.put("totalSec", totalSec);
            o.put("title", title);
            o.put("body", body);
            o.put("alertMode", alertMode);
            o.put("stepSec", stepSec);
            o.put("sessionId", sessionId);
            o.put("version", version);
            o.put("lastAction", lastAction != null ? (Object) lastAction : JSONObject.NULL);
            o.put("lastActionSource", lastSource != null ? (Object) lastSource : JSONObject.NULL);
            o.put("lastActionAt", lastActionAt > 0 ? (Object) lastActionAt : JSONObject.NULL);
            o.put("finishedAt", finishedAt > 0 ? (Object) finishedAt : JSONObject.NULL);
            o.put("dismissed", dismissed);
            o.put("exactAlarm", exactAlarm);
            o.put("notificationsEnabled", canPost(ctx));
            return o;
        }
    }

    /** Optional fields of a JS start()/update() call; null means "leave unchanged". */
    static final class Patch {
        @Nullable Long endsAt;
        @Nullable Integer totalSec;
        @Nullable String title;
        @Nullable String body;
        boolean pausedSet;
        @Nullable Integer pausedLeftSec;
        @Nullable String alertMode;
        @Nullable Integer stepSec;
        @Nullable JSONObject strings;
    }

    private static SharedPreferences prefs(Context ctx) {
        return ctx.getApplicationContext().getSharedPreferences(PREFS, Context.MODE_PRIVATE);
    }

    static State load(Context ctx) {
        SharedPreferences p = prefs(ctx);
        State s = new State();
        s.active = p.getBoolean("active", false);
        s.endsAt = p.getLong("endsAt", 0L);
        s.pausedLeftSec = p.getInt("pausedLeftSec", -1);
        s.totalSec = p.getInt("totalSec", 0);
        s.title = p.getString("title", "");
        s.body = p.getString("body", "");
        s.alertMode = p.getString("alertMode", MODE_STANDARD);
        s.stepSec = p.getInt("stepSec", 15);
        s.sMinus = p.getString("sMinus", null);
        s.sPlus = p.getString("sPlus", null);
        s.sSkip = p.getString("sSkip", null);
        s.sFinishedTitle = p.getString("sFinishedTitle", null);
        s.sFinishedBody = p.getString("sFinishedBody", null);
        s.chCountdown = p.getString("chCountdown", null);
        s.chDone = p.getString("chDone", null);
        s.chDoneAlarm = p.getString("chDoneAlarm", null);
        s.chDoneVibrate = p.getString("chDoneVibrate", null);
        s.sessionId = p.getLong("sessionId", 0L);
        s.version = p.getLong("version", 0L);
        s.lastAction = p.getString("lastAction", null);
        s.lastSource = p.getString("lastSource", null);
        s.lastActionAt = p.getLong("lastActionAt", 0L);
        s.finishedAt = p.getLong("finishedAt", 0L);
        s.dismissed = p.getBoolean("dismissed", false);
        s.exactAlarm = p.getBoolean("exactAlarm", false);
        return s;
    }

    private static void save(Context ctx, State s) {
        prefs(ctx)
            .edit()
            .putBoolean("active", s.active)
            .putLong("endsAt", s.endsAt)
            .putInt("pausedLeftSec", s.pausedLeftSec)
            .putInt("totalSec", s.totalSec)
            .putString("title", s.title)
            .putString("body", s.body)
            .putString("alertMode", s.alertMode)
            .putInt("stepSec", s.stepSec)
            .putString("sMinus", s.sMinus)
            .putString("sPlus", s.sPlus)
            .putString("sSkip", s.sSkip)
            .putString("sFinishedTitle", s.sFinishedTitle)
            .putString("sFinishedBody", s.sFinishedBody)
            .putString("chCountdown", s.chCountdown)
            .putString("chDone", s.chDone)
            .putString("chDoneAlarm", s.chDoneAlarm)
            .putString("chDoneVibrate", s.chDoneVibrate)
            .putLong("sessionId", s.sessionId)
            .putLong("version", s.version)
            .putString("lastAction", s.lastAction)
            .putString("lastSource", s.lastSource)
            .putLong("lastActionAt", s.lastActionAt)
            .putLong("finishedAt", s.finishedAt)
            .putBoolean("dismissed", s.dismissed)
            .putBoolean("exactAlarm", s.exactAlarm)
            .apply(); // in-memory immediately; flushed before a receiver/process finishes
    }

    private static void applyPatch(State s, Patch p) {
        if (p.endsAt != null) s.endsAt = p.endsAt;
        if (p.totalSec != null && p.totalSec > 0) s.totalSec = p.totalSec;
        if (p.title != null) s.title = p.title;
        if (p.body != null) s.body = p.body;
        if (p.pausedSet) s.pausedLeftSec = (p.pausedLeftSec != null && p.pausedLeftSec > 0) ? p.pausedLeftSec : -1;
        if (p.alertMode != null) s.alertMode = normalizeMode(p.alertMode);
        if (p.stepSec != null && p.stepSec > 0) s.stepSec = p.stepSec;
        JSONObject str = p.strings;
        if (str != null) {
            s.sMinus = optStr(str, "minus", s.sMinus);
            s.sPlus = optStr(str, "plus", s.sPlus);
            s.sSkip = optStr(str, "skip", s.sSkip);
            s.sFinishedTitle = optStr(str, "finishedTitle", s.sFinishedTitle);
            s.sFinishedBody = optStr(str, "finishedBody", s.sFinishedBody);
            s.chCountdown = optStr(str, "channelCountdown", s.chCountdown);
            s.chDone = optStr(str, "channelDone", s.chDone);
            s.chDoneAlarm = optStr(str, "channelDoneAlarm", s.chDoneAlarm);
            s.chDoneVibrate = optStr(str, "channelDoneVibrate", s.chDoneVibrate);
        }
    }

    // =========================================================================================
    // JS-originated operations (called from RestTimerPlugin on the plugin thread)
    // =========================================================================================

    static State start(Context ctx, Patch p) {
        synchronized (LOCK) {
            State s = load(ctx);
            s.active = true;
            s.pausedLeftSec = -1;
            s.dismissed = false;
            s.finishedAt = 0L;
            s.sessionId = s.sessionId + 1;
            applyPatch(s, p);
            s.mark("start", "js");
            NotificationManagerCompat.from(ctx).cancel(ID_FINISHED); // stale "rest over" from the last set
            render(ctx, s);
            save(ctx, s);
            return s;
        }
    }

    static State update(Context ctx, Patch p) {
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.active) return s; // e.g. Skip was tapped in the shade a moment earlier: JS adopts
            applyPatch(s, p);
            s.mark("update", "js");
            render(ctx, s);
            save(ctx, s);
            return s;
        }
    }

    static State stop(Context ctx, boolean finished, boolean clearFinished) {
        synchronized (LOCK) {
            State s = load(ctx);
            boolean wasActive = s.active;
            s.active = false;
            s.pausedLeftSec = -1;
            if (finished && wasActive) s.finishedAt = System.currentTimeMillis();
            s.mark(finished ? "finished" : "stop", "js");
            s.exactAlarm = false;
            cancelAlarm(ctx);
            NotificationManagerCompat nm = NotificationManagerCompat.from(ctx);
            nm.cancel(ID_COUNTDOWN);
            if (clearFinished) nm.cancel(ID_FINISHED);
            save(ctx, s);
            return s;
        }
    }

    /** Current state; a running timer whose end already passed is finalized first. */
    static State snapshot(Context ctx) {
        synchronized (LOCK) {
            State s = load(ctx);
            long now = System.currentTimeMillis();
            if (s.running() && now >= s.endsAt) {
                return finishLocked(ctx, s, now);
            }
            return s;
        }
    }

    static void rescheduleIfRunning(Context ctx) {
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.running()) return;
            s.exactAlarm = scheduleAlarm(ctx, s);
            save(ctx, s);
        }
    }

    static boolean canScheduleExact(Context ctx) {
        AlarmManager am = ContextCompat.getSystemService(ctx, AlarmManager.class);
        return am != null && AlarmManagerCompat.canScheduleExactAlarms(am);
    }

    // =========================================================================================
    // Native-originated operations (RestTimerReceiver, main thread)
    // =========================================================================================

    static void onAlarm(Context ctx, long sessionId) {
        State done;
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.running() || (sessionId >= 0 && s.sessionId != sessionId)) return; // stale alarm
            long now = System.currentTimeMillis();
            if (now < s.endsAt - EARLY_TOLERANCE_MS) {
                // endsAt moved later (+15s) after this alarm was armed: re-arm for the new end.
                s.exactAlarm = scheduleAlarm(ctx, s);
                save(ctx, s);
                return;
            }
            done = finishLocked(ctx, s, now);
        }
        RestTimerPlugin.emitAction("finished", done, ctx);
    }

    /** direction: -1 for "−15s", +1 for "+15s". */
    static void adjust(Context ctx, long sessionId, int direction) {
        String action = direction < 0 ? "minus" : "plus";
        State out;
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.active || s.sessionId != sessionId) return;
            int delta = direction * (s.stepSec > 0 ? s.stepSec : 15);
            long now = System.currentTimeMillis();
            if (s.paused()) {
                int left = Math.max(1, s.pausedLeftSec + delta);
                s.totalSec = Math.max(s.totalSec + delta, left);
                s.pausedLeftSec = left;
                s.mark(action, "native");
                render(ctx, s);
            } else {
                long leftMs = (s.endsAt - now) + delta * 1000L;
                if (leftMs <= 500L) {
                    // Mirrors timerStore.adjust(): shortening past zero ends the rest with no alert.
                    s.active = false;
                    s.pausedLeftSec = -1;
                    s.exactAlarm = false;
                    s.mark(action, "native");
                    cancelAlarm(ctx);
                    NotificationManagerCompat.from(ctx).cancel(ID_COUNTDOWN);
                } else {
                    s.endsAt = now + leftMs;
                    s.totalSec = Math.max(s.totalSec + delta, (int) Math.ceil(leftMs / 1000.0));
                    s.mark(action, "native");
                    render(ctx, s);
                }
            }
            save(ctx, s);
            out = s;
        }
        RestTimerPlugin.emitAction(action, out, ctx);
    }

    static void skip(Context ctx, long sessionId) {
        State out;
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.active || s.sessionId != sessionId) return;
            s.active = false;
            s.pausedLeftSec = -1;
            s.exactAlarm = false;
            s.mark("skip", "native");
            cancelAlarm(ctx);
            NotificationManagerCompat.from(ctx).cancel(ID_COUNTDOWN);
            save(ctx, s);
            out = s;
        }
        RestTimerPlugin.emitAction("skip", out, ctx);
    }

    /** User swiped the countdown away (possible since Android 14). The end alarm stays armed. */
    static void onDismissed(Context ctx, long sessionId) {
        State out;
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.active || s.sessionId != sessionId) return;
            s.dismissed = true; // do not re-post this session's countdown (Live Update guideline)
            save(ctx, s);
            out = s;
        }
        RestTimerPlugin.emitAction("dismissed", out, ctx);
    }

    private static State finishLocked(Context ctx, State s, long now) {
        s.active = false;
        s.pausedLeftSec = -1;
        s.finishedAt = now;
        s.exactAlarm = false;
        s.mark("finished", "native");
        cancelAlarm(ctx);
        NotificationManagerCompat.from(ctx).cancel(ID_COUNTDOWN);
        // While the activity is resumed the web UI plays the in-app cue (it gets the event);
        // otherwise the system alert below is the cue.
        if (!RestTimerPlugin.isAppVisible()) alert(ctx, s);
        save(ctx, s);
        return s;
    }

    // =========================================================================================
    // Rendering: countdown notification + end alarm
    // =========================================================================================

    private static void render(Context ctx, State s) {
        if (!s.active) {
            cancelAlarm(ctx);
            NotificationManagerCompat.from(ctx).cancel(ID_COUNTDOWN);
            s.exactAlarm = false;
            return;
        }
        if (s.paused()) {
            cancelAlarm(ctx);
            s.exactAlarm = false;
        } else {
            s.exactAlarm = scheduleAlarm(ctx, s);
        }
        if (!s.dismissed) post(ctx, ID_COUNTDOWN, buildCountdown(ctx, s));
    }

    private static Notification buildCountdown(Context ctx, State s) {
        ensureChannel(ctx, CH_COUNTDOWN, s);
        int step = s.stepSec > 0 ? s.stepSec : 15;
        NotificationCompat.Builder b = new NotificationCompat.Builder(ctx, CH_COUNTDOWN)
            .setSmallIcon(R.drawable.ic_stat_forma)
            .setColor(ACCENT)
            .setContentTitle(s.title)
            .setCategory(NotificationCompat.CATEGORY_ALARM) // platform docs: "alarm or timer"
            .setPriority(NotificationCompat.PRIORITY_LOW) // API 24-25; channel importance on 26+
            .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setAutoCancel(false)
            .setRequestPromotedOngoing(true) // Android 16 Live Update; harmless extra elsewhere
            .setContentIntent(openApp(ctx, REQ_OPEN))
            .setDeleteIntent(broadcast(ctx, ACTION_DISMISSED, REQ_DISMISSED, s.sessionId))
            .addAction(0, or(s.sMinus, "−" + step + "s"), broadcast(ctx, ACTION_MINUS, REQ_MINUS, s.sessionId))
            .addAction(0, or(s.sPlus, "+" + step + "s"), broadcast(ctx, ACTION_PLUS, REQ_PLUS, s.sessionId))
            .addAction(0, or(s.sSkip, "Skip"), broadcast(ctx, ACTION_SKIP, REQ_SKIP, s.sessionId));
        if (s.body != null && !s.body.isEmpty()) b.setContentText(s.body);
        if (s.paused()) {
            // No chronometer while paused; the status-bar chip shows the frozen time instead.
            b.setShowWhen(false).setUsesChronometer(false).setShortCriticalText(clock(s.pausedLeftSec));
        } else {
            long remaining = Math.max(0L, s.endsAt - System.currentTimeMillis());
            b.setWhen(s.endsAt)
                .setShowWhen(true)
                .setUsesChronometer(true)
                .setChronometerCountDown(true) // API 24+ (= minSdk); counts below zero as "−0:05"
                .setTimeoutAfter(remaining + COUNTDOWN_GRACE_MS);
            // Deliberately no setShortCriticalText(): it outranks the live chronometer in the chip.
        }
        return b.build();
    }

    private static Notification buildFinished(Context ctx, State s, String channelId) {
        NotificationCompat.Builder b = new NotificationCompat.Builder(ctx, channelId)
            .setSmallIcon(R.drawable.ic_stat_forma)
            .setColor(ACCENT)
            .setContentTitle(or(s.sFinishedTitle, "Rest over"))
            .setContentText(or(s.sFinishedBody, s.title))
            .setCategory(NotificationCompat.CATEGORY_ALARM)
            .setPriority(NotificationCompat.PRIORITY_HIGH)
            .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
            .setAutoCancel(true)
            .setWhen(s.endsAt)
            .setShowWhen(true)
            .setContentIntent(openApp(ctx, REQ_OPEN_FINISHED))
            .setTimeoutAfter(FINISHED_TIMEOUT_MS);
        if (Build.VERSION.SDK_INT < 26) { // pre-channel devices: alert settings live on the notification
            if (MODE_STANDARD.equals(s.alertMode)) {
                b.setSound(doneSound(ctx)).setVibrate(VIBRATION);
            } else if (MODE_ALARM.equals(s.alertMode)) {
                b.setSound(doneSound(ctx), AudioManager.STREAM_ALARM);
            }
        }
        return b.build();
    }

    private static void alert(Context ctx, State s) {
        String channel = doneChannelFor(s.alertMode);
        ensureChannel(ctx, channel, s);
        post(ctx, ID_FINISHED, buildFinished(ctx, s, channel));
        // The notification path never vibrates in SILENT ringer mode, so the opt-in modes vibrate
        // directly with USAGE_ALARM (still honouring DND and a blocked channel).
        if (!MODE_STANDARD.equals(s.alertMode) && alarmInterruptionAllowed(ctx, channel)) {
            vibrateAsAlarm(ctx);
        }
    }

    // =========================================================================================
    // Channels, sound, vibration
    // =========================================================================================

    private static String doneChannelFor(String mode) {
        if (MODE_ALARM.equals(mode)) return CH_DONE_ALARM;
        if (MODE_VIBRATE.equals(mode)) return CH_DONE_VIBRATE;
        return CH_DONE;
    }

    /** Idempotent; re-creating an existing channel only updates its name/description. */
    private static void ensureChannel(Context ctx, String id, State s) {
        NotificationChannelCompat.Builder b;
        switch (id) {
            case CH_COUNTDOWN:
                b = new NotificationChannelCompat.Builder(id, NotificationManagerCompat.IMPORTANCE_LOW)
                    .setName(or(s.chCountdown, "Rest timer"))
                    .setDescription("Live countdown while you rest")
                    .setShowBadge(false)
                    .setSound(null, null)
                    .setVibrationEnabled(false);
                break;
            case CH_DONE_ALARM:
                b = new NotificationChannelCompat.Builder(id, NotificationManagerCompat.IMPORTANCE_HIGH)
                    .setName(or(s.chDoneAlarm, "Rest finished (rings on silent)"))
                    .setDescription("Uses the alarm volume, so it sounds even when the phone is on silent")
                    .setSound(doneSound(ctx), attrs(AudioAttributes.USAGE_ALARM))
                    .setVibrationEnabled(false); // vibration is played directly (see alert())
                break;
            case CH_DONE_VIBRATE:
                b = new NotificationChannelCompat.Builder(id, NotificationManagerCompat.IMPORTANCE_HIGH)
                    .setName(or(s.chDoneVibrate, "Rest finished (vibrate only)"))
                    .setDescription("Vibrates when rest ends, also when the phone is on silent")
                    .setSound(null, null)
                    .setVibrationEnabled(false); // vibration is played directly (see alert())
                break;
            default:
                b = new NotificationChannelCompat.Builder(CH_DONE, NotificationManagerCompat.IMPORTANCE_HIGH)
                    .setName(or(s.chDone, "Rest finished"))
                    .setDescription("Sound and vibration when rest ends; follows the ringer mode")
                    .setSound(doneSound(ctx), attrs(AudioAttributes.USAGE_NOTIFICATION))
                    .setVibrationEnabled(true)
                    .setVibrationPattern(VIBRATION);
                break;
        }
        NotificationManagerCompat.from(ctx).createNotificationChannel(b.build());
    }

    private static AudioAttributes attrs(int usage) {
        return new AudioAttributes.Builder()
            .setUsage(usage)
            .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
            .build();
    }

    /** Short bundled sound if res/raw/rest_done exists, else the user's default notification sound. */
    @SuppressLint("DiscouragedApi")
    private static Uri doneSound(Context ctx) {
        int res = ctx.getResources().getIdentifier(RAW_SOUND_NAME, "raw", ctx.getPackageName());
        if (res != 0) {
            return Uri.parse(ContentResolver.SCHEME_ANDROID_RESOURCE + "://" + ctx.getPackageName() + "/" + res);
        }
        return RingtoneManager.getDefaultUri(RingtoneManager.TYPE_NOTIFICATION);
    }

    /** Would the system let an alarm-category interruption through right now? */
    private static boolean alarmInterruptionAllowed(Context ctx, String channelId) {
        NotificationManagerCompat nmc = NotificationManagerCompat.from(ctx);
        if (!nmc.areNotificationsEnabled()) return false;
        if (Build.VERSION.SDK_INT >= 26) {
            NotificationChannelCompat ch = nmc.getNotificationChannelCompat(channelId);
            if (ch == null || ch.getImportance() == NotificationManagerCompat.IMPORTANCE_NONE) return false;
        }
        NotificationManager nm = ContextCompat.getSystemService(ctx, NotificationManager.class);
        if (nm == null) return true;
        int filter = nm.getCurrentInterruptionFilter();
        if (filter == NotificationManager.INTERRUPTION_FILTER_NONE) return false; // "Total silence"
        if (filter == NotificationManager.INTERRUPTION_FILTER_PRIORITY && Build.VERSION.SDK_INT >= 28) {
            NotificationManager.Policy policy = nm.getNotificationPolicy();
            if (policy != null && (policy.priorityCategories & NotificationManager.Policy.PRIORITY_CATEGORY_ALARMS) == 0) {
                return false; // the user's DND does not allow alarms
            }
        }
        return true;
    }

    @SuppressWarnings("deprecation")
    private static void vibrateAsAlarm(Context ctx) {
        Vibrator v;
        if (Build.VERSION.SDK_INT >= 31) {
            VibratorManager vm = (VibratorManager) ctx.getSystemService(Context.VIBRATOR_MANAGER_SERVICE);
            v = vm != null ? vm.getDefaultVibrator() : null;
        } else {
            v = (Vibrator) ctx.getSystemService(Context.VIBRATOR_SERVICE);
        }
        if (v == null || !v.hasVibrator()) return;
        try {
            if (Build.VERSION.SDK_INT >= 33) {
                v.vibrate(
                    VibrationEffect.createWaveform(VIBRATION, -1),
                    VibrationAttributes.createForUsage(VibrationAttributes.USAGE_ALARM)
                );
            } else if (Build.VERSION.SDK_INT >= 26) {
                v.vibrate(VibrationEffect.createWaveform(VIBRATION, -1), attrs(AudioAttributes.USAGE_ALARM));
            } else {
                v.vibrate(VIBRATION, -1, attrs(AudioAttributes.USAGE_ALARM));
            }
        } catch (RuntimeException ignored) {
            // SecurityException without VIBRATE, or a vendor vibrator bug: the notification still shows.
        }
    }

    // =========================================================================================
    // Alarm
    // =========================================================================================

    /** Arms the end-of-rest alarm. Returns true if it is exact. */
    private static boolean scheduleAlarm(Context ctx, State s) {
        AlarmManager am = ContextCompat.getSystemService(ctx, AlarmManager.class);
        if (am == null) return false;
        Intent i = new Intent(ctx, RestTimerReceiver.class).setAction(ACTION_ALARM).putExtra(EXTRA_SESSION, s.sessionId);
        PendingIntent pi = PendingIntent.getBroadcast(
            ctx,
            REQ_ALARM,
            i,
            PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT
        );
        if (AlarmManagerCompat.canScheduleExactAlarms(am)) {
            try {
                AlarmManagerCompat.setExactAndAllowWhileIdle(am, AlarmManager.RTC_WAKEUP, s.endsAt, pi);
                return true;
            } catch (SecurityException revokedMeanwhile) {
                // fall through to the inexact alarm
            }
        }
        // No "Alarms & reminders" access: never fires early, may fire late. The chronometer still
        // shows the true remaining time (and overtime as "−0:12") until it does.
        AlarmManagerCompat.setAndAllowWhileIdle(am, AlarmManager.RTC_WAKEUP, s.endsAt, pi);
        return false;
    }

    private static void cancelAlarm(Context ctx) {
        AlarmManager am = ContextCompat.getSystemService(ctx, AlarmManager.class);
        Intent i = new Intent(ctx, RestTimerReceiver.class).setAction(ACTION_ALARM);
        PendingIntent pi = PendingIntent.getBroadcast(
            ctx,
            REQ_ALARM,
            i,
            PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_NO_CREATE
        );
        if (pi != null) {
            if (am != null) am.cancel(pi);
            pi.cancel();
        }
    }

    // =========================================================================================
    // Small helpers
    // =========================================================================================

    private static PendingIntent broadcast(Context ctx, String action, int requestCode, long sessionId) {
        Intent i = new Intent(ctx, RestTimerReceiver.class).setAction(action).putExtra(EXTRA_SESSION, sessionId);
        return PendingIntent.getBroadcast(
            ctx,
            requestCode,
            i,
            PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT
        );
    }

    private static PendingIntent openApp(Context ctx, int requestCode) {
        Intent i = new Intent(ctx, MainActivity.class)
            .setAction(Intent.ACTION_MAIN)
            .addCategory(Intent.CATEGORY_LAUNCHER)
            .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK | Intent.FLAG_ACTIVITY_RESET_TASK_IF_NEEDED);
        return PendingIntent.getActivity(
            ctx,
            requestCode,
            i,
            PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT
        );
    }

    static boolean canPost(Context ctx) {
        if (
            Build.VERSION.SDK_INT >= 33 &&
            ContextCompat.checkSelfPermission(ctx, Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) {
            return false;
        }
        return NotificationManagerCompat.from(ctx).areNotificationsEnabled();
    }

    @SuppressLint("MissingPermission") // checked by canPost()
    private static void post(Context ctx, int id, Notification n) {
        if (!canPost(ctx)) return; // graceful degradation: state + alarm still work, JS is told
        try {
            NotificationManagerCompat.from(ctx).notify(id, n);
        } catch (SecurityException ignored) {
            // permission revoked between the check and the call
        }
    }

    static String normalizeMode(@Nullable String mode) {
        if (MODE_ALARM.equals(mode) || MODE_VIBRATE.equals(mode)) return mode;
        return MODE_STANDARD;
    }

    private static String clock(int seconds) {
        int s = Math.max(0, seconds);
        return String.format(Locale.US, "%d:%02d", s / 60, s % 60);
    }

    @NonNull
    private static String or(@Nullable String value, @NonNull String fallback) {
        return value != null && !value.isEmpty() ? value : fallback;
    }

    @Nullable
    private static String optStr(JSONObject o, String key, @Nullable String fallback) {
        Object v = o.opt(key);
        return v instanceof String && !((String) v).isEmpty() ? (String) v : fallback;
    }
}
```

### 4.5 `RestTimerPlugin.java`

```java
package app.forma.training;

import android.Manifest;
import android.content.ActivityNotFoundException;
import android.content.Context;
import android.content.Intent;
import android.net.Uri;
import android.os.Build;
import android.os.PowerManager;
import android.provider.Settings;
import androidx.activity.result.ActivityResult;
import androidx.annotation.Nullable;
import androidx.core.app.NotificationManagerCompat;
import com.getcapacitor.JSObject;
import com.getcapacitor.PermissionState;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.ActivityCallback;
import com.getcapacitor.annotation.CapacitorPlugin;
import com.getcapacitor.annotation.Permission;
import com.getcapacitor.annotation.PermissionCallback;
import java.lang.ref.WeakReference;
import org.json.JSONObject;

/**
 * JS bridge for the rest timer. Registered in MainActivity; JS: registerPlugin('RestTimer').
 *
 * <p>JS owns the timer while the app is open and pushes every change (start / update / stop).
 * Native owns it while the app is backgrounded or dead (notification buttons, end alarm) and
 * reports back through the "action" event and getState().
 */
@CapacitorPlugin(
    name = "RestTimer",
    permissions = { @Permission(strings = { Manifest.permission.POST_NOTIFICATIONS }, alias = RestTimerPlugin.NOTIFICATIONS) }
)
public class RestTimerPlugin extends Plugin {

    static final String NOTIFICATIONS = "notifications";
    /** Settings.ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS (API 36), as a literal. */
    private static final String ACTION_PROMOTION_SETTINGS = "android.settings.APP_NOTIFICATION_PROMOTION_SETTINGS";

    @Nullable
    private static volatile WeakReference<RestTimerPlugin> instance;

    private static volatile boolean appVisible;

    // ---- lifecycle ---------------------------------------------------------------------------

    @Override
    public void load() {
        instance = new WeakReference<>(this);
    }

    @Override
    protected void handleOnResume() {
        appVisible = true;
    }

    @Override
    protected void handleOnPause() {
        appVisible = false;
    }

    @Override
    protected void handleOnDestroy() {
        appVisible = false;
        WeakReference<RestTimerPlugin> ref = instance;
        if (ref != null && ref.get() == this) instance = null;
    }

    static boolean isAppVisible() {
        return appVisible;
    }

    /** Forwards a native-originated change to JS if the bridge is alive (main thread). */
    static void emitAction(String action, RestTimerNotifications.State state, Context ctx) {
        WeakReference<RestTimerPlugin> ref = instance;
        RestTimerPlugin plugin = ref != null ? ref.get() : null;
        if (plugin == null) return; // app process started just for the receiver: JS reconciles via getState()
        JSObject data = new JSObject();
        data.put("action", action);
        data.put("state", state.toJs(ctx));
        plugin.notifyListeners("action", data);
    }

    // ---- timer -------------------------------------------------------------------------------

    @PluginMethod
    public void start(PluginCall call) {
        RestTimerNotifications.Patch p = readPatch(call);
        if (p.endsAt == null || p.endsAt <= System.currentTimeMillis()) {
            call.reject("endsAt must be a future epoch-ms timestamp", "INVALID_ARGUMENT");
            return;
        }
        if (p.totalSec == null || p.totalSec <= 0) {
            call.reject("totalSec must be > 0", "INVALID_ARGUMENT");
            return;
        }
        if (p.title == null || p.title.trim().isEmpty()) {
            call.reject("title is required", "INVALID_ARGUMENT");
            return;
        }
        if (p.body == null) p.body = "";
        p.pausedSet = false;
        call.resolve(RestTimerNotifications.start(getContext(), p).toJs(getContext()));
    }

    @PluginMethod
    public void update(PluginCall call) {
        RestTimerNotifications.Patch p = readPatch(call);
        boolean resuming = p.pausedSet && (p.pausedLeftSec == null || p.pausedLeftSec <= 0);
        if (resuming && p.endsAt == null) {
            call.reject("endsAt is required when pausedLeftSec is null (resume)", "INVALID_ARGUMENT");
            return;
        }
        call.resolve(RestTimerNotifications.update(getContext(), p).toJs(getContext()));
    }

    @PluginMethod
    public void stop(PluginCall call) {
        boolean finished = Boolean.TRUE.equals(call.getBoolean("finished", false));
        boolean clearFinished = Boolean.TRUE.equals(call.getBoolean("clearFinished", false));
        call.resolve(RestTimerNotifications.stop(getContext(), finished, clearFinished).toJs(getContext()));
    }

    @PluginMethod
    public void getState(PluginCall call) {
        call.resolve(RestTimerNotifications.snapshot(getContext()).toJs(getContext()));
    }

    // ---- permissions & settings --------------------------------------------------------------

    @Override
    @PluginMethod
    public void checkPermissions(PluginCall call) {
        call.resolve(permissionStatus());
    }

    @Override
    @PluginMethod
    public void requestPermissions(PluginCall call) {
        if (Build.VERSION.SDK_INT >= 33 && getPermissionState(NOTIFICATIONS) != PermissionState.GRANTED) {
            requestPermissionForAlias(NOTIFICATIONS, call, "onNotificationPermission");
        } else {
            call.resolve(permissionStatus()); // < 33: install-time; the user can only toggle it in Settings
        }
    }

    @PermissionCallback
    private void onNotificationPermission(PluginCall call) {
        if (call != null) call.resolve(permissionStatus());
    }

    @PluginMethod
    public void openExactAlarmSettings(PluginCall call) {
        if (Build.VERSION.SDK_INT < 31 || RestTimerNotifications.canScheduleExact(getContext())) {
            call.resolve(permissionStatus());
            return;
        }
        Uri pkg = Uri.parse("package:" + getContext().getPackageName());
        launchSettings(call, new Intent(Settings.ACTION_REQUEST_SCHEDULE_EXACT_ALARM, pkg));
    }

    /** options.promoted = true opens the Live Updates toggle (Android 16+) when available. */
    @PluginMethod
    public void openNotificationSettings(PluginCall call) {
        String pkg = getContext().getPackageName();
        Intent i;
        if (Boolean.TRUE.equals(call.getBoolean("promoted", false)) && Build.VERSION.SDK_INT >= 36) {
            i = new Intent(ACTION_PROMOTION_SETTINGS).putExtra(Settings.EXTRA_APP_PACKAGE, pkg);
        } else if (Build.VERSION.SDK_INT >= 26) {
            i = new Intent(Settings.ACTION_APP_NOTIFICATION_SETTINGS).putExtra(Settings.EXTRA_APP_PACKAGE, pkg);
        } else {
            i = new Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS, Uri.parse("package:" + pkg));
        }
        launchSettings(call, i);
    }

    /** Opens the system "battery optimization" list (no special permission needed). */
    @PluginMethod
    public void openBatterySettings(PluginCall call) {
        launchSettings(call, new Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS));
    }

    @ActivityCallback
    private void onSettingsResult(PluginCall call, ActivityResult result) {
        // The user may have granted "Alarms & reminders": upgrade a running rest to an exact alarm.
        RestTimerNotifications.rescheduleIfRunning(getContext());
        if (call != null) call.resolve(permissionStatus());
    }

    private void launchSettings(PluginCall call, Intent intent) {
        try {
            startActivityForResult(call, intent, "onSettingsResult");
        } catch (ActivityNotFoundException e) {
            try {
                Uri pkg = Uri.parse("package:" + getContext().getPackageName());
                startActivityForResult(call, new Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS, pkg), "onSettingsResult");
            } catch (ActivityNotFoundException e2) {
                call.reject("No settings screen available", "UNAVAILABLE");
            }
        }
    }

    private JSObject permissionStatus() {
        Context ctx = getContext();
        NotificationManagerCompat nmc = NotificationManagerCompat.from(ctx);
        String notifications;
        if (Build.VERSION.SDK_INT >= 33) {
            PermissionState st = getPermissionState(NOTIFICATIONS);
            notifications = st != null ? st.toString() : PermissionState.PROMPT.toString();
            if (st == PermissionState.GRANTED && !nmc.areNotificationsEnabled()) notifications = "denied";
        } else {
            notifications = nmc.areNotificationsEnabled() ? "granted" : "denied";
        }
        String promoted = Build.VERSION.SDK_INT >= 36 ? (nmc.canPostPromotedNotifications() ? "granted" : "denied") : "unavailable";
        PowerManager pm = (PowerManager) ctx.getSystemService(Context.POWER_SERVICE);
        boolean unrestricted = pm != null && pm.isIgnoringBatteryOptimizations(ctx.getPackageName());

        JSObject r = new JSObject();
        r.put("notifications", notifications);
        r.put("exactAlarm", RestTimerNotifications.canScheduleExact(ctx) ? "granted" : "denied");
        r.put("promoted", promoted);
        r.put("batteryUnrestricted", unrestricted);
        return r;
    }

    // ---- argument parsing --------------------------------------------------------------------

    private static RestTimerNotifications.Patch readPatch(PluginCall call) {
        JSObject d = call.getData();
        RestTimerNotifications.Patch p = new RestTimerNotifications.Patch();
        p.endsAt = num(d, "endsAt");
        Long total = num(d, "totalSec");
        p.totalSec = total != null ? (int) (long) total : null;
        p.title = call.getString("title");
        p.body = call.getString("body");
        p.alertMode = call.getString("alertMode");
        Long step = num(d, "stepSec");
        p.stepSec = step != null ? (int) (long) step : null;
        if (d.has("pausedLeftSec")) {
            p.pausedSet = true;
            Long paused = num(d, "pausedLeftSec"); // JSON null -> resume
            p.pausedLeftSec = paused != null ? (int) (long) paused : null;
        }
        Object strings = d.opt("strings");
        p.strings = strings instanceof JSONObject ? (JSONObject) strings : null;
        return p;
    }

    /**
     * PluginCall.getLong() only accepts values that org.json parsed as Long; Date.now() fits that,
     * but a fractional value (e.g. performance-derived) arrives as Double. Accept any Number.
     */
    @Nullable
    private static Long num(JSONObject d, String key) {
        Object v = d.opt(key);
        if (!(v instanceof Number)) return null;
        return Math.round(((Number) v).doubleValue());
    }
}
```

### 4.6 `RestTimerReceiver.java`

```java
package app.forma.training;

import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;

/**
 * Receives the end-of-rest alarm and the notification buttons (−15s / +15s / Skip / swipe-away).
 * Declared android:exported="false": only this app's PendingIntents and the system reach it.
 * Works when the app process is dead (state lives in SharedPreferences).
 */
public class RestTimerReceiver extends BroadcastReceiver {

    @Override
    public void onReceive(Context context, Intent intent) {
        String action = intent != null ? intent.getAction() : null;
        if (action == null) return;
        Context app = context.getApplicationContext();
        long session = intent.getLongExtra(RestTimerNotifications.EXTRA_SESSION, -1L);
        switch (action) {
            case RestTimerNotifications.ACTION_ALARM:
                RestTimerNotifications.onAlarm(app, session);
                break;
            case RestTimerNotifications.ACTION_MINUS:
                RestTimerNotifications.adjust(app, session, -1);
                break;
            case RestTimerNotifications.ACTION_PLUS:
                RestTimerNotifications.adjust(app, session, +1);
                break;
            case RestTimerNotifications.ACTION_SKIP:
                RestTimerNotifications.skip(app, session);
                break;
            case RestTimerNotifications.ACTION_DISMISSED:
                RestTimerNotifications.onDismissed(app, session);
                break;
            case RestTimerNotifications.ACTION_EXACT_ALARM_PERMISSION_CHANGED:
                // User granted "Alarms & reminders" (API 31+): upgrade a running rest to an exact alarm.
                RestTimerNotifications.rescheduleIfRunning(app);
                break;
            default:
                break;
        }
    }
}
```

### 4.7 `res/drawable/ic_stat_forma.xml` (24dp, monochrome dumbbell)

Rendered and checked at 24 px and 72 px: a solid dumbbell with stepped plates. The system tints status-bar icons, so only alpha matters.

```xml
<?xml version="1.0" encoding="utf-8"?>
<!-- Status-bar icon: white-on-transparent dumbbell. The system tints it; only alpha matters. -->
<vector xmlns:android="http://schemas.android.com/apk/res/android"
    android:width="24dp"
    android:height="24dp"
    android:viewportWidth="24"
    android:viewportHeight="24">
    <!-- outer plates -->
    <path
        android:fillColor="#FFFFFFFF"
        android:pathData="M2.5,9.25q0,-0.75 0.75,-0.75h1.5v7h-1.5q-0.75,0 -0.75,-0.75z" />
    <path
        android:fillColor="#FFFFFFFF"
        android:pathData="M19.25,8.5h1.5q0.75,0 0.75,0.75v5.5q0,0.75 -0.75,0.75h-1.5z" />
    <!-- inner plates -->
    <path
        android:fillColor="#FFFFFFFF"
        android:pathData="M4.75,6.75q0,-0.75 0.75,-0.75h1q0.75,0 0.75,0.75v10.5q0,0.75 -0.75,0.75h-1q-0.75,0 -0.75,-0.75z" />
    <path
        android:fillColor="#FFFFFFFF"
        android:pathData="M16.75,6.75q0,-0.75 0.75,-0.75h1q0.75,0 0.75,0.75v10.5q0,0.75 -0.75,0.75h-1q-0.75,0 -0.75,-0.75z" />
    <!-- bar -->
    <path
        android:fillColor="#FFFFFFFF"
        android:pathData="M7.25,11h9.5v2h-9.5z" />
</vector>
```

### 4.8 Optional short sound: `scripts/gen-rest-sound.py` → `res/raw/rest_done.wav`

Run `python3 scripts/gen-rest-sound.py android/app/src/main/res/raw/rest_done.wav` once and commit the WAV (~30 KB, 0.69 s, three rising beeps). The code finds it at runtime with `getIdentifier`, so the build works with or without it.
- **Generate it before the first install that creates the channels**, because channel sounds are frozen at creation.
- If `shrinkResources` is ever enabled, add `res/raw/keep.xml` with `tools:keep="@raw/rest_done"`.

```python
"""Writes android/app/src/main/res/raw/rest_done.wav: three short rising beeps (~0.75 s, 16-bit mono 22.05 kHz)."""
import math
import struct
import sys
import wave

RATE = 22050
out = sys.argv[1] if len(sys.argv) > 1 else "rest_done.wav"
samples = []

def tone(freq, ms, vol=0.55):
    n = int(RATE * ms / 1000)
    fade = int(RATE * 0.008)  # 8 ms ramps: no clicks
    for i in range(n):
        env = min(1.0, i / fade, (n - 1 - i) / fade)
        s = math.sin(2 * math.pi * freq * i / RATE) + 0.25 * math.sin(4 * math.pi * freq * i / RATE)
        samples.append(int(32767 * vol * env * s / 1.25))

def silence(ms):
    samples.extend([0] * int(RATE * ms / 1000))

for f in (880, 880, 1318.5):  # A5, A5, E6
    tone(f, 140)
    silence(90)

with wave.open(out, "wb") as w:
    w.setnchannels(1)
    w.setsampwidth(2)
    w.setframerate(RATE)
    w.writeframes(b"".join(struct.pack("<h", s) for s in samples))
print(out, len(samples) / RATE, "s")
```

### 4.9 `src/native/restTimer.ts` (typed bridge + store sync)

```ts
/**
 * Bridge to the local Android plugin `RestTimer` (android/app/src/main/java/app/forma/training/RestTimerPlugin.java).
 *
 * Contract
 * - JS owns the timer while the app is open: every change of `useTimer` is pushed with start/update/stop.
 * - Native owns it while the app is backgrounded or dead: notification buttons (−15s/+15s/Skip) and the
 *   end alarm change native state, which is reported through the `action` event (bridge alive) and
 *   reconciled with getState() on startup and on every resume.
 * - The end cue: while the activity is visible the web UI plays it (store.finishedAt changes);
 *   otherwise the system notification (sound/vibration per alertMode) is the cue.
 */
import { App } from '@capacitor/app'
import { Capacitor, registerPlugin } from '@capacitor/core'
import type { PermissionState, PluginListenerHandle } from '@capacitor/core'
import { useTimer, type TimerState } from '../features/timer/timerStore'

// ───────────────────────────── Plugin interface ─────────────────────────────

/** standard: follows ringer mode · alarm: alarm volume, rings on silent · vibrate: vibration only, also on silent */
export type RestAlertMode = 'standard' | 'alarm' | 'vibrate'

/** Localized strings (the in-app language can differ from the system language). All optional. */
export interface RestTimerStrings {
  minus?: string // default "−15s"
  plus?: string // default "+15s"
  skip?: string // default "Skip"
  finishedTitle?: string // default "Rest over"
  finishedBody?: string // default: the countdown title
  channelCountdown?: string // system-settings names of the notification channels
  channelDone?: string
  channelDoneAlarm?: string
  channelDoneVibrate?: string
}

export interface RestTimerStartOptions {
  /** Absolute end time, epoch ms (Date.now() based). Must be in the future. */
  endsAt: number
  totalSec: number
  title: string
  body?: string
  alertMode?: RestAlertMode
  /** Seconds per −/+ button press. Default 15. */
  stepSec?: number
  strings?: RestTimerStrings
}

export interface RestTimerUpdateOptions {
  endsAt?: number
  totalSec?: number
  title?: string
  body?: string
  /** A number pauses with that many seconds left; `null` resumes (then `endsAt` is required). */
  pausedLeftSec?: number | null
  alertMode?: RestAlertMode
  stepSec?: number
  strings?: RestTimerStrings
}

export interface RestTimerStopOptions {
  /** The rest ended naturally (in-app ticker) rather than being cancelled. */
  finished?: boolean
  /** Also remove a "Rest over" notification that is still showing. */
  clearFinished?: boolean
}

export type RestTimerActionName = 'start' | 'update' | 'stop' | 'minus' | 'plus' | 'skip' | 'finished' | 'dismissed'

export interface RestTimerState {
  active: boolean
  running: boolean
  paused: boolean
  endsAt: number | null
  /** endsAt − now at the time of the call; negative when overdue. */
  remainingMs: number | null
  pausedLeftSec: number | null
  totalSec: number
  title: string
  body: string
  alertMode: RestAlertMode
  stepSec: number
  /** Increments on every native start(); identifies one rest. */
  sessionId: number
  /** Increments on every state change (JS- or native-originated). */
  version: number
  lastAction: RestTimerActionName | null
  lastActionSource: 'js' | 'native' | null
  lastActionAt: number | null
  finishedAt: number | null
  /** The user swiped the countdown away (Android 14+); it is not re-posted for this rest. */
  dismissed: boolean
  /** The end alarm is exact (false → may fire late; the countdown still shows the truth). */
  exactAlarm: boolean
  notificationsEnabled: boolean
}

export interface RestTimerPermissionStatus {
  notifications: PermissionState
  exactAlarm: 'granted' | 'denied'
  /** Android 16+ Live Updates (status-bar chip). */
  promoted: 'granted' | 'denied' | 'unavailable'
  /** Battery usage set to "Unrestricted" (helps on aggressive OEM ROMs). */
  batteryUnrestricted: boolean
}

export interface RestTimerActionEvent {
  action: RestTimerActionName
  state: RestTimerState
}

export interface RestTimerPlugin {
  start(options: RestTimerStartOptions): Promise<RestTimerState>
  update(options: RestTimerUpdateOptions): Promise<RestTimerState>
  stop(options?: RestTimerStopOptions): Promise<RestTimerState>
  getState(): Promise<RestTimerState>
  checkPermissions(): Promise<RestTimerPermissionStatus>
  /** Shows the Android 13+ notification prompt (no-op below 13). */
  requestPermissions(): Promise<RestTimerPermissionStatus>
  /** Opens "Alarms & reminders" for this app (Android 12+); resolves after the user returns. */
  openExactAlarmSettings(): Promise<RestTimerPermissionStatus>
  /** Opens the app's notification settings, or the Live Updates toggle with { promoted: true }. */
  openNotificationSettings(options?: { promoted?: boolean }): Promise<RestTimerPermissionStatus>
  /** Opens the system battery-optimization list. */
  openBatterySettings(): Promise<RestTimerPermissionStatus>
  addListener(eventName: 'action', listenerFunc: (event: RestTimerActionEvent) => void): Promise<PluginListenerHandle>
  removeAllListeners(): Promise<void>
}

export const RestTimer = registerPlugin<RestTimerPlugin>('RestTimer')

/** True only inside the Android app (the plugin has no web/iOS implementation). */
export const isRestTimerNative = (): boolean =>
  Capacitor.getPlatform() === 'android' && Capacitor.isPluginAvailable('RestTimer')

// ───────────────────────────── Store ⇄ native sync ─────────────────────────────

export interface RestTimerBridgeOptions {
  /** Notification title, e.g. "Rest · Bench press" (already localized). */
  title: (s: TimerState) => string
  /** Second line, e.g. "Next: set 3 · 80 kg × 8"; also called while paused. */
  body?: (s: TimerState) => string
  alertMode?: () => RestAlertMode
  strings?: () => RestTimerStrings
}

const SESSION_KEY = 'forma.restTimer.nativeSession'

const readSession = (): number | null => {
  try {
    const v = localStorage.getItem(SESSION_KEY)
    return v == null ? null : Number(v)
  } catch {
    return null
  }
}
const writeSession = (id: number) => {
  try {
    localStorage.setItem(SESSION_KEY, String(id))
  } catch {
    /* private mode etc.: reconciliation degrades to "JS wins" */
  }
}

const isActive = (s: Pick<TimerState, 'endsAt' | 'pausedLeftSec'>) => s.endsAt != null || s.pausedLeftSec != null
const keyOf = (s: TimerState) =>
  [s.endsAt ?? '', s.pausedLeftSec ?? '', s.totalSec, s.meta?.label ?? '', s.meta?.next ?? ''].join('|')

/**
 * Wires `useTimer` to the native plugin. Call once at app start (e.g. in main.tsx).
 * Returns a disposer. No-op outside the Android app.
 */
export function initRestTimerBridge(opts: RestTimerBridgeOptions): () => void {
  if (!isRestTimerNative()) return () => {}

  let knownSession = readSession()
  let lastVersion = 0
  let lastKey = keyOf(useTimer.getState())
  let adopting = false

  const note = (st: RestTimerState) => {
    if (st.version > lastVersion) lastVersion = st.version
    if (st.lastActionSource === 'js' && st.lastAction === 'start') {
      knownSession = st.sessionId
      writeSession(st.sessionId)
    }
  }
  const warn = (e: unknown) => console.warn('[RestTimer]', e)

  const common = (s: TimerState) => ({
    title: opts.title(s),
    body: opts.body?.(s) ?? '',
    alertMode: opts.alertMode?.(),
    strings: opts.strings?.(),
  })

  /** Push the store state to native. `prev` null = "native knows nothing about this rest". */
  const push = (s: TimerState, prev: TimerState | null) => {
    const key = keyOf(s)
    if (key === lastKey) return
    lastKey = key

    if (!isActive(s)) {
      const finished = s.finishedAt != null && s.finishedAt !== prev?.finishedAt
      RestTimer.stop({ finished }).then(note, warn)
      return
    }
    const isNewRest = prev == null || !isActive(prev) || s.meta !== prev.meta
    if (isNewRest) {
      // A paused rest is started as running, then paused (start() needs a future endsAt).
      const endsAt = s.endsAt ?? Date.now() + (s.pausedLeftSec ?? 1) * 1000
      if (endsAt <= Date.now() + 250) return // already over; the in-app ticker will finish it
      RestTimer.start({ endsAt, totalSec: s.totalSec, ...common(s) })
        .then((st) => {
          note(st)
          if (s.pausedLeftSec != null) return RestTimer.update({ pausedLeftSec: s.pausedLeftSec }).then(note)
        })
        .catch(warn)
      return
    }
    const patch: RestTimerUpdateOptions =
      s.pausedLeftSec != null
        ? { pausedLeftSec: s.pausedLeftSec, totalSec: s.totalSec, ...common(s) }
        : { endsAt: s.endsAt ?? undefined, pausedLeftSec: null, totalSec: s.totalSec, ...common(s) }
    RestTimer.update(patch).then(note, warn)
  }

  /** Apply a native-originated change (notification button, end alarm) to the store. */
  const adopt = (n: RestTimerState) => {
    if (n.version <= lastVersion) return
    lastVersion = n.version
    if (n.lastActionSource !== 'native' || n.sessionId !== knownSession) return
    const cur = useTimer.getState()
    adopting = true
    try {
      if (n.active) {
        useTimer.setState(
          n.paused
            ? { endsAt: null, pausedLeftSec: n.pausedLeftSec, totalSec: n.totalSec }
            : { endsAt: n.endsAt, pausedLeftSec: null, totalSec: n.totalSec },
        )
      } else if (isActive(cur)) {
        useTimer.setState(
          n.lastAction === 'finished'
            ? // keep the native finish time so the UI can skip a stale in-app cue
              { endsAt: null, pausedLeftSec: null, finishedAt: n.finishedAt ?? Date.now() }
            : { endsAt: null, pausedLeftSec: null, meta: null }, // minus-past-zero / skip
        )
      }
    } finally {
      lastKey = keyOf(useTimer.getState())
      adopting = false
    }
  }

  const reconcile = async () => {
    try {
      const n = await RestTimer.getState()
      adopt(n)
      const s = useTimer.getState()
      const nativeHasIt = n.active && n.sessionId === knownSession
      if (isActive(s) && !nativeHasIt) {
        lastKey = ''
        push(s, null) // e.g. after a reboot or a force-stop: re-arm the notification + alarm
      } else if (!isActive(s) && nativeHasIt) {
        lastKey = keyOf(s)
        RestTimer.stop().then(note, warn)
      } else if (isActive(s) && (n.endsAt !== s.endsAt || n.pausedLeftSec !== s.pausedLeftSec)) {
        lastKey = ''
        push(s, s) // same rest, values drifted: update
      }
    } catch (e) {
      warn(e)
    }
  }

  const unsubscribe = useTimer.subscribe((s, prev) => {
    if (!adopting) push(s, prev)
  })
  const handles = [
    RestTimer.addListener('action', ({ state }) => adopt(state)),
    App.addListener('resume', () => void reconcile()),
  ]
  void reconcile()

  return () => {
    unsubscribe()
    handles.forEach((h) => h.then((x) => x.remove()).catch(warn))
  }
}

/**
 * Ask for what the rest timer needs, in context (call from the first "start rest" tap, not at launch).
 * Returns the final status; the UI decides whether to offer openExactAlarmSettings().
 */
export async function ensureRestTimerPermissions(): Promise<RestTimerPermissionStatus | null> {
  if (!isRestTimerNative()) return null
  const st = await RestTimer.checkPermissions()
  if (st.notifications === 'prompt' || st.notifications === 'prompt-with-rationale') {
    return RestTimer.requestPermissions()
  }
  return st
}
```

### 4.10 Wiring (example for `main.tsx` and the timer UI)

```ts
import { initRestTimerBridge, ensureRestTimerPermissions, RestTimer } from './native/restTimer'

initRestTimerBridge({
  title: (s) => t('rest.notifTitle', { exercise: s.meta?.label ?? '' }), // "מנוחה · לחיצת חזה"
  body: (s) => (s.pausedLeftSec != null ? t('rest.paused') : s.meta?.next ?? ''),
  alertMode: () => settings.restAlertMode, // 'standard' | 'alarm' | 'vibrate'
  strings: () => ({
    minus: t('rest.minus15'), plus: t('rest.plus15'), skip: t('rest.skip'),
    finishedTitle: t('rest.overTitle'), finishedBody: t('rest.overBody'),
    channelCountdown: t('rest.chCountdown'), channelDone: t('rest.chDone'),
    channelDoneAlarm: t('rest.chDoneAlarm'), channelDoneVibrate: t('rest.chDoneVibrate'),
  }),
})

// On the first "start rest" tap (in context, not at launch):
const st = await ensureRestTimerPermissions()
if (st?.exactAlarm === 'denied' && !alreadyAsked) showExactAlarmSheet(() => RestTimer.openExactAlarmSettings())

// In-app cue (foreground): react to finishedAt changes that are fresh, so a
// native-adopted finish from minutes ago doesn't beep again on resume.
useTimer.subscribe((s, p) => {
  if (s.finishedAt && s.finishedAt !== p.finishedAt && Date.now() - s.finishedAt < 3000) playRestOverCue()
})
```

### 4.11 Optional: sideload and Play builds from one codebase (product flavors)

```groovy
// android/app/build.gradle
android {
    flavorDimensions = ["dist"]
    productFlavors {
        sideload { dimension "dist" }
        play { dimension "dist" }
    }
}
```

```xml
<!-- android/app/src/play/AndroidManifest.xml (flavor manifest outranks main) -->
<manifest xmlns:android="http://schemas.android.com/apk/res/android"
    xmlns:tools="http://schemas.android.com/tools">
    <uses-permission android:name="android.permission.USE_EXACT_ALARM" tools:node="remove" />
    <uses-permission android:name="android.permission.SCHEDULE_EXACT_ALARM" tools:node="replace" />
</manifest>
```

With flavors, the workflow tasks become `assembleSideloadDebug` / `assemblePlayRelease` and the APK paths gain a flavor folder.

### 4.12 `.github/workflows/forma-android.yml` (repo root)

- **JDK 21:** AGP 8.13 itself runs on JDK 17+, but `android/app/capacitor.build.gradle` (generated by Capacitor 8) sets `sourceCompatibility/targetCompatibility = JavaVersion.VERSION_21`, so the JDK must be 21.
- **Action majors:** checked to exist and run on node24. Newer majors (checkout@v7, setup-node@v7, setup-java@v6, upload-artifact@v7) also exist and are drop-in.
- **Release signing:** the `android.injected.signing.*` properties are the ones Android Studio uses. If a future AGP rejects them, switch to a `signingConfigs.release` block that reads the same values from env vars.

```yaml
# .github/workflows/forma-android.yml  (repo root)
# Builds the Forma Capacitor app in workout-app/ into an APK.
# - Always: debug APK (artifact "forma-debug-<run>").
# - If the four ANDROID_* secrets exist: also a signed release APK (artifact "forma-release-<run>").
name: Forma Android APK

on:
  push:
    branches: [main]
    paths:
      - 'workout-app/**'
      - '.github/workflows/forma-android.yml'
  pull_request:
    paths:
      - 'workout-app/**'
      - '.github/workflows/forma-android.yml'
  workflow_dispatch:

permissions:
  contents: read

concurrency:
  group: forma-android-${{ github.ref }}
  cancel-in-progress: true

defaults:
  run:
    working-directory: workout-app

jobs:
  apk:
    runs-on: ubuntu-24.04 # ships the Android SDK + accepted licenses; AGP fetches missing platforms
    timeout-minutes: 30
    env:
      HAS_SIGNING: ${{ secrets.ANDROID_KEYSTORE_BASE64 != '' }}
    steps:
      - uses: actions/checkout@v6

      - uses: actions/setup-node@v6
        with:
          node-version: 22
          cache: npm
          cache-dependency-path: workout-app/package-lock.json

      # AGP 8.13 runs on JDK 17+, but capacitor.build.gradle compiles with
      # sourceCompatibility/targetCompatibility = Java 21 (Capacitor 8), so use JDK 21.
      - uses: actions/setup-java@v5
        with:
          distribution: temurin
          java-version: '21'
          cache: gradle
          cache-dependency-path: |
            workout-app/android/*.gradle*
            workout-app/android/app/*.gradle*
            workout-app/android/gradle/wrapper/gradle-wrapper.properties

      - name: Install dependencies
        run: npm ci

      - name: Build web app
        run: npm run build

      - name: Sync Capacitor Android project
        run: npx cap sync android

      - name: Build debug APK
        working-directory: workout-app/android
        run: |
          chmod +x gradlew
          ./gradlew --no-daemon --stacktrace assembleDebug

      - name: Upload debug APK
        uses: actions/upload-artifact@v6
        with:
          name: forma-debug-${{ github.run_number }}
          path: workout-app/android/app/build/outputs/apk/debug/*.apk
          if-no-files-found: error
          retention-days: 14

      # ---- optional release signing ------------------------------------------------------
      # Secrets: ANDROID_KEYSTORE_BASE64 (base64 -w0 release.jks), ANDROID_KEYSTORE_PASSWORD,
      #          ANDROID_KEY_ALIAS, ANDROID_KEY_PASSWORD. Not available to fork PRs (step skipped).
      - name: Decode release keystore
        if: env.HAS_SIGNING == 'true'
        env:
          ANDROID_KEYSTORE_BASE64: ${{ secrets.ANDROID_KEYSTORE_BASE64 }}
        run: echo "$ANDROID_KEYSTORE_BASE64" | base64 --decode > "$RUNNER_TEMP/forma-release.jks"

      - name: Build signed release APK
        if: env.HAS_SIGNING == 'true'
        working-directory: workout-app/android
        env:
          KS_PASSWORD: ${{ secrets.ANDROID_KEYSTORE_PASSWORD }}
          KEY_ALIAS: ${{ secrets.ANDROID_KEY_ALIAS }}
          KEY_PASSWORD: ${{ secrets.ANDROID_KEY_PASSWORD }}
        # android.injected.signing.* = the properties Android Studio passes for "Generate signed APK";
        # they sign assembleRelease without changing app/build.gradle.
        run: >-
          ./gradlew --no-daemon --stacktrace assembleRelease
          -Pandroid.injected.signing.store.file="$RUNNER_TEMP/forma-release.jks"
          -Pandroid.injected.signing.store.password="$KS_PASSWORD"
          -Pandroid.injected.signing.key.alias="$KEY_ALIAS"
          -Pandroid.injected.signing.key.password="$KEY_PASSWORD"

      - name: Upload release APK
        if: env.HAS_SIGNING == 'true'
        uses: actions/upload-artifact@v6
        with:
          name: forma-release-${{ github.run_number }}
          path: workout-app/android/app/build/outputs/apk/release/*.apk
          if-no-files-found: error
          retention-days: 30

      - name: Remove keystore
        if: always() && env.HAS_SIGNING == 'true'
        run: rm -f "$RUNNER_TEMP/forma-release.jks"
```

Create the secrets with `base64 -w0 release.jks` and store it as `ANDROID_KEYSTORE_BASE64`, plus `ANDROID_KEYSTORE_PASSWORD`, `ANDROID_KEY_ALIAS` and `ANDROID_KEY_PASSWORD`. Keep the keystore out of git: the repo is public, so artifacts of a public repo are downloadable by anyone signed in.

---

## 5. Behaviour summary (what the user sees)

| Moment | Android 13–15 | Android 16 (36.1+ builds, e.g. Pixel QPR2+) |
|---|---|---|
| Rest starts | Silent notification "Rest · Bench press / Next: set 3…" with a ticking `1:29` and −15s / +15s / Skip. Visible on the lock screen. | Same, promoted to the top of the shade, expanded, plus a **status-bar chip with the ticking timer** (if the user didn't turn Live Updates off for Forma). |
| Tap ±15s / Skip with the app closed | Updated instantly by the receiver. The app sees it on the next open. | Same, and the chip follows. |
| Rest ends, app in background or locked | Countdown disappears. "Rest over" heads-up with sound/vibration per `alertMode`. | Same. |
| Rest ends, app on screen | No system alert. The in-app cue plays. | Same. |
| No exact-alarm access (Play build, 14+, not granted) | Countdown shows overtime ("−0:20") until the inexact alarm fires (never early). | Same; the chip falls back to the icon once the chronometer is negative. |
| Notifications denied | In-app timer only. JS gets `notificationsEnabled:false` and shows a hint. | Same. |

---

## 6. Device test plan

1. **Basic:** start a 60 s rest, press Home, then lock. Check the countdown in the shade and on the lock screen. At 0 there is one heads-up "Rest over" with sound and vibration, and the countdown is gone.
2. **Buttons with the process dead:** start a rest, background the app, run `adb shell am kill app.forma.training`, then tap +15s in the shade. The countdown jumps by +15 s. Open the app: the store shows the new time (adopted via `getState()`).
3. **Doze:** start a 2-min rest, then `adb shell dumpsys deviceidle force-idle`. The alert fires on time. Then `adb shell dumpsys deviceidle unforce`. Inspect the alarm with `adb shell dumpsys alarm | grep -A3 app.forma.training`.
4. **Exact alarm denied** (Play variant only): `adb shell appops set app.forma.training SCHEDULE_EXACT_ALARM deny`. Start a rest, confirm `getState().exactAlarm === false`, and measure the lateness.
5. **Notifications denied:** `adb shell pm revoke app.forma.training android.permission.POST_NOTIFICATIONS`. The timer still works in-app and the hint is shown. Re-request in context.
6. **Ringer modes / DND per `alertMode`:** use `adb shell cmd notification set_dnd priority|alarms|none|off` and the ringer via Quick Settings, and compare with the table in §2.7.
7. **Live Updates** (Android 16 QPR2+): `adb shell dumpsys notification --noredact | grep -B2 -A12 "app.forma.training"`. Expect the flags to include `PROMOTED_ONGOING` (0x40000) and the chip to tick. Toggle "Live updates" off for Forma and confirm `checkPermissions().promoted === 'denied'`.
8. **Swipe-away** (14+): swipe the countdown away. The alert still fires at the end, and a later JS `update()` doesn't re-post it for that rest.
9. **Force-stop / reboot mid-rest:** reopen the app. An overdue rest becomes finished with no stale alert; a still-running rest is re-armed.
10. **Pause / resume** from the app: the notification shows the static time and the chip shows `m:ss`. The alarm is cancelled on pause and re-armed on resume.
11. **First rest on a fresh install (13+):** start a rest and tap Allow on the prompt. The countdown appears at once, with its buttons.
12. **Long pause (8-14):** pause a 90 s rest at 0:30 and stay paused for 12+ minutes. The paused countdown stays, and comes back running on resume.
13. **Settings mid-rest:** start a rest, switch Sound off (or the app language) in Settings, then background the app. The end alert and the notification text follow the new setting.
14. **Lint:** run `./gradlew :app:lintDebug` once.

## 7. Open risks / not verified here

- **No AGP build or device run in this sandbox:** Google Maven (dl.google.com) is blocked. The compile check used the API-36 framework jar + stubs generated from the androidx.core 1.17.0 API file + Capacitor 8.3.7 sources, so signatures, types and imports are verified, but resource linking (`R.drawable.ic_stat_forma`) and lint are not.
- **Unreachable sources:**
  - The Play policy page for `USE_EXACT_ALARM` (support.google.com) could not be fetched. The sideload/Play split above is based on the developer.android.com wording.
  - capacitorjs.com and developer.chrome.com were also blocked. Capacitor facts were taken from the installed sources and the capacitor-docs repo; the Chrome throttling numbers are from prior knowledge.
- **OEM variance:** Live Update eligibility can have extra OEM criteria, and some ROMs kill alarms. Mitigate with the battery tip.
- **The in-app cue is the lead's job.** While the activity is visible (resumed, until `onStop`), native intentionally doesn't post the system alert.

## 8. Sources

- Live Updates: https://developer.android.com/develop/ui/views/notifications/live-update
- androidx.core releases: https://developer.android.com/jetpack/androidx/releases/core · API file used for the stubs: https://raw.githubusercontent.com/androidx/androidx/androidx-main/core/core/api/1.17.0-beta01.txt · compat sources (`NotificationCompat.java`, `NotificationCompatBuilder.java`, `NotificationManagerCompat.java`) under https://github.com/androidx/androidx/tree/androidx-main/core/core/src/main/java/androidx/core/app
- `NotificationCompat.Builder`: https://developer.android.com/reference/androidx/core/app/NotificationCompat.Builder · `Notification.Builder` (setShortCriticalText API 36; setRequestPromotedOngoing 36.1): https://developer.android.com/reference/android/app/Notification.Builder · `Notification` (CATEGORY_ALARM "alarm or timer"; EXTRA_REQUEST_PROMOTED_ONGOING 36.1): https://developer.android.com/reference/android/app/Notification
- `NotificationManager` (canPostPromotedNotifications API 36, interruption filters, getNotificationPolicy): https://developer.android.com/reference/android/app/NotificationManager · `Settings` (ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS API 36, ACTION_REQUEST_SCHEDULE_EXACT_ALARM): https://developer.android.com/reference/android/provider/Settings · `Manifest.permission` (USE_EXACT_ALARM, SCHEDULE_EXACT_ALARM, POST_PROMOTED_NOTIFICATIONS 36.1): https://developer.android.com/reference/android/Manifest.permission
- Alarms guide: https://developer.android.com/develop/background-work/services/alarms · AlarmManager reference: https://developer.android.com/reference/android/app/AlarmManager · Android 14 exact-alarm change: https://developer.android.com/about/versions/14/changes/schedule-exact-alarms · Android 14 behavior changes (FSI, implicit intents): https://developer.android.com/about/versions/14/behavior-changes-14
- FGS types: https://developer.android.com/develop/background-work/services/fgs/service-types · Notification permission: https://developer.android.com/develop/ui/views/notifications/notification-permission
- Android 17: https://developer.android.com/about/versions/17/behavior-changes-17 · https://developer.android.com/about/versions/17/behavior-changes-all · https://developer.android.com/about/versions/17/changes/bg-audio
- AOSP (aosp-mirror/platform_frameworks_base, main): `core/java/android/widget/Chronometer.java`, `services/core/java/com/android/server/notification/NotificationAttentionHelper.java`, `…/notification/ZenModeFiltering.java`, `…/vibrator/VibrationSettings.java`
- Capacitor: `ionic-team/capacitor-docs` `docs/main/android/custom-code.md`; installed sources `node_modules/@capacitor/android/capacitor/src/main/java/com/getcapacitor/{BridgeActivity,Plugin,PluginCall,PluginHandle,Bridge}.java`; `@capacitor/local-notifications` 8.3.1 (manifest merges SCHEDULE_EXACT_ALARM; iOS `interruptionLevel`)
- Web: MDN `ServiceWorkerRegistration.showNotification` (mdn/content) · MDN browser-compat-data `api/WakeLock.json`
- OEM background restrictions: https://dontkillmyapp.com
