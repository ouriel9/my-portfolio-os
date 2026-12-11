# Requests to FOCUS-APP

From FOCUS-NATIVE (round W2, part 1: the notification system).

## A native save while the focus screen stays open
- What: when the app comes back (`App` 'resume', `visibilitychange` to visible), call
  `bridge.restore()` again and, when `pendingSave && sessionId === plan.sessionId`, take the
  pending-save path (`pendingSaveEvents`, then `stop({ reason: 'save', nativeSeq })`).
- Where: `src/features/focus/useFocusController.ts`, the drain effect ("native bridge: drain (open,
  resume, every 'event')"); today `restore()` runs once per `session.id` on mount.
- Why: V3-WORKOUT-UX §4.12, V3-CONTRACTS §10.3. The DONE card's "שמירה" / "Save", its dismissal,
  10 min in DONE and the stale alarm save natively (`WorkoutSession.nativeSaveLocked`): native keeps
  plan, snapshot and queue, shows the SAVED card and answers every later `update()` with
  `NO_SESSION`. It does not queue a command for this (a save is not a reducer event), so a focus
  screen that stayed mounted in the background never learns of the save and the workout is not
  finished in the app until the next start.
- Proposal: in `onVisible` and the 'resume' listener, after `drain()`:
  `void bridge.restore().then((r) => { if (r.pendingSave && r.sessionId === stateRef.current?.plan.sessionId) setHeld({ value: r }) }, noop)`
  and let the existing `nativeHeld` effect finish it.
- Status: applied in 07dd2c5 (restore() after each resume drain)

## The Settings copy for the notification style names the big buttons
- What: the notification-style row says that the card style has the big buttons and Live Update has
  system-sized ones, e.g. "כרטיס: כפתורים גדולים בלוח ההתראות" / "Card: big buttons in the
  notification shade", and for Live Update "כפתורים בגודל של המערכת" / "System-sized buttons".
- Where: the Settings row for `notificationStyle` (`src/features/settings/**`).
- Why: the owner directive at the top of V3-WORKOUT-UX.md ("The Settings copy for the notification
  style says that the card style has the big buttons").
- Status: applied in a90ee30 ("כרטיס: כפתורים גדולים בלוח ההתראות" / "כפתורים בגודל של המערכת, עם תג בשורת הסטטוס")

## The rest-timer bridge: locale, style, 'resume' and the v3 words
- What:
  1. `RestTimerOptions` / the start and update patches send `locale` ('he' | 'en', the app's
     language), `notificationStyle` and, in debug builds, `debugForceLive`. Native reads all three
     (`RestTimerPlugin.readPatch`); without `locale` it guesses from the strings.
  2. `RestTimerActionName` gains `'resume'`: the PAUSED card's "המשך" / "Resume" emits it
     (`RestTimerNotifications.resume`). The adopt path (`planAdopt`) already takes the running state.
  3. Native now draws its own buttons with the v3 words ("עוד 30 שנ׳" / "+30 s", "פחות 15 שנ׳" /
     "−15 s", "סיום מנוחה" / "End rest") and adds 30 s / takes 15 s; it ignores `strings.minus`,
     `strings.plus`, `strings.skip` and `stepSec`. Drop them, or send the same words, and give the
     RestDock the same two steps (+30 / −15).
  4. `strings.finishedBody` is "סט 3 · לחיצת חזה במוט על ספסל שטוח" / "Set 3 · Barbell Bench Press"
     (the OVER row), and the countdown body is plain "הבא: סט 3 · 80 ק״ג × 8" without nested isolates
     (rule B2; native strips them anyway).
- Where: `src/native/restTimer.ts` (`RestTimerOptions`, `RestTimerStrings`, `RestTimerActionName`),
  `src/features/timer/sync.ts`, the RestDock.
- Why: V3-WORKOUT-UX §4.17 ("the same words as the session and the RestDock"), §4.19 B2 / B3.
- Status: applied in 837f052 (bridge) and e351597 (RestDock −15 / +30)

## No signed load in Hebrew (rule B3)
- What: `weightLabel` writes an assisted or added load in words in Hebrew: "סיוע 10 ק״ג",
  "תוספת 5 ק״ג"; English keeps "−10 kg" / "+5 kg".
- Where: `src/features/focus/sessionPlan.ts` `weightLabel` (today `${sign}${n} ${unit}` in both
  languages), so also the watch's `w` key and the in-app copy that reads it.
- Why: V3-WORKOUT-UX §4.19 B3 ("No signed numbers in Hebrew copy"). Native already rewrites such a
  label (`WorkoutCopy.weightPart` / `signedWeight`, strings `ws_load_assist` "סיוע %1$s" and
  `ws_load_added` "תוספת %1$s"), so the card is right; the app and the watch still show "−10 ק״ג".
- Proposal: ``out[l] = l === 'he' && sign ? `${sign === '−' ? 'סיוע' : 'תוספת'} ${n} ${unit}${hand}` : `${sign}${n} ${unit}${hand}` ``
- Status: applied in 07dd2c5

## The id table's comments name the v3 request codes
- What: the comments of the two blocks list what is now in use.
- Where: `src/core/notificationIds.ts`, `restTimer` and `workoutSession`.
- Why: V2-CONTRACTS §6 (each owner picks from its own block). Native now uses: rest timer request
  codes 7310–7318 (7317 resume, 7318 +30 s on the OVER alert); session ids 7401 and 7404 / 7405 (the
  live activity, `LiveActivityNotifications`), the shared alert 7302, request codes 7420–7451 (7432–7439
  the card's buttons, 7440–7448 the live activity, 7450 / 7451 the DONE card's save and dismissal).
- Proposal: `restTimer` comment "... request codes 7310–7318"; `workoutSession` comment "WorkoutNotifications /
  WorkoutCopy / WorkoutSession / LiveActivityNotifications.java (ids 7401 card, 7404 live activity, 7405
  its check; request codes 7420–7451)".
- Status: applied in 991d3e9

## The plugin methods are in: make the check unconditional
- What: `workoutSession.android.test.ts` lists `refreshCard`, `openPromotionSettings`, `openSettings`,
  `restore` and the `'card'` event in its unconditional `methods` list.
- Where: `src/native/workoutSession.android.test.ts`.
- Why: they are in `WorkoutSessionPlugin.java` since 426ddcb (request "The v3 plugin methods" in
  `focus-native.md`).
- Status: applied in 07dd2c5 (the old check also never matched: unescaped \s in a template string)

## The watch reads every v3 key: make the group check unconditional, add the 2b keys
- What: `workoutSession.android.test.ts` checks the `oneTap` and `idleAfterSave` groups on both sides
  unconditionally (the companion sends all of them, `Session.mc` reads all of them), and gains the groups
  `garmin2b: ['sid', 'rec', 'hs', 'ak', 'wkg', 'hg', 'hn']` (sent by `WorkoutWatch.java`, read by `Session.mc`)
  and `autoPace: ['au', 'pz']` (read by the watch; the phone sends them in phase 4, so all or none there).
  For V3-SPEC §5.2 parity, `toWatchState()` and `WatchStateMessage` add `sid`, `rec`, `hs`, `ak`, `wkg`
  as `WorkoutWatch.state()` does; `hg` / `hn` stay native-only (the store's acknowledgement).
- Where: `src/native/workoutSession.android.test.ts` (`V3_GROUPS`, the two key tests),
  `src/native/workoutSession.ts` (`WatchStateMessage`), `src/features/focus/sessionPlan.ts` (`toWatchState`).
- Why: V3-SPEC §5.2 ("`WorkoutWatch.state()` (Java) and `toWatchState()` (JS) add the same keys field for
  field"); `focus-native.md` "The watch keys of §2.8 and the idle keys of §10.6" asked for the
  unconditional check once both sides had the keys (watch side: dcbaa8b). V3-CONTRACTS §13.1.
- Proposal: `sid: plan.sessionId`, `rec: plan.garminRecord ? 1 : undefined` (Java: absent = off), `hs:
  plan.watchHeartRate === false ? 0 : undefined`, `ak: plan.activityKind && plan.activityKind !== 'strength'
  ? plan.activityKind : undefined`, `wkg`: the numeric load in kg of the set `r` describes (absent for
  bodyweight), in every non-idle state; the Java side's conditions are in `WorkoutWatch.state()`.
- Status: applied in eda0b4d (the group check is unconditional; `garmin2b` and `autoPace` groups;
  `toWatchState()` sends `sid`, `rec`, `hs`, `ak`, `wkg`)

## Stretch auto pace: the reducer, plan and watch keys match the native side (V3-CONTRACTS §14)
- What: (1) `machine.ts` applies `PAUSE` / `RESUME` / `SET_HOLD` / `AUTO` with the §14.2 rules: only in
  auto pace; `PAUSE` in working or rest; `SET_HOLD` in rest sets `restSec` and `restEndsAt =
  phaseStartedAt + v·1000`; `AUTO` is a no-op while paused; every other transition clears the pause and
  a hold ended while paused counts up to `pausedAt`; a new phase clears `holdSec`. (2) `nativeToEvent`
  maps `pause` → `PAUSE {at}`, `resume` → `RESUME {at}`, `setHold {v, id}` → `SET_HOLD {setId: id,
  holdSec: v, at}`, `autoEnd {id}` → `AUTO {edge: 'end', setId: id, at}`, `autoStart {id}` → `AUTO
  {edge: 'start', setId: id, at}` (`NativeCommandName` gains the five names). (3) `toSessionPlan` sends
  `step.side`, `step.pace`, `step.cueAt` and, for an auto item's last hold, `restAfterSec =
  transitionSec`; `toSnapshot` sends `holdSec`; a stretch plan sends `activityKind: 'stretch'` and
  `garminRecord: settings.garminRecord && routine.record !== false` (T1 is guide only). (4)
  `liveView`: an auto-paced rest with `pausedAt` stays `rest` with `paused: true` and `restLeftMs =
  restEndsAt − pausedAt` (the Java `WorkoutLiveView` does this). (5) `WatchStateMessage` and
  `toWatchState()` gain `au`, `lr`, `cu`, `pz`, `sw`, `nlr` as `WorkoutWatch.state()` sends them, and
  `V3_GROUPS` gains `autoPace: ['au', 'pz']` (both sides now send / read them). (6) With the watch app
  open (`getGarminStatus().appOpen`), hiding the app does not pause an auto-paced session (§9.6: the
  watch counts and sends `ae` / `as`).
- Where: `src/features/focus/machine.ts`, `src/features/focus/liveView.ts`,
  `src/features/focus/sessionPlan.ts`, `src/native/workoutSession.ts`,
  `src/native/workoutSession.android.test.ts`, the focus controller.
- Why: V3-SPEC §9.4 rule 7 ("`WorkoutMirror` mirrors all of them, with the same idempotence rule"),
  §5.2, §5.4, §9.6. The Java side is in `WorkoutMirror.java`, `WorkoutLiveView.java`, `WorkoutWatch.java`.
- Proposal: as above; the exact field rules are V3-CONTRACTS §14.1–14.3.
- Status: applied in 510ccc3 (1, 2), eda0b4d (3, 4, 5), 68021fd (the controller's auto timeout) and
  64a66fc (6: hidden with the watch app open, the session goes on)
