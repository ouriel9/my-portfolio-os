# Spotter v3: the workout screen and the notification (V3-WORKOUT-UX)

**Status.** Binding spec for the **APP lane** (React: `src/features/focus/**`, `workout/**`, `timer/**`,
the `src/native/**` bridge) and the **NATIVE lane** (Java in `android/app/src/main/java/app/forma/training/`,
`res/layout`, `res/values*`, `res/drawable`, and the watch app where noted). Date: 9 December 2026.

**Inputs.** The critique (`docs/v3-research/workout-ux-critique.md`), the emulator screenshots and
`info_*.txt` files from `notification-shots.yml` on API 36 and API 34, the code at the time of writing,
and V3-SPEC §5, §6.5, §7, §9 and §10. Where this document and the critique disagree, this document wins.
§6.5 lists every place where this document changes V3-SPEC.

**Markers.**

| Marker | Meaning |
|---|---|
| [verified] | Checked on developer.android.com on 9 December 2026. The link is in §7 |
| [pipeline] | Seen in the emulator screenshot pipeline, or asserted by it after this change (§5.2) |
| [reported] | From secondary sources only, not official documentation |
| [device] | Can only be settled on a real phone. The owner's Samsung is checked first (§5.4) |

**Reading the mock-ups.** Hebrew is right-to-left, so the start side is on the **right**. Hebrew lines in the
ASCII mock-ups are typed in reading order; a Markdown viewer may lay them out slightly differently. The
example data used everywhere: workout A, exercise 3 of 8 "לחיצת חזה" / "Bench press", set 3 of 4 at
80 kg × 8, rest 3:00, 11 of 32 sets done; next exercise "פרפר אחורי בכבל" / "Cable reverse fly" with the
owner's memo "גובה פולי 14 · מושב 3". The memo is the owner's own text, so it is not translated.

---

## 0. The design in one screen

1. **One tap per set, everywhere.** After the set, the owner taps one thing:
   - the big button in the app, or
   - `✓ סט 3 בוצע` in the shade or on the lock screen, or
   - START on the watch.
   
   There is no "start set" step for sets counted in reps. Timed holds keep start and end (§2.5).
2. **One state model, four surfaces.** A pure selector, `liveView` (JS), mirrored by `WorkoutLiveView`
   (Java), turns the machine state into one of a few display states. The app, the card, the status-bar
   chip and the watch all show it with the same words. The machine phases do not change, so the watch
   protocol stays `p: 1`.
3. **Two colours.** Yellow means REST and green means GO, on every surface and in both themes.
4. **The card becomes visible.** It moves to a new channel with IMPORTANCE_DEFAULT and no sound. Today
   it is on a LOW channel, so it never shows on the lock screen and is filed under "מצב שקט" [pipeline].
5. **Two renderings, chosen by verification.**
   - **LIVE:** a promoted ProgressStyle Live Update on Android 16 and later. The progress bar *is* the
     rest timer, and the chip counts down.
   - **CLASSIC:** a colourised card with custom views, showing a 26 dp countdown when collapsed and a
     44 dp one when expanded, plus one-tap pills.
   
   Promotion is checked on the posted notification and never assumed.
6. **Three actions in the shade:** `[✓ סט 3 בוצע] [עוד 30 שנ׳] [רק 7 חזרות]`. All three are
   broadcasts, so they work on the lock screen without unlocking.
7. **DONE is a normal notification.** It can be dismissed, and the foreground service stops.
8. **In the app:**
   - The REST hero is the time left, about 164 px tall at 412 px wide.
   - The GO hero is the load to lift.
   - One big button fills 26 % of the height.
   - The utility row (undo, details, more) sits at the bottom, under the thumb.
   - The 3D figure no longer sits behind any number.
9. **Plausibility check.** An implausible value ("725 kg", last time 72.5 kg) is questioned before it is
   logged, carried forward or celebrated as a record.

### 0.1 What the owner gets today (evidence)

| # | Finding | Evidence |
|---|---|---|
| E1 | Nothing of the workout shows on the lock screen in states working, ready, rest, rest-next-exercise and done, on API 34 and API 36. Only the rest-over alert (7302) and the music player show | `info_*`: "lock: no notification rows found" for states 01, 02, 03, 04 and 07 [pipeline] |
| E2 | Cause of E1: card 7401 is on `forma_workout_session` with IMPORTANCE_LOW. A LOW notification "makes no sound and doesn't appear in the status bar", and the user sees it under Silent | importance=2 in `info_*` [pipeline]; importance levels [verified] |
| E3 | API 36.0: not promoted (promoted=false, promotable=false, promoted permission false). The card sits in "מצב שקט", uncolourised, and the time is the small grey header "01:24" | a36 shots [pipeline] |
| E4 | API 34: the yellow card is fine in the shade, but the timer is title-sized at the end of the title row and the title is cut off | a34 shots [pipeline] |
| E5 | The status bar shows the same brand icon in every state, and there is no chip | a34 and a36 status-bar shots [pipeline] |
| E6 | The rest-timer tool's collapsed text renders "סט 3 · 808 ק"ג ×" because isolates are nested inside an ellipsised line | a34 `08-timer` [pipeline] |
| E7 | DONE is still an ongoing foreground-service card: in Silent on API 36, yellow with chip "הושלם" on API 34 | `07-done` [pipeline] |
| E8 | App: 2 taps per set in focus mode (start, then finish), and 2 trips to the shade per set | critique §1 |
| E9 | App: a near-white slab button takes 42–55 % of the height. The 64 px countdown has the 3D figure behind it. Rest and working look alike | critique screenshots |
| E10 | App: a typo of 725 kg was logged as a record and carried forward to later sets | critique screenshots |
| E11 | App: DONE shows a green check above "26 סטים דולגו" | critique screenshots |

---

## 1. Principles and success metrics

### 1.1 The situation

- **Distance.** The phone lies on the floor or a bench about 1 m away. It is read in a glance between
  breaths, often in bright light.
- **Thumb.** One sweaty thumb, often the left one while the right hand holds a handle. No precision taps,
  no long presses, no swipes as the only way to do something.
- **Locked.** The phone is locked most of the time. The owner says the shade is "where I will be most of
  the time". The lock screen and the shade are the primary screens, and the app is secondary.
- **Music.** Spotify or YouTube Music is playing. The media player owns the top of the shade and, on One UI,
  the Now Bar.
- **Watch.** The Garmin is on the wrist. In v3, Spotter's own watch app records by default
  (`garminRecord: true`).

### 1.2 Rules

| # | Rule |
|---|---|
| P1 | **One hero per state.** REST: the time left. GO: what to lift. HOLD: the hold time. DONE: the summary. Nothing competes with the hero |
| P2 | **One tap per set** on the common path (rest over → set at the planned load → log), on every surface |
| P3 | **Zero unlocks** on the common path. Log, add 30 s and fix reps all work from the lock screen |
| P4 | **The same words and colours everywhere.** Yellow is REST and green is GO. The state shows as an icon, a colour and a title, never as motion |
| P5 | **Calm by default.** One sound and one wrist buzz per rest, both at the rest end. Card updates make no sound. No confetti |
| P6 | **Verify, never assume** a platform behaviour that differs between phones (promotion, lock-screen taps, colourising), and fall back on a rule |
| P7 | **Never block logging.** An unknown or implausible value is questioned inline, and the set can always be logged |
| P8 | **Undo is always one tap away in the app** and names what it undoes, including steps taken from the shade or the watch |

### 1.3 Success metrics

| Metric | Today | v3 target | How measured |
|---|---|---|---|
| Taps per set, common path, focus mode | 2 | **1** | Playwright (§5.3, AC-P1) |
| Trips to the shade per set | 2 | **1** | pipeline action test (s13) and device check D3 |
| Watch presses per set | 2 | **1** (v3 watch with `ot`) | device check D9 |
| Unlocks per set on the common path | 1 or more (nothing on the lock screen, E1) | **0** | pipeline s13 (keyguard still locked after the action), device check D2 |
| Seconds from screen wake to reading the rest left on the lock screen | not possible (E1) | **≤ 2 s** with no unlock | device check D1, timed by hand |
| App hero cap height (legible at 1 m) | about 7 mm (64 px) | **≥ 12 mm**: REST ≈ 18 mm, GO ≈ 12 mm | Playwright bounding boxes, at 1 CSS px = 1 dp = 0.159 mm and cap height ≈ 0.7 em |
| Sounds per rest | 1 | **1** | device check D5 |
| Wrist buzzes per rest | 1, or 2 when two paths fire | **exactly 1** | device check D9 |

The card is a **pick-up surface**. A 26 dp digit has a cap height of about 2.9 mm, about 10 arc minutes at
1 m, which is comfortable at about 60 cm. The app hero is the **1 m surface** (about 60 arc minutes). The
chip and the bar are the **glance surfaces**: their colour, icon and fill can be read from 1 m without
reading digits.

---

## 2. The shared state model

### 2.1 Layers

```
focus machine (machine.ts / WorkoutMirror.java)        phases: ready | working | rest | done   (unchanged)
        │  + plan step, clock, flags
        ▼
liveView(plan, state, now)  (liveView.ts / WorkoutLiveView.java)   display state + flags   (new, pure)
        │
        ├── app focus mode (§3)      ├── card + chip (§4)      ├── rest-end alert (§4.10)      └── watch (§2.8)
```

- `liveView` is a **pure function**. JS and Java run the same table-driven fixtures:
  `src/features/focus/__fixtures__/liveView.json`, owned by APP and read by the NATIVE JUnit test.
- The watch derives the same display state from the `state` keys it already gets (`ph`, `rl`, `el`), so the
  protocol does not change.

### 2.2 Display states

| Display state | Condition (from the machine) | Hero | Card colour / icon |
|---|---|---|---|
| **GO** | phase `ready`; **or** phase `rest` with `now ≥ restEndsAt`; **or** a 0 s transition (superset, drop set) | the load to lift, "80 ק״ג × 8" | green / play |
| GO · *intro* (flag) | GO on the first set of an exercise (`setIndex = 0`) | as GO, plus the station card | green / play |
| GO · *late* (flag), the **OVERTIME** of the brief | GO coming from a rest whose `restEndsAt` has passed | as GO, plus "המנוחה נגמרה לפני 0:42" | green / play; the header counts up |
| **REST** | phase `rest` and `now < restEndsAt` | the time left, "1:23" | yellow / hourglass |
| REST · *last 10* (flag), the **REST-LAST-10** of the brief | REST and `restEndsAt − now ≤ 10 s` | as REST, in the accent colour | **app and watch only**; the card does not change |
| REST · *next exercise* (flag), the **NEXT-EXERCISE** of the brief | REST and the next step's `exerciseIndex` differs from the logged set's | time left, plus the station card | yellow / hourglass |
| **WORKING** | phase `working`, which in v3 happens only for timed holds and for a set started from a v2 watch | the hold time | neutral / stopwatch |
| WORKING · *paused* (flag, phase 4) | `pausedAt` set (auto pace, V3 §9.4) | frozen time | neutral / pause |
| **DONE** | phase `done` | summary | none / check |

Other flags: `lastSet` (the set is the last of its exercise), `superset` (a 0 s transition inside a
superset or drop set), `pr` (the logged set is a record) and `justLogged` (a LOG within the last 2 s).

NEXT-EXERCISE and OVERTIME are **flags, not phases**. They change copy and add a card, but never change
which actions exist. That keeps the machine, the mirror and the watch protocol unchanged.

### 2.3 Derivation (pseudo-code, normative)

```ts
type LiveState = 'go' | 'rest' | 'working' | 'done'
interface LiveView {
  state: LiveState
  last10: boolean; late: boolean; intro: boolean; nextExercise: boolean
  lastSet: boolean; superset: boolean; paused: boolean; pr: boolean; justLogged: boolean
  step: SessionPlanStep            // the set the screen is about (the NEXT set in REST/GO)
  logged?: LoggedRef               // the set just logged (REST, and GO after a 0 s transition)
  goAt?: number                    // when GO began: restEndsAt, or phaseStartedAt for ready
  restLeftMs?: number; lateMs?: number
}
function liveView(plan, s, now): LiveView {
  if (s.phase === 'done') return { state: 'done', … }
  if (s.phase === 'working') return { state: 'working', paused: !!s.pausedAt, … }
  const step = plan.steps[s.stepIndex]
  if (s.phase === 'rest' && s.restEndsAt != null && now < s.restEndsAt) {
    const left = s.restEndsAt - now
    return { state: 'rest', restLeftMs: left, last10: left <= 10_000,
             nextExercise: s.logged != null && step.exerciseIndex !== s.logged.exerciseIndex, … }
  }
  const goAt = s.phase === 'rest' ? s.restEndsAt! : s.phaseStartedAt
  return { state: 'go', goAt, late: s.phase === 'rest' && now - goAt >= 1_000,
           intro: step.setIndex === 0, superset: s.phase === 'ready' && s.restSec === 0 && s.logged != null, … }
}
```

`rest` with `restEndsAt` in the past is **GO**. The machine keeps phase `rest` (so undo and `+30 s` work as
today), but every surface shows GO.

### 2.4 Surface matrix

| State | App (§3) | Card LIVE (§4.3) | Card CLASSIC (§4.4) | Status-bar chip (LIVE only) | Alert 7302 | Watch app |
|---|---|---|---|---|---|---|
| REST | countdown hero, tonal button | bar fills with time; header counts down | yellow, 26 / 44 dp countdown | countdown "1:23" | — | countdown |
| REST · last 10 | digits in the accent colour, "מתכוננים", one light haptic | no change | no change | no change | — | digits turn yellow, no buzz |
| REST · next exercise | station card | title "הבא: {exercise}" | same | countdown | — | "Next: {exercise}" and memo |
| GO | load hero, green button | full green bar, play tracker | green card | "סט 3" | **one** at the rest end (§4.10) | "GO" / "עכשיו", one long buzz at the rest end |
| GO · late | "+0:42" line, `עוד 30 שנ׳` | header counts up | count-up hero | "סט 3" | (already shown, times out after 60 s) | "+0:42" |
| WORKING (hold) | hold hero | bar fills with the hold | neutral yellow card, hold countdown | hold countdown | — | hold countdown |
| DONE | summary | normal notification, not promoted | normal notification | none | — | done screen |

### 2.5 One tap: the `LOG` event

**New reducer event** in `machine.ts`, additive:

```ts
| { type: 'LOG'; at: number; source?: 'app' | 'notification' | 'watch' | 'media' }
```

**New native command** `log` (`NativeCommandName` gains `'log'`, Java `WorkoutMirror.C_LOG = "log"`),
mapped to `LOG {at}`.

**Semantics.** The first matching row wins.

| Current phase / set | LOG does | Undo entries |
|---|---|---|
| `done` | nothing | 0 |
| any phase, `at − lastLogAt < 2000 ms` (**double-tap guard**, `LOG_GUARD_MS`) | nothing | 0 |
| `working` | exactly what `TAP` does in working: log the set and start the rest (or finish) | 1 |
| `ready` / `rest`, and the set is timed (`logType: 'duration'`) or auto-paced | exactly what `TAP` does there: start the hold (→ working). **This is the only start step left** | 1 |
| `ready` / `rest`, the set is counted in reps | **start and log in one step:** `stopRest` (if rest), then `logSet {setId, values: logValues(pending), completedAt: at, startedAt: setStartAt(...)}`, then `nextAfter` → `startRest {seconds, endsAt: at + restSec·1000, setId}`, or `ready` for a 0 s transition, or `finish` | **1** |

- `state.lastLogAt = at` after every LOG that logs a set.
- `TAP` stays as it is. It serves holds, the v2 watch's `start` / `finish`, and the existing tests.
- **Every surface sends LOG:**
  - the app's big button;
  - the card's `✓` action and pill;
  - the v3 watch's START (§2.8).
- The phone maps a v2 watch's `start` to `TAP`, so a v2 watch keeps its two presses.
- The guard is the same in JS and Java. No real set takes less than 2 s, and a bouncy double tap on a card
  that re-renders under the thumb would otherwise log the next set too.

### 2.6 Undo

- **One LOG is one undo entry.** `UNDO {at}` restores the `before` cursor and pending values, and emits
  `restoreSet` for the logged set. This is what undo does today.
- **The rest resumes.**
  - If `before` was a rest whose `restEndsAt` is still in the future at undo time, the undo emits
    `startRest {seconds: ceil((restEndsAt − at)/1000), endsAt: restEndsAt, setId}`, so the rest continues
    with its old end time.
  - If that `restEndsAt` has passed, the cursor returns to phase `rest` with the past `restEndsAt`. That
    displays as GO · late, and the undo emits `stopRest`.
  - Undo never restarts a rest from its full length.
- `UNDO_LIMIT` stays 30. The undo label names the step and its source (§3.10): "↶ ביטול · סט 3 נרשם
  (מההתראה)".
- **Native undo** (watch BACK, the DONE card's `↶ ביטול סט אחרון`): `WorkoutMirror` applies the same
  resume rule.

### 2.7 Set start time and Garmin laps

**`WorkoutSet.startedAt`** comes from `setStartAt(state, at)`. This replaces V3-SPEC §7.4's
"startedAt = phaseStartedAt".

| How the set was logged | `startedAt` | Why |
|---|---|---|
| explicitly started (WORKING: holds, v2 watch) | `phaseStartedAt` of the working phase | known exactly |
| LOG in GO: phase `ready`, or `rest` with `at ≥ restEndsAt` | `max(goAt, at − 90 s)` | the set began after GO; 90 s (`SET_WINDOW_MAX_SEC`) bounds a late start |
| LOG while the rest was still counting (rest cut short) | `max(restStartedAt, at − 45 s)` | unknown; 45 s (`EARLY_SET_EST_SEC`) is a typical set |

`setHeartRate(series, set)` (V3 §7.4) uses the window `[startedAt, completedAt]`. These are estimates.
Exact set times need a start tap, and v3 trades that tap away on purpose.

**Garmin laps** (watch, `Recorder.mc`; this replaces the §7.1 row "A set starts (ready / rest → working)").
A lap is still **one set plus the rest after it**. The boundary between lap N and lap N + 1 is the first of:

1. the watch's **local rest countdown reaching 0** (the GO moment; `rl` from the last `state`);
2. a `state` that shows the next set **already logged while its rest was still counting** (rest cut short),
   or the watch's own START press in REST (which sends `log`);
3. an explicit start into WORKING (holds; v2 behaviour);
4. a `state` entering `ready` on a new `sk` after a skip or jump.

Rules:

- **At most one lap per `sk`**, deduplicated by `sk`, which every v3 state from phase 2b carries.
- **Undo never removes a lap.**
- Known inaccuracy: in case 2, the early set lands at the end of the previous lap (§6.6, R9). The lap's
  set fields are written from the set that is logged when the lap closes.

### 2.8 Watch protocol (`p` stays 1)

New **optional** `state` keys, scoped to `t: 'state'`. None collides with the v2 or V3 §5.2 keys.

| Key | Type | Meaning |
|---|---|---|
| `ot` | `1`? | **One tap.** In REST and GO, START sends `log`. Absent: the v2 button map |
| `mm` | string? | Station memo of the set the screen is about, at most 24 characters, cut at a word boundary |
| `pr` | `1`? | The set just logged is a record. The watch shows "PR" under the countdown |

- **New watch → phone command:** `{t:'cmd', c:'log', rv, sk}`, sent only when the last `state` had `ot`.
- **Compatibility.** A v2 watch ignores `ot`, `mm` and `pr` and sends `start` / `finish`, which the phone maps
  to `TAP`: two presses, as today. A v2 phone never sends `ot`, so a v3 watch keeps the v2 map.

**Watch button map with `ot`** (manual pace):

| Button | REST / GO | WORKING (hold) | DONE |
|---|---|---|---|
| START | `log` | `finish` | — |
| UP / DOWN | reps ±1 of the logged set (`reps`, absolute value; as today) | — | — |
| BACK | `undo` | `undo` | `undo` |
| long BACK | menu | menu | menu |

Auto pace (V3 §9.6) keeps its own map.

**Watch screens.** The text follows `watchLanguage`; English is the default.

| State | en | he | Vibration |
|---|---|---|---|
| REST | big "1:23"; "Next: Set 3 · 80x8"; memo line | big "1:23"; "הבא: סט 3 · 80×8"; memo line | none |
| REST · last 10 | digits turn yellow | same | **none** (exactly one buzz per rest) |
| GO | "GO"; "Set 3 · 80x8"; small "+0:42" when late | "עכשיו"; "סט 3 · 80×8"; "+0:42" | **1 long** at the rest end, only while the watch app is open (route NONE, §4.10) |
| WORKING (hold) | "0:23"; "Hold 2/3" | "0:23"; "החזקה 2/3" | per V3 §9.5 |
| logged, record | "PR" under the countdown for the whole rest | "שיא" | none |
| DONE | "Done · 32 sets" | "הושלם · 32 סטים" | as today |

The watch never sends Hebrew into FIT (V3 §5.6). Hebrew appears only on the watch display.

### 2.9 Timed holds and auto pace (phase 4)

- **Manual holds** (`logType: 'duration'`, manual pace) take two taps:
  - GO shows `▶ התחלת החזקה`, and LOG starts the hold;
  - WORKING shows `■ סיום החזקה`, and LOG ends it.
  
  The WORKING hero counts down to the target if there is one, and up otherwise.
- **Auto pace** (V3 §9.4): `AUTO`, `PAUSE`, `RESUME` and `SET_HOLD` are unchanged. LOG in auto pace is the
  same as `TAP` (DOWN on the watch in auto pace still sends `finish` / `start`, V3 §5.4). Quiet rests show
  as REST with no alert. The card shows `[השהיה] [דילוג]` (V3 §9.4 item 7); a pause is WORKING · paused.

### 2.10 The live ACTIVITY and the standalone rest TIMER

These are separate machines with their own cards (§4.16, §4.17). They share the colours and icons.

| Machine | States | Hero | Icon | Chip |
|---|---|---|---|---|
| Live activity (V3 §6.5: tennis, run, treadmill, jump rope, other) | RUNNING → PAUSED ↔ RUNNING → ENDED; CHECK ("Still going?") at the type's `maxMin` | elapsed active time | activity glyph; pause | elapsed chronometer; frozen time when paused |
| Rest timer (classic view's RestDock) | COUNTING → PAUSED ↔ COUNTING → OVER (alert) | time left | hourglass; pause; play when over | countdown; frozen time when paused |

When a lifting session and an activity are both live, only the session card **requests promotion**, so only
one chip shows.

---

## 3. In-app focus mode

### 3.1 Layout grid and sizes

Each zone keeps its place in every state, so the thumb learns one layout.

| Zone (top → bottom) | 412 × 915 | 360 × 780 | Notes |
|---|---|---|---|
| Top bar | 48 | 48 | `⌄` minimise at the end (left in RTL); "A · 23:41 · 11/32" at the start. The `⋯` menu moves to the bottom row |
| Workout progress | 4 | 4 | one tick per set, filled when done |
| Exercise block | 54 (24 px name, at most 2 lines, + 18 px "סט 3 מתוך 4 ●●◐○") | 46 (one line) | REST · next exercise replaces it with the "exercise complete" line |
| State label | 22 | 20 | "מנוחה" / "מתכוננים" / "עכשיו" / "החזקה"; GO uses a green pill |
| **Hero** | **REST 164 / GO 107** | **REST 140 / GO 94** | REST: `clamp(120px, min(40vw, 18vh), 168px)`. GO: fitted to width (§3.4) |
| Time bar | 8 | 8 | REST and WORKING only |
| Sub-line | 26 | 24 | REST "הבא: 80 ק״ג × 8 · בפעם הקודמת 80 × 7"; GO "בפעם הקודמת 80 × 7" |
| Rest pills | 52 | 48 | `[פחות 15 שנ׳] [עוד 30 שנ׳]`; GO · late shows `[עוד 30 שנ׳]` only |
| Logged card | 64 | 56 | REST only (and GO after a 0 s transition): "✓ סט 2 נרשם · 80 ק״ג × [−] 8 [+]" |
| **Primary button** | **`clamp(176px, 26vh, 240px)` → 238** | **→ 203** | full width minus 2 × 16 px; 28 px label, 18 px sub-label |
| Utility row | 56 | 56 | RTL: `↶ ביטול` on the right, `פרטים ⌃` in the middle, `⋯ עוד` on the left; each target ≥ 56 × 88 px |

- **Shrinking order** when the viewport is short (large font, split screen):
  1. the primary button shrinks to 176 px;
  2. then the hero shrinks to 120 px;
  3. then the sub-line hides.
  
  Nothing else shrinks, and nothing scrolls.
- **Side gutters** are 16 px, with no horizontal scroll.
- **The 3D figure** is no longer drawn behind any number. It lives in Details (`פרטים ⌃`).

### 3.2 Wireframes

**REST, 412 × 915, dark**

```
┌────────────────────────────────────────────┐
│ ⌄                      A · 23:41 · 11/32   │  48  top bar
│ ▰▰▰▰▰▰▰▰▰▰▰▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱             │   4  sets done
│                         לחיצת חזה במוט     │  30  24 px
│                       סט 3 מתוך 4  ●●◐○    │  24  18 px
│                                    מנוחה   │  22  state label, ink-2
│                                            │
│                  1:23                      │ 164  hero, tabular, ink
│                                            │
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━──────────────  │   8  yellow, fills from the start side
│       הבא: 80 ק״ג × 8 · בפעם הקודמת 80 × 7  │  26  18 px
│                         ♥ 142 → 118        │  (2b) recovery line, only with the watch
│  ( פחות 15 שנ׳ )            ( עוד 30 שנ׳ )  │  52  pills, ≥ 16 px apart
│ ┌────────────────────────────────────────┐ │
│ │  [+]  8  [−]  × 80 ק״ג · ✓ סט 2 נרשם    │ │  64  logged card: reps inline, tap = weight
│ └────────────────────────────────────────┘ │
│ ┌────────────────────────────────────────┐ │
│ │                                        │ │
│ │              ✓ סט 3 בוצע               │ │ 238  tonal in REST (raised fill, ink text)
│ │               80 ק״ג × 8               │ │      28 px / 18 px
│ │                                        │ │
│ └────────────────────────────────────────┘ │
│ ⋯ עוד           פרטים ⌃          ↶ ביטול   │  56  utility row
└────────────────────────────────────────────┘
```

**REST, 360 × 780, dark** (the exercise name is one line, and the hero is 140 px)

```
┌──────────────────────────────────────┐
│ ⌄                A · 23:41 · 11/32   │
│ ▰▰▰▰▰▰▰▰▰▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱           │
│     לחיצת חזה במוט · סט 3 מתוך 4 ●●◐○ │  one line, ellipsised name
│                              מנוחה   │
│               1:23                   │ 140
│ ━━━━━━━━━━━━━━━━━━━━━━━────────────   │
│      הבא: 80 ק״ג × 8 · בפעם הקודמת 80 × 7 │
│ ( פחות 15 שנ׳ )        ( עוד 30 שנ׳ )  │  48
│ ┌──────────────────────────────────┐ │
│ │ [+]  8  [−]  × 80 ק״ג · ✓ סט 2    │ │  56
│ └──────────────────────────────────┘ │
│ ┌──────────────────────────────────┐ │
│ │            ✓ סט 3 בוצע           │ │ 203
│ │             80 ק״ג × 8           │ │
│ └──────────────────────────────────┘ │
│ ⋯ עוד        פרטים ⌃       ↶ ביטול   │  56
└──────────────────────────────────────┘
```

**REST · last 10 seconds.** The same layout with only these changes:
- the state label reads "מתכוננים" / "Get ready";
- in **dark** mode the hero digits and the bar turn `--focus` yellow;
- in **light** mode the digits stay ink, and the bar thickens to 12 px with a `--day-b` yellow fill and the
  label becomes a yellow pill. Yellow text on a light background would fail contrast;
- one light haptic on entry. When motion is allowed, the bar pulses once per second.

**GO, 412 × 915** (rest over, or the first set). This is the only screen with a green fill.

```
┌────────────────────────────────────────────┐
│ ⌄                      A · 26:03 · 11/32   │
│ ▰▰▰▰▰▰▰▰▰▰▰▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱             │
│                         לחיצת חזה במוט     │
│             ( סט אחרון ) סט 4 מתוך 4 ●●●◐   │  the "סט אחרון" pill only on the last set
│                               ( ▶ עכשיו )  │  green pill, ink text
│                                            │
│        8        ×        80                │ 107  GO hero: the target, fitted to width
│      חזרות               ק״ג               │  20  unit captions, 16 px, ink-2
│                ✎ שינוי                     │  32  tap → AdjustSheet for this set
│                   בפעם הקודמת 80 × 7       │  26
│                  המנוחה נגמרה לפני 0:42    │  24  only when late (count-up, 1 Hz)
│                             ( עוד 30 שנ׳ ) │  52  only when late
│ ┌████████████████████████████████████████┐ │
│ │██████████████ ✓ סט 4 בוצע ██████████████│ │ 238  --go fill, --go-ink text
│ │██████████████  80 ק״ג × 8 ██████████████│ │
│ └████████████████████████████████████████┘ │
│ ⋯ עוד           פרטים ⌃          ↶ ביטול   │
└────────────────────────────────────────────┘
```

**REST · next exercise** (the "walk to the station" card)

```
┌────────────────────────────────────────────┐
│ ⌄                      A · 31:10 · 16/32   │
│ ▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱             │
│   ✓ לחיצת חזה הושלמה · 4/4 · 2,560 ק״ג נפח  │  26  success colour; replaces the exercise block
│                                    מנוחה   │
│                  1:58                      │ 140  hero at 0.85×
│ ━━━━━━━━━━━━━━━━━━────────────────────────  │
│ ┌─ הבא ──────────────────────────────────┐ │
│ │                       פרפר אחורי בכבל   │ │  24 px semibold
│ │            סט 1 מתוך 4 · 15 ק״ג × 12    │ │  18 px
│ │        [ מושב 3 ]   [ גובה פולי 14 ]    │ │  memo chips, 20 px, raised
│ └────────────────────────────────────────┘ │ 120
│  ( פחות 15 שנ׳ )            ( עוד 30 שנ׳ )  │
│ ┌────────────────────────────────────────┐ │
│ │ [+] 8 [−] × 80 ק״ג · ✓ לחיצת חזה · סט 4 │ │  the card names the OLD exercise
│ └────────────────────────────────────────┘ │
│ ┌────────────────────────────────────────┐ │
│ │       ✓ סט 1 בוצע · 15 ק״ג × 12         │ │ shrinks first (to 176)
│ └────────────────────────────────────────┘ │
│ ⋯ עוד           פרטים ⌃          ↶ ביטול   │
└────────────────────────────────────────────┘
```

- **GO · intro** (the first set of an exercise) keeps the station card between the state pill and the hero
  until the set is logged.
- **No memo:** the card shows the name and the set line only.
- **No memo and the exercise was never done before:** the card adds "הגדרה: פרטים ⌃" / "Setup: Details ⌃".

**WORKING (timed hold).** The colours are neutral: no yellow and no green.

```
│                        פלאנק · החזקה 2/3   │
│                                    החזקה   │
│                  0:23                      │ hero: counts down to the target (up if none)
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━──────────────    │ ink-2 bar
│                               יעד 0:45     │
│ ┌────────────────────────────────────────┐ │
│ │              ■ סיום החזקה              │ │ tonal
│ └────────────────────────────────────────┘ │
```

**Plausibility sheet** (bottom sheet; the set is not logged until a choice is made)

```
┌────────────────────────────────────────────┐
│                                 725 ק״ג?   │ 28 px
│                 בפעם הקודמת 72.5 ק״ג       │ 18 px
│ ┌────────────────────────────────────────┐ │
│ │                72.5 ק״ג                │ │ 64 px, primary (raised, ink, 2 px ink border)
│ └────────────────────────────────────────┘ │
│ ┌────────────────────────────────────────┐ │
│ │             725 ק״ג, זה נכון           │ │ 56 px, secondary
│ └────────────────────────────────────────┘ │
│                                   עריכה    │ text button → back to the keypad
└────────────────────────────────────────────┘
```

**Menu sheet (`⋯ עוד`)**, in this order:
1. "החלפת תרגיל" / "Replace exercise"
2. "אחר כך" / "Later", with the subtitle "התרגיל עובר לסוף האימון" / "Moves to the end of the workout"
3. "דילוג על הסט" / "Skip set"
4. "דילוג על התרגיל" / "Skip exercise"
5. "רשימת התרגילים" / "Exercise list"
6. "סיום אימון" / "End workout", in red

**DONE**

```
┌────────────────────────────────────────────┐
│                       ✓ אימון A הושלם      │ 28 px; with skips: amber icon, "האימון נגמר"
│          אימון שלישי השבוע · 2 שיאים חדשים  │ 18 px
│      32 סטים  ·  58 דק׳  ·  4,140 ק״ג (+3 %) │ 22 px tabular
│ ┌ [+] 14 [−] × 40 ק״ג · ✓ סט 4 נרשם ──────┐ │ last-set correction
│ ┌████████████ שמירה וסיום ████████████████┐ │ green, 64 px
│                    חזרה לסטים שדולגו        │ only with skips
│          (with skips: "סטים שדולגו לא יישמרו") │
└────────────────────────────────────────────┘
```

### 3.3 Colour per state

New tokens go in `src/styles/index.css`, next to the existing ones.

| Token | Dark | Light | Use |
|---|---|---|---|
| `--bg` | #100e0d (existing) | #f8f6f5 (existing) | every state; the background never floods with a state colour (no glare at night) |
| `--ink` | #f0eeea | #1c1716 | hero digits, labels |
| `--focus` | #F6D236 (existing) | — (do not use as text on light) | REST bar; REST · last 10 digits (dark only) |
| `--day-b` | — | #e6b816 (existing, fill only) | REST bar and REST · last 10 pill (light) |
| `--go` **new** | #4CC779 | #4CC779 | GO button fill, GO pill, GO bar |
| `--go-ink` **new** | #1C1716 | #1C1716 | text on `--go`; contrast 8.2 : 1 |
| `--go-edge` **new** | none | `rgb(28 23 22 / 0.16)` 1 px | GO button edge on light |
| `--pr` | #f45249 (existing) | existing light value | record card border and label |
| `--skip` **new** | #E0A030 | #9A6A00 | DONE icon with skips, "skipped" counts |
| tonal button | `--raised` fill, `--ink` text | `--surface` fill, `--ink` text | the primary button in REST and WORKING |

Yellow `#F6D236` with ink `#1C1716` gives 12.0 : 1, and green `#4CC779` with the same ink gives 8.2 : 1. The
card uses these exact pairs (§4.4), so the app and the card match.

### 3.4 Type

| Element | Size | Weight | Notes |
|---|---|---|---|
| REST hero | `--text-num-hero: clamp(120px, min(40vw, 18vh), 168px)` | 700 | `font-variant-numeric: tabular-nums`; `direction: ltr; unicode-bidi: isolate` |
| GO hero | `heroFontPx(label, widthPx)`, at most 112 px | 700 | pure function in `view.ts`: `min(112, width / emWidth(label))`, where `emWidth` = 0.58 per digit + 0.30 per dot + 0.70 for "×" + 0.5 gap |
| GO units | 16 px | 500 | "ק״ג" / "kg", "חזרות" / "reps", "לכל יד" / "per hand" from the weight mode; the hero's parts come from `heroLoadParts(step, locale)` → `{num, unit, reps}`, a sibling of the existing `weightLabel` logic |
| Exercise name | 24 px | 600 | at most 2 lines (1 at 360 px) |
| Sub-line, previous, late | 18 px | 400 | ink-2 |
| Primary label / sub-label | 28 / 18 px | 700 / 500 | |
| Utility row | 16 px | 500 | icons 24 px |

Nothing the owner needs during a set is smaller than 16 px.

### 3.5 Motion, haptics and sound

| Event | Visual | Time | Haptic (app visible) | Sound |
|---|---|---|---|---|
| LOG | the button morphs into a check; the set dot fills with a small pop; the bar resets | 240 ms | success (2 short) | none |
| REST → REST · last 10 | colour and label swap; bar pulse at 1 Hz | 120 ms | light, once | none, unless `guidedTicks` (3-2-1) is on |
| REST → GO | crossfade; green sweeps into the button from the start side | 240 ms | heavy, once | the existing A5-A5-E6 cue if `restSound` (QUIET route, §4.10) |
| Record (after the plausibility check) | the logged card gets the `--pr` border and "שיא חדש · …"; the label pops | 360 ms | heavy, then success 150 ms later | two-note rising chime if `restSound` |
| Exercise complete | the "✓ … הושלמה" line slides in | 240 ms | none extra | none |
| Undo | reverse crossfade | 120 ms | light | none |
| Steppers, chips | — | — | selection | none |
| DONE | crossfade | 360 ms | success | the existing finish cue |

- **Reduced motion:** no morph, sweep, pop or pulse; colour changes only.
- **Timers:** digits never roll; the countdown updates once per second.
- **Audio focus:** cues use WebAudio and never take exclusive audio focus, so the music keeps playing.
- **Settings:** haptics follow `restVibration`, and sounds follow `restSound`.

### 3.6 Moments

- **Logged.** The logged card shows the set as logged for the whole rest, with the reps stepper inline. If the
  set beats last time, it adds one line:
  - "חזרה אחת יותר מהפעם הקודמת" / "One rep more than last time";
  - "%d חזרות יותר מהפעם הקודמת" / "%d more reps than last time";
  - "%s ק״ג יותר מהפעם הקודמת" / "%s kg more than last time".
- **Record.** Records use the app's existing rules, and are evaluated only on plausible or confirmed values.
  - The card turns `--pr` with "שיא חדש · 82.5 ק״ג × 8" / "New record · 82.5 kg × 8".
  - The card's text line uses the same copy (§4.6), and the watch gets `pr: 1`.
- **Exercise complete.** It shows only in REST · next exercise: "✓ לחיצת חזה הושלמה · 4/4 · 2,560 ק״ג נפח" /
  "✓ Bench press done · 4/4 · 2,560 kg volume".
- **Last set.** The pill "סט אחרון" / "Last set" appears in GO, and the card title says "סט אחרון · 4/4".
- **Superset or drop set.** A 0 s transition goes straight to GO, labelled "סופרסט · 2/2 · בלי מנוחה" /
  "Superset · 2/2 · straight on". The logged card stays so the set can be corrected. It never shows overtime.
- **Unknown weight.** Logging is never blocked. The set is logged with "—", and the logged card highlights
  "משקל לסט 1?" / "Weight for set 1?" with a `+` that opens the keypad at the planned or last weight.

### 3.7 Plausibility check

`plausibility(value, ref)` is a pure function in `view.ts` with unit tests.

**Reference `ref`**, the first of:
1. this exercise's previous logged set in this session;
2. the planned weight;
3. last session's top set;
4. none.

**Weight is suspect** when any of these holds:
- `w > ref × 1.5`;
- `w > ref + 30 kg`;
- `w < ref / 2` **and** `ref − w ≥ 10 kg`;
- with no `ref`: `w > 400 kg`.

**Suggested weight.** The candidates are `w / 10`, `w × 10` and `w / 100`. Take the one closest to `ref`
that lies within ±25 % of it; if none does, take `ref`. Example: 725 against a `ref` of 70 → 72.5.

**Reps are suspect** when `r > 2 × repMax` **and** `r − repMax ≥ 5`. The suggestion is the planned reps (the
top of the range).

**When it runs:**
- **AdjustSheet / keypad confirm:** a sheet appears before the value is committed.
- **A value from the watch (`w`, `reps`):** the set is already logged, so the sheet opens as an edit the next
  time the app is visible.
- **Carrying a weight forward** to later sets waits for the answer.

**Copy:**

| he | en |
|---|---|
| %1$s ק״ג? | %1$s kg? |
| בפעם הקודמת %1$s ק״ג | Last time %1$s kg |
| המתוכנן %1$s ק״ג | Planned %1$s kg |
| %1$s ק״ג, זה נכון | %1$s kg, that's right |
| %1$d חזרות? המטרה %2$s | %1$d reps? Target %2$s |
| %1$d, זה נכון | %1$d, that's right |
| עריכה | Edit |

### 3.8 Corrections, swap, later, skip and undo

- **Reps of the logged set:** the inline `[−] n [+]` on the logged card (`SET_REPS`, as today), the shade's
  `רק 7 חזרות` (§4.7), or the watch's UP / DOWN.
- **Weight of the logged set:** tapping the logged card opens AdjustSheet for that set.
- **Target of the next set:** tap the GO hero or "✎ שינוי". AdjustSheet changes the pending values only.
- **Replace exercise:**
  - The list hides exercises done today. It ranks the same primary muscle first, then the same equipment
    available.
  - The remaining sets of the current exercise switch to the new one, with the same set count, target reps
    and rest. The weight is the new exercise's last logged weight, or unknown.
  - Logged sets stay. This needs a new repository operation, `replaceSessionExercise(sessionId,
    exerciseIndex, exerciseId)` (§6.2).
- **Later:** moves the current exercise's remaining sets to the end of the session
  (`moveSessionExerciseToEnd`), then `JUMP_TO` the next unfinished set. It is hidden on the last exercise.
- **Plan changes:** after a replace, later or skip, JS calls `start(plan, snapshot)` again with the same
  `sessionId` (today's contract), and native resets its mirror to the new `stepIndex`.
- **Undo:** the utility row's `↶ ביטול` shows a caption for 4 s after any step, then just "↶ ביטול". The
  steps it can undo are LOG, the reps and weight edits, skips, `+30 s` and `−15 s`.

### 3.9 Screen awake and accidental taps

- **New setting `screenAwake: 'smart' | 'always' | 'off'`** (migration in §6.4).
- **`smart`, the new default**, holds the wake lock only:
  - in the last 15 s of a rest;
  - for the first 60 s of GO;
  - for the whole of WORKING;
  - while a sheet or the keypad is open;
  - for 10 s after any tap.
  
  The rest of the time the system timeout applies and the phone locks, which is the owner's normal state,
  with the card on the lock screen.
- **Tap guard:** the primary button ignores taps for 500 ms after the page becomes visible, and LOG follows
  the 2 s guard (§2.5). There is no proximity sensor in v3.

### 3.10 App copy

| Key (`focus/strings.ts`) | he | en |
|---|---|---|
| stateRest | מנוחה | Rest |
| stateGetReady | מתכוננים | Get ready |
| stateGo | עכשיו | Go |
| stateHold | החזקה | Hold |
| nextLine | הבא: %s | Next: %s |
| previous | בפעם הקודמת %s | Last time %s |
| lateLine | המנוחה נגמרה לפני %s | Rest ended %s ago |
| primaryLog | ✓ סט %d בוצע | ✓ Set %d done |
| primaryHoldStart | ▶ התחלת החזקה | ▶ Start hold |
| primaryHoldEnd | ■ סיום החזקה | ■ End hold |
| restLess | פחות 15 שנ׳ | −15 s |
| restMore | עוד 30 שנ׳ | +30 s |
| loggedCard | ✓ סט %d נרשם | ✓ Set %d logged |
| reps | חזרות | reps |
| change | ✎ שינוי | ✎ Change |
| lastSet | סט אחרון | Last set |
| superset | סופרסט · %s · בלי מנוחה | Superset · %s · straight on |
| exerciseDone | ✓ %1$s הושלמה · %2$s · %3$s ק״ג נפח | ✓ %1$s done · %2$s · %3$s kg volume |
| stationNext | הבא | Next |
| stationSetup | הגדרה: פרטים ⌃ | Setup: Details ⌃ |
| record | שיא חדש · %s | New record · %s |
| weightUnknown | משקל לסט %d? | Weight for set %d? |
| undo | ↶ ביטול | ↶ Undo |
| undoCaption | ↶ ביטול · %s | ↶ Undo · %s |
| fromWatch | (מהשעון) | (from the watch) |
| fromNotification | (מההתראה) | (from the notification) |
| details | פרטים | Details |
| more | עוד | More |
| holdLine | החזקה %1$s · יעד %2$s | Hold %1$s · target %2$s |
| doneTitle | ✓ אימון %s הושלם | ✓ Workout %s complete |
| doneTitleSkips | האימון נגמר | Workout over |
| doneLoggedSkipped | %1$d סטים נרשמו · %2$d דולגו | %1$d sets logged · %2$d skipped |
| doneSkippedNote | סטים שדולגו לא יישמרו | Skipped sets are not saved |
| doneSave | שמירה וסיום | Save and finish |
| doneBack | חזרה לסטים שדולגו | Back to skipped sets |
| menuReplace | החלפת תרגיל | Replace exercise |
| menuLater | אחר כך | Later |
| menuLaterSub | התרגיל עובר לסוף האימון | Moves to the end of the workout |
| menuSkipSet | דילוג על הסט | Skip set |
| menuSkipExercise | דילוג על התרגיל | Skip exercise |
| menuList | רשימת התרגילים | Exercise list |
| menuEnd | סיום אימון | End workout |

### 3.11 Classic mode: minimum changes

Classic mode is the list view (`WorkoutPage`).
1. **A sticky bottom bar** "✓ סט 2 · 70 ק״ג × 10" / "✓ Set 2 · 70 kg × 10" dispatches LOG for the current
   set, so classic is also one tap. It sits above the RestDock.
2. **RestDock and RestScoreboard:**
   - they use the same `−15 s` / `+30 s` words;
   - at 0 they turn green with "עכשיו · סט 3" and the late line, instead of disappearing;
   - the scoreboard's centre button becomes `✓ סט 3 בוצע`, and pause moves into its `⋯`.
3. **The same plausibility sheet, record rules and strings** as focus mode (shared module).
4. The rest-timer tool card follows §4.17.

Nothing else in classic changes in v3.

### 3.12 Accessibility

- **State changes:** one polite live region announces each state change ("מנוחה, 3 דקות", "עכשיו, סט 3")
  once. The countdown is not announced every second (Android 16 deprecates announcement events in favour
  of live regions [verified]).
- **Font scale:** at 200 % the shrinking order (§3.1) applies. The hero uses `px`, so it does not scale
  further, and the labels wrap to at most 2 lines.
- **Touch targets:** every target is at least 48 × 48 px, and the stepper buttons are 56 px.

---

## 4. The notification system

### 4.1 Inventory

**Ids.** The ids stay in their blocks (`src/core/notificationIds.ts`; the test assigns every non-RestTimer
Java file to 7400–7499).

| Id | What | Owner |
|---|---|---|
| 7401 | the workout card (ongoing while live; a normal notification at DONE) | `WorkoutNotifications` |
| 7302 | the rest-over alert, shared with the rest timer, so the two can never double | `WorkoutNotifications` during a session, `RestTimerNotifications` otherwise |
| 7301 | the rest-timer tool's countdown | `RestTimerNotifications` |
| **7404** | the live-activity card (new; the critique's 7501 is outside every block) | `LiveActivityNotifications` (new) |
| **7405** | "Still going?" (new) | `LiveActivityNotifications` |

**Request codes.**
- 7420–7428 and 7430–7431 exist today.
- New: **7432** `REQ_LOG`, **7433** `REQ_REPS`, **7434** `REQ_PILL_LOG`, **7435** `REQ_PILL_MORE`,
  **7436** `REQ_HOLD_END`, and **7440–7449** for the live activity.

**Channels.** A channel's importance cannot be changed after creation, which is why the v2 ids are new.

| Channel id | Name (he / en) | Importance | Sound / vibration | Lock screen | Notes |
|---|---|---|---|---|---|
| `forma_workout_session_v2` **new** | אימון פעיל / Active workout | **DEFAULT** | none / none; no badge | PUBLIC | card 7401. DEFAULT "shows everywhere, makes noise, but does not visually intrude"; without a sound it makes none [verified]. Replaces `forma_workout_session` (LOW), which is deleted |
| `forma_rest_countdown_v2` **new** | טיימר מנוחה / Rest timer | DEFAULT | none / none | PUBLIC | 7301. Replaces `forma_rest_countdown` (LOW) |
| `forma_live_activity` **new** | פעילות חיה / Live activity | DEFAULT | none / none | PUBLIC | 7404 |
| `forma_live_activity_check` **new** | בדיקת פעילות / Activity check | DEFAULT | default sound | PUBLIC | 7405 |
| `forma_rest_done_v2`, `_sound_v2`, `_alarm_v2`, `_vibrate`, `_silent` (existing) | unchanged | HIGH / … | per the rest-alert mode | PUBLIC | 7302 on the LOUD route |
| `forma_workout_rest_quiet` (existing) | unchanged | DEFAULT | silent | PUBLIC | 7302 on the QUIET route |

**Channel description** for `forma_workout_session_v2`:
- he: "הכרטיס של האימון: מנוחה, הסט הבא וכפתורים. בלי צליל."
- en: "The workout card: rest, next set and buttons. No sound."

### 4.2 Choosing the rendering: LIVE or CLASSIC

**When to decide:**
- at session start;
- when the app returns to the foreground (`refreshCard()` from JS);
- when the "Notification style" setting changes;
- when the owner returns from the Live Updates settings page.

The choice is **never** remade per update, so the card never flips style mid-rest.

```
if SDK_INT < 36                               → CLASSIC
else if settings.notificationStyle == 'card'  → CLASSIC
else if !nm.canPostPromotedNotifications()    → CLASSIC        (Live Updates off, or not supported)
else:
    n = buildLive(view)
    if !n.hasPromotableCharacteristics()      → CLASSIC + log  (a builder bug; never expected)
    post n; then check now and again after 1 s:
        promoted = (active(7401).flags & FLAG_PROMOTED_ONGOING) != 0
    if !promoted                              → CLASSIC for the rest of this session
                                                (an OEM may refuse: "OEMs can enforce additional criteria" [verified])
    else                                      → LIVE
```

**How it is read:**
- `FLAG_PROMOTED_ONGOING` is read by reflection from `Notification.class`, as `NotificationShotsTest` already
  does. If the field is missing, the card counts as not promoted.
- `hasPromotableCharacteristics()` only checks the shape of the notification, not whether the user turned
  Live Updates off [verified]. That is why the flag check exists.
- On 36.0 our emulator reports the promoted permission as false [pipeline], so it always takes CLASSIC there.

**What JS learns:**
- `WorkoutSessionPermissions` gains `liveCard: 'promoted' | 'classic' | 'none'`, which is what is actually
  shown.
- The existing `promoted: 'granted' | 'denied' | 'unsupported'` keeps its meaning (`canPostPromotedNotifications`).
- A plugin event `'card'` fires when `liveCard` changes.

**Settings rows** (§4.21):
- "סגנון ההתראה" / "Notification style": `אוטומטי` / `Automatic` (default) or `כרטיס צבעוני` /
  `Colour card`.
- "עדכונים חיים" / "Live Updates" opens
  `Intent(Settings.ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS).putExtra(Settings.EXTRA_APP_PACKAGE, pkg)`
  [verified]. On `ActivityNotFoundException` it falls back to `ACTION_APP_NOTIFICATION_SETTINGS`.

### 4.3 LIVE (Android 16+, promoted)

The Live Update requirements are met as follows [verified]:
- the style is ProgressStyle;
- `POST_PROMOTED_NOTIFICATIONS` is already in the manifest;
- promotion is requested;
- the card is ongoing and has a title;
- there is **no** custom content view, it is **not** colourised, it is not a group summary, and the channel
  is not IMPORTANCE_MIN.

Promoted cards are "expanded by default" and "uncollapsible", and appear at the top of the shade, on the
lock screen and as a status-bar chip [verified].

**Builder.** The card uses the platform `Notification.Builder`, because ProgressStyle is API 36.

```java
Notification.Builder b = new Notification.Builder(ctx, CH_SESSION_V2)
    .setSmallIcon(WorkoutIcons.small(view))            // §4.18
    .setContentTitle(title).setContentText(text).setSubText(sub)
    .setOngoing(true).setOnlyAlertOnce(true).setLocalOnly(true)
    .setVisibility(Notification.VISIBILITY_PUBLIC)
    .setCategory(Notification.CATEGORY_WORKOUT)
    .setColor(color(view)).setColorized(false)
    .setContentIntent(openFocus).setDeleteIntent(dismissed(phaseKey))
    .setWhen(when).setShowWhen(showWhen).setUsesChronometer(chrono).setChronometerCountDown(countDown)
    .setStyle(progressStyle(view));
addActions(b, view);                                   // §4.7
b.addExtras(promotionExtras(ctx, chipText));           // see below
```

**`promotionExtras`.**
- Build a throwaway `NotificationCompat.Builder(ctx, CH_SESSION_V2)` with
  `.setRequestPromotedOngoing(true)`, plus `.setShortCriticalText(chipText)` when the state has one.
- Copy its `build().extras` into the platform builder.
- No extra key is hard-coded: androidx.core 1.17 writes them, and the pipeline proves they work (s03 is
  promoted, and s06's chip shows "סט 3").

**ProgressStyle per state.**

| State | Segments | Progress | Tracker icon | Colour |
|---|---|---|---|---|
| REST | one `Segment(restSec)` | `restSec − left` (s) | `ic_track_rest` (hourglass) | `ws_accent` |
| GO | one `Segment(1)` | 1 (full) | `ic_track_go` (play) | `ws_go_bar` |
| WORKING (hold) | one `Segment(holdSec)` | elapsed (s) | `ic_track_hold` | `ws_hold_bar` (ink-2 grey) |

- The bar **is the timer**: it fills from the start side and reaches the end at GO.
- Workout progress moves to the subtext.
- There are no Points in v3.

**Chip.** `setShortCriticalText` takes precedence, then the chronometer, which shows "as long as it is
positive"; suggested at most 7 characters [verified].

| State | Chip | How |
|---|---|---|
| REST | countdown "1:23" | `when = restEndsAt`, `usesChronometer`, `chronometerCountDown`, no short text |
| GO, GO · late | "סט 3" / "Set 3" | `setShortCriticalText`; the header still counts up from `restEndsAt` |
| GO · intro (ready) | "סט 1" / "Set 1" | short text; `showWhen(false)` |
| WORKING (hold) | hold countdown "0:23" | `when = phaseStartedAt + holdSec·1000`, count-down |
| WORKING · paused | frozen "0:23" | short text; no chronometer |
| Timed GO | "החזקה 2" / "Hold 2" | short text |

**Updates.**
- ProgressStyle progress does not animate by itself. The card is re-posted every **5 s while the screen is
  interactive** (`PowerManager.isInteractive()`), and once on `ACTION_SCREEN_ON` and `ACTION_USER_PRESENT`,
  through a receiver the service registers.
- It is also re-posted on every state change, and at `restEndsAt` from the exact alarm.
- Nothing is re-posted while the screen is off. The chronometer in the header and the chip ticks by itself.
- At most 12 re-posts a minute keeps well clear of the update rate limit [verified].

**MetricStyle** (Android 17) is **not used in v3**. It needs compileSdk 37, and the owner's phone runs
Android 16. It is a follow-up behind `SDK_INT >= 37` (§6.6, R8).

### 4.4 CLASSIC (Android 8–15, and 16+ when not promoted)

**Builder.**

```java
new Notification.Builder(ctx, CH_SESSION_V2)               // API 24–25: no channel; PRIORITY_DEFAULT, no sound
    .setSmallIcon(WorkoutIcons.small(view))
    .setStyle(new Notification.DecoratedCustomViewStyle())
    .setCustomContentView(collapsed(view))                 // notif_workout_collapsed.xml
    .setCustomBigContentView(expanded(view))               // notif_workout_expanded.xml
    .setSubText(sub).setShowWhen(false)                    // the hero is the clock: no tiny duplicate in the header
    .setColor(cardColor(view)).setColorized(isForegroundCard)
    .setOngoing(true).setOnlyAlertOnce(true).setLocalOnly(true)
    .setVisibility(Notification.VISIBILITY_PUBLIC).setCategory(CATEGORY_WORKOUT /* 30+, else PROGRESS */)
    .setContentIntent(openFocus).setDeleteIntent(dismissed(phaseKey));
addActions(b, view);                                       // the expanded card's action row
```

No promotion is requested: a custom view disqualifies the card anyway.

**Size limits.** "Collapsed view layouts are limited to as little as 48 dp, heads-up view layouts … 88 dp,
and expanded view layouts … 252 dp" [verified]. Both layouts are designed to those floors.

**Collapsed layout** (48 dp, RTL):

| Part | Size | Content |
|---|---|---|
| Hero, at the start | `Chronometer`, **26 dp** set with `setTextViewTextSize(COMPLEX_UNIT_DIP)` so font scale cannot overflow the 48 dp row | `android:textDirection="ltr"`, bold, tabular. REST: `setChronometer(id, base, null, true)` plus `setChronometerCountDown(id, true)`, with `base = elapsedRealtime() + (restEndsAt − now)`. GO: count-up from `restEndsAt`. Hold: countdown |
| Middle | title 14 sp bold, 1 line; text 12 sp, 1 line; both ellipsise at the end | the short strings (§4.20) |
| Primary pill, at the end | 36 dp tall, `setOnClickPendingIntent` → broadcast LOG | "✓ סט 3" |
| Second pill | 36 dp tall, outlined | "עוד 30" (REST, GO · late); hidden in GO · intro and in holds |

**Expanded layout** (at most 252 dp; about 160 dp used):

| Part | Size |
|---|---|
| State label | 14 sp: "מנוחה" / "עכשיו" / "החזקה" |
| Hero chronometer | **44 dp** (dip) |
| Title | 20 sp |
| Text | 14 sp |
| Bar | `ProgressBar` 8 dp (`setProgressBar`), filled with elapsed time |

The system draws the action row below it (§4.7).

**Colour.**
- The layout root paints the state colour with `setInt(root, "setBackgroundResource", …)`: `bg_card_rest`
  #F6D236, `bg_card_go` #4CC779, `bg_card_hold` #EDE6D6.
- Every text colour is fixed at `ws_on_card` #1C1716.
- When the card is the foreground-service notification, `setColorized(true)` with the same colour also
  tints the system header and the action row.
- When it is not colourised, the painted content still shows the state colour. The guide warns against
  background *images*; this is a flat colour with fixed dark text, so it reads the same in both themes.

**Fallback for lock-screen taps.**
- If device check D2 shows that the pill needs an unlock on the keyguard, switch the constant
  `CLASSIC_COMPACT_ACTIONS` on.
- The card then uses `Notification.DecoratedMediaCustomViewStyle` with **no media session** and
  `setShowActionsInCompactView(0, 1)`, so the collapsed card shows the ✓ and +30 action icons.
- No other change is needed [device].

### 4.5 Samsung One UI 8: Now Bar and Live notifications [reported]

**What is reported:**
- One UI 8 shows third-party Live Updates as "Live notifications" in the Now Bar and the status bar.
- In the beta this needed the developer option "Live notifications for all apps".
- The first third-party app in the Now Bar on stable One UI 8.0 was a delivery app (October 2025).
- The user can turn it off per app under Settings › Notifications › Live notifications.
- There is no official Samsung developer documentation for this; sources in §7.

**What the code does.**
- Samsung gets no special code. §4.2 handles it: if One UI promotes the card, `FLAG_PROMOTED_ONGOING` is set
  and LIVE is used (the Now Bar shows our chip and card). Otherwise CLASSIC is used.
- Whether a **sideloaded** app is promoted on One UI 8 is unknown [device] (§6.6, R1).

**What the owner sees on the S23 Ultra:**
- **If promoted:** the Now Bar on the lock screen shows the music and Spotter; Samsung lets the user swipe
  between them [reported]. The chip shows in the status bar.
- **If not promoted:** the colourised CLASSIC card shows under the media player in the shade and on the lock
  screen, as long as the lock-screen notification style shows cards rather than icons [device].
- **Colourising:** One UI's handling of colourised foreground-service cards is unknown [device]. The painted
  content keeps the state colour either way.

### 4.6 Per-state content

The same strings are used in LIVE and CLASSIC unless a row says otherwise. Keys are in §4.20.
- `{set}` is "3/4".
- `{load}` is "80 ק״ג × 8" / "80 kg × 8"; bodyweight is "משקל גוף × 12" / "Bodyweight × 12"; a timed set is
  "0:45".
- `{memo}` is the step memo (§6.2).
- The plan's locale picks the resources, as today.

**REST** (same exercise; set 2 logged with 8 reps; next set 3/4)

| Field | he | en | API |
|---|---|---|---|
| small icon | hourglass | hourglass | `ic_stat_rest` |
| title | הבא: סט 3/4 · 80 ק״ג × 8 | Next: set 3/4 · 80 kg × 8 | `ws_title_rest` |
| text | לחיצת חזה · נרשמו 8 חזרות | Bench press · 8 reps logged | `ws_text_logged` (plurals; one rep: "נרשמה חזרה אחת" / "1 rep logged"); timed: `ws_text_logged_time` |
| text, after a record | שיא חדש · 82.5 ק״ג × 8 | New record · 82.5 kg × 8 | `ws_text_pr` |
| subtext | תרגיל 3/8 · 11/32 סטים | Exercise 3/8 · 11/32 sets | `ws_sub_progress`; phase 2b prefixes "♥ 128 · " |
| time | countdown to `restEndsAt` | same | LIVE: header + chip; CLASSIC: hero |
| colour | yellow | yellow | LIVE `setColor(ws_accent)`; CLASSIC `bg_card_rest` |
| actions | ✓ סט 3 בוצע · עוד 30 שנ׳ · רק 7 חזרות | ✓ Set 3 done · +30 s · Only 7 reps | §4.7 |
| collapsed (CLASSIC) | "הבא: 80 ק״ג × 8" / "לחיצת חזה · סט 3/4" | "Next: 80 kg × 8" / "Bench press · set 3/4" | `ws_title_rest_short`, `ws_text_rest_short` |

**REST · next exercise** (the last set of bench press is logged; the next set is the cable reverse fly)

| Field | he | en |
|---|---|---|
| title | הבא: פרפר אחורי בכבל | Next: Cable reverse fly |
| text | סט 1/4 · 15 ק״ג × 12 · גובה פולי 14 · מושב 3 | Set 1/4 · 15 kg × 12 · גובה פולי 14 · מושב 3 |
| reps action | רק 7 חזרות (refers to the logged bench-press set) | Only 7 reps |
| collapsed | "הבא: פרפר אחורי בכבל" / "15 ק״ג × 12 · גובה פולי 14" | "Next: Cable reverse fly" / "15 kg × 12 · גובה פולי 14" |

Everything else is as in REST.

**GO** (rest over)

| Field | he | en | API |
|---|---|---|---|
| small icon | play | play | `ic_stat_go` |
| title | זמן לסט 3/4 · 80 ק״ג × 8 | Time for set 3/4 · 80 kg × 8 | `ws_title_go` |
| title, last set | סט אחרון · 4/4 · 80 ק״ג × 8 | Last set · 4/4 · 80 kg × 8 | `ws_title_go_last` |
| text | לחיצת חזה · המנוחה נגמרה | Bench press · Rest over | `ws_text_go_late` |
| text, superset | סופרסט · 2/2 · בלי מנוחה | Superset · 2/2 · straight on | `ws_text_go_superset` |
| subtext | as REST | | |
| time | counts **up** from `restEndsAt` | same | LIVE header; CLASSIC hero |
| chip | סט 3 | Set 3 | `ws_chip_go` |
| colour | green | green | LIVE `setColor(ws_go)`; CLASSIC `bg_card_go` |
| actions | ✓ סט 3 בוצע · עוד 30 שנ׳ · רק 7 חזרות | ✓ Set 3 done · +30 s · Only 7 reps | `+30 s` from GO sets `restEndsAt = now + 30 s` → back to REST |
| collapsed (CLASSIC) | "עכשיו: 80 ק״ג × 8" / "לחיצת חזה · סט 3/4" | "Now: 80 kg × 8" / "Bench press · set 3/4" | `ws_title_go_short` |

The card never escalates while late: no re-alert, no colour change and no sound. The alert from the rest end
times out after 60 s (§4.10).

**GO · intro** (phase `ready`: the first set of the workout, or after a skip or jump)

| Field | he | en |
|---|---|---|
| title | לחיצת חזה · סט 1/4 | Bench press · Set 1/4 |
| text | 80 ק״ג × 8 · גובה פולי 14 | 80 kg × 8 · גובה פולי 14 |
| time | none (`setShowWhen(false)`); CLASSIC hero shows the load "80×8" in place of a clock | same |
| chip | סט 1 | Set 1 |
| actions | ✓ סט 1 בוצע | ✓ Set 1 done |

There is no `+30 s` and no reps action, because no rest is running and no set is logged.

**Timed set in REST or GO** (the next set is a hold)

| Field | he | en |
|---|---|---|
| title | זמן להחזקה 2/3 · 0:45 (GO) / הבא: החזקה 2/3 · 0:45 (REST) | Time for hold 2/3 · 0:45 / Next: hold 2/3 · 0:45 |
| primary action | ▶ החזקה 2 | ▶ Hold 2 |
| chip (GO) | החזקה 2 | Hold 2 |

**WORKING (manual hold)**

| Field | he | en | API |
|---|---|---|---|
| small icon | stopwatch | stopwatch | `ic_stat_hold` |
| title | פלאנק · החזקה 2/3 | Plank · Hold 2/3 | `ws_title_hold` |
| text | יעד 0:45 | Target 0:45 | `ws_text_hold` |
| time | countdown to the target end (count-up when there is no target) | same | |
| colour | neutral (`ws_hold_bar`; CLASSIC `bg_card_hold`) | | |
| actions | ■ סיום החזקה | ■ End hold | LOG |

**WORKING (auto pace, phase 4)** follows V3 §9.4 and §10.4 row 44.

| Field | he | en |
|---|---|---|
| title | מותח כופף ירך · ימין | Hip flexor stretch · Right |
| text | הבא: שמאל | Next: Left |
| time | hold countdown | same |
| actions | השהיה · דילוג | Pause · Skip |
| paused | icon `ic_stat_pause`; chip = frozen time; actions המשך · דילוג | Resume · Skip |

Quiet rests show as REST with no alert.

**DONE** (a normal notification: not ongoing, not promoted, foreground service stopped)

| Field | he | en | API |
|---|---|---|---|
| small icon | check | check | `ic_stat_done` |
| title | האימון הושלם · 32 סטים | Workout complete · 32 sets | `ws_title_done` |
| title, with skips | האימון נגמר · 6 מתוך 32 סטים | Workout over · 6 of 32 sets | `ws_title_done_skips` |
| text | 58 דק׳ · הקשה לשמירה | 58 min · Tap to save | `ws_text_done` |
| actions | ↶ ביטול סט אחרון | ↶ Undo last set | broadcast → native undo; the service restarts (§4.12) |
| flags | `setOngoing(false)`, `setAutoCancel(true)`, no promotion request, no chronometer, BigTextStyle, `setTimeoutAfter(3 h)` | | posted after `stopForeground(STOP_FOREGROUND_DETACH)` |

### 4.7 Actions and receivers

| Action | Label he / en | Shown in | Intent | Command |
|---|---|---|---|---|
| log | ✓ סט %d בוצע / ✓ Set %d done | REST, GO, GO · intro | broadcast `REQ_LOG` 7432 | `log` |
| hold start | ▶ החזקה %d / ▶ Hold %d | REST / GO before a hold | broadcast `REQ_LOG` | `log` (= TAP start) |
| hold end | ■ סיום החזקה / ■ End hold | WORKING (manual) | broadcast `REQ_HOLD_END` 7436 | `log` |
| more | עוד 30 שנ׳ / +30 s | REST, GO · late | broadcast `REQ_PLUS` 7424 | `adjustRest v=30` |
| reps | רק %d חזרות / Only %d reps (plurals: "רק חזרה אחת" / "Only 1 rep") | REST, GO after a reps set, when the logged reps are at least 2 | broadcast `REQ_REPS` 7433 | `reps v = logged − 1` (absolute, so a duplicate within 1.5 s is dropped) |
| pause / resume | השהיה / המשך · Pause / Resume | auto pace | broadcast | `pause` / `resume` |
| skip | דילוג / Skip | auto pace | broadcast `REQ_SKIP` 7425 | as today |
| undo | ↶ ביטול סט אחרון / ↶ Undo last set | DONE | broadcast `REQ_UNDO` 7426 | `undo` |
| pill log / pill more | ✓ סט %d / ✓ Set %d · עוד 30 / +30 | CLASSIC collapsed | `setOnClickPendingIntent`, `REQ_PILL_LOG` 7434 / `REQ_PILL_MORE` 7435 | `log` / `adjustRest v=30` |

- **Order.** Actions are added in this order: primary, then more, then reps. In RTL the primary sits
  rightmost, next to the title.
- **No unlock needed.** Every action is a **broadcast** `PendingIntent` (`FLAG_IMMUTABLE`), and none sets
  `setAuthenticationRequired`. Only actions that "launch an activity or send a direct reply" need an unlock
  [verified], so all of them work on the lock screen.
- **Content tap.** It opens focus mode, which is an activity, so it needs an unlock. That is correct.
- **Repeated reps taps.** Each processed tap re-renders the label (7 → 6). Values are absolute, so a quick
  double tap sends 7 twice and the second is dropped.
- **Undo in the shade.** Only the DONE card has it. A mistaken `✓` during a set is covered by the 2 s guard
  (§2.5). Otherwise it is one tap in the app, or BACK on the watch.

### 4.8 Mock-ups

**Status bar** (left: clock and chip; right: system icons)

```
LIVE  REST        12:04 ( ⧗ 1:23 )                          ▾ ✦ 87%
LIVE  GO          12:06 ( ▶ סט 3 )                          ▾ ✦ 87%
LIVE  HOLD        12:10 ( ⏱ 0:23 )                          ▾ ✦ 87%
CLASSIC REST      12:04 ⧗ ♫                                 ▾ ✦ 87%     (icon only; DEFAULT shows icons)
CLASSIC GO        12:06 ▶ ♫                                 ▾ ✦ 87%
today (LOW)       12:04 ♫                                    ▾ ✦ 87%     (no Spotter icon: E2)
```

**LIVE, REST, shade and lock screen** (expanded and uncollapsible [verified])

```
┌─────────────────────────────────────────────────┐
│ ⧗ Spotter · תרגיל 3/8 · 11/32 סטים · 1:23       │  header: icon, subtext, countdown
│                       הבא: סט 3/4 · 80 ק״ג × 8   │  title
│                      לחיצת חזה · נרשמו 8 חזרות   │  text
│ ──────────────────⧗━━━━━━━━━━━━━━━━━━━━━━━━━━━━ │  bar fills from the start (right) with time
│  [רק 7 חזרות]      [עוד 30 שנ׳]     [✓ סט 3 בוצע] │
└─────────────────────────────────────────────────┘
```

**LIVE, GO**

```
┌─────────────────────────────────────────────────┐
│ ▶ Spotter · תרגיל 3/8 · 11/32 סטים · 0:42       │  header counts up since the rest ended
│                     זמן לסט 3/4 · 80 ק״ג × 8     │
│                       לחיצת חזה · המנוחה נגמרה   │
│ ▶━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ │  full, green
│  [רק 7 חזרות]      [עוד 30 שנ׳]     [✓ סט 3 בוצע] │
└─────────────────────────────────────────────────┘
```

**CLASSIC, collapsed** (yellow REST and green GO)

```
┌─────────────────────────────────────────────────┐
│ [עוד 30] [✓ סט 3]   הבא: 80 ק״ג × 8        1:23  │  26 dp hero at the start
│                     לחיצת חזה · סט 3/4           │
└─────────────────────────────────────────────────┘
┌▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓┐
│ [עוד 30] [✓ סט 3]   עכשיו: 80 ק״ג × 8      0:42  │  green card, count-up
│                     לחיצת חזה · סט 3/4           │
└▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓┘
```

**CLASSIC, expanded, REST**

```
┌─────────────────────────────────────────────────┐
│ ⧗ Spotter · תרגיל 3/8 · 11/32 סטים           ⌃  │  system header (no time)
│                                        מנוחה    │  14 sp
│                                         1:23    │  44 dp
│                        הבא: סט 3/4 · 80 ק״ג × 8 │  20 sp
│                       לחיצת חזה · נרשמו 8 חזרות │  14 sp
│ ────────────────────────━━━━━━━━━━━━━━━━━━━━━━━ │  8 dp, elapsed from the start
│  [רק 7 חזרות]      [עוד 30 שנ׳]     [✓ סט 3 בוצע] │  system action row
└─────────────────────────────────────────────────┘
```

**Lock screen, CLASSIC, with music** (Android 12–15 Pixel layout; the media player always sits on top)

```
            12:04
      יום שלישי, 9 בדצמבר
┌─────────────────────────────────────────────────┐
│ ♫ Spotify · Song name                  ⏮  ⏸  ⏭  │
└─────────────────────────────────────────────────┘
┌─────────────────────────────────────────────────┐
│ [עוד 30] [✓ סט 3]   הבא: 80 ק״ג × 8        1:23  │  yellow, collapsed; one tap on a pill
│                     לחיצת חזה · סט 3/4           │  (fallback: compact actions, §4.4)
└─────────────────────────────────────────────────┘
```

**Rest-over alert** (heads-up when unlocked; on the lock screen when locked)

```
┌─────────────────────────────────────────────────┐
│ ▶ Spotter · עכשיו                               │
│                     זמן לסט 3/4 · 80 ק״ג × 8     │
│                                    לחיצת חזה    │
│                                  [עוד 30 שנ׳]   │
└─────────────────────────────────────────────────┘
```

**DONE**

```
┌─────────────────────────────────────────────────┐
│ ✓ Spotter                                       │
│                       האימון הושלם · 32 סטים     │
│                          58 דק׳ · הקשה לשמירה    │
│                              [↶ ביטול סט אחרון] │
└─────────────────────────────────────────────────┘
```

**Samsung Now Bar, if promoted** (layout [reported]; checked on the device, D6)

```
lock screen bottom:   ( ♫ Song name  ⏸ )  ( ⧗ Spotter 1:23 )     ← swipe between
```

### 4.9 Lock screen, public version and always-on display

- **Visibility.** `VISIBILITY_PUBLIC` on the notification and on the channel makes the full card, with its
  actions, the public version. There is no separate `setPublicVersion`: workout content is not sensitive.
  The owner can still hide the channel from the lock screen per channel [verified].
- **Why it shows now.** It is on the lock screen because the channel is DEFAULT; today, at LOW, it is not
  [pipeline]. The pipeline asserts a lock-screen row for 7401 in every live state (AC-N2).
- **One tap without unlock.** Broadcast actions and pills (§4.7) handle it. Whether a collapsed-view pill
  fires on the keyguard is checked in D2, with the compact-actions fallback ready.
- **Always-on display.** No special work. The per-state small icon is the signal (hourglass or play), and
  nothing animates. Whether Pixel or One UI always-on displays show the chip or a Live Update is [device]
  (D7).

### 4.10 The rest-end alert (7302)

**Routes** (`WorkoutSession.alertRoute`, unchanged; exactly one signal per rest end):

| Route | When | Phone | Watch |
|---|---|---|---|
| LOUD | Spotter hidden and the watch app not open | 7302 on the rest-done channel for the owner's mode (sound / alarm / vibrate / silent); heads-up on HIGH | the Garmin mirrors 7302: 1 buzz [device] |
| QUIET | Spotter on screen | 7302 on `forma_workout_rest_quiet` (silent); the app plays the cue | none |
| NONE | the watch app is open | no 7302 | the watch app buzzes once, from its own countdown |

**Content:**

| Field | he | en |
|---|---|---|
| small icon | play (`ic_stat_go`) | |
| title | זמן לסט 3/4 · 80 ק״ג × 8 | Time for set 3/4 · 80 kg × 8 |
| text | לחיצת חזה (next exercise: "פרפר אחורי בכבל · גובה פולי 14") | Bench press |
| action | עוד 30 שנ׳ | +30 s |
| flags | `CATEGORY_ALARM`, `VISIBILITY_PUBLIC`, colour `ws_go`, `setTimeoutAfter(60 s)` (`ALERT_TIMEOUT_MS`, was 5 min), not local-only (it should reach the watch), **no bidi control characters** in any label | |

**Behaviour:**
- **Actions.** The alert carries only `+30 s`. At the rest end the set has not happened yet, so a `✓` here
  would invite logging a set before doing it. The GO card carries `✓` from the same moment.
- **Cancelling.** The alert is cancelled on any LOG, on `+30 s` (which re-arms the exact alarm), on undo, and
  at session end.
- **No doubling.**
  - The card never alerts: its channel has no sound, and it uses `setOnlyAlertOnce(true)`.
  - Only one class owns 7302 at a time.
  - REST · last 10 posts nothing.
  - The watch route is either the mirrored alert or the watch app, never both.
- **Android 15+ cooldown.** Cooldown "reduces the appearance, sound volume and vibration intensity for
  repetitive notifications for up to two minutes". Critical audio and haptic notifications are exempt, and
  the user can turn cooldown off [verified]. Back-to-back alerts can be under 2 minutes apart.
  - Device check D5 compares two 60 s rests.
  - If the second alert is weaker, switch `NATIVE_REST_CUE` on. `WorkoutSession.onAlarm` then plays the cue
    and the vibration itself (USAGE_ALARM through the alarm stream, the same 350-150-350-150-600 ms pattern),
    and posts 7302 on the quiet channel.
- **Android 16 auto-grouping.** Android 16 auto-groups "notifications without a summary" [verified]. Spotter
  sets **no** group key. AC-N9 asserts that 7401 and 7302 are not folded under a system group summary on
  API 36. If they are, give each its own group key (`spotter.session`, `spotter.alert`).

### 4.11 Update cadence and rate limits

| Trigger | Re-post | Notes |
|---|---|---|
| state change (LOG, undo, reps, ±rest, skip, jump, hold edges) | immediate | at most 1 per user action |
| `restEndsAt` (exact alarm, `REQ_ALARM` 7430) | REST → GO | plus the 7302 route |
| LIVE progress | every 5 s while interactive; on SCREEN_ON / USER_PRESENT | stops when the screen is off |
| CLASSIC bar | same as LIVE | the chronometer ticks by itself |
| HR (phase 2b) | at most every 15 s, only while interactive | "♥ 128" in the subtext |

- Updates are posted with `setOnlyAlertOnce(true)`, so none of them sounds.
- The platform may drop updates sent many times a second [verified], and this schedule stays far below that.

### 4.12 Process death and foreground-service starts

- **State.** The session state lives in `SharedPreferences` (today's `WorkoutSession` store). The chosen
  rendering (LIVE or CLASSIC) is stored per `sessionId`, so a recovered card looks the same as before.
- **Starting from a notification press.** A press on any card action or pill reaches `WorkoutSessionReceiver`.
  If the service is not running, it is started with `startForegroundService`. This is allowed because the
  user interacted with a notification, an exemption from background-start restrictions [verified].
- **Starting from the exact alarm.** The alarm at `restEndsAt` starts the service the same way. Exact alarms
  that complete a user-requested action are exempt [verified].
- **If the start is refused** (`ForegroundServiceStartNotAllowedException`):
  - the card is posted as a plain notification on the same channel. It is not colourised, but the painted
    content keeps the state colour;
  - the service start is retried on the next user action.
- **Pipeline check.** AC-N7 simulates the death: stop the service, reset the in-memory singleton, then fire
  the alarm broadcast. The re-posted card must carry `FLAG_FOREGROUND_SERVICE` and the same style. Today it
  comes back grey and Silent (critique part A).

### 4.13 Dismissal

- **Users can dismiss the card.** On Android 14+, users can dismiss foreground-service notifications. They
  stay non-dismissible while the phone is locked and under "Clear all" [verified].
- **No re-post within a phase.** The existing `deleteIntent` with `phaseKey` stays. A dismissed card is not
  re-posted until the phase key changes: the next LOG, undo, skip or rest change from any source, or
  opening Spotter. That honours "Don't repost dismissed Live Updates" [verified] within a rest, and still
  brings the card back at the owner's next action.
- **The alert still fires** after a dismissal.

### 4.14 Music

- Media controls sit above every notification on Android 11+; Spotter's card sits directly below them.
- Spotter never attaches a MediaSession token or a MediaStyle to the card, so it never competes for the
  media slot.
  - The compact-actions fallback (§4.4) uses `DecoratedMediaCustomViewStyle` **without** a session.
  - `WorkoutMedia`, the opt-in music-button control, keeps its session without a notification.
- In-app cues use WebAudio without exclusive focus. The 7302 sound is a normal notification sound. Whether
  it ducks Spotify is [device] (D5).

### 4.15 The watch and notifications

- **The card is local-only** (`setLocalOnly(true)`) and alerts once, so card updates are not meant to
  reach the Garmin. Whether Garmin Connect honours `localOnly` is [device] (D9). The rule is that card
  updates never buzz the wrist.
- **7302 is the only Spotter notification meant to reach the watch**, and only on the LOUD route. Its single
  action is plain text ("עוד 30 שנ׳" / "+30 s"), with no ✓ or bidi controls, so the Garmin renders it
  cleanly.
- **With the watch app open**, the watch shows §2.8's screens and the phone sends no 7302.

### 4.16 The live-activity card (7404)

This card has no foreground service, as V3 §6.5 decided: the chronometer ticks by itself.
- `CATEGORY_WORKOUT`, ongoing, `setLocalOnly(true)`, `VISIBILITY_PUBLIC`, channel `forma_live_activity`.
- Standard template; LIVE and CLASSIC do not differ.
- Promotion is requested only when no lifting session is live (§2.10).

| State | Icon | Title he / en | Text he / en | Time / chip | Actions he / en |
|---|---|---|---|---|---|
| RUNNING | activity glyph (`ic_stat_act_tennis` / `_run` / `_treadmill` / `_jumprope` / `_other`) | טניס · זוגות / Tennis · Doubles; ריצה / Run; הליכון · ריצה / Treadmill · Run | התחלה 18:05 / Started 18:05; phase 2b adds " · ♥ 138" | `setWhen(now − activeMs)`, count-up chronometer; the chip shows it | השהיה · סיום / Pause · End |
| PAUSED | `ic_stat_pause` | טניס · בהשהיה / Tennis · Paused | זמן פעיל 42:10 / Active 42:10 | no chronometer; short text "42:10" | המשך · סיום / Resume · End |

- **Actions.** `[סיום]` / `[End]` opens the prefilled log form, which is an activity, so an unlock is required,
  as is right for a form. Pause and Resume are broadcasts (request codes 7440–7449).
- **Pause and resume taps** are queued in prefs as commands with `source: 'notification'`. JS drains and
  reconciles them on resume.
- **State** is kept in prefs: `{sid, type, label, startedAt, pausedAt, pausedMs}`.

**"Still going?"** (7405, channel `forma_live_activity_check`, auto-cancel, `setTimeoutAfter(30 min)`):
- It is triggered by an inexact alarm at `startedAt + maxMin` (V3 §6.5: run 360, treadmill 180, tennis 300,
  jump rope 90, other 360).
- Title: "הפעילות עדיין נמשכת?" / "Still going?". Text: "טניס · 5:00 שע׳" / "Tennis · 5:00 h".
- Actions: `[המשך] [סיום]` / `[Resume] [End]`.

### 4.17 The rest-timer tool (7301 / 7302)

`RestTimerNotifications` keeps its machine and NotificationCompat builder. It changes as follows:

| Item | v3 |
|---|---|
| channel | `forma_rest_countdown_v2` (DEFAULT, silent); the LOW channel is deleted with the existing `LEGACY_CHANNELS` mechanism |
| COUNTING | icon `ic_stat_rest`; title "מנוחה · לחיצת חזה" / "Rest · Bench press" (just "מנוחה" / "Rest" without an exercise); text "הבא: סט 3 · 80 ק״ג × 8" / "Next: set 3 · 80 kg × 8"; countdown chronometer; on 36+ a ProgressStyle bar as in §4.3; actions `[פחות 15 שנ׳] [עוד 15 שנ׳] [דילוג]` / `[−15 s] [+15 s] [Skip]`, with the step taken from the timer settings |
| PAUSED | icon `ic_stat_pause`; frozen short critical text (as today); actions `[המשך] [דילוג]` / `[Resume] [Skip]` |
| OVER | 7302 alert: title "המנוחה נגמרה" / "Rest over"; text "לחיצת חזה · סט 3" / "Bench press · set 3"; action `[עוד 30 שנ׳]` / `[+30 s]`; icon `ic_stat_go`; timeout 60 s |
| bidi | the E6 bug is fixed by rule B2 (§4.19): no nested isolates; plain "80 ק״ג × 8" |

### 4.18 Small icons

All icons are 24 dp vectors, white on transparent, with no text. Tracker icons are 16 dp.

| Resource | Shape | Used for |
|---|---|---|
| `ic_stat_rest` | hourglass | REST, timer COUNTING |
| `ic_stat_go` | play triangle | GO (all variants), alerts |
| `ic_stat_hold` | stopwatch | WORKING (hold) |
| `ic_stat_pause` | two bars | auto-pace pause, timer PAUSED, activity PAUSED |
| `ic_stat_done` | check | DONE |
| `ic_stat_act_tennis`, `_run`, `_treadmill`, `_jumprope`, `_other` | sport glyphs | activity RUNNING |
| `ic_track_rest`, `ic_track_go`, `ic_track_hold` | small hourglass, play, stopwatch | ProgressStyle tracker |
| `ic_stat_forma` (existing) | brand | DONE fallback, reminders |

The Live Update guidance recommends a tracker icon to visualise state [verified]. Every promoted chip shows
the small icon [verified], so the chip itself tells REST, GO and HOLD apart.

### 4.19 Hebrew bidi rules (binding; tested in `WorkoutBidiTest` and `bidi.test.ts`)

| # | Rule |
|---|---|
| B1 | Paragraph direction follows the plan's locale. Hebrew strings are written in logical order |
| B2 | **No nested isolates**, ever. At most one `LRI … PDI` pair per string, and only around a run that would otherwise reorder: a signed number, or a Latin-script fragment inside Hebrew |
| B3 | **No signed numbers in Hebrew copy.** Use words: "עוד 30 שנ׳", "פחות 15 שנ׳", "המנוחה נגמרה לפני 0:42". English may use "+30 s" and "−15 s" |
| B4 | Number + unit uses a no-break space: "80 ק״ג", "58 דק׳". "80 ק״ג × 8" needs no isolate |
| B5 | Fractions and times are plain: "3/4", "1:23". Never "3 / 4" |
| B6 | **Action labels and the alert's title, text and action carry no bidi control characters at all.** They reach the Garmin, which reportedly draws them as boxes |
| B7 | The chronometer views in custom layouts set `android:textDirection="ltr"` and `layoutDirection="ltr"`, so "1:23" never flips. In the app the hero has `direction: ltr; unicode-bidi: isolate` |
| B8 | Ellipsis safety: a unit test cuts every title and text at each length from 8 to 40 characters and checks that the visual order of the kept part matches its logical order. This catches the E6 class of bug |
| B9 | Memo text is user data. Insert it unchanged, without isolates. If it starts with a Latin letter, it goes last in the line |

### 4.20 Notification strings

`values/workout_session.xml` (en) and `values-iw/workout_session.xml` (he).

| Key | he | en |
|---|---|---|
| ws_title_rest | הבא: סט %1$s · %2$s | Next: set %1$s · %2$s |
| ws_title_rest_new | הבא: %1$s | Next: %1$s |
| ws_text_rest_new | סט %1$s · %2$s | Set %1$s · %2$s |
| ws_text_logged (other) | %1$s · נרשמו %2$d חזרות | %1$s · %2$d reps logged |
| ws_text_logged (one) | %1$s · נרשמה חזרה אחת | %1$s · 1 rep logged |
| ws_text_logged_time | %1$s · נרשם %2$s | %1$s · %2$s logged |
| ws_text_pr | שיא חדש · %1$s | New record · %1$s |
| ws_title_go | זמן לסט %1$s · %2$s | Time for set %1$s · %2$s |
| ws_title_go_last | סט אחרון · %1$s · %2$s | Last set · %1$s · %2$s |
| ws_text_go_late | %1$s · המנוחה נגמרה | %1$s · Rest over |
| ws_text_go_superset | סופרסט · %1$s · בלי מנוחה | Superset · %1$s · straight on |
| ws_title_intro | %1$s · סט %2$s | %1$s · Set %2$s |
| ws_title_hold_go | זמן להחזקה %1$s · %2$s | Time for hold %1$s · %2$s |
| ws_title_hold_next | הבא: החזקה %1$s · %2$s | Next: hold %1$s · %2$s |
| ws_title_hold | %1$s · החזקה %2$s | %1$s · Hold %2$s |
| ws_text_hold | יעד %1$s | Target %1$s |
| ws_text_next_side | הבא: %1$s | Next: %1$s |
| ws_title_done | האימון הושלם · %1$d סטים | Workout complete · %1$d sets |
| ws_title_done_skips | האימון נגמר · %1$d מתוך %2$d סטים | Workout over · %1$d of %2$d sets |
| ws_text_done | %1$s דק׳ · הקשה לשמירה | %1$s min · Tap to save |
| ws_sub_progress | תרגיל %1$s · %2$s סטים | Exercise %1$s · %2$s sets |
| ws_sub_hr | ♥ %1$d · %2$s | ♥ %1$d · %2$s |
| ws_title_rest_short | הבא: %1$s | Next: %1$s |
| ws_text_rest_short | %1$s · סט %2$s | %1$s · set %2$s |
| ws_title_go_short | עכשיו: %1$s | Now: %1$s |
| ws_label_rest | מנוחה | Rest |
| ws_label_go | עכשיו | Go |
| ws_label_hold | החזקה | Hold |
| ws_chip_go | סט %1$d | Set %1$d |
| ws_chip_hold | החזקה %1$d | Hold %1$d |
| ws_action_log | ✓ סט %1$d בוצע | ✓ Set %1$d done |
| ws_action_hold_start | ▶ החזקה %1$d | ▶ Hold %1$d |
| ws_action_hold_end | ■ סיום החזקה | ■ End hold |
| ws_action_more | עוד 30 שנ׳ | +30 s |
| ws_action_reps (other) | רק %1$d חזרות | Only %1$d reps |
| ws_action_reps (one) | רק חזרה אחת | Only 1 rep |
| ws_action_pause | השהיה | Pause |
| ws_action_resume | המשך | Resume |
| ws_action_skip | דילוג | Skip |
| ws_action_undo_last | ↶ ביטול סט אחרון | ↶ Undo last set |
| ws_pill_log | ✓ סט %1$d | ✓ Set %1$d |
| ws_pill_more | עוד 30 | +30 |
| ws_alert_title | זמן לסט %1$s · %2$s | Time for set %1$s · %2$s |
| ws_ch_session | אימון פעיל | Active workout |
| ws_ch_session_desc | הכרטיס של האימון: מנוחה, הסט הבא וכפתורים. בלי צליל. | The workout card: rest, next set and buttons. No sound. |
| rt_title | מנוחה · %1$s | Rest · %1$s |
| rt_title_plain | מנוחה | Rest |
| rt_over_title | המנוחה נגמרה | Rest over |
| rt_action_less | פחות %1$d שנ׳ | −%1$d s |
| rt_action_more | עוד %1$d שנ׳ | +%1$d s |
| rt_ch_countdown | טיימר מנוחה | Rest timer |
| la_title_paused | %1$s · בהשהיה | %1$s · Paused |
| la_text_started | התחלה %1$s | Started %1$s |
| la_text_active | זמן פעיל %1$s | Active %1$s |
| la_action_end | סיום | End |
| la_check_title | הפעילות עדיין נמשכת? | Still going? |
| la_check_text | %1$s · %2$s שע׳ | %1$s · %2$s h |
| la_ch | פעילות חיה | Live activity |
| la_ch_check | בדיקת פעילות | Activity check |

The ws_text_rest_new and alert texts for the next exercise append ` · {memo}` when a memo exists.

### 4.21 Settings rows

These go in the Settings page (owner: Settings / APP). The keys are in `core/types` (§6.2).

| Row he / en | Values he / en | Notes |
|---|---|---|
| סגנון ההתראה / Notification style | אוטומטי / Automatic · כרטיס צבעוני / Colour card | `notificationStyle: 'auto' \| 'card'` |
| עדכונים חיים / Live Updates | פועל / On · כבוי · הקשה להפעלה / Off · Tap to turn on · לא זמין בטלפון הזה / Not available on this phone | Android only. "On" when `liveCard === 'promoted'`; "Off" when `promoted === 'denied'` (deep link, §4.2); "Not available" when `promoted === 'unsupported'` or the flag check failed. In that last case the subtitle "הטלפון מציג כרטיס צבעוני במקום" / "This phone shows the colour card instead" |
| מסך דולק בזמן אימון / Screen on during a workout | חכם / Smart ("דולק לקראת הסט הבא ובזמן החזקות" / "On near the next set and during holds") · תמיד / Always · כבוי / Off | `screenAwake` |

---

## 5. Acceptance criteria

### 5.1 Unit tests

| Id | Test | Lane |
|---|---|---|
| AC-U1 | `machine.test.ts`: LOG in rest logs the set with `startedAt` per the §2.7 table, starts the next rest, and makes exactly one undo entry. LOG within 2 s is a no-op. LOG in ready works the same. LOG on a timed set equals TAP. `TAP` behaviour is unchanged (the existing snapshots still pass) | APP |
| AC-U2 | Undo after LOG with the old rest still running restores REST with the **same** `restEndsAt`. With the old rest over, it restores GO · late with no `startRest` effect | APP |
| AC-U3 | `liveView.test.ts`: every row of §2.2 from `__fixtures__/liveView.json` (at least 30 cases: boundaries at `restEndsAt ± 1 ms`, last 10 at 10 000 / 10 001 ms, superset, intro, next exercise, paused, done) | APP |
| AC-U4 | `WorkoutLiveViewTest.java` reads the same JSON and gets the same results | NATIVE |
| AC-U5 | `WorkoutMirrorTest`: C_LOG parity with AC-U1/U2 on shared cases, the 2 s guard, `reps` with an absolute value, and the 1.5 s dedupe | NATIVE |
| AC-U6 | `plausibility.test.ts`: 725 vs 70 → suggest 72.5; 7.5 vs 70 → suggest 75; 100 vs 70 → suspect (more than 1.5×); 90 vs 70 → fine; 52 reps vs 8–12 → suspect; 15 vs 8–12 → fine | APP |
| AC-U7 | `heroFontPx`: "102.5 × 12" fits 328 px; "8 × 80" hits the cap of 112 px | APP |
| AC-U8 | `WorkoutBidiTest` and `bidi.test.ts`: rules B2, B3, B6 and B8 for every string in §4.20 in both locales | NATIVE + APP |
| AC-U9 | `WorkoutWatchTest`: `ot`, `mm` (cut at 24 characters on a word boundary) and `pr` are in `state` when expected; `log` is parsed; a v2 `start` still maps to `TAP` | NATIVE |
| AC-U10 | `notificationIds.test.ts` passes with 7404, 7405 and 7432–7449 | APP |

### 5.2 Emulator pipeline (`notification-shots.yml` + `NotificationShotsTest.java`)

**States.** Existing ones are renamed where their meaning changed.

| State | Setup | Asserted in `info_*.txt` and the shots |
|---|---|---|
| s01_hold (was working) | timed hold, WORKING | icon `ic_stat_hold`; `■ סיום החזקה`; chronometer counting down |
| s02_first (was ready) | first set, memo | title "לחיצת חזה · סט 1/4"; text contains the memo; one action |
| s03_rest | REST | **channel `forma_workout_session_v2`, importance 3, in the alerting section (not Silent), status-bar icon present, lock row for 7401 present**; three actions with the §4.20 labels; 36.1+: `promoted=true`, chip shows a countdown |
| s04_restNextExercise | REST · next exercise | title "הבא: פרפר אחורי בכבל"; text with the memo |
| s05_restWithMusic | REST + media | 7401 is directly under the media player in the shade and on the lock screen |
| s06_restOver | the alarm fires | 7302 heads-up with the single action "עוד 30 שנ׳"; 7401 turns GO (green on CLASSIC; on 36.1+ the chip is "סט 3"); lock row for both |
| s07_done | DONE | 7401 **not** ongoing, **no** `FLAG_FOREGROUND_SERVICE`, not promoted, dismissible; action "↶ ביטול סט אחרון" |
| s08_timer, s09_timerOver | rest-timer tool | channel `forma_rest_countdown_v2`; no "808" pattern (B8); OVER alert with one action |
| **s10_goLate** | rest ended 2 min ago | header or hero counts up; no second 7302 |
| **s11_pr** | rest after a record | text "שיא חדש · …" |
| **s12_repsFromShade** | press "רק 7 חזרות" with UiAutomator | the next info shows "נרשמו 7 חזרות" and the action now reads "רק 6 חזרות" |
| **s13_logFromLock** | lock the device; press the pill (CLASSIC) or the action (LIVE) on the keyguard | the state advanced to the next set, **and `KeyguardManager.isKeyguardLocked()` is still true** |
| **s14_liveOff** (36.1+ only) | open `ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS`, turn the switch off with UiAutomator, return | `liveCard = 'classic'`; 7401 is a colourised custom card; this also tests the deep link |
| **s15_cardForced** (36.1+ only) | `notificationStyle = 'card'` | CLASSIC on a phone that could promote |
| **s16_recovered** | stop the service, reset the singleton, fire the alarm broadcast | the card is back with `FLAG_FOREGROUND_SERVICE`, the same style and colour |
| **s17_activity**, **s18_activityPaused** | live activity | id 7404, channel `forma_live_activity`, chronometer or frozen short text, two actions |

**API levels.**
- Default `[36, 34]`.
- A manual run adds **36.1** ("shows the Live Update chip, if that system image exists"). s14, s15 and the
  promoted assertions run only where `canPostPromotedNotifications()` is true; elsewhere they log "skipped:
  not supported".
- **31** is optional, as the lower bound of the 48 dp collapsed custom views.

**Every info file logs:** channel, importance, section, promoted, promotable, ongoing, FGS, small icon name,
action labels, group key and whether the notification sits under a system group summary (AC-N9), and the
lock-screen rows.

| Id | Criterion |
|---|---|
| AC-N1 | s03 on API 34 and 36: importance 3, alerting section, status-bar icon |
| AC-N2 | 7401 has a lock-screen row in s01–s06, s10 and s11 on both APIs (today: none, E1) |
| AC-N3 | 36.1: s03 promoted with the countdown chip; s06 chip "סט 3" (or "Set 3" in the en run) |
| AC-N4 | s13 passes on API 34 and 36 for CLASSIC, and on 36.1 for LIVE. A failure on CLASSIC turns on `CLASSIC_COMPACT_ACTIONS`, and the state is re-run |
| AC-N5 | s07: not ongoing, no FGS |
| AC-N6 | s14 / s15: CLASSIC within one re-post, and `liveCard` reported |
| AC-N7 | s16: FGS flag and the same style |
| AC-N8 | No `808`-type reordering in any collapsed shot, in both locales and themes |
| AC-N9 | API 36: 7401 and 7302 are not under a system group summary |

### 5.3 Playwright (`e2e/focus.spec.ts`, 360 × 780 and 412 × 915, he and en, dark and light)

| Id | Check |
|---|---|
| AC-P1 | A 3-set exercise run with `page.clock`: rest → wait → one click per set. The set count goes up by exactly one per click, and **3 clicks log 3 sets** |
| AC-P2 | A double click within 2 s logs one set |
| AC-P3 | Undo during a running rest restores the remaining time (±1 s) |
| AC-P4 | Hero bounding boxes: REST font size ≥ 160 px at 412 and ≥ 136 px at 360; GO hero ≥ 90 px; primary button ≥ 176 px; no overlap; no horizontal scroll (`scrollWidth ≤ clientWidth`) |
| AC-P5 | REST · last 10: the class switches at 10 s, and the label reads "מתכוננים" / "Get ready" |
| AC-P6 | GO · late: "המנוחה נגמרה לפני 0:42" at +42 s; `עוד 30 שנ׳` returns to REST with 0:30 |
| AC-P7 | Plausibility: typing 725 opens the sheet; choosing 72.5 logs 72.5; no record is shown before the choice; later sets do not carry 725 |
| AC-P8 | Next exercise: the station card shows the memo chips; the logged card names the old exercise |
| AC-P9 | Superset 0 s: straight to GO with the superset label, with no rest screen |
| AC-P10 | DONE with skips: amber icon, "האימון נגמר", "6 סטים נרשמו · 26 דולגו", and "חזרה לסטים שדולגו" |
| AC-P11 | The utility row order in RTL (undo on the right, more on the left) and its mirror in en |
| AC-P12 | Reduced motion: no transform animations run (the `animationstart` count is 0) |
| AC-P13 | Classic: the sticky bar logs with one click; the RestDock turns green at 0 |
| AC-P14 | Visual snapshots of REST, REST · last 10, GO, GO · late, next exercise, hold, DONE and the plausibility sheet × 2 sizes × 2 themes × 2 locales go to the review gallery, and the old 3D-behind-numbers is absent |

### 5.4 Device checks on the owner's Samsung (One UI 8 / Android 16) [device]

Each check is about 1 minute; the whole run takes about 20 minutes.

| Id | Check | Pass |
|---|---|---|
| D1 | Lock the phone in a 3:00 rest, put it on the floor, and press power from standing | the rest left is readable in ≤ 2 s without unlocking |
| D2 | On the lock screen, press `✓ סט 3` (pill or action) | the set logs without an unlock prompt. If an unlock prompt appears: turn on the compact-actions fallback and repeat |
| D3 | Log 3 sets from the shade only | 1 shade trip per set |
| D4 | Press "רק 7 חזרות", then open the app | the set shows 7 |
| D5 | Two 60 s rests in a row with Spotify playing | the second alert is as loud as the first; the music ducks and resumes. If it fails: `NATIVE_REST_CUE` |
| D6 | Read the "Live Updates" row in Settings | it reads "פועל" or not. If "פועל": the Now Bar shows Spotter next to the music, and the chip counts down. If not: the colour card shows in the shade and on the lock screen |
| D7 | Always-on display during a rest | the hourglass icon (and the chip, if shown) is visible; note what One UI shows |
| D8 | Swipe Spotter from recents during a rest, then wait for the rest end | the card stays coloured and in place; the alert fires |
| D9 | With the watch app closed: 3 sets | exactly 3 wrist buzzes, none on card updates. With the watch app open: START logs a set with one press |
| D10 | Turn Live Updates off in system settings, return to Spotter | the colour card appears within one re-post |
| D11 | Notification style: Colour card | the colour card even when promotion is possible |
| D12 | The app at arm's length on a bench in daylight | REST and GO can be told apart by colour from 1 m |

---

## 6. Implementation plan

### 6.1 Lanes and files

**APP lane**

| File | Change |
|---|---|
| `src/features/focus/machine.ts` (+ `machine.test.ts`) | `LOG` event, `lastLogAt`, `LOG_GUARD_MS`, `setStartAt`, `logSet.startedAt`, undo resume, `NativeCommandName` `'log'`, `TAP` unchanged |
| `src/features/focus/liveView.ts` **new** (+ test, `__fixtures__/liveView.json`) | the §2.3 selector |
| `src/features/focus/view.ts` (+ `view.test.ts`) | `heroFontPx`, `heroLoadParts`, `plausibility`, copy helpers |
| `src/features/focus/FocusMain.tsx`, `components/Hero.tsx`, `RestPanel.tsx`, `parts.tsx`, `DoneView.tsx`, `FocusMenu.tsx`, `AdjustSheet.tsx`, `FocusBackdrop.tsx` (3D removed from behind numbers) | layout §3.1–3.2 |
| `components/LoggedCard.tsx`, `StationCard.tsx`, `PlausibilitySheet.tsx`, `UtilityRow.tsx` **new** | |
| `src/features/focus/strings.ts` | §3.10 |
| `src/features/focus/controller.ts`, `useFocusController.ts`, `FocusNativeSync.tsx` | LOG dispatch, the tap guard, `refreshCard()` on resume, the `'card'` event |
| `src/features/focus/sessionPlan.ts` (+ test) | `memo`, the new snapshot fields (§6.2) |
| `src/features/timer/useKeepAwake.ts`, `RestDock.tsx`, `RestScoreboard.tsx`, `DrainBar.tsx` (fill from the start), `strings.ts`, `bidi.ts` | screen-awake `smart`; classic §3.11; B-rules |
| `src/features/workout/WorkoutPage.tsx` + components | the classic sticky "✓ סט" bar |
| `src/native/workoutSession.ts`, `workoutSession.android.ts` (+ tests) | types and plugin methods (§6.2) |
| `e2e/focus.spec.ts`, `e2e/workout.spec.ts` | §5.3 |

**Shared files, outside the APP lane's paths.** These need their owners: `src/styles/index.css` (tokens),
`src/core/types.ts` and `src/core/repo.ts` (settings, migration, the two repository operations), and the
Settings page (§4.21).

**NATIVE lane**

| File | Change |
|---|---|
| `WorkoutNotifications.java` | split into `buildLive`, `buildClassic`, `buildDone`, `buildAlert`; channel v2 and the deletion of the legacy channel; icons; strings; `ALERT_TIMEOUT_MS` 60 s; constants `CLASSIC_COMPACT_ACTIONS` and `NATIVE_REST_CUE` (both false) |
| `WorkoutLiveView.java` **new** | the §2.3 mirror |
| `WorkoutSession.java` | path choice and the flag check (§4.2); the 5 s ticker with a SCREEN_ON/OFF receiver; FGS from notification presses and the alarm; DONE `STOP_FOREGROUND_DETACH`; the `liveCard` report |
| `WorkoutMirror.java` | `C_LOG`, the 2 s guard, undo resume, `startedAt` |
| `WorkoutSessionReceiver.java` | `log`, `reps`, and pill intents |
| `WorkoutSessionPlugin.java` | `refreshCard()`, `openPromotionSettings()`, the `'card'` event, `liveCard` in permissions, live-activity methods |
| `WorkoutSessionService.java` | detach at DONE; restart on presses |
| `WorkoutWatch.java` | `ot`, `mm`, `pr`; parse `log` |
| `RestTimerNotifications.java` | §4.17 |
| `LiveActivityNotifications.java` **new** (+ receiver actions) | §4.16 |
| `res/layout/notif_workout_collapsed.xml`, `notif_workout_expanded.xml` (rewrite) | §4.4 |
| `res/drawable/ic_stat_*`, `ic_track_*`, `bg_card_rest/go/hold.xml`, `bg_pill*.xml` | §4.18 |
| `res/values/workout_session.xml`, `values-iw/workout_session.xml`, `workout_session_colors.xml` (+ night) | §4.20; colours `ws_go` #4CC779, `ws_go_bar` (#2E9E5B light / #4CC779 night), `ws_hold_bar`, `ws_on_card` #1C1716 |
| tests: `WorkoutLiveViewTest`, `WorkoutMirrorTest`, `WorkoutBidiTest`, `WorkoutWatchTest`, `NotificationShotsTest` | §5.1–5.2 |
| `.github/workflows/notification-shots.yml` | the state list (01–18) and the API notes |
| watch app (`garmin/`) | `ot` → START sends `log`; the GO screen; `mm`, `pr`; the lap rule (§2.7) in `Recorder.mc` |

### 6.2 Contracts between the lanes (frozen before either lane starts)

**Plan and snapshot** (additive; `SessionPlan.v` stays 1):

```ts
interface SessionPlan { …; notificationStyle: 'auto' | 'card' }
interface SessionPlanStep { …; memo?: string /* ≤ 40 chars: exerciseMemos items "key value" joined " · " */
                                ; superset?: boolean /* the transition INTO this step is 0 s inside a group */ }
interface SessionSnapshot { …; lastLogAt?: number
  logged?: { …existing; exerciseIndex: number; reps?: number; weightKg?: number | null; pr?: boolean
             ; source?: 'app' | 'notification' | 'watch' | 'media' } }
type NativeCommandName = … | 'log'
interface WorkoutSessionPermissions { …; liveCard?: 'promoted' | 'classic' | 'none' }
// plugin
refreshCard(): Promise<void>
openPromotionSettings(): Promise<{ opened: boolean }>
addListener('card', (e: { liveCard: 'promoted' | 'classic' | 'none' }) => void)
```

- **Memo source.** `memo` comes from the `exerciseMemos` table (`ExerciseMemoItem {key, value}`) through
  `sessionPlan.ts`. No new data field is needed.
- **Watch keys.** `ot`, `mm` and `pr` go in `state`; `log` goes in `cmd` (§2.8). `toWatchState()` (JS) and
  `WorkoutWatch.state()` (Java) add them field for field, and the mirror test covers them.
- **Settings** (`core/types.ts`, defaults in `repo.ts`):
  - `screenAwake: 'smart' | 'always' | 'off'`, default `'smart'`;
  - `notificationStyle: 'auto' | 'card'`, default `'auto'`.
- **Repository operations** (workout lane): `replaceSessionExercise(sessionId, exerciseIndex, exerciseId)` and
  `moveSessionExerciseToEnd(sessionId, exerciseIndex)`. Both return the updated session, and the controller
  then calls `start(plan, snapshot)`.
- **Fixtures.** `src/features/focus/__fixtures__/liveView.json` is owned by APP. NATIVE reads it from
  `../../src/features/focus/__fixtures__/` relative to `android/app` in the unit test.

### 6.3 Order of work

1. **Freeze §6.2** (both lanes).
2. **APP:** machine LOG and undo, `liveView` and the fixtures, the tests (AC-U1–U3, U6, U7).
   **NATIVE, in parallel:** the mirror LOG, `WorkoutLiveView` and AC-U4/U5; channel v2; the CLASSIC layouts;
   the LIVE builder; the path choice; alert copy; DONE detach; FGS restarts; icons; strings.
3. **APP:** the focus UI (§3), the moments, plausibility, the menu, screen-awake, the classic bar, the
   Settings rows.
4. **NATIVE and the watch:** `ot`, `log`, `mm`, `pr`, and the lap rule.
5. **Verification:** the pipeline (36, 34, then 36.1 if the image exists), Playwright, then the device run
   (§5.4), which decides the two fallback constants.

### 6.4 Migration

| What | Rule |
|---|---|
| `keepScreenOn` (v2) | `true` → `screenAwake: 'smart'`; `false` → `'off'`. `keepScreenOn` is still written as `screenAwake !== 'off'` so older backups round-trip |
| `notificationStyle` | absent → `'auto'` |
| Channels | on first v3 start: create the `_v2` channels, then `deleteNotificationChannel("forma_workout_session")` and `("forma_rest_countdown")`, following the `LEGACY_CHANNELS` precedent. Any per-channel customisation of the old LOW channel is lost on purpose, because the LOW setting was the bug |
| Live session during the update | on restart, `WorkoutSession` restores from prefs. Missing new snapshot fields fall back to defaults (no `logged.reps` → no reps action; no `lastLogAt` → no guard). The card re-renders under v3 rules |
| Watch | a v2 watch keeps working (two presses). The v3 watch app uses one press only when `ot` arrives |
| Existing tests | `TAP` snapshots stay. Notification-shot states 01 and 02 are renamed (§5.2), and the workflow's state help text is updated |

### 6.5 Changes to other documents (for their owners)

| Document | Change |
|---|---|
| V3-SPEC §7.1 | The lap row "A set starts (ready / rest → working)" becomes the boundary rule in §2.7 here |
| V3-SPEC §7.4 | "logSet gains startedAt = phaseStartedAt" becomes the `setStartAt` table in §2.7 here |
| V3-SPEC §5.2 / §5.4 | New state keys `ot`, `mm`, `pr` and the cmd `log` (§2.8) |
| V3-SPEC §12.2 | New ids 7404 / 7405 and request codes 7432–7449 |
| V3-SPEC §9.4 item 7 | Unchanged: "[Pause] [Skip]" matches §4.6 |
| Critique B1 / B5 | The alert drops `[התחלת סט]` and has one action; the timeout is 60 s, not 90 s. "SET (working)" exists only for holds |
| Critique B2 | MetricStyle is deferred (R8). The critique's 7501 is replaced by 7404 |
| Critique B8 | The live-activity channel is DEFAULT, not LOW, for the same lock-screen reason as E2 |

### 6.6 Risks

| # | Risk | Effect | Mitigation | Settles at |
|---|---|---|---|---|
| R1 | One UI 8 may not promote a sideloaded app, so there is no Now Bar card | the owner sees CLASSIC | CLASSIC is designed as a first-class card; the flag check makes the choice automatic | D6 |
| R2 | A tap on a collapsed-view pill may need an unlock on the keyguard | the common path needs an unlock on CLASSIC | `CLASSIC_COMPACT_ACTIONS` fallback (§4.4) | s13, D2 |
| R3 | Android 15+ cooldown softens back-to-back rest alerts | a missed rest end | `NATIVE_REST_CUE` fallback (§4.10) | D5 |
| R4 | One UI ignores `setColorized` on foreground-service custom cards | the header is not coloured | painted content background with fixed ink text | D6 |
| R5 | Re-posting every 5 s flickers or re-orders the card on some skins | visual noise | updates only while interactive; if flicker shows, re-post only the chronometer card every 15 s | D1, D7 |
| R6 | Android 16 auto-grouping folds 7401 and 7302 together | the alert is hidden in a group | AC-N9; distinct group keys if it fails | pipeline API 36 |
| R7 | Deleting the old LOW channel loses the owner's channel settings, and an old build re-creates it | duplicate channels | delete only after the v2 channels exist; old builds are not reinstalled | first v3 start |
| R8 | MetricStyle (three big metrics, semantic colours) is deferred, so Android 17 phones get ProgressStyle | less rich on future phones | a follow-up behind `SDK_INT >= 37` once compileSdk moves to 37 | after v3 |
| R9 | A rest cut short puts that set at the end of the previous Garmin lap; `startedAt` is an estimate | lap HR slightly off | documented; exact times need a start tap, which v3 removes on purpose | D9 + the Connect view |
| R10 | `memo`, the settings, the repository operations and the CSS tokens touch files outside the two lanes | merge conflicts | §6.2 is frozen first; shared files have named owners | step 1 |
| R11 | Garmin Connect may mirror the local-only card | extra wrist buzzes | onlyAlertOnce + silent channel; if D9 fails, exclude Spotter's session channel in Garmin Connect's notification settings | D9 |
| R12 | `FLAG_PROMOTED_ONGOING` is read by reflection (the field is not in compileSdk 36's public surface) | a wrong reading turns into CLASSIC | the safe direction: a missing field means CLASSIC | s03 on 36.1 |
| R13 | The 2 s LOG guard drops a real set logged within 2 s of the previous one (two-device race) | a missing set | only one LOG per 2 s is possible for a human; the dropped LOG shows no state change, so the owner taps again | AC-P2 |

---

## 7. Sources

**developer.android.com** (checked 9 December 2026):
- Live Updates (requirements, chip rules, `setShortCriticalText`, `canPostPromotedNotifications`,
  `hasPromotableCharacteristics`, `ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS`, "OEMs can enforce
  additional criteria", "Don't repost dismissed Live Updates", tracker icon):
  https://developer.android.com/develop/ui/views/notifications/live-update
- Progress-centric notifications (ProgressStyle anatomy):
  https://developer.android.com/about/versions/16/features/progress-centric-notifications and
  https://developer.android.com/reference/android/app/Notification.ProgressStyle
- MetricStyle: https://developer.android.com/reference/android/app/Notification.MetricStyle; Android 17
  features: https://developer.android.com/about/versions/17/features
- Importance levels (`IMPORTANCE_DEFAULT`, `IMPORTANCE_LOW`, `shouldHideSilentStatusBarIcons`):
  https://developer.android.com/reference/android/app/NotificationManager
- Notification overview: actions on the lock screen ("Require an unlocked device"), the cooldown (Android 15),
  auto-grouping (Android 16), the update rate limit: https://developer.android.com/develop/ui/compose/notifications
  and https://developer.android.com/develop/ui/views/notifications
- `setAuthenticationRequired`:
  https://developer.android.com/reference/android/app/Notification.Action.Builder#setAuthenticationRequired(boolean)
- Custom notification layouts (48 / 88 / 252 dp, `DecoratedCustomViewStyle`, text styles):
  https://developer.android.com/develop/ui/views/notifications/custom-notification
- Android 14 behaviour changes (dismissible foreground-service notifications):
  https://developer.android.com/about/versions/14/behavior-changes-all
- Android 16 behaviour changes (accessibility announcements deprecated):
  https://developer.android.com/about/versions/16/behavior-changes-all
- Background foreground-service start exemptions:
  https://developer.android.com/develop/background-work/services/fgs/restrictions-bg-start

**Samsung One UI 8 Now Bar / Live notifications** [reported]. No official Samsung developer documentation
was found:
- https://www.androidauthority.com/one-ui-8-live-updates-support-3573794
- https://www.sammobile.com/news/one-ui-8-now-bar-support-food-delivery-app/
- https://9to5google.com/2025/07/09/samsung-one-ui-8-now-bar-third-party-apps/
- https://forum.developer.samsung.com/t/now-bar/38681
- https://r2.community.samsung.com/t5/Galaxy-S/Ui8-android-16-features/m-p/20674715

**Project evidence:**
- the pipeline shots and `info_*.txt` (API 36 and 34, he and en);
- `docs/v3-research/workout-ux-critique.md`;
- `docs/V3-SPEC.md` §5, §6.5, §7, §9, §10 and §12;
- the code: `machine.ts`, `workoutSession.ts`, `WorkoutNotifications.java`, `WorkoutSession.java`,
  `RestTimerNotifications.java`, `NotificationShotsTest.java`, `notificationIds.ts`.
