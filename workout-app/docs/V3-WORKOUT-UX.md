# Spotter v3: the workout screen and the notification (V3-WORKOUT-UX)

**Status.** Binding spec for the **APP lane** (React: `src/features/focus/**`, `workout/**`, `timer/**`,
the `src/native/**` bridge) and the **NATIVE lane** (Java in `android/app/src/main/java/app/forma/training/`,
`res/layout`, `res/values*`, `res/drawable`, and the watch app where noted). Date: 9 December 2026.
**Revision 2**, after two independent reviews. §8 lists every review finding and what changed.

**Owner directive (9 December 2026, after revision 2). Binding: it wins over §4.4, §4.7, §4.10, §4.16
and §4.17 wherever they differ.** The owner's words: "In the notification shade, make it beautiful and big,
with big buttons, so it is comfortable." The card in the shade is where the owner spends most of every
workout, operated with a sweaty thumb, so:
- **The CLASSIC expanded view carries its own big buttons, drawn inside the custom layout** (each button is
  a view with `setOnClickPendingIntent`, using the same set-bound `PendingIntent`s and request codes as
  §4.7, with a `contentDescription` and a pressed state). Use most of the 252 dp budget (aim for about
  200–236 dp at font scale 1.0, never above 252 dp at 1.3 or 2.0; size button text in dp so it cannot
  overflow):
  - a hero of **56 dp** (the countdown, or the GO load), a title of 18 sp bold (at most 2 lines) and a
    text line of 15 sp;
  - a **primary button across the full content width, at least 64 dp tall**, filled, high contrast,
    with a 20 dp bold label ("▶ התחלת סט 3" before the set and "✓ סט 3 בוצע" in it, 3.0.1, or the state's
    first action of §4.6);
  - a row of **up to two secondary buttons, each half the width and at least 56 dp tall** (tonal;
    3.0.1 drops the outlined undo), with 17 dp bold labels (+30 s, "רק 7 חזרות", the weight steps, and
    so on, in the §4.6 order). More than three actions in a state: the least used goes;
  - 8 dp gaps, 16 dp padding, rounded corners, the state colour fields of §4.4 and a clear type hierarchy.
    It must look designed and calm, not crowded.
- **No duplicate small action row.** When the custom buttons are shown, the CLASSIC card adds no system
  actions. System actions stay only where custom views cannot be used: LIVE (`ProgressStyle`) and the
  `CLASSIC_COMPACT_ACTIONS` fallback.
- **Collapsed (48 dp, the lock-screen row):** the pill uses the full 48 dp height and **at least 96 dp of
  width**, with a 16 dp bold label. The hero is 28 dp. The width budget of §4.4 is recomputed with the
  wider pill, and the strings still put the changing fact first.
- **The same principle for the other workout cards:** the rest-end alert 7302 gets a custom heads-up view
  (at most 88 dp) with one big button; the rest-timer tool 7301 and the live-activity card 7404 get
  expanded custom views with big buttons (pause / resume, +30 s, end).
- **LIVE** (promoted, Android 16+) cannot carry custom views, so its buttons stay system-sized. That is one
  more reason CLASSIC stays the default. The Settings copy for the notification style says that the card
  style has the big buttons.
- **Ranking:** the card is ongoing, colourised, category workout and on the DEFAULT channel, so it is
  normally the top notification, which the shade shows expanded. Whether One UI 8 expands it by default is
  [device] (D-checks in §5.4).
- **Acceptance:** pipeline state s21 also asserts the primary button (≥ 64 dp tall, full content width),
  the secondary buttons (≥ 56 dp tall) and the expanded height (≤ 252 dp) at widths 360, 384 and 411 dp
  and font scales 1.0, 1.3 and 2.0. The screenshots are reviewed for looks, not only for sizes.

**Owner directive 2 (9 December 2026, after installing the watch app on the Epix Pro). Binding: it wins
over §2.8 and V3-SPEC §5.6 and §9.6 wherever they differ.** The owner installed the v2 watch build and
reported: "In the app's screen on the watch there is no way to end the workout, or similar actions." The v2
workout menu exists (hold UP, hold BACK, or touch and hold: End rest / End workout / Exit), but nothing on
the screen says so, and outside a workout it holds only Exit. Every watch screen must show what can be done
from it:
- **A menu sign on every screen that has a menu.** A small menu glyph (three short lines, at least 18 px,
  the secondary text colour) at the screen edge beside the UP button: the left edge at about 9 o'clock on
  the Epix Pro (take the angle from the device's button layout where the build has it). It is how Garmin's
  own apps show that holding UP opens a menu. The first-run hint of §2.8 gains a fourth line:
  "החזקת UP = תפריט" / "Hold UP = menu".
- **A START hint** at the START button (upper right, about 2 o'clock): a short accent arc on the bezel
  with a label of at most 8 characters naming what START does now. D38: "התחלה" / "Start" (READY,
  GO and REST), "בוצע" / "Done" (WORKING, dimmed while the 3 s guard holds), "סיום" / "Finish" (DONE),
  "סיום סט" / "End set" (WORKING with a v2 phone),
  "השהיה" / "Pause" or "המשך" / "Resume" (auto pace). It never covers the countdown.
- **The workout menu (`Menu2`), in this order, with only the items that apply:**
  1. "ביטול סט אחרון" / "Undo last set": a set was logged (§2.8); in WORKING, D38 puts "ביטול סט 3" /
     "Cancel set 3" here instead.
  2. D38: "סט 3 כבר בוצע" / "Set 3 already done": READY, GO and REST, a set counted in reps (§2.8.3).
     Then "סיום מנוחה" / "End rest": REST.
  3. "השהיה" / "Pause" or "המשך" / "Resume": auto pace only (V3-SPEC §9.6).
  4. "סיום אימון" / "End workout": the existing confirmation "לסיים ולשמור את האימון?" / "End and save
     the workout?", then `end`. When the watch records (V3-SPEC §7.1), that one confirmation ends and
     saves both: the phone saves the workout, and the watch saves its recording when the idle `ls` / `le`
     arrive (§10.6). No second question on the watch.
  5. "יציאה מהאפליקציה" / "Exit app". During a workout the item has a sub-label: "האימון ממשיך בטלפון" /
     "The workout goes on on the phone". With a recording running, exit follows V3-SPEC §7.1 and §7.7
     (the recording so far is saved, never lost).
  The menu is a pure function of (active, phase, a set logged, auto pace, recording), written in plain
  Monkey C like `ButtonMap`, with a Node test of every row in `garmin/tools/`.
- **A hold of UP never also changes reps.** If the device sends `KEY_UP` for a press that became a hold,
  UP is tracked by press and release the way BACK is (`Session.escPressed` / `escReleased`). [device]
- **DONE:** START still confirms the end (§2.8). The screen says so in words, "START = סיום ושמירה" /
  "START = finish and save", next to the START hint.
- **Idle, connecting and no phone:** the screen keeps its sentence of what to do ("אפשר להתחיל אימון
  בטלפון", "צריך לפתוח את האפליקציה בטלפון") and shows the menu sign. The menu holds "יציאה מהאפליקציה".
  Starting a workout from the watch is not part of v3: the phone starts it and asks the watch to open
  Spotter (V3-SPEC §7.9).
- **Touch:** D53 (3.2.0) supersedes this: touch does nothing on any watch screen, touch and hold
  included; the menu opens on hold UP or hold BACK. During a workout, swipes stay ignored (the v2 rule).
- **Acceptance:** the Node test covers every menu row and every START label; the garmin-watch CI build
  compiles for every product in the manifest; [device] on the Epix Pro: the menu sign and the START hint
  can be seen in every state, holding UP opens the menu in every state without changing reps, and End
  workout ends and saves the workout on the phone and the recording on the watch.

**Inputs.** The critique (`docs/v3-research/workout-ux-critique.md`), the emulator screenshots and
`info_*.txt` files from `notification-shots.yml` on API 36.0 and API 34, the code at the time of writing,
and V3-SPEC §5, §6.5, §7, §9 and §10. Where this document and the critique disagree, this document wins.
§6.5 lists every place where this document changes V3-SPEC or DECISIONS.

**Markers.**

| Marker | Meaning |
|---|---|
| [verified] | Checked on developer.android.com on 9 December 2026. The link is in §7 |
| [pipeline] | Seen in the emulator screenshot pipeline, or asserted by it after this change (§5.2) |
| [reported] | From secondary sources only, not official documentation |
| [device] | Can only be settled on a real phone or watch. The owner's Samsung is checked first (§5.4) |

**Reading the mock-ups.** Hebrew is right-to-left, so the start side is on the **right**. Hebrew lines in the
ASCII mock-ups are typed in reading order; a Markdown viewer may lay them out slightly differently.

**Example data** (real names from `src/data/exercises.generated.ts`: 44 exercises, 3 to 38 characters in
Hebrew): workout A, exercise 3 of 8 "לחיצת חזה במוט על ספסל שטוח" / "Barbell Bench Press", set 3 of 4 at
80 kg × 8, rest 3:00, 11 of 32 sets done. The next exercise is "פרפר הפוך בפולי" / "Cable Reverse Fly",
15 kg × 12, with the owner's memo "גובה פולי 14 · מושב 3". The memo is the owner's own text, so it is not
translated. The stress case for every width rule is the longest name, "הרחקת כתפיים לצדדים בשני פולים
תחתונים" (38 characters).

---

## 0. The design in one screen

1. **The watch is the primary logging surface, the lock screen and shade are the backup, the app is third.**
   - START on the watch: one press starts the set and one marks it done, as on the card (D38); the
     menu's "Set N already done" logs a set in one press; the phone stays in the pocket;
   - the pill on the lock screen or in the shade, and the big button in the app: **two taps per set**
     (3.0.1, the owner's decision). Outside a set the button reads `▶ התחלת סט 3` (the pill `▶ סט 3`) and
     starts the set; in the set it reads `✓ סט 3 בוצע` (the pill `✓ סט 3`), logs it and starts the rest;
     then `▶ התחלת סט 4`, and so on.

   On the watch a set counted in reps has no "start set" step. Timed holds keep start and end (§2.9). The
   watch also keeps Garmin's two-press LAP rhythm, so the owner's Garmin Strength habit logs correctly
   (§2.8). Two bounce guards stop a double tap on the phone from doing two steps (§2.6).
2. **Every log names its set.** A card tap, a watch press or a media button carries the id of the set that
   surface showed. A stale surface can never log the next set (§2.5).
3. **One state model, four surfaces.** A pure selector, `liveView` (JS), mirrored by `WorkoutLiveView`
   (Java), turns the machine state into one of a few display states. The app, the card, the status-bar
   chip and the watch all show it with the same words. The watch protocol stays `p: 1`; its additions are
   optional keys.
4. **Two colours.** Sky blue (תכלת) means REST and green means GO, on every phone surface and in both themes (3.0.1: REST was yellow; blue is easier to tell from green, also in red–green colour vision). The watch keeps its yellow accent until a new watch build; the owner decides when.
5. **The card becomes visible.** It moves to a new channel with IMPORTANCE_DEFAULT and no sound. Today
   it is on a LOW channel: it is filed under Silent on API 36 and never shows on the lock screen (E1–E3).
6. **CLASSIC is the default rendering on every phone in v3.0.**
   - **CLASSIC:** a colourised card with custom views. The collapsed row (which is what the lock screen
     shows) holds the hero (the countdown in REST, the load in GO, the set clock in a set), two short text
     lines, and **one** 48 dp pill: `▶ סט 3` before the set and `✓ סט 3` in it (3.0.1; the card offers no
     undo). The expanded card adds a 44 dp hero and three actions.
   - **LIVE:** a promoted ProgressStyle Live Update on Android 16+. It is built and testable, but no
     Spotter card has ever been seen promoted (every API 36.0 run: promoted=false), and on One UI with
     music playing it may cost more gestures than CLASSIC [reported]. It becomes the automatic choice only
     after AC-N3 (an API 36.1 image or a real Pixel) and, on Samsung, after D6. Until then it is an opt-in
     setting.
7. **Shade actions name what they change.** 3.0.1: two taps per set, start, then done.
   - REST: `[▶ התחלת סט 3] [עוד 30 שנ׳] [סט 2: רק 7]`. The third one corrects the **logged** set and says so.
   - GO: `[▶ התחלת סט 3]`, plus `[עוד 30 שנ׳]` once the rest is over by a second or more.
   - In the set: `[✓ סט 3 בוצע] [✓ רק 7 חזרות]`. The second one logs **this** set with 7 reps.
   - GO on the first set of an exercise: `[▶ התחלת סט 1] [12.5 ק״ג] [17.5 ק״ג]`.

   All are broadcasts, so none needs an unlock.
8. **DONE never loses a set.** The DONE card keeps the foreground service and has `[שמירה]`. If nobody
   saves, it saves by itself after 10 minutes. Native never deletes a queue that JS has not acknowledged.
9. **In the app:**
   - The REST hero is the time left, about 164 px tall at 412 px wide.
   - The GO hero is the load to lift.
   - One big button fills 26 % of the height. It starts the set ("▶ התחלת סט 3"), then logs it ("✓ סט 3
     בוצע"). In the set the screen reads "בסט", with the set clock counting up and the target (3.0.1).
   - The utility row (undo, details, more) sits at the bottom, under the thumb.
   - The 3D figure no longer sits behind any number.
   - Garmin heart rate, kcal and recording status have fixed places (V3 rows 17–19).
10. **Plausibility check.** An implausible value ("725 kg", last time 72.5 kg) is questioned before it is
    logged, carried forward or celebrated as a record. Warm-up and drop sets are judged against their own
    kind.

### 0.1 What the owner gets today (evidence)

| # | Finding | Evidence |
|---|---|---|
| E1 | Nothing of the workout shows on the lock screen in states working, ready, rest, rest-next-exercise and done, on API 34 and API 36. Only the rest-over alert (7302) and the music player show | `info_*`: "lock: no notification rows found" for states 01, 02, 03, 04 and 07 [pipeline] |
| E2 | Cause of E1: card 7401 is on `forma_workout_session` with IMPORTANCE_LOW, which "Shows in the shade, and potentially in the status bar … but is not audibly intrusive" [verified, NotificationManager]. The settings UI calls this level "Medium: makes no sound" [verified, notifications overview]. A LOW notification is a *silent* notification: it is filed under the Silent section on API 36 (E3), and the Pixel lock screen hides silent notifications by default [reported]. That matches E1 on both APIs | importance=2 in every `info_*` [pipeline] |
| E3 | API 36.0: not promoted in any run (r1–r4: promoted=false, promotable=false, promoted permission false). The card sits in "שקטות", uncolourised, and the time is the small grey header "01:24" | a36 shots and `info_a36_r1..4.txt` [pipeline] |
| E4 | API 34: the REST card is fine in the shade, but the timer is title-sized at the end of the title row and the title is cut: "מנוחה · לחיצת חזה במוט על ספסל ש…" | a34 `03-rest_shade-collapsed` [pipeline] |
| E5 | The status bar shows the same brand barbell icon in every state, and there is no chip | a34 and a36 `03-rest_statusbar` [pipeline] |
| E6 | The rest-timer tool's collapsed text renders "סט 3 · 808 ק"ג ×" because isolates are nested inside an ellipsised line | a34 `08-timer` [pipeline] |
| E7 | DONE is still an ongoing foreground-service card: in Silent on API 36, the REST colour with chip "הושלם" on API 34 | `07-done` [pipeline] |
| E8 | App: 2 taps per set in focus mode (start, then finish), and 2 trips to the shade per set | critique §1 |
| E9 | App: a near-white slab button takes 42–55 % of the height. The 64 px countdown has the 3D figure behind it. Rest and working look alike | critique screenshots |
| E10 | App: a typo of 725 kg was logged as a record and carried forward to later sets | critique screenshots |
| E11 | App: DONE shows a green check above "26 סטים דולגו" | critique screenshots |
| E12 | The collapsed custom content area is about 288 dp wide on a 411 dp screen: 755 px at density 2.625 between the app icon and the expand chevron. Every narrower screen loses the same fixed margins | a34 `03-rest_shade-collapsed`, display 1080 × 2400 @ 2.625 [pipeline] |
| E13 | On the API 36 lock screen the rest-over alert shows collapsed, with no action row, and collapsed rows never show actions there | a36 `06-rest-over_lock-rows`, `05-rest-music_lock-rows` [pipeline] |

---

## 1. Principles and success metrics

### 1.1 The situation

- **Carry.** Between sets the phone is in a pocket, or face down on a bench, and locked. The owner pulls it
  out or picks it up, reads it at 30–40 cm, acts, and puts it back. The screen is off for most of a rest: the
  system timeout locks it, and no app can turn it back on at the rest end (§3.9). The lock screen is
  therefore a **pick-up surface**.
- **The 1 m case** exists only when the owner sets "screen always on" and leaves the phone on the bench. The
  app hero is sized for it.
- **Thumb.** One sweaty thumb, often the left one while the right hand holds a handle. No precision taps,
  no long presses, no swipes as the only way to do something.
- **The shade.** The owner says the shade is "where I will be most of the time". The lock screen and the
  shade come before the app.
- **Music.** Spotify or YouTube Music is playing. The media player owns the top of the shade and, on One UI,
  the Now Bar.
- **Watch.** The Garmin is on the wrist.
  - Today the owner records with Garmin's own Strength activity. There, BACK/LAP ends a set and LAP again
    starts the next one, and START stops or pauses the activity timer [reported: the Garmin manual host
    was not reachable from this session].
  - In v3, Spotter's own watch app records by default (`garminRecord: true`), so the watch is where the
    owner already has a button under a finger at the end of every set.

### 1.2 Rules

| # | Rule |
|---|---|
| P1 | **One hero per state.** REST: the time left. GO: what to lift. HOLD: the hold time. DONE: the summary. Nothing competes with the hero |
| P2 | **Two presses per set: start, then done, on the watch and on the phone** (3.0.1 for the phone, D38 for the watch, the owner's decision). The watch's START (or LAP) starts the set and then marks it done, and its menu's "Set N already done" logs a set in one press (§2.8); the opt-in music buttons log a set in one press. The card's pill and first action and the app's big button start the set (▶), then log it (✓); the bounce guards of §2.6 stop a double tap from doing both. The classic list view's shade card has no log action (§3.11) |
| P3 | **Zero unlocks** on the common path. Logging, undoing a log, adding 30 s and fixing reps all work from the lock screen |
| P4 | **The same words and colours everywhere.** Sky blue is REST and green is GO (the watch still uses yellow for REST until its next build). The state shows as an icon, a colour and a title, never as motion. Exception: the watch shows exercise names in `watchLanguage` (English by default until D15), and the watch and the collapsed hero use the compact load "80×8" without a unit |
| P5 | **Calm by default.** Exactly one sound and one wrist buzz per rest, both at the rest end. Card updates make no sound. No confetti |
| P6 | **Verify, never assume** a platform behaviour that differs between phones (promotion, lock-screen taps, colourising), and fall back on a rule |
| P7 | **Never block logging.** An unknown or implausible value is questioned inline, and the set can always be logged |
| P8 | **Undo is one tap away:** in the app always (the utility row), on the DONE card ("↶ ביטול סט אחרון"), on the watch in the long-BACK menu. 3.0.1: the REST and GO card has no undo, its button is the next start; on the lock screen, P3's "undoing a log" is the DONE card's. It names what it undoes, including steps taken on another surface |
| P9 | **Every command that changes a set names the set it was shown.** A surface that is out of date can do nothing worse than nothing |
| P10 | **No timeout ever deletes what the owner did.** A forgotten session is saved, not dropped (§4.12) |

### 1.3 Success metrics

**Physical actions from pocket (or wrist) to a logged set.** Target: 2 or fewer on each phone's default
surface, per tap. 3.0.1: a set counted in reps takes two taps on the phone (▶ before it, ✓ after it); D38: two
presses on the watch too (start, done), or one through its menu's "Set N already done".

| Surface | Phone | Today | v3 target | How measured |
|---|---|---|---|---|
| Watch START, Spotter watch app (**primary**) | any | 2 presses (start, finish) | **2 presses** (start, done; D38), no phone, each shown in the same frame | D13 |
| CLASSIC pill on the lock screen | Pixel | not possible (E1) | **2** per tap: wake, tap; two taps per set, ▶ then ✓ (3.0.1) | s13 (with a PIN), D2 on a Pixel if available |
| CLASSIC pill, One UI lock-screen style "Details" | S23 Ultra | not possible | **2** per tap (▶, then ✓) | D2, D14 |
| CLASSIC, One UI lock-screen style "Icons only" | S23 Ultra | not possible | 3 per tap (wake, pull the shade down, tap). The one-time tip (§4.5) moves the owner to "Details" | D14 |
| LIVE in the One UI Now Bar with music playing | S23 Ultra | — | measured; reportedly 4 (wake, swipe past the music, expand, tap) [reported] | D6 |
| App, screen on | any | 2 taps | **2** (3.0.1: ▶, then ✓; 3.0.0 had 1) | AC-P1 |

**Other metrics.**

| Metric | Today | v3 target | How measured |
|---|---|---|---|
| Seconds from pick-up to reading the rest left, locked | not possible (E1) | **≤ 2 s** at 40 cm | D1 |
| Unlocks per set on the common path | 1 or more | **0** | s13 (PIN set, `isDeviceLocked()` before and after), D2 |
| App hero cap height (legible at 1 m with "screen always on") | about 7 mm (64 px) | **≥ 12 mm**: REST ≈ 18 mm, GO ≈ 12 mm | Playwright bounding boxes, at 1 CSS px = 1 dp = 0.159 mm and cap height ≈ 0.7 em |
| Sounds per rest | 1, or 0 with the watch app open | **exactly 1**: the alert (LOUD route), the app cue (QUIET) or the earbud chime (NONE with earbuds) | D5, D5b |
| Wrist buzzes per rest | 1, or 2 when two paths fire | **exactly 1** | D9, D5b |
| Sets undone by the Garmin LAP habit | — (BACK = undo today) | **0** | D13 |
| Sets lost when the app is never opened after a workout | all unsynced sets after 3 h (`stop()` deletes the queue) | **0** | AC-U13, D16 |

**Legibility.** A 26 dp collapsed digit has a cap height of about 2.9 mm: about 25 arc minutes at 40 cm,
comfortable at pick-up distance. The 44 dp expanded hero is about 4.9 mm. The app hero is the 1 m surface
(about 60 arc minutes). The colour, the icon and the chip are the glance surfaces: they can be read without
reading digits.

---

## 2. The shared state model

### 2.1 Layers

```
focus machine (machine.ts / WorkoutMirror.java)        phases: ready | working | rest | done   (unchanged)
        │  + plan step, clock, flags, cursor.next (new, §2.5)
        ▼
liveView(plan, state, now)  (liveView.ts / WorkoutLiveView.java)   display state + flags   (new, pure)
        │
        ├── app focus mode (§3)      ├── card + chip (§4)      ├── rest-end alert (§4.10)      └── watch (§2.8)
```

- `liveView` is a **pure function**. JS and Java run the same table-driven fixtures:
  `src/features/focus/__fixtures__/liveView.json`, owned by APP and read by the NATIVE JUnit test.
- The watch derives the same display state from the `state` keys it gets (`ph`, `rl`, `el`, plus the
  optional keys of §2.8).

### 2.2 Display states

| Display state | Condition (from the machine) | Hero | Card colour / icon |
|---|---|---|---|
| **REST** | phase `rest`, `restSec > 0` and `now < restEndsAt` | the time left, "1:23" | sky blue / hourglass |
| REST · *last 10* (flag) | REST and `restEndsAt − now ≤ 10 s` | as REST, in the accent colour | **app and watch only**; the card does not change |
| REST · *next exercise* (flag) | REST and the cursor's exercise differs from the logged set's | time left, plus the station card | sky blue / hourglass |
| **GO** | phase `ready`; **or** phase `rest` with `restSec > 0` and `now ≥ restEndsAt`; **or** phase `rest` with `restSec = 0` (a 0 s transition: superset or drop set) | the load to lift, "80 ק״ג × 8" | green / play |
| GO · *intro* (flag) | GO, and no set of the cursor's exercise has been logged in this session (from `ready` **or** from a rest) | as GO, plus the station card and memo | green / play |
| GO · *late* (flag) | phase `rest`, `restSec > 0`, and `now − restEndsAt ≥ 1 s` | as GO, plus "0:42 מאז סוף המנוחה" | green / play |
| GO · *superset* / *drop* (flags) | phase `rest`, `restSec = 0`, a set was just logged; *drop* when the cursor set's kind is `drop` | as GO, labelled "סופרסט · 2/2 · בלי מנוחה" or "דרופ סט · בלי מנוחה". **Never late** | green / play |
| GO · *started* (flag): **in set** (3.0.1) | phase `working` on a set counted in reps (started with "▶ התחלת סט 3" on the card or in the app, with LAP on the watch, or from a v2 watch) | "בסט" / "In set": the set clock counting up from the start, the target under it | neutral / stopwatch (`bg_card_hold`, `ic_stat_hold`) |
| **WORKING** | phase `working` on a timed hold | the hold time | neutral / stopwatch |
| WORKING · *paused* (flag, phase 4) | `pausedAt` set (auto pace, V3 §9.4) | frozen time | neutral / pause |
| **DONE** | phase `done` | summary | none / check |

Other flags: `lastSet` (the cursor set is the last of its exercise), `pr` (the logged set is a record) and
`justLogged` (a LOG in the last 2 s). 3.0.1 removed `undoWindow`: the card no longer turns into an undo
after a log (§4.7).

Flags change copy and add a card. Only `intro`, `late` and `started` change which card actions exist
(§4.7). None of them is a machine phase, which keeps the mirror and the watch protocol unchanged.

### 2.3 Derivation (pseudo-code, normative)

```ts
type LiveState = 'go' | 'rest' | 'working' | 'done'
interface LiveView {
  state: LiveState
  last10: boolean; late: boolean; intro: boolean; nextExercise: boolean; started: boolean
  lastSet: boolean; superset: boolean; drop: boolean; paused: boolean; pr: boolean
  justLogged: boolean              // 3.0.1: no undoWindow
  step: SessionPlanStep            // the cursor set: the NEXT set in REST / GO, the set being done in WORKING
  logged?: LoggedRef               // the set just logged (REST, and GO after a rest)
  go?: { reps: number | null; weightKg: number | null }   // what a LOG would log now: goValues (§2.5)
  goAt?: number                    // when GO began: restEndsAt, or phaseStartedAt for ready / working
  restLeftMs?: number; lateMs?: number
}
const LOG_GUARD_MS = 2_000, START_GUARD_MS = 2_000, SET_GUARD_MS = 3_000   // §2.5, §2.6

function liveView(plan, s, now): LiveView {
  if (s.phase === 'done') return { state: 'done', … }
  const step = plan.steps[s.stepIndex]
  const intro = !plan.exercises[step.exerciseIndex].sets.some((x) => s.status[x.setId] === 'done')
  const justLogged = s.lastLogAt != null && now - s.lastLogAt < LOG_GUARD_MS
  if (s.phase === 'working')
    return step.logType === 'duration' || s.pace === 'auto'
      ? { state: 'working', paused: !!s.pausedAt, … }
      : { state: 'go', started: true, goAt: s.phaseStartedAt, intro, go: goValues(s, step), … }
  const zero = s.phase === 'rest' && s.restSec === 0
  if (s.phase === 'rest' && !zero && now < s.restEndsAt!) {
    const left = s.restEndsAt! - now
    return { state: 'rest', restLeftMs: left, last10: left <= 10_000, justLogged,
             nextExercise: s.logged != null && step.exerciseIndex !== s.logged.exerciseIndex,
             go: goValues(s, step), … }
  }
  const goAt = s.phase === 'rest' ? s.restEndsAt! : s.phaseStartedAt
  return { state: 'go', goAt, intro, justLogged, go: goValues(s, step),
           late: s.phase === 'rest' && !zero && now - goAt >= 1_000,
           superset: zero && s.logged != null && step.kind !== 'drop',
           drop: zero && s.logged != null && step.kind === 'drop', … }
}
```

- `rest` with `restEndsAt` in the past is **GO**. The machine keeps phase `rest` (so undo and `+30 s` work as
  today), but every surface shows GO.
- A 0 s transition is phase `rest` with `restSec: 0` and `restEndsAt = at` (that is what `tap()` produces
  today). It is GO at once and never late.
- The watch applies the same rule from `rl` and `ph`: `ph = rest` with `rl ≤ 0` is GO, and a 0 s transition
  arrives as `rl = 0` and is never shown as late.

### 2.4 Surface matrix

| State | App (§3) | Card CLASSIC (§4.4) | Card LIVE (§4.3, opt-in) | Alert 7302 | Watch app |
|---|---|---|---|---|---|
| REST | countdown hero, tonal button "▶ התחלת סט 3" | sky blue; countdown hero; pill `▶ סט 3` | bar fills with time; chip counts down | — | countdown; "סט 2 · נרשמו 8" |
| REST · last 10 | accent digits, "עוד רגע", one light haptic | no change | no change | — | digits turn yellow (the watch keeps its yellow, 3.0.1), no buzz |
| REST · next exercise | station card | title is the next exercise; text is the memo | same | — | next exercise and memo |
| GO | load hero, green button "▶ התחלת סט 3" | green; load hero; pill `▶ סט 3` | full green bar; chip "סט 3" | **one**, at the rest end, on LOUD and QUIET only (§4.10) | "עכשיו"; one long buzz at the rest end on route NONE |
| GO · late | "0:42 מאז סוף המנוחה" line, `עוד 30 שנ׳` | text line counts up | header counts up | already shown; times out after 15 s | "עברו 0:42" |
| GO · started: **in set** (3.0.1) | "בסט", the set clock counting up, the target; button "✓ סט 3 בוצע" | neutral; the set clock; pill `✓ סט 3` | header counts up from the start | cancelled by the start | as today (unchanged in 3.0.1) |
| GO · intro | station card | title is the exercise; text is the memo; weight actions | same | — | exercise and memo |
| WORKING (hold) | hold hero | neutral; hold countdown; pill `■ סיום` | bar fills with the hold | — | hold countdown |
| DONE | summary | normal template; foreground service kept until saved | not promoted | — | done screen |

**3.0.1:** in REST and GO the app's button reads "▶ התחלת סט 3" and the card's pill `▶ סט 3`. "✓ סט 3 בוצע"
and `✓ סט 3` exist only in the set (the in-set row).

### 2.5 One action: the `LOG` and `SET_NEXT` events

**New reducer events** in `machine.ts`, additive:

```ts
| { type: 'LOG'; at: number; setId?: string; reps?: number; source?: 'app' | 'notification' | 'watch' | 'media' }
| { type: 'SET_NEXT'; at: number; setId?: string; reps?: number | null; weightKg?: number | null }
| { type: 'TAP'; at: number; setId?: string; source?: 'app' | 'notification' | 'watch' | 'media' }   // 3.0.1: id and source
```

**New cursor field** in `FocusCursor` and in the snapshot:

```ts
/** Rest only: the lifter's change to the UPCOMING set's target (the GO screen), not yet logged. */
next?: { reps?: number | null; weightKg?: number | null }
```

This field exists because, **in phase `rest`, `cursor.pendingReps` / `pendingWeight` hold the LOGGED set's
values** (machine.ts header: "pendingReps/pendingWeight are ITS values"), and `SET_REPS` / `SET_WEIGHT` in
rest edit the logged set. The GO screen after a rest is phase `rest`, so it needs its own slot.

**`goValues(state, set)`** (normative): the values a LOG logs and the GO screen shows.
- phase `ready` or `working`: `{ reps: cursor.pendingReps, weightKg: cursor.pendingWeight }`, the cursor
  set's own values, as today;
- phase `rest`: `{ ...prefill(state, set), ...cursor.next }`. **Never** `cursor.pending*` in rest.

**LOG semantics.** The first matching row wins.

| # | Current phase / set | LOG does | Undo entries |
|---|---|---|---|
| 1 | `done` | nothing | 0 |
| 2 | `setId` is given and differs from `cursor.setId` | nothing: the surface was stale (P9) | 0 |
| 3 | `at − lastLogAt < 2000 ms` (**double-tap guard**, `LOG_GUARD_MS`) | nothing | 0 |
| 4 | `working` | exactly what `TAP` does in working: log the set (with `reps` overriding `pendingReps` when given) and start the rest, or finish. **Nothing** when the set started less than `SET_GUARD_MS` (3 s) ago and the LOG comes from the card or the app, or less than `LOG_GUARD_MS` (2 s) ago from the watch or the music buttons (3.0.1, §2.6) | 1 |
| 5 | `ready` / `rest`, and the set is timed (`logType: 'duration'`) or auto-paced | exactly what `TAP` does there: start the hold (→ working). **This is the only start step left** | 1 |
| 6 | `ready` / `rest`, the set is counted in reps | **start and log in one step:** `stopRest` (if rest), then `logSet {setId, values: goValues(state, set) with reps overriding when given, completedAt: at, startedAt: setStartAt(...)}`, then `nextAfter` → `startRest {seconds, endsAt: at + restSec·1000, setId}`, or a 0 s rest, or `finish`. Since 3.0.1 the card and the app start the set first (`start {id}`, `TAP`), so this row serves the watch's START, the music buttons and an older card's ✓ | **1** |

- `state.lastLogAt = at` after every LOG that logs a set.
- `TAP` stays, with one change: from `rest` it starts the set with `goValues` instead of `prefill`, so a GO
  edit survives a start from the watch's LAP. It serves holds, LAP, the v2 watch's `start` / `finish`, the
  card's and the app's "▶ התחלת סט" (3.0.1) and the existing tests. 3.0.1: it carries `setId` (a TAP naming
  another set does nothing) and `source`; from the card or the app the start and set guards of §2.6 apply.

**SET_NEXT semantics.** An edit, not a transition: no effect, no undo entry.
- If `setId` is given and differs from `cursor.setId`: nothing.
- Phase `ready`: the same as `SET_REPS` / `SET_WEIGHT` today (it edits `pending*`).
- Phase `rest`: merge into `cursor.next`.
- `next` is dropped on every transition, because `commit()` builds a new cursor. `skip()` and `jump()` in rest
  spread the old cursor, so they must delete `next` explicitly. `adjustRest()` keeps it.
- The carry rule applies when the set is logged: `carryAfter` sees the logged weight.

**Commands that carry a set id** (`NativeCommand` gains `id?: string`, `r?: number`, `w?: number | null`):

| Command | Fields | Event | Rule |
|---|---|---|---|
| `log` **new** | `id`, optional `r` | `LOG {setId: id, reps: r}` | the LOG table |
| `start` (existing; **3.0.1** from the card) | `id` | `TAP {setId: id, source}` | only in `ready` / `rest`; no-op on another set and within `START_GUARD_MS` of the last log (§2.6). `finish` maps to the same `TAP` in `working` |
| `next` **new** | `id`, `r` and/or `w` (absolute) | `SET_NEXT` | no-op on another set |
| `reps` (existing) | `v` absolute; **new** optional `id` = the logged set | `SET_REPS` in rest | no-op when `id` differs from `cursor.logged.setId` |
| `adjustRest` (existing) | `v`; **new** optional `id` = the cursor set | `ADJUST_REST` | no-op when `id` differs from `cursor.setId` |
| `undo` (existing) | **new** optional `id` = the logged set it undoes | `UNDO` | no-op unless the newest undo entry logged that set, and no-op within 2 s of that LOG (§2.6) |

- **Every surface names the set**: the card's actions and pill (id in the PendingIntent, §4.7; 3.0.1:
  `start {id}` outside a set, `log {id}` in it), the v3 watch's START, LAP and menu items (`sk`, mapped to the set id
  through the plan), and the music buttons (WorkoutMedia knows the cursor at the moment of the press). The app's own
  button sends `TAP {setId, source: 'app'}`, then `LOG {setId, source: 'app'}` (3.0.1).
- The phone maps a v2 watch's `start` to `TAP`, so a v2 watch keeps its two presses.
- The 2 s guard stays as a second layer, the same in JS and Java. No real set takes less than 2 s. 3.0.1 adds the start and set guards of §2.6 for the card and the app.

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
- **What the machine undoes:** LOG, TAP (start and finish), skips and jumps, which is its transition history
  today ("Transitions only: edits are not undone"). Reps and weight edits are corrected with the same
  stepper. `+30 s` and `−15 s` are reversed with the other pill (`adjustRest` makes no undo entry). Replace
  and Later are undone by the controller (§3.8).
- **Undo from the card** (3.0.1: only the DONE card's "↶ ביטול סט אחרון"; the REST and GO card has no undo)
  carries the logged set's id. It does nothing if the newest undo entry did not log that set, and nothing
  within 2 s of that LOG (`UNDO_GUARD_MS`).
- **Start, then done: the bounce guards (3.0.1).** The card's pill and first action, and the app's big
  button, put "✓ סט 3 בוצע" where "▶ התחלת סט 3" was, and the reverse, so the second tap of a bouncy double
  tap lands on the other half of the cycle. Two rules, for presses from the card or the app only (`source`
  `notification` or `app`); the watch and the music buttons are exempt:
  - **Set guard:** a set started less than `SET_GUARD_MS` = 3 s ago is not logged (LOG row 4, `TAP` in
    `working`). No real set takes 3 s. Auto pace (stretching) is not the start-then-done cycle: an
    auto-paced hold's Skip keeps the 2 s `LOG_GUARD_MS`, as in 3.0.0 (`endGuardMs`).
  - **Start guard:** a start that arrives less than `START_GUARD_MS` = 2 s after a LOG is ignored (`TAP` in
    `ready` / `rest`).
  - **Save guard:** after the last set, the DONE card's `[שמירה]` takes the pill's place, and the app's DONE
    view puts "שמירה וסיום" (and, at 360 dp, the edge of the cool-down's "התחלה") where the big button was.
    Both do nothing within `LOG_GUARD_MS` = 2 s of that log (`WorkoutSession`, §4.12; `FocusMain`).
  - **Where.** JS: `machine.ts` (`tapEvent`, LOG row 4, `isTapSource`). Java: `WorkoutMirror` (`tapAllowed`
    for `start` / `finish`, row 3b of the log path), with the same constants. The `presses` cases of
    `liveView.json` run on both sides. The app's button is dimmed while a guard holds (`screen.ts`
    `guardUntil`, `aria-disabled`); a guarded card press changes nothing and does not vibrate (§4.7).
- **The watch's own guards (D38).** The watch measures the same two guards on its own screen before it
  sends anything: done is refused while the set on screen has run less than 3 s, a start from REST or GO
  (and the menu's "already done") less than 2 s after the log on screen; a refused press gives the nope
  haptic and sends nothing (§2.8). With sync v4 its commands carry `wg: 1` and the phone skips its own
  guards for them, so a press the screen accepted is never refused after a slow link (V3-CONTRACTS §15).
- `UNDO_LIMIT` stays 30. The app names each undo and its source (§3.10): "↶ ביטול · סט 3 נרשם מההתראה".
- **Native undo** (the watch menu, the DONE card; 3.0.1: the REST / GO card has no `↶`) applies the same
  resume rule in `WorkoutMirror`.

### 2.7 Set start time and Garmin laps

**`WorkoutSet.startedAt`** comes from `setStartAt(state, at)`. This replaces V3-SPEC §7.4's
"startedAt = phaseStartedAt".

| How the set was logged | `startedAt` | Why |
|---|---|---|
| explicitly started (WORKING: holds, START or LAP on the watch (D38), v2 watch START) | `phaseStartedAt` of the working phase | known exactly |
| LOG in GO: phase `ready`, or `rest` with `at ≥ restEndsAt` | `max(goAt, at − 90 s)` | the set began after GO; 90 s (`SET_WINDOW_MAX_SEC`) bounds a late start |
| LOG while the rest was still counting (rest cut short) | `max(restStartedAt, at − 45 s)` | unknown; 45 s (`EARLY_SET_EST_SEC`) is a typical set |

`setHeartRate(series, set)` (V3 §7.4) uses the window `[startedAt, completedAt]`. The one-press rows are
estimates; the Garmin LAP rhythm gives exact times.

**Garmin laps** (watch, `Recorder.mc`; this replaces the §7.1 row "A set starts (ready / rest → working)").
A lap is still **one set plus the rest after it**. The boundary between lap N and lap N + 1 is the first of:

1. the watch's **local rest countdown reaching 0** (the GO moment; `rl` from the last `state`);
2. a `state` that shows the next set **already logged while its rest was still counting** (rest cut short),
   or the watch menu's "Set N already done" in REST (which sends `log`);
3. an explicit start into WORKING: a hold, START or LAP in REST (D38), or a v2 START;
4. a `state` entering `ready` on a new `sk` after a skip or jump.

Rules:

- **At most one lap per `sk`.** `sk` is in every non-idle `state` from phase 2b (§6.5 moves it from phase 4).
  So a LAP start after the countdown reached 0 opens no second lap.
- **Undo never removes a lap.**
- Known inaccuracy: in case 2, the early set lands at the end of the previous lap (§6.6, R9). The lap's
  set fields are written from the set that is logged when the lap closes.

### 2.8 Watch protocol (`p` stays 1)

**New optional `state` keys**, scoped to `t: 'state'`. None collides with the v2 keys
(`t p ts ph ex sn sc en ec w r k d el rl nx sd st wt rv`) or with V3 §5.2.

| Key | Type | Meaning |
|---|---|---|
| `ot` | `1`? | **One tap.** The v3 button map below. Absent: the v2 map |
| `mm` | string? | Station memo of the cursor set, sent in REST · next exercise **and in GO · intro**, at most 24 characters, cut at a word boundary |
| `pr` | `1`? | The set just logged is a record. The watch shows "שיא" / "PR" under the countdown |
| `nr` | number? | Rest states only: the reps of the GO target (`goValues`, §2.5), so the watch can switch from REST to GO locally and show the GO target |
| `gn` | number? | Rest states only: the set number of the logged set, for "סט 2 · נרשמו 8" |
| `rd` | number? | 3.2.0 (D57): the rest display, bit 1 counts up, bit 2 adds the rest's length ("1:22 / 2:00"). Absent = 0 |
| `wf` | number[]? | 3.2.0 (D56): the owner's watch fields, codes in order (`core/watchFields.ts`). Absent: the watch keeps its last list |

The v2 keys keep their meaning: in rest, `r` is the logged set's reps and `w` is the cursor set's load.

**3.2.0 on the watch screens (D55–D58).** Every screen shows the time of day small at the top centre,
between the recording dot and the sync dot, in the watch's 12 / 24 h format. The top line above the
big number holds the screen's word and the owner's fields in their order, at most three groups; a
group that does not fit is dropped, the big number never moves. The set on screen reads "סט n/N",
the logged set "סט n"; "תרגיל n/N" is an optional field. With `rd` the REST and transition counts can
count up and add the length; the ring, the last-10 s amber and the overtime "+0:26" stay on the time
left. When the watch app exits mid-workout, the next start within 3 h shows the last state at once,
counted on, before the phone answers.

**New watch → phone commands**, sent only when the last `state` had `ot`:
- `{t:'cmd', c:'start', rv, sk}`: START or LAP outside a set (D38; a tap does nothing since D53) → `TAP` in `ready` / `rest`. A
  3.0.x phone ignores `sk`.
- `{t:'cmd', c:'log', rv, sk}`: LOG for the set that `sk` names: done in WORKING, and the menu's "Set N
  already done" in READY, GO and REST (the one-step start + log). The phone turns `sk` into the set id
  through the plan, so a log that waited behind a heart-rate batch (up to 8 s, V3 §5.1) is a no-op if the
  set was logged meanwhile on the phone (§2.5 row 2). A done on a set whose `sk` the watch does not know
  (it started the set on a rest it only predicted, below) goes as `finish` without `sk`, which a 3.0.x
  phone applies only in `working`.
- `{t:'cmd', c:'nreps', v, rv, sk}`: the absolute reps of the GO target → `SET_NEXT {reps: v, setId}`.
- `finish`, `reps` and `undo` keep their v2 meaning; `skip` is End rest.
- Sync v4 (V3-CONTRACTS §15) carries the same presses as entries of one acknowledged list (`cs`), each
  bound to the set the watch showed and back-dated to the press. Both sides have it (wave 2 of D38): the
  tables below are the watch with a sync v4 phone; with a 3.0.x phone (its states have no `cy`) the
  differences in §2.8.5 apply.

**The watch press table (D38).** It covers the epix 2 Pro (51, 47 and 42 mm). `sk` is the stepKey of the
cursor set the watch is showing.

| Button | What it is |
|---|---|
| START | Top right. During a workout it acts on key-down (`MainDelegate.onKeyPressed`, D54); idle and update on its `onKey`. A tap on the screen does nothing (D53) |
| LAP | BACK pressed briefly (`B_LAP`) |
| UP | Middle left, acts on release |
| DOWN | Bottom left |
| MENU | Long BACK (`B_LONG_BACK`) or long UP (`onMenu`); a long touch does nothing (D53) |

| Haptic | Pattern |
|---|---|
| start | 1 short buzz (100 %, 150 ms) (D54) |
| done | 2 short buzzes (100 / 150, gap 250, 100 / 150) (D54) |
| nope | 3 weak ticks (25 / 30, gaps 60) |
| edit | `tap()` (40 / 40) |
| override | 500 ms at 70 % (D54) |

Every haptic follows the watch's vibration setting. Every press redraws in the same frame
(`WatchUi.requestUpdate` in the key handler), and the haptic plays before anything is sent. D54: the
start and done patterns are also played when the phone starts or marks the set (a state that moves
READY / REST → WORKING, or WORKING → REST / DONE with one more set done, and is not the answer to a
watch press, an override, an undo, the first state after a silence of 75 s or a mailbox state), and
for stretch holds (every hold starts with 1 short, ends with 2 short).

**2.8.1 Manual pace (`ot`, no `au`).**

| Screen (phase) | START | LAP (BACK short) | UP | DOWN | MENU |
|---|---|---|---|---|---|
| **READY**: before the first set | **Start set N**: `start {sk}`. WORKING at once, timer from 0. Haptic: start. No guard | Same as START | Next reps +1: `nreps {sk, v}`. Haptic: edit | Next reps −1 (`nreps`). Haptic: edit | Menu (§2.8.3) |
| **REST**, countdown running | **Start set N early**: `start {sk}`. WORKING at once. Haptic: start. **Guard:** nope for the first 2 s after the log on screen | Same as START | Logged set's reps +1: `reps {sk, v}` (the phone applies it to the logged set of cursor `sk`). Haptic: edit | Logged set's reps −1 (`reps`). Haptic: edit | Menu |
| **GO**: REST with the countdown at 0 (overtime) | **Start set N**: `start {sk}`. WORKING at once. Haptic: start. **Guard:** 2 s after the log (reachable only with a rest under 2 s, such as a 0 s superset rest) | Same as START | Next reps +1 (`nreps`) | Next reps −1 (`nreps`) | Menu |
| **WORKING** | **Done**: `log {sk}`. At once: the rest after it, the toast "סט 3 בוצע" / "Set 3 done", sets done + 1; the last set: DONE at once. Haptic: done. **Guard:** nope while the set on screen has run less than 3 s; the START label shows "בוצע" / "Done" dimmed meanwhile | Same as START | nothing | nothing | Menu |
| **DONE** | "לסיים ולשמור את האימון?" / "End and save the workout?" (`A_CONFIRM_END`); nothing is sent until it is confirmed | The hint "ביטול: החזקת BACK" / "Undo: hold BACK" for 2 s | nothing | nothing | Menu |
| **IDLE**: no workout on the phone | Sends a hello (asks the phone again) | Passed on: leaves the app | nothing | nothing | nothing |
| **HINT**: the first-run hint (`otHint2`) | Closes the hint, **and** acts as on the screen below | Same as START | As on the screen below | As on the screen below | Menu |
| **UPDATE**: protocol mismatch | Sends a hello | Leaves the app | nothing | nothing | nothing |

- **While an undo waits for the phone** ("ביטול..." / "Undoing...", at most 10 s), START, LAP, UP and DOWN
  give nope with that toast and change nothing. MENU still opens.
- **When 16 presses wait for the phone's acknowledgement** (the phone gone for a while, about 7 sets), a
  new press gives nope with "אין חיבור לטלפון" / "Phone not connected". End workout waits instead: it goes
  once the phone has every press made before it.
- **The rest after a done.** The watch shows it at once from the phone's `nn` preview: the next set, its
  number and the countdown from the press. When the link has been down for more than one cycle (no
  preview for the set on screen), the countdown reads "--" and the next-set line "הסט הבא" / "Next set"
  (the "degraded" rest). A start and a done made on it go with `sk` −1, which the phone applies only to a
  start in `ready` / `rest` and a log in `working`; every other press there (reps, End rest, Undo, Cancel
  set) gives nope and "לא עכשיו" / "Not now".
- **Every press sends the whole list** of presses the phone has not acknowledged; it goes again 1, 2 and
  4 s later, then every 5 s, with no time limit, until a phone state acknowledges it. Heart-rate batches
  wait while a press younger than 10 s waits. A press the phone has not acknowledged for 5 s draws a
  small hollow grey circle at the top, beside the red recording dot, until the phone answers. The red
  "אין חיבור לטלפון" / "Phone not connected" line (75 s without a message) is unchanged.
- **"Set 0" never shows.** A set the watch only guessed has no number: "Set done", "Cancel set".

**2.8.2 What the screen shows right after each press.**

| From | Press | Screen at once | What the phone's answer changes |
|---|---|---|---|
| READY, REST or GO | START | WORKING, set N, 0:00, the GO target's reps (`nr`); a timed set its seconds | Nothing when it agrees: the set clock counts from the phone's start time (`ps`) through the clock offset, which slews by at most 100 ms a second. 3.0.x: the set clock re-bases on the phone's WORKING |
| WORKING (≥ 3 s) | START | REST: "Set N done", the logged reps (the current `r`), the next set from `nn` and the countdown `rl` from the press. 3.0.x: the countdown "--" and "Next set" | Nothing when it agrees; a record badge (`pr`) can appear. 3.0.x: the phone's REST fills in the next set and the countdown, with no buzz |
| WORKING, the last set | START | DONE at once. 3.0.x: the degraded REST until the phone's DONE (about 1–3 s) | DONE |
| REST | UP or DOWN | the logged reps ± 1 | Nothing |
| READY or GO | UP or DOWN | the next reps ± 1 | Nothing |
| Any | menu "Undo last set" or "Cancel set N" | unchanged, the toast "ביטול..." / "Undoing..." | The undone state, then `tap()` and "בוטל" / "Undone"; or nope and "לא בוטל" / "Not undone". After 10 s without an answer the toast "הביטול ממתין לטלפון" / "Undo waits for phone", and presses work again; the undo still reaches the phone |

The phone's answer never flips the screen back: the watch shows each phone state with its own presses
that the phone has not acknowledged yet replayed on top. The **override** haptic and the toast
"בטלפון: <phase>" / "Phone: <phase>" fire only when the phone acknowledged a watch start, done or End rest
and its state disagrees in phase, set or sets done, for example when the card did something first or the
plan was edited. With a 3.0.x phone the **expectation guard** does this instead: for 8 s after a start or
a done the watch ignores phone states that predate the press (READY / REST of the same set after a start;
READY / REST / WORKING of the same set after a done; the same set means the same `sk`, or the same set and
exercise numbers while `sk` is unknown). Ignored states still count as contact. At 8 s the watch sends one
hello. A later state that still contradicts the press wins, with the override haptic and the toast.

**2.8.3 The menu (MENU), manual pace.** Items in order, only those that apply. Each item is **checked again
when it is chosen**; a stale item gives nope and "לא עכשיו" / "Not now".

| Screen | Items |
|---|---|
| READY or GO | **"סט 3 כבר בוצע" / "Set 3 already done"**: `log {sk}`, the one-step start + log; at once the rest after it, haptic done; guard 2 s after the last log. Then End workout, Exit app (with its existing variants) |
| REST | "ביטול סט אחרון" / "Undo last set" (`undo {sk, x:'l'}`; not predicted). Then **Set N already done** (as above), End rest (`skip {sk}`; haptic edit; "Not now" once the countdown is over), End workout, Exit app |
| WORKING | **"ביטול סט 3" / "Cancel set 3"**: `undo {sk, x:'s'}`, not predicted, which undoes only that set's start (the rest before it comes back). Then End workout, Exit app |
| DONE | Undo last set (`undo {sk: −1, x:'l'}`, the phone's plain undo), End workout (confirm), Exit app |

"Set N already done" is not offered on a timed set (its log from a rest only starts the hold) nor while
the watch does not know the cursor set (the degraded rest).

**2.8.4 Auto pace (`au`, stretching): the map does not change.**

| Screen (phase) | START | LAP | UP | DOWN | MENU |
|---|---|---|---|---|---|
| READY | Start the first hold (`start`) | Undo | nothing | Start (skip the countdown) | Menu |
| WORKING (a hold) | Pause or resume | Undo | +10 s (`hold {v, sk, ph}`) | Skip: end the hold (`finish`) | Menu |
| REST (countdown) | Pause or resume | Undo | +10 s | Skip: start the next hold | Menu |
| DONE | As in manual DONE | As in manual DONE | nothing | nothing | Menu |

`pause`, `resume`, `hold`, `ae`, `as` and the skips travel in the `cs` list and are back-dated; pause,
resume and +10 s show at once, `ae` / `as` go once per edge 1.5 s after the watch's own 0, and the list's
resend replaces AutoEdge's (3.0.x phone: the legacy commands and AutoEdge's resend). LAP in a hold undoes
its start (`undo {x:'s'}`). The buttons do not change.

**2.8.5 With a 3.0.x phone (its states have no `cy`): the legacy path.** The watch takes it on a state
without `cy`; while presses wait for a sync v4 phone's acknowledgement it first gives such states 10 s (a
restarted phone sends them until it hears from the watch), then drops those presses.

| Screen | Press | Difference from §2.8.1 |
|---|---|---|
| READY, REST or GO | START or LAP | the legacy `start` (with `sk`, which the phone ignores); the same prediction |
| WORKING | START or LAP | the legacy `log {sk}` (or `finish` when `sk` is unknown). The prediction is the degraded REST until the phone's state arrives in about 1–3 s. No "Logged" lock: START works at once |
| Any | the phone's answer | the expectation guard (8 s), then the phone wins with the override haptic |
| WORKING | MENU | "Cancel set N" sends the plain `undo` |
| REST or DONE | MENU, Undo | the plain `undo`, not predicted; a plain undo that timed out is not sent again (a second copy would undo a second step) |
| All | timers | counted from receipt; a phone with the N1 link stamps them at send, a 3.0.1 phone when it builds the state |

The watch link sends the next message as soon as one is out. A start, log, finish, skip or end that fails
is sent again after 0.7, 1.4 and 2.8 s, then every 5 s, for up to 30 s, and is never dropped to make room;
a log or finish goes out at least 2.2 s after the last start or log the phone received, so the phone's 2 s
guards cannot drop it. A hello waits behind a press and replaces a queued hello. Heart-rate batches keep
5 s clear of a press (`HR_QUIET_MS`).

**2.8.6 Without `ot`** (a v2 phone) the v2 map stays: START starts, finishes or confirms the end, BACK
(LAP) undoes, UP / DOWN fix the logged reps in REST. The guards and haptics of §2.8.1 apply to START.

**2.8.7 What changed from 3.0.1 (D38).**

| Button and screen | 3.0.1 | Now |
|---|---|---|
| START in REST or GO | logs set N in one press and jumps to the next rest | starts set N |
| START in WORKING | `finish`; the screen waited for the phone | done (`log {sk}`); the next rest shows at once |
| LAP in REST or GO | start | start (unchanged) |
| LAP in WORKING | `finish`, waiting for the phone | done at once (same as START) |
| The one-press log | START | the menu: "Set N already done" |
| Bounce protection | START debounce 1 s, then an 8 s "✓ Logged" lock | guards on the screen's own times (3 s for done, 2 s for start) with the nope haptic, and no lock |
| Feedback | a redraw on the next 250 ms tick; no vibration on START, LAP, UP or DOWN | a redraw in the same frame; a haptic per action |
| Sync with the phone | each press its own command, applied when it arrived; timers counted from receipt | one acknowledged list of presses, applied once and back-dated to the press; the phone's state with the presses it has not acknowledged on top; timers from the phone's own times (sync v4, V3-CONTRACTS §15) |

- **Why both buttons.** In Garmin's Strength activity, LAP ends a set and LAP again ends the rest
  [reported]. LAP keeps that rhythm (start, done), START does the same, so either button works, neither
  short press undoes anything, and undo stays in the menu. Every set started on the watch has an exact
  start time (§2.7).
- **First-run hint**, shown once (watch storage key `otHint2`, so a watch that saw the 3.0.x hint sees the
  new map once), on the first `state` with `ot`:

  | he | en |
  |---|---|
  | START = התחלה / בוצע | START = start / done |
  | LAP = התחלה / בוצע | LAP = start / done |
  | החזקת BACK = תפריט | Hold BACK = menu |
  | החזקת UP = תפריט | Hold UP = menu |

- Code: `ButtonMap.mc` (the map, every cell in `tools/button-map.test.mjs`), `MenuModel.mc` (the menu and
  the START label, `tools/menu-model.test.mjs`), `Session.mc` and `Link.mc` (run as JavaScript by
  `tools/session.test.mjs` and `tools/link.test.mjs`), `Feedback.mc` (the haptics).

**Watch screens.** The UI strings follow the phone app's language: each non-idle state names it (`lg`:
"he", "en" or "fr"; "en" when "Watch in English" is on), and the watch keeps the last one for its next
start. Before any `lg`, and with an older phone, they follow the watch's own language (`resources-heb`,
`resources-fre`, else English); under a Chinese, Japanese, Korean, Thai or Vietnamese system language
they stay English (the fonts there have no Hebrew). The exercise names come in the same language (D76). The set is always "סט 3/4" / "Set 3/4", and the
load is the compact "80×8", the same as the card's collapsed hero.

| State | he | en | Vibration |
|---|---|---|---|
| REST | big "1:23"; "הבא: סט 3/4 · 80×8"; "סט 2 · נרשמו 8"; memo line | big "1:23"; "Next: Set 3/4 · 80x8"; "Set 2 · 8 logged"; memo line | none |
| REST · last 10 | digits turn yellow (the watch keeps its yellow accent, 3.0.1) | same | **none** (exactly one buzz per rest) |
| GO | "עכשיו"; "סט 3/4 · 80×8"; memo line on the first set of an exercise; small "עברו 0:42" when late | "NOW"; "Set 3/4 · 80x8"; memo; "+0:42" | **1 long** at the rest end, only while the watch app is open (route NONE, §4.10) |
| REST, just done (D38) | the toast "סט 2 בוצע"; the next set and its countdown from `nn`; "--" and "הסט הבא" when the watch does not know the next set (a 3.0.x phone, or the link down beyond one cycle) | the toast "Set 2 done"; the same; "--" and "Next set" | the done haptic (§2.8) |
| a press not acknowledged for 5 s | a small hollow grey circle at the top, beside the recording dot | same | none |
| WORKING (a set, from START or LAP) | "0:23"; "סט 3/4 · 80×8"; the START label "בוצע", dimmed for the first 3 s | "0:23"; "Set 3/4 · 80x8"; "Done", dimmed for 3 s | the start haptic (§2.8) |
| WORKING, reps counted (3.2.0, D71) | the count in place of the target, white: "80 ק״ג × 5/8"; "11/15 חזרות" with no load; the count alone with no target. At done the count is the logged reps ("סט 3 · נרשמו 5"); UP / DOWN in the rest correct it | "80 kg × 5/8"; "11/15 reps" | as WORKING |
| WORKING (hold) | "0:23"; "החזקה 2/3" | "0:23"; "Hold 2/3" | per V3 §9.5 |
| logged, record | "שיא" under the countdown for the whole rest | "PR" | none |
| DONE | "הושלם · 32 סטים" | "Done · 32 sets" | as today |

The watch never sends Hebrew into FIT (V3 §5.6). Hebrew appears only on the watch display.

### 2.9 Timed holds and auto pace (phase 4)

- **Manual holds** (`logType: 'duration'`, manual pace) take two actions:
  - GO shows `▶ התחלת החזקה`, and LOG starts the hold (LAP on the watch does the same);
  - WORKING shows `■ סיום החזקה`, and LOG ends it.

  The WORKING hero counts down to the target if there is one, and up otherwise.
- **Auto pace** (V3 §9.4): `AUTO`, `PAUSE`, `RESUME` and `SET_HOLD` are unchanged. LOG in auto pace is the
  same as `TAP` (DOWN on the watch in auto pace still sends `finish` / `start`, V3 §5.4). Quiet rests show
  as REST with no alert. The card shows `[השהיה] [דילוג]` (V3 §9.4 item 7); a pause is WORKING · paused.
- `ae` / `as` (V3 §5.4) already carry `sk` and are applied only on that set, the same rule as LOG.

### 2.10 The live ACTIVITY and the standalone rest TIMER

These are separate machines with their own cards (§4.16, §4.17). They share the colours, icons and the
CLASSIC / LIVE choice (§4.2).

| Machine | States | Hero | Icon | Chip (LIVE) |
|---|---|---|---|---|
| Live activity (V3 §6.5: tennis, run, treadmill, jump rope, other) | RUNNING → PAUSED ↔ RUNNING → ENDED; CHECK ("Still going?") at the time of §4.16 | elapsed active time | activity glyph; pause | elapsed chronometer; frozen time when paused |
| Rest timer (classic view's RestDock) | COUNTING → PAUSED ↔ COUNTING → OVER (alert) | time left | hourglass; pause; play when over | countdown; frozen time when paused |

When a lifting session and an activity are both live, only the session card may request promotion, so only
one chip shows.

---

## 3. In-app focus mode

### 3.1 Layout grid and sizes

Each zone keeps its place in every state, so the thumb learns one layout. Heights in CSS px.

| Zone (top → bottom) | 412 × 915 | 360 × 780 | Notes |
|---|---|---|---|
| Top bar | 48 | 48 | Start side: "A · 23:41 · 11/32" (under 400 px wide: "23:41 · 11/32"). End side: `⌄` minimise, then in phase 2b the **HR chip** "♥ 128" (32 px tall, filled by zone colour, a11y label "דופק 128, אזור 3"; dim "♥ –" when the last sample is older than 15 s; hidden without watch data), then the **live kcal** "212 קק״ל" (hidden until a `kc` arrives; under 400 px wide it moves to the recovery line). Width at 412: 145 + 48 + 64 + 72 + 3 × 8 = 353 ≤ 380 px. At 360: 110 + 48 + 64 + 2 × 8 = 238 ≤ 328 px. The `⋯` menu is in the bottom row |
| Watch strip (2b) | 32 | 32 | Only while recording is expected (`garminRecord`) and no `hello` has arrived: "כדי להקליט, צריך לפתוח את ספוטר בשעון" (V3 row 17). After `rec failed`: "ההקלטה בשעון נכשלה". Tap: the watch help sheet |
| Workout progress | 4 | 4 | one tick per set, filled when done |
| Exercise block | 54 (24 px name, at most 2 lines, + 18 px "סט 3 מתוך 4 ●●◐○") | 46 (one line) | REST · next exercise replaces it with the "exercise done" line |
| State label row | 22 | 20 | "מנוחה" / "עוד רגע" / "עכשיו" / "החזקה"; GO uses a green pill. On the other side of the row, at its end, the **"הדגמה" / "Demo" button** (3.0.1, below): a 34 px pill, 44 px to touch, laid out as tall as the label, so the row and the shrink order below are unchanged |
| **Hero** | **REST 164 / GO 107** | **REST 140 / GO 94** | REST: `clamp(120px, min(40vw, 18vh), 168px)`. GO: fitted to width (§3.4) |
| Time bar | 8 | 8 | REST and WORKING only |
| Sub-line | 26 | 24 | REST "הבא: 80 ק״ג × 8 · בפעם הקודמת 80 × 7"; GO "בפעם הקודמת 80 × 7" |
| Recovery (2b, REST only) | 22 + 24 | 22 + 24 | "התאוששות ♥ 142 ← 118 · עד עכשיו 212 קק״ל" (B10) and a 3-minute HR sparkline (V3 row 18) |
| Rest pills | 52 | 48 | `[פחות 15 שנ׳] [עוד 30 שנ׳]`; GO · late shows `[עוד 30 שנ׳]` only |
| Logged card | 64 | 56 | REST only (and GO after a 0 s transition): "✓ סט 2 נרשם · 80 ק״ג × [−] 8 [+]" |
| **Primary button** | **`clamp(176px, 26vh, 240px)` → 238** | **→ 203** | full width minus 2 × 16 px; 28 px label, 18 px sub-label |
| Utility row | 56 | 56 | RTL: `↶ ביטול` on the right, `פרטים ⌃` in the middle, `⋯ עוד` on the left; each target ≥ 56 × 88 px. For 4 s after any step the **whole row** is one undo button with the caption (§3.8) |

- **Shrinking order** when the viewport is short (large font, split screen, Garmin rows):
  1. the primary button shrinks to 176 px;
  2. the sparkline hides;
  3. the hero shrinks to 120 px;
  4. the sub-line hides;
  5. the recovery line hides;
  6. the watch strip becomes a `⌚!` chip in the top bar.

  Below 360 × 780 three last steps follow (`MAX_SHRINK` in `screen.ts`): 7. the station card's setup hint
  and the exercise-done stats line hide; 8. the station card's "הבא" header hides; 9. in GO the logged card
  of the previous set yields (a short phone, 360 × 640: GO · late with a load does not fit otherwise; the
  GO · late wireframe has no logged card, and the set stays editable in `פרטים ⌃`).

  Nothing else shrinks, and nothing scrolls.
- **Side gutters** are 16 px, with no horizontal scroll.
- **The 3D figure** is no longer drawn behind any number. It is one tap away in two places (3.0.1; 3.0.0
  shipped it in neither, and the owner could not reach the demo from the workout screen):
  - **The "הדגמה" / "Demo" button** on the state-label row, at the end side of the row (left in Hebrew, right
    in English), opposite the state pill. A secondary pill: icon (a figure in motion) and the word, 16 px
    semibold, raised fill with a hairline border. It is **44 px tall to touch** but laid out as tall as the
    22 px label: a 34 px pill (a −6 px vertical margin) that stays inside the row's 8 px gaps, clear of the
    station card and the hero, with a touch area reaching 5 px past it each way. So it never covers a number
    and never costs height: the shrink order above applies unchanged and nothing scrolls, at 360 × 640 as at
    412 × 915. It is stacked above the blocks under it (`relative z-[1]`), because on a short screen the
    centred hero's text box spills up over the row: all 44 px take the tap. It shows in REST, REST · last 10,
    GO (every variant) and HOLD, only when the exercise has a clip (`hasClip`), and not in DONE. In REST · next exercise it opens the demo of the exercise that is coming
    (the one the station card names).
  - **The demo sheet** (the app's `Sheet`, full height, titled with the exercise name): the 3D viewer first, in
    a square frame, playing the movement at once with its own camera, speed and mode controls, and under it
    the short cues (`RichCues`, compact, four rows and "show all"). It is a look, not a step: opening and
    closing it sends the controller no event, so the timer, the rest countdown, the notification and the
    watch run on, nothing joins the undo history, and closing returns to the exact same state. While it is open
    the screen stays awake like any sheet. Its code (the viewer and its panels) is a lazy chunk that loads on
    the first tap; the engine chunk loads inside the viewer as before. The workout screen's own bundle has no
    three.js.
  - **Details** (`פרטים ⌃`) starts with the same viewer, a "הדגמה" section above "טכניקה" (only for an exercise
    with a clip).

### 3.2 Wireframes

**REST, 412 × 915, dark** (phase 2b rows marked)

```
┌────────────────────────────────────────────┐
│ ⌄ (♥ 128) 212 קק״ל     A · 23:41 · 11/32   │  48  top bar; HR chip in zone colour (2b)
│ ▰▰▰▰▰▰▰▰▰▰▰▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱             │   4  sets done
│            לחיצת חזה במוט על ספסל שטוח     │  30  24 px, at most 2 lines
│                       סט 3 מתוך 4  ●●◐○    │  24  18 px
│ (   הדגמה   )                     מנוחה   │  22  state label (start) · Demo button (end, 44 to touch)
│                                            │
│                  1:23                      │ 164  hero, tabular, ink
│                                            │
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━──────────────  │   8  sky blue, fills from the start side
│       הבא: 80 ק״ג × 8 · בפעם הקודמת 80 × 7  │  26  18 px
│                    התאוששות ♥ 142 ← 118    │  22  (2b) recovery line
│  ▁▂▃▅▇▆▅▄▃▂▂▁                              │  24  (2b) 3-minute sparkline
│  ( פחות 15 שנ׳ )            ( עוד 30 שנ׳ )  │  52  pills, ≥ 16 px apart
│ ┌────────────────────────────────────────┐ │
│ │  [+]  8  [−]  × 80 ק״ג · ✓ סט 2 נרשם    │ │  64  logged card: reps inline, tap = weight
│ └────────────────────────────────────────┘ │
│ ┌────────────────────────────────────────┐ │
│ │                                        │ │
│ │              ▶ התחלת סט 3              │ │ 238  tonal in REST (raised fill, ink text); 3.0.1: starts the set
│ │               80 ק״ג × 8               │ │      28 px / 18 px
│ │                                        │ │
│ └────────────────────────────────────────┘ │
│ ⋯ עוד           פרטים ⌃          ↶ ביטול   │  56  utility row
└────────────────────────────────────────────┘
```

**REST, 360 × 780, dark** (the exercise name is one line, the hero is 140 px, kcal moves to the recovery line)

```
┌──────────────────────────────────────┐
│ ⌄ (♥ 128)            23:41 · 11/32   │
│ ▰▰▰▰▰▰▰▰▰▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱           │
│  לחיצת חזה במוט על ספ… · סט 3 מתוך 4 │  one line; the name is ellipsised, the set is kept
│ (  הדגמה   )                 מנוחה   │  Demo button at the end side
│               1:23                   │ 140
│ ━━━━━━━━━━━━━━━━━━━━━━━────────────   │
│   הבא: 80 ק״ג × 8 · בפעם הקודמת 80 × 7 │
│ התאוששות ♥ 142 ← 118 · עד עכשיו 212 קק״ל │  (2b)
│ ( פחות 15 שנ׳ )        ( עוד 30 שנ׳ )  │  48
│ ┌──────────────────────────────────┐ │
│ │ [+]  8  [−]  × 80 ק״ג · ✓ סט 2    │ │  56
│ └──────────────────────────────────┘ │
│ ┌──────────────────────────────────┐ │
│ │           ▶ התחלת סט 3           │ │ 203 → 176 first when short
│ │             80 ק״ג × 8           │ │
│ └──────────────────────────────────┘ │
│ ⋯ עוד        פרטים ⌃       ↶ ביטול   │  56
└──────────────────────────────────────┘
```

**REST · last 10 seconds.** The same layout with only these changes:
- the state label reads "עוד רגע" / "Almost time";
- in **dark** mode the hero digits and the bar turn `--rest` sky blue (#7DD3F8, 11.5 : 1 on the page);
- in **light** mode the digits stay ink, the bar thickens to 12 px with a `--rest` fill (the deeper sky
  #2A9DDC, 3.0 : 1 on white), and the label becomes a sky pill with `--on-rest` ink (5.9 : 1). Sky blue
  text on a light background would fail contrast;
- one light haptic on entry. When motion is allowed, the bar pulses once per second.

**GO, 412 × 915** (rest over). This is the only screen with a green fill. The hero is drawn in visual
order: 80 sits on the right in Hebrew.

```
┌────────────────────────────────────────────┐
│ ⌄ (♥ 131) 230 קק״ל     A · 26:03 · 11/32   │
│ ▰▰▰▰▰▰▰▰▰▰▰▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱             │
│            לחיצת חזה במוט על ספסל שטוח     │
│             ( סט אחרון ) סט 4 מתוך 4 ●●●◐   │  the "סט אחרון" pill only on the last set
│ (   הדגמה   )                ( ▶ עכשיו ) │  green pill, ink text · Demo button
│                                            │
│        8        ×        80                │ 107  GO hero: the target, fitted to width
│      חזרות               ק״ג               │  20  unit captions, 16 px, ink-2
│                ✎ שינוי                     │  32  tap → AdjustSheet for THIS set (SET_NEXT)
│                   בפעם הקודמת 80 × 7       │  26
│                   0:42 מאז סוף המנוחה      │  24  only when late (count-up, 1 Hz)
│                             ( עוד 30 שנ׳ ) │  52  only when late
│ ┌████████████████████████████████████████┐ │
│ │██████████████ ▶ התחלת סט 4 █████████████│ │ 238  --go fill, --go-ink text; 3.0.1: starts the set
│ │██████████████  80 ק״ג × 8 ██████████████│ │
│ └████████████████████████████████████████┘ │
│ ⋯ עוד           פרטים ⌃          ↶ ביטול   │
└────────────────────────────────────────────┘
```

**In set** (3.0.1; was GO · started): the set began with "▶ התחלת סט 4" here or on the card, or with LAP on
the watch. The state label is the pill "בסט" / "In set" (a green outline and dot, ink text), the hero is the
set clock counting up from the start, the target sits under it, and the big button logs the set. No load
hero, no `✎ שינוי` and no `עוד 30 שנ׳`. The utility row's undo takes the start back.

```
┌────────────────────────────────────────────┐
│ ⌄ (♥ 131) 230 קק״ל     A · 26:45 · 11/32   │
│ ▰▰▰▰▰▰▰▰▰▰▰▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱             │
│            לחיצת חזה במוט על ספסל שטוח     │
│                         סט 4 מתוך 4 ●●●◐   │
│                                 ( בסט ● )  │  outlined green pill, green dot, ink text
│                                            │
│                    0:41                    │      the set clock (ClockHero), counts up from the start; spoken "זמן הסט"
│               יעד 80 ק״ג × 8               │  26  the target
│                                            │
│ ┌████████████████████████████████████████┐ │
│ │██████████████ ✓ סט 4 בוצע ██████████████│ │ 238  --go fill, --go-ink text; dimmed (60 %) for 3 s after the start
│ └████████████████████████████████████████┘ │
│ ⋯ עוד           פרטים ⌃          ↶ ביטול   │
└────────────────────────────────────────────┘
```

**REST · next exercise** (the "walk to the station" card)

```
┌────────────────────────────────────────────┐
│ ⌄ (♥ 118)              A · 31:10 · 16/32   │
│ ▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱▱             │
│   ✓ התרגיל הושלם · לחיצת חזה במוט על ספ…   │  26  success colour; replaces the exercise block
│                  4/4 · 2,560 ק״ג נפח       │
│ (   הדגמה   )                     מנוחה   │
│                  1:58                      │ 140  hero at 0.85×
│ ━━━━━━━━━━━━━━━━━━────────────────────────  │
│ ┌─ הבא ──────────────────────────────────┐ │
│ │                       פרפר הפוך בפולי   │ │  24 px semibold
│ │            סט 1 מתוך 4 · 15 ק״ג × 12    │ │  18 px
│ │        [ מושב 3 ]   [ גובה פולי 14 ]    │ │  memo chips, 20 px, raised
│ └────────────────────────────────────────┘ │ 120
│  ( פחות 15 שנ׳ )            ( עוד 30 שנ׳ )  │
│ ┌────────────────────────────────────────┐ │
│ │ [+] 8 [−] × 80 ק״ג · ✓ לחיצת חזה · סט 4 │ │  the logged card names the OLD exercise
│ └────────────────────────────────────────┘ │
│ ┌────────────────────────────────────────┐ │
│ │       ✓ סט 1 בוצע · 15 ק״ג × 12         │ │  shrinks first (to 176)
│ └────────────────────────────────────────┘ │
│ ⋯ עוד           פרטים ⌃          ↶ ביטול   │
└────────────────────────────────────────────┘
```

- **GO · intro** (the first set of an exercise, from `ready` or from a rest) keeps the station card between
  the state pill and the hero until the set is logged.
- **No memo:** the card shows the name and the set line only.
- **No memo and the exercise was never done before:** the card adds "איך לכוון את המכשיר? פרטים ⌃" /
  "How to set up the machine? Details ⌃".

**WORKING (timed hold).** The colours are neutral: no sky blue and no green.

```
│                        החזקה 2/3 · פלאנק   │
│ (   הדגמה   )                     החזקה   │
│                  0:23                      │ hero: counts down to the target (up if none)
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━──────────────  │ ink-2 bar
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

Replace and Later are undoable (§3.8), so a mis-tap between items 1 and 2 costs one undo.

**DONE** (phase 2b rows marked)

```
┌────────────────────────────────────────────┐
│                       ✓ אימון A הושלם      │ 28 px; with skips: amber icon, "האימון נגמר"
│          אימון שלישי השבוע · 2 שיאים חדשים  │ 18 px
│          32 סטים  ·  58 דק׳  ·  4,140 ק״ג  │ 22 px tabular
│                3 % יותר מאימון A הקודם     │ 16 px ink-2
│    דופק ממוצע 131 · מרבי 168 · 380 קק״ל (Garmin) │ (2b) 16 px, V3 row 19
│                          ● מקליט בשעון     │ (2b) recording status until the save
│ ┌ [+] 14 [−] × 40 ק״ג · ✓ סט 4 נרשם ──────┐ │ last-set correction
│ ┌████████████ שמירה וסיום ████████████████┐ │ green, 64 px
│                    חזרה לסטים שדולגו        │ only with skips
│          (with skips: "סטים שדולגו לא יישמרו") │
└────────────────────────────────────────────┘
```

After the save, the recording outcome from V3 row 19 ("נשמר ב-Garmin Connect", "נשמר בשני חלקים",
"ההקלטה בשעון נכשלה", "לא הוקלט בשעון") shows on the session summary, which V3 owns.

### 3.3 Colour per state

New tokens go in `src/styles/index.css`, next to the existing ones.

| Token | Dark | Light | Use |
|---|---|---|---|
| `--bg` | #100e0d (existing) | #f8f6f5 (existing) | every state; the background never floods with a state colour (no glare at night) |
| `--ink` | #f0eeea | #1c1716 | hero digits, labels |
| `--rest` **new (3.0.1)** | #7DD3F8 | #2A9DDC (fill only, never text) | REST bar; REST · last 10 digits (dark only); REST · last 10 pill and the bar's fill (light); the dock's last-10 bar (dark fill, light track) |
| `--on-rest` **new (3.0.1)** | #1C1716 | #1C1716 | text on `--rest`; 10.6 : 1 on #7DD3F8, 5.9 : 1 on #2A9DDC |
| `--focus` | unchanged (the focus ring) | unchanged | no longer a REST colour |
| `--day-b` | unchanged (the day B tag) | unchanged | no longer a REST colour |
| `--go` **new** | #4CC779 | #4CC779 | GO button fill, GO pill, GO bar |
| `--go-ink` **new** | #1C1716 | #1C1716 | text on `--go`; contrast 8.2 : 1 |
| `--go-edge` **new** | none | `rgb(28 23 22 / 0.16)` 1 px | GO button edge on light |
| `--pr` | #f45249 (existing) | existing light value | record card border and label |
| `--skip` **new** | #E0A030 | #9A6A00 | DONE icon with skips, "skipped" counts |
| tonal button | `--raised` fill, `--ink` text | `--surface` fill, `--ink` text | the primary button in REST and WORKING |

Sky blue `#7DD3F8` with ink `#1C1716` gives 10.6 : 1, and green `#4CC779` with the same ink gives 8.2 : 1. The
card uses these exact pairs (§4.4), so the app and the card match. REST is lighter than GO, so the two differ
in lightness too, not only in hue: relative luminance 0.577 against 0.438 (a 1.29 : 1 step; OKLab lightness
0.83 against 0.74). Secondary card ink `ws_ink_secondary` #0F3047 (a cool dark navy) gives 8.2 : 1 on the sky.
The tonal button (ink at 12 %) is 1.26 : 1 against the card on sky, on green and on yellow alike. REST was
yellow `#F6D236` (12.0 : 1) before 3.0.1. **The watch app still draws its REST accent in yellow**: changing
it needs a new watch build, and the owner decides later.

### 3.4 Type

| Element | Size | Weight | Notes |
|---|---|---|---|
| REST hero | `--text-num-hero: clamp(120px, min(40vw, 18vh), 168px)` | 700 | `font-variant-numeric: tabular-nums`; `direction: ltr; unicode-bidi: isolate` |
| GO hero | `heroFontPx(label, widthPx)`, at most 112 px | 700 | pure function in `view.ts`: `min(112, width / emWidth(label))`, where `emWidth` = 0.58 per digit + 0.30 per dot + 0.70 for "×" + 0.5 gap |
| GO units | 16 px | 500 | "ק״ג" / "kg", "חזרות" / "reps", "לכל יד" / "per hand" from the weight mode; the hero's parts come from `heroLoadParts(step, locale)` → `{num, unit, reps}`, a sibling of the existing `weightLabel` logic |
| Exercise name | 24 px | 600 | at most 2 lines (1 at 360 px) |
| Sub-line, previous, late, recovery | 18 px (recovery 16 px) | 400 | ink-2 |
| Primary label / sub-label | 28 / 18 px | 700 / 500 | |
| Utility row | 16 px | 500 | icons 24 px |

Nothing the owner needs during a set is smaller than 16 px.

### 3.5 Motion, haptics and sound

| Event | Visual | Time | Haptic (app visible) | Sound |
|---|---|---|---|---|
| LOG | the button morphs into a check; the set dot fills with a small pop; the bar resets | 240 ms | success (2 short) | none |
| REST → REST · last 10 | colour and label swap; bar pulse at 1 Hz | 120 ms | light, once | none |
| REST → GO | crossfade; green sweeps into the button from the start side | 240 ms | heavy, once | the existing A5-A5-E6 cue if `restSound` (QUIET route, §4.10) |
| Record (after the plausibility check) | the logged card gets the `--pr` border and "שיא חדש · …"; the label pops | 360 ms | heavy, then success 150 ms later | two-note rising chime if `restSound` |
| Exercise done | the "✓ התרגיל הושלם · …" line slides in | 240 ms | none extra | none |
| Undo | reverse crossfade | 120 ms | light | none |
| Steppers, chips | — | — | selection | none |
| DONE | crossfade | 360 ms | success | the existing finish cue |

- **Reduced motion:** no morph, sweep, pop or pulse; colour changes only.
- **Timers:** digits never roll; the countdown updates once per second.
- **Audio focus:** cues use WebAudio and never take exclusive audio focus, so the music keeps playing.
- **Settings:** haptics follow `restVibration`, and sounds follow `restSound`.
- **Logs from the shade or lock screen** get their haptic from native (§4.7), since the app is not visible.

### 3.6 Moments

- **Logged.** The logged card shows the set as logged for the whole rest, with the reps stepper inline. If the
  set beats last time, it adds one line, and the card's collapsed text says the same (§4.6):
  - "חזרה אחת יותר מהפעם הקודמת" / "One rep more than last time";
  - "%d חזרות יותר מהפעם הקודמת" / "%d more reps than last time";
  - "%s ק״ג יותר מהפעם הקודמת" / "%s kg more than last time".
- **Record.** Records use the app's existing rules, and are evaluated only on plausible or confirmed values.
  - The card turns `--pr` with "שיא חדש · 82.5 ק״ג × 8" / "New record · 82.5 kg × 8".
  - The notification's collapsed text reads "סט 2 נרשם · שיא חדש", and the watch gets `pr: 1`.
- **Exercise done.** It shows only in REST · next exercise: "✓ התרגיל הושלם · לחיצת חזה במוט על ספסל שטוח ·
  4/4 · 2,560 ק״ג נפח" / "✓ Exercise done · Barbell Bench Press · 4/4 · 2,560 kg volume". "התרגיל" is
  masculine, so the line agrees with every exercise name.
- **Last set.** The pill "סט אחרון" / "Last set" appears in GO, and the card title says "עכשיו: סט אחרון 4/4".
- **Superset.** A 0 s transition goes straight to GO, labelled "סופרסט · 2/2 · בלי מנוחה" / "Superset · 2/2 ·
  straight on". The logged card stays so the set can be corrected. It never shows overtime.
- **Drop set** (the cursor set's kind is `drop`): the same, labelled "דרופ סט · בלי מנוחה" / "Drop set ·
  straight on".
- **Unknown weight.** Logging is never blocked. The set is logged with "—", and the logged card highlights
  "משקל לסט 1?" / "Weight for set 1?" with a `+` that opens the keypad at the planned or last weight.
- **The week.** DONE says which workout of the week this was ("אימון שלישי השבוע"), and the delta against the
  last workout with the same letter ("3 % יותר מאימון A הקודם"). Both also appear on the DONE card (§4.6).

### 3.7 Plausibility check

`plausibility(value, ref, kind)` is a pure function in `view.ts` with unit tests.

**Reference `ref`, by the set's kind** (`SetKind` is `warmup | normal | drop | failure`, `core/types.ts`):

| Kind of the set being checked | `ref`, the first that exists | Rules applied |
|---|---|---|
| `normal`, `failure` | 1. the previous `normal` or `failure` set of this exercise in this session; 2. this set's planned weight; 3. last session's top working set of this exercise; 4. none | all weight rules below |
| `warmup` | 1. this set's planned weight; 2. the exercise's first working set's planned weight | only the "too high" rules |
| `drop` | the set it drops from (the preceding non-drop set) | suspect only when `w ≥ ref` or `w < ref / 5` |

Warm-up and drop sets are never used as a reference for another set. So a 40 kg warm-up followed by an 80 kg
first working set (planned 80) is fine, and a drop from 80 to 35 is fine.

**Weight is suspect** (normal and failure sets) when any of these holds:
- `w > ref × 1.5`;
- `w > ref + 30 kg`;
- `w < ref / 2` **and** `ref − w ≥ 10 kg` (not for warm-ups);
- with no `ref`: `w > 400 kg`.

**Suggested weight.** The candidates are `w / 10`, `w × 10` and `w / 100`. Take the one closest to `ref`
that lies within ±25 % of it; if none does, take `ref`. Example: 725 against a `ref` of 70 → 72.5.

**Reps are suspect** when `r > 2 × repMax` **and** `r − repMax ≥ 5`. The suggestion is the planned reps (the
top of the range).

**When it runs:**
- **AdjustSheet / keypad confirm:** a sheet appears before the value is committed.
- **A value from the watch or the card** (`reps`, `nreps`, `next w`): the card's weight steps are one
  increment and never suspect. Watch values are already applied, so the sheet opens as an edit the next time
  the app is visible.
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

- **Reps of the logged set:** the inline `[−] n [+]` on the logged card (`SET_REPS` in rest, as today), the
  shade's `סט 2: רק 7` (§4.7), or the watch's UP / DOWN in REST.
- **Weight of the logged set:** tapping the logged card opens AdjustSheet for that set (`SET_WEIGHT` in rest).
- **Target of the next set:** tap the GO hero or "✎ שינוי". AdjustSheet dispatches `SET_NEXT`, which changes
  the upcoming set only (§2.5); the set just logged is never touched. The shade's weight steps on GO · intro
  and the watch's UP / DOWN in GO do the same.
- **Replace exercise:**
  - The list pins **"חזרה ל{original}"** / **"Back to {original}"** at the top when the current slot was
    replaced earlier in this session. Below it, the list hides exercises done today and ranks the same
    primary muscle first, then the same equipment available.
  - The remaining sets of the current exercise switch to the new one, with the same set count, target reps
    and rest. The weight is the new exercise's last logged weight, or unknown.
  - Logged sets stay. This needs a new repository operation, `replaceSessionExercise(sessionId,
    exerciseIndex, exerciseId)` (§6.2).
- **Later:** moves the current exercise's remaining sets to the end of the session
  (`moveSessionExerciseToEnd`), then `JUMP_TO` the next unfinished set. It is hidden on the last exercise.
- **Plan changes:** after a replace, later or skip, JS calls `start(plan, snapshot)` again with the same
  `sessionId` (today's contract), and native resets its mirror to the new `stepIndex`.
- **Undo of plan changes.** Replace and Later are undo entries in the **controller**, not the machine:
  `planUndo: { at, label, inverse }[]` (at most 5). The inverse of a replace is
  `replaceSessionExercise(..., originalId)` for the sets not logged since; the inverse of Later is
  `restoreSessionExerciseOrder(sessionId, previousOrder)`. Each is followed by `start(plan, snapshot)`.
- **The undo button** undoes the newest entry of either stack (the machine's history or `planUndo`, by `at`).
  For 4 s after any step the whole utility row is one button with the caption "↶ ביטול · סט 3 נרשם
  מההתראה" (28 characters at 16 px is about 240 px, which fits the 380 px row); then it shows "↶ ביטול".
  What it can undo: LOG, starts, skips, jumps, Replace and Later (§2.6).

### 3.9 Screen awake and accidental taps

- **Platform fact.** `FLAG_KEEP_SCREEN_ON` keeps the screen on only while the window is visible, and the
  system lets the screen turn off normally once the app is in the background [verified]. Nothing in it can
  turn the screen back on after the system timeout. Turning the screen on from the background would need a
  full-screen intent, which Android 14+ restricts to apps that pass `canUseFullScreenIntent()` [verified]:
  not a workout card. So **no app setting can wake the phone at the rest end**. That is the job of the alert,
  the watch buzz and the earbud chime (§4.10).
- **New setting `screenAwake: 'smart' | 'always' | 'off'`** (migration in §6.4):
  - `smart` (default for new installs): the screen stays on while WORKING (holds), while a sheet or the
    keypad is open, and for 10 s after any tap. Otherwise the system timeout applies and the phone locks,
    which is the owner's normal state, with the card on the lock screen.
  - `always`: on for the whole of focus mode (the 1 m bench case, §1.1).
  - `off`: the system timeout always applies.
- **Tap guard:** the primary button ignores taps for 500 ms after the page becomes visible, and LOG follows
  the 2 s guard (§2.5). 3.0.1: the start and set guards of §2.6 apply too; while one holds, the button is
  dimmed (60 % opacity, `aria-disabled`, `data-settling`) and a tap does nothing. There is no proximity
  sensor in v3.

### 3.10 App copy

| Key (`focus/strings.ts`) | he | en |
|---|---|---|
| stateRest | מנוחה | Rest |
| stateLast10 | עוד רגע | Almost time |
| stateGo | עכשיו | Go |
| stateHold | החזקה | Hold |
| nextLine | הבא: %s | Next: %s |
| previous | בפעם הקודמת %s | Last time %s |
| lateLine | %s מאז סוף המנוחה | %s since the rest ended |
| startedLine (unused since 3.0.1: the set clock replaces it) | %s מתחילת הסט | %s since the set began |
| primaryLog (in a set, 3.0.1) | ✓ סט %d בוצע | ✓ Set %d done |
| primaryHoldStart | ▶ התחלת החזקה | ▶ Start hold |
| primaryHoldEnd | ■ סיום החזקה | ■ End hold |
| primaryStart (3.0.1; GO only since §3.15) | ▶ התחלת סט %d | ▶ Start set %d |
| primaryStartWarmup (3.0.1; GO only since §3.15) | ▶ התחלת חימום %d | ▶ Start warm-up %d |
| primarySkipRest (REST, §3.15) | דילוג על המנוחה · סט %d | Skip rest · set %d |
| primarySkipRestWarmup (REST, §3.15) | דילוג על המנוחה · חימום %d | Skip rest · warm-up %d |
| stateInSet (3.0.1) | בסט | In set |
| setTimer (in a set, 3.0.1) | זמן הסט | Set time |
| targetLine (in a set, 3.0.1) | יעד %s | Target %s |
| restLess | פחות 15 שנ׳ | −15 s |
| restMore | עוד 30 שנ׳ | +30 s |
| loggedCard | ✓ סט %d נרשם | ✓ Set %d logged |
| reps | חזרות | reps |
| change | ✎ שינוי | ✎ Change |
| lastSet | סט אחרון | Last set |
| superset | סופרסט · %s · בלי מנוחה | Superset · %s · straight on |
| dropSet | דרופ סט · בלי מנוחה | Drop set · straight on |
| exerciseDone | ✓ התרגיל הושלם · %1$s · %2$s · %3$s ק״ג נפח | ✓ Exercise done · %1$s · %2$s · %3$s kg volume |
| stationNext | הבא | Next |
| stationSetup | איך לכוון את המכשיר? פרטים ⌃ | How to set up the machine? Details ⌃ |
| record | שיא חדש · %s | New record · %s |
| weightUnknown | משקל לסט %d? | Weight for set %d? |
| undo | ↶ ביטול | ↶ Undo |
| undoCaption | ↶ ביטול · %s | ↶ Undo · %s |
| undoLogged | סט %d נרשם | Set %d logged |
| fromWatch | מהשעון | from the watch |
| fromNotification | מההתראה | from the notification |
| undoReplace | ↶ ביטול · ההחלפה | ↶ Undo · the replace |
| undoLater | ↶ ביטול · אחר כך | ↶ Undo · Later |
| replaceBack | חזרה ל%s | Back to %s |
| details | פרטים | Details |
| demo | הדגמה | Demo |
| demoA11y | הדגמה של %s: תנועה בתלת־ממד | Demo of %s: 3D movement |
| more | עוד | More |
| holdLine | החזקה %1$s · יעד %2$s | Hold %1$s · target %2$s |
| recovery | התאוששות ♥ %1$d ← %2$d | Recovery ♥ %1$d → %2$d |
| kcalSoFar | עד עכשיו %s קק״ל | %s kcal so far |
| hrChipA11y | דופק %1$d, אזור %2$d | Heart rate %1$d, zone %2$d |
| watchStrip | כדי להקליט, צריך לפתוח את ספוטר בשעון | Open Spotter on the watch to record |
| watchFailed | ההקלטה בשעון נכשלה | Watch recording failed |
| watchRecording | מקליט בשעון | Recording on the watch |
| doneTitle | ✓ אימון %s הושלם | ✓ Workout %s complete |
| doneTitleSkips | האימון נגמר | Workout over |
| doneWeek | אימון %1$s השבוע | Workout %1$s this week |
| doneWeekN | אימון מספר %1$d השבוע | Workout %1$d this week |
| doneDeltaMore | %1$s %% יותר מאימון %2$s הקודם | %1$s %% more than the last workout %2$s |
| doneDeltaLess | %1$s %% פחות מאימון %2$s הקודם | %1$s %% less than the last workout %2$s |
| doneHr | דופק ממוצע %1$d · מרבי %2$d · %3$s קק״ל (%4$s) | Avg %1$d · max %2$d · %3$s kcal (%4$s) |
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
| effortChip | כמה קשה היה האימון ביום %s? | How hard was %s's workout? |
| samsungTip | כדי לראות את הכרטיס עם הכפתור במסך הנעילה, צריך לבחור בסגנון ההתראות "פרטים" בהגדרות מסך הנעילה. | To see the card and its button on the lock screen, pick the "Details" notification style in the lock-screen settings. |
| samsungTipOpen | לפתיחת ההגדרות | Open settings |
| samsungTipOk | הבנתי | Got it |

The ordinal for `doneWeek` (he) agrees with "אימון": ראשון, שני, שלישי, רביעי, חמישי, שישי, שביעי; from 8 on,
`doneWeekN`. English always uses the number.

### 3.11 Classic mode: minimum changes

Classic mode is the list view (`WorkoutPage`).
1. **A sticky bottom bar** "✓ סט 2 · 70 ק״ג × 10" / "✓ Set 2 · 70 kg × 10" ticks the current set, so classic
   is also one tap in the app. It sits above the RestDock, and names its exercise on a caption line (§3.15).
   The keypad's "✓ רישום" logs a typed set in one tap (§3.15).
2. **RestDock and RestScoreboard:**
   - they use the same `פחות 15 שנ׳` / `עוד 30 שנ׳` words;
   - at 0 they turn green with "עכשיו · סט 3" and the late line, instead of disappearing. Under the
     log bar, which names the set, the dock is the late line alone: "+0:26 מאז סוף המנוחה", "עוד 30
     שנ׳" and × (3.2.0, D61);
   - the scoreboard's centre button becomes `✓ סט 3 בוצע`, and pause moves into its `⋯`.
3. **The same plausibility sheet, record rules and strings** as focus mode (shared module).
4. **The shade in classic mode is not one tap per set.** Classic mode has no native session mirror; its shade
   card is the rest timer (§4.17), which can extend or end a rest but cannot log. This is the stated
   exception to P2. The owner's default start mode is focus (`defaultStartMode: 'focus'`).

Nothing else in classic changes in v3.

### 3.12 Accessibility

- **State changes:** one polite live region announces each state change ("מנוחה, 3 דקות", "עכשיו, סט 3")
  once. The countdown is not announced every second (Android 16 deprecates announcement events in favour
  of live regions [verified]).
- **Font scale:** at 200 % the shrinking order (§3.1) applies. The hero uses `px`, so it does not scale
  further, and the labels wrap to at most 2 lines.
- **Touch targets:** every target is at least 48 × 48 px, and the stepper buttons are 56 px.

---

### 3.13 The exercise loop (the preview)

A small animated picture of the exercise, so someone who does not know the workout sees what the
exercise is, most of all when the exercise changes. It is one rep of the exercise's 3D clip, drawn ahead
of time (no WebGL on the workout screen): a horizontal strip of 10 frames, from the clip's hero camera, the
whole figure in clay (the look the demo opens on) on a transparent background, framed on the joints of the
whole rep so the figure is as large as the picture allows. 44 strips (every lifting clip), 1.2 MB in all,
generated by `scripts/exercise-loops.mjs` into `src/assets/exercise-loops/<clip-id>.webp` with the manifest
`src/demo3d/still/exerciseLoops.data.ts`. Cells are 192 px: sharp at the largest size (96 CSS px) at dpr 2.

**What shows where** (focus mode; `loopRole` and `loopSize` in `screen.ts`, `LoopButton` in `parts.tsx`):

| State | Loop | Where |
|---|---|---|
| GO, and in a set (WORKING), and HOLD | small, **48 px** | at the start side of the exercise block (the right in Hebrew), centred on the name and the set line |
| GO · the first set of an exercise, before it starts (`intro`) | big, **88 px** (72 from shrink level 3, 48 from level 5) | the same place; the name may take two lines beside it |
| REST · the next set is another exercise (`nextExercise`) | big, **96 px** (88 on a phone under 400 px wide and from level 3; 64 only at level 9) | at the start side of the station card, beside "הבא", the name and the set line. It shows the NEXT exercise (the one the card names) |
| REST on the same exercise, DONE, stretches | none | |
| An exercise without a clip (a custom exercise) | none, and no empty box | the block and the card are laid out as before |

- **Tap:** the loop is a button that opens the demo sheet of the exercise it shows (the same sheet as
  "הדגמה"; in REST · next exercise, the next exercise's). Like the Demo button it is a look, not a step: the
  controller gets no event. The touch area is the loop's own box, at least 44 px (the small loop is 48), and
  it is stacked above the blocks after it (`relative z-[1]`).
- **Motion:** the strip slides in `steps(10)`, one rep per **2.4 s** (a CSS animation on a transform: no
  JavaScript per frame). With `prefers-reduced-motion: reduce` there is no animation: the middle frame of the
  rep (the far end of the movement) stands still.
- **Name for assistive tech:** the picture is one image, "‹שם התרגיל› · הדגמה" ("‹name› · demo"); the strip
  itself is decoration. The button takes its name from it.
- **Layout and the shrink order:** the loop adds no level to the order (`MAX_SHRINK` stays 9). Its size
  follows the levels (table above), and the picture gives way before the logged card does (GO · intro: 48 px
  from level 5, long before level 9). On REST · next exercise the loop and a two-line name make the card up
  to about 20 px taller than before, so on a 360 × 780 phone the order reaches level 8 (the "הבא" header
  hides, as that step always did) and on 390 × 844 level 7 (the exercise-done stats line and the set-up hint
  hide); on 412 × 915 it stays at 3. At 360 × 640 REST · next exercise did not fit before the loop either (the
  hero runs over the card and the pills at level 9, with the logged card); the loop keeps to its own place
  there and adds nothing to GO, in a set or the other REST states, which fit as before.
- **RTL, themes:** the box is its own LTR frame (the strip is slid in physical pixels, so it is never
  mirrored); the tile is `bg-tonal`, so it reads on the dark and the light page; the sky-blue REST pill, bar
  and digits are unchanged.
- **Classic mode:** not changed. Its rest timer (`RestDock`, `RestScoreboard`) is a generic timer component
  that holds a label and the next set's text, not an exercise or a clip, and its next-exercise line is the
  timer's own; carrying a clip id through the timer's stored meta would reach the persisted timer shape and
  the native card, which this work does not touch. Classic's list rows have no "next exercise" spot.
- **Loading:** `exerciseLoop(id)` (typed lookup, `exerciseLoops.ts`) answers from the manifest with no
  clip and no three.js; the strip's URL is loaded with a lazy `import.meta.glob` (`?url`), so only the
  exercise on screen is fetched (the service worker precaches all strips when it installs, as it does the
  stretch stills). three.js stays out of the focus chunk.

Acceptance (add to §5.3): `e2e/focus-preview.spec.ts`: the big loop in GO · first set, the small one in a set,
none on a REST of the same exercise, the next exercise's loop in the station card on REST · next exercise,
a tap opens that exercise's demo, only the shown exercise's strip is fetched, a still frame under reduced
motion, and at 360 × 640 the loop has its 44 px tap area and no overlap of its own.

### 3.14 The exercise page and the focus details: one page, collapsible sections

The owner's rule: an exercise page is one short page, not a long list, and what is needed most often takes
the fewest taps. `/exercises/:id` has no tabs:

1. **Header**: the name, the caption (muscles · equipment), the English name in Hebrew.
2. **Summary card** (always open, about 120 px, `ExerciseSummaryCard`): the last session (date, and its
   working sets "80 × 9 · 80 × 8 · …", each set an LTR isolate with the weight first, in reading order as in
   the history list), the best set with the PR colour (`text-pr`, the PR role's red, with a trophy) and the
   best estimated 1RM, then the setup line (pulley in words + "my numbers") when there is one. Never logged:
   one sentence and the "Log this exercise" / "Add to current workout" action.
3. **Sections** (`ui/Collapsible`, `ExerciseSections`), **all closed on every visit** (nothing is
   remembered). A row is ≥ 56 px: the title, a one-line summary while closed, a count where it helps, a
   chevron; one tap opens or closes it, the height animates (it snaps under reduced motion), the header is a
   button with `aria-expanded` / `aria-controls` and the panel a region named by the title. A panel mounts
   on its first open (the 3D viewer, the chart and the history load only then). Order: הדגמה (3D viewer,
   Clay / Muscles / Work map, view angles, legend; the closed row shows the exercise loop) · דגשים (count) ·
   כיוון והתמקמות + המספרים שלי · הכנה וביצוע · טעויות נפוצות · נשימה וקצב · הערות מאמן · השרירים בתרגיל ·
   התקדמות ("≈ 103 ק״ג · +12") · היסטוריה (last date + sets) · שיאים · הערה אישית (its first line) ·
   ברירות מחדל וחלופות · מקורות. A section with nothing to show for the exercise is left out; progress,
   history and records need a logged set.

The old tab URLs stay: `/exercises/:id/progress | history | records` (links from a session, the PR list,
the trained exercises) open the page with that one section open and scrolled under the top bar;
`/technique` opens it closed. Train: each exercise row of the workout on the Train page links to its page.

**Focus details** (`/focus/details`) uses the same rows: Sets and Previous sessions open by default; Demo,
Technique, Setup and Notes closed with their summary; "Replace exercise" stays below the list.

Acceptance: `e2e/exercises.spec.ts` (closed rows ≥ 56 px, one tap opens and closes, the viewer mounts on
open, nothing remembered after a reload, 360 px), `anatomy.spec.ts`, `cues.spec.ts`, `focus-demo.spec.ts`,
the old URLs in `workout.spec.ts`; unit: `ui/Collapsible.test.tsx`, `ExerciseSummaryCard.test.tsx`.

### 3.15 Fewer taps for the frequent actions (UX batch 2)

The owner's rule: the basic, frequent actions take the fewest taps. These override the older text where
they differ (D39).

1. **Finish in two taps.** "סיום אימון" opens the finish sheet, which holds everything: the preview of what
   will be saved, the guard ("N סטים לא סומנו ולא יישמרו", in ink, not muted), and, when
   `askSessionEffort` is on, the effort scale 0–10 ("כמה קשה היה האימון?" with "הקשה על מספר שומרת אותו
   ומסיימת. נכנס לעומס השבועי."). **Tapping a number saves it and finishes.** The footer offers "סיום בלי
   דירוג" / "Finish without a rating" (secondary) and "מחיקת האימון" (destructive, behind its confirm).
   With the question off, the footer's primary is "סיום אימון". Nothing ticked: "המשך רישום" and the
   discard only. There is no separate effort step (`FinishSheet.tsx`). Focus mode: DONE's "Save" opens
   the effort sheet (a number finishes; "סיום בלי דירוג" finishes without one); the menu's "End workout"
   opens the same finish sheet as classic.
2. **The summary has no "Done".** It shows the tab bar; back or any tab leaves it. Its Train tab goes back
   to the Train entry the workout started from (`goBack('/')`), and a tab from the summary replaces the
   history entry, so back never returns to a finished workout (`AppShell.tsx`).
3. **The keypad logs.** On the last field of an open set (reps, or the duration of a timed set), the pad's
   primary key is "✓ רישום" / "✓ Log" in the GO green: one tap saves the typed value, ticks the set,
   closes the pad and starts the rest. The weight field keeps "הבא", and a ticked set keeps "הבא" (an
   edit, not a log). Typed set: weight cell → digits → הבא → digits → ✓ רישום (`PadDock` `onLog`).
4. **Typing during a rest.** While the keypad is open the rest dock is one slim strip (44 px: the state,
   the next set, the clock and a skip button), the log bar hides, and the row being typed scrolls above
   the pad, also after a resize (`RestDock` `slim`). With large text the dock hides as before.
5. **The log bar names its exercise** on a caption line above "✓ סט 2 · 70 × 10", so it never refers to an
   exercise scrolled off screen. Its accessible name keeps the action first: "סט 2 · 70 × 10, <exercise>,
   סימון כבוצע". The list's bottom padding counts the dock and the bar, so the bar never covers the next
   exercise's heading.
6. **One set formatter, weight first, one LTR formula** (`core/setText.ts`): "80 × 9", "+10 × 8" (added),
   "−20 × 6" (assisted), "12" (bodyweight); a scheme reads "10–15 × 4" (reps × sets) everywhere: the Train
   rows, the workout editor and the workout's exercise header (`ui/SchemeText.tsx`). Each is a
   `<bdi dir="ltr">`, so in Hebrew the weight is on the left as in History. The workout's "previous"
   column uses the same order. Notification sentences keep their own bidi rules (§4.19).
7. **"פחות מדקה" / "under a minute"** replaces "0 דק׳" for a duration under 60 s (`ui/Duration`).
8. **Focus: the exercise name** takes up to two lines at a smaller size (22 px with the loop, 19 px
   without) instead of truncating.
9. **Focus REST's big button** reads "דילוג על המנוחה · סט 2" / "Skip rest · set 2" (a warm-up: "· חימום
   2"), a clearly enabled secondary in the rest's sky (2 px sky border, sky tint, skip icon). It keeps its
   behaviour: a press ends the rest and starts set 2 (AC-P3). GO keeps "▶ התחלת סט 2".
10. **Tap targets:** the calorie chips (focus, session and activity pages) are 44 px boxes; the Demo pill
    keeps its 34 px look with a 46 px hit area (a 44 px box would overlap its neighbours).

Taps: finish 4 → 2 (classic and the focus menu: Finish → a number or "סיום בלי דירוג"; focus DONE: Save
→ a number); a typed set saves a tap: "✓ רישום" replaces closing the pad and the separate ✓ ("60 × 8":
7 → 6, and the row being ticked is never hidden under the pad).

Acceptance: `e2e/workout.spec.ts` (the keypad log, the slim strip, the bar's exercise, 360 px),
`activities.spec.ts`, `focus.spec.ts`, `safety.spec.ts`, `workout-flow.spec.ts`, `onboarding.spec.ts`;
unit: `FinishSheet.test.tsx`, `PadDock.test.tsx`, `core/setText.test.ts`, `ui/Duration.test.tsx`.

### 3.16 Shorter screens and fewer taps around the workout (UX batch 3)

The owner's rules: the frequent actions take the fewest taps, and a long list becomes closed sections
(`ui/Collapsible`), the first open where it helps. These override the older text where they differ (D46).

1. **Train.** The header has no wrench; the tools stay in Settings › אימונים › "כלים". Under the
   workout's Start, a routine planned for today and not yet done is one compact row: tai-chi icon, name,
   "40 דק׳ · מתוכנן להיום" and a round ▶ (one tap starts it; `TodayStretch`). A visible "רישום פעילות"
   (ghost, beside "אימון אחר") opens the "+" sheet on Log; on a rest day it sits under the hero. The
   Stretching section lists only routines done or in progress, without Start buttons. Sections are 24 px
   apart (was 32).
2. **One "+" sheet** ("הוספת פעילות"): a segmented "רישום | התחלה עכשיו" remembered on the phone
   (`spotter.activitySheet.mode`, a per-viewer convenience; while an activity is live the row opens it
   instead), a "חזרה על האחרון" row (a caption over "טניס · זוגות · משחק", the duration on the end
   side), the type grid, recent "other" labels and the "מתיחות וניידות" row. The repeat takes the
   newest finished stand-alone entry, rounded to whole minutes, and opens the form filled; it never
   saves by itself. A missing tennis choice falls back to the last one (`lib/recent.lastRepeatable`,
   `lib/sheetMode.ts`).
3. **The log form** shows when, duration, the type's fields and Save. Duration has chips: the last
   duration of the type first, then presets (tennis 1:00 / 1:30 / 2:00 שע׳; run 30 / 45 / 60 דק׳;
   treadmill 20 / 30 / 45; jump rope 5 / 10 / 15; `durationChips`). Heart rate, calories, the typed
   kcal, effort and notes sit under a closed "פרטים נוספים" ("דופק, קלוריות, מאמץ, הערות"); an edit
   or an end with any of them, or an imported or watch entry, opens it. The pace label is "קצב (דק׳
   לק״מ)" / "Pace (min/km)".
4. **History.** The calendar opens as a week strip ("השבוע", arrows by week); its heading opens the
   month and folds it back (a caret, `aria-expanded`; 3.2.0, D61), remembered on the phone
   (`spotter.history.calendarView`; `lib/calendar.weekRow`). The filter
   chips row fades at the edge that has more. A workout row reads "אימון A" with its focus muscles in
   the caption.
5. **Session detail.** Each exercise is a closed card: its name, one line of its working sets in the
   set formatter ("60 × 8 · 60 × 8 · 60 × 8 · 60 × 8 ק״ג", seconds for a timed exercise) and a PR mark;
   it opens to the sets, "הוספת סט", the exercise's history and its menu. An exercise added on this page
   opens. A stretch session's title is its routine ("ניידות"), never "אימון", with the tai-chi tile and
   "מחיקת הסשן".
6. **Stretching.** The routine page's Start is a sticky bottom action, "התחלה · 40 דק׳". Each routine
   row on the Stretching screen has its own ▶. The editor's items are closed rows (name, hold, sides),
   one open at a time, with ↑ ↓ and delete on the row (no drag); the open row holds "איך עושים", hold,
   sides and PNF. "השבוע" is one line while nothing is stretched; after that a closed section
   "N מתוך M אזורים ביעד" lists each area with the right side first (the shoulder's dominant / other
   follow the dominant hand), in both languages.
7. **Progress.** "Sets per muscle" for this week shows the last 7 days ("7 הימים האחרונים") while the
   calendar week has no lifting yet and those days do (`lib/weeks.muscleWindow`). The chart's axis
   footnote is read to screen readers only. The range control sits under the metric control, above
   the chart.
8. **Settings** (3.2.0, D59) is a home and a page per group, `#/settings/<group>`. The home lists nine
   groups in four clusters, each a row with its icon, its name and what it holds (כללי shows its
   values): כללי, פרופיל · אימון, טיימר מנוחה, מוט ופלטות, מתיחות · שעון ושליטה · נתונים, אודות.
   "אימון" holds the old "רישום" and "אימונים" rows. A group's page has back to Settings, rows without
   icons, ListGroup titles for its parts and footers for its explanations. "הגנה על הנתונים" is its
   own row under the storage line.
9. **Onboarding step 3** shows each workout's focus and "8 תרגילים", with "הצגת התרגילים" to list them.
10. **Copy.** With an average or maximum but no heart-rate series, the effort card says "יש כאן רק ממוצע
    ומרבי, בלי דופק לאורך הזמן, ולכן אין ממה לחשב מאמץ." instead of "no heart rate". A Hebrew prefix
    before a Latin word uses U+2011 (non-breaking hyphen: "מ‑Garmin"), so the line never breaks there.
11. **Page headers.** The compact title and the hairline appear as soon as the large title starts under
    the bar, and the large title fades out, so no sliver of it shows below the bar (`ui/PageHeader`; the
    plates tool scrolled to its end showed the glyphs' feet as stray marks).

Taps: log tennis 4 + typing the duration → 4 ("+" → טניס → a duration chip → שמירה), or 3 with "חזרה
על האחרון"; start a stretch routine that is not planned 4 + a scroll → 3 ("+" → מתיחות וניידות → the
routine's ▶); the weekly routine planned today: a scroll + Start → 1 (the row under Start).

Acceptance: `e2e/activities.spec.ts` (the sheet, "פרטים נוספים", settings groups),
`stretch-screens.spec.ts` (the Train row, one open editor row), `stretch-full40.spec.ts`,
`workout-flow.spec.ts` (the card's sets line), `onboarding.spec.ts`, `imports.spec.ts`,
`anatomy.spec.ts`, `backup.spec.ts`, `tennis-hr.spec.ts`, `garmin-live.spec.ts`; unit:
`activities/lib/repeatLast.test.ts`, `history/lib/calendar.test.ts`, `progress/lib/muscleWindow.test.ts`.

### 3.17 The app's structure, the weekly plan and Today (3.2)

Requests §0, §2, §6 and §17. These override the older text where they differ (D47–D52).

**The map before (3.1).** Every feature and each path to it:

| Feature | Paths in 3.1 |
|---|---|
| Start the next workout | אימון: the hero's Start |
| Log an activity | אימון: "+" › רישום; אימון: "רישום פעילות" |
| Start an activity now | אימון: "+" › התחלה עכשיו |
| Stretching screen | אימון: "+" › מתיחות וניידות; אימון: the Stretching section; הגדרות › מתיחות › "מסך המתיחות" |
| Start a routine | אימון: today's routine row; the Stretching screen's ▶; the routine page |
| Lifting days | the program editor's days section (from אימון's program row or הגדרות › אימונים › תוכניות) |
| Stretch days | each routine's own day toggles |
| Activity days | nowhere |
| Programs | אימון: the program row; הגדרות › אימונים › תוכניות |
| Tools (plates, 1RM, warm-up) | הגדרות › אימונים › כלים |
| Exercises | the תרגילים tab |
| Settings | אימון: the gear |

Problems:

1. Stretching had three homes, programs two and logging an activity two on one screen. The tools
   were two levels down in Settings.
2. The week was in three places: lifting days in the program editor, each routine's days on its own
   page, activities nowhere. No screen showed the week as a whole.
3. The first tab was named for one kind of training. On a tennis day it showed a rest day.
4. Settings mixed preferences with content (programs, tools, the stretching screen).
5. The תרגילים tab held one list, while the content the lifter owns had no tab.

**The structure (D47).** One role and one question per tab:

| Tab | Question | Holds |
|---|---|---|
| היום | מה עושים היום? | what is planned today, in order, the lead item first; the week strip; "+" and the gear |
| היסטוריה | מה עשיתי? | unchanged |
| התקדמות | איך אני מתקדם? | unchanged |
| ספרייה | מה יש לי? | התוכנית שלי, לוח שבועי, מתיחות וניידות, כלים, then the exercises |

- Each feature has one home. Programs, stretching and tools live in the Library; their back arrow
  returns there and the Library tab stays lit on them. The weekly plan lives in the Library too.
- Settings holds preferences only and opens from Today's gear.
- Removed:
  - from Today: "רישום פעילות", the Stretching section and the program row;
  - from Settings: the Programs and Tools rows and "מסך המתיחות".
- Shortcuts stay only where they save taps:
  - the "+" sheet's "מתיחות וניידות" row;
  - Today's "לוח שבועי" link beside the week strip;
  - the active program's "לוח שבועי" row in its editor.
- An inactive program keeps its own days section.
- **Stretching has one home (D60).** The Library has no stretching chip. "מתיחות וניידות" holds the
  routines and "כל המתיחות" (`#/stretching/all`): every stretch item by kind, with search and the
  area filter. The Library's search lists the matching stretch items after the exercises, so a
  search there still finds everything. The Library's row reads "6 שגרות · כל המתיחות".
- **One row for a stretch item:** the still at the start, the name, the dose, in the catalog, a
  search, a routine's items and the editor's picker.
- **The routine editor works like the workout editor:** a drag handle and a swipe to remove (with
  Undo, back at its place) on each item; a tap opens its controls, which end with "הסרה מהשגרה".

**The weekly plan (D48, D49).** `#/schedule`, "לוח שבועי".

- The screen shows one row per day of a calendar week: "השבוע", then the arrows up to 8 weeks
  ahead. Each row lists what is planned on that day, in order. A done item is grey with a check.
  Anything done without a plan follows it in the same style, so a workout on a rest day never reads
  "מנוחה". A date with its own list says "רק בתאריך הזה". Below the week are the strength section
  (rotation or fixed days, the quick fill) and the reminder.
- An empty day reads "מנוחה" only in fixed-days mode. In the rotation no day is a rest day, as on
  Today's week strip: an empty day is a quiet "—" named "לא מתוכנן כלום", and its day sheet says the
  next workout still waits on Today (D60). The rows are 56 px, so the week and the strength section
  fit one screen at 390 px. The note under the week is the same tap hint in both modes.
- A day opens the day sheet:
  - "כל יום רביעי" changes the weekly plan;
  - "רק ב‑16 בדצמ׳" changes that date only, for today or later;
  - each item has ↑ ↓ and ✕ (a day holds two or three items: buttons, not drag handles);
  - "הוספה" picks a strength workout, an activity type or a routine.
- In the date scope, a removed weekly item is listed as "דילוג בתאריך הזה" with "החזרה", and
  "חזרה ללוח הקבוע" drops the date's own list.
- Any activity type can be planned on a weekday, several on a day, in any order.
- Lifting days stay in each program (`Program.schedule`). The weekly plan keeps only where the
  lifting workout sits among the day's items.
- A rotation program plans no lifting on a day: its next workout waits on Today every day.
- A day holds one strength workout; picking another replaces it.
- Storage is Dexie v4, `weekPlan` (key `weekday`) and `dayPlans` (key `day`).
  - The upgrade moves each routine's `days` into the plan: a warm-up goes before the lifting slot,
    the others after it.
  - A backup from before 3.2 is converted the same way when it is restored.
  - Reminders stay weekly.
- What was done closes the planned item of its day (`closeItems`), one item per thing done, in
  plan order:
  - a finished lifting session closes the lifting item;
  - a stretch session closes its routine's item, else the first open routine;
  - a stand-alone activity closes the first open item of its type, so a match from the watch closes
    today's planned tennis.

  What closes nothing is extra.

**Today (D50).** The header is "היום" with "+" and the gear.

- **The hero leads with the most important open item** (`leadItem`): the day's lifting workout,
  else a planned activity, else a routine. In rotation, the next workout is always the hero.
  - **A lifting hero** shows the workout, its focus and "סיום בערך ב‑19:45" (§17), then Start,
    "בחירת אימון אחר" and "עוד היום".
  - **An activity or routine hero** shows its icon and name, "מתוכנן להיום", the minutes and what
    comes next.
    - The primary action is fixed at the bottom: "רישום טניס" or "התחלת ניידות".
    - An activity also has "התחלה עכשיו" (the phone's stopwatch).
    - "בחירת אימון אחר" is always there.
- **"עוד היום"** lists the rest of today in plan order, each item with its own action:
  - a routine: "התחלה";
  - an activity: "רישום". The watch records most activities; the stopwatch is in "+" and in the
    activity's own hero.
  - a live item: "המשך";
  - a done item: a check and "בוצע", and it opens what closed it.

  Its title line has "עריכת היום": the day sheet on today's date. While a lifting session runs,
  nothing starts from here.
- **When nothing is left:** "הכול בוצע להיום" when everything is done; the rest-day title when
  nothing was planned.
- **One order on every variant (3.2.0, D61):** the header, the missed-day prompt, the hero, what the
  lead holds, its action, "עוד היום", then "השבוע". What the lead holds:
  - a lifting workout: the first five exercises and "ועוד 3 תרגילים" (the count left the meta line);
  - an activity: "בפעם הקודמת", the newest finished entry of its type;
  - a routine: its first items, as in the routine.

  The action follows in the flow (it sticks at the bottom only while it is below the fold), so an
  activity day has no empty gap. "השבוע" is one heading row with "לוח שבועי" in both modes, the strip,
  and one caption line. Both strips mark today's and later activities planned and not done, dimmed
  like a planned stretch, and the cell's name adds "בתוכנית: טניס".

**The end time (D51).** On the phone only; the watch is unchanged.

- **Before the start,** the hero's meta line reads "סיום בערך ב‑19:45": now plus the workout's
  typical length, to the minute, read again every minute.
- **During the workout,** the focus top line reads "סיום משוער 19:52" after the set count, in small
  grey type. Under 380 px it reads "סיום 19:52". The classic screen shows it in the subtitle.
- **The estimate** (`core/endEstimate`, pure) adds:
  - what is left of the rest running now;
  - what is left of the set in progress;
  - each set not started × the typical set length;
  - the planned rest between them.

  A hold counts its own seconds. A drop set follows its set with no rest. A rest counts at most
  10 min.
- **The typical set length** is the median of this workout's timed sets (2 or more), else of the
  last 3 workouts' sets, else 40 s.
- The shown minute moves only when the estimate is a full minute away from it (`stableEnd`). The
  estimate applies to lifting only and is hidden when nothing is left.

**The launch (D52).**

- The splash hides when Today has its content, or after 500 ms at most. The native auto-hide stays
  at 600 ms.
- `index.html` paints the theme's background before the app loads.
- Today's skeleton appears only after 250 ms, so a fast start never flashes it.

**Task test (taps, from the app's first screen; a scroll is not counted):**

| Task | 3.1 | 3.2 |
|---|---|---|
| Log today's planned tennis | 4 ("+" › טניס › a chip › שמירה) | 3 ("רישום" › a chip › שמירה) |
| Log tennis that was not planned | 4 (3 with "חזרה על האחרון") | the same |
| Plan tennis every Thursday | not possible | 4 (לוח שבועי › יום ה׳ › הוספה › טניס) |
| Move a stretch routine to another day | 4 ("+" › מתיחות וניידות › the routine › a day) | 4 (לוח שבועי › the day › הוספה › the routine), each day in one list |
| Skip today's stretch once | not possible | 2 (עריכת היום › ✕; the sheet opens on this date only) |
| Start the routine planned today | 1 | 1 ("התחלה", or the primary action when it leads) |
| Start a routine not planned | 3 | 3 |
| Plate calculator | 4 (gear › אימונים › כלים › פלטות) | 3 (ספרייה › כלים › פלטות) |
| Edit workout A | 2 (the program row › אימון A) | 3 (ספרייה › התוכנית שלי › אימון A) |
| Switch the program | 3 | 5 (ספרייה › התוכנית שלי › כל התוכניות › the program › activate). This is rare, and it is the cost of one home. |
| This week's sets per muscle, a squat PR, a backup | 1, 2, 3–4 | the same |

Acceptance:

- e2e:
  - `e2e/schedule.spec.ts`: the plan screen, the day sheet, both scopes and the program editor's
    rows;
  - `stretch-screens.spec.ts`: "עוד היום" and the routine's days;
  - `stretch-full40.spec.ts`, `activities.spec.ts`, `onboarding.spec.ts`, `programs.spec.ts`;
  - the tab names in every spec.
- unit:
  - `schedule/plan.test.ts`, `scheduleStretch.test.ts` (`dayPlanStates`);
  - `core/schemaV4.test.ts`, `core/endEstimate.test.ts`, `workout/eta.test.ts`.

### 3.18 The phone's visual system and the 3.2.0 design pass

These hold on every phone screen (D61). The tokens are in `src/styles/index.css`, the components and
their rules in `src/ui/README.md`.

- **Type.** Five text sizes: screen title 26, title 20 (sections, sheets), label 15 at 600 (rows,
  buttons, list titles), body 16, caption 13. Numbers use `Num` (tabular) and four number sizes; the
  timer is the only fluid size. Headings: the page header, then a section title (title, ink), then a
  list title (label, ink-2).
- **Space.** A 16 px gutter; 44 px controls and 56 px rows; lists run edge to edge with full
  hairlines, in pages and in sheets alike; no cards inside cards, no icon tiles.
- **Colour by role.** Ink, ink-2 and ink-3 for weight of text; one primary fill per screen (the action
  that matters now, in the lower 40 %); rest sky, go green, skipped amber; danger red for destructive
  text and the PR mark; the plate colours only for the workouts A, B, C. Light and dark share the roles.
- **Icons.** The curated Phosphor set in `@/ui/icons`; direction icons mirror in RTL (`DirIcon`),
  clocks, play/pause and checks never do.
- **Motion.** The spring for things that enter, `duration-fast` / `moderate` / `slow`, a short exit;
  reduced motion turns them off.
- **Links and toggles.** A text link is label weight with a chevron, never underlined. A disclosure
  is its heading with a caret (History's calendar, the collapsible sections).
- **Numbers in Hebrew.** A clock, "+0:26" and "1:22 / 2:00" are LTR-isolated, so a sign or a slash
  never jumps to the other side.

**The design pass (D61).** Today (§3.17), History (the calendar's heading is the month toggle), Progress
(the week heads its section, "סטים לשריר" labels the chart, how the weekly load is counted opens from
an ⓘ), the activity pages (one score row for tennis, no tip in the "+" sheet, the live clock in the
free space with Pause and End in the thumb zone), Settings (D59), the Library, Stretching and the plan
(D60). The final screens, he, light and dark, 390 and 360, are taken with `e2e/ux-tour.spec.ts`.

**The rest on the phone (requests §9, D64).** Every phone surface draws the rest through one
component, `features/timer/RestCount`, with the owner's two switches (D57) through `restClock`:

| Surface | Count | With the length |
|---|---|---|
| Focus mode's rest hero | the time left, or with "ספירת מנוחה עולה" the time since it began; its name says which ("זמן מנוחה שעבר") | "מתוך 3:00" on a small line under the digits, so the hero keeps its size |
| The workout screen's rest dock, its slim strip, the keypad's strip, the scoreboard, the workout bar | the same | "0:12 / 3:00", the length smaller on the digits' baseline |
| Past the end | "+0:26" in both directions, without the length: the dock's green strip and focus mode's late line | |

The drain bar, the ring and the last-10 colour keep the time left. `e2e/rest-display.spec.ts`
covers the default, the count up with its length, and the overtime, at 390 and 360.

**Field choices on the phone (requests §15, D64).** The phone's workout and focus screens offer no
field choices: the screen has room for what the watch must choose between. The focus top line keeps
the workout time, the set count and the end estimate (small and grey, §3.17, no switch); heart rate
and calories show in the rest; the phone's own status bar has the time. The owner's field list
(D56) stays the watch's.

## 4. The notification system

### 4.1 Inventory

**Ids.** The ids stay in their blocks (`src/core/notificationIds.ts`; the test assigns every non-RestTimer
Java file to 7400–7499).

| Id | What | Owner |
|---|---|---|
| 7401 | the workout card (ongoing and the foreground-service card while live, DONE included; a normal notification after a native save) | `WorkoutNotifications` |
| 7302 | the rest-over alert, shared with the rest timer, so the two can never double | `WorkoutNotifications` during a session, `RestTimerNotifications` otherwise |
| 7301 | the rest-timer tool's countdown | `RestTimerNotifications` |
| **7404** | the live-activity card (new; the critique's 7501 is outside every block) | `LiveActivityNotifications` (new) |
| **7405** | "Still going?" (new) | `LiveActivityNotifications` |
| 7406 | the service's placeholder when a start raced the save (shown and removed at once under its own id, so the SAVED card on 7401 stays) | `WorkoutSessionService` / `WorkoutNotifications` |

**Request codes.**
- 7420–7428 and 7430–7431 exist today (`REQ_PLUS` 7424, `REQ_SKIP` 7425, `REQ_UNDO` 7426, `REQ_ALARM` 7430).
- New: **7432** `REQ_LOG`, **7433** `REQ_REPS`, **7434** `REQ_PILL`, **7435** `REQ_LOG_FEWER`,
  **7436** `REQ_HOLD_END`, **7437** `REQ_W_DOWN`, **7438** `REQ_W_UP`, **7439** `REQ_ALERT_DISMISS`,
  **7440–7449** the live activity, **7450** `REQ_DONE_SAVE`, **7451** `REQ_DONE_DISMISSED`.
- **Every set-bound intent** carries `setData(Uri.parse("spotter-session://" + cmd + "/" + setId))`.
  `Intent.filterEquals` compares the data, so each set gets its own PendingIntent under the same request
  code. A card that is still on screen after the state moved on keeps the set id it showed, and its tap is a
  no-op (§2.5). `FLAG_UPDATE_CURRENT` alone would rewrite the old card's extras, so it is not enough.

**Channels.** A channel's importance can only be lowered after creation (`createNotificationChannel` on an
existing channel) [verified], which is why the v2 ids are new.

| Channel id | Name (he / en) | Importance | Sound / vibration | Lock screen | Notes |
|---|---|---|---|---|---|
| `forma_workout_session_v2` **new** | אימון פעיל / Active workout | **DEFAULT** | none / none; no badge | PUBLIC | card 7401. DEFAULT ("High: makes a sound" in the UI's words) plays the channel's sound; this channel has none, so it is silent but not *silent-ranked* [verified]. Replaces `forma_workout_session` (LOW) |
| `forma_rest_countdown_v2` **new** | טיימר מנוחה / Rest timer | DEFAULT | none / none | PUBLIC | 7301. Replaces `forma_rest_countdown` (LOW) |
| `forma_live_activity` **new** | פעילות חיה / Live activity | DEFAULT | none / none | PUBLIC | 7404 |
| `forma_live_activity_check` **new** | בדיקת פעילות / Activity check | DEFAULT | default sound | PUBLIC | 7405 |
| `forma_rest_done_v2`, `_sound_v2`, `_alarm_v2`, `_vibrate`, `_silent` (existing) | unchanged | HIGH / … | per the rest-alert mode | PUBLIC | 7302 on the LOUD route |
| `forma_workout_rest_quiet` (existing) | unchanged | DEFAULT | silent | PUBLIC | 7302 on the QUIET route |

**Channel description** for `forma_workout_session_v2`:
- he: "הכרטיס של האימון: מנוחה, הסט הבא וכפתורים. בלי צליל."
- en: "The workout card: rest, next set and buttons. No sound."

**Deleting the legacy channels** (`forma_workout_session`, `forma_rest_countdown`) follows the
`LEGACY_CHANNELS` mechanism, in `try/catch`, and only when no live card is posted on them: AOSP refuses to
delete a channel that a running foreground-service notification uses [AOSP behaviour, not on d.a.c]. If the
delete fails or is skipped, it is retried at the next session start. This is a recorded exception to
DECISIONS D17 (§6.5).

### 4.2 Choosing the rendering: CLASSIC or LIVE

**When to decide:**
- at session start;
- when the app returns to the foreground (`refreshCard()` from JS);
- when the "Notification style" setting changes;
- when the owner returns from the Live Updates settings page.

The choice is **never** remade per update, so the card never flips style mid-rest.

```
style = settings.notificationStyle            // 'auto' (default) | 'card' | 'live'
if SDK_INT < 36                               → CLASSIC
if style == 'card'                            → CLASSIC
if style == 'auto':
    if !AUTO_LIVE_VERIFIED                    → CLASSIC   // constant; false until AC-N3 passes (§5.2)
    if isSamsung() && !AUTO_LIVE_SAMSUNG      → CLASSIC   // constant; false until D6 shows LIVE costs no more
canPost = safe(() -> nm.canPostPromotedNotifications(), false)
if !canPost && !debugForceLive                → CLASSIC   // Live Updates off, or not supported
n = buildLive(view)
if !safe(() -> n.hasPromotableCharacteristics(), false) && !debugForceLive
                                              → CLASSIC + log   // a builder bug; never expected
post n; check now and again after 1 s:
    promoted = (active(7401).flags & Notification.FLAG_PROMOTED_ONGOING) != 0
log once per session: canPost, promotable, promoted, SDK_INT, Build.MANUFACTURER, Build.DISPLAY
if !promoted                                  → CLASSIC for the rest of this session
                                                (an OEM may refuse: "OEMs can enforce additional criteria" [verified])
else                                          → LIVE
```

- **`safe(...)`** wraps the call in `try/catch (RuntimeException | LinkageError)`, the same guard that
  `WorkoutSessionPlugin.permissionStatus()` already uses for 36.0 builds.
- **`FLAG_PROMOTED_ONGOING`, `hasPromotableCharacteristics()` and `canPostPromotedNotifications()`** are
  listed for Android 16 (API 36) and higher [verified]. They are read directly behind `SDK_INT >= 36`, with
  no reflection. `hasPromotableCharacteristics()` "doesn't check whether the user disabled Live Updates"
  [verified], which is why the flag check exists.
- **`isSamsung()`** is `Build.MANUFACTURER.equalsIgnoreCase("samsung")`.
- **`debugForceLive`** is a hidden developer setting (Settings → About, tap the version 7 times → "פיתוח").
  It posts LIVE even when `canPostPromotedNotifications()` is false, and logs what the system did. It exists
  so D6 can tell "One UI would promote, but reports false" from "not supported" (§4.5).
- **The two constants** are build-time switches in `WorkoutNotifications`. They are flipped only when the
  named check passes. The final v3 APK ships with whatever has passed by then; if nothing has, auto means
  CLASSIC on every phone.

**What JS learns:**
- `WorkoutSessionPermissions` gains `liveCard: 'promoted' | 'classic' | 'none'`, which is what is actually
  shown.
- The existing `promoted: 'granted' | 'denied' | 'unsupported'` keeps its meaning (`canPostPromotedNotifications`).
- A plugin event `'card'` fires when `liveCard` changes.

**Settings rows** (§4.21):
- "סגנון ההתראה" / "Notification style": `אוטומטי` / `Automatic` (default), `כרטיס צבעוני` / `Colour card`,
  or `עדכון חי` / `Live Update` (Android 16+ only, labelled "ניסיוני" / "Experimental" while
  `AUTO_LIVE_VERIFIED` is false).
- "עדכונים חיים" / "Live Updates" opens
  `Intent(Settings.ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS).putExtra(Settings.EXTRA_APP_PACKAGE, pkg)`
  [verified]. On `ActivityNotFoundException` it falls back to `ACTION_APP_NOTIFICATION_SETTINGS`.

### 4.3 LIVE (Android 16+, promoted; opt-in until verified)

**Status.** Built and tested in the pipeline, but **unverified end to end**: no promoted Spotter card has been
seen (E3). AC-N3 on an API 36.1 image, or a real Pixel on Android 16 QPR2 or later, is the gate before LIVE
becomes any default.

The Live Update requirements are met as follows [verified]:
- the style is ProgressStyle;
- `POST_PROMOTED_NOTIFICATIONS` is already in the manifest;
- promotion is requested with `NotificationCompat.Builder#setRequestPromotedOngoing`;
- the card is ongoing and has a title;
- there is **no** custom content view, it is **not** colourised, it is not a group summary, and the channel
  is not IMPORTANCE_MIN.

Promoted cards are "expanded by default" and "uncollapsible", and appear at the top of the shade, on the
lock screen and as a status-bar chip [verified].

**Builder.** One `NotificationCompat.Builder` with `NotificationCompat.ProgressStyle`. Both, and
`setRequestPromotedOngoing`, shipped in androidx.core 1.17.0-alpha01 [verified], and the app pins
`androidxCoreVersion = '1.17.0'`. No platform builder and no copied extras.

```java
NotificationCompat.Builder b = new NotificationCompat.Builder(ctx, CH_SESSION_V2)
    .setSmallIcon(WorkoutIcons.small(view))            // §4.18
    .setContentTitle(title).setContentText(text).setSubText(sub)
    .setOngoing(true).setOnlyAlertOnce(true).setLocalOnly(true)
    .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
    .setCategory(NotificationCompat.CATEGORY_WORKOUT)
    .setColor(color(view)).setColorized(false)
    .setContentIntent(openFocus).setDeleteIntent(dismissed(phaseKey))
    .setWhen(when).setShowWhen(showWhen).setUsesChronometer(chrono).setChronometerCountDown(countDown)
    .setStyle(progressStyle(view))                     // NotificationCompat.ProgressStyle
    .setRequestPromotedOngoing(!dismissedThisSession);  // §4.13
if (chipText != null) b.setShortCriticalText(chipText);
addActions(b, view);                                   // §4.7
```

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
positive". The chip is at most 96 dp wide, and text under 7 characters always shows whole [verified].

| State | Chip | How |
|---|---|---|
| REST | countdown "1:23" | `when = restEndsAt`, `usesChronometer`, `chronometerCountDown`, no short text |
| GO, GO · late, GO · started | "סט 3" / "Set 3" | `setShortCriticalText`; the header counts up from `goAt` |
| GO · intro from `ready` | "סט 1" / "Set 1" | short text; `showWhen(false)` |
| WORKING (hold) | hold countdown "0:23" | `when = phaseStartedAt + holdSec·1000`, count-down |
| WORKING · paused | frozen "0:23" | short text; no chronometer |
| Timed GO | "החזקה 2" / "Hold 2" | short text |

**Updates** (§4.11). ProgressStyle progress does not animate by itself, so LIVE is re-posted through
`repostCard()` every **5 s while the screen is interactive**, and once on `ACTION_SCREEN_ON` and
`ACTION_USER_PRESENT`. Nothing is re-posted while the screen is off; the chronometer in the header and the
chip ticks by itself.

**MetricStyle** (Android 17) is **not used in v3**. It needs compileSdk 37, and the owner's phone runs
Android 16. It is a follow-up behind `SDK_INT >= 37` (§6.6, R8).

### 4.4 CLASSIC (every Android version; the v3 default)

**Builder.**

```java
Notification.Builder b = new Notification.Builder(ctx, CH_SESSION_V2)   // API 24–25: no channel; PRIORITY_DEFAULT, no sound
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
and expanded view layouts … 252 dp" [verified]. The collapsed layout is exactly 48 dp high.

**Collapsed layout** (48 dp; `layoutDirection` follows the plan's locale; children in reading order).
**Revised after pipeline run 48377454917 (s21):** with the owner directive's 96 dp pill, a hero column and a
text column side by side left the title 30–33 dp at 360 dp, 54–58 dp at 384 dp and 81 dp at 411 dp (the
floor is 84). The hero now stands **over** the title in one start column, and the row has no second text
line (the expanded card carries it):

| Part | Size | Content |
|---|---|---|
| 1. Start column (weight 1), line 1: the hero | text size in **dp** with `setTextViewTextSize(id, COMPLEX_UNIT_DIP, …)`; bold; tabular (`fontFeatureSettings "tnum"`) | REST and holds: a `Chronometer` at 28 dp, `textDirection="ltr"` (B7); REST counts down with `setChronometer(id, base, null, true)` + `setChronometerCountDown(id, true)`, `base = elapsedRealtime() + (restEndsAt − now)`. GO: a `TextView` with the compact load "80×8" in the **paragraph direction**, so 80 sits at the start side, as in the app hero; 28 dp for ≤ 4 glyphs, 22 dp for 5–6, 18 dp for 7 or more. GO after a rest (3.2.0, D63): the `Chronometer` counts the overtime up from `restEndsAt` with the format `"+%s"`, which the system draws "+00:26". DONE: the check |
| 1. Start column, line 2: the title | 14 dp bold, 1 line, ellipsises at the end; `marginTop` −5 dp, inside the hero digits' empty descent (28 dp × 0.244), so 32.8 + 19.1 (a Hebrew line) − 5 = 46.9 dp fits the 48 dp | the collapsed title of §4.6 (the changing fact first). While the watch should record and does not, the first two rests show "השעון לא מקליט" here |
| 2. Pill, at the end | a `FrameLayout` **48 dp tall** (the whole row), **96 to 116 dp** wide (the label ellipsises past 116), carries `setOnClickPendingIntent` (`REQ_PILL`); 16 dp bold label | Always filled: `ws_on_card` ink with card-colour text (3.0.1: the outlined undo pill is gone). Start: "▶ סט 3"; in the set, log: "✓ סט 3". Hold: "▶ החזקה 2" / "■ סיום" |
| Gaps | 10 dp start padding; 8 dp before the pill | |

The text is sized in dp on purpose. The collapsed row can be as small as 48 dp [verified], and sp text at a
1.3× or 2× font scale would overflow it. The expanded view uses sp.

**Width budget** (row width measured by s21 on API 36, run 48377454917: the screen width minus about
140 dp of system margins, the app icon and the chevron; Hebrew at 14 dp bold averages about 7 dp per
character):

| Screen width | Row width | Start padding | Pill (96–116) + gap | Title (= the start column) | Title characters kept |
|---|---|---|---|---|---|
| 411 dp (pipeline default) | 271 dp | 10 | 104–124 | 137–157 dp | 19–22 |
| 384 dp (S23 Ultra, default display size) | 244 dp; One UI's wider margins about 16 dp less [device] | 10 | 104–124 | 110–130 dp (94–114) | 15–18 (13–16) |
| 360 dp | 220 dp | 10 | 104–124 | 86–106 dp | 12–15 |
| any width, font scale 1.3 or 2.0 | same | same | same | same (dp sizes) | same |

The hero (at most 72 dp for "01:23" at 28 dp, 81 dp for "102.5×12" at 18 dp) fits the start column at
every width. The collapsed strings put the changing fact first (§4.6), so what is cut is the stable part.
Pipeline state s21 asserts the title view's width (≥ 84 dp), the pill container's height (≥ 48 dp) and width
(≥ 96 dp) at 360, 384 and 411 dp and font scales 1.0, 1.3 and 2.0; `NotificationLayoutsTest` checks the same
budget on the layout file.

**Expanded layout** (at most 252 dp; about 120 dp used):

| Part | Size |
|---|---|
| Hero | **44 dp** (dip): the REST or hold chronometer (LTR), the overtime "+00:26" after a rest (D63), or the GO load (paragraph direction). With the owner's "הצגת אורך המנוחה" (D57) the REST count has the length under it, "/ 02:00" at 15 dp (`ws_hero_total`), overlapping the digits' empty descent by 8 dp; beside the digits it left the title about 50 dp at 360 dp |
| Title | 16 sp bold, at most 2 lines. It starts with the state word ("הבא:", "עכשיו:", "החזקה"), so there is no separate state label |
| Text | 14 sp, at most 2 lines |

There is no progress bar in CLASSIC: CLASSIC is re-posted only on state changes (§4.11), so a bar would go
stale. The system draws the action row below (§4.7).

**CLASSIC expanded custom view, after pipeline run 48377454917** (owner directive 1 sizes; these rules only
change what the custom view shows, the system title and text and LIVE keep the §4.6 strings):
- **The title is two lines, broken at its first " · "** outside an isolate (`WorkoutCopy.viewTitle`):
  "הבא: סט 3/4" / "80 ק״ג × 8". A free wrap ended the first line right after the separator, and in Hebrew the
  dot showed at that line's left end ("· 3/4 הבא: סט").
- **The text line drops a trailing " · {exercise}" when the card's exercise is the one just logged or under
  way** (REST of the same exercise, GO other than intro and superset; `WorkoutCopy.viewText`): "נרשמו 8
  חזרות". Beside the hero the line has about 120 dp, so the name was cut to one letter ("נרשמו 8 חזרות ·
  ל…"). REST · next exercise, GO · intro and supersets keep the name, which is news there.
- **The hero yields width only where the title's first line would not fit** (`WorkoutCopy.expandedHeroDp`):
  content width = screen width − 132 dp (s21: 360 → 228, 384 → 252, 411 → 279); the first line needs its
  characters × 0.48 em × the title size (at most 130 dp); the hero's glyphs take 0.52 em each. The result is
  56 dp at 411 dp, about 54 dp at 384 dp and 45 dp at 360 dp at font scale 1.0, and never under 36 dp. At
  360 dp the 56 dp countdown left the title 72 dp and cut it to "סט …/2".
- **The text line's chronometer gap** is a run-time padding on the side facing the words: the chronometer is
  LTR (B7), so a layout margin "end" fell on its outer side in Hebrew ("00:22מאז").

**Colour.**
- The layout root paints the state colour with `setInt(root, "setBackgroundResource", …)`: `bg_card_rest`
  #7DD3F8, `bg_card_go` #4CC779, `bg_card_hold` #EDE6D6.
- Every text colour is fixed at `ws_on_card` #1C1716.
- When the card is the foreground-service notification, `setColorized(true)` with the same colour also
  tints the system header and the action row.
- When it is not colourised, the painted content still shows the state colour. The guide warns against
  background *images*; this is a flat colour with fixed dark text, so it reads the same in both themes.

**On the lock screen** collapsed rows show no system action row (E13). Only the pill is one tap there; `+30`
and the reps actions need the row dragged down first (§4.9).

**Fallback for lock-screen taps.**
- If s13 or D2 shows that the pill needs an unlock on the keyguard, switch the constant
  `CLASSIC_COMPACT_ACTIONS` on.
- The card then uses `Notification.DecoratedMediaCustomViewStyle` with **no media session** and
  `setShowActionsInCompactView(0, 1)`, so the collapsed card shows the system-sized icons of the first two
  actions (`ic_action_log`, `ic_action_more30`, §4.18).
- Whether that style without a session renders compact actions on 13+ and on One UI is [device].

### 4.5 Samsung One UI 8: Now Bar, Live notifications and the lock-screen style [reported]

**What is reported:**
- One UI 8.0 is Android 16 (API 36.0). It shows third-party Live Updates as "Live notifications" in the Now
  Bar and the status bar, reportedly through the Live Updates path, with a per-app toggle under Settings ›
  Notifications › Live notifications.
- In the beta this needed the developer option "Live notifications for all apps". The first third-party app
  in the Now Bar on stable One UI 8.0 was a delivery app (October 2025).
- With music playing, the Now Bar shows the player first; other items are reached by a swipe, and their
  actions sit behind a tap to expand.
- The lock-screen notification style can be "Details" (cards) or icons only. With icons only, a CLASSIC card
  shows as an icon until the shade is pulled down.
- No Samsung developer documentation was found (search on 9 December 2026); sources in §7.

**What the code does:**
- **Auto means CLASSIC on Samsung** (`AUTO_LIVE_SAMSUNG = false`) until D6 shows that LIVE in the Now Bar
  costs no more actions and seconds than CLASSIC with Spotify playing. The owner can still pick `עדכון חי`.
- **One-time tip** (Samsung only, the first time focus mode starts): the `samsungTip` copy (§3.10) as a sheet
  with `[לפתיחת ההגדרות]` (opens `Settings.ACTION_SETTINGS`, because no public intent opens the lock-screen
  notification style) and `[הבנתי]`. D14 confirms the One UI 8 path and wording.
- **`debugForceLive`** (§4.2) lets D6 see whether One UI promotes a card while
  `canPostPromotedNotifications()` reports false. D6 records both values and the exact One UI and Android
  version (36.0 or 36.1).

**What the owner sees on the S23 Ultra by default:** the colourised CLASSIC card under the media player in
the shade, and on the lock screen as long as the lock-screen style is "Details" [device]. One UI's handling
of colourised foreground-service cards is unknown [device]; the painted content keeps the state colour either
way.

### 4.6 Per-state content

The same strings are used in LIVE and CLASSIC unless a row says otherwise. Keys are in §4.20.
- `{set}` is "3/4". `{load}` is "80 ק״ג × 8" / "80 kg × 8"; bodyweight is "משקל גוף × 12" / "Bodyweight × 12";
  a timed set is "0:45". `{hero}` is the compact load "80×8" (CLASSIC GO hero only).
- `{exercise}` is the full name, always **last** in a line, so an ellipsis cuts the name and never the fact.
- `{memo}` is the step memo (§6.2), inserted inside one first-strong isolate in card text (B9).
- The plan's locale picks the resources, as today.
- "Expanded" rows apply to LIVE and the CLASSIC expanded view; "collapsed" rows to the CLASSIC 48 dp row.

**REST** (same exercise; set 2 logged with 8 reps; next set 3/4)

| Field | he | en | Key / API |
|---|---|---|---|
| small icon | hourglass | hourglass | `ic_stat_rest` |
| hero | countdown "01:23" (the system chronometer pads the minutes) | same | CLASSIC chronometer; LIVE header + chip. 3.2.0 (D57, D63): with "ספירת מנוחה עולה" it counts up from `restEndsAt − restSec` (the app's total − left), CLASSIC and LIVE; with "הצגת אורך המנוחה" the CLASSIC expanded card shows "/ 02:00" under it (not the collapsed row, not LIVE, whose bar is the length) |
| title | הבא: סט 3/4 · 80 ק״ג × 8 | Next: set 3/4 · 80 kg × 8 | `ws_title_rest` |
| text | נרשמו 8 חזרות · לחיצת חזה במוט על ספסל שטוח | 8 reps logged · Barbell Bench Press | `ws_text_logged` (plurals; one rep: "נרשמה חזרה אחת · …" / "1 rep logged · …"); timed: `ws_text_logged_time` |
| text, after a record | שיא חדש · 82.5 ק״ג × 8 · לחיצת חזה במוט על ספסל שטוח | New record · 82.5 kg × 8 · Barbell Bench Press | `ws_text_pr` |
| text, beat last time | חזרה אחת יותר מהפעם הקודמת · {exercise} | One rep more than last time · {exercise} | `ws_text_more_reps`, `ws_text_more_kg` |
| subtext | תרגיל 3/8 · 11/32 סטים | Exercise 3/8 · 11/32 sets | `ws_sub_progress`; phase 2b prefixes "♥ 128 · "; when the watch should record and does not: "השעון לא מקליט · " (`ws_sub_norec`) |
| collapsed title | 80 ק״ג × 8 · סט 3/4 | 80 kg × 8 · set 3/4 | `ws_c_rest_title` |
| collapsed text | סט 2 נרשם · 8 חזרות; record: סט 2 נרשם · שיא חדש; beat: סט 2 נרשם · חזרה אחת יותר | Set 2 logged · 8 reps; Set 2 logged · new record; Set 2 logged · 1 more rep | `ws_c_logged*`. Not drawn since the collapsed row became hero over title (§4.4, s21); kept for the watch-facing strings. While the watch should record and does not, the first two rests show "השעון לא מקליט" / "Watch not recording" as the **collapsed title** instead |
| pill | ▶ סט 3 | ▶ Set 3 | `ws_pill_start` (3.0.1; no undo pill) |
| actions | ▶ התחלת סט 3 · עוד 30 שנ׳ · סט 2: רק 7 | ▶ Start set 3 · +30 s · Set 2: only 7 | §4.7; 3.0.1: the first one starts the set (`ws_action_start_set`), never an undo |
| colour | sky blue | sky blue | LIVE `setColor(ws_accent)` (#7DD3F8 night, #2A9DDC light, ink chip text 5.9 : 1); CLASSIC `bg_card_rest` #7DD3F8 |

**REST · next exercise** (the last bench-press set is logged; the next set is the cable reverse fly)

| Field | he | en |
|---|---|---|
| title | הבא: פרפר הפוך בפולי | Next: Cable Reverse Fly |
| text | 15 ק״ג × 12 · סט 1/4 · גובה פולי 14 · מושב 3 | 15 kg × 12 · set 1/4 · גובה פולי 14 · מושב 3 |
| collapsed title | פרפר הפוך בפולי | Cable Reverse Fly |
| collapsed text | גובה פולי 14 · מושב 3 (no memo: 15 ק״ג × 12 · סט 1/4) | the memo (no memo: 15 kg × 12 · set 1/4) |
| pill | ▶ סט 1 | ▶ Set 1 |
| actions | ▶ התחלת סט 1 · עוד 30 שנ׳ | ▶ Start set 1 · +30 s |

There is **no reps action** here: it would change the bench-press set from a card about the fly. The app's
logged card, which names the old exercise, does that. Everything else is as in REST.

**GO** (rest over, same exercise)

| Field | he | en | Key / API |
|---|---|---|---|
| small icon | play | play | `ic_stat_go` |
| hero | CLASSIC: the overtime "+00:26", a chronometer counting up from `restEndsAt` (format `"+%s"`, no reposts; D63), in both rest directions and without the length; LIVE: the header counts up from `restEndsAt` (the platform's chronometer takes no "+") and the chip keeps "סט 3" | same | |
| title | עכשיו: סט 3/4 · 80 ק״ג × 8 | Now: set 3/4 · 80 kg × 8 | `ws_title_go` |
| title, last set | עכשיו: סט אחרון 4/4 · 80 ק״ג × 8 | Now: last set 4/4 · 80 kg × 8 | `ws_title_go_last` |
| text | המנוחה נגמרה · {exercise} (CLASSIC and LIVE; 3.2.0: the count moved to the hero) | Rest over · {exercise} | `ws_text_go_late` |
| text, superset / drop | סופרסט · 2/2 · בלי מנוחה · {exercise} / דרופ סט · בלי מנוחה · {exercise} | Superset · 2/2 · straight on · {exercise} / Drop set · straight on · {exercise} | `ws_text_go_superset`, `ws_text_go_drop` |
| subtext | as REST | | |
| collapsed title | עכשיו: סט 3/4 | Now: set 3/4 | `ws_c_go_title` |
| collapsed text | [0:42] מאז סוף המנוחה; superset: סופרסט · בלי מנוחה; drop: דרופ סט · בלי מנוחה | the same in English | `ws_c_go_*` |
| chip (LIVE) | סט 3 | Set 3 | `ws_chip_go` |
| pill | ▶ סט 3 | ▶ Set 3 | `ws_pill_start` (3.0.1) |
| actions | ▶ התחלת סט 3 · עוד 30 שנ׳ | ▶ Start set 3 · +30 s | `+30 s` only when late; from GO it sets `restEndsAt = now + 30 s` → back to REST. Not on superset or drop. 3.0.1: `✓ רק 7 חזרות` moved into the set |
| colour | green | green | LIVE `setColor(ws_go)`; CLASSIC `bg_card_go` |

In the set (3.0.1), `✓ רק 7 חזרות` logs **set 3** with 7 reps (`log {id: set 3, r: 7}`): the label carries the ✓ of a log, and the
title names set 3. It is shown when the target reps are 2 or more. After the tap the card is REST, and
`סט 3: רק 6` would correct the same set further.

The card never escalates while late: no re-alert, no colour change and no sound. The alert from the rest end
times out after 15 s (§4.10).

**The overtime count (3.2.0, requests §16, D63).** From the rest's end the CLASSIC hero counts up, "+00:26", on
the expanded card, the collapsed row and the lock screen (the card is the public version, §4.9). The system
draws it (a `Chronometer` with the format `"+%s"`; it pads the minutes, as every chronometer on the card), so
there is no repost each second. Its colour is the GO card's: the app's focus screen and the watch show the
time past the rest on their green GO screen too, and amber stays for warnings. The rest-end alert still
sounds and still times out after 15 s; it never replaces the count. The buttons stay (▶ התחלת סט 3, עוד 30
שנ׳). The status-bar chip exists only for a LIVE card; it keeps "סט 3", since the platform's chronometer there
takes no "+" and a bare count right after the countdown would read as more rest.

**In set** (3.0.1; the flag `started`: a set counted in reps in phase `working`, begun with "▶ התחלת סט 3" on
the card or in the app, with LAP on the watch, or with a v2 watch's START)

| Field | he | en | Key / API |
|---|---|---|---|
| small icon | stopwatch | stopwatch | `ic_stat_hold` |
| hero | CLASSIC: the set clock counting up from the start (`goAt` = `phaseStartedAt`); LIVE: the header counts up from the same moment | same | |
| title | בסט 3/4 · 80 ק״ג × 8 | In set 3/4 · 80 kg × 8 | `ws_title_in_set` |
| title, last set | בסט האחרון 4/4 · 80 ק״ג × 8 | In the last set 4/4 · 80 kg × 8 | `ws_title_in_set_last` |
| text | הסט התחיל · {exercise} | Set started · {exercise} | `ws_text_go_started_live` |
| subtext | as REST | | |
| collapsed title | בסט 3/4 | In set 3/4 | `ws_c_in_set` |
| collapsed text | 80 ק״ג × 8 | 80 kg × 8 | the load |
| pill | ✓ סט 3 | ✓ Set 3 | `ws_pill_log` |
| actions | ✓ סט 3 בוצע · ✓ רק 7 חזרות | ✓ Set 3 done · ✓ Only 7 reps | `log {id}`; `log {id, r: target − 1}` when the target reps are 2 or more, also on an exercise's first set |
| colour | neutral | neutral | the hold's: CLASSIC `bg_card_hold`, LIVE `ws_card_hold` |

The first tap is guarded: "✓" does nothing for 3 s after the start, and the next "▶" does nothing for 2 s
after the log (§2.6), so a double tap on the pill does one step.

**GO · intro** (no set of this exercise logged yet: the first set of the workout, after a skip or jump, or
after the rest that ended the previous exercise)

| Field | he | en |
|---|---|---|
| title | עכשיו: פרפר הפוך בפולי | Now: Cable Reverse Fly |
| text | 15 ק״ג × 12 · סט 1/4 · גובה פולי 14 · מושב 3 | 15 kg × 12 · set 1/4 · גובה פולי 14 · מושב 3 |
| hero | "15×12" | same |
| collapsed title | פרפר הפוך בפולי | Cable Reverse Fly |
| collapsed text | גובה פולי 14 · מושב 3 (no memo: סט 1/4) | the memo (no memo: Set 1/4) |
| time | from `ready`: none (`setShowWhen(false)`); from a rest: the header (LIVE) counts up from `restEndsAt` | same |
| chip | סט 1 | Set 1 |
| actions | ▶ התחלת סט 1 · 12.5 ק״ג · 17.5 ק״ג | ▶ Start set 1 · 12.5 kg · 17.5 kg |

- The weight actions show the **resulting** load, one `incrementKg` down and up from the current GO target
  (planned 15, increment 2.5). A tap sends `next {id, w}` with that absolute value (idempotent), and the card
  re-renders with new steps (15 and 20 after an up). They are shown only when the target weight is a
  number above 0 and the exercise has an increment; never for bodyweight. They are never plausibility-suspect.
- No `+30 s` and no reps action: the reps action would refer to the previous exercise, and the weight is the
  common decision at a new station.
- With a superset partner's first set, the text starts with "סופרסט · ".

**Timed set in REST or GO** (the next set is a hold)

| Field | he | en |
|---|---|---|
| title | עכשיו: החזקה 2/3 · 0:45 (GO) / הבא: החזקה 2/3 · 0:45 (REST) | Now: hold 2/3 · 0:45 / Next: hold 2/3 · 0:45 |
| primary action and pill | ▶ החזקה 2 | ▶ Hold 2 |
| chip (GO) | החזקה 2 | Hold 2 |

**WORKING (manual hold)**

| Field | he | en | Key / API |
|---|---|---|---|
| small icon | stopwatch | stopwatch | `ic_stat_hold` |
| title | החזקה 2/3 · פלאנק | Hold 2/3 · Plank | `ws_title_hold` |
| text | יעד 0:45 | Target 0:45 | `ws_text_hold` |
| hero / time | countdown to the target end (count-up when there is no target) | same | |
| collapsed title / text | החזקה 2/3 · פלאנק / יעד 0:45 | Hold 2/3 · Plank / Target 0:45 | |
| pill | ■ סיום | ■ End | |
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

**DONE** (CLASSIC's big-button views `notif_workout_collapsed` / `notif_workout_expanded` on the green card,
owner directive 1; not promoted, no chronometer; **the foreground service is kept** until a save, §4.12)

| Field | he | en | Key / API |
|---|---|---|---|
| small icon | check | check | `ic_stat_done` |
| title | האימון הושלם · 32 סטים · 2 שיאים (one: · שיא חדש; none: no suffix) | Workout complete · 32 sets · 2 records (· 1 record) | `ws_title_done*` |
| title, with skips | האימון נגמר · 6 מתוך 32 סטים | Workout over · 6 of 32 sets | `ws_title_done_skips` |
| text | אימון שלישי השבוע · 58 דק׳ | Workout 3 this week · 58 min | `ws_text_done_week`; from 8 on `ws_text_done_week_n` |
| hero | the check (`ic_ws_hero_check`, card ink; `ws_hero_icon`) | same | `WorkoutCopy.doneCard` → `heroCheck` |
| big text | none: the [שמירה] button says it (`ws_big_done` stays for `doneBig`) | | |
| buttons | ws_btn1 שמירה (full width, 64 dp) · ws_btn2 ↶ ביטול סט אחרון (while a native undo exists); the collapsed pill is שמירה | Save · ↶ Undo last set | `REQ_DONE_SAVE` → the native save (§4.12); `REQ_UNDO` → native undo; no system actions |
| flags | `setOngoing(true)` as the foreground-service card (dismissible on Android 14+ while unlocked [verified]); **no** `setTimeoutAfter`; `deleteIntent` → `REQ_DONE_DISMISSED` = the native save | | |

**SAVED** (after a native save: the service is stopped; the sets wait in native storage for the app)

| Field | he | en |
|---|---|---|
| small icon | check | check |
| title | האימון נשמר · 32 סטים · 2 שיאים | Workout saved · 32 sets · 2 records |
| text | דירוג המאמץ בפתיחה הבאה | Rate the effort next time Spotter opens |
| flags | `setOngoing(false)`, `setAutoCancel(true)`, `setTimeoutAfter(12 h)`, posted after `stopForeground(STOP_FOREGROUND_DETACH)` | |

### 4.7 Actions and receivers

Every action and pill is a **broadcast** `PendingIntent` (`FLAG_IMMUTABLE`) to `WorkoutSessionReceiver`, with
the set-bound data URI of §4.1. None sets `setAuthenticationRequired`. Only actions that "launch an activity or
send a direct reply" need an unlock [verified], so all of them work on the lock screen.

| Action | Label he / en | Shown in | Request code | Command |
|---|---|---|---|---|
| start (3.0.1) | ▶ התחלת סט %d / ▶ Start set %d | REST and GO (all variants), outside a set | `REQ_START` 7452 | `start {id}` (→ `TAP`) |
| log | ✓ סט %d בוצע / ✓ Set %d done | in a set (GO · started; 3.0.1) | `REQ_LOG` 7432 | `log {id}` |
| log fewer | ✓ רק %d חזרות / ✓ Only %d reps (one: ✓ רק חזרה אחת / ✓ Only 1 rep) | in a set (3.0.1; also on an exercise's first set); target reps ≥ 2 | `REQ_LOG_FEWER` 7435 | `log {id, r: target − 1}` |
| more | עוד 30 שנ׳ / +30 s | REST (both), GO · late (not intro, superset, drop or started) | `REQ_PLUS` 7424 | `adjustRest {v: 30, id}` |
| reps | סט %1$d: רק %2$d / Set %1$d: only %2$d | REST on the same exercise, logged reps ≥ 2 | `REQ_REPS` 7433 | `reps {v: logged − 1, id: loggedSetId}` (absolute) |
| weight down / up | %s ק״ג / %s kg (the resulting load) | GO · intro with a numeric target and an increment | `REQ_W_DOWN` 7437 / `REQ_W_UP` 7438 | `next {id, w}` (absolute) |
| hold start | ▶ החזקה %d / ▶ Hold %d | REST / GO before a hold | `REQ_LOG` | `log {id}` (= TAP start) |
| hold end | ■ סיום החזקה / ■ End hold | WORKING (manual) | `REQ_HOLD_END` 7436 | `log {id}` |
| pause / resume | השהיה / המשך · Pause / Resume | auto pace | broadcast | `pause` / `resume` |
| skip | דילוג / Skip | auto pace | `REQ_SKIP` 7425 | as today |
| save | שמירה / Save | DONE | `REQ_DONE_SAVE` 7450 | native save (§4.12) |
| undo last | ↶ ביטול סט אחרון / ↶ Undo last set | DONE | `REQ_UNDO` | `undo {id}` |
| pill | ▶ סט %d / ✓ סט %d / ▶ החזקה %d / ■ סיום | CLASSIC collapsed | `REQ_PILL` 7434 | the state's first action (3.0.1: `start {id}` outside a set, `log {id}` in it) |
| alert body | — | 7302 | `REQ_ALERT_DISMISS` 7439 | cancels 7302 |

- **Order.** Actions are added in the order of §4.6. In RTL the first sits rightmost, next to the title.
- **Start, then done (3.0.1).** Outside a set the first action and the pill start it (`start {id}`); in the
  set they log it (`log {id}`) and the rest begins. There is no undo window: undo lives in the app, on the
  DONE card and on the watch. The bounce guards of §2.6 (the 3 s set guard and the 2 s start guard; the watch
  is exempt) run in the mirror, so a double tap 300 ms apart does one step only.
- **Feedback without the app.** On every press it applies (3.0.1: a start as well as a log), the receiver
  plays a short vibration, following `restVibration`: `VibrationEffect.createPredefined(EFFECT_CLICK)` (API
  29+, else a 20 ms one-shot), and `EFFECT_DOUBLE_CLICK` for a record or an undo. A press the guards drop
  changes nothing and plays nothing, so a bounce is silent. The receiver runs with the foreground service up
  (it starts it if needed, §4.12). D2 confirms it can be felt through a pocket [device].
- **Content tap.** It opens focus mode, which is an activity, so it needs an unlock. That is correct.
- **Repeated reps taps.** Each processed tap re-renders the label (7 → 6). Values are absolute, so two taps
  on the same rendering send 7 twice; the second changes nothing.

### 4.8 Mock-ups

**Status bar** (Hebrew system: the clock is on the right; notification icons sit next to it)

```
LIVE    REST    ( ⧗ 1:23 ) 12:04            87% ✦ ▾
LIVE    GO      ( ▶ סט 3 ) 12:06            87% ✦ ▾
CLASSIC REST        ♫ ⧗ 12:04               87% ✦ ▾     hourglass icon; DEFAULT shows icons
CLASSIC GO          ♫ ▶ 12:06               87% ✦ ▾     play icon
today (LOW)         ♫ ▮ 12:04               87% ✦ ▾     the brand barbell icon in every state (E5)
```

**CLASSIC collapsed, 411 dp** (app icon `◉` at the start edge, chevron `⌄` at the end edge)

```
REST (sky blue)
┌──────────────────────────────────────────────────┐
│ ⌄  ( ▶ סט 3 )   80 ק״ג × 8 · סט 3/4     1:23   ◉ │
│                 סט 2 נרשם · 8 חזרות              │
└──────────────────────────────────────────────────┘
In set (3.0.1; neutral, the hero is the set clock counting up)
┌──────────────────────────────────────────────────┐
│ ⌄  ( ✓ סט 3 )   בסט 3/4                 0:41   ◉ │
│                 80 ק״ג × 8                       │
└──────────────────────────────────────────────────┘
GO (green; the hero is the load, 80 at the start side)
┌▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓┐
│ ⌄  ( ▶ סט 3 )   עכשיו: סט 3/4           80×8   ◉ │
│                 0:42 מאז סוף המנוחה              │  0:42 is a ticking chronometer
└▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓┘
REST · next exercise
┌──────────────────────────────────────────────────┐
│ ⌄  ( ▶ סט 1 )   פרפר הפוך בפולי         1:58   ◉ │
│                 גובה פולי 14 · מושב 3            │
└──────────────────────────────────────────────────┘
GO · intro, the longest name
┌▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓┐
│ ⌄  ( ▶ סט 1 )   הרחקת כתפיים לצדדים בשנ…  5×12 ◉ │
│                 סט 1/4                           │
└▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓┘
```

**CLASSIC collapsed, 360 dp**

```
┌──────────────────────────────────────────┐
│ ⌄ ( ▶ סט 3 )  80 ק״ג × 8 · סט…  1:23   ◉ │
│               סט 2 נרשם · 8 חז…          │
└──────────────────────────────────────────┘
┌▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓┐
│ ⌄ ( ▶ סט 3 )  עכשיו: סט 3/4   22.5×12  ◉ │  7-glyph load at 18 dp
│               0:42 מאז סוף ה…            │
└▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓┘
```

**CLASSIC expanded, REST**

```
┌─────────────────────────────────────────────────┐
│ ⧗ Spotter · תרגיל 3/8 · 11/32 סטים           ⌃  │  system header (no time)
│                                         1:23    │  44 dp
│                        הבא: סט 3/4 · 80 ק״ג × 8 │  16 sp bold
│     נרשמו 8 חזרות · לחיצת חזה במוט על ספסל שטוח │  14 sp
│  [סט 2: רק 7]      [עוד 30 שנ׳]    [▶ התחלת סט 3] │  system action row
└─────────────────────────────────────────────────┘
```

**CLASSIC expanded, GO** (green)

```
┌─────────────────────────────────────────────────┐
│ ▶ Spotter · תרגיל 3/8 · 11/32 סטים           ⌃  │
│                                         80×8    │  44 dp, the load
│                      עכשיו: סט 3/4 · 80 ק״ג × 8 │
│   0:42 מאז סוף המנוחה · לחיצת חזה במוט על ספ…   │
│  [עוד 30 שנ׳]                    [▶ התחלת סט 3] │
└─────────────────────────────────────────────────┘
```

**CLASSIC expanded, in set** (3.0.1; neutral)

```
┌─────────────────────────────────────────────────┐
│ ◷ Spotter · תרגיל 3/8 · 11/32 סטים           ⌃  │  stopwatch icon
│                                         0:41    │  44 dp, the set clock counting up
│                            בסט 3/4 · 80 ק״ג × 8 │
│       הסט התחיל · לחיצת חזה במוט על ספסל שטוח   │
│                [✓ רק 7 חזרות]     [✓ סט 3 בוצע] │
└─────────────────────────────────────────────────┘
```

**LIVE, REST** (expanded and uncollapsible [verified]; opt-in)

```
┌─────────────────────────────────────────────────┐
│ ⧗ Spotter · תרגיל 3/8 · 11/32 סטים · 1:23       │  header: icon, subtext, countdown
│                       הבא: סט 3/4 · 80 ק״ג × 8   │  title
│   נרשמו 8 חזרות · לחיצת חזה במוט על ספסל ש…     │  text
│ ──────────────────⧗━━━━━━━━━━━━━━━━━━━━━━━━━━━━ │  bar fills from the start (right) with time
│  [סט 2: רק 7]      [עוד 30 שנ׳]    [▶ התחלת סט 3] │
└─────────────────────────────────────────────────┘
```

**LIVE, GO**

```
┌─────────────────────────────────────────────────┐
│ ▶ Spotter · תרגיל 3/8 · 11/32 סטים · 0:42       │  header counts up since the rest ended
│                     עכשיו: סט 3/4 · 80 ק״ג × 8   │
│    המנוחה נגמרה · לחיצת חזה במוט על ספסל שטוח   │
│ ▶━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ │  full, green
│  [עוד 30 שנ׳]                    [▶ התחלת סט 3] │
└─────────────────────────────────────────────────┘
```

**Lock screen, CLASSIC, with music** (the media player always sits on top)

```
            12:04
      יום רביעי, 9 בדצמבר
┌─────────────────────────────────────────────────┐
│ ♫ Spotify · Song name                  ⏮  ⏸  ⏭  │
└─────────────────────────────────────────────────┘
┌─────────────────────────────────────────────────┐
│ ⌄  ( ▶ סט 3 )   80 ק״ג × 8 · סט 3/4    1:23   ◉ │  sky blue, collapsed: the pill is one tap
│                 סט 2 נרשם · 8 חזרות             │  +30 and reps: drag the row down first
└─────────────────────────────────────────────────┘
```

**Rest-over alert** (heads-up when unlocked; a collapsed row on the lock screen; 15 s)

```
┌─────────────────────────────────────────────────┐
│ ▶ Spotter · עכשיו                               │
│                     עכשיו: סט 3/4 · 80 ק״ג × 8   │
│    המנוחה נגמרה · לחיצת חזה במוט על ספסל שטוח   │
│                                  [עוד 30 שנ׳]   │
└─────────────────────────────────────────────────┘
```

**DONE** and **SAVED**

```
┌─────────────────────────────────────────────────┐
│ ✓ Spotter                                       │
│            האימון הושלם · 32 סטים · 2 שיאים      │
│                    אימון שלישי השבוע · 58 דק׳    │
│                 [↶ ביטול סט אחרון]    [שמירה]   │
└─────────────────────────────────────────────────┘
┌─────────────────────────────────────────────────┐
│ ✓ Spotter                                       │
│             האימון נשמר · 32 סטים · 2 שיאים      │
│                       דירוג המאמץ בפתיחה הבאה    │
└─────────────────────────────────────────────────┘
```

**Samsung Now Bar, if LIVE is chosen and promoted** (layout [reported]; checked in D6)

```
lock screen bottom:   ( ♫ Song name  ⏸ )  ( ⧗ Spotter 1:23 )     ← swipe between; tap to expand
```

### 4.9 Lock screen, public version and always-on display

- **The rest's count on the lock screen.** The lock screen shows the same card, so it shows the same count:
  down or up as the owner chose (D57), and "+00:26" past the end (D63).
- **Visibility.** `VISIBILITY_PUBLIC` on the notification and on the channel makes the full card, with its
  actions, the public version. There is no separate `setPublicVersion`: workout content is not sensitive.
  The owner can still hide the channel from the lock screen per channel [verified].
- **Why it shows now.** The channel is DEFAULT, so the card is not a silent notification. Today, at LOW, it
  is filed as silent and the lock screen hides it (E1, E2). The pipeline asserts a lock-screen row for 7401
  in every live state (AC-N2).
- **What is one tap on the lock screen.**
  - CLASSIC: the collapsed row has no action row (E13), so only the pill is one tap. `+30`, the reps
    correction and the weight steps need the row dragged down to expand it, then a tap.
  - LIVE: promoted cards are expanded, so all actions show.
  - Whether a collapsed-view pill fires on a secure keyguard without an unlock is checked in s13 (with a PIN)
    and D2, with the compact-actions fallback ready (§4.4).
- **One UI lock-screen style.** With "icons only", the card is an icon until the shade is pulled down (D14,
  the tip in §4.5).
- **Always-on display.** No special work. The per-state small icon is the signal (hourglass or play), and
  nothing animates. Whether Pixel or One UI always-on displays show the chip or a Live Update is [device]
  (D7).

### 4.10 The rest-end alert (7302)

**Routes** (`WorkoutSession.alertRoute`, unchanged; exactly one signal per rest end):

| Route | When | Phone | Watch |
|---|---|---|---|
| LOUD | Spotter hidden and the watch app not open | 7302 on the rest-done channel for the owner's mode (sound / alarm / vibrate / silent); heads-up on HIGH | the Garmin mirrors 7302: 1 buzz [device] |
| QUIET | Spotter on screen | 7302 on `forma_workout_rest_quiet` (silent); the app plays the cue | none |
| NONE | the watch app is open (**the v3 default**) | **no 7302 and no sound from the speaker.** With `earbudChime` on (default) and a Bluetooth or wired headset as an output, native plays the short `rest_done` chime: `AudioAttributes.USAGE_ASSISTANCE_SONIFICATION`, focus `AUDIOFOCUS_GAIN_TRANSIENT_MAY_DUCK`, no notification. The music ducks for a moment | the watch app buzzes once, from its own countdown |

So on route NONE the owner gets one wrist buzz and, with earbuds in, one chime: P5's "one sound and one
buzz". Without earbuds the phone is silent on purpose: a speaker chime in a gym is noise for everyone else.

**Content:**

| Field | he | en |
|---|---|---|
| small icon | play (`ic_stat_go`) | |
| title | עכשיו: סט 3/4 · 80 ק״ג × 8 | Now: set 3/4 · 80 kg × 8 |
| text | המנוחה נגמרה · לחיצת חזה במוט על ספסל שטוח | Rest over · Barbell Bench Press |
| next exercise | title "עכשיו: פרפר הפוך בפולי"; text "15 ק״ג × 12 · גובה פולי 14 · מושב 3" | "Now: Cable Reverse Fly"; "15 kg × 12 · …" |
| action | עוד 30 שנ׳ | +30 s |
| flags | `CATEGORY_ALARM`, `VISIBILITY_PUBLIC`, colour `ws_go`, `setTimeoutAfter(15 s)` (`ALERT_TIMEOUT_MS`, was 5 min), `setAutoCancel(true)`, content intent = `REQ_ALERT_DISMISS` broadcast, not local-only (it should reach the watch), **no bidi control characters** in any field (B6); the memo is dropped from the alert if it holds a sign or a Latin letter | |

**Behaviour:**
- **Why it is short.** At GO the alert sits above the card on the lock screen, repeats its title and shows no
  button (E13). It exists to make the sound, the vibration and the Garmin mirror. 15 s covers all three, and
  then the GO card, with `▶ התחלת סט 3` (the pill `▶ סט 3`, 3.0.1), is the first row. It is also cancelled
  on `ACTION_USER_PRESENT` once it has sounded (the owner unlocked: the card is in view).
- **Its body tap** is a broadcast that only dismisses it. Whether a lock screen still asks for an unlock
  before a content tap is [device] (D5); swiping it away never does.
- **Actions.** Only `+30 s`, the same one the GO card offers once late. At the moment the alert fires, the
  only decision is "more rest". The start comes from the card (3.0.1: `▶ התחלת סט 3`, which also cancels the
  alert), and the log 30–90 s later, when the alert has timed out and the card is the surface.
- **Cancelling.** The alert is cancelled on any LOG or start (3.0.1), on `+30 s` (which re-arms the exact alarm), on undo, on
  USER_PRESENT, and at session end.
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
- **Android 16 auto-grouping.** Android 16 auto-groups notifications without a summary, without children,
  or with few children [verified]; the system also groups 4 or more ungrouped notifications from one app
  [verified]. Spotter sets **no** group key and adds no summary-less groups (they are exactly what gets
  auto-grouped). AC-N9 asserts on API 36 that the alert still heads up and that 7302 and 7401 each still have
  a lock-screen row, grouped or not. If either fails, `NATIVE_REST_CUE` is switched on, which makes the
  signal independent of how the alert is grouped.

### 4.11 Update cadence: `repostCard()` and the rate limit

**Two render paths in `WorkoutSession`:**
- `refreshLocked()` (exists): every output for a **state change**. It bumps `rv`, arms alarms, updates the
  MediaSession and sends a `state` to the watch.
- `repostCard()` **new**: builds and posts **only 7401** from the current frame, honouring `K_DISMISSED`. It
  never touches `rv`, alarms, media or `GarminLink`. Every periodic re-post goes through it, so the watch
  link keeps V3 §5.1's "one message in flight" and the watch's rv-based duplicate handling (`Session.mc`
  `UNDO_SAME_RV_MS`, `GarminLink` `DEDUPE_MS`).

| Trigger | Path | Notes |
|---|---|---|
| state change (LOG, start, undo, reps, ±rest, skip, jump, hold edges, `next`) | `refreshLocked` | at most 1 per user action |
| `restEndsAt` (exact alarm, `REQ_ALARM` 7430) | `refreshLocked` | REST → GO, plus the 7302 route |
| `ACTION_SCREEN_ON`, `ACTION_USER_PRESENT` | `repostCard` | a receiver the service registers |
| LIVE progress | `repostCard` every 5 s while `PowerManager.isInteractive()` | stops when the screen is off |
| HR (phase 2b) | LIVE: with the 5 s tick; CLASSIC: only with the triggers above | "♥ 128" in the subtext |
| CLASSIC | nothing periodic | re-inflating RemoteViews under the thumb while the shade is open risks missed taps; the chronometers tick by themselves |

- Updates are posted with `setOnlyAlertOnce(true)`, so none of them sounds.
- At most 12 posts a minute, far below the platform's update rate limit [verified].

### 4.12 Process death, the foreground service and DONE

**FGS facts** (so nobody "fixes" the service type later):

| Fact | Source |
|---|---|
| The service type is `specialUse` (manifest). Only `dataSync` and `mediaProcessing` have the 6 h per 24 h timeout on Android 15+, and `shortService` has its own limit; `specialUse` has none. Do not change the type to `dataSync` or `health` | [verified] fgs/timeout |
| Android 16's behaviour changes for all apps add no foreground-service restriction (the only FGS-related change is the job quota for jobs running alongside a service) | [verified] 16/behavior-changes-all |
| From Android 14 users can dismiss foreground-service notifications, except while the phone is locked and under "Clear all" | [verified] 14/behavior-changes-all |
| A foreground service may start from the background after a notification press, or from an exact alarm that completes a user-requested action; not from an inexact alarm, a watch message or a media button | [verified] fgs/restrictions-bg-start |

**Starts.**
- **From a notification press.** A press on any action or pill reaches `WorkoutSessionReceiver`. If the
  service is not running, it is started with `startForegroundService`. This is the user-interaction
  exemption.
- **From the exact alarm** at `restEndsAt` (`setExactAndAllowWhileIdle`). Exact alarms that complete a
  user-requested action are exempt.
- **Never** from a watch or media command. Those arrive only while the process is alive, which the running
  service already guarantees.
- **The Play build** falls back to the inexact `setAndAllowWhileIdle` when exact alarms are not allowed. That
  loses the exemption, so `startForegroundService` is expected to throw
  `ForegroundServiceStartNotAllowedException` there. Then the card is posted as a plain notification on the
  same channel (not colourised; the painted content keeps the state colour), and the start is retried on the
  next user action.
- **The rendering** (LIVE or CLASSIC) is stored per `sessionId`, so a recovered card looks the same as before.
- **Gates.** `WorkoutSessionService.start` and `WorkoutSession.currentNotification()` return early when the
  session is SAVED (below). Otherwise `refreshLocked()` (app visible) or `onStartCommand()` would bring the
  service back with the old card.

**DONE keeps the service.** At DONE:
- the card is the DONE card of §4.6, still the foreground-service notification, so the process stays alive
  for the watch's BACK undo, the watch's recording handshake, and the owner's undo;
- the card has no timeout.

**The native save** (`WorkoutSession.nativeSave()`), triggered by any of: the card's `[שמירה]`; the card
being dismissed (`REQ_DONE_DISMISSED`); 10 minutes in DONE with no press and the app not visible
(`DONE_AUTOSAVE_MS`); or the stale alarm (`STALE_SESSION_MS`, 3 h untouched, any phase). 3.0.1: the last
set's "✓ סט N בוצע" re-renders the pill as `[שמירה]` under the finger, so `[שמירה]` within `LOG_GUARD_MS`
(2 s) of the last log does nothing and does not vibrate (the bounce guards of §2.6); a dismissal is not
guarded.
1. Mark `K_PENDING_SAVE`. Keep `K_PLAN`, `K_SNAP` and `K_QUEUE`.
2. Send the watch the idle `state` with `ls` = the session and `le: 'save'` (V3 §5.2), so the watch saves its
   recording (V3 §7.1). With no set logged at all, `le: 'discard'` instead.
3. Wait for `rec saved` (or `failed` / `discarded`) or 2 minutes, then `stopForeground(STOP_FOREGROUND_DETACH)`
   and post the SAVED card.
4. The next time the app starts, JS reads the pending session, replays the queue through the reducer, writes
   the sets, finishes the session, and shows the effort chip "כמה קשה היה האימון ביום רביעי?" later (like V3
   row 46). Then it calls `stop('save')`, which clears the prefs and the SAVED card.

**Rule: native never deletes an unacknowledged queue.** `stop()` and the stale path clear `K_PLAN`, `K_SNAP`
and `K_QUEUE` only after JS has acknowledged them (a `start`, `update` or `stop` carrying a `nativeSeq` at or
past the queue's last command). `pressGate`'s stale branch becomes `PRESS_SAVE` (the native save) instead of
`PRESS_END`.

**Pipeline check.** AC-N7 kills the process (`am kill`) during a short rest and lets the real exact alarm
fire. The card must come back with `FLAG_FOREGROUND_SERVICE` and the same style. Today it comes back grey and
Silent (critique part A).

### 4.13 Dismissal

- **Users can dismiss the card** on Android 14+ while unlocked [verified].
- **In REST, GO or WORKING:** the existing `deleteIntent` with `phaseKey` stays. A dismissed card is not
  re-posted within its phase.
- **At the next LOG** (from any surface) it is re-posted, **without a promotion request** even on the LIVE
  path, until Spotter is opened again. This is a deliberate, recorded deviation from "Don't repost Live
  Updates that the user dismissed" [verified]: the owner dismisses a card mid-rest by accident far more often
  than the owner wants no card for the rest of the workout, and a non-promoted card cannot cost Spotter its Live
  Updates permission.
- **In DONE:** a dismissal is the native save (§4.12).
- **The alert still fires** after a dismissal.

### 4.14 Music

- Media controls sit above every notification on Android 11+; Spotter's card sits directly below them.
- Spotter never attaches a MediaSession token or a MediaStyle to the card, so it never competes for the
  media slot.
  - The compact-actions fallback (§4.4) uses `DecoratedMediaCustomViewStyle` **without** a session.
  - `WorkoutMedia`, the opt-in music-button control (`watchMediaControl`), keeps its session without a
    notification.
- In-app cues use WebAudio without exclusive focus. The 7302 sound is a normal notification sound. Whether
  it ducks Spotify is [device] (D5).
- **Music buttons** (opt-in): play/pause in `ready` or `rest` sends `log` with the cursor's set id (one press
  per set, P2); in `working` it sends `finish`. Other buttons are unchanged.

### 4.15 The watch and notifications

- **The card is local-only** (`setLocalOnly(true)`) and alerts once, so card updates are not meant to reach
  the Garmin. Moving 7401 from LOW to DEFAULT may make Garmin Connect forward it; whether Garmin Connect
  honours `localOnly` is [device] (D9). Fallback: turn Spotter off in Garmin Connect's app notification list
  (reportedly per app, not per channel [reported]); the watch app's own buzz then covers the rest end
  (route NONE).
- **7302 is the only Spotter notification meant to reach the watch**, and only on the LOUD route. Its single
  action is plain text ("עוד 30 שנ׳" / "+30 s"), with no ✓ or bidi controls, so the Garmin renders it
  cleanly.
- **With the watch app open**, the watch shows §2.8's screens and the phone sends no 7302.

### 4.16 The live activity (7404)

**Start sheet.** When Health Connect import is on for the activity's type (V3 §6), the Start-activity sheet
defaults to **"רק בשעון · ייבוא אוטומטי"** / **"Watch only · imported automatically"**: Spotter's watch app
records only strength and stretching, so the owner records tennis and runs in Garmin's own apps, and a phone
stopwatch would duplicate them and later raise a merge prompt. "גם בטלפון" / "Also on the phone" starts the
card below.

**Source of truth.** Dexie holds the live activity (`startedAt`, pauses), as V3 §6.5 says. The native prefs
(`{sid, type, label, startedAt, pausedAt, pausedMs, checkAt}`) are a cache that JS overwrites on every change
through `src/native/liveActivity.ts`. A pause or resume pressed on the card is applied to the cache at once,
queued with `source: 'notification'`, and reconciled into Dexie by JS on resume. On a backup restore that
removes the live activity (`DataSection` `importRemovesLive`), and when the activity is deleted, JS calls
`stop(sid)`, which cancels 7404 and the 7405 alarm.

**Card.** No foreground service, as V3 §6.5 decided: the chronometer ticks by itself. `CATEGORY_WORKOUT`,
ongoing, `setLocalOnly(true)`, `VISIBILITY_PUBLIC`, channel `forma_live_activity`. It uses the same CLASSIC
collapsed layout as the session (hero, two lines, one pill), so pausing at a traffic light is wake + one tap.
Promotion is requested only on the LIVE path and only when no lifting session is live (§2.10).

| State | Icon | Hero | Title he / en | Text he / en | Pill | Actions he / en |
|---|---|---|---|---|---|---|
| RUNNING | activity glyph (`ic_stat_act_tennis` / `_run` / `_treadmill` / `_jumprope` / `_other`) | elapsed active time, count-up chronometer (`base` = now − activeMs) | טניס · זוגות / Tennis · Doubles; ריצה / Run; הליכון · ריצה / Treadmill · Run | התחלה 18:05 / Started 18:05; phase 2b adds " · ♥ 138" | השהיה / Pause | השהיה · סיום / Pause · End |
| PAUSED | `ic_stat_pause` | frozen "42:10" | טניס · בהשהיה / Tennis · Paused | זמן פעיל 42:10 / Active 42:10 | המשך / Resume | המשך · סיום / Resume · End |

- **End** opens the End form, which is an activity, so it needs an unlock. The form is prefilled: end time
  = now, with chips "עכשיו" / "Now", "לפני 10 דק׳" / "10 min ago", "לפני 20 דק׳" / "20 min ago", "לפני 30 דק׳"
  / "30 min ago" (APP lane: the activities form). Pause and Resume are broadcasts (request codes 7440–7449).

**"Still going?"** (7405, channel `forma_live_activity_check`, auto-cancel, `setTimeoutAfter(30 min)`):
- It fires from an inexact alarm at `checkAt = startedAt + min(maxMin, max(90 min, 1.5 × the owner's median
  for that type))`. JS computes the median from history (at least 3 past activities of the type; otherwise
  `maxMin` from V3 §6.5: run 360, treadmill 180, tennis 300, jump rope 90, other 360).
- Title: "הפעילות עדיין נמשכת?" / "Still going?". Text: "טניס · כבר 5 שעות" / "Tennis · 5 h so far" (durations:
  under 2 h in minutes, "95 דק׳"; 2 h "שעתיים"; then "%d שעות").
- Actions: `[המשך] [סיום]` / `[Resume] [End]`.

### 4.17 The rest-timer tool (7301 / 7302)

`RestTimerNotifications` keeps its machine. It joins the session's visual system:

| Item | v3 |
|---|---|
| channel | `forma_rest_countdown_v2` (DEFAULT, silent); the LOW channel is deleted with the `LEGACY_CHANNELS` mechanism (§4.1) |
| rendering | the §4.2 choice. CLASSIC: the collapsed layout of §4.4 (sky blue, countdown hero, pill "עוד 30" / "+30"). LIVE: `NotificationCompat.Builder` with `NotificationCompat.ProgressStyle`, as §4.3 |
| COUNTING | icon `ic_stat_rest`; title "מנוחה · לחיצת חזה במוט על ספסל שטוח" / "Rest · Barbell Bench Press" (just "מנוחה" / "Rest" without an exercise); text "הבא: סט 3 · 80 ק״ג × 8" / "Next: set 3 · 80 kg × 8"; actions `[עוד 30 שנ׳] [פחות 15 שנ׳] [סיום מנוחה]` / `[+30 s] [−15 s] [End rest]`, the same words as the session and the RestDock. 3.2.0 (D63): the owner's rest display comes as `restDisplay` (the `rd` bits) with every push; the hero counts down or up (`endsAt − totalSec`), and the expanded card shows "/ 01:30" under it. At OVER the countdown closes as before: the classic view's dock counts the overtime in the app |
| PAUSED | icon `ic_stat_pause`; frozen short critical text (as today); actions `[המשך] [סיום מנוחה]` / `[Resume] [End rest]` |
| OVER | 7302 alert: title "המנוחה נגמרה" / "Rest over"; text "סט 3 · לחיצת חזה במוט על ספסל שטוח" / "Set 3 · Barbell Bench Press"; action `[עוד 30 שנ׳]` / `[+30 s]`; icon `ic_stat_go`; timeout 15 s |
| no log action | the classic view has no native mirror, so this card cannot log a set (§3.11) |
| bidi | the E6 bug is fixed by rule B2 (§4.19): no nested isolates; plain "80 ק״ג × 8" |

### 4.18 Small icons and action icons

All status icons are 24 dp vectors, white on transparent, with no text. Tracker icons are 16 dp.

| Resource | Shape | Used for |
|---|---|---|
| `ic_stat_rest` | hourglass | REST, timer COUNTING |
| `ic_stat_go` | play triangle | GO (all variants), alerts |
| `ic_stat_hold` | stopwatch | WORKING (hold) |
| `ic_stat_pause` | two bars | auto-pace pause, timer PAUSED, activity PAUSED |
| `ic_stat_done` | check | DONE, SAVED |
| `ic_stat_act_tennis`, `_run`, `_treadmill`, `_jumprope`, `_other` | sport glyphs | activity RUNNING |
| `ic_track_rest`, `ic_track_go`, `ic_track_hold` | small hourglass, play, stopwatch | ProgressStyle tracker |
| `ic_action_log` | check | log, log fewer, pill (compact actions) |
| `ic_action_resume` (existing) | play triangle | start (3.0.1) |
| `ic_action_more30` | "+30" glyph drawn as a clock with a plus | more |
| `ic_action_undo` | curved arrow | undo last set (DONE; 3.0.1: the REST / GO card has no undo) |
| `ic_action_reps` | "−1" drawn as a minus over a bar | reps |
| `ic_action_weight_down`, `_up` | plate with a down / up chevron | weight steps |
| `ic_stat_forma` (existing) | brand | reminders and fallbacks only |

Every action is built with its own icon. Standard templates show text actions, but the compact-actions
fallback and some watches show only the icons. The Live Update guidance recommends a tracker icon to
visualise state [verified]. The chip always includes the small icon [verified], so the chip itself tells
REST, GO and HOLD apart.

### 4.19 Hebrew bidi rules (binding; tested in `WorkoutBidiTest` and `bidi.test.ts`)

| # | Rule |
|---|---|
| B1 | Paragraph direction follows the plan's locale. Hebrew strings are written in logical order |
| B2 | **No nested isolates**, ever. At most one isolate pair per string (`LRI … PDI` or `FSI … PDI`), and only around a run that would otherwise reorder: a Latin-script fragment inside Hebrew, or user text (B9) |
| B3 | **No signed numbers in Hebrew copy.** Use words: "עוד 30 שנ׳", "פחות 15 שנ׳", "0:42 מאז סוף המנוחה", "3 % יותר". English may use "+30 s", "−15 s" and "+0:42" |
| B4 | Number + unit uses a no-break space: "80 ק״ג", "58 דק׳". "80 ק״ג × 8" needs no isolate |
| B5 | Fractions and times are plain: "3/4", "1:23". Never "3 / 4". A time never follows "לפני" in Hebrew ("לפני 0:42" reads like a clock); use "0:42 מאז …" or "עברו 0:42" |
| B6 | **Action labels and the alert's title, text and action carry no bidi control characters at all.** They reach the Garmin, which reportedly draws them as boxes |
| B7 | **Times** in custom layouts set `android:textDirection="ltr"` and `layoutDirection="ltr"`, so "1:23" never flips. The GO **load** hero ("80×8") uses the paragraph direction, so in Hebrew 80 sits at the start side, matching the app hero. In the app the time hero has `direction: ltr; unicode-bidi: isolate` |
| B8 | Ellipsis safety: a unit test cuts every title and text at each length from 8 to 40 characters and checks that the visual order of the kept part matches its logical order. It runs over **all 44 exercise names** in both locales (including "(65°)", "45°", "EZ", "(משולש)") and a memo set including "שיפוע −15°" and a Latin memo. This catches the E6 class of bug |
| B9 | Memo text is user data. In card text it goes inside one `FSI … PDI` (the one isolate B2 allows), so "שיפוע −15°" keeps its sign before the number. In the alert (B6) the memo is dropped if it contains a sign or a Latin letter, and inserted plain otherwise |
| B10 | **Arrows between numbers.** Hebrew writes a from → to pair as "142 ← 118" (U+2190, in logical order "from ← to"), which displays right to left with the arrow pointing the reading way, and needs no isolate. English writes "142 → 118". Never "→" in Hebrew |

### 4.20 Notification strings

`values/workout_session.xml` (en) and `values-iw/workout_session.xml` (he); 3.2.0 adds `values-fr/workout_session.xml` (fr, left to right, B1–B10 without the Hebrew-only B3 / B10). Expanded strings first, then the
collapsed (`ws_c_*`) strings.

| Key | he | en |
|---|---|---|
| ws_title_rest | הבא: סט %1$s · %2$s | Next: set %1$s · %2$s |
| ws_title_rest_new | הבא: %1$s | Next: %1$s |
| ws_text_rest_new | %1$s · סט %2$s | %1$s · set %2$s |
| ws_text_logged (other) | נרשמו %1$d חזרות · %2$s | %1$d reps logged · %2$s |
| ws_text_logged (one) | נרשמה חזרה אחת · %2$s | 1 rep logged · %2$s |
| ws_text_logged_time | נרשם %1$s · %2$s | %1$s logged · %2$s |
| ws_text_pr | שיא חדש · %1$s · %2$s | New record · %1$s · %2$s |
| ws_text_more_reps (one) | חזרה אחת יותר מהפעם הקודמת · %2$s | One rep more than last time · %2$s |
| ws_text_more_reps (other) | %1$d חזרות יותר מהפעם הקודמת · %2$s | %1$d more reps than last time · %2$s |
| ws_text_more_kg | %1$s ק״ג יותר מהפעם הקודמת · %2$s | %1$s kg more than last time · %2$s |
| ws_title_go | עכשיו: סט %1$s · %2$s | Now: set %1$s · %2$s |
| ws_title_go_last | עכשיו: סט אחרון %1$s · %2$s | Now: last set %1$s · %2$s |
| ws_title_go_new | עכשיו: %1$s | Now: %1$s |
| ws_title_in_set (3.0.1) | בסט %1$s · %2$s | In set %1$s · %2$s |
| ws_title_in_set_last (3.0.1) | בסט האחרון %1$s · %2$s | In the last set %1$s · %2$s |
| ws_text_go_late | המנוחה נגמרה · %1$s | Rest over · %1$s |
| ws_text_go_since | מאז סוף המנוחה · %1$s | since the rest ended · %1$s |
| ws_text_go_started_live | הסט התחיל · %1$s | Set started · %1$s |
| ws_text_go_superset | סופרסט · %1$s · בלי מנוחה · %2$s | Superset · %1$s · straight on · %2$s |
| ws_text_go_drop | דרופ סט · בלי מנוחה · %1$s | Drop set · straight on · %1$s |
| ws_text_intro | %1$s · סט %2$s | %1$s · set %2$s |
| ws_title_hold_go | עכשיו: החזקה %1$s · %2$s | Now: hold %1$s · %2$s |
| ws_title_hold_next | הבא: החזקה %1$s · %2$s | Next: hold %1$s · %2$s |
| ws_title_hold | החזקה %1$s · %2$s | Hold %1$s · %2$s |
| ws_text_hold | יעד %1$s | Target %1$s |
| ws_text_next_side | הבא: %1$s | Next: %1$s |
| ws_title_done | האימון הושלם · %1$d סטים | Workout complete · %1$d sets |
| ws_title_done_pr1 | האימון הושלם · %1$d סטים · שיא חדש | Workout complete · %1$d sets · 1 record |
| ws_title_done_prn | האימון הושלם · %1$d סטים · %2$d שיאים | Workout complete · %1$d sets · %2$d records |
| ws_title_done_skips | האימון נגמר · %1$d מתוך %2$d סטים | Workout over · %1$d of %2$d sets |
| ws_text_done_week | אימון %1$s השבוע · %2$s דק׳ | Workout %1$s this week · %2$s min |
| ws_text_done_week_n | אימון מספר %1$d השבוע · %2$s דק׳ | Workout %1$d this week · %2$s min |
| ws_big_done | הקשה לשמירה ולדירוג המאמץ | Tap to save and rate the effort |
| ws_title_saved | האימון נשמר · %1$s | Workout saved · %1$s |
| ws_text_saved | דירוג המאמץ בפתיחה הבאה | Rate the effort next time Spotter opens |
| ws_sub_progress | תרגיל %1$s · %2$s סטים | Exercise %1$s · %2$s sets |
| ws_sub_hr | ♥ %1$d · %2$s | ♥ %1$d · %2$s |
| ws_sub_norec | השעון לא מקליט · %1$s | Watch not recording · %1$s |
| ws_c_rest_title | %1$s · סט %2$s | %1$s · set %2$s |
| ws_c_logged | סט %1$d נרשם · %2$d חזרות | Set %1$d logged · %2$d reps |
| ws_c_logged_pr | סט %1$d נרשם · שיא חדש | Set %1$d logged · new record |
| ws_c_logged_more (one) | סט %1$d נרשם · חזרה אחת יותר | Set %1$d logged · 1 more rep |
| ws_c_logged_more (other) | סט %1$d נרשם · %2$d חזרות יותר | Set %1$d logged · %2$d more reps |
| ws_c_logged_kg | סט %1$d נרשם · %2$s ק״ג יותר | Set %1$d logged · %2$s kg more |
| ws_c_norec | השעון לא מקליט | Watch not recording |
| ws_c_go_title | עכשיו: סט %1$s | Now: set %1$s |
| ws_c_in_set (3.0.1) | בסט %1$s | In set %1$s |
| ws_c_go_since | מאז סוף המנוחה | since the rest ended |
| ws_c_superset | סופרסט · בלי מנוחה | Superset · straight on |
| ws_c_drop | דרופ סט · בלי מנוחה | Drop set · straight on |
| ws_c_set | סט %1$s | Set %1$s |
| ws_pill_start (3.0.1) | ▶ סט %1$d | ▶ Set %1$d |
| ws_pill_log | ✓ סט %1$d | ✓ Set %1$d |
| ws_pill_hold_start | ▶ החזקה %1$d | ▶ Hold %1$d |
| ws_pill_hold_end | ■ סיום | ■ End |
| ws_label_hold | החזקה | Hold |
| ws_chip_go | סט %1$d | Set %1$d |
| ws_chip_hold | החזקה %1$d | Hold %1$d |
| ws_action_start_set (3.0.1) | ▶ התחלת סט %1$d | ▶ Start set %1$d |
| ws_action_log | ✓ סט %1$d בוצע | ✓ Set %1$d done |
| ws_action_log_fewer (other) | ✓ רק %1$d חזרות | ✓ Only %1$d reps |
| ws_action_log_fewer (one) | ✓ רק חזרה אחת | ✓ Only 1 rep |
| ws_action_reps | סט %1$d: רק %2$d | Set %1$d: only %2$d |
| ws_action_weight | %1$s ק״ג | %1$s kg |
| ws_action_more | עוד 30 שנ׳ | +30 s |
| ws_action_hold_start | ▶ החזקה %1$d | ▶ Hold %1$d |
| ws_action_hold_end | ■ סיום החזקה | ■ End hold |
| ws_action_pause | השהיה | Pause |
| ws_action_resume | המשך | Resume |
| ws_action_skip | דילוג | Skip |
| ws_action_save | שמירה | Save |
| ws_action_undo_last | ↶ ביטול סט אחרון | ↶ Undo last set |
| ws_alert_title | (= ws_title_go / ws_title_go_new) | |
| ws_alert_text | המנוחה נגמרה · %1$s | Rest over · %1$s |
| ws_ch_session | אימון פעיל | Active workout |
| ws_ch_session_desc | הכרטיס של האימון: מנוחה, הסט הבא וכפתורים. בלי צליל. | The workout card: rest, next set and buttons. No sound. |
| rt_title | מנוחה · %1$s | Rest · %1$s |
| rt_title_plain | מנוחה | Rest |
| rt_text | הבא: סט %1$s · %2$s | Next: set %1$s · %2$s |
| rt_over_title | המנוחה נגמרה | Rest over |
| rt_over_text | סט %1$s · %2$s | Set %1$s · %2$s |
| rt_action_more | עוד 30 שנ׳ | +30 s |
| rt_action_less | פחות 15 שנ׳ | −15 s |
| rt_action_end | סיום מנוחה | End rest |
| rt_pill_more | עוד 30 | +30 |
| rt_ch_countdown | טיימר מנוחה | Rest timer |
| la_title_paused | %1$s · בהשהיה | %1$s · Paused |
| la_text_started | התחלה %1$s | Started %1$s |
| la_text_active | זמן פעיל %1$s | Active %1$s |
| la_pill_pause | השהיה | Pause |
| la_pill_resume | המשך | Resume |
| la_action_end | סיום | End |
| la_check_title | הפעילות עדיין נמשכת? | Still going? |
| la_check_text | %1$s · כבר %2$s | %1$s · %2$s so far |
| la_dur_min | %1$d דק׳ | %1$d min |
| la_dur_2h | שעתיים | 2 h |
| la_dur_h | %1$d שעות | %1$d h |
| la_ch | פעילות חיה | Live activity |
| la_ch_check | בדיקת פעילות | Activity check |

Strings that name an exercise end with it (`%…$s` last), except the hold title, whose fact ("החזקה 2/3")
still comes first. Where a memo exists, `ws_text_rest_new`, `ws_text_intro` and the alert text append
` · {memo}` per B9.

### 4.21 Settings rows

These go in Settings (owner: Settings / APP), on the group page named in Notes (3.2.0, D59). The keys are in `core/types` (§6.2).

| Row he / en | Values he / en | Notes |
|---|---|---|
| סגנון ההתראה / Notification style | אוטומטי / Automatic · כרטיס צבעוני / Colour card · עדכון חי / Live Update | "טיימר מנוחה" › "התראות". `notificationStyle: 'auto' \| 'card' \| 'live'`. The subtitle says what auto chose: "כרטיס צבעוני" / "Colour card" or "עדכון חי". "עדכון חי" shows only on Android 16+, with the badge "ניסיוני" / "Experimental" while `AUTO_LIVE_VERIFIED` is false |
| עדכונים חיים / Live Updates | פועל / On · כבוי · הקשה להפעלה / Off · Tap to turn on · לא זמין בטלפון הזה / Not available on this phone | "טיימר מנוחה" › "התראות". Android 16+, shown when the style is `live` or auto has chosen LIVE. "On" when `liveCard === 'promoted'`; "Off" when `promoted === 'denied'` (deep link, §4.2); "Not available" when `promoted === 'unsupported'` or the flag check failed, with the subtitle "הטלפון מציג כרטיס צבעוני במקום" / "This phone shows the colour card instead" |
| מסך דולק בזמן אימון / Screen on during a workout | חכם / Smart ("דולק בזמן החזקות ועריכה" / "On during holds and edits") · תמיד / Always · כבוי / Off | "אימון" (3.2.0; it was in the rest-timer group). `screenAwake` |
| צליל בסוף מנוחה באוזניות / Rest-end chime in earbuds | פועל / On · כבוי / Off | "טיימר מנוחה" › "סוף המנוחה". `earbudChime`, default on. Subtitle: "כשהשעון פתוח והטלפון שקט" / "When the watch app is open and the phone is silent" |
| ספירת מנוחה עולה / Count the rest up | פועל / On · כבוי / Off | 3.2.0 (D57), group "טיימר מנוחה" › "תצוגת הספירה". `restCountUp`, default off. Subtitle: "מ‑0:00 ומעלה, במקום הזמן שנשאר"; the group's footer says the ring always shows the time left. The watch follows it (`rd`); the phone's screens draw it through `RestCount` (§3.18, D64) |
| הצגת אורך המנוחה / Show the rest's length | פועל / On · כבוי / Off | 3.2.0 (D57), group "טיימר מנוחה" › "תצוגת הספירה". `restShowTotal`, default off. Subtitle: "בקטן, ליד הספירה או מתחתיה". The group's title line shows "לדוגמה" and the count as both switches make it (1:22, 0:38, 1:22 / 2:00) |
| ספירת חזרות / Count reps | פועל / On · כבוי / Off | 3.2.0 (D71), group "שעון ושליטה" › "בשעון", after the watch fields. `watchRepCount`, default off. Subtitle: "השעון סופר את החזרות בכל סט לפי תנועת היד ורושם את המספר. במנוחה מתקנים אותו בכפתורי UP ו‑DOWN. סטים שבהם הידיים לא זזות, כמו מכונות רגליים ומתח, לא נספרים." |
| שדות בשעון / Watch fields | the fields that are on, joined " · " | 3.2.0 (D56), group "שעון ושליטה" › "בשעון". `watchFields`, default השעה · מספר הסט · דופק · נקודת סנכרון. Opens a sheet: a small preview of the watch during a set, "השורה העליונה, לפי הסדר" (a switch and up / down for each field that is on), "במקום קבוע" (השעה, אזור דופק, נקודת סנכרון), "חזרה לברירת המחדל" |

---

## 5. Acceptance criteria

### 5.1 Unit tests

| Id | Test | Lane |
|---|---|---|
| AC-U1 | `machine.test.ts`, LOG: logs with `startedAt` per §2.7, starts the next rest, makes exactly one undo entry; LOG within 2 s is a no-op; LOG in ready works the same; LOG on a timed set equals TAP; **a LOG with the previous set's id 6 s later is a no-op**; `reps` overrides; **correct the logged reps in rest to 7, then LOG: the next set logs its planned 8**; **SET_NEXT in rest: the logged set is unchanged and the next LOG logs the override**; skip and jump in rest drop `next`; TAP from rest uses `goValues`; the existing TAP snapshots still pass; **3.0.1:** from the card or the app (`source` `notification` / `app`) a LOG or a TAP end 2 999 ms after the set's start and a TAP start 1 999 ms after a LOG are no-ops, and both act at 3 000 / 2 000 ms; the watch and the music buttons are exempt; a TAP naming another set is a no-op | APP |
| AC-U2 | Undo after LOG with the old rest still running restores REST with the **same** `restEndsAt`; with the old rest over, GO · late with no `startRest`. `UNDO {id}` with a wrong id, or within 2 s of its LOG, is a no-op | APP |
| AC-U3 | `liveView.test.ts`: every row of §2.2 from `__fixtures__/liveView.json`, at least 40 cases: `restEndsAt ± 1 ms`; last 10 at 10 000 / 10 001 ms; **a 0 s rest at +0 ms, +1 s and +60 s (GO · superset, never late; GO · drop for a drop set)**; intro from ready and from a rest; next exercise; WORKING on a reps set (GO · started); `justLogged` at 1 999 / 2 000 ms (3.0.1: no undo window); paused; done. **3.0.1:** the `presses` cases replay card, watch and music presses: start, then done 3.5 s later, logs one set; a bounce 300 ms after either half does nothing; the 3 s set guard and the 2 s start guard at their edges; a start naming another set; the watch's one-press START, its LAP and the music button exempt; a superset; a hold | APP |
| AC-U4 | `WorkoutLiveViewTest.java` reads the same JSON and gets the same results, for `cases` and for `presses` (replayed through `WorkoutMirror.press`) | NATIVE |
| AC-U5 | `WorkoutMirrorTest`: parity with AC-U1/U2 on shared cases: `log {id, r}`, `next`, `reps {id}`, `adjustRest {id}`, `undo {id}`, both guards; 3.0.1: `start {id}` and `log {id}` from the card under the 3 s set guard and the 2 s start guard, the watch exempt (`WorkoutMirrorTest`, `WorkoutCycleCardTest`) | NATIVE |
| AC-U6 | `plausibility.test.ts`: 725 vs 70 → suggest 72.5; 7.5 vs 70 → 75; 100 vs 70 → suspect; 90 vs 70 → fine; **a 40 kg warm-up, then 80 on the first working set (planned 80) → fine; warm-up 400 planned 40 → suspect; drop 80 → 35 fine; drop 80 → 350 suspect; drop 80 → 3.5 suspect; the reference skips warm-up and drop sets**; 52 reps vs 8–12 → suspect; 15 vs 8–12 → fine | APP |
| AC-U7 | `heroFontPx`: "102.5 × 12" fits 328 px; "8 × 80" hits the 112 px cap. Java `collapsedHeroDp`: 4 glyphs → 26, 6 → 22, 7 → 18 | APP + NATIVE |
| AC-U8 | `WorkoutBidiTest` and `bidi.test.ts`: B2, B3, B5, B6, B8, B9 and B10 for every string in §4.20 and §3.10, in both locales, over all 44 names and the memo set | NATIVE + APP |
| AC-U9 | `WorkoutWatchTest`: `ot`, `mm` (REST · next exercise and GO · intro; cut at 24 characters on a word boundary), `pr`, `nr`, `gn` and `sk` in every non-idle state; `log` and `nreps` parsed with `sk` → set id; a v2 `start` still maps to `TAP` | NATIVE |
| AC-U10 | `GarminLinkTest`: the 1.5 s same-command dedupe (`DEDUPE_MS`), moved here from the mirror test | NATIVE |
| AC-U11 | `notificationIds.test.ts` passes with 7404, 7405 and 7432–7452 | APP |
| AC-U12 | `WorkoutSessionTest`: ten `repostCard()` ticks send no Garmin message, leave `rv` unchanged, arm no alarm and touch no media | NATIVE |
| AC-U13 | `WorkoutSessionTest`: the stale path and every native-save trigger keep plan, snapshot and queue; only a JS acknowledgement clears them; `pressGate` stale → `PRESS_SAVE`; 3.0.1: `[שמירה]` within 2 s of the last log saves nothing (the save guard of §2.6) | NATIVE |
| AC-U14 | `controller.test.ts`: Replace then undo restores the original exercise id for the unlogged sets; Later then undo restores the order; the undo button picks the newest of the two stacks | APP |
| AC-U15 | Watch `ButtonMap.cmd(button, phase, countdownOver, ot, au)` (D38 dropped `sd`) as a pure Monkey C function with `(:test)` cases for every cell of §2.8, including START and LAP as start, then done, and the LAP rhythm. If the CI SDK cannot run Monkey C tests, D13 covers it | NATIVE (watch) |

### 5.2 Emulator pipeline (`notification-shots.yml` + `NotificationShotsTest.java`)

**States.** Existing ones are renamed where their meaning changed. Every state runs in he and en, dark and
light, unless noted.

| State | Setup | Asserted in `info_*.txt` and the shots |
|---|---|---|
| s01_hold (was working) | timed hold, WORKING | icon `ic_stat_hold`; `■ סיום החזקה`; chronometer counting down; pill "■ סיום" |
| s02_first (was ready) | first set, memo | GO · intro: title "עכשיו: לחיצת חזה במוט על ספסל שטוח"; text contains the memo; actions ▶ התחלת סט 1 and two weight steps, no ✓ before the set is under way (3.0.1) |
| s03_rest | REST | **channel `forma_workout_session_v2`, importance 3, not in the Silent section, status-bar icon `ic_stat_rest`, lock row for 7401 present**; the three §4.20 action labels; collapsed hero is a chronometer; pill "▶ סט 3" and first action "▶ התחלת סט 3", no ✓ and no undo (3.0.1) |
| s04_restNextExercise | REST · next exercise | title "הבא: פרפר הפוך בפולי"; text with the memo; two actions (no reps action) |
| s05_restWithMusic | REST + media | 7401 is directly under the media player in the shade and on the lock screen |
| s06_restOver | the alarm fires | 7302 heads-up with the single action "עוד 30 שנ׳" and `timeoutAfter` 15 s; 7401 turns GO (green, the load hero, actions ▶ התחלת סט 3 / עוד 30 once late, 3.0.1); lock row for both; after 16 s 7302 is gone |
| s07_done | DONE | 7401 has `FLAG_FOREGROUND_SERVICE`, actions "שמירה" and "↶ ביטול סט אחרון", no `timeoutAfter` of its own, not promoted. The card the app builds has `timeoutAfter` 0; the posted copy may read 3 days on Android 16, the platform's lifetime for every notification posted without one (`NotificationManagerService.fixNotification`, flag `allNotifsNeedTtl`; run 48377454917) |
| s08_timer, s09_timerOver | rest-timer tool | channel `forma_rest_countdown_v2`; no "808" pattern (B8); actions עוד 30 / פחות 15 / סיום מנוחה; OVER alert with one action |
| s10_goLate | rest ended 2 min ago | the GO text line's chronometer counts up; no second 7302; the actions are "▶ התחלת סט 3" and "עוד 30 שנ׳", no ✓ before the start (3.0.1) |
| s11_pr | rest after a record | collapsed text "סט 2 נרשם · שיא חדש"; expanded text starts with "שיא חדש" |
| s12_repsFromShadeRest | press "סט 2: רק 7" with UiAutomator in REST | the next info shows "נרשמו 7 חזרות" and the action now reads "סט 2: רק 6"; set 3's target is unchanged |
| s13_logFromLock | `adb shell locksettings set-pin 1111`; lock; assert `KeyguardManager.isDeviceLocked()`; press the pill (CLASSIC) or the action (LIVE) on the keyguard; 3.5 s later press it again; then, as a control, tap the card's content | the rest began 20 s before, so the start guard is long over and the pill is "▶ סט 3" (3.0.1); after the first press set 3 is under way and nothing is logged; the pill then reads "✓ סט 3", and the second press logs set 3 once (the derived state); `isDeviceLocked()` is still true; after the content tap: the bouncer is shown. Clear the PIN afterwards (`locksettings clear --old 1111`) |
| s14_liveOff (36.1+ only) | open `ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS`, turn the switch off with UiAutomator, return | `liveCard = 'classic'`; 7401 is a colourised custom card; this also tests the deep link |
| s15_cardForced (36.1+ only) | `notificationStyle = 'card'` | CLASSIC on a phone that could promote |
| s16_recovered | a 20 s rest; `am kill` the app's process; wait for the real `setExactAndAllowWhileIdle` alarm | the card is back with `FLAG_FOREGROUND_SERVICE`, the same style and colour, in GO |
| s17_activity, s18_activityPaused | live activity | id 7404, channel `forma_live_activity`, chronometer or frozen text, pill "השהיה" / "המשך", two actions |
| **s19_goFewer** | GO on set 3 (set 2 logged with 8); press "▶ התחלת סט 3", then, 3.5 s after the start, "✓ רק 7 חזרות" (3.0.1: log fewer is in the set) | GO offers no "✓ רק 7 חזרות" before the start; set 3 is logged with 7 reps; **set 2 still has 8**; the card is REST with "סט 3: רק 6" |
| **s20_startDonePill** (was s20_undoPill; 3.0.1) | (a) GO on set 3: press the pill "▶ סט 3"; 3.5 s after the start press it again ("✓ סט 3"). (b) 2.5 s after that log, double-tap the pill 300 ms apart. (c) 3.5 s after that start, double-tap it 300 ms apart again | (a) the first press starts set 3 and logs nothing, the second logs exactly one set, and the REST pill reads "▶ סט 4", never an undo; (b) the first tap starts set 4, the second lands on "✓ סט 4" inside the 3 s set guard and logs nothing; (c) set 4 is logged once and the second tap, on the next "▶", starts nothing (2 s start guard); no undo is queued at any point. Counted on the derived state (the queue replayed on the snapshot, as JS does), never on queue entries: every press is queued, a dropped one too |
| **s21_widths** | REST, GO, GO · intro with the longest name, and DONE, at `wm density` 480 (360 dp), 450 (384 dp) and default (411 dp), × `font_scale` 1.0, 1.3 and 2.0 | the collapsed title view is ≥ 84 dp wide; the pill container is ≥ 48 dp tall and ≥ 96 dp wide; expanded: the primary ≥ 64 dp tall across the content, secondaries ≥ 56 dp, the view ≤ 252 dp; nothing overlaps; shots of each |
| **s22_staleLog** | post the REST card for set 3; log set 3 through a watch-style `log`; then fire a ✓ PendingIntent for set 3 (kept by the test, as an in-set card's would be) | no new set is logged (set 4 is still open), counted on the derived state: the stale press is queued like every press and dropped by its set id (machine.ts LOG row 2, `WorkoutMirror.logSet`). 3.0.1: then the REST card's own "▶ סט 3" PendingIntent: nothing starts, the rest before set 4 runs on (`tapEvent`, `WorkoutMirror.tapAllowed`) |
| **s23_doneSave** | DONE; press "שמירה"; then dismiss the SAVED card | the idle state with `le: save` is sent; after the grace: no `FLAG_FOREGROUND_SERVICE`, the SAVED card is not ongoing; plan, snapshot and queue are still in prefs |
| **s24_goIntroWeight** | GO · intro; press "17.5 ק״ג" | the GO title shows 17.5; the weight actions now read 15 and 20; the logged sets are unchanged |
| **s25_forceLive** (36.0) | `debugForceLive` on | the info logs `canPost`, `promotable`, `promoted`; the card falls back to CLASSIC when not promoted |
| **s26_noRecording** | `garminRecord` on and no `hello` | the subtext starts with "השעון לא מקליט"; the collapsed title shows it during the first two rests |

**API levels.**
- Default `[36, 34]`.
- A manual run adds **36.1** (an Android 16 QPR2 or later system image, if it exists). s14, s15 and the
  promoted assertions run only where `canPostPromotedNotifications()` is true; elsewhere they log "skipped:
  not supported".
- **31** is optional, as the lower bound of the 48 dp collapsed custom views.

**Every info file logs:** channel, importance, section, promoted, promotable, ongoing, FGS, small icon name,
action labels, `timeoutAfter`, group key and whether the notification sits under a system group summary
(AC-N9), the collapsed title view's width in dp, and the lock-screen rows.

| Id | Criterion |
|---|---|
| AC-N1 | s03 on API 34 and 36: importance 3, alerting section, status-bar icon `ic_stat_rest` |
| AC-N2 | 7401 has a lock-screen row in s01–s06, s10, s11, s19 and s20 on both APIs (today: none, E1) |
| AC-N3 | **The LIVE gate.** 36.1 (or a real Pixel on Android 16 QPR2+): s03 promoted with the countdown chip; s06 chip "סט 3" (or "Set 3" in the en run). Until it passes, `AUTO_LIVE_VERIFIED` stays false |
| AC-N4 | s13 passes with a PIN on API 34 and 36 for CLASSIC, and on 36.1 for LIVE. A failure on CLASSIC turns on `CLASSIC_COMPACT_ACTIONS`, and the state is re-run |
| AC-N5 | s07: FGS kept, no timeout. s23: after the save, no FGS and the queue kept |
| AC-N6 | s14 / s15: CLASSIC within one re-post, and `liveCard` reported |
| AC-N7 | s16: FGS flag and the same style after a real process kill and a real exact alarm |
| AC-N8 | No `808`-type reordering in any collapsed shot, in both locales and themes |
| AC-N9 | API 36: the alert still heads up, and 7302 and 7401 each still have a lock-screen row, grouped or not |
| AC-N10 | s19, s20, s22, s24: the set referents of §2.5 hold on the real notification path |
| AC-N11 | s21: the width and height floors hold at every density and font scale |

### 5.3 Playwright (`e2e/focus.spec.ts`, 360 × 780 and 412 × 915, he and en, dark and light)

| Id | Check |
|---|---|
| AC-P1 | A 3-set exercise run with `page.clock`: rest → wait → two clicks per set (3.0.1: "▶ התחלת סט N", then, more than 3 s later, "✓ סט N בוצע"). The set count goes up by exactly one per ✓ and never on ▶, and **6 clicks log 3 sets**. A separate he / en test walks start → done → rest → start and checks the in-set screen ("בסט", the set clock, the target) |
| AC-P2 | A double click on ▶ starts the set and logs nothing; a double click on ✓ logs one set and starts nothing (3.0.1: the 3 s set guard and the 2 s start guard); while a guard holds the button is dimmed (`aria-disabled`); on the last set the second click lands on DONE's Save and does nothing (the 2 s save guard) |
| AC-P3 | Undo during a running rest restores the remaining time (±1 s) |
| AC-P4 | Hero bounding boxes: REST font size ≥ 160 px at 412 and ≥ 136 px at 360; GO hero ≥ 90 px; primary button ≥ 176 px; no overlap; no horizontal scroll (`scrollWidth ≤ clientWidth`), with and without the phase 2b rows |
| AC-P5 | REST · last 10: the class switches at 10 s, and the label reads "עוד רגע" / "Almost time" |
| AC-P6 | GO · late: "0:42 מאז סוף המנוחה" at +42 s; `עוד 30 שנ׳` returns to REST with 0:30 |
| AC-P7 | Plausibility: typing 725 opens the sheet; choosing 72.5 logs 72.5; no record is shown before the choice; later sets do not carry 725. A 40 kg warm-up followed by 80 kg does **not** open the sheet |
| AC-P8 | Next exercise: the station card shows the memo chips; the logged card names the old exercise; "✓ התרגיל הושלם · …" shows |
| AC-P9 | Superset 0 s: straight to GO with the superset label, with no rest screen and no late line after 60 s; a drop set shows "דרופ סט · בלי מנוחה" |
| AC-P10 | DONE with skips: amber icon, "האימון נגמר", "6 סטים נרשמו · 26 דולגו", and "חזרה לסטים שדולגו" |
| AC-P11 | The utility row order in RTL (undo on the right, more on the left) and its mirror in en; the 4 s caption fills the whole row and is not truncated |
| AC-P12 | Reduced motion: no transform animations run (the `animationstart` count is 0) |
| AC-P13 | Classic: the sticky bar logs with one click; the RestDock turns green at 0 |
| AC-P14 | Visual snapshots of REST, REST · last 10, GO, GO · late, in set (was GO · started), next exercise, hold, DONE and the plausibility sheet × 2 sizes × 2 themes × 2 locales go to the review gallery, and the old 3D-behind-numbers is absent |
| AC-P15 | **GO edit:** in GO after a rest, change the target with "✎ שינוי" to 82.5; the previous set still shows 80; the next LOG logs 82.5 |
| AC-P16 | **Garmin rows (mocked plugin events):** the HR chip in zone colour and its a11y label; kcal in the top bar at 412 and on the recovery line at 360; the watch strip while no `hello`; the recovery line with "←" in Hebrew; the DONE HR block |
| AC-P17 | **Replace / Later undo:** replace, then undo restores the exercise; the replace list pins "חזרה ל…"; Later, then undo restores the order |
| AC-P18 | **Demo (3.0.1):** the "הדגמה" button shows in GO and REST for an exercise with a clip (≥ 44 px tall), not in DONE and not without a clip; a tap opens the sheet titled with the exercise, with the viewer's canvas; closing it returns to the same set and the rest keeps running; the controller receives no event (`FocusMain.demo.test.tsx`, `e2e/focus-demo.spec.ts`); "פרטים ⌃" opens with the viewer at the top |

### 5.4 Device checks on the owner's Samsung (One UI 8 / Android 16) and Garmin [device]

Each check is about 1–2 minutes; the whole run takes about 40 minutes.

| Id | Check | Pass |
|---|---|---|
| D1 | Lock the phone in a 3:00 rest and put it in a pocket. Pull it out, wake it, and read it at about 40 cm | the rest left is readable in ≤ 2 s without unlocking |
| D2 | With the phone's real PIN: on the lock screen press `▶ סט 3`; at least 3 s later press `✓ סט 3`; then double-tap the pill in REST, and double-tap it again in the set (3.0.1) | the start and the log need no unlock prompt, and each click vibration is felt through the hand; the REST double tap starts the set and logs nothing, the in-set double tap logs one set and starts nothing, and the dropped tap is silent. Undo is in the app and on the DONE card. If an unlock prompt appears: turn on the compact-actions fallback and repeat |
| D3 | Log 3 sets from the lock screen only, Spotify playing | count physical actions per set; target 2 per tap, with two taps per set (▶, ✓; 3.0.1) |
| D4 | In REST press "סט 2: רק 7"; in set 3 (after "▶ התחלת סט 3") press "✓ רק 7 חזרות"; open the app | set 2 shows 7 after the first; set 3 shows 7 after the second, and set 2 is unchanged |
| D5 | Two 60 s rests in a row with the watch app closed (LOUD), Spotify playing | the second alert is as strong as the first; the music ducks and resumes; the alert is gone within 15 s; note whether a body tap asks for an unlock. If the second is weaker: `NATIVE_REST_CUE` |
| D5b | Two rests with Spotter's watch app open (route NONE), earbuds in, then without earbuds | with earbuds: one chime in the earbuds and one wrist buzz per rest; without: one wrist buzz and no phone sound |
| D6 | **LIVE vs CLASSIC, timed**, with Spotify playing: for each style, 3 sets from the pocket. Turn on `debugForceLive` for the LIVE run if "Live Updates" reads "לא זמין" | record actions and seconds from pocket to a logged set, and seconds to read the rest left, for each; record `canPost`, `promotable`, `promoted`, the One UI version and the Android version (36.0 or 36.1). `AUTO_LIVE_SAMSUNG` becomes true only if LIVE is no worse on both measures |
| D7 | Always-on display during a rest | the hourglass icon (and the chip, if shown) is visible; note what One UI shows |
| D8 | Swipe Spotter from recents during a rest, then wait for the rest end | the card stays coloured and in place; the alert or watch buzz fires |
| D9 | With the watch app closed: 3 sets | exactly 3 wrist buzzes, none on card updates (the DEFAULT channel is not forwarded) |
| D10 | Turn Live Updates off in system settings (LIVE chosen), return to Spotter | the colour card appears within one re-post |
| D11 | Notification style: Colour card | the colour card even when promotion is possible |
| D12 | "Screen always on", the app at arm's length on a bench in daylight | REST and GO can be told apart by colour from 1 m |
| D13 | **Garmin habit.** On Spotter's watch app: 3 sets pressing LAP at the end of each set and LAP again to start the next; then 3 sets with START only; START at the very start of the workout | 6 sets logged, 0 undos, no set logged before it was done; the first-run hint showed once |
| D14 | One UI lock-screen notification style: "Details" vs icons only; open the tip's settings button | with Details the card and pill show on the lock screen; with icons only, note the actions needed; note the exact One UI 8 menu path for §4.5 |
| D15 | `watchLanguage` Hebrew on the Garmin: names, "עכשיו", "סט 3/4", the memo | the Hebrew renders in the right order with no boxes. If it passes, the default follows the plan language (§6.4) |
| D16 | Finish a workout and never open Spotter: lock the phone after the last set; next day open Spotter | after 10 min the card reads "האימון נשמר"; the watch saved its activity; next day every set is in history and the effort chip appears |

---

## 6. Implementation plan

### 6.1 Lanes and files

**APP lane**

| File | Change |
|---|---|
| `src/features/focus/machine.ts` (+ `machine.test.ts`) | `LOG {setId, reps}`, `SET_NEXT`, `cursor.next`, `goValues`, `lastLogAt`, `LOG_GUARD_MS`, `UNDO_GUARD_MS`, `UNDO {id}`, `setStartAt`, `logSet.startedAt`, undo resume, `NativeCommandName` `'log' \| 'next'`, `id` checks on `reps` and `adjustRest`, `next` dropped on skip and jump; `TAP` from rest uses `goValues` |
| `src/features/focus/liveView.ts` **new** (+ test, `__fixtures__/liveView.json`) | the §2.3 selector |
| `src/features/focus/view.ts` (+ `view.test.ts`) | `heroFontPx`, `heroLoadParts`, `plausibility` by kind, copy helpers, the ordinal helper |
| `src/features/focus/FocusMain.tsx`, `components/Hero.tsx`, `RestPanel.tsx`, `parts.tsx`, `DoneView.tsx`, `FocusMenu.tsx`, `AdjustSheet.tsx` (dispatches `SET_NEXT` for the GO target), `FocusBackdrop.tsx` (3D removed from behind numbers), `components/DemoSheet.tsx` **new in 3.0.1** (the demo sheet, lazy) with `DemoButton` in `parts.tsx` | layout §3.1–3.2 |
| `components/LoggedCard.tsx`, `StationCard.tsx`, `PlausibilitySheet.tsx`, `UtilityRow.tsx`, `GarminChips.tsx` (HR chip, kcal, watch strip), `RecoveryRow.tsx`, `DoneGarmin.tsx`, `SamsungTip.tsx` **new** | |
| `src/features/focus/strings.ts` | §3.10 |
| `src/features/focus/controller.ts`, `useFocusController.ts`, `FocusNativeSync.tsx` | LOG dispatch with ids, the tap guard, `planUndo`, `refreshCard()` on resume, the `'card'` event, the pending-save replay and auto-finish, the effort chip |
| `src/features/focus/sessionPlan.ts` (+ test) | `memo`, `kind`, `targetReps`, `incrementKg`, `weekNo`, `garminRecord`, the snapshot fields (§6.2) |
| `src/features/timer/useKeepAwake.ts`, `RestDock.tsx`, `RestScoreboard.tsx`, `DrainBar.tsx` (fill from the start), `strings.ts`, `bidi.ts` | `screenAwake`; classic §3.11; B-rules |
| `src/features/workout/WorkoutPage.tsx` + components | the classic sticky "✓ סט" bar |
| `src/native/workoutSession.ts`, `workoutSession.android.ts` (+ tests) | types and plugin methods (§6.2) |
| `src/native/liveActivity.ts` **new** (+ test) | `start / update / stop(sid)` and the command drain (§4.16) |
| `e2e/focus.spec.ts`, `e2e/workout.spec.ts` | §5.3 |

**Shared files, outside the two lanes' paths.** These need their owners:
- `src/styles/index.css` (tokens);
- `src/core/types.ts` and `src/core/repo.ts` (settings, migration, `replaceSessionExercise`,
  `moveSessionExerciseToEnd`, `restoreSessionExerciseOrder`);
- the Settings page (§4.21) and the hidden developer row (`debugForceLive`);
- the activities feature (`src/features/activities/**`, `core/activities.ts`, `LiveActivity.tsx` pause /
  resume dispatch, the Start sheet default, the End form chips, the "Still going?" median) and
  `DataSection` (`stop(sid)` on restore).

**NATIVE lane**

| File | Change |
|---|---|
| `WorkoutNotifications.java` | split into `buildLive` (NotificationCompat + ProgressStyle), `buildClassic` (new collapsed and expanded layouts), `buildDone`, `buildSaved`, `buildAlert`; set-bound PendingIntents (§4.1); channel v2 and the guarded legacy deletion; icons; strings; `ALERT_TIMEOUT_MS` 15 s; constants `AUTO_LIVE_VERIFIED`, `AUTO_LIVE_SAMSUNG`, `CLASSIC_COMPACT_ACTIONS`, `NATIVE_REST_CUE` (all false) |
| `WorkoutLiveView.java` **new** | the §2.3 mirror |
| `WorkoutSession.java` | the path choice (§4.2) with `safe()`; `repostCard()`; the SCREEN_ON / USER_PRESENT receiver; the 5 s LIVE ticker; the undo-window timer; FGS starts only from presses and the exact alarm; DONE keeps the service; `nativeSave()` and its four triggers; `STALE` → save; never deleting an unacknowledged queue; `pressGate` `PRESS_SAVE`; alert cancel on USER_PRESENT; the earbud chime; the `liveCard` report; the one-time promotion log |
| `WorkoutMirror.java` | `C_LOG {id, r}`, `C_NEXT`, `next` fields, `goValues`, both guards, `id` checks, undo resume, `startedAt` |
| `WorkoutSessionReceiver.java` | the new intents; set id from the data URI; the click vibration |
| `WorkoutSessionPlugin.java` | `refreshCard()`, `openPromotionSettings()`, `openSettings()`, the `'card'` event, `liveCard` in permissions, the pending-save payload in `restore()`, live-activity methods |
| `WorkoutSessionService.java` | gate `start` and `onStartCommand` on SAVED; detach only in `nativeSave()` |
| `WorkoutWatch.java` | `ot`, `mm`, `pr`, `nr`, `gn`, `sk` in every non-idle state; parse `log` and `nreps` |
| `GarminLink.java` | the idle `ls` / `le` send from `nativeSave()`; the dedupe test (AC-U10) |
| `WorkoutMedia.java` | play/pause in ready / rest → `log` with the cursor's id |
| `RestTimerNotifications.java` | §4.17 |
| `LiveActivityNotifications.java` **new** (+ receiver actions) | §4.16 |
| `res/layout/notif_workout_collapsed.xml`, `notif_workout_expanded.xml` (rewrite), `notif_activity_collapsed.xml` **new** | §4.4, §4.16 |
| `res/drawable/ic_stat_*`, `ic_track_*`, `ic_action_*`, `bg_card_rest/go/hold.xml`, `bg_pill_fill.xml` (3.0.1: `bg_pill_outline.xml` and `bg_btn_outline.xml` removed) | §4.18 |
| `res/raw/rest_done_chime.ogg` | §4.10 (the existing cue's tones) |
| `res/values/workout_session.xml`, `values-iw/workout_session.xml`, `workout_session_colors.xml` (+ night) | §4.20; colours `ws_go` #4CC779, `ws_go_bar` (#2E9E5B light / #4CC779 night), `ws_hold_bar`, `ws_on_card` #1C1716 |
| tests: `WorkoutLiveViewTest`, `WorkoutMirrorTest`, `WorkoutBidiTest`, `WorkoutWatchTest`, `GarminLinkTest`, `WorkoutSessionTest`, `NotificationShotsTest` | §5.1–5.2 |
| `.github/workflows/notification-shots.yml` | the state list (s01–s26), the PIN steps, `am kill`, `wm density` and `font_scale` loops, the API notes |
| watch app (`garmin/`) | `MainDelegate.mc` (the §2.8 map through `ButtonMap.cmd`), `Menus.mc` (first item "ביטול סט אחרון"), `Session.mc` (optimistic "✓ נרשם", the first-run hint, `nr` / `gn` / `mm` / `pr` screens, Hebrew "עברו 0:42"), `Recorder.mc` (the lap rule, §2.7), `resources*/strings.xml` |

### 6.2 Contracts between the lanes (frozen before either lane starts)

**Plan and snapshot** (additive; `SessionPlan.v` stays 1):

```ts
interface SessionPlan { …
  notificationStyle: 'auto' | 'card' | 'live'
  garminRecord: boolean           // the watch should record (V3 §7); drives "השעון לא מקליט"
  earbudChime: boolean
  weekNo: number                  // this workout's number in the week, for the DONE text
}
interface SessionPlanStep { …
  memo?: string                   // ≤ 40 chars: exerciseMemos items "key value" joined " · "
  superset?: boolean              // the transition INTO this step is 0 s inside a group
  kind: SetKind                   // 'warmup' | 'normal' | 'drop' | 'failure'
  targetReps?: number | null      // for "✓ רק 7 חזרות"
  incrementKg?: number | null     // for the GO · intro weight steps
}
interface SessionSnapshot { …
  lastLogAt?: number
  next?: { reps?: number | null; weightKg?: number | null }        // §2.5, phase rest only
  logged?: { …existing; exerciseIndex: number; setNo: number; reps?: number; weightKg?: number | null
             ; pr?: boolean; moment?: 'pr' | 'moreReps' | 'moreKg' | null; momentValue?: number
             ; source?: 'app' | 'notification' | 'watch' | 'media' }
  prCount?: number
}
type NativeCommandName = … | 'log' | 'next'
interface NativeCommand { …; id?: string; r?: number; w?: number | null }
interface WorkoutSessionPermissions { …; liveCard?: 'promoted' | 'classic' | 'none' }
// plugin
refreshCard(): Promise<void>
openPromotionSettings(): Promise<{ opened: boolean }>
openSettings(): Promise<{ opened: boolean }>
restore(): Promise<{ …existing; pendingSave?: boolean }>
addListener('card', (e: { liveCard: 'promoted' | 'classic' | 'none' }) => void)
// src/native/liveActivity.ts
start(a: { sid: string; type: string; label: string; startedAt: number; pausedAt?: number | null
           ; pausedMs: number; checkAt: number }): Promise<void>
update(a: Partial<…> & { sid: string }): Promise<void>
stop(sid: string): Promise<void>
drain(): Promise<{ sid: string; c: 'pause' | 'resume'; at: number }[]>
```

- **Memo source.** `memo` comes from the `exerciseMemos` table (`ExerciseMemoItem {key, value}`) through
  `sessionPlan.ts`. No new data field is needed.
- **Watch keys.** `ot`, `mm`, `pr`, `nr` and `gn` go in `state`, and `sk` is in every non-idle state; `log`
  and `nreps` go in `cmd` (§2.8). `toWatchState()` (JS) and `WorkoutWatch.state()` (Java) add them field for
  field, and the mirror test covers them.
- **Settings** (`core/types.ts`, defaults in `repo.ts`):
  - `screenAwake: 'smart' | 'always' | 'off'`, default `'smart'`;
  - `notificationStyle: 'auto' | 'card' | 'live'`, default `'auto'`;
  - `earbudChime: boolean`, default `true`;
  - `debugForceLive: boolean`, default `false`, hidden.
- **Repository operations** (workout lane): `replaceSessionExercise(sessionId, exerciseIndex, exerciseId)`,
  `moveSessionExerciseToEnd(sessionId, exerciseIndex)` and `restoreSessionExerciseOrder(sessionId, order)`.
  Each returns the updated session, and the controller then calls `start(plan, snapshot)`.
- **Fixtures.** `src/features/focus/__fixtures__/liveView.json` is owned by APP. NATIVE reads it from
  `../../src/features/focus/__fixtures__/` relative to `android/app` in the unit test.

### 6.3 Order of work

1. **Freeze §6.2** (both lanes).
2. **APP:** machine LOG / SET_NEXT / `next` / guards and undo, `liveView` and the fixtures, the tests
   (AC-U1–U3, U6, U7, U14).
   **NATIVE, in parallel:** the mirror and AC-U4/U5; channel v2; the CLASSIC layouts and the width budget;
   `repostCard`; the DONE and save path (AC-U12, U13); the LIVE builder; the path choice; alert copy and
   timeout; FGS starts; icons; strings.
3. **APP:** the focus UI (§3), the Garmin rows, the moments, plausibility, the menu and plan undo,
   `screenAwake`, the classic bar, the Settings rows, the Samsung tip.
4. **NATIVE and the watch:** `ot`, `log`, `nreps`, `mm`, `pr`, `nr`, `gn`, the button map, the hint, and the
   lap rule.
5. **Verification:** the pipeline (36, 34, then 36.1 if the image exists), Playwright, then the device run
   (§5.4), which decides the four constants and the `watchLanguage` default.

### 6.4 Migration

| What | Rule |
|---|---|
| `keepScreenOn` (v2) | `true` → `screenAwake: 'always'` (keeps v2's behaviour); `false` → `'off'`. New installs get `'smart'`. `keepScreenOn` is still written as `screenAwake !== 'off'` so older backups round-trip |
| `notificationStyle` | absent → `'auto'` |
| `earbudChime` | absent → `true` |
| `watchLanguage` | unchanged (`'en'` by default). If D15 passes, a later build makes the default follow the plan language for owners who never changed it |
| Channels | on first v3 start: create the `_v2` channels, then delete `forma_workout_session` and `forma_rest_countdown` as in §4.1 (guarded, retried). Any per-channel customisation of the old LOW channel is lost on purpose, because the LOW setting was the bug. Recorded as an exception to D17 (§6.5) |
| Live session during the update | on restart, `WorkoutSession` restores from prefs. Missing new snapshot fields fall back to defaults (no `logged.reps` → no reps action; no `lastLogAt` → no log or start guard; no `next` → planned values). The card re-renders under v3 rules |
| Watch | a v2 watch keeps working (two presses, BACK = undo). The v3 watch app uses the new map only when `ot` arrives |
| Existing tests | `TAP` snapshots stay. Notification-shot states 01 and 02 are renamed (§5.2), and the workflow's state help text is updated |

### 6.5 Changes to other documents (for their owners)

| Document | Change |
|---|---|
| V3-SPEC §7.1 | The lap row "A set starts (ready / rest → working)" becomes the boundary rule in §2.7 here |
| V3-SPEC §7.1, §7.4 | `nativeSave()` (§4.12) also sends the idle `ls` / `le` state, so a recording is saved when the app is never opened |
| V3-SPEC §7.4 | "logSet gains startedAt = phaseStartedAt" becomes the `setStartAt` table in §2.7 here |
| V3-SPEC §5.2 | **`sk` moves from phase 4 to phase 2b and is in every non-idle `state`**. New state keys `ot`, `mm`, `pr`, `nr`, `gn` |
| V3-SPEC §5.4 | New cmds `log {sk}` and `nreps {v, sk}`; existing `reps`, `adjustRest`, `undo` gain an optional set id on the phone side |
| V3-SPEC §10.2 rows 17–19 | Placement fixed here: §3.1 (top bar, watch strip, recovery row) and §3.2 (DONE) |
| V3-SPEC §12.2 | New ids 7404 / 7405 and request codes 7432–7451 |
| V3-SPEC §9.4 item 7 | Unchanged: "[Pause] [Skip]" matches §4.6 |
| DECISIONS D17 | **Exception:** the notification channel ids `forma_workout_session` and `forma_rest_countdown` are replaced by `_v2` ids, because a channel's importance cannot be raised after creation [verified] and LOW was the bug. Their user settings do not survive, on purpose |
| DECISIONS (new entry) | The Garmin watch button map with `ot` (§2.8): START = log, LAP = start / end, undo in the menu |
| Critique B1 / B5 | The alert drops `[התחלת סט]`, has one action and a 15 s timeout. "SET (working)" exists only for holds and LAP-started sets |
| Critique B2 | MetricStyle is deferred (R8). The critique's 7501 is replaced by 7404 |
| Critique B8 | The live-activity channel is DEFAULT, not LOW, for the same lock-screen reason as E2 |

### 6.6 Risks

| # | Risk | Effect | Mitigation | Settles at |
|---|---|---|---|---|
| R1 | One UI 8 may not promote a sideloaded app, or may promote while reporting `canPost = false` | LIVE unusable or untestable on the owner's phone | CLASSIC is the default; `debugForceLive` separates the two cases | D6 |
| R2 | A tap on a collapsed-view pill may need an unlock on a secure keyguard | the common path needs an unlock on CLASSIC | `CLASSIC_COMPACT_ACTIONS` fallback (§4.4) | s13 (PIN), D2 |
| R3 | Android 15+ cooldown softens back-to-back rest alerts | a missed rest end | `NATIVE_REST_CUE` fallback (§4.10) | D5 |
| R4 | One UI ignores `setColorized` on foreground-service custom cards | the header is not coloured | painted content background with fixed ink text | D6 |
| R5 | One UI's wider card margins leave less than the budgeted text width | the title keeps fewer than 12 characters on the S23 Ultra | strings put the fact first; the hero steps down to 18 dp; if needed, the pill drops to "✓ 3" on screens under 380 dp | s21, D14 |
| R6 | Android 16 auto-grouping folds 7401 and 7302 together | the alert is hidden in a group | AC-N9; `NATIVE_REST_CUE` if the heads-up or a lock row is lost; no summary-less group keys | pipeline API 36 |
| R7 | Deleting the old LOW channel fails while its foreground-service card is up, or an old build re-creates it | duplicate channels | guarded delete with retry; old builds are not reinstalled | first v3 start |
| R8 | MetricStyle (three big metrics, semantic colours) is deferred, so Android 17 phones get ProgressStyle | less rich on future phones | a follow-up behind `SDK_INT >= 37` once compileSdk moves to 37 | after v3 |
| R9 | A rest cut short puts that set at the end of the previous Garmin lap; one-press `startedAt` is an estimate | lap HR slightly off | documented; the LAP rhythm gives exact times | D13 + the Connect view |
| R10 | `memo`, the settings, the repository operations, the CSS tokens and the activities files touch code outside the two lanes | merge conflicts | §6.2 is frozen first; shared files have named owners | step 1 |
| R11 | Garmin Connect forwards the DEFAULT card | extra wrist buzzes | `onlyAlertOnce` + silent channel; if D9 fails, turn Spotter off in Garmin Connect (per app [reported]); the watch app covers the rest end | D9 |
| R12 | The owner's Garmin habit is not what §1.1 reports (the manual was not reachable) | the LAP rhythm mapping is wrong | the map is a pure function with tests; D13 checks the real habit; START = log works either way | D13 |
| R13 | A LOG from a stale surface | the wrong set logged | the set id on every command (P9), plus the 2 s guard | AC-U1, s22 |
| R14 | `nativeSave()` runs while the owner still meant to undo or add a set | a saved session with a wrong last set | the 10 min DONE grace; sets stay editable in History; the saved queue replays through the normal reducer | D16 |
| R15 | The earbud chime is unwelcome, or routes to the speaker on some phones | noise | only when a headset output exists; one setting turns it off | D5b |
| R16 | The undo pill replacing the log pill confuses at first (closed in 3.0.1) | hesitation for 15 s after a log | gone: the card has no undo pill; the pill alternates "▶ סט 3" and "✓ סט 3", and the §2.6 guards stop a double tap | D2 |

---

## 7. Sources

**developer.android.com** (checked 9 December 2026):
- Live Updates (requirements, "Promotion characteristics" on API 36: `FLAG_PROMOTED_ONGOING`,
  `hasPromotableCharacteristics`, `canPostPromotedNotifications`, `ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS`;
  "OEMs can enforce additional criteria"; chip rules, 96 dp and 7 characters; "Don't repost Live Updates that
  the user dismissed"; tracker icon): https://developer.android.com/develop/ui/views/notifications/live-update
- androidx.core release notes (1.17.0-alpha01 added `NotificationCompat.ProgressStyle` and
  `setRequestPromotedOngoing`; 1.17.0 stable): https://developer.android.com/jetpack/androidx/releases/core
- Progress-centric notifications (ProgressStyle anatomy):
  https://developer.android.com/about/versions/16/features/progress-centric-notifications and
  https://developer.android.com/reference/android/app/Notification.ProgressStyle
- `Notification` and `Notification.Builder` reference (`FLAG_PROMOTED_ONGOING`, `EXTRA_REQUEST_PROMOTED_ONGOING`):
  https://developer.android.com/reference/android/app/Notification and
  https://developer.android.com/reference/android/app/Notification.Builder
- MetricStyle: https://developer.android.com/reference/android/app/Notification.MetricStyle; Android 17
  features: https://developer.android.com/about/versions/17/features
- `NotificationManager` (IMPORTANCE_LOW "Shows in the shade, and potentially in the status bar …";
  IMPORTANCE_MIN "only shows in the shade, below the fold"; `canPostPromotedNotifications`;
  `canUseFullScreenIntent`; `createNotificationChannel`): https://developer.android.com/reference/android/app/NotificationManager
- Notifications overview (importance levels as the UI names them; "Require an unlocked device"; Android 15
  cooldown; Android 16 auto-grouping; 4+ notifications auto-grouped; update rate limit):
  https://developer.android.com/develop/ui/compose/notifications and
  https://developer.android.com/develop/ui/views/notifications
- `setAuthenticationRequired`:
  https://developer.android.com/reference/android/app/Notification.Action.Builder#setAuthenticationRequired(boolean)
- Custom notification layouts (48 / 88 / 252 dp, `DecoratedCustomViewStyle`, text styles):
  https://developer.android.com/develop/ui/views/notifications/custom-notification
- Keep the screen on (`FLAG_KEEP_SCREEN_ON` only while the window is visible):
  https://developer.android.com/develop/background-work/background-tasks/awake/screen-on
- Foreground-service timeouts (only `dataSync` and `mediaProcessing`; `shortService`):
  https://developer.android.com/develop/background-work/services/fgs/timeout
- Background foreground-service start exemptions:
  https://developer.android.com/develop/background-work/services/fgs/restrictions-bg-start
- Android 14 behaviour changes (dismissible foreground-service notifications):
  https://developer.android.com/about/versions/14/behavior-changes-all
- Android 16 behaviour changes (accessibility announcements deprecated; no foreground-service restriction):
  https://developer.android.com/about/versions/16/behavior-changes-all

**Samsung One UI 8 Now Bar / Live notifications** [reported]. No official Samsung developer documentation
was found:
- https://www.androidauthority.com/one-ui-8-live-updates-support-3573794
- https://www.sammobile.com/news/one-ui-8-now-bar-support-food-delivery-app/
- https://9to5google.com/2025/07/09/samsung-one-ui-8-now-bar-third-party-apps/
- https://forum.developer.samsung.com/t/now-bar/38681
- https://r2.community.samsung.com/t5/Galaxy-S/Ui8-android-16-features/m-p/20674715

**Garmin Strength activity buttons** [reported]: the Garmin manual host (www8.garmin.com) was not reachable
from this session; D13 checks the real habit.

**Project evidence:**
- the pipeline shots and `info_*.txt` (API 36.0 runs 1–4 and API 34, he and en, dark and light);
- `docs/v3-research/workout-ux-critique.md`;
- `docs/V3-SPEC.md` §5, §6.5, §7, §9, §10 and §12; `docs/DECISIONS.md` D14, D17;
- the code: `machine.ts` (the `pending*` meaning in rest; `history` is transitions only; `adjustRest`
  makes no undo entry; 0 s transitions are phase `rest`), `core/types.ts` (`SetKind`), `core/repo.ts`
  (`watchLanguage: 'en'`), `exercises.generated.ts` (44 names), `WorkoutSession.java` (`STALE_SESSION_MS`,
  `stop()`, `refreshLocked()`), `WorkoutSessionService.java`, `WorkoutSessionPlugin.java` (the
  `LinkageError` guard), `WorkoutWatch.java`, `GarminLink.java` (`DEDUPE_MS`), `RestTimerNotifications.java`,
  `NotificationShotsTest.java`, `notificationIds.ts`, `garmin/source/MainDelegate.mc` and `Session.mc`.

---

## 8. Review log (revision 2)

Two reviewers, A (30 findings) and B (20 findings). Every finding was checked against the code, the
screenshots and `info_*.txt`, and the cited pages. Verdicts: **fixed**, **fixed (variant)** where the fix
differs from the one proposed, **partly** where part was rejected, with the reason.

| # | Sev. | Finding (short) | Verdict | What changed |
|---|---|---|---|---|
| A1 | blocker | In GO, "רק 7 חזרות" edits the previous set; the watch's UP/DOWN in GO too | fixed | GO: `✓ רק 7 חזרות` logs the current set with 7 (§4.6, §4.7). REST: `סט 2: רק 7` names its set. Hidden in REST · next exercise. Watch: UP/DOWN in GO send `nreps` for the GO target, in REST `reps` for the logged set with "סט 2 · נרשמו 7" (§2.8). Pipeline s19 asserts set 2 unchanged |
| A2 | blocker | Garmin habit (LAP twice per set, START to stop) vs BACK = undo, START = log | fixed (variant) | Mapping LAP to `log` would log two sets per set under the two-LAP rhythm, so LAP keeps Garmin's meaning: `start` in a rest, `finish` in a set. START = `log` (one press), except the workout's first set. Undo moves to the long-BACK menu; DONE BACK does nothing. First-run hint; D13; v2 map without `ot` (§2.8) |
| A3 | blocker | The collapsed row does not fit (two pills, long names) | fixed | One 48 dp pill; dp text sizes; width table for 360 / 384 / 411 dp at font scales 1.0 and 1.3; ≥ 12 title characters; s21 asserts it; mock-ups use real names (§4.4, §4.8) |
| A4 | major | LOG not tied to a set; watch log 4–8 s late double-logs | fixed | Every LOG carries the set id: PendingIntent data URI per set, watch `sk`; no-op on mismatch; optimistic watch display; AC-U1 "previous id 6 s later"; s22 (§2.5, §4.1) |
| A5 | major | Auto picks LIVE on Samsung where it may cost more | fixed | Auto = CLASSIC on Samsung until D6, which is now a timed comparison with Spotify playing; D14 lock-screen style check; one-time tip with a settings button (§4.2, §4.5) |
| A6 | major | The station memo disappears at GO | fixed | GO · intro now covers the first set of an exercise after a rest too, with the memo in the text and `mm` sent in GO (§2.2, §2.8, §4.6) |
| A7 | major | Exercise name first, fact ellipsised | fixed | Every string puts the fact first and the name last (§4.6, §4.20); B8 runs over all 44 names (§4.19) |
| A8 | major | The 1 m hero is never seen: `smart` cannot turn the screen on | fixed | §1.1 rewritten for the pocket; the lock screen is a pick-up surface; D1 is "pick up, ≤ 2 s at 40 cm"; `smart` described honestly (§3.9). The opt-in lock-screen activity was rejected: turning the screen on from the background needs a full-screen intent, which Android 14+ restricts [verified] |
| A9 | major | No undo or feedback for lock-screen logs | fixed (variant) | With one pill there is no adjacent opposite pill; instead the pill itself becomes outlined "↶ ביטול" for 15 s, with a 2 s guard against a double tap; the receiver vibrates on each log; D2 tests mis-tap and undo (§4.4, §4.7, §2.6). **3.0.1:** the undo pill is gone (the owner's decision); the pill alternates start and done under the §2.6 bounce guards, and undo stays in the app, on the DONE card and on the watch |
| A10 | major | The alert covers the GO card for 60 s; route NONE silent; chime dropped | fixed | 15 s timeout, cancel on USER_PRESENT, body tap = dismiss broadcast; route NONE stated silent with the default-on earbud chime; the "+30 only" reason replaced by the timing reason; D5b (§4.10) |
| A11 | major | DONE timeout and stale drop delete unsynced sets | fixed | DONE keeps the service and has no timeout; `nativeSave()` (button, dismiss, 10 min, stale) keeps the queue until JS acknowledges it; auto-finish and a later effort chip (§4.12) |
| A12 | major | E2 misquoted; the status-bar icon exists; "s03 is promoted" unsupported | fixed | E2 rewritten with the IMPORTANCE_LOW quote; the §4.8 "today" row shows the barbell icon; §4.3 marks LIVE unverified, with AC-N3 as the gate (§0.1, §4.3, §4.8) |
| A13 | major | s13 passes without a PIN | fixed | `locksettings set-pin`, `isDeviceLocked()` before and after, a control content tap that must raise the bouncer (§5.2) |
| A14 | major | Plausibility reference ignores warm-up and drop sets | fixed | Reference by kind; warm-ups and drops never a reference; drop rule; AC-U6 and AC-P7 cases (§3.7) |
| A15 | major | Watch in English, phone in Hebrew; set and load formats differ | partly | The English default stays until D15 shows Hebrew renders on the watch; P4 states the exception. Formats aligned: "סט 3/4" and the compact "80×8" on the watch and the collapsed hero (§1.2, §2.8, §6.4) |
| A16 | major | CLASSIC GO hero is a count-up that reads like a countdown; mirrored by B7 | fixed | The GO hero is the load in every GO variant, in the paragraph direction (80 at the start side); the time since rest end moves to the text line; B7 limited to times (§4.4, §4.19) |
| A17 | major | Replace and Later cannot be undone | fixed | Controller `planUndo` with inverse operations; "חזרה ל{original}" pinned in the replace list; AC-U14, AC-P17 (§3.8) |
| A18 | major | Live activity: no pause pill, End needs unlock, duplicates Garmin | fixed | Watch-only default when Health Connect import is on; CLASSIC collapsed layout with a pause pill; End form chips; "Still going?" at min(maxMin, max(90 min, 1.5 × median)) (§4.16) |
| A19 | major | "✓ %1$s הושלמה" is feminine | fixed | "✓ התרגיל הושלם · %1$s · …" (§3.6, §3.10) |
| A20 | minor | GO · intro could change the weight | fixed | Two weight actions with the resulting absolute loads, `next {id, w}` (§4.6, §4.7) |
| A21 | minor | Four names for GO | fixed | "עכשיו: סט 3/4 · 80 ק״ג × 8" / "Now: set 3/4 · 80 kg × 8" on the card, the alert, the app and the watch (§4.6, §4.10, §2.8) |
| A22 | minor | "לפני 0:42" reads as a clock; signed numbers; arrows; memo isolates | fixed (variant) | "0:42 מאז סוף המנוחה"; the watch uses "עברו 0:42" (the proposed "לפני 0:42" has the same clock problem); DONE "3 % יותר מאימון A הקודם"; B10 uses "←" in Hebrew; B9 allows one FSI around a memo and drops signed memos from the alert (§4.19) |
| A23 | minor | Drop sets get the superset label | fixed | "דרופ סט · בלי מנוחה" by set kind (§2.2, §3.6, §4.6) |
| A24 | minor | The undo caption truncates | fixed | The caption takes the whole utility row for 4 s (§3.1, §3.8) |
| A25 | minor | Classic shade card: no ✓, Skip, ±15 | partly | Wording aligned ("עוד 30 שנ׳", "סיום מנוחה" instead of "דילוג"). No ✓: classic mode has no native mirror, so the spec states plainly that classic is not one tap from the shade (§3.11, §4.17) |
| A26 | minor | Rewards only in the app | fixed | Collapsed REST text "סט 2 נרשם · שיא חדש" / "· חזרה אחת יותר"; DONE title with records and text with the week; the receiver haptic (§4.6, §4.7) |
| A27 | minor | REST pill "✓ סט 3" reads like a badge | partly | The pill keeps "✓ סט 3": "סט 3 בוצע" costs about 24 dp and breaks the 12-character floor at 360 dp. Instead, ✓ is reserved for log buttons on the card (the collapsed status line reads "סט 2 נרשם", without ✓), and for 15 s after a log the pill is the undo pill anyway. **3.0.1:** the REST pill reads "▶ סט 3" (a start), "✓ סט 3" shows only in the set, and there is no undo pill |
| A28 | minor | "מתכוננים", "5:00 שע׳", "הגדרה: פרטים" | fixed (variant) | "עוד רגע"; "טניס · כבר 5 שעות"; "איך לכוון את המכשיר? פרטים ⌃" (an infinitive, which D14 prefers over the plural participle "מכוונים") |
| A29 | minor | CLASSIC re-posts every 5 s for a secondary bar | fixed | CLASSIC re-posts only on state changes, SCREEN_ON, USER_PRESENT and the undo-window end; the CLASSIC bar is removed (§4.4, §4.11) |
| A30 | minor | Taps per set ignores wake and swipes; the watch is primary | fixed | §1.3 measures physical actions per surface and phone, target ≤ 2; §0 states watch first, shade second |
| B1 | blocker | No slot for the next set's values during rest | fixed | `cursor.next`, `SET_NEXT`, normative `goValues` (never `pending*` in rest), TAP from rest uses it; snapshot and mirror fields; AC-U1 and AC-P15 cases (§2.5, §6.2) |
| B2 | major | `liveView` superset and late conditions are wrong | fixed | `superset` / `drop` from phase rest with `restSec = 0`; `late` requires `restSec > 0`; the watch rule matches; fixtures at +0 ms, +1 s, +60 s (§2.2, §2.3, AC-U3) |
| B3 | major | Stale surface logs the wrong set | fixed | Same as A4: set ids on `log`, `reps`, `adjustRest`, `undo`, the pill and the watch (§2.5) |
| B4 | major | Collapsed row does not fit; 36 dp pills; no action row on the lock screen | fixed | Same as A3, plus a 48 dp pill container and §4.4 / §4.9 stating that +30 and reps need the row expanded on the lock screen |
| B5 | major | Stopping the FGS at DONE breaks the watch recording and is undone by `refreshLocked` | fixed | DONE keeps the service; `nativeSave()` sends the idle `ls` / `le` and waits for `rec saved` or 2 min; `WorkoutSessionService.start` and `currentNotification()` gated on SAVED (§4.12, §6.1) |
| B6 | major | Periodic re-posts through `refreshLocked` flood the watch | fixed | `repostCard()` posts 7401 only, with no `rv`, alarm, media or Garmin change; AC-U12 (§4.11) |
| B7 | major | No room for V3 rows 17–19; the card never says the watch is not recording | fixed | Top-bar HR chip and kcal with a width budget, the watch strip, the recovery row with a sparkline, the DONE HR block; "השעון לא מקליט" in the subtext and early collapsed text; AC-P16, s26 (§3.1, §3.2, §4.6) |
| B8 | major | Undo claims edits and ±rest, which the machine does not undo | fixed | §2.6 and §3.8 list what is undoable (transitions, plus Replace / Later through the controller); edits and ±rest are reversed by their own controls; the watch's BACK no longer undoes at all with `ot` |
| B9 | major | `smart` cannot turn the screen back on | fixed | Same as A8; settings copy "דולק בזמן החזקות ועריכה"; v2 `keepScreenOn: true` maps to `always` so the owner's current behaviour is kept (§3.9, §6.4) |
| B10 | major | Live activity has two sources of truth | fixed | Dexie authoritative, native prefs a cache, `src/native/liveActivity.ts`, `stop(sid)` on restore and delete; shared-file owners listed (§4.16, §6.1, §6.2) |
| B11 | minor | Summary-less group keys would be auto-grouped | fixed | Mitigation replaced: no group keys; AC-N9 checks heads-up and lock rows; `NATIVE_REST_CUE` as the fallback (§4.10, R6) |
| B12 | minor | E2 / E5 misquoted | fixed | Same as A12 |
| B13 | minor | Platform builder plus copied extras; reflection; bare `canPost` | fixed | One `NotificationCompat.Builder` with `NotificationCompat.ProgressStyle`; `FLAG_PROMOTED_ONGOING` read directly behind API 36; `safe()` around both checks; old R12 removed (§4.2, §4.3) |
| B14 | minor | One UI may promote while `canPost` is false | fixed | `debugForceLive`; D6 records both values and the exact versions (§4.2, §4.5) |
| B15 | minor | s13 without a PIN; s16 not a real process death or alarm | fixed | PIN and `isDeviceLocked()`; s16 uses `am kill` and a real exact alarm; §4.12 lists which starts are allowed and the inexact-alarm failure |
| B16 | minor | FGS type and timeout facts missing | fixed | The FGS facts table in §4.12 |
| B17 | minor | Re-posting a dismissed card deviates from the guidance | fixed | Re-posted at the next LOG without a promotion request until Spotter is opened; the deviation is recorded with its reason (§4.13) |
| B18 | minor | `_v2` channels break D17 without an exception; delete may throw | fixed | D17 exception row in §6.5; guarded, retried delete (§4.1) |
| B19 | minor | `sk` is phase 4 in V3; START in DONE dropped; media buttons two presses | fixed | §6.5 moves `sk` to 2b; START in DONE keeps confirm-end; media play/pause → `log` in ready / rest, `WorkoutMedia.java` in §6.1 (§2.8, §4.14) |
| B20 | minor | No action icons; dedupe test misplaced; R11 wording | fixed | `ic_action_*` vectors used on every action (§4.18); the dedupe case moves to `GarminLinkTest` (AC-U10); R11 rephrased as [device] with the per-app fallback |
