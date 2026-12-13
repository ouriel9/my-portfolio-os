## Sourcing note
Direct page fetches failed. hevyapp.com, help.hevyapp.com, liftosaur.com, alphaprogression.com, boostcamp.app and screensdesign.com are not in this session's network allowlist; allow them to get first-hand reads. Every claim below comes either from search-result snippets of vendor help centres, store listings and reviews (tagged [S]) or from my own memory, unverified for 2026 (tagged [M]). Vendor "comparison" pages (Boostcamp, Jefit, Hevy, Fitbod, Alpha) are all biased towards their own app.

---

## Per-app teardown

### Strong (iOS/Android/Apple Watch; PRO $4.99/mo, $29.99/yr, lifetime $119.99 in some regions [S])
- **Core loop:** pick a template → one card per exercise → tick sets → rest timer → Finish → summary with PRs → "Update template?" prompt [M].
- **Set logging:**
  - Grid of SET | PREVIOUS | KG | REPS | ✓. PREVIOUS shows "60 kg × 8" in grey. A completed row tints green [M].
  - Repeating last time's numbers takes about 1 tap per set; changing values takes 3–5 taps (field, keypad, ✓) [M].
  - Set types: warm-up, drop and failure. RPE column. Warm-up calculator. Plate calculator for heavy loads [S].
- **Rest timer:**
  - Starts automatically after a set; rest time can be set per exercise [S].
  - Users value the end-of-rest sound through AirPods [S].
  - Release notes fix "timer notifications still firing after workout completion" [S].
  - Whether Strong has a Lock Screen Live Activity is unconfirmed.
- **Charts:**
  - Graphs for volume and 1RM progression [S].
  - Exercise screen has About / History / Charts / Records tabs. Records shows est. 1RM, max weight, max volume and a best-performance-per-rep-count table [M].
- **Program model:** templates, 3 free and unlimited on PRO [S]. Folders exist (a release note mentions them) [S]. No automatic A/B rotation; you pick the template manually [M].
- **Library:** built-in exercises with written instructions and an image or short animation [M]. Custom exercises allowed.
- **Delights:**
  - A 2026 review says its rest timer, plate calculator and workout flow feel more refined than Hevy's [S].
  - Body measurements, CSV export, Siri Shortcuts, Apple Health [S].
- **Weaknesses:**
  - The 3-template free cap is the top complaint [S].
  - Android quality: unitQ logged 171 Android reports vs 52 iOS, and one reviewer calls the app "abandoned" [S].
  - The watch app adds only one set at a time. The workout clock never stops when you are idle [S].
  - Long development gap: 5.15.23 shipped Nov 2023, then 6.x [S].

### Hevy (iOS/Android/Web/Apple Watch; Pro $2.99–4.95/mo, $23.99/yr, $74.99 lifetime; about 94k US ratings at 4.9 [S])
- **Core loop:** routine (inside folders) → live workout with one card per exercise → ✓ sets → automatic per-exercise rest timer → save screen with an "Update Routine Values" toggle → feed post and share cards [S].
- **Set logging:**
  - Columns are SET | PREVIOUS | KG | REPS | (RPE) | ✓ [S].
  - Tapping a PREVIOUS value copies it into the row [S].
  - PREVIOUS can come from "Any workout" or "Same routine" [S].
  - The routine's own values pre-fill the KG and REPS columns. They are updated on save unless you switch that off, and they don't update while a rep range is enabled [S].
  - Whether ✓ on an empty row accepts grey placeholder values is unverified. I believe it does [M].
  - Tap the set number to choose W (warm-up), D (drop), F (failure) or normal [S].
  - Failure sets log the last completed rep, not the failed one [S].
  - The RPE column is optional and only appears in live workouts [S].
  - Duration exercises get a built-in stopwatch [S].
- **Rest timer:**
  - A "Rest Timer" chip under each exercise name sets the duration per exercise. It starts automatically on ✓ [S].
  - A global default applies only to newly added exercises [S].
  - ±15 s and Skip [S].
  - **The timer does not start when the next set is a drop set** [S].
  - Live Activity on iOS and Android (ongoing notification) shows the next exercise, sets done and the prescribed weight × reps [S].
  - A notification fires at zero [S].
  - Live PR notifications also reach Apple Watch [S].
- **Plate and warm-up helpers:**
  - The plate calculator is a "Calculator" button above the keyboard when you tap the weight field. It works for barbell, short bar and EZ bar, with custom bar and plate sets [S].
  - The warm-up calculator defaults to 40%×5, 60%×5, 80%×3 and is editable. Use "Add Warm Up Sets" from the exercise ⋯ menu and it computes from the working weight, rounded to plate increments [S].
- **Charts:**
  - Per exercise: Heaviest Weight, One Rep Max, Best Set Volume, Session Volume, Total Reps. Bodyweight exercises show Most Reps and Session Reps instead [S].
  - A separate "Set Records" view gives the heaviest weight for each rep count [S].
- **Other stats:**
  - Monthly report: calendar, muscle distribution vs last month, PRs, top exercises [S].
  - Yearly review [S].
  - Body map of the last 7 days [S].
  - Leaderboards and the muscle charts are Pro-only [S].
- **Live PRs:** a banner when you tick a set that beats a record. PR types are weight-for-reps, 1RM, best-set volume, most reps and duration. Volume is adjustable. No PR is shown when there is no baseline [S].
- **Program model:**
  - Folders such as "PPL" containing routines [S].
  - 25+ library plans [S].
  - Hevy Trainer (Feb 2026, Pro) generates programs and raises weight once you reach the top of the rep range [S].
  - The free tier is capped at 4 routines, 7 custom exercises and 3 months of graph history [S].
- **Supersets:** "Smart Superset Scrolling" jumps to the next exercise in the superset when you tick a set and works with the rest timer [S]. "Keep Awake During Workout" setting [S].
- **Library:** 400+ exercises with equipment and muscle filters [S]. Custom exercises accept a photo, video or GIF [S]. Built-ins have short looping demo clips [M].
- **Weaknesses:**
  - Pro gating is the top complaint [S].
  - The social feed is noise for solo lifters [M].
  - No Hebrew: the listing shows 12 languages [S].
  - Edge cases confuse PRs, e.g. an assisted pull-up with more assistance counts as a rep PR [S].

### JEFIT (iOS/Android/Watch; Elite $69.99/yr; 1,400+ exercises [S])
- **Core loop:** routine with days → exercise screen with the demo above the logging area (horizontal scroll) → log sets → interval/rest panel [S].
- **Set logging:**
  - Pre-fills suggested or previous weights and reps; a set completes in 1–2 taps [S].
  - Set types [S].
  - An "AI" suggests next weights and reps [S].
  - "Autoplay" is a guided mode that runs preset intervals and logs automatically [S].
- **Rest timer:** switches to the rest timer automatically after you log a set, and you adjust it on the panel [S]. The watch app shows the set count and rest timer on the Lock Screen [S]. Watch timer freezes are reported [S].
- **Charts:** per-exercise performance graphs, a calendar, "record breaker" instant notifications [S].
- **Library:** 1,400 exercises with animations or HD video [S].
- **Weaknesses:**
  - Ads on the free tier; UI "busy" or "cluttered" [S].
  - Sync bugs between iOS and web; exercises missing from counts [S].
  - A Mar 2026 review complains of "artificial delays and cute animations during calculations". This is an anti-pattern to avoid [S].

### Fitbod (iOS/Android/Apple Watch/Wear OS; $15.99/mo or $95.99/yr [S])
- **Core loop:** algorithm generates today's workout from recovery, equipment profile and goals → you log the prescribed sets → swap any exercise [S].
- **Set logging:** sets are pre-filled with recommended weight × reps; tap to complete [M]. Logging RIR refines "Estimated Strength" (e1RM, or a one-set max for bodyweight) [S].
- **Rest timer:**
  - Live Activity: current exercise, rest timer, duration, set progress [S].
  - Watch: up to 9 sets per exercise, haptic and audio cues [S].
  - **Bug:** with Always-On the timer pauses when the screen dims [S].
  - On Wear OS, logging a set on the watch does not start the rest timer [S].
  - **Lesson:** compute the timer from an absolute end timestamp, never from ticks.
- **Charts:** Estimated Strength, Weight, Volume, Reps, Distance, Time [S]. A muscle recovery heatmap shows 0–100% per muscle on the Body tab and can be edited [S].
- **Program model:** generated daily, with multiple gym profiles for equipment [S].
- **Library:** 1,500–1,600 exercises, demos filmed with real trainers [S].
- **Weaknesses:** a black box, "not built to coach you" [S]. Custom exercises can't be edited after creation [S]. Expensive.

### Boostcamp (iOS/Android; free logger and library, Pro about $59.99/yr [S])
- **Core loop:** pick a program (11–14k community and coach programs, structured Week N / Day N) → today's day → log [S].
- **Set logging:**
  - Shows target sets × reps and the last logged weight [S].
  - "Next session's weight is already there once you hit your reps" [S].
  - "Quick Single Workout" repeats any previous session in one tap [S].
  - RPE keypad: RPE 6–10, each with a reps-in-reserve hint, and the app advises "rate before resting" [S].
- **Rest timer:** automatic, per-exercise or default, or started by hand [S]. iOS Live Activity and Dynamic Island show the current set and countdown; **Android uses an ongoing notification with time remaining** [S].
- **Progression:** Pro auto-progression holds the weight when logged RPE exceeds the target, and applies double progression to rep-range sets [S].
- **Library:** step-by-step guides, muscle diagrams and video demos [S].
- **Weaknesses:**
  - No Apple Watch or Wear OS app (per its FAQ; another Boostcamp page contradicts this) [S].
  - Reported bugs; building your own program is limited [S].

### Alpha Progression (iOS/Android; $12.99/mo, $79.99/yr, 14-day trial [S])
- **Core loop:** a plan generator builds a periodized plan from the gym's equipment profile and your muscle priorities → each working set shows a recommended weight × reps → log reps (and optional RIR) [S].
- **Set logging:** recommendations use previous performance, sets already done today, targets and **the weights you actually have** [S]. RIR is optional and not needed by the algorithm [S].
- **Rest timer:** present [M]. Lock-screen behaviour unknown.
- **Charts:** charts and stats are Pro [S].
- **Program model:** generated splits with periodization and built-in deloads (Pro) [S].
- **Library:** about 795 exercises, **filmed in a real gym, "no AI animations"**. They position this against animations. Each exercise is rated for muscle-building potential [S].
- **Weaknesses:** core value is paywalled [S]. The UI is dense [M].

### Liftosaur (iOS/Android/web; free core, Premium $39.99/yr with Watch, graphs and plate calculator [S]; open source AGPL, Preact/TS, uPlot charts [S])
- **Core loop:** program written in **Liftoscript**, a text DSL for weeks, days, sets and progression rules → the app computes today's weights → log [S]. 61 built-in programs (GZCLP, 5/3/1…) [S].
- **Rest timer:** appears when you finish a set; set globally or per program exercise [S].
- **Helpers:** equipment-aware rounding (the plates you own) and a plates-per-side calculator [S].
- **Charts:** user-defined graphs of weight or volume per exercise or per muscle group, with bodyweight overlay [S].
- **Program analysis:** a muscle map of the day or whole program. The web editor shows weekly sets and volume per muscle and the week-to-week undulation of volume and intensity [S].
- **Library:** minimal, no demos [M].
- **Weaknesses:** steep learning curve [S]. Utilitarian UI [M].

### FitNotes (Android only; free, no ads, no IAP [S])
- **Core loop:** calendar day → add exercise → log weight and reps on a per-exercise screen with +/- steppers and Save [M]. Calendar filters [S].
- **Records and data:** PRs tracked automatically. CSV export, bodyweight tracker, goals such as a 1RM target, 1RM/percentage calculator [S].
- **Rest timer:** FitNotes 2 (the separate iOS app) has a rest timer with notification and Lock Screen option [S]. Android behaviour unknown.
- **Weaknesses:**
  - Dated UI [M].
  - Data entry takes unnecessary effort (Japanese review) [S].
  - No cloud sync beyond backups [M].
  - Beloved anyway for zero friction and no monetisation [S].

### Setgraph (iOS/Android; free with Pro [S])
- **Set logging:** **swipe right on a logged set to duplicate it as a new row below** [S].
- **Rest timer:** "Next Set Due" notification. You can **repeat the last set from the notification** and control the timer from the Lock Screen or Dynamic Island [S].
- **Charts:** a strength graph of weight and rep trends, a 1RM % table, Epley or Brzycki formula [S].
- **Weaknesses:**
  - Shallow analysis; finicky folders [S].
  - The free limit cuts in mid-workout [S].
  - A report of total history loss [S].
  - Older reviews ask for a timer [S].

### StrongLifts 5x5 (iOS/Android/Watch; free core plus Pro [S])
- **Core loop:** fixed **Workout A / Workout B alternation**, chosen automatically [M]. Weights increase only when every set is completed [S].
- **Set logging:** **tap a set circle once = target reps done. Each extra tap counts down (5→4→3…→blank→5)**. A 0 blocks the next weight increase [S].
- **Rest timer:**
  - Starts automatically after a set and adjusts to performance [S]. From memory: about 90 s if easy, 3 min if hard, 5 min after a failed set [M].
  - Live Activities and Dynamic Island show rest time and the next set [S].
  - Watch notifications [S].
  - Several support articles cover Android/Xiaomi timer loss [S].
- **Helpers:** warm-up tab with automatic sets; plate calculator per side, also on the watch [S].
- **Deloads:** a configurable deload after N failures (e.g. 15% after 2). **Break detection: if you haven't lifted for a week or more, a deload card with a % slider appears** [S].
- **Weaknesses:** narrow program focus; Pro paywall; some deload bugs [S].

### Gymshark Training
- **Status:** maintenance only, "no fixes or new features". Removed from Google Play, still on iOS in most regions [S].
- **Features:** 700+ movement library; logs sets and 1RMs; Apple Health [S].
- **Lesson:** a content-first brand app with weak logging gets abandoned. Logging is the core.

### Notable 2025–2026 entries
- **MacroFactor Workouts** (Stronger By Science; $71.99/yr, no free tier):
  - Auto-progression; logs weight, reps and RIR [S].
  - Jeff Nippard technique videos [S].
  - Multiple gym profiles, plate calculator, "smart warm-up planner" [S].
  - Feb 2026: **rest notifications now fire on silent or while music plays** [S].
  - Lock Screen and Dynamic Island Live Activities were "finishing touches" in Feb 2026 [S].
- **Hevy Trainer** (Feb 2026): see Hevy above.
- **smolLifts:** recovery dashboard (Pro); imports from Hevy and Strong [S].
- **Liiift:** a "Power Bar" compares each set to what you usually lift [S].
- **Gravl:** AI plans, AI form checker, offline warm-up videos [S].
- **RP Hypertrophy:** after each session you rate pump, soreness, joint pain and workload, and next week's sets adjust [S].
- **3D benchmark (not a logger): Muscle & Motion**
  - Rotate, zoom and focus a 3D body [S].
  - 1,200+ 3D exercises "from multiple angles" with engaged muscles shown [S].
  - "Common mistakes and dos/don'ts" videos [S].
  - $89/yr [S].
  - **Has no training log**: a review complains about exactly this [S].
  - Nobody combines a serious logger with rotatable 3D demos.

---

## (1) Feature matrix
STR=Strong, HEV=Hevy, JEF=JEFIT, FIT=Fitbod, BST=Boostcamp, ALP=Alpha Progression, LFT=Liftosaur, FN=FitNotes, SG=Setgraph, SL=StrongLifts, GYS=Gymshark, MFW=MacroFactor Workouts.

Legend: ✓ = yes, P = Pro only, ~ = partial, ✗ = no, ? = not verified.

| Feature | STR | HEV | JEF | FIT | BST | ALP | LFT | FN | SG | SL | GYS | MFW |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Inline previous values per set | ✓ | ✓ | ✓ | ~ (recommended) | ✓ | ✓ (+rec.) | ~ (computed) | ~ | ✓ | ~ (program) | ? | ✓ |
| ≤1-tap "repeat target" set | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✗ | ✓ swipe | ✓ tap | ? | ? |
| Set types W/D/F | ✓ | ✓ | ✓ | ? | ? | ? | ? | ? | ? | ~ warm-up | ? | ✓ |
| RPE / RIR | RPE | RPE | ? | RIR | RPE 6–10 | RIR | ✓ [M] | ✗ | ? | ✗ | ✗ | RIR |
| Auto-start rest timer | ✓ | ✓ per-exercise | ✓ | ✓ | ✓ per-exercise | ✓ [M] | ✓ per-exercise | ? | ~ | ✓ adaptive | ? | ✓ |
| Countdown outside app (Lock Screen / notification) | ? | ✓ iOS+Android | ✓ (watch-linked) | ✓ iOS | ✓ iOS LA, Android notif | ? | ? | ? | ✓ LA, actions | ✓ LA/DI | ✗ | ~ (2026) |
| Watch app | ✓ AW | ✓ AW | ✓ | ✓ AW+Wear | ✗ | ? | P | ✗ | ? | ✓ | ? | ~ |
| Plate calculator | ✓ | ✓ | ? | ? | ✓ | ~ (available weights) | P | ✓ [M] | ? | ✓ | ✗ | ✓ |
| Warm-up calculator | ✓ | ✓ 40/60/80 | ? | ? | ? | ? | ? | ? | ? | ✓ | ✗ | ✓ |
| e1RM chart | ✓ | ✓ | ✓ | ✓ | ? | P | P | ✓ [M] | ~ | ✓ | ~ | ✓ |
| Rep-records table | ✓ [M] | ✓ | ? | ✓ history | ✓ PR page | ? | ? | ✓ [M] | ✓ | ? | ✗ | ✓ PRs |
| Live PR alert | ~ end summary | ✓ banner | ✓ | ? | ? | ? | ? | ✗ | ? | ? | ✗ | ? |
| Muscle volume / heatmap | ✗ | P body map | ? | ✓ recovery | ✗ | ✓ | ✓ | ✗ | ✗ | ✗ | ✗ | ✓ |
| Split model | templates + folders | folders / routines / Trainer | routine days | generated | Week/Day program | generated periodized | scripted weeks/days | ad-hoc | folders | fixed A/B | guided | routines + programs |
| Automatic next-day rotation (A→B→C) | ✗ | ~ (Trainer) | ~ | n/a | ✓ | ✓ | ✓ | ✗ | ✗ | ✓ | ✗ | ✓ |
| Auto progression | ✗ | P (Trainer) | ~ AI | ✓ | P | P | ✓ (DSL) | ✗ | ✗ | ✓ LP + deload | ✗ | ✓ |
| Exercise demos | img/anim [M] | loops [M] | anim/video | filmed video | video + muscle diagram | filmed 795 | ✗ | ✗ | ✗ | 5 lifts [M] | video | Nippard video |
| Rotatable 3D | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ |
| Free tier limit | 3 templates | 4 routines, 3-mo graphs | ads | trial | generous | thin | core free | all free | limits | core free | free (dead) | none |
| Hebrew / RTL | ? | ✗ (12 langs) | ? | ? | ? | ? | ? | ? | ? | ? | ? | ? |

Only the Muscle & Motion app (not a logger) offers rotatable 3D, and no Hebrew UI turned up for any of these apps.

---

## (2) Top 25 features for a serious lifter (ranked)
1. **Sub-2-tap set logging with prefill.** Last session's values appear as placeholders, and ✓ on an empty row accepts them. This decides whether logging is used at all.
2. **Visible "beat this" target in every row.** Previous weight × reps plus today's target (e.g. "+1 rep" or "+2.5 kg"). This is progressive overload made visible.
3. **Automatic per-exercise rest timer with a live notification countdown.** ±15 s, Skip, and sound or vibration that works on silent and with music (the MacroFactor fix). Rests vary from 60 s (isolation) to 180 s (compounds).
4. **Split-aware home screen: "Next: B".** Automatic A→B→C rotation with "last done N days ago" and a manual override. The user trains A/B.
5. **Per-exercise charts:** e1RM, heaviest weight, best-set volume, session volume, total reps, with a range picker (1M/3M/1Y/All) and PR markers. This is the "see development" request.
6. **Live PR detection** (banner and haptic, typed: weight, e1RM, volume, reps) plus a rep-records table for 1–20 reps.
7. **Edit everything:** past workouts, sets, dates, exercise order, swap an exercise mid-session, undo. The user explicitly asked for this.
8. **Set types W/D/F.** Warm-ups excluded from PRs and volume. No rest timer before a drop set (Hevy rule).
9. **Machine and cable settings memory** per exercise: seat height, pad, pin, pulley height, attachment. The user's program is about 70% machines and cables; nobody models this well. Today it exists only as free-text notes.
10. **Rep ranges with double-progression suggestions,** e.g. "4×(8–12): all sets hit 12 → +2.5 kg next time".
11. **Bodyweight and assisted exercise types.** Pull-ups ×8 sets at bodyweight, later with added load; volume and e1RM include bodyweight.
12. **Exercise demo plus form cues** (setup, execution, breathing, common mistakes, a recommended angle such as decline bench), reachable in one tap from the live workout.
13. **Per-equipment increments and units:** a stack with 5 kg steps vs 2.5 kg plates vs 1–2 kg dumbbell jumps; kg/lb.
14. **Warm-up calculator** (default 40/60/80% → 5/5/3, editable) and a **plate calculator** using the user's bar and plates.
15. **Supersets with auto-advance** (Hevy's Smart Superset Scrolling).
16. **Optional RPE/RIR** as a fast chip row, not a keyboard.
17. **Finish summary:** duration, volume, sets, PRs, deltas vs last time of the same day type, then "Update routine targets?".
18. **History calendar and consistency heatmap,** plus streaks by week (not by day, which punishes rest days).
19. **Weekly sets per muscle group** with a body map (Hevy Pro, Liftosaur, MacroFactor have this) to catch imbalances.
20. **Crash-safe workouts:** auto-save every input, resume after the app is killed, keep the screen awake.
21. **Offline-first, account-free, with export/import:** CSV/JSON export, plus importing Strong and Hevy CSVs to lower switching cost.
22. **Timed sets** (abs, planks) with an inline stopwatch, and unilateral L/R logging.
23. **Break or deload detection:** after 7+ days off, offer a −10% card with a slider (StrongLifts).
24. **Bodyweight and measurement tracking** charted alongside lifts (Liftosaur overlay).
25. **Exercise notes:** a sticky per-exercise note shown every session (cues, pain flags) and a per-session note.

---

## (3) Ten UX patterns to copy, and exactly how
1. **Strong/Hevy set grid.**
   - Columns: SET | PREVIOUS | KG | REPS | ✓, at least 48 dp tall, tabular-nums.
   - PREVIOUS is a grey "60 × 8". Tapping it copies the values into the row.
   - Empty inputs show the previous or target value as grey placeholder text. ✓ on empty inputs commits the placeholder.
   - A committed row gets a subtle tint, the numbers turn full contrast, and the ✓ fills.
   - In Hebrew the grid mirrors (✓ on the left), but each number and unit stays an LTR bidi island (`<bdi>` / `dir="ltr"`).
2. **Set-number menu (Hevy).** Tap the set number for a bottom sheet: Normal / W warm-up / D drop / F failure. The badge shows the letter in a distinct hue. W and D are excluded from PRs and the timer is skipped before D.
3. **Rest chip on each exercise card (Hevy).**
   - The chip "⏱ 2:00" sits under the exercise name and opens a sheet (Off, 0:30–5:00 in 15 s steps).
   - It auto-starts on ✓, except before a drop set and after the last set of the last exercise.
   - Seed defaults by category: 150–180 s for compounds, 60–90 s for isolation.
4. **Docked rest pill and notification mirror.**
   - The bottom pill shows a progress ring, mm:ss, −15, +15 and Skip, plus "Next: set 3 · 80 kg × 8".
   - Haptic tick at 10 s, strong pattern at 0.
   - The Android notification shows the same thing using a chronometer countdown with `setWhen(endAt)`, so no per-second updates are needed. Actions: −15 / +15 / Skip / "✓ next set" (Setgraph logs from the notification).
   - At zero, a heads-up alert: "Time — Bench, set 3".
   - Always derive remaining time from the absolute `endAt` (avoids Fitbod's paused-timer bug).
5. **Live PR banner (Hevy).** On ✓, if the set beats a record, slide in a compact banner such as "New e1RM · 102.5 kg" with a medium haptic, and stamp a small trophy glyph on the row. No confetti.
6. **StrongLifts tap-to-decrement.**
   - For a set with a target (e.g. 4×10), one tap on ✓ logs the target. Tapping the reps cell cycles down (10→9→8…) without opening a keyboard.
   - Long-press opens a numeric pad.
   - The pad has a large ± stepper for weight sized by the equipment increment.
7. **Setgraph swipe gestures.** Swipe the set row toward the end edge to duplicate it below (e.g. a 9th pull-up set). Swipe toward the start edge to delete, with an Undo snackbar. Directions follow RTL.
8. **Finish and update routine (Hevy/Strong).** A summary sheet with deltas vs last time and PR list, then a toggle "Update next targets from today" (default on). Reuse Hevy's split of "Update routine" vs "Keep original" for structural changes.
9. **Boostcamp effort chips.** After ✓, optionally show a one-row chip strip "RIR 0 · 1 · 2 · 3 · 4+" that auto-dismisses in 4 s. Copy "rate before you rest" as the microcopy.
10. **Strong exercise detail tabs.**
    - Demo (3D + cues) / History (sessions as compact set lists) / Charts / Records (rep-max table).
    - Opened by tapping the exercise name inside a live workout, as a sheet so the timer keeps running.
    - Add Hevy's ⋯ menu entries: Add warm-up sets, Plate calculator (also as a keyboard accessory on the weight field), Replace exercise, Superset with…

---

## (4) Eight differentiators we can win on
1. **Rotatable 3D demo inside the logger.**
   - No tracker has this. Muscle & Motion has 3D but no log, and Alpha Progression explicitly markets filmed "no AI animation" video.
   - Win on quality: a stylized (not uncanny) mannequin, target muscles highlighted (primary and secondary), preset cameras (front, side, 45°, top) plus free orbit, 0.5×/1× speed and a scrubber, cues and "common mistakes" pinned to body parts.
   - It must open in under 300 ms from a set row.
2. **Hebrew-first RTL with full English.** Hevy ships 12 languages with no Hebrew, and I found Hebrew in none of the others. Correct bidi for numbers and units, Hebrew exercise names plus English aliases in search, Hebrew-tuned typography.
3. **Android-first background timer.**
   - Competitors are iOS-first. Strong's Android build draws most of its complaints, and StrongLifts has support articles on Android/Xiaomi timer loss.
   - Ship an ongoing chronometer notification with actions on all Android versions.
   - On Android 16+, request promotion to a Live Update for a status-bar chip countdown. Per the Android docs this requires: ongoing, a content title, standard/BigText/Progress style, no custom RemoteViews, not colorized, `POST_PROMOTED_NOTIFICATIONS`, and `setRequestPromotedOngoing`. The chip is driven by `setWhen` with a chronometer countdown [S].
   - Make the end alert fire on silent or with music (MacroFactor fixed this only in 2026).
4. **Free, no account, offline, with no artificial caps.** Competitors cap routines (Hevy 4, Strong 3), limit graph history (Hevy 3 months), or have no free tier (MacroFactor). Add one-tap JSON/CSV export and Strong/Hevy CSV import to win switchers.
5. **Machine- and cable-native modelling.**
   - Per-exercise setup memory (seat, pad, pin, pulley notch, attachment) shown at the top of the card.
   - Stack-based increments; cable exercises can be one or two handles.
   - The user's program (pec deck, rope pushdown, overhead cable extension, cable laterals, face pull, leg press/extension/curl, ab/adductor, back extension) is exactly what barbell-first apps model badly.
6. **A split model built for A/B/ABC, not calendars.**
   - The home screen shows "Next: B · Back + Biceps + Legs · last done 3 d ago". Rotation is automatic, with "Do A instead" and skip.
   - Per-exercise set counts (pull-ups 8, everything else 4) are honoured in templates.
   - Ships pre-seeded with the user's real program.
7. **Transparent progression coaching.**
   - Inline, explained double progression, e.g. "Last: 12/12/11/10 @ 40 kg → today aim 12 on sets 3–4; at 12×4 we'll suggest 42.5".
   - Black-box paid engines (Fitbod, Alpha Pro, Hevy Trainer Pro) are the alternative.
   - Plus break-detection deload and plateau flags ("e1RM flat for 4 sessions").
8. **Calm, crafted, non-generic design and speed.**
   - Users praise Strong for polish and FitNotes for zero friction, and slam JEFIT for clutter and "artificial delays and cute animations".
   - Use motion only for state change (row commit, PR, timer). No spinners for local data. Under 100 ms response on every tap.
   - Typographic, data-dense screens with tabular numerals, one accent colour, and charts with e1RM trendline plus PR dots.
   - No feed, ads or upsell interruptions.
