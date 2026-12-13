# Workout screen and notification: critique (9 December 2026)

Two independent reviews of Spotter 2.0 during a workout, written for the v3 redesign (docs/V3-WORKOUT-UX.md).
The owner (translated): "The screen during a workout: critique it harshly and improve it so it is fun, intuitive and easy to use. Also what shows in the notification shade: this is very important, because that is where I will be most of the time."
Screenshots referenced below were taken in the lead's session scratch space and are not committed.

## 1. In-app (focus mode and classic)

**Verdict.** Today the live-workout screen is solidly engineered: state survives reloads, undo works, numbers are bidi-isolated correctly, and targets are 44 px or more. But it is built for someone staring at the phone, not for a lifter who glances at it between sets or, as the owner says, runs the workout from the notification shade. It is neither fun nor glanceable. The three biggest problems are below. (1) Every set costs TWO actions, "התחלת סט" and then "סיום סט", in the app and in the mirrored notification. That is 64 taps for the 8x4 workout A, against 32 in classic, Strong or Hevy, and two trips to the shade per set. If the owner forgets the start tap, they need two taps in a row after the set, and the rest timer meanwhile calls that set time "overtime". (2) The screen's visual weight is upside down. A blank near-white slab (near-black in light mode) takes 42–55 % of the screen (503 px tall at 412x915) and carries only a 28 px label. The rest countdown is a 64 px font with a 3D figure and barbell drawn behind it. The working state ("0:08" set timer) and the rest state ("0:44" countdown) look the same from 1 m, and the last 10 s of rest change nothing in focus mode. The rest screen also packs 11 controls and shows two different sets' numbers side by side (the logged set in the steppers, the next set on the button). (3) It neither protects nor rewards the owner. A fat-fingered 725 kg (meant 72.5) is logged without question, announced as a new PR, copied into sets 2–4 and shown in the summary as "+655 kg". The real PR moment is a 4-second strip at the top that covers the menu. There is no exercise-complete moment, and the done view puts a green check next to "27 סטים דולגו".

### Findings

1. **[critical] Focus mode, every set: ready/rest → working → rest (big button). Same model in the notification actions.**
   - Problem: Each set needs two taps: start the set, then finish it. For a lifter the start tap only feeds a set timer they never look at. It doubles the taps: finish set, rest, next set at the same weight costs 2 taps in focus mode versus 1 in classic, Strong and Hevy. For an 8x4 workout that is 64 taps instead of 32, plus finish (1) and summary (1). From the lock screen it means two separate wake-and-pull trips per set ('התחלת סט', then 'סיום סט'). If the start tap is forgotten during rest, the screen keeps counting '+1:30' overtime while the set is actually happening. After the set, two taps in a row are needed, and the logged set time is about 0 s.
   - Evidence: workout-app/src/features/focus/machine.ts:567-600 (tap: ready|rest → working, working → log); workout-app/src/features/focus/FocusMain.tsx:74-79; workout-app/e2e/focus.spec.ts (tapTo pairs per set); android res values-iw/workout_session.xml:27-28 (ws_action_finish 'סיום סט' / ws_action_start 'התחלת סט'); docs/V2-SPEC.md §6; screenshots /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/ux-critique/app/F-he-dark-412-04-working.png and F-he-dark-412-08-rest-overtime.png. Benchmark: Strong and Hevy log a set with one check tap and start the rest automatically.
   - Fix: Make one tap log the set. In rest and in the new GO state, the big button reads '✓ סט 2 בוצע / ✓ Set 2 done' with '70 ק״ג × 10' under it. It logs the set with those values and starts the next rest. When the rest ends, enter GO automatically, with set time counted from the rest's end. Keep explicit start and stop only for timed holds ('▶ התחלת החזקה / Start hold', '■ סיום החזקה / End hold'). The machine change: TAP in rest = start + log in one undoable step. The same change goes to the notification: the rest-state primary action becomes '✓ סט 2', so one trip to the shade per set. Coordinate with V3 §7.1, where Garmin laps start at 'ready/rest → working': emit the set start at rest end, or at the log tap when the rest was cut short.

2. **[critical] Weight entry everywhere: focus AdjustSheet and rest steppers, classic keypad, PR detection, summary**
   - Problem: There is no plausibility check. Typing 725 instead of 72.5 (a missed '.' key with a sweaty thumb) is accepted. It is announced as 'שיא חדש: 725 ק״ג × 10', carried as the target for sets 2–4 (the button says 'התחלת סט 2 · 725 ק״ג × 10', and classic ghosts read 725), and shown in the summary as a personal record '+655 ק״ג'. That pollutes progression, the e1RM charts and every PR from then on.
   - Evidence: /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/ux-critique/app/X-typo-dark-02-ready-725.png, X-typo-dark-03-rest-725-pr.png, C-he-dark-412-05-rest-dock-start.png, C-he-dark-412-16-finish-sheet.png (volume 23,200 ק״ג), C-he-dark-412-17-summary.png; no guard exists in the code (grep for plausib/outlier/sanity in src finds none); workout-app/src/features/workout/logic.ts:328 prsForLiveSet has no bounds.
   - Fix: Confirm inline before logging or announcing a PR when the weight is more than 1.5x (or more than 30 kg above) the last or target load, or the reps are more than 2x the top of the range. Copy: '725 ק״ג? בפעם הקודמת 70 ק״ג' with chips [72.5 ק״ג] [725 ק״ג, זה נכון]; en: '725 kg? Last time 70 kg' [72.5 kg] [725 kg, that's right]. Default focus on the likely correction. Never carry an unconfirmed outlier to later sets, and never announce it as a PR.

3. **[major] Focus: working vs rest, and the last 10 s of rest**
   - Problem: From 1 m the two most frequent states look identical: white m:ss numerals in the same place over the same white slab. Working shows only a small 15 px 'זמן הסט' label. The rest phase name is screen-reader only, and the phaseWorking/phaseReady strings are never shown. During the set, the hero is the set timer, the least useful number then. The thing to lift ('70 ק״ג × 10') shrinks to 22 px. In the last 10 s of rest nothing changes in focus mode. Classic does have a warning ('כמעט נגמר' and a yellow bar), so the two modes disagree.
   - Evidence: F-he-dark-412-04-working.png vs F-he-dark-412-05-rest-start.png vs F-he-dark-412-07-rest-last10.png (0:07 looks the same as 0:44) in /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/ux-critique/app/; workout-app/src/features/focus/FocusMain.tsx:431-484 (RestHero has no warn state), :372-428 (WorkingHero hero = set timer); classic workout-app/src/features/timer/DrainBar.tsx:21 WARN_SECONDS=10, C-he-dark-412-07-rest-dock-last10.png.
   - Fix: Give each phase its own colour, readable without reading text. REST: dark background, countdown is the hero, label 'מנוחה / Rest'. LAST 10 s: countdown digits and bar turn the accent yellow, label 'עוד 10 שניות / 10 seconds left', one light haptic at -10 s. GO (rest over, set on): yellow button and a 4 px yellow top edge, hero = the TARGET '70 ק״ג × 10' at 110 px or more, small 'המנוחה נגמרה לפני 0:42 / Rest ended 0:42 ago'. Drop the set timer from the hero.

4. **[major] Focus main screen layout, all states (FocusMain bottom block + view.ts BUTTON_SHARE)**
   - Problem: The brightest, biggest element carries the least information. The button is 380x503 px in ready, 380x479 in working and 380x388 in rest at 412x915 (55/52/42 % of the height). It is a near-white slab in dark mode (glare between sets) and a black slab in light mode, with only a 28 px label. The rest countdown is a 64 px font (about 46 px tall digits), the same at 360 and 412. The next set's load sits as 16 px text inside the slab. The eye lands on the slab first in every state.
   - Evidence: Measured via DOM at 412x915: hero font 79 px ready, 63 working, 64 rest; button 503/479/388 px. At 360x780: rest button 253 px, hero 64 px. Code: workout-app/src/features/focus/view.ts:133 BUTTON_SHARE=0.55, :137 HERO_COMFORT_PX=64. Screenshots: F-he-dark-412-02-ready-set1.png, F-he-light-412-05-rest-start.png, F-he-dark-360-05-rest-start.png.
   - Fix: Rebalance. Button 26–30 % of the height (at least 200 px, still full width in the bottom third). Rest countdown font 150–180 px at 412x915 and at least 120 px at 360x780. Show the next set's load at 22 px or more on the button. In dark mode use a tonal button during REST and the yellow fill only in GO, so the slab never glares while resting.

5. **[major] Focus rest screen: quick-entry steppers + button**
   - Problem: There are 11 controls on one screen: minimise, menu, +30, end rest, reps −/+, weight −/+, big button, undo, details. The steppers edit the set just LOGGED while the button shows the NEXT set, so two weights sit side by side. Worst case is the exercise change: the header says 'לחיצת חזה בשיפוע שלילי' and the button '65 ק״ג × 12', while the steppers show 70/10 for the flat bench set 4. The only link is a 13 px caption. The owner will 'fix the decline weight' and corrupt the flat-bench log. The reps '+' and weight '−' are 12 px apart with opposite signs (reps+ x229–285, weight− x169–217), an easy mis-tap with a sweaty thumb. 'סיום מנוחה' duplicates what the big button already does.
   - Evidence: F-he-dark-412-11-rest-next-exercise.png, F-en-dark-360-08-rest-next-exercise.png ('Barbell Bench Press · Set 4 logged' above 70, button 'Start set 1 · 65 kg × 12'), crop /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/ux-critique/c-rest2x.png; workout-app/src/features/focus/components/RestPanel.tsx:333-371; Material spacing guidance https://m3.material.io/foundations/designing/structure and Android touch targets https://developer.android.com/guide/topics/ui/accessibility/apps#large-controls
   - Fix: Collapse the logged set into one card that is clearly in the past: '✓ סט 1 נרשם · 70 ק״ג × [−] 10 [+]' / '✓ Set 1 logged · 70 kg × [−] 10 [+]'. Only reps (the 90 % correction) is inline. Tapping the weight opens the keypad. On an exercise change, prefix the card with the old exercise's name and give it a muted tint. Remove 'סיום מנוחה' (the big button already ends the rest). Keep +30 (and add −15) on one row with 16 px or more between controls of different fields.

6. **[major] Focus done view (DoneView) and its title**
   - Problem: '26/27 סטים דולגו' sits beside a GREEN success check. In the variant with the last-set correction (the normal one), the warning that skipped sets are discarded on finish is not shown at all. One tap on the giant 'סיום אימון' then silently drops them. The progress counter also shrinks the total when skipping ('6/6 סטים'), so skipping looks like finishing.
   - Evidence: F-he-dark-412-26-done.png, F-he-light-412-26-done.png, crop /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/ux-critique/c-done2x.png; workout-app/src/features/focus/components/DoneView.tsx:39-53 (body with doneSkippedBody only in the non-correction branch; CheckCircleIcon text-success in both).
   - Fix: All logged: '✓ אימון A הושלם / Workout A complete'. With skips: an amber icon, '6 סטים נרשמו · 26 דולגו / 6 sets logged · 26 skipped', and always the line 'סטים שדולגו לא יישמרו / Skipped sets won't be saved'. Add a secondary 'חזרה לסטים שדולגו / Back to skipped sets'. Keep the original total in the progress line ('6/32').

7. **[major] Focus top bar ⋯ menu, +30 / end-rest row**
   - Problem: In Hebrew the ⋯ menu sits at the top-LEFT corner (8,6), the hardest spot for a right thumb on a 6.7-inch phone. Everything that is not the big button lives there: skip set, skip exercise, list, undo, full log, end. '+30' and 'סיום מנוחה' sit at y≈266 px, the top third. Undo is the only secondary action in the thumb zone.
   - Evidence: DOM measurements, rest at 412x915: menu [8,6 44x44], +30 [338,266], end rest [16,266]; F-he-dark-412-12-menu.png; thumb-zone research https://www.uxmatters.com/mt/archives/2013/02/how-do-users-really-hold-mobile-devices.php
   - Fix: Move every action into the bottom 40 %: a bottom utility row '⋯ עוד / More' · '↶ ביטול · סט 1 נרשם' · 'פרטים ⌃', and the −15/+30 row directly above the big button. Keep only minimise and the progress line in the top bar.

8. **[major] Focus: swap exercise, machine taken**
   - Problem: In a commercial gym 'the machine is taken' is a weekly event. Replace is NOT in the focus ⋯ menu (classic has it first). It sits at the very bottom of Details, after 9 technique cues, the setup card, the sets list, previous sessions and notes. There is no 'do it later' either. 'דילוג על התרגיל' discards the sets. The swap list ranks the flat bench (already 4/4 done today) second for the decline bench, and its 'recent' section shows unrelated machines (hip adduction, leg curl).
   - Evidence: F-he-dark-412-12-menu.png (no swap), F-he-dark-412-16-details-swap-visible.png, F-he-dark-412-17-swap-sheet.png, C-he-dark-412-14-exercise-menu.png ('החלפת תרגיל' first); workout-app/src/features/focus/components/FocusMenu.tsx:54-61; FocusDetails.tsx:165. Benchmark: Fitbod puts replace on the exercise card itself.
   - Fix: Menu order: 'החלפת תרגיל / Replace exercise', 'אחר כך / Later' (description 'התרגיל עובר לסוף האימון / Moves to the end of the workout'), 'דילוג על הסט', 'דילוג על התרגיל', 'רשימת התרגילים', 'יומן מלא', 'סיום אימון'. In the swap list, hide exercises already done today and rank by same muscle first, then equipment type.

9. **[major] Reward moments: set logged, PR, exercise complete, workout complete (focus + summary)**
   - Problem: Logging a set gives the same light haptic as starting one, and the dot fills. The PR moment is a one-line strip at the very top for 4 s. The owner's eyes are on the bottom button, and the strip covers minimise and the menu (pointer-events-auto). The last set of an exercise just slides into a small 'התרגיל הבא' label: no 'bench done 4/4, +120 kg volume'. The 'last set' and 'then X' strings exist but are never shown. The summary is 'calm' by design: duration, sets, volume and a delta per exercise. There is no workout count or streak, no volume against the last A and no completion moment. None of this is fun.
   - Evidence: X-pr-dark-03-rest-pr-banner.png, F-he-dark-412-11-rest-next-exercise.png, F-he-dark-412-27-summary.png in /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/ux-critique/app/; workout-app/src/features/workout/components/PRBanner.tsx:25 (4000 ms), :47 (pointer-events-auto over the top bar); focus/strings.ts lastSet/afterThis/nextSet unused (grep: no references outside strings.ts); SummaryPage.tsx header comment 'Calm'. Benchmarks: Hevy and Strong show PR medals at the moment of logging and a workout-complete screen with the workout count; closing a ring on Apple Watch is a short haptic plus animation moment.
   - Fix: (a) Set logged: the button morphs into a check in 250 ms with a success haptic (two pulses). If reps or load beat last time, a line on the logged card: 'חזרה אחת יותר מהפעם הקודמת / One rep more than last time'. (b) PR: the logged card turns gold for the whole rest: 'שיא חדש · 77.5 ק״ג × 10 · ‎+2.5‎ ק״ג / New record · 77.5 kg × 10 · +2.5 kg', heavy plus success haptic, no strip over the top bar. (c) Exercise complete: one line at the top of the next rest, '✓ לחיצת חזה הושלמה · 4/4 · ‎+120‎ ק״ג נפח / Bench press done · 4/4 · +120 kg volume'. (d) Last set tag: 'סט אחרון / Last set'. (e) Workout complete hero: 'אימון A הושלם', with 'אימון שלישי השבוע / 3rd workout this week', PRs, and volume against the last A in %.

10. **[major] Focus 3D backdrop (all non-done states)**
   - Problem: The exercise figure, the bench, the rack and the plates are drawn behind the hero numerals and the steppers with a 78 % scrim, so they stay at about 22 % strength. In light mode the grey line art crosses '0:07', '70' and '2:29'. In the pull-up the body runs through '1:58'. That costs legibility at arm's length in bright gym light. It also runs WebGL at 30 fps for the whole workout with the screen kept on.
   - Evidence: F-he-light-412-07-rest-last10.png, F-he-light-412-22-rest-after-pr-set.png, X-bw-dark-04-rest-pullup.png, crop /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/ux-critique/c-rest2x.png; workout-app/src/features/focus/components/FocusBackdrop.tsx:21 (h-[64%]), :40 (bg-bg/78).
   - Fix: Never draw it behind numbers. Remove it from REST and GO. Show it only in Details, or as an optional 96 px tile beside the exercise name in the first-set intro, and leave it out of light mode.

11. **[major] Focus keep-awake + giant button**
   - Problem: Focus mode holds the screen on for the whole workout (keepScreenOn defaults to true) under a button covering half the screen. An unlocked phone in a pocket, face-down on a bench, or brushed by a towel will start or log sets. The owner says the phone is mostly locked or in another app, so screen-on in focus mode serves little and costs battery and accidental taps.
   - Evidence: workout-app/src/features/focus/FocusPage.tsx:48 useKeepAwake(true); workout-app/src/core/repo.ts:51 keepScreenOn: true; https://developer.android.com/develop/background-work/background-tasks/awake/screen-on
   - Fix: Keep the screen on only while it is being used: the last 15 s of rest, 60 s after the rest-end cue, and while the keypad or a sheet is open. Otherwise let it sleep, and the notification takes over. Ignore big-button taps for 500 ms after the screen wakes, and optionally while the native proximity sensor reports 'near'.

12. **[major] App vs notification vs classic: words and controls**
   - Problem: The owner moves between the shade and the app, but each surface speaks differently. App: 'סיום מנוחה' and '+30'. Notification: 'דילוג' (skip what, the rest or the set?) and '+30'. Classic dock: '−15/+15' and skip. Overtime counts up in focus mode but disappears after 2.6 s in classic. After acting from the shade, the undo chip says only 'שינוי מההתראה', not what changed. After leaving and coming back it is a bare 'ביטול', a blind undo.
   - Evidence: values-iw/workout_session.xml:27-31; C-he-dark-412-05-rest-dock-start.png vs F-he-dark-412-05-rest-start.png; workout-app/src/features/timer/useFinishFlash.ts:10 FINISHED_HOLD_MS=2600, C-he-dark-412-09-rest-over-after.png; F-he-dark-412-19-resumed.png (chip 'ביטול' alone); focus/strings.ts undoNotification.
   - Fix: Use one vocabulary on every surface: '✓ סט 2 בוצע / ✓ Set 2 done', '+30', 'דילוג על המנוחה / Skip rest', and the rest-over line 'זמן לסט 2 / Time for set 2'. Use one rest component (±, last-10 s, overtime) in focus mode, classic and the notification. Persist the undo transition, so the chip always names the step: 'ביטול · סט 2 נרשם (מההתראה) / Undo · Set 2 logged (from the notification)'.

13. **[minor] Focus, first set of an exercise with no known load (fresh install, new exercise)**
   - Problem: The app lets the set start without a weight, then opens a modal keypad 'משקל לסט הזה' on 'סיום סט', when the owner is out of breath. The set is not logged until saved, even though the rest panel already supports an unknown '—' weight.
   - Evidence: X-fresh-dark-01-ready-no-weight.png, X-fresh-dark-03-weight-prompt.png; workout-app/src/features/focus/FocusMain.tsx:77.
   - Fix: Log immediately with the weight unknown. In the rest card, highlight the weight field: 'משקל לסט 1? / Weight for set 1?' with '—' and a + that starts at the empty bar.

14. **[minor] Focus ready hero (target)**
   - Problem: The big '70 ק״ג × 10' is a button that opens the editor, but nothing shows it is tappable. The underline appears only in the no-weight state. The owner will not discover how to change today's weight before the set.
   - Evidence: F-he-dark-412-02-ready-set1.png; workout-app/src/features/focus/FocusMain.tsx:350.
   - Fix: Add a visible chip under the target: '✎ שינוי / Change'. Long-pressing the number opens the keypad.

15. **[minor] Focus superset transitions**
   - Problem: Moving to the superset partner (0 s rest) appears as an over-rest: yellow '+0:03', 'אפשר להתחיל את הסט הבא' and 'התרגיל הבא'. Nothing in focus mode says 'superset'. The owner's program has none today, but the editor offers it.
   - Evidence: S-dark-03-focus-after-partner-A.png, S-dark-02-focus-ready-superset.png; workout-app/src/features/focus/machine.ts nextAfter (restSec 0 → rest phase with restEndsAt = now).
   - Fix: For a 0 s rest go straight to GO, labelled 'סופרסט · ‎2/2‎ · בלי מנוחה / Superset · 2/2 · straight on'. Never show overtime for a planned 0 s rest.

16. **[minor] Classic list (full log)**
   - Problem: In RTL the ✓ column sits at the far left, the hardest reach for a right thumb, especially on upper rows. When rest ends, the dock vanishes after the 2.6 s flash with no overtime count and nothing points to the next set. The expanded scoreboard spends its centre slot on pause, which is rarely useful, and has no way to log the set.
   - Evidence: C-he-dark-412-01-list-top.png, C-he-dark-412-09-rest-over-after.png, C-he-dark-412-11-scoreboard.png; workout-app/src/features/workout/components/SetRow.tsx:36 (grid ends with the check column).
   - Fix: Add a sticky bottom bar in classic, '✓ סט 2 · 70 ק״ג × 10', for the next open set, the same action as the focus mode button. Keep the dock after rest end, showing '+0:42 מאז סוף המנוחה / +0:42 since rest ended', until the next tick. Put '✓ סט 2 בוצע' in the scoreboard's centre instead of pause.

17. **[minor] Haptics and sound**
   - Problem: The same light impact fires for start, finish and undo. There is no distinct 'logged' feel and no -10 s tick. Only rest end (3 beeps plus success) and PR (heavy) differ. Under sweat and music, touch is the most reliable channel and it is underused.
   - Evidence: workout-app/src/features/focus/components/parts.tsx:187,261 (tapHaptic for undo and main); workout-app/src/features/timer/cue.ts:80-83; https://developer.android.com/develop/ui/views/haptics
   - Fix: Mapping: log set = success (2 short); undo = light; rest -10 s = one light tick; rest end = existing cue plus a long pulse; PR = heavy then success. All of these follow the existing sound and vibration settings.

18. **[minor] Hebrew / English copy in focus**
   - Problem: Several labels are long, jargon or punitive. 'טווח 6–10' should be '6–10 חזרות'. The overtime pill 'אפשר להתחיל את הסט הבא' is long. 'חריגה מהמנוחה' (screen-reader label) scolds. 'מזעור האימון' is jargon. The undo chip truncates mid-word: 'דילוג על לחיצת חזה במו…'. English 'Range 6–10' and 'Ready for the next set' have the same problems.
   - Evidence: F-he-dark-412-08-rest-overtime.png, F-he-dark-412-23-after-skip-exercise.png; workout-app/src/features/focus/strings.ts:185,190,163,194.
   - Fix: '6–10 חזרות / 6–10 reps'; pill 'זמן לסט 2 / Time for set 2'; screen-reader label 'זמן מאז סוף המנוחה / Time since rest ended'; minimise 'יציאה מהמסך / Leave screen'; the undo chip names the exercise briefly or drops it: 'ביטול · דילוג על התרגיל / Undo · Exercise skipped'. All gender-neutral (D14).

19. **[minor] V3 additions planned for the same screen**
   - Problem: V3 §10.2 rows 17–19 add a heart-rate chip and kcal to the top bar, a recovery line plus sparkline to the rest panel, and HR to the done view. Stacked onto today's 11-control rest screen, they will push the countdown and button further down.
   - Evidence: workout-app/docs/V3-SPEC.md §10.2 rows 17–19.
   - Fix: Reserve one slot in the redesign: a single line under the countdown, 'התאוששות ♥ 142 → 118 / Recovery ♥ 142 → 118'. Show kcal only in the done view.

### Proposed redesign

TARGET: "one glance, one thumb, one tap per set". The phone screen and the notification are two views of ONE state machine with the SAME words. Frame 412x915 CSS px, RTL. The same layout scales to 360x780 (hero sizes in brackets).

STATES (4 instead of ready/working/rest/overtime + the weight prompt):
INTRO (first set of an exercise) → GO (set on) → [tap ✓] → REST → (auto at 0:00) → GO → … → DONE. Timed holds only: GO shows '▶ התחלת החזקה', then HOLD, then '■ סיום החזקה'.

1) REST (counting down). Calm: dark background, the countdown is the hero.
┌──────────────────────────────────────┐
│ ⌄            A · 23:41 · 5/32          │  top bar: minimise + progress only (menu moved down)
│ ▰▰▰▰▱▱▱▱ ▱▱ ▱ ▱ ▱ ▱ ▱ ▱                │
│             לחיצת חזה במוט על ספסל שטוח │  24–28 px condensed
│                     סט 2 מתוך 4  ●◐○○  │
│                                      │
│              2:14                    │  150–180 px (≥120 px at 360), tabular
│   ━━━━━━━━━━━━━━━━━━━━━──────────      │  bar, never mirrored
│   התאוששות ♥ 142 → 118                 │  (V3 slot, hidden without watch)
│  [ −15 ]                    [ +30 ]  │  56 px, ≥16 px apart
│ ┌──────────────────────────────────┐ │
│ │ ✓ סט 1 נרשם · 70 ק״ג × [−] 10 [+]  │ │  logged card: muted, in the past; weight → tap
│ └──────────────────────────────────┘ │
│ ┌──────────────────────────────────┐ │
│ │          ✓ סט 2 בוצע               │ │  tonal (not glaring) while resting
│ │        70 ק״ג × 10  ·  בפעם הקודמת 70×9 │ │  ≥22 px; ~26–30 % height, ≥200 px
│ └──────────────────────────────────┘ │
│ ⋯ עוד      ↶ ביטול · סט 1 נרשם      פרטים ⌃ │  56 px utility row (thumb zone)
└──────────────────────────────────────┘
Last 10 s: the digits and bar turn the accent yellow, label 'עוד 10 שניות / 10 seconds left', one light haptic. No other motion.

2) GO (rest over, or the first set). The only yellow screen. The hero is WHAT TO LIFT.
│             לחיצת חזה במוט על ספסל שטוח │
│  סט 2 מתוך 4 ●◐○○ · סט אחרון (when true) │  'סט אחרון / Last set' pill
│            70 ק״ג × 10                 │  110–130 px, '✎ שינוי' chip under it
│   בפעם הקודמת 70 × 9 · המנוחה נגמרה לפני 0:42 │  18 px
│ ┌██████████████████████████████████┐ │
│ │██████      ✓ סט 2 בוצע      ██████│ │  yellow fill, ~30 % height
│ └██████████████████████████████████┘ │
│ ⋯ עוד      ↶ ביטול                 פרטים ⌃ │
One tap logs the set with the shown values and starts the rest. If the lifter taps during REST, it does the same, so the set count never depends on a 'start' tap. Set time = rest end (or the previous log) to this tap; it is fed to Garmin laps. No set timer on screen.

3) LOGGED moment (≤600 ms, inside REST): the button morphs into a check with a success haptic (2 pulses). The dot fills with a small scale pop, and the segment bar advances. If load or reps beat last time, the logged card adds 'חזרה אחת יותר מהפעם הקודמת / One rep more than last time'. On a PR the card turns gold for the whole rest: 'שיא חדש · 77.5 ק״ג × 10 · ‎+2.5‎ ק״ג / New record · 77.5 kg × 10 · +2.5 kg', with a heavy and then a success haptic, and a short chime if sound is on. No strip over the top bar.

4) EXERCISE CHANGE (rest after the last set of an exercise):
│ ✓ לחיצת חזה הושלמה · 4/4 · ‎+120‎ ק״ג נפח   │  one line, ink, no confetti
│ הבא: לחיצת חזה בשיפוע שלילי · ספסל −15°    │  next exercise + setup (pulley/seat number)
│              1:58                      │
│ ┌ לחיצת חזה שטוחה · ✓ סט 4 · 70 × [−]10[+] ┐ │  card names the OLD exercise, muted
│ ┌        ✓ סט 1 בוצע · 65 ק״ג × 12        ┐ │

5) PLAUSIBILITY (inline sheet, before logging or announcing a PR): '725 ק״ג? בפעם הקודמת 70 ק״ג' [72.5 ק״ג] [725 ק״ג, זה נכון] / '725 kg? Last time 70 kg' [72.5 kg] [725 kg, that's right]. It triggers when the load is more than 1.5x (or 30 kg above) last or target, or reps are more than 2x the range top.

6) UNKNOWN WEIGHT: never block at finish. Log with '—', then the rest card highlights 'משקל לסט 1? / Weight for set 1?' with a + starting at the bar.

7) MENU (⋯ at bottom-left, a sheet): החלפת תרגיל / Replace exercise · אחר כך / Later ('התרגיל עובר לסוף האימון') · דילוג על הסט / Skip set · דילוג על התרגיל / Skip exercise · רשימת התרגילים / Exercise list · יומן מלא / Full log · סיום אימון / End workout. The replace list hides exercises done today and ranks same muscle, then equipment.

8) DONE:
│            ✓ אימון A הושלם              │  (with skips: amber icon '6 סטים נרשמו · 26 דולגו'
│    אימון שלישי השבוע · 2 שיאים חדשים       │   + 'סטים שדולגו לא יישמרו', no green check)
│   32 סטים   ·   58 דק׳   ·   4,140 ק״ג (+3 %) │
│   [ ✓ סט 4 נרשם · 40 × [−]14[+] ]  (last-set correction) │
│ [██████████ שמירה וסיום ██████████]     │
│ חזרה לסטים שדולגו (only if skipped)        │
English: 'Workout A complete', '3rd workout this week · 2 new records', 'Save and finish'.

9) SUPERSET: 0 s rests go straight to GO, labelled 'סופרסט · ‎2/2‎ · בלי מנוחה / Superset · 2/2 · straight on'. It never shows overtime.

10) CLASSIC: a sticky bottom bar '✓ סט 2 · 70 ק״ג × 10' (same action as GO) above the rest dock. The dock keeps '+0:42 מאז סוף המנוחה' after rest end until the next tick. Rest controls match focus mode (−15/+30, skip rest). The scoreboard's centre button becomes '✓ סט 2 בוצע' instead of pause.

SHADE COUPLING (one vocabulary, same order): the notification states match REST, GO and DONE. Its title is 'סט 2/4 · 70 ק״ג × 10'. Actions: REST [✓ סט 2] [+30] [דילוג על המנוחה]; GO [✓ סט 2] [+30 off] [↶ ביטול]. The rest-end alert reads 'זמן לסט 2 · 70 ק״ג × 10'. One trip to the shade per set. Undo always names the step, including steps from the shade or the watch: 'ביטול · סט 2 נרשם (מההתראה)'.

TAP COUNT (finish set → rest → next set at the same weight): today in focus mode 2 taps per set (64 for workout A, 2 shade trips per set); classic 1; Strong/Hevy 1; target 1 (32 for workout A, 1 shade trip per set). A weight change costs +1 (a stepper tap) and a reps correction +1 (inline on the logged card).

MOTION: only for state changes. A 200 ms crossfade between REST, GO and DONE. GO's yellow fill sweeps in over 300 ms. The check morph takes 250 ms. Countdown digits never roll. Last 10 s: a colour change, plus one bar pulse per second when motion is allowed. Reduced motion: colour changes only. No 3D figure behind any numeral. The 3D clip lives in Details, or as an optional 96 px tile on INTRO in dark mode.

SOUND/HAPTICS: log set = success (2 short); undo = light; −10 s = one light tick; rest end = the existing 3-beep cue (A5 A5 E6) plus a long pulse; PR = heavy then success, plus a chime if sound is on. Steppers keep their selection ticks. Everything follows the existing restSound and restVibration settings.

KEEP-AWAKE AND ACCIDENTAL TAPS: the screen stays on only for the last 15 s of rest, 60 s after rest end, and while a sheet or the keypad is open. Big-button taps are ignored for 500 ms after the screen wakes, and while the proximity sensor reports near (native).

TYPE AND CONTRAST: secondary information the owner needs mid-set ('בפעם הקודמת …', the next load) at 18 px or more; nothing the owner needs during a set below 16 px; captions at 13 px only for decoration. Keep the existing ink tokens (9:1 dark). In dark mode the primary button is tonal during REST, so the screen does not glare.

METHOD NOTE: the screenshots were captured from base commit 6249cfd with the owner's program from a backup. For timing, the first exercise's rest was shortened to 45 s, so the shots show 0:45 instead of 3:00. All other values are as the app produced them.

## 2. Notification shade, status bar and lock screen

**Verdict.** The plumbing is first-class: a native mirror that survives process death, a strict one-ongoing-notification rule, an exact end-of-rest alarm, and alert routing that accounts for the watch. But this is the surface the owner will live on between sets, and there it is mediocre to poor. What it renders is a tidy list of facts, not something readable at a glance. The three biggest problems: (1) The two things that matter most are never the hero: how much rest is left, and the moment rest is over. On Android 16 the countdown is the smallest grey text on the card, in the header. When rest ends, the status-bar chip goes blank, because the platform shows only a positive chronometer, while the title still says "מנוחה" and a tiny "−0:12" is the only sign. On Android 12-15 the timer is the same size as the exercise name, and rest-over is the same "−0:12". (2) One-tap control from the lock screen exists only when Android 16/17 actually promotes the card. Lock-screen rows are collapsed, and the collapsed layout has no button, so every action is drag-then-tap with a sweaty thumb. On Android 16 the code also bets everything on Live Update promotion. When promotion is not granted, the card loses its yellow colour, is LOW importance, and is filed in the Silent section and the lock-screen shelf, below the owner's WhatsApp. Promotion is refused when: Samsung One UI 8 limits the Now Bar to listed apps [reported]; the owner turns Live Updates off; or the build is 36.0. (3) The shade only supports the happy path. It cannot correct reps, so a set finished from the shade is logged with the prefilled reps. Its [דילוג] button does nothing useful. The done state stays a foreground-service Live Update for up to 3 h, with an ambiguous [ביטול]. And nothing says "new exercise" or shows the pulley number while the owner walks to the next station.

### Findings

1. **[critical] Android 16/17 when the card is NOT promoted (Samsung One UI 8 with a sideloaded app; Pixel with Live Updates turned off; Android 16 builds before QPR1). workout-app/android/app/src/main/java/app/forma/training/WorkoutNotifications.java:299-320 (API 36 branch), :206 (channel IMPORTANCE_LOW), :326-327 (colourising only below 36)**
   - Problem: On API 36+ the code always drops the colourised custom card and assumes the system will promote it. When promotion does not happen, the result is the worst case on every surface. The card is uncolourised and LOW importance, so it is filed in the shade's Silent section, below every alerting notification (WhatsApp, Instagram). It is collapsed there, so no buttons show. On the Pixel Android 16 lock screen it is folded into the notification shelf as a bare icon [reported]. On One UI 8 it is not in the Now Bar (the music player takes it), and Samsung's lock-screen style may show only icons. Israel is a Samsung-heavy market and the owner's phone model is unknown, so this may be the default experience.
   - Evidence: Code: WorkoutNotifications.java:299-320 never colourises on 36+, and :206 is IMPORTANCE_LOW. Live Update rules say OEMs can add criteria and users can turn the feature off: https://developer.android.com/develop/ui/views/notifications/live-update. The system sets FLAG_PROMOTED_ONGOING (0x00040000) only when it really promotes: https://developer.android.com/reference/android/app/Notification#FLAG_PROMOTED_ONGOING. IMPORTANCE_LOW is 'Shows in the shade, and potentially in the status bar': https://developer.android.com/reference/android/app/NotificationManager#IMPORTANCE_LOW. One UI 8 Now Bar Live Updates were used only by Google and Samsung apps at launch, with a developer option 'Live notifications for all apps' in beta [reported]: https://www.sammobile.com/news/one-ui-8-now-bar-integrates-android-16-live-updates/ and https://9to5google.com/2025/07/09/samsung-one-ui-8-now-bar-third-party-apps/. Samsung's forum says there is no public Now Bar SDK: https://forum.developer.samsung.com/t/now-bar/38681. On Android 16, Live Updates are reportedly the only lock-screen notifications not collapsed into the shelf: https://www.androidauthority.com/android-16-qpr1-live-updates-3573399 (samsung.com and androidauthority.com were not reachable from this session, so these points come from search extracts).
   - Fix: Treat promotion as a bonus that is checked, not assumed. After notify(7401) on API 36+, read NotificationManager.getActiveNotifications(), find id 7401 and test (flags & 0x00040000). Also check NotificationManagerCompat.canPostPromotedNotifications(). Cache the result for the session and re-check on app resume, so the card does not flip between styles on every update. If it is not promoted, render the classic card: the colourised foreground-service card with custom views (the 12-15 path, redesigned below), on 36+ as well. Report the state to JS as promoted 'on' | 'off' | 'unsupported'. Settings can then show 'Live Update כבוי · הפעלה' / 'Live Update off · Turn on', deep-linking to Settings.ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS (catch ActivityNotFoundException). Add a setting 'סגנון התראה: אוטומטי / Live Update / כרטיס צהוב' / 'Notification style: Auto / Live Update / Yellow card' so the owner can compare both styles on his own phone.

2. **[critical] Rest-over state (overtime). WorkoutNotifications.java:269-277 (overtime uses the same title, chip and countdown as rest; only [דילוג] is removed), :307 (setChronometerCountDown towards restEndsAt), :433-435 (custom-view chronometer); WorkoutSession.java:492-511 (the alarm only re-renders); WorkoutSession.java:248-251 (no alert while the watch app is open); WorkoutNotifications.java:60 (alert removed after 5 min)**
   - Problem: 'Go now' is the single most important moment of the shade, and the ongoing card barely changes at it. On Android 16/17 the countdown goes negative, so the status-bar chip loses its text and shows only the brand icon. The title still reads 'מנוחה · לחיצת חזה', and the only sign is a small '−0:12' in grey header text. On Android 12-15 the chip still says 'מנוחה' and the timer reads '−0:12'. The separate alert covers this moment only some of the time: it is not posted while the Spotter watch app is open, it is removed after 5 min, and it may already have been swiped away. A glance at the lock screen 40 s later shows nothing that says 'go'.
   - Evidence: setShortCriticalText doc: 'If setUsesChronometer(boolean) is true, the chip content will be a chronometer, if that is positive': https://developer.android.com/reference/android/app/Notification.Builder#setShortCriticalText(java.lang.String). Live Update doc: 'The Chronometer timer is shown in the chip as long as it is positive': https://developer.android.com/develop/ui/views/notifications/live-update. Code lines as listed.
   - Fix: Add a GO state, rendered when f.overtime():
- Title: 'זמן לסט 3/4 · 80 ק״ג × 8' / 'Time for set 3/4 · 80 kg × 8'.
- Text: 'לחיצת חזה · המנוחה נגמרה' / 'Bench press · Rest over'.
- Timer: the chronometer counts UP from restEndsAt (setWhen(restEndsAt), countDown false). It stays positive, so the chip keeps ticking ('0:12'). In the custom views use the format '+%s', so the card reads '+0:12'.
- Small icon: a play triangle (see the icon finding).
- Colour on Android 12-15 and on the classic card: the colourised card turns green (#5BD67A, dark ink 9.7:1).
- Colour on Android 16/17: setColor(#2E9E4F); on 37, also a SEMANTIC_STYLE_SAFE span on 'זמן לסט'.
- Expanded chip: 'עכשיו' / 'GO'.
The end-of-rest alarm already triggers the re-render, so no new timer work is needed.

3. **[critical] The size of the numbers and the text hierarchy. Android 16: WorkoutNotifications.java:304-308 (the countdown is the header 'when' chronometer). Android 12-15: res/layout/notif_workout_collapsed.xml:28-36 and notif_workout_expanded.xml:43-51 (Chronometer uses the Notification.Title appearance), expanded chip 11 sp (:17-30). Copy: WorkoutNotifications.java:278-285 (working title = exercise name; the load sits in line 2 after 'סט 2/4 ·'); :395-404 (the Android 16 text joins the set line and the next set into one line)**
   - Problem: In bright gym light at arm's length, the owner needs one number: rest left (in rest) or the target (in a set). Nowhere is that number the largest thing on screen. Android 16: in the ProgressStyle anatomy the time is 'B. Header - Time', the smallest text on the card. The biggest element is the whole-workout progress bar, which is the least urgent information. Android 12-15: the timer is title-sized and shares a row with the exercise name; the rest of the expanded card is four lines of 11-14 sp. In a set the title is 'לחיצת חזה', which the owner already knows, while '80 ק״ג × 8' is secondary. On Android 16 the line 'סט 2/4 · 80 ק״ג × 8 · הבא: סט 3/4 · 80 ק״ג × 8' (about 45 characters) is cut on 360-412 dp screens.
   - Evidence: Anatomy table: https://developer.android.com/about/versions/16/features/progress-centric-notifications. Layout XML and code lines as listed. Promoted cards are 'Expanded by default, Uncollapsible': https://developer.android.com/develop/ui/views/notifications/live-update.
   - Fix: - Classic card (Android 12-15 and non-promoted 16/17): the Chronometer becomes the hero: 26 sp bold with tabular figures in the collapsed row, 40 sp in the expanded card.
- Title: the action line, 'הבא: סט 3/4 · 80 ק״ג × 8' in rest and 'סט 2/4 · 80 ק״ג × 8' in a set.
- Text: context, 'לחיצת חזה · נרשמו 8 חזרות'.
- Android 16 promoted: the chip carries the countdown. Title = the load line; text short (no ' · הבא: …' tail when the next set is identical).
- Android 17 (API 37, stable since June 2026): MetricStyle in rest, GO and set, with the timer as the critical metric (shown big, and in the chip), plus '80 × 8' and the set number. This needs compileSdk 37.

4. **[critical] Lock screen and collapsed state on Android 12-15 and on non-promoted 16/17. res/layout/notif_workout_collapsed.xml (no button), WorkoutNotifications.java:330 (DecoratedCustomViewStyle)**
   - Problem: Buttons exist only in the expanded view, and lock-screen rows show collapsed. So 'start the next set' or '+30' from the lock screen takes two gestures: drag the card down to expand it, then tap a small text button. That is a poor fit for a sweaty thumb at arm's length, and the owner said that is where most of the time is spent. On Samsung's 'Icons only' lock-screen style nothing of the card shows at all.
   - Evidence: Overview: 'Users can drag down on a notification in the drawer to reveal the expanded view, which shows additional content and action buttons': https://developer.android.com/develop/ui/compose/notifications. MediaStyle is the exception: it 'also lets you modify the collapsed-size content view by specifying three action buttons': https://developer.android.com/develop/ui/views/notifications/expanded. Collapsed custom layouts are 'limited to as little as 48 dp': https://developer.android.com/develop/ui/views/notifications/custom-notification.
   - Fix: Put the primary action inside the collapsed content. Add a 36 dp pill at the end of the collapsed layout, wired with RemoteViews.setOnClickPendingIntent to a broadcast to WorkoutSessionReceiver:
- Rest and GO: '▶ התחלת סט'.
- Set: '✓ סיום סט'.
- Ready: '▶ התחלת סט'.
A broadcast needs no unlock. Test on the owner's keyguard whether a single tap fires it, since some lock screens ask to 'tap again'. If it does not, fall back to DecoratedMediaCustomViewStyle WITHOUT a MediaSession token, using setShowActionsInCompactView. Without a token it is not a media notification, so it never enters the media carousel and never competes with the music. Keep the expanded text buttons. One-time tip in the app: 'על מסך הנעילה: משיכה קלה למטה על הכרטיס מציגה את כל הכפתורים' / 'On the lock screen, pull the card down to see all buttons'. On One UI, recommend Lock screen > Notifications > Details.

5. **[major] WorkoutSession.java:619-622 (the service starts only when WorkoutSessionPlugin.isAppVisible()), WorkoutSessionService.java:70-77**
   - Problem: Spotter's process can be killed mid-workout (Samsung background limits, low memory). After that, a press in the shade or the end-of-rest alarm re-posts the card as a plain notification: it is uncolourised and drops from the top section to the Silent section. To the owner the card changes colour and jumps down mid-workout, and the process keep-alive (watch link, music buttons) is gone until the app is opened again.
   - Evidence: A background start of a foreground service is allowed when 'The user performs an action on a UI element related to your app… notification', and when 'Your app invokes an exact alarm to complete an action that the user requests': https://developer.android.com/develop/background-work/services/fgs/restrictions-bg-start
   - Fix: Allow WorkoutSessionService.start() for presses with source 'notification' (WorkoutSessionReceiver ACTION_COMMAND) and from WorkoutSession.onAlarm (the alarm is exact). The existing try/catch keeps the plain post as the last resort.

6. **[major] Rest actions, WorkoutNotifications.java:275-277 ([התחלת סט] [+30] [דילוג])**
   - Problem: The shade cannot correct the set that was just logged. A set finished from the shade is logged with the prefilled reps. If the owner managed 7 instead of 8, the history is wrong unless the app is opened, and avoiding that is the whole point of the shade. Meanwhile [דילוג] only ends the countdown and leaves the owner in rest, which saves nothing compared with tapping [התחלת סט]. It spends one of the three action slots on nothing.
   - Evidence: The native contract already supports the correction. WorkoutMirror.java:565-571 applies C_REPS as an absolute value; in rest it is the logged set. src/features/focus/machine.ts:643-648 turns it into updateSet for the logged set. Competitors log from the notification: Setgraph ('repeat the last set from the notification') and StrongLifts (each tap counts down). See docs/research/competitors.md:151 and :160.
   - Fix: Replace [דילוג] with a correction button: 'רק 7 חזרות' / 'Only 7 reps', sending C_REPS v = pendingReps − 1. Each tap lowers the value again, and the label always shows the value the next tap will set. Hide it for timed sets and when reps ≤ 1 (singular forms: 'רק חזרה אחת' / 'Only 1 rep'). The text line shows the logged value: 'נרשמו 8 חזרות' → 'נרשמו 7 חזרות'. Keep endRest for the watch only.

7. **[major] Done and ended states: WorkoutNotifications.java:263-268 and :316-320 (still ongoing, still requesting promotion); the service keeps running; WorkoutSession.java:73 (3 h stale timeout); values-iw/workout_session.xml:31 ('ביטול')**
   - Problem: Once all sets are logged the card is still a foreground-service Live Update: chip with only an icon, top of the shade, not dismissible on the lock screen. It can stay like that for up to 3 h if the owner leaves the gym without opening Spotter. Its only button, 'ביטול', reads as 'cancel' (the workout?) rather than 'undo the last set'.
   - Evidence: Live Update doc: 'If an activity occurs in the past, don't use a Live Update. Instead, use a standard notification.' https://developer.android.com/develop/ui/views/notifications/live-update
   - Fix: On DONE, call stopForeground(STOP_FOREGROUND_DETACH) and stop the service. Re-post as a normal notification: not ongoing, no promotion request, auto-cancel.
- Title: 'האימון הושלם · 32 סטים' / 'Workout complete · 32 sets'.
- Text: '58 דק׳ · הקשה לשמירה' / '58 min · Tap to save'.
- Actions: [שמירה] / [Save], which opens the finish sheet; [ביטול סט אחרון] / [Undo last set], only while native undo exists.
After 'end' from the watch: title 'האימון הסתיים' / 'Workout ended', same text and actions.

8. **[major] Small icon and action icons: WorkoutNotifications.java:237, :487 and :546 (ic_stat_forma for every state and every action)**
   - Problem: The status bar, the Live Update chip (which always includes the icon) and the always-on display can only show an icon. Right now it is the same brand glyph in rest, rest-over, set and done. So the cheapest possible glance ('am I resting, or is it go time?') tells the owner nothing.
   - Evidence: 'The status chip always includes an icon, and optionally includes text': https://developer.android.com/develop/ui/views/notifications/live-update#status-chip-appearance. The Pixel always-on display shows notification icons; Live Updates are reportedly drawn on it in full [reported]: https://www.androidauthority.com/android-16-qpr1-live-updates-3573399
   - Fix: Add four 24 dp white glyphs: ic_stat_rest (hourglass), ic_stat_go (filled play triangle), ic_stat_set (barbell), ic_stat_done (check). Add activity glyphs for the live activity (racket, running shoe) and a pause glyph. Give every action its own icon: they show on wearables and in compact layouts.

9. **[major] Rest before a new exercise: WorkoutNotifications.java:270-271 (title 'מנוחה · {exercise}'); docs/V2-SPEC.md:111-116 (the rest before a new exercise must show the next exercise and the pulley number); src/native/workoutSession.ts SessionPlanStep (no memo field)**
   - Problem: When the next set belongs to a different exercise, the card looks exactly like an ordinary rest. Nothing says 'new exercise'. The owner's machine memo (pulley height 14, seat 3), which is exactly what is needed while walking to the cable tower with the phone locked, is not in the shade at all.
   - Evidence: V2-SPEC.md §5 lines 111-116; WorkoutNotifications.java:270-271.
   - Fix: When the next step's exerciseIndex differs from the logged one:
- Title: 'הבא: פרפר אחורי בכבל' / 'Next: Cable reverse fly'.
- Text: 'סט 1/4 · 15 ק״ג × 12 · פולי: 14' / 'Set 1/4 · 15 kg × 12 · Pulley: 14'.
This needs an additive SessionPlanStep.memo?: LocalizedText (the first memo, or the one marked for focus), filled by toSessionPlan. Another team owns src/**, so the lead should coordinate this. For the last set of an exercise, add 'סט אחרון' / 'Last set' to the title; it is cheap and pleasant.

10. **[major] Rest-over alert repeated every rest: WorkoutSession.java:661-665, WorkoutNotifications.java:480-505**
   - Problem: Android 15+ has 'notification cooldown', which attenuates repeated notifications from the same app. The owner's rests are 60-90 s (for example the cable reverse fly at 60 s), so 'rest over' alerts arrive about every 100-150 s, inside the cooldown window. Unless they are exempt, the second and later alerts may be quieter and vibrate less, which is the exact failure lifters complain about most. Which notifications count as exempt is not documented.
   - Evidence: 'Android 15 introduces a notification cooldown feature… reduces the appearance, sound volume and vibration intensity for repetitive notifications for up to two minutes… Critical notifications that require audio and haptics to get attention are not subject to cooldown': https://developer.android.com/develop/ui/compose/notifications (Notification behaviors). Pixel turns it on by default per https://9to5google.com/2024/02/16/android-15-notification-cooldown/. Lifters rate a silent or missing rest alert as the top complaint: docs/research/user-voice.md:19-27.
   - Fix: Device test first: two rests of 60 s in a row on the owner's phone, comparing the first and second alert. If the second is attenuated, make the direct alarm-usage vibration (vibrateIfDirect, which bypasses the notification path) the default for 'Follow the phone' too, recommend the 'Ring even on silent' mode in the setting's hint, and mention 'Notification cooldown' in Settings help with how to turn it off.

11. **[major] Ink colours: WorkoutNotifications.java:326-331, :426-431, :442-448; docs/NATIVE-V2.md §10 risk 2**
   - Problem: Dark ink (#1C1716) is applied to the custom views whenever the card is the foreground-service notification, assuming the system really paints the card yellow. If a skin ignores setColorized (One UI is untested), the owner gets near-black text on a dark shade: an unreadable card in the one place the owner looks.
   - Evidence: The code sets ink without knowing whether the card is colourised; NATIVE-V2.md §10 item 2 lists this as unverified.
   - Fix: Paint the content background yourself, so the ink always sits on its own colour: v.setInt(R.id.ws_root, "setBackgroundResource", R.drawable.ws_card_bg_accent / _go), with 12 dp corners. Alternatively, apply ink only on skins where colourising has been confirmed, and keep theme text colours on Samsung until the owner's phone confirms it.

12. **[major] Live activity (tennis, run, treadmill, jump rope): docs/V3-SPEC.md:735-738 ('No foreground service') and :1455 (§10.1 row 5 defines only an in-app card and screen)**
   - Problem: The new live activity has no presence at all in the shade or on the lock screen. On a run with the phone in an armband, or at tennis with the phone in the bag, the owner cannot see the elapsed time or pause and resume without unlocking and opening Spotter. That breaks the owner's stated rule that the shade is where most of the time is spent.
   - Evidence: V3-SPEC lines as listed. CATEGORY_WORKOUT is 'tracking a user's workout': https://developer.android.com/reference/android/app/Notification#CATEGORY_WORKOUT. Live Updates fit 'activities explicitly triggered by the user, such as starting a workout': https://developer.android.com/develop/ui/views/notifications/live-update
   - Fix: Post an ongoing chronometer notification. It needs no foreground service: the system chronometer ticks without app wake-ups. Keep a small native state for it so Pause and Resume work from the shade with the app dead; JS reconciles on resume. Full design in the redesign, section B8.

13. **[minor] Rest-over alert next to the ongoing card: WorkoutNotifications.java:60 (5-minute timeout), :502-503**
   - Problem: During overtime the shade and lock screen show two Spotter cards with the same buttons for up to 5 minutes. Once the ongoing card has a real GO state, the alert's only jobs are the sound, the vibration, the heads-up banner and the watch buzz, so after that it is clutter.
   - Evidence: WorkoutSession.java:608-611 cancels the alert only when the next set starts or the rest is extended.
   - Fix: Once the GO state ships, set ALERT_TIMEOUT_MS to 90 s. Change the alert copy to title 'זמן לסט 3/4' / 'Time for set 3/4', text 'לחיצת חזה · 80 ק״ג × 8', actions [התחלת סט] [עוד 30 שנ׳].

14. **[minor] values-iw/workout_session.xml:29 ('+%1$d'), WorkoutNotifications.java:90-110 (isolateSigned adds LRI/PDI), docs/NATIVE-V2.md §3 (watch fonts may draw boxes)**
   - Problem: The Hebrew '+30' has no unit, while the English label is '+30s'. It needs invisible bidi control characters to keep its sign on the correct side, and those same characters reach the Garmin watch through the mirrored alert, where they may show as boxes.
   - Evidence: Code as listed; NATIVE-V2.md §3, paragraph 'Only the Android notifications carry bidi controls'.
   - Fix: Write the label without a sign: 'עוד 30 שנ׳' / '+30 s'. Hebrew then needs no isolate. Do the same for the rest-timer tool: 'פחות 15 שנ׳' / 'עוד 15 שנ׳'.

15. **[minor] Hebrew copy: values-iw/workout_session.xml:13 ('תרגיל %1$s · %2$s'), :24 (chip 'הבא' for ready), :31 ('ביטול')**
   - Problem: '11/32' has no unit, so it is unclear what is being counted. The ready chip says 'הבא' ('next'), which describes neither ready nor a set. 'ביטול' reads as 'cancel'.
   - Evidence: Strings as listed.
   - Fix: Sub text: 'תרגיל 3/8 · 11/32 סטים' / 'Exercise 3/8 · 11/32 sets'. Chips: 'הבא בתור' / 'UP NEXT', 'בסט' / 'IN SET', 'מנוחה' / 'REST', 'עכשיו' / 'GO', 'הושלם' / 'DONE'. Undo: 'ביטול סט אחרון' / 'Undo last set'. All gender-neutral (D14).

16. **[minor] Android 16 ProgressStyle: WorkoutNotifications.java:311-314**
   - Problem: Points use the same accent colour as the segments, so the set boundaries are barely visible. There is no tracker icon. The whole-workout bar is the biggest graphic on the card, although it is the least time-critical information.
   - Evidence: ProgressStyle offers points, segments and a 'custom tracker icon': https://developer.android.com/reference/android/app/Notification.ProgressStyle. Live Update UX advice: 'Use the tracker icon to visualize the state': https://developer.android.com/develop/ui/views/notifications/live-update
   - Fix: Draw points in a neutral contrasting grey (#9E9E9E). Set setProgressTrackerIcon to a small barbell (a GO-state variant in green). On 37+, use MetricStyle in rest, GO and set, and keep ProgressStyle only where MetricStyle does not exist (36).

17. **[minor] Music-button option: WorkoutMedia.java:95-107 (STATE_PLAYING during a set)**
   - Problem: With the opt-in on, Spotter reports PLAYING during every set. Garmin Connect's music controls and media widgets can then switch to Spotter mid-set, and the owner's 'pause' on the watch or a headset finishes the set instead of pausing the music. The owner listens to music in the gym.
   - Evidence: docs/NATIVE-V2.md §6 limits 1-3.
   - Fix: Remove the option from Settings, or relabel it 'השתלטות על כפתורי המוזיקה (לא מתאים כשמוזיקה מתנגנת)' / 'Take over music buttons (not with music playing)'. The Connect IQ app is the watch route. Never post a MediaStyle notification WITH a session: that would put Spotter in the media carousel against Spotify.

18. **[minor] WorkoutSession.java:248-251 (no alert while the watch app is open)**
   - Problem: While the Spotter watch app is open, the phone gives no rest-over cue at all, not even in the owner's earbuds. In a loud gym with music, a wrist buzz alone is easy to miss mid-conversation or while re-racking.
   - Evidence: alertRoute() returns ALERT_NONE whenever watchAppOpen.
   - Fix: When a Bluetooth or wired audio output is active, play the short rest_done chime directly (AudioAttributes USAGE_ASSISTANCE_SONIFICATION, AUDIOFOCUS_GAIN_TRANSIENT_MAY_DUCK) without posting a notification. The music ducks for a moment, and Garmin gets no second buzz.

19. **[minor] Rest-timer tool notification (classic view or standalone timer): RestTimerNotifications.java:657-693, channel :801-807**
   - Problem: It uses a different visual system from the workout card: steps of ±15 instead of +30, CATEGORY_ALARM, the brand icon only, no GO state, and signed labels. It is not a foreground-service notification, so on Android 12-15 it always sits collapsed in the Silent section.
   - Evidence: Code as listed.
   - Fix: Share the icons, label style ('עוד 15 שנ׳' / 'פחות 15 שנ׳') and title pattern with the workout card. Promotion stays as it is. Consider a new, silent IMPORTANCE_DEFAULT channel so the card sits in the alerting section on Android 12-15.

20. **[minor] Planned heart rate in the card: docs/V3-SPEC.md:858 ('The ongoing notification shows "♥ 128" natively')**
   - Problem: Heart-rate batches arrive every 5 s. Re-posting the card for each one would churn the always-on display and the promoted card, could reach the watch as updates, and would make the card feel jittery.
   - Evidence: V3-SPEC §7.3-7.4.
   - Fix: Update heart rate only on a phase change, plus at most every 30 s when it moves by 5 bpm or more. Show it in the sub text: '♥ 128 · תרגיל 3/8 · 11/32 סטים'. On 37+ add it as a FixedInt metric labelled 'דופק' / 'Heart rate'. Never alert on it.

### Proposed redesign

PART A: WHAT THE OWNER SEES TODAY

Reconstructed from the code and the platform docs. There is no emulator image in this environment, and the device-only points are marked.

Android 16 QPR1+ / 17, Pixel, Live Updates allowed (promoted)
- Status-bar chip:
  - rest: brand icon + '1:23' counting down.
  - overtime: brand icon only (the chronometer is negative).
  - set: icon + set time '0:34'.
  - ready: icon + workout time.
  - done: icon only.
- Shade and lock screen: the card sits at the top, expanded, and cannot be collapsed.
  - Header: 'Spotter · תרגיל 3/8 · 11/32 · 1:23' (small grey text).
  - Title: 'מנוחה · לחיצת חזה'. Text: 'הבא: סט 3/4 · 80 ק״ג × 8'.
  - A yellow segmented progress bar, then [התחלת סט] [+30] [דילוג].
- Overtime: same card, header '−0:12', [התחלת סט] [+30].
- Set: title 'לחיצת חזה', text 'סט 2/4 · 80 ק״ג × 8 · הבא: סט 3/4 · 8…' (cut off), [סיום סט].
- Always-on display: reportedly a wireframe of the card; otherwise the brand icon.

Android 16/17 NOT promoted (Samsung One UI 8 with a sideloaded app [reported]; Pixel with Live Updates off; Android 16 builds before QPR1)
- Same content, uncolourised, LOW importance.
- Shade: in the 'Silent' section at the bottom, collapsed (title + text, no buttons).
- Pixel 16 lock screen: folded into the shelf as an icon [reported].
- One UI: the Now Bar shows the music; the lock screen shows a row or only icons, depending on the lock-screen style.

Android 12-15 (Pixel; One UI 4-7), started from the app as the foreground-service notification
- Shade: a brand-yellow card at the top of the list, under the media player.
  - Expanded: chip 'מנוחה' (11 sp), 'מנוחה · לחיצת חזה' with '1:23' at the end of the same row (same size), 'הבא: סט 3/4 · 80 ק״ג × 8', 'תרגיל 3/8 · 11/32', a thin bar, then [התחלת סט] [+30] [דילוג].
- Lock screen: the collapsed 48 dp row only: 'מנוחה · לחיצת חזה 1:23' and 'הבא: סט 3/4 · 80 ק״ג × 8'. No buttons until the card is dragged open.
- Status bar: brand icon (may be hidden for silent notifications).
- After Spotter's process dies and a button or the alarm re-posts the card: the same content, but grey, in the Silent section.
- Overtime: '−0:12', and the chip still says 'מנוחה'.

Rest-over alert (all versions)
- Heads-up banner when unlocked; it wakes the lock screen when locked.
- 'המנוחה נגמרה · סט 3/4' / 'לחיצת חזה · 80 ק״ג × 8', [התחלת סט] [+30].
- It stays up to 5 minutes next to the ongoing card.
- None at all while the watch app is open; quiet while Spotter is on screen.

Rest-timer tool (classic view)
- A LOW notification 'מנוחה · {exercise}' with [−15 s] [+15 s] [דילוג].
- Promoted on 16/17; collapsed in the Silent section on 12-15.

Done
- 'כל הסטים נרשמו' / 'הקשה לפתיחה וסיום האימון', [ביטול].
- Still ongoing, still a foreground-service notification, still promoted, for up to 3 h.

With music playing
- On 11+ the media player sits above every notification, in the shade and on the lock screen.
- On One UI 7/8 the music takes the Now Bar.
- With the music-button option on, Spotter can take over the Garmin music controls during a set.

PART B: TARGET DESIGN

B0. Principles for this owner (locked phone, music on, sweaty thumb, bright light, Garmin on the wrist)
1. The shade is the main screen. Each state has one hero: REST = time left; GO = 'now' + the set; SET = the target. Nothing competes with it.
2. Each state has its own icon and, on the classic card, its own colour (yellow → green at GO). The status bar, the chip, the always-on display and a squint all tell the state.
3. One tap, no unlock, for the three things that happen between sets: start the next set, add 30 s, correct the reps just logged.
4. Live Update promotion is checked, never assumed. When it is missing, the colourised foreground-service card is used.
5. Quiet: only the rest end makes a sound, and the watch gets exactly one buzz per rest. No motion inside notifications; a state change shows as icon + colour + title.

B1. States and exact copy (he / en). The weight label stays as today, e.g. '12 ק״ג לכל יד'.

READY (before the first set or after a skip)
- Chip: 'הבא בתור' / 'UP NEXT'. Icon: barbell.
- Title: 'לחיצת חזה · סט 1/4' / 'Bench press · Set 1/4'.
- Text: '80 ק״ג × 8 · פולי: 14' / '80 kg × 8 · Pulley: 14' (the memo only when one exists).
- Timer: none. Chip text (shortCriticalText): '80×8'.
- Actions: [התחלת סט] / [Start set].

SET (working)
- Chip: 'בסט' / 'IN SET'. Icon: barbell.
- Title: 'סט 2/4 · 80 ק״ג × 8' / 'Set 2/4 · 80 kg × 8'. Last set of the exercise: 'סט אחרון · 4/4 · 80 ק״ג × 8' / 'Last set · 4/4 · 80 kg × 8'.
- Text: 'לחיצת חזה' / 'Bench press'. If the next set differs, add ' · הבא: 82.5 ק״ג × 8' / ' · Next: 82.5 kg × 8'. If the exercise changes next: ' · הבא: פרפר בכבל' / ' · Next: Cable fly'.
- Timer: set stopwatch counting up.
- Actions: [סיום סט] / [Finish set].

REST, same exercise
- Chip: 'מנוחה' / 'REST'. Icon: hourglass.
- Title: 'הבא: סט 3/4 · 80 ק״ג × 8' / 'Next: set 3/4 · 80 kg × 8'.
- Text: 'לחיצת חזה · נרשמו 8 חזרות' / 'Bench press · 8 reps logged' (1 rep: 'נרשמה חזרה אחת' / '1 rep logged').
- Timer: countdown to restEndsAt.
- Actions: [התחלת סט] [עוד 30 שנ׳] [רק 7 חזרות] / [Start set] [+30 s] [Only 7 reps]. The third is hidden for timed sets or reps ≤ 1.

REST, next set is a new exercise
- Title: 'הבא: פרפר אחורי בכבל' / 'Next: Cable reverse fly'.
- Text: 'סט 1/4 · 15 ק״ג × 12 · פולי: 14' / 'Set 1/4 · 15 kg × 12 · Pulley: 14'.
- Everything else as REST.

GO (rest over, overtime)
- Chip: 'עכשיו' / 'GO'. Icon: play triangle. Colour: green.
- Title: 'זמן לסט 3/4 · 80 ק״ג × 8' / 'Time for set 3/4 · 80 kg × 8'.
- Text: 'לחיצת חזה · המנוחה נגמרה' / 'Bench press · Rest over'.
- Timer: counts UP from restEndsAt ('+0:12' on the card; the chip ticks '0:12').
- Actions: [התחלת סט] [עוד 30 שנ׳] [רק 7 חזרות].

DONE (a normal notification: not ongoing, not promoted, foreground service stopped)
- Icon: check.
- Title: 'האימון הושלם · 32 סטים' / 'Workout complete · 32 sets'.
- Text: '58 דק׳ · הקשה לשמירה' / '58 min · Tap to save'.
- Actions: [שמירה] [ביטול סט אחרון] / [Save] [Undo last set] (the second only while native undo exists).

Sub text in all live states: 'תרגיל 3/8 · 11/32 סטים' / 'Exercise 3/8 · 11/32 sets'. Later (V3): prefix '♥ 128 · '.

B2. Rendering per Android version
- Android 17+ promoted: MetricStyle, three metrics.
  - REST: [timer, forTimer(restEndsAt), label 'מנוחה'] [FixedText '80×8', 'ק״ג × חזרות'] [FixedText '8', 'נרשמו'].
  - GO: [forStopwatch(restEndsAt), 'מאז סוף המנוחה' / 'since rest ended', semantic SAFE] [80×8] [3/4 'סט'].
  - SET: [forStopwatch(phaseStartedAt), 'בסט'] [80×8 'יעד' / 'target'] [2/4 'סט'].
  - Critical metric = index 0, so the chip shows the timer. Standard title, text and three actions. Needs compileSdk 37.
- Android 16 promoted: ProgressStyle as today, plus:
  - the title and text above;
  - neutral grey points, a barbell tracker icon;
  - GO: setColor green and a count-up chronometer;
  - READY: shortCriticalText '80×8'.
  - Chip per state: REST countdown, GO count-up with a play icon, SET stopwatch with a barbell icon.
- Classic card: Android 8-15, and 16/17 whenever FLAG_PROMOTED_ONGOING is not set or the owner picks 'כרטיס צהוב'.
  - The colourised foreground-service card, DecoratedCustomViewStyle, with the content background painted by the app: yellow in REST/SET/READY, green in GO, dark ink.

Classic card, collapsed (48 dp). Hebrew is RTL; the start side is on the right:
┌─────────────────────────────────────────────────┐
│ [▶ התחלת סט]   הבא: סט 3/4 · 80 ק״ג × 8  1:23  ⧗ │
│                לחיצת חזה · נרשמו 8               │
└─────────────────────────────────────────────────┘
(1:23 = 26 sp bold, tabular figures. The pill is a 36 dp broadcast click target: one tap on the lock screen, to be verified.)

Classic card, expanded:
┌─────────────────────────────────────────────────┐
│ Spotter · תרגיל 3/8 · 11/32 סטים              ⧗  │
│                                  מנוחה  (chip)   │
│                                    1:23  (40 sp) │
│                   הבא: סט 3/4 · 80 ק״ג × 8 (20sp)│
│                 לחיצת חזה · נרשמו 8 חזרות (14sp) │
│ ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━──────────────    │
│  [רק 7 חזרות]     [עוד 30 שנ׳]     [התחלת סט]    │
└─────────────────────────────────────────────────┘

GO, collapsed (green card):
┌─────────────────────────────────────────────────┐
│ [▶ התחלת סט]   זמן לסט 3/4 · 80 ק״ג × 8  +0:12 ▶ │
│                לחיצת חזה · המנוחה נגמרה          │
└─────────────────────────────────────────────────┘

SET, collapsed:
┌─────────────────────────────────────────────────┐
│ [✓ סיום סט]     סט 2/4 · 80 ק״ג × 8      0:34  ▮ │
│                 לחיצת חזה                        │
└─────────────────────────────────────────────────┘

Android 16 promoted, REST:
status bar chip: ( ⧗ 1:23 )
┌─────────────────────────────────────────────────┐
│ ⧗ Spotter · תרגיל 3/8 · 11/32 סטים · 1:23        │
│                   הבא: סט 3/4 · 80 ק״ג × 8       │
│                 לחיצת חזה · נרשמו 8 חזרות        │
│ ───────────○━━━━━━━━━━●━━━━━━━━━━━━━━ (RTL fill) │
│  [רק 7 חזרות]     [עוד 30 שנ׳]     [התחלת סט]    │
└─────────────────────────────────────────────────┘

Android 17 MetricStyle, REST:
│                 הבא: סט 3/4 · לחיצת חזה          │
│     8              80×8               1:23       │
│   נרשמו        ק״ג × חזרות            מנוחה       │

Choosing the path, once per session start and on every app resume (no style flip on each update):
  if API ≥ 36 and canPostPromotedNotifications() and the setting is not 'yellow card':
    post the promoted style, then check getActiveNotifications() for 7401 having flags & 0x40000;
    if the flag is missing, re-post the classic card for the rest of the session;
  otherwise use the classic card.
  On Samsung, default to the classic card until the owner chooses otherwise.

B3. Which actions appear where
- Android 16/17 promoted: the shade AND the lock screen show the expanded card, so all actions are one tap: REST and GO have 3, SET and READY have 1, DONE has 2 (as a normal notification).
- Classic card, shade: the first row is auto-expanded, so all actions show. Collapsed and on the lock screen: only the in-content pill (the primary action of the state). The rest after a drag.
  - Fallback if the keyguard swallows the pill tap: DecoratedMediaCustomViewStyle with no media session and compact actions:
    - REST/GO: ▶ and +30.
    - SET: ✓.
- Rest-end heads-up (unlocked, for example over Spotify): [התחלת סט] [עוד 30 שנ׳], one tap.
- Primary action first: it sits rightmost in RTL, next to the title.

B4. Status bar, chip, always-on display
- Icons per state: barbell (READY/SET), hourglass (REST), play (GO), check (DONE).
- Chip: REST countdown; GO count-up since the rest ended; SET stopwatch; READY '80×8'; DONE none (not promoted).
- Activity: elapsed time; when paused, shortCriticalText with the frozen time plus a pause icon.

B5. Rest-end alert
- One per rest end, as today (the alert modes are kept).
- Title 'זמן לסט 3/4' / 'Time for set 3/4'; text 'לחיצת חזה · 80 ק״ג × 8'.
- Actions [התחלת סט] [עוד 30 שנ׳] / [Start set] [+30 s], with no bidi controls, so Garmin renders the labels cleanly.
- CATEGORY_ALARM, removed after 90 s, because the GO card carries on.
- Watch app open: no notification; if earbuds are connected, a short chime that ducks the music.
- Device-test the Android 15+ cooldown with two 60 s rests in a row.

B6. Haptics and sound
- The phone vibration pattern stays (350-150-350-150-600 ms).
- The watch is the primary haptic: one buzz per rest, from the watch app or from the mirrored alert, never both.
- No sound on any update of the ongoing card (LOW channel, onlyAlertOnce).

B7. Rest-timer tool (classic view)
- Same icons and GO colour. Title 'מנוחה · {exercise}' / 'Rest · {exercise}', text = next set.
- Actions [פחות 15 שנ׳] [עוד 15 שנ׳] [דילוג] / [−15 s] [+15 s] [Skip] (the step from settings).
- At zero it is replaced by the alert, as today.

B8. Live activity notification (new; tennis / run / treadmill / jump rope / other; V3 §10.1 row 5)
- Id 7501, a new channel 'פעילות חיה' / 'Live activity', IMPORTANCE_LOW, VISIBILITY_PUBLIC.
- CATEGORY_WORKOUT, ongoing, promotion requested only when no lifting session is live (one chip). setLocalOnly(true).
- No foreground service, as V3 decides: the system chronometer ticks on its own.
- Native state lives in SharedPreferences {sid, type, label, startedAt, pausedAt, pausedMs}. Pause/Resume taps go through a receiver, are queued like WorkoutMirror commands (source 'notification'), and are drained and reconciled by JS on resume.

RUNNING
- Icon: activity glyph.
- Title: 'טניס · זוגות' / 'Tennis · Doubles'; run: 'ריצה' / 'Run'; treadmill: 'הליכון · ריצה' / 'Treadmill · Run'.
- Text: 'התחלה 18:05' / 'Started 18:05', later + ' · ♥ 138'.
- Chronometer counting up, setWhen(now − activeMs); the chip shows the elapsed time.
- Actions: [השהיה] [סיום] / [Pause] [End].

PAUSED
- Icon: pause.
- Title: 'טניס · בהשהיה' / 'Tennis · Paused'; text: 'זמן פעיל 42:10' / 'Active 42:10'.
- No chronometer; shortCriticalText '42:10'.
- Actions: [המשך] [סיום] / [Resume] [End].

On 17+: MetricStyle [forStopwatch / forPausedStopwatch, 'זמן' / 'Time'] [♥ FixedInt, 'דופק' / 'Heart rate', once V3 §7 heart rate exists].

[סיום] / [End] opens the prefilled log form (an activity PendingIntent, so unlock is required, which is correct for a form).

STILL GOING? (at the type's maxMin, via an inexact alarm)
- A separate, auto-cancelling DEFAULT notification: 'הפעילות עדיין נמשכת?' / 'Still going?', text 'טניס · 5:00 שע׳' / 'Tennis · 5:00 h'.
- Actions: [המשך] [סיום] / [Resume] [End].

Wireframe (Android 16 promoted):
chip ( ◔ 42:10 )
┌─────────────────────────────────────────────────┐
│ ◔ Spotter · 42:10                                │
│                                     טניס · זוגות │
│                              התחלה 18:05 · ♥ 138 │
│                     [סיום]            [השהיה]    │
└─────────────────────────────────────────────────┘

B9. Watch and music rules
- Never attach a MediaSession to any Spotter notification.
- Drop or relabel the music-button option.
- The rest-end alert is the only Spotter notification meant to reach the Garmin. Garmin can reportedly run notification actions from the watch, so its labels carry no bidi controls.
- setLocalOnly(true) on the ongoing and activity cards (harmless if Garmin ignores it).
- Device check: three sets with the watch app closed must give exactly three wrist buzzes.

B10. Implementation map (no file was edited)
- WorkoutNotifications.ongoing(): split into promoted (36: ProgressStyle; 37: MetricStyle) and classic. Add the GO branch, per-phase icons and colours, and the new titles and texts. Rest actions = C_START, C_ADJUST_REST 30, C_REPS pendingReps−1. Done = a normal notification.
- New strings in values and values-iw for every line in B1; new icons; new layouts:
  - collapsed: hero Chronometer + 2 lines + pill with setOnClickPendingIntent;
  - expanded: chip, 40 sp chronometer, 20 sp title, 14 sp text, bar;
  - drawables for the yellow and green backgrounds.
- WorkoutSession.refreshLocked(): the promotion check and cache; the foreground service may start on notification presses and onAlarm; on DONE, stopForeground(DETACH).
- ALERT_TIMEOUT_MS = 90 s; alert copy as in B5.
- JS (other team, additive): SessionPlanStep.memo; the promoted state in permissions; the Settings rows (notification style, Live Update deep link, cooldown hint).
- compileSdk 37 for MetricStyle and the direct setShortCriticalText / setRequestPromotedOngoing calls.

Device test script for the owner's phone (about 15 minutes):
1. Lock the phone in rest: is the countdown readable at arm's length, and does one tap start the set?
2. In Spotify: chip countdown; at zero a heads-up plus an earbud chime; the chip turns to GO.
3. Tap 'רק 7 חזרות', then open the app: the set shows 7.
4. Two 60 s rests in a row: is the second alert as loud as the first?
5. Swipe Spotter from recents, then press a button: the card stays yellow and at the top.
6. Turn Live Updates off: the yellow card returns.
7. With the watch app closed: one buzz per rest, none on set changes.
8. One UI: lock-screen notification style Details; check the card's position against the Now Bar.
