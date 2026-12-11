## Source coverage and caveats
- **Reddit was unreachable.** WebSearch refuses the `reddit.com` domain filter, and WebFetch failed on every host I tried (`www.reddit.com` refused; apps.apple.com, setgraph.app, corahealth.app, gummysearch.com, talk.macpowerusers.com and a redlib mirror did not resolve). To read primary pages, those hosts would need to be allowed in the session's network settings.
- **Where the quotes come from:** search-result snippets from App Store and Play listings, review aggregators (unitQ, justuseapp, unstar, mwm.ai), vendor feedback boards (Trainerize/ABC Ideas, WHOOP Community, Bevel Canny), app help centres and changelogs, and comparison blogs.
- **What I could not verify:** "Reddit consensus" statements come second-hand from competitor blogs (Setgraph, Cora) and are marked [2nd-hand]. Claims from my own background knowledge are marked [memory].
- **Frequency estimates are my judgement**, based on how many independent source clusters repeat each issue. They are not measured counts unless a number is cited.

---

## 1. Pain points, ranked

**P1. Paywalls on basics, and especially features taken away after the fact.** Frequency: very high, roughly 20–30% of negative reviews. Unstar's analysis of 1–3★ reviews across the Health & Fitness category puts "Subscription Pricing & Free Tier Limitations" at **24%** ([unstar](https://unstar.app/blog/health-fitness-app-reviews-what-users-really-want-2026)).
- **Strong:** the free tier caps you at 3 routines. One reviewer: "with the free version, you can save a maximum of 3 workout templates". Third-party sources say charts, measurements and the plate calculator are PRO-only ([itechguides](https://www.itechguides.com/products/strong/), [App Store](https://apps.apple.com/app/id464254577)).
- **Hevy:** the free tier allows 4 routines, 7 custom exercises and **3 months of graph history** ([aitoolsbakery](https://aitoolsbakery.com/?p=18424), [Hevy help](https://help.hevyapp.com/hc/en-us/articles/35119778922263)).
- **Gravitus:** "features that were once fully available are now locked behind a paywall" ([App Store](https://apps.apple.com/us/app/id965383840)).
- **StrongLifts:** "previously paid for this app outright but got convinced to switch to the subscription for an additional fee". Former lifetime buyers now need a subscription to log ([justuseapp](https://justuseapp.com/en/app/488580022/stronglifts-weight-lifting-log/reviews), [freedom251](https://freedom251.com/apps/stronglifts/)).
- **Boostcamp:** donation prompts described as "aggressive", and features that were free were moved behind payment ([justuseapp](https://justuseapp.com/en/app/1529354455/boostcamp-gym-workout-planner/reviews)).
- **Fitbod:** charged after cancelling, and refunds were hard to get ([Trustpilot](https://www.trustpilot.com/review/fitbod.me)). **MacroFactor Workouts** has no free tier at all ([Play](https://play.google.com/store/apps/details?id=com.sbs.train)).

**P2. The rest timer dies, goes silent or vanishes in the background or on the lock screen.** Frequency: high, and it causes outsized anger because it breaks every set. It shows up in changelogs of at least 4 apps and on several feature boards.
- **Hevy, Android:** v1.29.14 was "rolling back the persistent rest timer notification as it is causing issues on some devices" ([APKMirror](https://www.apkmirror.com/apk/hevy-gym-workout-tracker/hevy-gym-log-workout-tracker/hevy-gym-log-workout-tracker-1-29-14-release/)). v1.30.30 "fixed the rest timer alarm not going off when the app is in the background on some Android 14 devices" ([APKMirror](https://www.apkmirror.com/apk/hevy-gym-workout-tracker/hevy-gym-log-workout-tracker/hevy-gym-log-workout-tracker-1-30-30-release/)).
- **Strongsplit:** "sometimes my rest timer does not notify me via banner or sound when I'm on my Lock Screen" ([App Store](https://apps.apple.com/app/id6742700868)).
- **Dropset:** "the app could kick you out of a workout after leaving it in the background… our timers wasn't audible when locking the phone" ([App Store](https://apps.apple.com/kz/app/id6444746146)).
- **Reset when switching apps:** "rest timers resetting when multitasking" ([mwm.ai](https://mwm.ai/apps/boostcamp-gym-workout-fitness/1529354455)) [2nd-hand]. Lifters "hate timers that don't send notifications or that reset when you switch apps" ([Setgraph synthesis](https://setgraph.app/ai-blog/best-workout-tracker-app-reddit)) [2nd-hand].
- **WHOOP users asking for it:** "Add a rest timer in the iphone dynamic island… to see their rest time while using other apps" ([WHOOP](https://www.community.whoop.com/t/feature-request-dynamic-island-timer-for-strength-trainer/16274)). "a widget on the lock screen… start and stop sets and see a timer" ([WHOOP](https://www.community.whoop.com/t/strength-trainer-feedback-rest-timer-workflow-progression-targets-notes-measurements-and-exercise-mapping/14544)).
- **MacroFactor Workouts** shipped without "a working notification sound" ([App Store](https://apps.apple.com/us/app/6737156524)).
- **Root cause on Android:** OEM battery killers. Samsung's "Put unused apps to sleep" and Xiaomi's autostart setting are known to kill background apps ([dontkillmyapp](https://dontkillmyapp.com/samsung)). There is a guide specific to Capacitor apps ([dev.to](https://dev.to/szymonwalczak/surviving-android-battery-killers-in-capacitor-apps-4im7)).
- **What competitors now ship:** Boostcamp shows the countdown on the iOS Lock Screen and Dynamic Island, and as an **ongoing Android notification** ([Boostcamp](https://www.boostcamp.app/features/rest-timer)). Hevy's widget has ±15s and Skip ([Hevy help](https://help.hevyapp.com/hc/en-us/articles/35649846517399)).

**P3. Data loss, and crashes during or right after a workout.** Frequency: medium in volume but the most damaging to trust. It is the top reason people leave an app they otherwise like.
- **Strong, March 2025:** "App was great then there was an update, I lost all my workouts and had to make a new profile with the same email" and "crashing immediately after I complete a workout" ([unitQ](https://unitq.com/unitq-scorecards/strongworkouttracker)).
- **Strong → Hevy migration:** one forum user says Strong was "randomly deleting workouts and routines" and that Hevy "seems to be where most Strong exiles go" ([MPU forum](https://talk.macpowerusers.com/t/gym-iphone-app-recommendation/32667)) [2nd-hand snippet].
- **Hevy:** an active workout "will be lost and not be able to be recovered if the app is uninstalled before it is saved" ([Hevy help](https://help.hevyapp.com/hc/en-us/articles/38223672272791)).
- **FitNotes iOS:** "I'm bummed I lost all of my data" after an iOS upgrade ([justuseapp](https://justuseapp.com/en/app/1059245195/fitnotes-workout-tracker/reviews)).
- **Discard with no undo:** a mistaken Discard usually cannot be recovered in any app ([search cluster](https://intercom.help/moves-app/en/articles/12482294-help-i-deleted-a-workout-by-accident-how-do-i-get-it-back)).

**P4. Too many taps, slow logging, and redesigns that add friction.** Frequency: high, and it is the main reason people pick one logger over another.
- **MyFitnessPal v26.16 redesign:** "the latest update takes more taps to see what I have eaten". The rating fell from 3.24★ to 1.54★ by one source, or from 3.67 to 1.82 by MyNetDiary's monthly scorecards ([mwm.ai](https://mwm.ai/articles/myfitnesspal-v26-16-0-replaces-diary-with-new-ui-sparking-rating-drop-in-april-2026), [MyNetDiary](https://www.mynetdiary.com/diet-app-scorecard-april-2026.html)).
- **Android Central on Strong vs FitNotes:** "more cumbersome and not nearly as easy to use" ([Android Central](https://www.androidcentral.com/best-fitness-apps-android)).
- **Benchmarks competitors advertise:** Hevy claims 1 tap per set when values carry over and 2 taps when edited ([Hevy](https://www.hevyapp.com/?p=18230)). Setgraph claims 1–2 seconds per set with swipes (vendor claim).
- **Screen sleeping:** users dislike unlocking the phone for every set. Hevy has a "Keep Awake During Workout" setting ([Hevy](https://www.hevyapp.com/features/workout-settings/)), and a Bevel request for the same is marked in progress ([Bevel](https://feedback.bevel.health/feature-requests/p/keep-screen-alive-during-workout)).

**P5. Can't see last session's numbers while logging.** Frequency: high. It is one of the most repeated requests on every board for apps that lack it.
- **Trainerize coach:** "previous workout info doesn't show, so they can't do the workout and track at the same time" ([ABC Ideas](https://ideas.abcfitness.com/forums/167887-coach-trainer-abc-trainerize/suggestions/18618802-when-you-track-a-workout-have-the-previous-workout)). There is a separate request to "see last week's weight and reps" ([ABC Ideas](https://ideas.abcfitness.com/forums/167887-coach-trainer-abc-trainerize/suggestions/40835176-while-a-client-is-training-allow-them-to-see-last)).
- **Bevel:** exercises added mid-workout don't show the last weight used, and previous values are scoped to a single template ([Bevel](https://feedback.bevel.health/feature-requests/p/cross-template-exercise-synchronization)).
- **Users split on prefill.** Against: "please don't prefill and make me erase" and "auto-populate = no progress". Compromise: "auto populated numbers a light grey so people know they are previous results" ([ABC Ideas](https://ideas.abcfitness.com/forums/940789-client-gym-members-abc-trainerize/suggestions/5728988-have-sets-and-weights-auto-fill-with-previous-numb)).

**P6. Ads, clutter, unwanted social features and gamification.** Frequency: medium.
- **JEFIT:** "main page is bloated with low-quality ads, ads for Premium, and article links" ([Slant](https://www.slant.co/options/3688/alternatives/~jefit-alternatives)).
- **StrengthLog:** "cluttered main page hitting you in the face with statistics and graphs" ([Setgraph](https://setgraph.app/ai-blog/best-workout-tracker-app-reddit)) [2nd-hand].
- **Hevy:** accounts are public by default, and "there is no option to remove the Discover feature" ([Hevy help](https://help.hevyapp.com/hc/en-us/articles/35688036014231)).
- **Streaks and achievements:** apps that "go overboard with notifications about streaks or achievements annoy the Reddit demographic" [2nd-hand].

**P7. Exercise demos that are poor, won't load, or show one fixed angle.** Frequency: low to medium. It matters to us because 3D demos are our differentiator.
- **Lyfta:** a user asked for rotatable videos; the developer replied "Noted about making videos rotatable" ([App Store](https://apps.apple.com/app/id6443740936)).
- **Gym TrAIcker:** had to fix "avatar and equipment alignment across all 150 exercises, correcting bikes, benches, cables, row machines, leg presses" ([App Store](https://apps.apple.com/app/id6760318583)). This is exactly the risk for a procedural mannequin.
- **Loading:** "the animations don't load… all I get is the loading symbol spinning" (unnamed App Store listing).
- **Text-first users:** "I don't want to watch videos, I just want to know what the next workout is and how to do it!"
- **A CUNY guide on judging fitness apps** says demos should show full speed, keep key joints in frame and include setup details ([CUNY](https://pressbooks.cuny.edu/homefitness/chapter/fitness-apps-for-home-workouts/)).

**P8. No sticky per-exercise notes or machine settings.** Frequency: medium, and highly voted where it is requested.
- "How has this feature still not been implemented? It's the second most voted suggestion" ([ABC Ideas](https://ideas.abcfitness.com/forums/940789-client-gym-members-abc-trainerize/suggestions/48783845-exercise-notes)).
- "I switch machines if one is taken, and the settings are different since they're from different brands". Users currently keep seat heights in a photo of an Excel sheet ([seat/cable settings request](https://ideas.abcfitness.com/forums/940789-client-gym-members-abc-trainerize/suggestions/17801866-cell-for-seat-height-or-cable-settings)).

**P9. Sync and export lock-in.**
- **Strong:** reviewers complain that CSV export is Pro-only ([unstar](https://unstar.app/blog/strava-strong-fitbod-nike-run-club-peloton-apple-fitness-workout-apps-ranked-2026)). Other sources say export is free, so this is contested.
- **Importing elsewhere:** "each app's CSV is different, and most don't build importers" ([LastLift](https://lastlift.pages.dev/articles/how-to-switch-workout-tracker-apps/)). Hevy imports only Strong's CSV, and routines don't carry over ([Hevy help](https://help.hevyapp.com/hc/en-us/articles/35687878672663)).
- **Hevy → Apple Health:** workouts logged while sync was broken never backfill.

**P10. Offline failures.** Frequency: low but severe. Gyms in basements have no signal.
- Trainerize clients screenshot their workouts because they cannot log without service ([ABC Ideas](https://ideas.abcfitness.com/forums/167887-coach-trainer-abc-trainerize/suggestions/6595234-allow-workout-stats-to-be-tracked-without-a-wirele)).
- MacroFactor Workouts sometimes needs internet to validate the subscription ([MF help](https://help.macrofactorapp.com/en/articles/366-troubleshoot-internet-connectivity)).

**P11. Wrong load math.** Frequency: low to medium. It causes quiet distrust of charts and PRs.
- **Dumbbells:** apps disagree on per-hand versus total weight (Fitbod: per hand; Bench: total; StrengthLog warns about distorted volume) ([Moves](https://intercom.help/moves-app/en/articles/9627435-do-i-log-weight-per-hand-or-combined-weight-for-an-exercise)).
- **Bodyweight, assisted and weighted pull-ups:** Hevy needs three separate exercise types. An assisted set with more assistance can show up as a "PR", and custom bodyweight exercises don't add bodyweight to volume ([Hevy help](https://help.hevyapp.com/hc/en-us/articles/38386262243223)). This is directly relevant to the user's 8 sets of bodyweight pull-ups.

**P12. RTL and Hebrew are neglected.**
- Hevy ships 12 languages and **no Hebrew** ([App Store](https://apps.apple.com/app/id1458862350)).
- Trainerize: with the phone set to Hebrew, "customers with an Android cell phone cannot see the calendar and training sessions" ([ABC Ideas](https://ideas.abcfitness.com/forums/167887-coach-trainer-abc-trainerize/suggestions/47244677-right-to-left-language-support-on-android-phones)).
- This is a clear market gap for us.

**P13. Watch apps** (Strong's watch app stopping mid-workout, no handoff between phone and watch) ([unstar](https://unstar.app/blog/strava-strong-fitbod-nike-run-club-peloton-apple-fitness-workout-apps-ranked-2026)). Out of scope for v1; noted only.

---

## 2. What users love, ranked

1. **Fast, plain logging.**
   - "Simple layout. Easy to use rest timer. I love it." ([strong.app/love](https://strong.app/love))
   - "simplicity and cleanliness… minimal features" (Strong App Store review)
   - FitNotes "does exactly one thing… with the minimum friction possible" ([Android Authority](https://cellphoneplans.androidauthority.com/CellPhones/Guides/fitnotes-app-review))
2. **Previous values inline.** Hevy's PREVIOUS column shows values like "45kg x 9" for each set, scoped either to the exercise or to the routine ([Hevy](https://www.hevyapp.com/features/track-exercises/)). A Strong reviewer liked having "information from previous workouts available to compare with today's performance".
3. **Rest timer that starts itself when a set is checked,** with ±15s and Skip from the notification or lock screen, a per-exercise default or off switch, and no timer after a drop set ([Hevy](https://www.hevyapp.com/features/workout-rest-timer/), [screensdesign](https://screensdesign.com/articles/workout-app-rest-timer-controls-ux/)).
4. **Live PR banner the moment a set beats a record.** Hevy tracks five PR types: estimated 1RM, heaviest weight, best set volume, most reps, and longest duration ([Hevy help](https://help.hevyapp.com/hc/en-us/articles/36012016405655)).
5. **Set types: warm-up, drop, failure, plus supersets.** "[the devs] know how important it is to be able to label drop sets, failure sets, supersets" and "a feature that not a lot of other apps offer" ([App Store](https://apps.apple.com/is/app/id1458862350?l=en-gb)). Users want warm-ups kept out of volume and PRs.
6. **Free, with no ads.** "shared it with the world, without losing it down with ads" (FitNotes Play review). Hevy wins "best free tracker" debates [2nd-hand].
7. **Full-history charts:** estimated 1RM, heaviest weight, volume. Users resent Hevy capping free history at 3 months.
8. **Warm-up and plate calculators** (Hevy, HeavySet, Platepusher).
9. **Keep-screen-awake** during a workout.
10. **Exercise animations with instructions.** Hevy's are called "informative"; a Fitloop reviewer called its in-workout videos "a AMAZING touch".
11. **Data you own:** CSV export, and import from Strong and Hevy.
12. **Optional progression hints.** Alpha Progression's per-set recommendations and Liftin's automatic progressive overload are praised, but only when optional.

## 3. Why people switch apps (most common first)
1. Paywalls or price changes, worst when retroactive (StrongLifts, Gravitus, Boostcamp).
2. Data loss or a buggy update (Strong 2025 → Hevy).
3. Signs the app is abandoned: "a shame that the app is abandoned" (Strong review, [unitQ](https://unitq.com/unitq-scorecards/strongworkouttracker)).
4. A redesign that adds taps (MyFitnessPal).
5. Ads (JEFIT → FitNotes).
6. Billing or cancellation trouble (Fitbod).
7. A timer or watch feature that doesn't work.

Importing from the old app lowers the cost of switching: Hevy's official Strong CSV import is one example.

---

## 4. Must not get wrong: Forma checklist

**Timer (Android native plugin)**
- [ ] Store `endAt` as an absolute epoch timestamp. Never count down in JS; derive the display from `endAt` on every resume.
- [ ] Run a foreground service with a notification that uses `setUsesChronometer(true)` and `setChronometerCountDown(true)`, so the countdown ticks with no app wake-ups.
- [ ] Notification actions: −15s, +15s, Skip, Open. Use a high-importance channel, and show it on the lock screen.
- [ ] Fire the end-of-rest alert with an exact alarm (`setExactAndAllowWhileIdle` or `setAlarmClock`) plus sound and vibration, and offer a vibrate-only option.
- [ ] Handle permissions: `POST_NOTIFICATIONS` (Android 13+), `SCHEDULE_EXACT_ALARM` / `USE_EXACT_ALARM` (Android 12+), and declaring a `foregroundServiceType` (Android 14+) [memory].
- [ ] On first timer use, detect battery optimisation, and on Samsung and Xiaomi show a guided fix (unrestricted battery, autostart).
- [ ] Test on Android 14, 15 and 16 with the screen locked, under Doze, after swiping the app away, and after the process is killed.
- [ ] Hevy had to roll back its persistent notification once. Ship it behind a kill-switch and do device QA first.
- [ ] PWA fallback: be honest in the UI that a live countdown in the notification shade needs the Android app.

**Zero data loss**
- [ ] Write every set edit to IndexedDB as it happens, not when the workout is finished.
- [ ] Restore the active workout automatically after a crash, kill or reload.
- [ ] Call `navigator.storage.persist()`.
- [ ] Test Dexie migrations against fixtures from every previous schema version.
- [ ] Use soft deletes with an undo toast. "Discard workout" needs a confirm step plus an undo.
- [ ] Offer one-tap JSON/CSV export and an optional automatic backup. Import Strong and Hevy CSVs to attract users switching.

**Logging speed**
- [ ] Completing a set with the same values as last time takes 1 tap; changing weight or reps takes 3 taps or fewer.
- [ ] Use a custom numeric pad with ± step buttons (2.5 / 1.25 kg, or the machine's stack step) so the OS keyboard never jumps the layout.
- [ ] Tap targets at least 48dp and reachable with the thumb; digits readable at arm's length.
- [ ] Keep-awake ON by default during a workout.
- [ ] No modal ever blocks mid-workout; PR celebrations must not get in the way.
- [ ] Treat the core logging loop as frozen: any change that adds a tap gets rejected.

**Previous values**
- [ ] Show the previous value for each set by set index, scoped to the exercise by default with a routine-scoped option.
- [ ] Show previous values as grey ghost text that becomes the real value on tap. Never prefill values the user has to erase.
- [ ] Also show the last date and best-ever result, including for exercises added mid-workout.

**Business model**
- [ ] Logging, history, all charts and export are never paywalled, and nothing is ever gated after release.
- [ ] No ads, no forced account, no streak nagging. Social features off and private by default.

**Charts**
- [ ] Per exercise and over full history: estimated 1RM (state the formula), heaviest weight, best set volume, session volume, and reps at a given weight.
- [ ] Bodyweight exercises (pull-ups) chart reps plus added weight; assisted counts as negative load and must never register a false PR.
- [ ] Dumbbell convention (per hand) is explicit in the UI and handled correctly in volume.
- [ ] Warm-up sets are excluded from PRs and volume.

**Notes and set types**
- [ ] A sticky note per exercise plus structured machine-settings fields (seat or pin, pulley height, which machine), shown during the workout.
- [ ] Set types: warm-up, normal, drop, failure; supersets.
- [ ] Rest defaults per exercise (compounds longer, isolation shorter); a drop set starts no timer.

**Editing**
- [ ] Edit any past workout and set; delete a single set; swap or reorder exercises mid-workout; edit the program without touching history.

**Demos**
- [ ] Bundled offline with no loading spinner.
- [ ] Rotatable; equipment (bench decline angle, cable height, leg press, Roman chair) aligned with the mannequin's contact points.
- [ ] A text summary first (setup cues, execution, common mistakes), with the 3D view optional so it never gets in the way of logging.

**Hebrew and RTL**
- [ ] Fully mirrored layout in the Android WebView.
- [ ] Wrap numbers and units in bidi isolation (e.g. "100 ק״ג × 8").
- [ ] Charts, date pickers and swipe directions tested in RTL.

**Offline and units**
- [ ] Works fully offline; the network is never required, including for licence checks.
- [ ] kg/lb set globally with a per-exercise override.