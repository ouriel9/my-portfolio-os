# Derived muscle lists: today vs the work map

*Generated from `src/data/anatomy` (`workMaps.ts`, `derived.ts`) by
`WRITE_DERIVED_LISTS=1 npx vitest run src/data/anatomy/derivedListsDoc.test.ts`. Do not edit by hand:
the same test fails when this file no longer matches the data.*

## תקציר לבעלים

המתג "ספירת נפח לפי מפת העבודה" (הגדרות → אימון) כבוי. כשהוא כבוי, הנפח השבועי נספר כמו היום. כשהוא
פועל, הרשימות "עיקרי" ו"משני" של כל תרגיל נגזרות ממפת העבודה: שריר שאזור שלו ברמה 3 הוא עיקרי (סט
שלם), שריר שהרמה הגבוהה שלו 2 הוא משני (חצי סט), ורמה 1 מוצגת אבל לא נספרת. הנפח מחושב בכל קריאה,
ולכן גם שבועות קודמים יוצגו לפי הרשימות החדשות.

- 18 מתוך 44 התרגילים שומרים על הרשימות של היום; 26 משתנים.
- 21 שינויים מופיעים במפרט (V3-SPEC §8.4), וכולם משוחזרים.
- 11 שינויים נוספים לא מופיעים במפרט. הם נובעים מהנתונים או מכללי הרמות, וצריך לקרוא גם אותם לפני הפעלת המתג.
- כל שינוי, עם הסיבה בעברית ובאנגלית, מופיע בטבלאות שלמטה.

## Summary

Level 3 = primary (1 set), level 2 = secondary (0.5 set), level 1 = drawn, never counted (V3-SPEC X5,
D16). The switch `volumeFromWorkMap` is off by default (§17 decision 27); with it on, the derived lists
replace today's lists wherever weekly volume is counted, past weeks included (volume is computed on read).
Custom exercises keep their own lists.

- 18 of 44 library exercises keep today's lists; 26 change.
- 21 changes are the ones V3-SPEC §8.4 lists: all reproduced.
- 11 further changes are not in §8.4. [reg §7] said "everything not listed derives to the same
  lists as today", but its own §5 table did not. Where only C/D evidence decided, the level was aligned to keep
  today's list (last section); the changes below are the ones the evidence (A/B) or the X5 level rules support.

## Changes listed in V3-SPEC §8.4

| Exercise | Muscle | Today | From the map | Why |
|---|---|---|---|---|
| לחיצת רגליים 45° / Leg Press (45-Degree Sled) | ישבן / Glutes | primary | secondary | לחיצת רגליים מגדילה את העכוז, אבל פחות מאשר את הרחבים.<br>Glute growth from the leg press is real but secondary to the vasti. |
| סקוואט עם מוט / Barbell Back Squat | המסטרינג / Hamstrings | secondary | not counted | סקוואט לא הגדיל את ההמסטרינג.<br>Squats did not grow the hamstrings. |
| סקוואט עם מוט / Barbell Back Squat | בטן / Abs | secondary | not counted | הבטן רק מייצבת (איזומטרי).<br>The abs only brace (isometric). |
| דדליפט / Conventional Deadlift | המסטרינג / Hamstrings | primary | secondary | ההמסטרינג כמעט לא משנים אורך; מחקרי EMG חלוקים.<br>The hamstrings change length little; EMG studies disagree. |
| פשיטת גב בספסל 45° / 45-Degree Back Extension | גב תחתון / Lower back | primary | secondary | בביצוע כציר ירך, זוקפי הגו מחזיקים את עמוד השדרה (איזומטרי).<br>With the hip-hinge set-up the erectors hold the spine (isometric). |
| מרחיקים במכונה / Hip Abduction Machine | ישבן / Glutes | secondary | primary | הרחקת ירך הגדילה את החלק העליון של העכוז הגדול.<br>Abduction grew the upper gluteus maximus. |
| לחיצת חזה במוט בשיפוע שלילי / Decline Barbell Bench Press | כתף קדמית / Front delts | secondary | not counted | פחות עבודה של הכתף הקדמית מאשר בלחיצה שטוחה.<br>Less front delt work than in the flat press. |
| הרחקת כתפיים לצדדים בשני פולים תחתונים / Bilateral Cable Lateral Raise | כתף קדמית / Front delts | secondary | not counted | הפעילות של הכתף הקדמית בהרחקה לצדדים אינה גבוהה מזו שבלחיצת חזה.<br>Front delt activity in lateral raises is no higher than in the bench press. |
| הרחקת כתפיים עם משקולות יד / Dumbbell Lateral Raise | כתף קדמית / Front delts | secondary | not counted | הפעילות של הכתף הקדמית בהרחקה לצדדים אינה גבוהה מזו שבלחיצת חזה.<br>Front delt activity in lateral raises is no higher than in the bench press. |
| היפ תראסט / Barbell Hip Thrust | מקרבים / Adductors | secondary | not counted | היפ תראסט הגדיל את הארבע ראשי ואת המקרבים פחות מסקוואט.<br>Hip thrusts grew the quads and adductors less than squats. |
| היפ תראסט / Barbell Hip Thrust | ארבע ראשי / Quads | secondary | not counted | היפ תראסט הגדיל את הארבע ראשי ואת המקרבים פחות מסקוואט.<br>Hip thrusts grew the quads and adductors less than squats. |
| סקוואט בולגרי / Bulgarian Split Squat | המסטרינג / Hamstrings | secondary | not counted | בדומה לסקוואט, שלא הגדיל את ההמסטרינג.<br>By analogy to squats, which did not grow the hamstrings. |
| כפיפת ברכיים בישיבה / Seated Leg Curl | תאומים / Calves | secondary | not counted | עוזר משני בכפיפת הברך.<br>A minor helper in knee flexion. |
| כפיפת ברכיים בשכיבה / Lying Leg Curl | תאומים / Calves | secondary | not counted | עוזר משני בכפיפת הברך.<br>A minor helper in knee flexion. |
| מתח / Pull-Up | בטן / Abs | secondary | not counted | הבטן רק מייצבת (איזומטרי).<br>The abs only brace (isometric). |
| חתירה בישיבה בפולי תחתון (משולש) / Seated Cable Row (V-Handle) | גב תחתון / Lower back | secondary | not counted | הגו כמעט לא זז.<br>The torso barely moves. |
| פייס פול בפולי עם חבל / Face Pull | כתף אמצעית / Side delts | secondary | not counted | הכתף האמצעית רק מחזיקה את הזרוע למעלה (איזומטרי).<br>The side delts only hold the arm up (isometric). |
| כפיפות בטן במכונה / Ab Crunch Machine | כופפי ירך / Hip flexors | secondary | not counted | תלוי במכונה; עוזר משני.<br>Depends on the machine; a minor helper. |
| הרמות רגליים בתלייה / Hanging Leg Raise | רחב גבי / Lats | secondary | not counted | הרחב הגבי רק מייצב את התלייה.<br>The lats only steady the hang. |
| פשיטת מרפקים בשכיבה עם מוט EZ / Lying EZ-Bar Skull Crusher | אמות / Forearms | secondary | not counted | אחיזה בלבד.<br>Grip only. |
| דדליפט רומני / Romanian Deadlift | גב עליון / Upper back | secondary | not counted | החזקת המוט, בלי קירוב שכמות.<br>Holding the bar, with no shoulder-blade retraction. |

## Further changes (not in V3-SPEC §8.4)

| Exercise | Muscle | Today | From the map | Why |
|---|---|---|---|---|
| לחיצת חזה במוט על ספסל שטוח / Barbell Bench Press | חזה עליון / Upper chest | not counted | secondary | החלק הבריחי עובד משמעותית גם בלחיצה שטוחה (EMG), כמו שכבר נספר בלחיצת חזה עם משקולות יד.<br>The clavicular part works substantially in a flat press too (EMG), as the dumbbell bench press already counts. |
| מכונת פרפר / Pec Deck (Machine Fly) | חזה עליון / Upper chest | not counted | secondary | במחקר של 12 שבועות החלק הבריחי גדל בערך כמו חלק עצם החזה והצלעות.<br>In a 12-week trial the clavicular part grew about as much as the sternocostal part. |
| פשיטת גב בספסל 45° / 45-Degree Back Extension | גב עליון / Upper back | secondary | not counted | אין עבודה של השכמות; זוקפי הגו בחלק החזי נספרים כגב תחתון.<br>No shoulder-blade work; the thoracic erectors count as lower back. |
| לחיצת כתפיים בעמידה / Standing Overhead Press | בטן / Abs | secondary | not counted | הבטן רק מייצבת (איזומטרי), כמו במתח.<br>The abs only brace (isometric), as in the pull-up. |
| פולי עליון / Lat Pulldown | טרפזים / Traps | not counted | secondary | פולי עליון נע כמו מתח, שבו הטרפזים כבר נספרים.<br>The pulldown moves like the pull-up, which already counts the traps. |
| מקבילים / Parallel Bar Dip | בטן / Abs | secondary | not counted | הבטן רק מייצבת (איזומטרי), כמו במתח.<br>The abs only brace (isometric), as in the pull-up. |
| שכיבות סמיכה / Push-Up | חזה עליון / Upper chest | not counted | secondary | כמו בלחיצה שטוחה.<br>As in the flat press. |
| שכיבות סמיכה / Push-Up | בטן / Abs | secondary | not counted | הבטן רק מייצבת (איזומטרי), כמו במתח.<br>The abs only brace (isometric), as in the pull-up. |
| פלאנק / Plank | כתף קדמית / Front delts | secondary | not counted | מייצב איזומטרי בלבד; בפלאנק נספרים הבטן והאלכסוניים.<br>An isometric stabiliser only; the plank counts the abs and obliques. |
| פלאנק / Plank | ישבן / Glutes | secondary | not counted | מייצב איזומטרי בלבד; בפלאנק נספרים הבטן והאלכסוניים.<br>An isometric stabiliser only; the plank counts the abs and obliques. |
| פלאנק / Plank | ארבע ראשי / Quads | secondary | not counted | מייצב איזומטרי בלבד; בפלאנק נספרים הבטן והאלכסוניים.<br>An isometric stabiliser only; the plank counts the abs and obliques. |

## Planned sets per muscle: one A + one B of the bundled program "My program"

Every planned set counted as a hard set, fractional rule. A week with two A and two B doubles these.

| Muscle | Today | From the map | Difference |
|---|---|---|---|
| יד קדמית / Biceps | 16 | 16 | — |
| ברכיאליס / Brachialis | 16 | 16 | — |
| אמות / Forearms | 14 | 14 | — |
| חזה / Chest | 12 | 12 | — |
| רחב גבי / Lats | 12 | 12 | — |
| יד אחורית / Triceps | 12 | 12 | — |
| ישבן / Glutes | 10 | 10 | — |
| כתף אחורית / Rear delts | 10 | 10 | — |
| טרפזים / Traps | 10 | 10 | — |
| גב עליון / Upper back | 12 | 10 | −2 |
| המסטרינג / Hamstrings | 8 | 8 | — |
| ארבע ראשי / Quads | 8 | 8 | — |
| מקרבים / Adductors | 6 | 6 | — |
| אלכסוניים / Obliques | 6 | 6 | — |
| מרחיקים / Abductors | 4 | 4 | — |
| בטן / Abs | 8 | 4 | −4 |
| תאומים / Calves | 6 | 4 | −2 |
| כתף קדמית / Front delts | 8 | 4 | −4 |
| גב תחתון / Lower back | 8 | 4 | −4 |
| כתף אמצעית / Side delts | 4 | 4 | — |
| חזה עליון / Upper chest | 0 | 4 | +4 |
| כופפי ירך / Hip flexors | 2 | 0 | −2 |

## All library exercises

Variant = the set-up the 3D clip shows (`clipVariants.ts`). Row grade (X6): A ≥ 2 longitudinal trials agree;
B one regional trial or consistent acute data plus mechanics; C one EMG study, extrapolation or mechanics only.

| Exercise | Variant | Today primary | Today secondary | Map primary | Map secondary | Row grade | Changed |
|---|---|---|---|---|---|---|---|
| Barbell Bench Press (`barbell-bench-press`) | flat | chest | front-delts, triceps | chest | upper-chest, front-delts, triceps | B | yes |
| Decline Barbell Bench Press (`decline-barbell-bench-press`) | decline-13 | chest | triceps, front-delts | chest | triceps | C (contested) | yes |
| Incline Barbell Bench Press (`incline-barbell-bench-press`) | incline-30 | upper-chest | chest, front-delts, triceps | upper-chest | chest, front-delts, triceps | B (contested) |  |
| Pec Deck (Machine Fly) (`pec-deck`) | handles-mid-chest | chest | front-delts | chest | upper-chest, front-delts | B | yes |
| Rope Triceps Pushdown (`rope-triceps-pushdown`) | arms-at-sides | triceps | — | triceps | — | B |  |
| Overhead Cable Triceps Extension (`overhead-cable-triceps-extension`) | overhead-cable | triceps | — | triceps | — | B |  |
| Bilateral Cable Lateral Raise (`cable-lateral-raise-bilateral`) | low-pulleys-crossed | side-delts | front-delts, traps | side-delts | traps | B | yes |
| Face Pull (`face-pull`) | eye-level-external-rotation | rear-delts, upper-back | traps, side-delts | rear-delts, upper-back | traps | C | yes |
| Cable Reverse Fly (`cable-reverse-fly`) | high-pulleys-crossed | rear-delts | upper-back, traps | rear-delts | upper-back, traps | C |  |
| Ab Crunch Machine (`ab-crunch-machine`) | machine | abs | obliques, hip-flexors | abs | obliques | C (contested) | yes |
| Pull-Up (`pull-up`) | overhand-dead-hang | lats | upper-back, biceps, brachialis, rear-delts, traps, forearms, abs | lats | rear-delts, biceps, brachialis, forearms, upper-back, traps | B | yes |
| Seated Cable Row (V-Handle) (`seated-cable-row`) | v-handle-narrow | lats, upper-back | rear-delts, traps, biceps, brachialis, forearms, lower-back | lats, upper-back | rear-delts, biceps, brachialis, forearms, traps | B | yes |
| Seated Incline Dumbbell Curl (65°) (`seated-dumbbell-curl`) | backrest-65 | biceps | brachialis, forearms | biceps | brachialis, forearms | B |  |
| Seated Incline Hammer Curl (65°) (`seated-hammer-curl`) | backrest-65-neutral | brachialis, forearms | biceps | brachialis, forearms | biceps | C (contested) |  |
| Machine Preacher Curl (`preacher-curl-machine`) | machine | biceps, brachialis | forearms | biceps, brachialis | forearms | B |  |
| Leg Press (45-Degree Sled) (`leg-press`) | sled-45-mid-platform | quads, glutes | adductors | quads | glutes, adductors | B | yes |
| Leg Press Calf Raise (`leg-press-calf-raise`) | toes-straight-knees-straight | calves | — | calves | — | B |  |
| Leg Extension (`leg-extension`) | upright-seat | quads | — | quads | — | A |  |
| Seated Leg Curl (`seated-leg-curl`) | seated | hamstrings | calves | hamstrings | — | B | yes |
| Lying Leg Curl (`lying-leg-curl`) | prone | hamstrings | calves | hamstrings | — | B | yes |
| Hip Abduction Machine (`hip-abduction-machine`) | seated-upright | abductors | glutes | glutes, abductors | — | B | yes |
| Hip Adduction Machine (`hip-adduction-machine`) | seated | adductors | — | adductors | — | C |  |
| 45-Degree Back Extension (`back-extension-45`) | hip-hinge | lower-back, glutes, hamstrings | upper-back | glutes, hamstrings | lower-back | B | yes |
| Side Back Extension (45-Degree Bench) (`side-back-extension`) | bench-45-side | obliques | lower-back | obliques | lower-back | C |  |
| Barbell Back Squat (`barbell-back-squat`) | parallel | quads, glutes | adductors, hamstrings, lower-back, abs | glutes, quads | lower-back, adductors | A | yes |
| Conventional Deadlift (`conventional-deadlift`) | conventional | glutes, hamstrings, lower-back | quads, adductors, upper-back, traps, lats, forearms | lower-back, glutes | forearms, lats, upper-back, traps, adductors, quads, hamstrings | C (contested) | yes |
| Romanian Deadlift (`romanian-deadlift`) | barbell | hamstrings, glutes | lower-back, adductors, upper-back, forearms | glutes, hamstrings | forearms, lower-back, adductors | B | yes |
| Standing Overhead Press (`standing-overhead-press`) | standing-barbell | front-delts | side-delts, triceps, upper-chest, traps, abs | front-delts | upper-chest, side-delts, triceps, traps | B | yes |
| Seated Dumbbell Shoulder Press (`seated-dumbbell-shoulder-press`) | seated-backrest | front-delts | side-delts, triceps, upper-chest, traps | front-delts | upper-chest, side-delts, triceps, traps | B |  |
| Incline Dumbbell Press (`incline-dumbbell-press`) | incline-30 | upper-chest | chest, front-delts, triceps | upper-chest | chest, front-delts, triceps | B (contested) |  |
| Dumbbell Bench Press (`dumbbell-bench-press`) | flat | chest | front-delts, triceps, upper-chest | chest | upper-chest, front-delts, triceps | B |  |
| Lat Pulldown (`lat-pulldown`) | overhand-wide | lats | upper-back, biceps, brachialis, rear-delts, forearms | lats | rear-delts, biceps, brachialis, forearms, upper-back, traps | B | yes |
| Barbell Bent-Over Row (`barbell-bent-over-row`) | torso-30-45-elbows-45 | lats, upper-back | rear-delts, traps, biceps, brachialis, lower-back, forearms | lats, upper-back | rear-delts, biceps, brachialis, forearms, traps, lower-back | C |  |
| One-Arm Dumbbell Row (`one-arm-dumbbell-row`) | neutral-elbow-to-hip | lats, upper-back | rear-delts, traps, biceps, brachialis, forearms | lats, upper-back | rear-delts, biceps, brachialis, forearms, traps | C |  |
| Parallel Bar Dip (`parallel-bar-dip`) | torso-forward | chest, triceps | front-delts, abs | chest, triceps | front-delts | C | yes |
| Push-Up (`push-up`) | standard | chest | front-delts, triceps, abs | chest | upper-chest, front-delts, triceps | B | yes |
| Bulgarian Split Squat (`bulgarian-split-squat`) | rear-foot-elevated | quads, glutes | adductors, abductors, hamstrings | glutes, quads | abductors, adductors | C (contested) | yes |
| Barbell Hip Thrust (`barbell-hip-thrust`) | barbell-bench | glutes | hamstrings, quads, adductors | glutes | hamstrings | B | yes |
| Plank (`plank`) | forearm | abs | obliques, glutes, front-delts, quads | abs | obliques | C | yes |
| Cable Crossover (High-to-Low) (`cable-crossover`) | high-to-low | chest | front-delts | chest | front-delts | C |  |
| Dumbbell Lateral Raise (`dumbbell-lateral-raise`) | dumbbell | side-delts | front-delts, traps | side-delts | traps | B | yes |
| Barbell Curl (`barbell-curl`) | standing | biceps | brachialis, forearms | biceps | brachialis, forearms | B |  |
| Hanging Leg Raise (`hanging-leg-raise`) | straight-legs | abs, hip-flexors | obliques, forearms, lats | abs, hip-flexors | forearms, obliques | C (contested) | yes |
| Lying EZ-Bar Skull Crusher (`lying-ez-bar-skull-crusher`) | arms-tilted-back | triceps | forearms | triceps | — | C | yes |

## Volume credit per hard set, from the map

| Exercise | 1 set | 0.5 set |
|---|---|---|
| `barbell-bench-press` | chest | upper-chest, front-delts, triceps |
| `decline-barbell-bench-press` | chest | triceps |
| `incline-barbell-bench-press` | upper-chest | chest, front-delts, triceps |
| `pec-deck` | chest | upper-chest, front-delts |
| `rope-triceps-pushdown` | triceps | — |
| `overhead-cable-triceps-extension` | triceps | — |
| `cable-lateral-raise-bilateral` | side-delts | traps |
| `face-pull` | rear-delts, upper-back | traps |
| `cable-reverse-fly` | rear-delts | upper-back, traps |
| `ab-crunch-machine` | abs | obliques |
| `pull-up` | lats | rear-delts, biceps, brachialis, forearms, upper-back, traps |
| `seated-cable-row` | lats, upper-back | rear-delts, biceps, brachialis, forearms, traps |
| `seated-dumbbell-curl` | biceps | brachialis, forearms |
| `seated-hammer-curl` | brachialis, forearms | biceps |
| `preacher-curl-machine` | biceps, brachialis | forearms |
| `leg-press` | quads | glutes, adductors |
| `leg-press-calf-raise` | calves | — |
| `leg-extension` | quads | — |
| `seated-leg-curl` | hamstrings | — |
| `lying-leg-curl` | hamstrings | — |
| `hip-abduction-machine` | glutes, abductors | — |
| `hip-adduction-machine` | adductors | — |
| `back-extension-45` | glutes, hamstrings | lower-back |
| `side-back-extension` | obliques | lower-back |
| `barbell-back-squat` | glutes, quads | lower-back, adductors |
| `conventional-deadlift` | lower-back, glutes | forearms, lats, upper-back, traps, adductors, quads, hamstrings |
| `romanian-deadlift` | glutes, hamstrings | forearms, lower-back, adductors |
| `standing-overhead-press` | front-delts | upper-chest, side-delts, triceps, traps |
| `seated-dumbbell-shoulder-press` | front-delts | upper-chest, side-delts, triceps, traps |
| `incline-dumbbell-press` | upper-chest | chest, front-delts, triceps |
| `dumbbell-bench-press` | chest | upper-chest, front-delts, triceps |
| `lat-pulldown` | lats | rear-delts, biceps, brachialis, forearms, upper-back, traps |
| `barbell-bent-over-row` | lats, upper-back | rear-delts, biceps, brachialis, forearms, traps, lower-back |
| `one-arm-dumbbell-row` | lats, upper-back | rear-delts, biceps, brachialis, forearms, traps |
| `parallel-bar-dip` | chest, triceps | front-delts |
| `push-up` | chest | upper-chest, front-delts, triceps |
| `bulgarian-split-squat` | glutes, quads | abductors, adductors |
| `barbell-hip-thrust` | glutes | hamstrings |
| `plank` | abs | obliques |
| `cable-crossover` | chest | front-delts |
| `dumbbell-lateral-raise` | side-delts | traps |
| `barbell-curl` | biceps | brachialis, forearms |
| `hanging-leg-raise` | abs, hip-flexors | forearms, obliques |
| `lying-ez-bar-skull-crusher` | triceps | — |

## Where the map departs from [reg §5]

### Levels aligned to today's lists (only C/D evidence decided)

| Exercise | Level change against [reg §5] | Why |
|---|---|---|
| `face-pull` | posterior cuff 2 → 3; middle trapezius 3 → 2 | keeps upper back primary and traps secondary (finish in external rotation; no face-pull study) |
| `seated-cable-row` | middle trapezius 3 → 2 (graded B); biceps 1 → 2 | the HD-EMG study found more trapezius with a WIDE grip; biceps stays secondary as today |
| `seated-dumbbell-curl` | brachioradialis 1 → 2 | a substantial elbow flexor in every grip (kleiber2015); forearms stay secondary |
| `preacher-curl-machine` | brachioradialis 1 → 2 | as above |
| `barbell-curl` | brachioradialis 1 → 2 | as above |
| `back-extension-45` | adductor magnus 2 → 1 | mechanics only; the back extension does not start counting adductors |
| `side-back-extension` | quadratus lumborum 3 → 2 | reasoning only; lower back stays secondary |
| `conventional-deadlift` | adductor magnus 3 → 2; rhomboids 1 → 2 (isometric) | mechanics only; adductors stay secondary, upper back stays secondary like the middle trapezius |
| `standing-overhead-press` | clavicular pectoral part 1 → 2 | a shoulder flexor early in the press; upper chest stays secondary |
| `seated-dumbbell-shoulder-press` | clavicular pectoral part 1 → 2 | as above |
| `barbell-bent-over-row` | middle trapezius 3 → 2; biceps 1 → 2 | reasoning only; traps and biceps stay secondary |
| `one-arm-dumbbell-row` | rhomboids 2 → 3; biceps 1 → 2 | reasoning only; upper back stays primary, biceps secondary |
| `cable-crossover` | anterior deltoid 1 → 2 | reasoning only, as in the pec deck; front delts stay secondary |
| `hanging-leg-raise` | rectus femoris 2 → 1 | works as a hip flexor here; as a quadriceps region it would start counting quads |
| `pull-up` | abdominal pectoral part 2 → 1 | one EMG study; chest stays out of the pull-up |

### Grades and flags changed by the source spot-check (9 December 2026)

PubMed and PMC answered with a bot-check page from this sandbox, so the spot-check read search-engine
extracts of the abstracts. Each source's own note is its `recheck` field in `sources.ts`.

- **barbell-back-squat, rectus femoris (level 1):** marked contested; kojic2022 shows a small rectus femoris gain and no between-muscle difference, so it no longer counts as support for "squats do not train the rectus femoris". The row stays A on kubo2019, ejap2026SquatLe and zabaletaKorta2021.
- **pec-deck, clavicular part (level 2):** C (reasoning): the 12-week trial found both parts grew about equally, so the pec is drawn uniform by default.
- **rope-triceps-pushdown, long head (level 2):** C (muscle-length reasoning): in maeo2023 the long head still grew most in this position, so the triceps is drawn uniform by default.
- **back-extension-45, semimembranosus (level 3):** C: the semimembranosus result of bourne2017 is not in its abstract.
- **leg-press, gluteus maximus and adductor magnus (level 2):** C: seen only in a secondary summary of maeoKeLp.
- **hip-abduction-machine, upper gluteus maximus:** stays B; the regional result (attarieh2026) is now seen in an abstract extract, not only a secondary summary. The seated machine is still an extrapolation from a standing cable.
- **incline presses, clavicular part:** stays B and contested; jek2022 is now read as contesting the acute incline shift.
- **romanian-deadlift, semimembranosus:** stays B; the head-specific result of morin2025 was not visible in this pass's extract (the research pass saw it).

Sources re-checked this pass: `jek2022`, `chaves2020`, `pecdeck2025`, `larsen2025lr`, `bourne2017`, `maeo2023`, `kassiano2025`, `pedrosa2023`, `maeoKeLp`, `larsen2025Le`, `zabaletaKorta2021`, `ejap2026SquatLe`, `kojic2022`, `kubo2019`, `plotkin2023`, `attarieh2026`, `maeo2021`, `morin2025`, `kinoshita2023`.

## Every region is drawn

The lists above count a region through its v2 muscle. Since phase 5 every region of the atlas also has
its own sheet on the 3D figure (`muscles.ts`; deep regions as a dashed outline), so the regions the work
map colours and the regions the volume counts are the same ones; none falls back to its whole v2 group.

56 of 56 atlas regions drawn, on 35 sheets.

| v2 muscle | Regions (sheet) |
|---|---|
| חזה עליון / Upper chest | pec-major.clavicular (`pectoralis-major`) |
| חזה / Chest | pec-major.sternocostal (`pectoralis-major`); pec-major.abdominal (`pectoralis-major`) |
| (not counted) | serratus-anterior (`serratus-anterior`); supraspinatus (`rotator-cuff`, deep); tibialis-anterior (`tibialis-anterior`) |
| כתף קדמית / Front delts | deltoid.anterior (`deltoid`) |
| כתף אמצעית / Side delts | deltoid.lateral (`deltoid`) |
| כתף אחורית / Rear delts | deltoid.posterior (`deltoid`) |
| גב עליון / Upper back | infraspinatus (`rotator-cuff`, deep); teres-minor (`rotator-cuff`, deep); rhomboids (`rhomboids`, deep) |
| רחב גבי / Lats | teres-major (`teres-major`); lats.upper (`latissimus-dorsi`); lats.middle (`latissimus-dorsi`); lats.lower (`latissimus-dorsi`) |
| טרפזים / Traps | trapezius.upper (`trapezius`); trapezius.middle (`trapezius`); trapezius.lower (`trapezius`) |
| גב תחתון / Lower back | erector-spinae.thoracic (`erector-spinae`); erector-spinae.lumbar (`erector-spinae`); quadratus-lumborum (`quadratus-lumborum`, deep) |
| יד קדמית / Biceps | biceps.long (`biceps-brachii`); biceps.short (`biceps-brachii`) |
| ברכיאליס / Brachialis | brachialis (`brachialis`, deep) |
| אמות / Forearms | brachioradialis (`brachioradialis`); forearm.flexors (`forearm-flexors`); forearm.extensors (`forearm-extensors`) |
| יד אחורית / Triceps | triceps.long (`triceps-brachii`); triceps.lateral (`triceps-brachii`); triceps.medial (`triceps-brachii`) |
| בטן / Abs | rectus-abdominis.upper (`rectus-abdominis`); rectus-abdominis.lower (`rectus-abdominis`) |
| אלכסוניים / Obliques | external-oblique (`external-oblique`); internal-oblique (`internal-oblique`, deep) |
| כופפי ירך / Hip flexors | iliopsoas (`iliopsoas`, deep); sartorius (`sartorius`) |
| מרחיקים / Abductors | tensor-fasciae-latae (`tensor-fasciae-latae`); gluteus-medius (`gluteus-medius`); gluteus-minimus (`gluteus-minimus`, deep) |
| ישבן / Glutes | gluteus-maximus.upper (`gluteus-maximus`); gluteus-maximus.lower (`gluteus-maximus`) |
| מקרבים / Adductors | adductor-magnus (`adductor-magnus`); adductor-longus (`adductor-longus`); gracilis (`gracilis`) |
| ארבע ראשי / Quads | rectus-femoris (`quadriceps-femoris`); vastus-lateralis (`quadriceps-femoris`); vastus-medialis (`quadriceps-femoris`); vastus-intermedius (`vastus-intermedius`, deep) |
| המסטרינג / Hamstrings | biceps-femoris.long (`hamstrings`); biceps-femoris.short (`biceps-femoris-short`, deep); semitendinosus (`hamstrings`); semimembranosus (`hamstrings`) |
| תאומים / Calves | gastrocnemius.medial (`gastrocnemius`); gastrocnemius.lateral (`gastrocnemius`); soleus (`soleus`, deep) |

## Row grades of the 44 default maps

A 2 · B 26 · C 16 · D 0 · of which contested 8.
V3-SPEC §8.3 counted 2 A, 26 B, 11 weak and 5 reasoning only from [reg §5]; X6 maps "weak" to B + contested
or C, and "reasoning only" to C.
