# v3 research: non-lifting activities (area c)

Area (c) of the v3 request: running outdoors, running on a treadmill, tennis singles and doubles,
jump rope, and an extensible "other". This file covers manual logging, calorie estimates, how
activities show up in History, Progress and the weekly load, how they live next to the A/B rotation
and the fixed-days schedule, and the sport mapping that the Garmin work uses. The watch side
(recording, live HR, Health Connect import) is in the sibling file `garmin-recording.md`. This file
only adds what activities need from it (§8, §9.2).

*Research and specification only. No app code, data or tests were changed. Prepared 2026-12-09.*

**Verification legend** (used in tables and in §15):
- **[code]**: read in this repository today.
- **[O]**: official or primary source text (pacompendium.com, PubMed abstract, developer.garmin.com,
  developer.android.com, support.apple.com, Strava/Hevy help centres). I saw it in **search-engine
  extracts** of that page: this session's network blocked opening pacompendium.com and
  pmc.ncbi.nlm.nih.gov directly (see §15).
- **[3P]**: only seen on a third-party page that cites the source. Must be re-checked.
- **[sib]**: taken from the sibling `garmin-recording.md`, which marks its own verification.
- **[M]**: from my own knowledge, not confirmed in this session.
- **[design]**: my design choice, not a measured fact.

---

## 0. Recommendation (short)

1. **Keep activities in their own Dexie table `activities` (schema v3), not in `sessions`.** Today
   about a dozen read paths assume that a session is a lifting workout (§1.1). Among them: one active
   session, finishing deletes a session with no ticked sets, "trained on a day", the rotation, the
   break note, the streak and backup validation. Putting a tennis match there would need a `kind`
   filter in each of these places, and any one that was missed would be a silent bug: for example,
   tennis marking a lifting day "done". With a separate table, no existing path changes behaviour,
   and activities show only where they are added on purpose. The adding is **additive (new table, no
   upgrade function)**, and ids stay in one space: the Garmin heart-rate series and the `sid` of the
   watch protocol work for both (§9.2).
2. **One catalog drives five types:** `run`, `treadmill` (run or walk), `tennis` (variant singles or
   doubles; mode match or practice), `jump-rope` and `other` (with a label). Each catalog entry lists
   its form fields, the calorie rule, the speed limits, its Garmin and Health Connect mapping and its
   icon. A new type (walking, padel, cycling…) is a catalog entry, with no migration. An unknown type
   id from a newer backup is shown as "other".
3. **Calories are always ACTIVE kcal, as the lifting estimate already is (`(MET − 1) × kg × h`).**
   Order of sources:
   1. a number the lifter typed;
   2. the device (Garmin through Health Connect, FIT or the watch app), made active the same way if
      it is a total;
   3. a speed-based estimate for runs: the 2024 Compendium running table interpolated by speed, plus
      the ACSM grade term on the treadmill;
   4. the Keytel heart-rate equation, for continuous activities with HR and a profile (sex, birth
      year);
   5. the Compendium value by type (tennis, jump rope by cadence, "other" by intensity).

   For tennis and jump rope with HR, use the mean of the MET estimate and the HR estimate. The
   estimate is always shown with a band (±15 % to ±35 % by method) and a "how this was estimated"
   sheet, as the lifting `EnergySheet` does today.
4. **Activities never move the A/B rotation, and never mark a planned lifting day as done.** Tennis
   on Tuesday leaves Tuesday's A as "today", and as "missed" tomorrow if nothing was lifted, which is
   the honest reading. The week strip shows a separate activity mark on that day, and the missed
   prompt says "You played tennis on Tuesday · A is still waiting". "N workouts this week", the break
   note and progression stay lifting-only. Activities get their own line: "+ 2 activities · 2 h 10
   min". Optional fixed activity days ("tennis every Thursday") come later (§6.4).
5. **Weekly load = session-RPE × minutes (Foster), the same unit for lifting and activities.**
   Apple's Training Load is effort 1–10 × duration too. Show it only when most entries have an effort
   rating. Always show minutes by kind and active kcal. No acute:chronic "injury risk" ratio: its
   evidence is contested (§5).
6. **Recording: Garmin's own Run, Treadmill, Tennis and Jump Rope apps, then Health Connect import**,
   as in `garmin-recording.md`. The Epix Pro has all four natively [O/3P]. Spotter's watch app
   records only the sessions the phone drives (strength, stretching, and optionally treadmill or
   jump-rope intervals). In Spotter, an imported run becomes an `Activity` with `source:
   'health-connect'`. Manual logging is complete on its own (§10), so area (c) does not wait for the
   import.
7. **Effort** for (c) without the import and the watch: about **14 to 20 developer-days** (§12).
   **Before shipping, re-check every MET value from the official 2024 PDF**: this session could not
   open it (§15).

---

## 1. What exists today (from the code) [code]

### 1.1 `Session` is lifting-shaped, and much of the app depends on that

| Where | Assumption | What a tennis match stored as a `Session` would do |
|---|---|---|
| `repo.getActiveSession`, `startSession` | at most one session with `endedAt == null`; `startSession` returns the existing active one | a live run would block starting a lifting workout, or the hero would offer to "resume" the run as a workout |
| `repo.finishSession` | deletes the session when no set is ticked | an activity has no sets: finishing would delete it |
| `schedule.trainedOn` / `trainedDays` | "trained on a day" = any finished session started that day | tennis would mark Tuesday's planned A "done" and hide the missed prompt |
| `rotation.nextWorkout`, `train.lastRotationSession` | filter by `programId` / `workoutId` | safe (an activity has no program), but only by luck |
| `useTrain.loadTrain` → `lastFinishedAt`, `byWorkout`, `starts` | any finished session | a run would reset the 14-day "welcome back" break note and count toward the week streak |
| `train.buildWeek`, `weekSessionCount` | every session is a workout dot | "3 workouts this week" would count tennis |
| `energy.estimateSessionEnergy` | returns null without working sets | no calories for an activity |
| `progress/data.useTrainingData` → `summary` | volume, sets, reps | zero rows that pollute summaries |
| `backupShape.sessionOk` | `title` and an `exercises` array are required | an activity would need fake fields |
| History list and calendar | plate colour from the A/B/C letter (`dayIndexOf`) | tennis drawn as workout "D" |
| Focus mode, the native session bridge, the watch `state` | a session is a list of sets | none of this applies to a run |

Area (d) (stretching) is different. A guided stretch has exercises and timed holds, so it fits
`Session` well. If (d) puts stretching there with a `kind`, this table is the checklist of places
that need the filter.

### 1.2 Energy

`core/energy.ts` estimates **active** kcal = `(MET − 1) × kg × h`. Session MET is 3.5 to 6.0,
interpolated by working-set density, plus a lower-body bump. The band is ±25 %. Bodyweight is the
session's own, else the logged value for that day, else 75 kg (with a prompt to log it). It needs
more than 5 minutes and at least one working set. Settings has **no age, sex, height, resting or
maximum HR**, so a heart-rate formula needs new optional profile fields (§9.3).

### 1.3 Schedule and rotation

- Rotation mode: the next workout comes from the program's last finished session (`nextWorkout`).
- Fixed days: `WeekdayPlan` is 7 entries of a workout id or null. The day states are `done`,
  `missed`, `today`, `upcoming`, `rest` and `past`. `weekProgress` gives "N/M workouts this week".
  `missedWorkout` looks back one day. "Trained" is any finished session, of any program, that started
  that day. That single rule keeps the strip and the hero in agreement (docs/V2-CONTRACTS.md §8).
- Weeks start by language (Sunday in Hebrew) or by the lifter's choice (`weekStartFor`).

### 1.4 History and Progress

- History is a month calendar (plate-coloured dots) plus a list of finished sessions in chunks of
  40. Each row has a summary and kcal. The detail page is `/history/:sessionId`.
- Progress has weekly hard sets per muscle (with the week's kcal), recent PRs, the trained-exercise
  list and bodyweight. The full-history index is a heavy read of the whole `sets` table, deferred to
  idle time.

### 1.5 Storage rules that constrain the design

- Dexie versions are **append-only** (`db.ts`). Today's schema is v2. A new table needs only a new
  `.version(3).stores({...})`, without an upgrade function.
- Backup `format: 'forma-backup'`, `version: 1`. `checkBackup` **rejects `version > 1`**, so adding
  optional arrays (as v2 did with `exerciseMemos`) keeps old builds able to restore the lifting data.
  Import replaces every table.
- "Delete all data" clears `d.tables`, so new tables are covered automatically.
- Canonical units: kg, epoch ms, local `YYYY-MM-DD` days. There is no distance unit yet.

---

## 2. How other apps handle mixed lifting and cardio (brief teardown)

| App | Model | Fields | Load / effort | What Spotter takes from it |
|---|---|---|---|---|
| **Hevy** | Cardio is an **exercise type inside a workout**: "duration", "distance & duration" and others [O help centre] | duration, distance; charts of best pace, longest distance and longest time, with PRs for distance and time [O] | none of its own; it writes workouts to Apple Health / Health Connect [3P] | One-tap "cardio inside the lifting workout" is handy for warm-ups, but a 90-minute tennis match does not fit into a set row. → Spotter links a warm-up `Activity` to its session (`sessionId`) instead |
| **Strong** | Exercise types including "Duration" [O App Store]; a distance + time cardio type [M] | per exercise | none | the same lesson as Hevy |
| **Garmin Connect** | **Activity-centric**: each activity has a FIT sport / sub-sport; Strength is one activity type with sets [O manuals] | per sport: GPS, pace, laps, jump counts, sets | Firstbeat training load across all sports [M] | separate entries per sport, one load across sports |
| **Strava** | Activity-centric. The sport type can be changed after upload [O]. Weight Training is a sport type [M]. The API does not allow manual creation without a file [O] | per sport type | Relative Effort from HR [O]; a perceived-exertion fallback without HR [M] | a perceived-effort fallback for load |
| **Apple Fitness** | Workouts by type | per type | **Training Load = effort (1–10) × duration, the last 7 days against the previous 28** [O Apple guide]; automatic effort for cardio, manual for strength [O/3P] | validates the sRPE design: the same unit for lifting and cardio, with effort asked after the workout |

**Synthesis.** The sport platforms (Garmin, Strava, Apple) keep **one record per activity with a
sport type**, and compare across sports with **one load number**. The lifting apps (Hevy, Strong)
treat cardio as an exercise inside a workout. That is fine for a 10-minute treadmill warm-up, but
poor for tennis or a long run: there is no HR, no pace context, and calories come from the lifting
formula. Spotter takes the platform model for activities, plus an optional link to the lifting
session for warm-ups.

---

## 3. The activity catalog (per type)

### 3.1 Catalog structure [design]

A bundled file `src/data/activities.ts` (code, not DB) describes each type:

```ts
export interface ActivityTypeDef {
  id: ActivityTypeId                       // 'run' | 'treadmill' | 'tennis' | 'jump-rope' | 'other' | …
  family: 'running' | 'racket' | 'conditioning' | 'other'   // Progress groups by family
  name: LocalizedText
  icon: string                             // Phosphor icon name (the app's icon set, D12)
  variants?: Array<{ id: string; name: LocalizedText }>     // tennis: singles/doubles; treadmill: run/walk
  modes?: Array<{ id: string; name: LocalizedText }>        // tennis: match/practice
  fields: ActivityField[]                  // form fields, in display order (table §3.2)
  continuous: boolean                      // HR formula may lead (run, treadmill, other) vs intermittent
  bounds: { speedKmh?: [number, number]; maxMin: number }   // soft validation (§11)
  kcalBand: number                         // ± fraction for the MET method
  watch: { ak: string; fitSport: number; fitSubSport: number }   // §8
  healthConnect: number[]                  // ExerciseSessionRecord types that import as this type (§8)
}
```

The calorie rules are pure functions in `src/core/activityEnergy.ts` (§4), and they read the
catalog's values.

### 3.2 Manual-log fields per type

R = required, o = optional, – = not shown. Every type also has: date and start time (default: now
minus the duration), **duration** (R), **avg HR** (o), **max HR** (o), **active kcal** (o: an
override, with the estimate shown as the placeholder), **effort 0–10** (o, session RPE, §5),
**notes** (o) and **link to today's workout** (o, offered when a lifting session is live or ended
within the last 2 h).

| Field | run | treadmill | tennis | jump-rope | other |
|---|---|---|---|---|---|
| distance (km / mi) | o (R for pace) | o (from the display, or computed) | – | – | o |
| pace / speed | any two of distance, time and pace give the third | speed (km/h or mph) | – | – | – |
| incline (%) | – | o (default 0) | – | – | – |
| segments (speed × incline × min) | – | o ("+ segment" for intervals) | – | – | – |
| elevation gain (m) | o (display only in v3) | – | – | – | – |
| variant | – | run / walk | **singles / doubles (R)** | – | – |
| mode | – | – | match / practice | – | – |
| result / score | – | – | o (won / lost / unfinished, free-text score "6-4 3-6 10-7") | – | – |
| rounds | – | – | – | o | – |
| total skips | – | – | – | o (or per round, summed) | – |
| work time (s) | – | – | – | o (default: the whole duration) | – |
| double-unders | – | – | – | o (toggle) | – |
| label | – | – | – | – | **R** ("Padel", "Hike"…) |
| intensity | – | – | – | – | o (light / moderate / vigorous; default from effort) |

Canonical storage [design]: seconds, metres, km/h, percent, bpm and kcal. Display converts, as for
kg ↔ lb. A **distance unit** setting (km or mi) defaults from the load unit (kg → km, lb → mi) and
can be changed. Pace shows as `m:ss /km`. In Hebrew, pace and clock values are LTR runs inside
`<bdi>`, as `Num` does today.

### 3.3 Notes per type

- **Outdoor run.** The number the owner cares about is **average pace**. A manual log rarely has
  splits, so "best efforts" (fastest 5 km inside a longer run) need imported samples and are out of
  scope for manual entries. Elevation only adds to the cost through the treadmill-style grade term
  when it is known; in v3 it is shown but not used for calories (§4.3).
- **Treadmill.** The run / walk variant matters for calories (different ACSM equations). Intervals
  are segments. A treadmill's displayed speed and distance can be off, and holding the handrails
  lowers the real cost (ACSM's standard caution [M]). Both go into the help text, not into validation.
  When the watch's indoor distance and the display distance disagree, the typed display value wins for
  pace, and both are kept (`garmin-recording.md` §5 says the same).
- **Tennis.** Singles and doubles are a **variant of one type**, not two types: Progress shows "tennis
  hours" as one series, and neither FIT nor Health Connect tells them apart [sib], so the variant is
  always a Spotter field. Duration is **court time** (warm-up and change-overs included), because the
  Compendium values describe the activity as played [design]. The score is optional free text, and
  no opponent names are stored (privacy, small value).
- **Jump rope.** Cadence (skips per minute of work time) picks the Compendium code (§4.4). With
  rounds, the rest between rounds counts as **zero active kcal** [design]: rest is near 1 MET, and
  counting it at the jumping MET would inflate a 10 × 1-min session about twofold. Garmin's native
  Jump Rope counts jumps, and the count arrives only through import (if Health Connect carries it at
  all, which is unknown, §8).
- **Other.** A free label plus intensity. Labels the owner reuses show up as chips in the type picker
  (the last 5 distinct labels, from the table itself, with no extra store).

---

## 4. Calorie estimation

### 4.1 Principles

- **Active kcal everywhere**, the same convention as `energy.ts`: `(MET − 1) × kg × h`. That
  convention gives resting metabolism as 1 kcal per kg per hour. A total kcal from a device becomes
  active the same way: `active = total − 1 × kg × h_active`. This needs only bodyweight, which
  Spotter has [design]. Health Connect `ActiveCaloriesBurned`, when Garmin writes it, is used as it
  is.
  - **Point to settle with the Garmin research:** it recommends keeping Garmin's *total* as it is and
    not converting in v3 (`garmin-recording.md` §3.9). For activities, the weekly sum (lifting plus
    activities) must add like to like, so I recommend this one-line conversion, labelled "Garmin,
    resting removed", with the raw total also shown in the sheet. The 1-MET resting allowance is crude
    (true resting metabolism is often lower than 1 MET [M]), but it is the **same** allowance that
    Spotter's own estimates subtract, so the sums stay consistent.
- **Estimates are computed on read, never stored**, as the lifting estimate is today. A better table
  later changes old entries too. Only typed or device values are stored.
- **Bodyweight**: the activity day's logged bodyweight (`bwAt`), else the latest, else 75 kg with the
  same "log your bodyweight" prompt.
- **Minimum**: 1 minute of duration (jump rope is short). Up to 5 minutes the estimate is shown
  without a band [design].
- The 2024 **Adult** Compendium covers ages 19–59 [O]. If the owner is 60 or older, the Older Adult
  Compendium applies (owner question 9).

### 4.2 2024 Adult Compendium values used

Status: **[O]** = seen in an extract of the official page or PDF; **[3P]** = only a third-party
2024 table; **conflict** = sources disagree. Every row must be re-checked from the official PDF before
it ships.

| Code | 2024 description | MET | Status | Used for |
|---|---|---|---|---|
| 12020 | Jogging, general, self-selected pace | 7.5 | [O] | a run without distance or speed |
| 12029 | Running, 4.3–4.8 mph | 7.8 | [3P] | speed anchor 7.3 km/h |
| 12030 | Running, 5.0–5.2 mph | 8.5 | [3P] (2011: 8.0) | anchor 8.2 km/h |
| 12040 | (description not seen) | 9.0 | [O] value only | not used |
| 12050 | Running, 6–6.3 mph (10 min/mile) | 9.3 | [O] (2011: 9.8) | anchor 9.9 km/h |
| 12060 | Running, 6.7 mph | 10.5 or 10 | **conflict** | not used |
| 12070 | Running, 7 mph | 11.0 | [3P] (2011: 11.5) | anchor 11.3 km/h |
| 12080 | Running, 7.5 mph (8 min/mile) | 11.8 | [O] | anchor 12.1 km/h |
| 12090 | Running, 8 mph | 12.0 | [O] | anchor 12.9 km/h |
| 12100 | Running, 8.6 mph (7 min/mile) | 12.5 | [O] | anchor 13.8 km/h |
| 12110 | Running, 9 mph (6.5 min/mile) | 13.0 | [O] | anchor 14.5 km/h |
| 12130 | Running, 11 mph (5.5 min/mile) | 16.8 | [O] | anchor 17.7 km/h |
| 12405–12416 | Running, **curved** (non-motorised) treadmill, by speed band | 5.3–16.8 | [O] | **not** used (a motorised treadmill is not curved) |
| 15690 | Tennis, singles (Taylor code 420) | 8.0 | [O] | singles match |
| 15675 | Tennis, general, moderate effort | 6.8 | [O] (2011: 7.3) | practice / drills, either variant |
| 15680 | Tennis, doubles (Taylor code 430) | 6.0 | [O] | doubles match (default) |
| 15685 | Tennis, doubles | 4.5 | [O] | doubles match marked light, or effort ≤ 3 |
| 15550 | Rope jumping, fast pace, 120–160 skips/min | 12.3 | [O] | cadence ≥ 120 |
| 15551 | Rope jumping, moderate pace, general, 100–120 skips/min | 11.8 | [O] | cadence 100–119, or unknown |
| 15552 | Rope jumping, slow pace, < 100 skips/min | 8.3 | [O] | cadence < 100 |
| 15554 | Rope jumping, double under or more | 10.0 | [O] | double-unders toggle |
| 02068 | Rope skipping exercise, general | 11.0 | [O] | not used (15551 is more specific) |

The two doubles codes are not explained in the Compendium wording [3P]. The 6.0 entry carries the
Taylor code. My mapping (match → 6.0, light or social → 4.5) is a **[design]** choice.

### 4.3 Running from speed, treadmill grade, treadmill walking

- **Level running MET** = piecewise-linear interpolation over the anchors above (km/h → MET),
  clamped to the range 7.3 to 17.7 km/h. Below 7.3 km/h the run variant uses 12020 (7.5) as a floor;
  a slow shuffle is still jogging. This interpolation is [design]; the anchors are [O]/[3P].
- **Treadmill grade** adds the vertical term of the ACSM running equation [O], `VO2 = 0.2·v +
  0.9·v·grade + 3.5` (v in m/min, VO2 in ml/kg/min). ΔMET = `0.9 · v · grade / 3.5`. The ACSM
  equation is for speeds above 5 mph (or above 3 mph when jogging) and was derived on treadmills [O].
  Example: 10 km/h at 2 % adds 0.86 MET.
- **Why not use ACSM for the level part as well?** At 10 km/h, ACSM gives about 10.5 MET, against 9.3
  to 9.4 from the 2024 Compendium. Spotter already cites the Compendium for lifting, so it stays the
  single source for the level cost [design].
- **Treadmill against outdoors.** A 1 % treadmill grade matches the energy cost of level outdoor
  running at 2.92–5.0 m/s (10.5–18 km/h), because the treadmill has no air resistance (Jones & Doust
  1996) [O]. In v3 the outdoor value is **not** raised by an extra 1 %: the difference (about 0.5 MET
  at 12 km/h, about 5 %) is inside the ±15 % band [design]. Treadmill users who set 1 % get the grade term
  anyway.
- **Treadmill walking** (variant `walk`) uses the ACSM walking equation `VO2 = 0.1·v + 1.8·v·grade +
  3.5` [M], valid at about 50–100 m/min (3–6 km/h). Example: 5 km/h at 12 % → about 8.5 MET.
  Handrails: a help note.
- **Segments**: kcal is the sum over segments. Distance, if not typed, is the sum of speed × time.

### 4.4 Jump rope

`cadence = skips / (workSec / 60)`. Code: double-unders → 15554; ≥ 120 → 15550; 100–119 → 15551;
< 100 → 15552; unknown → 15551. kcal is computed over the **work time** only (§3.3).

### 4.5 Tennis

| Variant | Mode | MET (code) |
|---|---|---|
| singles | match | 8.0 (15690) |
| singles or doubles | practice / drills | 6.8 (15675) |
| doubles | match | 6.0 (15680); 4.5 (15685) when intensity is "light" or effort ≤ 3 |

The duration is court time (§3.3).

### 4.6 Other

By intensity [design]. The Compendium bands are light < 3.0, moderate 3.0–5.9 and vigorous ≥ 6.0
[M]. Representative values: light 2.5, moderate 4.5, vigorous 7.0. Without an intensity, effort
0–2 → light, 3–4 → moderate, ≥ 5 → vigorous, and the default is moderate. A later curated list
("walking, hiking, padel, cycling…" with their 2024 codes) can replace this per label. Those codes
were **not** retrieved in this session.

### 4.7 Heart-rate formula (Keytel et al. 2005)

The equations without VO2max, giving gross energy expenditure in kJ/min (W = kg, A = years) [O/3P]:

- Men: `EE = −55.0969 + 0.6309·HR + 0.1988·W + 0.2017·A`
- Women: `EE = −20.4022 + 0.4472·HR − 0.1263·W + 0.074·A`
- kcal/min = EE / 4.184. **Active** kcal/min = that value − `kg/60` (the 1-MET allowance, §4.1),
  floored at 0 per sample.

Accuracy:
- In the development sample, the model without VO2max correlated with measured EE at **r = 0.857**
  (73.4 % of the variance); the model with VO2max reached r = 0.913 [O].
- It was built on treadmill and cycling exercise (submaximal, steady state) [3P].
- An independent 2023 field study found that it **overestimated** energy expenditure in every
  activity it tested [O].
- The commercial claims of "±10–20 %" and "valid at 90–150 bpm" could not be traced to the paper
  [3P, unverified].

How Spotter uses it [design]:
- Only with sex and birth year in the profile, at least 10 minutes of HR, and an average HR ≥ 90 bpm
  (below that, the HR–VO2 relationship is dominated by non-exercise factors).
- Per sample when a series exists, else average HR × duration. The equation is linear, so both give
  the same result except where samples are floored.

Wrist HR and intermittent sport:
- Wrist optical HR loses accuracy with sharp, random arm movement. The largest errors in one
  validation were in **racket sports** [O], and a chest strap is preferred for sport with heavy
  wrist movement [O].
- Steady HR–VO2 equations also misjudge stop-and-go sport [M].
- Hence the rule: in **tennis and jump rope, HR is averaged with the MET estimate, never used
  alone**. In running, treadmill and "other", HR leads when there is no speed. With speed, the
  speed-based value leads, and HR is shown as a cross-check in the sheet.

### 4.8 Device calories (Garmin, Health Connect, FIT)

- Garmin's calories come from Firstbeat-style HR modelling with the watch's own profile [M].
  `garmin-recording.md` reports that the activity figure is **total, resting included** [sib].
  Health Connect can also carry `ActiveCaloriesBurned` [sib].
- Priority for the headline: typed value > device active > device total made active (§4.1) >
  estimates. The sheet shows every available estimate side by side, so a 30 % disagreement is
  visible rather than hidden.
- Consumer wearables are **not** accurate for energy expenditure. A systematic review found no brand
  accurate, with a tendency to underestimate [O]. An umbrella review reported a mean bias of about −3 %
  with limits of about −21 % to +15 % [O]. So the device number is the *default*, not the "true" one.
  The copy says "Garmin's estimate".

### 4.9 Bands, display and worked examples

The bands are design choices, set wider than the methods' published correlations, and shown as
"likely range":

| Method | Band |
|---|---|
| typed by the lifter | none (shown as typed) |
| device | none shown; "Garmin's estimate" |
| run or treadmill from speed | ±15 % |
| treadmill with grade, or walking | ±20 % |
| HR (Keytel), continuous activity | ±25 % |
| tennis or jump rope: MET, or MET+HR mean | ±30 % |
| other by intensity, or a run without speed or HR | ±35 % |

Worked examples (80 kg, a man of 35; the numbers are what the formulas give and are useful as test
fixtures):

| Entry | Method | MET | Active kcal |
|---|---|---|---|
| Run 8.0 km in 45:00 (10.67 km/h) | speed interpolation between 9.90 → 9.3 and 11.27 → 11.0 | 10.26 | (10.26−1)·80·0.75 ≈ **555** (470–640) |
| Same run, avg HR 150, no speed | Keytel: 14.94 kcal/min gross − 1.33 | – | 13.6·45 ≈ **610** (cross-check: +10 %) |
| Treadmill 30 min, 10 km/h, 2 % | 9.43 level + 0.86 grade | 10.29 | 9.29·80·0.5 ≈ **370** |
| Tennis singles match, 60 min | 15690 | 8.0 | 7·80·1 = **560** (390–730) |
| Tennis doubles match, 90 min | 15680 | 6.0 | 5·80·1.5 = **600** |
| Jump rope, 10 × 1 min, 1,100 skips | 110/min → 15551 | 11.8 | 10.8·80·(10/60) ≈ **145** |

### 4.10 No double counting with the lifting estimate

A treadmill warm-up linked to a lifting session (`sessionId`), whose time falls **inside** the
session's start and end, is removed from the session's duration before `estimateSessionEnergy` runs.
Otherwise those minutes are counted once as lifting (3.5–6 MET) and again as running. The lifting
estimate also gets a little more accurate: the density is then sets per lifting minute. This is
small, testable and lives in the progress `sessionEnergy` helper [design].

---

## 5. Weekly load

Three numbers, from always available to only when rated:

1. **Time by kind**: lifting, running, racket, other, per day and per week. It is always available
   and never wrong.
2. **Active kcal**: the week's lifting plus activities, with a breakdown (the Progress week card
   already sums lifting kcal).
3. **Session-RPE load** (Foster et al. 2001): `load (AU) = effort (0–10, modified CR-10) × minutes`
   [O].
   - A review of 36 validation studies supports it across many sports and activities [O]. Rating up
     to 30 minutes after the session agreed with an HR-based load (Edwards TRIMP) in high-intensity
     functional training [O].
   - Apple ships the same idea (effort 1–10 × duration, 7 days against the previous 28) [O/3P].
   - It is the only load unit that puts a heavy squat session and a tennis match on one axis without
     HR. HR-based TRIMP undervalues lifting, where HR stays low while the work is hard [M].

Rules [design]:
- The **effort scale is not the set RPE.** Sets use RPE 6–10 for reps in reserve. The session effort
  is 0–10 (CR-10 anchors: 0 rest, 1 very, very easy, 2 easy, 3 moderate, 4 somewhat hard, 5 hard, 7
  very hard, 10 maximal [M]). The UI must call it "Session effort 0–10" and never reuse the RPE chips.
- Lifting needs a **session effort** too. Today there is none, so this proposes an optional
  `Session.effort` asked in the finish sheet ("How hard was it overall? 0–10", one tap, skippable).
  That changes a lifting screen, so it is owner question 5.
- Load is shown only for a week where **≥ 80 % of the minutes carry an effort rating**. Missing
  ratings are not imputed (no invented numbers). Otherwise only the minutes and kcal show.
- **No acute:chronic workload ratio and no "injury risk" claim.** The ACWR's causal link to injury
  has not been shown, and its statistical properties add artefacts (Impellizzeri et al. 2020) [O].
  Show a plain "this week against your 4-week average", as Apple does, without a risk label.
- HR zones (time in zones), when samples exist, belong to the activity detail page, not the weekly
  load. Zones use the watch's own bounds when imported [sib], else a max HR from the profile, or
  Tanaka's 208 − 0.7 × age [M].

---

## 6. Living with the A/B rotation and the fixed days

### 6.1 Rules

| Question | Answer | Why |
|---|---|---|
| Does an activity move the A/B rotation? | **No.** `nextWorkout` reads only `sessions` | tennis does not train the program's muscles; skipping A because of tennis would skew the program |
| Does tennis on a planned lifting day mark the day "done"? | **No.** `trainedOn` / `trainedDays` stay sessions-only. The day stays `today`, and becomes `missed` tomorrow if nothing was lifted | marking it done would silently drop a lifting session and hide the make-up prompt, which exists for exactly this |
| How is the day shown then? | the strip cell keeps its state, **plus an activity mark** (the type's icon under the day number, with an accessible label "Tennis, 1 h 30 min") | the week reads truthfully: A missed, tennis played |
| Missed prompt? | unchanged logic. Copy variant when an activity happened that day: "You played tennis on Tuesday · A is still waiting" with the same "Do it today" / "Skip" | acknowledges what happened without counting it |
| "N/M workouts this week", "N workouts this week" | lifting only. A second clause "· + 2 activities (2 h 10 min)" | keeps the meaning stable |
| Break note ("welcome back after 14 days") | lifting only | it exists to lower suggested weights after a lifting break; running does not keep the load tolerance of a bench press |
| Week streak | lifting only by default (owner question 3) | it is labelled as a training streak; mixing kinds changes its meaning |
| Rest-day screen (fixed days) | gets a secondary "Log an activity" button | rest days are when tennis or runs happen |
| A rest day with tennis | the state stays `rest` (it is not `done`); the strip shows the activity mark | `done` means lifting in the whole schedule module |

Code impact (for the build phase): `scheduleWeek` and `buildWeek` get an optional `activities`
argument and return `activities: ActivityRef[]` per day. `DayState`, `weekProgress` and
`missedWorkout` do not change. New tests assert that an activity on a planned day leaves `state ===
'today'` / `'missed'`, and that `nextWorkout` ignores activities.

### 6.2 Same-day running and lifting (information, not a rule)

- A 2022 meta-analysis (43 studies) found that concurrent aerobic and strength training **does not
  compromise hypertrophy or maximal strength**. **Explosive strength** gains may be smaller, mostly
  when both happen in the same session. Sessions separated by ≥ 3 h showed no significant effect [O].
- A later sub-analysis suggests a small negative effect on fibre-level hypertrophy [O].
- So the app does **not** warn or reschedule. The activity help sheet carries one line: "Running and
  lifting on the same day is fine. If you do both, a few hours apart is slightly better for jumping
  and sprinting power."

### 6.3 Warm-up cardio inside a lifting workout

From the live workout's menu: "Add cardio": type, minutes, speed and incline. This creates an
`Activity` with `sessionId` set and `startedAt` inside the session. It shows in the session's detail
("Treadmill · 10 min · 6.5 km/h") and in History as part of that workout (not as a separate row),
and it is removed from the lifting energy (§4.10). It does not touch the focus-mode plan or the watch
`state`.

### 6.4 Later (v3.1): fixed activity days

If the owner plays on fixed days, `ProgramSchedule` (weekdays mode) gains an **additive**
`activities?: Array<{ weekday: WeekdayIndex; type: ActivityTypeId; variant?: string }>`. These
entries are kept **out of `days`**, so the whole lifting state machine stays untouched. Planned
activity days show a dimmed icon in the strip, turn solid when logged, and are **never "missed"**.
An optional reminder can use the existing reminder plan. Not in v3 unless the owner asks (owner
question 2).

---

## 7. History, Progress and the Train tab

### 7.1 History

- **One timeline.** A new read `useHistoryItems()` merges finished sessions and finished activities,
  newest first. `useFinishedSessions` stays sessions-only, because the rotation and others read it.
  The 40-item chunking works on the merged list. Activities linked to a session are folded into it.
- **Rows:**
  - activity: type icon, title ("Tennis · doubles", "Run", the label for "other"), and one meta line
    "8.0 km · 45:00 · 5:38 /km · ≈ 555 kcal · ♥ 151";
  - lifting rows: unchanged, plus "♥ / Garmin kcal" from area (b).
- **Calendar:** lifting keeps its plate-coloured dots. Activities get a small icon glyph in a neutral
  colour (never colour-only; D9 and the v2 accessibility rules). A day with both shows both, with at
  most 3 glyphs and then "+n".
- **Filter chips** above the list: All · Lifting · Activities (with the day filter as today).
- **Detail page** `/history/activity/:id`:
  - header: type, date and time, source ("Garmin" / "Manual");
  - a stats grid by type;
  - HR chart and zones when samples exist (the chart is shared with area b);
  - calorie card, which opens `ActivityEnergySheet`: method, band, bodyweight used, every available
    estimate side by side;
  - effort and load; notes; the linked workout;
  - edit (the same form) and delete with an undo toast (`snapshot` / `restore`, as for sessions).

### 7.2 Progress

- **This week card:**
  - hard sets per muscle: unchanged (activities add **no** muscle sets);
  - a new "Activities" row: counts per type, total time, running distance;
  - weekly kcal = lifting + activities, with a breakdown in its sheet;
  - when rated (§5), a stacked load bar for the last 8 weeks (lifting against activities) with the
    4-week average line.
- **Per-family pages** (`/progress/activity/:family`), reusing the exercise chart components:
  - running: weekly distance; pace per run (lower is better, so the axis is inverted, with a
    labelled direction); longest run; best average pace within distance bands (≥ 3 / ≥ 5 / ≥ 10 km),
    labelled "best average pace", **not** "PR", for manual entries;
  - tennis: hours per week and month; match record (won / lost) when logged;
  - jump rope: skips per session; skips per minute; longest session.
- **PR feed:** activities add only clear, non-estimated records (longest run, most skips in a
  session). Pace records only from imported or segment-level data [design].

### 7.3 Train tab

- `HeaderActions` gains "+", which opens a sheet: **Log activity** · **Start activity** (the phone
  timer, §10).
- A live activity shows as a compact card above the week section: "Tennis · 00:42:10 · ♥ 138 · End".
  It never replaces the lifting hero.
- The week section adds the activity marks and the "+ n activities" clause (§6.1).

---

## 8. Watch-recording and import mapping (for the Garmin work)

The mapping below agrees with `garmin-recording.md` §2.4 [sib]. FIT values come from that file
(profile 21.223.0) [sib]. The Connect IQ constants checked here are: `SPORT_TENNIS` 8 (API 1.0.0),
`SPORT_RACKET` 64 (API 4.1.6), `SUB_SPORT_TREADMILL` 1, `SUB_SPORT_STREET` 2,
`SUB_SPORT_STRENGTH_TRAINING` 20 and `SUB_SPORT_MATCH` 22 [O]. `SUB_SPORT_TRAIL` exists as an
`Activity` constant (SDK 8.3 notes) [O]. A Connect IQ `SPORT_JUMP_ROPE` constant was **not** found;
FIT `jump_rope` 84 was seen only on secondary pages here [3P], and [sib] has it from the FIT SDK.

| Spotter type | `ak` (watch protocol) | Garmin native app on the Epix Pro | FIT sport / sub-sport | Health Connect type → import as |
|---|---|---|---|---|
| run | `run` | Run, Trail Run [O/3P] | running 1 / generic 0, street 2, trail 3 | `RUNNING` 56 → run |
| treadmill (run) | `treadmill` | Treadmill | running 1 / treadmill 1 (fallback indoor_running 45) | `RUNNING_TREADMILL` 57 → treadmill, variant run |
| treadmill (walk) | `treadmill` | Treadmill or Walk (indoor) | walking / indoor or treadmill sub-sport [M, check] | `WALKING` 79 [M] → **not imported by default** (it would also catch daily walks); the owner can opt in |
| tennis (singles / doubles) | `tennis` | Tennis (racket-sports group) [O/3P] | tennis 8 / generic 0 or match 22 | `TENNIS` 76 [O] → tennis, **variant asked once** after import ("Singles or doubles?"; remembers the last answer as the default) |
| jump rope | `jumprope` | Jump Rope with jump counting and time / count / open modes [O manual] | jump_rope 84 / generic 0 (fallback training 10 / cardio_training 26) | **no jump-rope type** [sib]; Garmin likely writes `OTHER_WORKOUT` 0 or HIIT 36 → **offered**, not auto-imported, as "Workout from Garmin, 12 min: which type?" |
| other | `cardio` | any | training 10 / cardio_training 26 | `OTHER_WORKOUT` 0, `HIGH_INTENSITY_INTERVAL_TRAINING` 36 → offered with a type picker |
| strength (existing) | `strength` | Strength | training 10 / strength_training 20 | `STRENGTH_TRAINING` 70: **skipped** (lifting is Spotter's own) [sib] |

Recommendations for (b), from the activities side:

1. **Runs and tennis: native Garmin activities, then import.** The native apps have GPS, pace,
   auto-pause, the jump counter and Training Effect. A Connect IQ copy would be worse, and running in
   Connect IQ has pause problems [sib].
2. **Spotter watch recording for activities is optional and limited to phone-driven ones**: a
   treadmill or jump-rope **interval** session started from Spotter's live activity screen (§10.4).
   `sid` = the `Activity.id` (12 characters, the same length as session ids [code]). HR samples go to
   the same series table, keyed by owner id (§9.2).
3. **Import → `Activity`**:
   - `source: 'health-connect'` (or `'fit'`), `externalKey = 'hc:' + metadata.id` (or `'fit:' +
     file hash + start`), `metrics` from the aggregates, and the HR series;
   - the type from the table above; the variant asked when it is unknown (tennis); jump rope or
     generic workouts offered with a picker;
   - **dedupe**: a unique `externalKey`, and a soft match against manual entries (same family,
     |Δstart| ≤ 10 min, |Δduration| ≤ 15 %). A soft match is shown as "Merge with your manual log?",
     which keeps the lifter's effort, notes, tennis result and typed treadmill distance, and takes the
     device's time, HR and kcal.
4. **Live HR during a phone-only activity** (no watch recording): not in v3. The live card shows HR
   only when the Spotter watch app streams it.

---

## 9. Data model proposal

### 9.1 Types (`@/core/types`, additive)

```ts
/* ───────────────────────── v3: activities (non-lifting) ───────────────────────── */

/** Catalog ids (src/data/activities.ts). Stored as a plain string: an id this build does not
 *  know (a newer backup) is shown as 'other' with its label, never dropped. */
export const ACTIVITY_TYPES = ['run', 'treadmill', 'tennis', 'jump-rope', 'other'] as const
export type ActivityTypeId = (typeof ACTIVITY_TYPES)[number]

export type ActivitySource = 'manual' | 'phone' | 'watch' | 'health-connect' | 'fit'
export type ActivityIntensity = 'light' | 'moderate' | 'vigorous'

/** One constant stretch of a treadmill session. */
export interface TreadmillSegment {
  durationSec: number
  /** km/h, canonical (mph converted on input). */
  speedKmh: number
  /** Percent grade, e.g. 2 = 2 %. Negative = decline. */
  inclinePct: number
}

export interface Activity {
  id: ID
  type: string                       // ActivityTypeId (string for forward compatibility)
  /** 'other': required ("Padel"); any type: an optional title. */
  label?: string
  /** tennis: 'singles' | 'doubles'; treadmill: 'run' | 'walk'. */
  variant?: string
  /** tennis: 'match' | 'practice'. */
  mode?: string
  startedAt: number
  /** null while live (phone timer or watch recording). */
  endedAt: number | null
  /** Timer (moving) seconds; ≤ endedAt − startedAt (pauses excluded). The energy and pace basis. */
  durationSec: number
  distanceM?: number | null
  elevationGainM?: number | null
  /** treadmill: one or more segments (one when the lifter typed a single speed). */
  segments?: TreadmillSegment[]
  /** jump rope. */
  jumps?: { count?: number | null; rounds?: number | null; workSec?: number | null; doubleUnders?: boolean }
  /** tennis. */
  tennis?: { result?: 'won' | 'lost' | 'unfinished' | null; score?: string | null }
  intensity?: ActivityIntensity | null
  /** Typed by the lifter. A device's numbers live in `metrics`. */
  hrAvg?: number | null
  hrMax?: number | null
  /** Typed ACTIVE kcal (overrides every estimate). */
  kcal?: number | null
  /** Session effort 0–10 (modified CR-10), NOT the 6–10 set RPE. */
  effort?: number | null
  notes?: string
  /** The lifting session this belongs to (a warm-up on the treadmill). */
  sessionId?: ID | null
  /** Device summary: the same shape as Session.metrics from area (b) (`SessionMetrics`). */
  metrics?: SessionMetrics
  /** Dedupe key of an import: 'hc:<metadata.id>' | 'fit:<hash>:<start>'. Omitted (never null) otherwise. */
  externalKey?: string
  source: ActivitySource
  createdAt: number
  updatedAt: number
}
```

Settings, additive, all optional (`getSettings` merges defaults, so no migration):

```ts
interface Settings {
  // …existing
  /** v3: km or mi for distance and pace. Default: from `units` (kg → km, lb → mi). */
  distanceUnit?: 'km' | 'mi'
  /** v3: treadmill speed unit, remembered from the last entry. */
  treadmillSpeedUnit?: 'kmh' | 'mph'
  /** v3: for heart-rate calories and zones. Local only, never sent anywhere. */
  profile?: { sex?: 'male' | 'female'; birthYear?: number; restingHr?: number; maxHr?: number }
}
```

`Session` gains an optional `effort?: number | null` (§5, owner question 5).

### 9.2 Dexie v3 and the migration plan

```ts
// db.ts: append-only. A new block; v1 and v2 are not edited.
this.version(3).stores({
  activities: 'id, startedAt, type, sessionId, &externalKey',
  // area (b): one series table for sessions AND activities, keyed by owner id (below)
  heartRate: '[ownerId+segment], ownerId',
})
```

1. **No upgrade function.** Both tables start empty; existing tables and data are untouched.
   - The unique index `&externalKey` skips records without the property (IndexedDB does not index a
     missing key path), so manual entries never collide. The rule is to **omit the field rather than
     store `null`** (null is not a valid key [M]; omission is the safe form).
   - The live activity is found as the live session is: newest `startedAt` with `endedAt == null`
     (a small table, a short scan).
2. **One version bump for areas (b), (c) and (d).** `garmin-recording.md` §3.7 also sketches
   `version(3)` (`heartRate: '[sessionId+segment], sessionId'`). Two branches that each add
   `version(3)` with different stores would break the second install. The build phase needs **one
   owner of `db.ts`**, landing a single v3 with every new table. I propose renaming the Garmin
   series key from `sessionId` to **`ownerId`**: Session and Activity ids come from the same `uid()`,
   so one id space covers both, and nothing is built yet. Reuse `SessionMetrics` as
   `Activity.metrics` as it is.
3. **Backup** (`repo.ts`, `backupShape.ts`):
   - `data.activities?: Activity[]` (and `heartRate?` from b). **`BACKUP_VERSION` stays 1**, so an
     older build still restores the lifting data. It ignores `activities`; say so in the release
     notes.
   - `activityOk`: `id`, `type`, `startedAt` and `durationSec` are numbers or strings as declared;
     `endedAt` is a number or null; the optional numerics are numbers or null; `segments` is an
     array of numeric triples.
   - At most one live activity in a file.
   - Referential integrity: a `sessionId` that points nowhere is **cleared**, not dropped (the
     activity is real data on its own), and counted in the import summary next to `droppedSets`.
   - Import clears `activities` with the rest (replace-all semantics). A **pre-v3 backup** (no
     `activities` key) therefore removes this phone's activities. The import confirmation must say
     "N activities on this phone are not in this backup and will be removed".
4. **Delete all data** needs no change (`d.tables`).
5. **Tests** (`db.test.ts`, `migrations.test.ts`, `repo.test.ts` patterns):
   - open a v2 database holding programs, sessions, sets and memos with the v3 class: everything is
     intact, and `activities` exists and is empty;
   - a fresh v3 open;
   - two activities without `externalKey` coexist; two with the same key fail;
   - backup round-trip with activities;
   - a pre-v3 backup imports with an empty table;
   - an orphan `sessionId` is cleared;
   - an unknown `type` survives a round-trip.

### 9.3 Repo API (`@/core/activities`, writes in one place like `core/repo`)

- `logActivity(input)`: validates and normalises units, sets `source: 'manual'`, `createdAt` and
  `updatedAt`.
- `startActivity(type, variant?)`: refuses if a live activity exists (returns it). `endedAt: null`;
  `durationSec` is computed on finish from start, end and pauses (pauses kept in `meta`, as the focus
  cursor is).
- `finishActivity(id, values)`: applies the stale rule (§11) and returns `{ endedAtAdjusted }` like
  `finishSession`.
- `updateActivity(id, patch)`, `deleteActivity(id)`, `snapshotActivity(id)` and
  `restoreActivity(snapshot)` (undo).
- `linkActivity(id, sessionId | null)`.
- `importActivities(records)`: dedupes by `externalKey` and soft match; returns `{ added, merged,
  offered }`.
- Reads: `useActivitiesInRange(start, end)`, `useLiveActivity()`, `useHistoryItems()`,
  `useActivitySeries(family)`.
- Pure (unit-tested): `activityEnergy(activity, ctx)` →
  `{ kcal, low, high, method, met?, code?, assumedBodyweight, alternatives[] }`;
  `runningMet(speedKmh)`; `treadmillMet(segment, variant)`; `jumpRopeCode(…)`; `tennisCode(…)`;
  `keytelActiveKcal(…)`; `deviceActiveKcal(metrics, kg, sec)`; `sessionLoad(minutes, effort)`;
  `weekActivitySummary(…)`.

### 9.4 Points to settle with the sibling areas

| With | Point | Proposal |
|---|---|---|
| (b) Garmin | the HR series key | `ownerId` (a session or activity id), one `version(3)` |
| (b) Garmin | calories: total against active | convert with the 1-MET allowance for sums; show the raw total (§4.1) |
| (b) Garmin | `ak` values | `run`, `treadmill`, `tennis`, `jumprope`, `cardio` = the catalog ids `run`, `treadmill`, `tennis`, `jump-rope`, `other` (map in `activities.ts`) |
| (b) Garmin | "An imported record becomes a Spotter session of the matching kind" (§4.1 step 4 there) | it becomes an **`Activity`** for run, tennis, jump rope and other; strength stays skipped; stretching is decided by (d) |
| (d) Stretching | session or activity? | a guided routine with holds → `Session` with a `kind` (use §1.1 as the filter checklist); a plain "yoga class 45 min" log → `other` with a label |

---

## 10. UI screens

All screens follow the existing patterns: Base UI sheets, `ListGroup` / `ListRow`, `NumberPad`,
Hebrew-first RTL with LTR numbers in `<bdi>`, verbal-noun actions (D14), and 360–412 px layouts.

### 10.1 Type picker (sheet)

- A grid of 5 large tiles: Run · Treadmill · Tennis · Jump rope · Other.
- Below them, chips with the last labels used for "other".
- Hebrew labels: ריצה · הליכון · טניס · קפיצה בחבל · אחר.
- Picking a tile opens the log form (10.2) or, from "Start activity", the live screen (10.4).

### 10.2 Log activity (full-height sheet or page `/activity/new/:type`)

1. **When**: today / yesterday chips, plus a date and time picker. Default: start = now − duration.
2. **Duration**: h:mm:ss with the number pad.
3. **Type block**:
   - run: distance and pace, any two of them filling the third live;
   - treadmill: speed and incline, "+ segment", and the run / walk toggle;
   - tennis: singles / doubles (segmented, required), match / practice, an optional result;
   - jump rope: rounds, skips (total or per round), work seconds, double-unders;
   - other: label, intensity.
4. **Heart rate**: average and maximum (collapsed: "Add heart rate").
5. **Calories**:
   - the estimate as a live placeholder "≈ 555 kcal · from pace", which turns into "≈ 590 · from
     pace and heart rate" when HR is typed;
   - tap to type the value from the watch;
   - an info button opens the method sheet.
6. **Session effort**: a 0–10 slider with the CR-10 words, skippable.
7. **Notes**, and **Part of today's workout** (a toggle, shown only when a lifting session is live
   or ended within the last 2 h).
8. Sticky **Save**. Soft-validation messages sit inline (§11) and never block, except for a
   duration of 0.

### 10.3 Activity detail

See §7.1. It has Edit (the same form) and a Delete menu item with an undo toast. An imported entry
shows "From Garmin Connect via Health Connect" and keeps its device fields read-only, with "Edit"
limited to the variant, effort, notes, typed distance and tennis result [design].

### 10.4 Live activity (phone)

- A big elapsed timer, the type, Pause / Resume, and **End**. End opens the log form, prefilled
  with the duration.
- HR and kcal show only when the Spotter watch app streams (b).
- **Robust without a service** [design]: `startedAt` and the pause intervals are in Dexie and
  `meta`, so a killed app resumes with the right elapsed time. The v2 foreground service is not
  needed for a stopwatch.
- **Interval mode** (jump rope, treadmill intervals; phase 2): work / rest / rounds with a
  vibration at each change. This is a small cousin of the rest timer, and the watch can mirror it
  later through (b).

### 10.5 History, Progress, Train

See §7. New pieces:
- the `ActivityRow` component;
- the calendar glyph;
- filter chips;
- the per-family progress page;
- the "This week" activity row;
- the Train "+" sheet and live card;
- the rest-day "Log an activity" button;
- the missed-prompt copy variant.

### 10.6 Settings

- **Units**: a new **Distance** item (km / mi).
- **Profile** (new group, all optional): sex, birth year, resting HR, max HR, each with "used only
  for calorie and heart-rate zone estimates on this phone".
- **Watch and controls**: the Health Connect import status lives in area (b).

---

## 11. Edge cases

1. **Midnight or week boundary**: an activity belongs to the day and week it **started** in, as
   sessions do.
2. **Live activity left running**: on the next open, if a phone-timer activity has run longer than
   the type's `maxMin` (run 360, treadmill 180, tennis 300, jump rope 90, other 360 [design]), ask
   "Still going?" and suggest the end at start + the median of the last 3 durations of that type (or
   60 min). Watch-recorded activities end on the watch.
3. **A live lifting session and a live activity at the same time**: allowed on the phone (separate
   tables). The watch can record only one Garmin session at a time, so the Spotter watch app refuses
   to start an activity recording while a lifting session is recording (b). The Train tab shows the
   lifting hero, with the activity card above it.
4. **Overlap between a manual log and a later import**: the soft-match merge (§8, point 3).
5. **The same activity from two import routes** (Health Connect and a FIT file): `externalKey` per
   route, plus the soft match across routes.
6. **A Garmin Strength activity recorded during a Spotter session**: skipped by type (`STRENGTH`) and
   by ≥ 50 % overlap with a Spotter session (b).
7. **Impossible values**: soft warnings, never blocking:
   - speed outside the type's bounds (run 4–25 km/h; treadmill 1–25 km/h; incline −5 to +40 %);
   - average HR above maximum HR; HR above 230 or below 30;
   - jump-rope cadence above 300/min (unless double-unders);
   - distance with no duration.
8. **Treadmill units**: per-entry km/h ↔ mph toggle, remembered. Stored canonical.
9. **Mixed units**: kg with miles, or lb with km, are allowed (a separate distance setting).
10. **No bodyweight logged**: 75 kg default plus the existing prompt. **No profile**: no HR formula,
    with a one-line prompt in the calorie sheet.
11. **Device calories inconsistent with the typed duration** (an edited time): keep the device
    value, flagged "for the recorded time (42 min)".
12. **A linked session is deleted**: ask "Also delete the linked treadmill (10 min)?", with keep (and
    unlink) as the default. The undo restores both.
13. **A linked activity whose time falls outside its session**: allowed (warm-up before pressing
    Start). §4.10 subtracts only the overlapping minutes.
14. **Moving a session** (`moveSession`): linked activities move by the same delta.
15. **Unknown type from a newer backup**: shown as "Other · <label or type id>", its fields kept and
    round-tripped; kcal from `kcal` or `metrics`, else MET "moderate".
16. **Restoring a pre-v3 backup**: removes this phone's activities (replace-all); the confirmation
    says so (§9.2, point 3).
17. **An older build restoring a v3 backup**: the lifting data is restored and the activities are
    silently ignored (release note).
18. **The scale mix-up**: the session effort 0–10 is never shown with the set-RPE chips, and never
    used in e1RM or progression.
19. **Very short entries** (< 1 min): rejected with "too short to log". 1–5 min: kcal without a band.
20. **RTL**: pace "5:38 /ק״מ" and speed "10 קמ״ש" are LTR runs inside `<bdi>`; charts keep time
    left → right (D9). Inverted pace axes carry a "faster ↑" label in both languages.
21. **Privacy**: no GPS route is stored in v3, and the Health Connect exercise-route permission is
    not requested (b agrees). The profile stays on the device.

---

## 12. Effort and phasing

Estimates in developer-days for one developer who knows the codebase; agent wall-clock is shorter
[design].

| Phase | Scope | Days |
|---|---|---|
| A1 | Types, Dexie v3 (shared with b/d), `core/activities` repo, backup and validation, tests | 2–3 |
| A2 | Catalog plus `activityEnergy` (Compendium tables, speed interpolation, ACSM grade and walk, Keytel, device conversion, bands), unit tests with the §4.9 fixtures | 2 |
| A3 | Type picker plus log form for 5 types, unit handling, validation, Hebrew and English strings | 3–4 |
| A4 | History: merged list, row, calendar glyph, filters, detail page, edit, delete and undo, linked warm-ups, §4.10 | 2–3 |
| A5 | Train tab: "+" sheet, activity marks in both strips, "+ n activities", missed-prompt copy, rest-day button; schedule tests (§6.1) | 1–2 |
| A6 | Progress: week card additions, per-family pages, simple records | 2–3 |
| A7 | Live phone timer (no service), stale rule | 1–2 |
| A8 | Settings: distance unit, profile; optional session effort in the lifting finish sheet | 0.5–1 |
| **Total (c) alone** | | **≈ 14–20** |
| later | Interval mode; fixed activity days (§6.4); curated "other" list with 2024 codes | 3–5 |
| depends on (b) | Health Connect / FIT import → `Activity`, merge UI, HR chart on activity pages | counted in (b), plus about 2 for the activity-side mapping and merge sheet |

Quality gates as in docs/V2-CONTRACTS.md §9:
- `tsc` clean;
- vitest for the energy fixtures, the schedule rules and the migration;
- Playwright screenshots of the form, the detail page and the History list, in he and en, dark and
  light, at 360 and 412 px.

---

## 13. Questions for the owner

1. **Recording**: OK to start runs, tennis and jump rope from **Garmin's own apps** and let Spotter
   import them through Health Connect (same as question 3 in `garmin-recording.md`)? Or do you want
   a "Start" in Spotter's watch app for some of them (treadmill or jump-rope intervals)?
2. Do you play tennis or run on **fixed weekdays**, so that planned activity days are worth having in
   the schedule (§6.4)?
3. Should the **week streak** and "workouts this week" stay lifting-only, with activities shown on a
   separate line (recommended), or should any activity keep the streak alive?
4. Tennis: mostly **doubles or singles**, and social or competitive? (This picks the default MET: 4.5
   or 6.0 for doubles.)
5. May the **lifting finish sheet** ask one optional "session effort 0–10" question? Without it, the
   weekly load can only compare activities with each other.
6. May Spotter store your **sex and birth year** (on the phone only) for heart-rate calories? If you
   are 60 or older, the Older Adult Compendium applies.
7. **Units**: km and km/h? Does your treadmill show km/h or mph?
8. **Jump rope**: do you count skips (or let the watch count them), do you do double-unders, and do
   you train in rounds?
9. **Treadmill**: running only, or also incline walking?
10. Calories headline: when Garmin has a number, show **Garmin's** (made "active" so it adds up with
    the rest), with Spotter's estimate in the sheet. OK?

---

## 14. Risks

1. **The MET values are not verified at the source.** pacompendium.com could not be opened from this
   session, and several anchors are third-party (12029, 12030, 12070) or conflicting (12060). Wrong
   anchors shift every run's kcal by up to about 10 %. Mitigation: a build-phase check of every row
   against the official 2024 PDF, kept as a test fixture.
2. **Calories will disagree with Garmin's**, by 20–30 % on tennis. Wearables themselves are not
   accurate for energy expenditure [O]. Mitigation: always show the source and the band; one headline
   rule; no "corrected" claims.
3. **Total against active confusion** if (b) stores Garmin totals and sums them unconverted.
   Mitigation: one rule across areas (§4.1, §9.4).
4. **The Health Connect route is unproven for this phone and watch**: Android 14+, Garmin's sharing
   switch, what Garmin writes for tennis and jump rope, and the HR sample resolution [sib]. Manual
   logging must stand on its own, and it does.
5. **Version collision in `db.ts`** if (b), (c) and (d) land separately. Mitigation: one owner, one
   v3.
6. **Schedule semantics might not match the owner's expectation** ("I played tennis, why is A
   missed?"). Mitigation: the copy variant, plus owner questions 2 and 3.
7. **Scope creep toward a running app** (GPS on the phone, splits, routes, race PRs). Kept out
   explicitly; the native Garmin apps do this better.
8. **Backward compatibility**: an older build silently drops activities on restore; a pre-v3 backup
   wipes them on import. Mitigation: the import confirmation text and release notes.
9. **Wrist HR quality** in racket sports and jump rope makes HR-based kcal and zones noisy [O].
   Mitigation: averaging with MET for those types; a chest strap is the owner's option.

---

## 15. Verification log and date sensitivity

**Network limits in this session.** `WebFetch` could not resolve pacompendium.com and
pmc.ncbi.nlm.nih.gov (outside the session's network allowlist). Following the tool's instruction, I
did not try further hosts. So every source fact here comes from **search-engine extracts** of the
pages listed in §16 (marked [O] when the page is official or primary). To re-check, allow
`pacompendium.com`, `pmc.ncbi.nlm.nih.gov`, `developer.garmin.com` and `developer.android.com` in
the session's network settings.

| Fact | Status | Date sensitivity |
|---|---|---|
| 2024 Compendium values in §4.2 | [O] / [3P] per row; not opened directly | stable (2024 edition); check for errata on the site |
| 2024 Adult Compendium = ages 19–59 | [O] extract | stable |
| ACSM running equation and its speed range | [O/3P] extracts | stable |
| ACSM walking equation | [M] | stable |
| Jones & Doust 1996: 1 % grade, 2.92–5.0 m/s | [O] abstract extracts | stable |
| Keytel 2005 coefficients; r = 0.857 / 0.913; 73.4 % | coefficients [3P, plus a patent quoting them]; r values [O, PubMed extract] | stable |
| Keytel overestimates in a 2023 field study | [O] extract | stable |
| Wearables: energy expenditure inaccurate, HR better (Fuller 2020); umbrella bias about −3 % | [O] extracts | devices change yearly |
| Wrist HR worst in racket sports | [O] extract (Fitbit study) | device-dependent |
| Session-RPE validity (36 studies); 30-min timing | [O] extracts | stable |
| ACWR critique (Impellizzeri 2020) | [O] abstract | debate ongoing |
| Concurrent training meta-analysis (Schumann 2022) | [O] extracts | stable |
| Apple Training Load: effort 1–10, 7 days against 28 | [O] Apple guide extract + [3P] reviews | watchOS 11+; may change |
| Hevy cardio types and charts | [O] help-centre extract | app features change often |
| Strong duration exercises | [O] App Store extract; distance+time cardio [M] | changes often |
| Strava sport-type change, API manual-create limit | [O] extracts; Relative Effort / perceived exertion details [M] | changes often |
| Garmin Connect manual activities, Firstbeat calories | [M] | changes often |
| Epix Pro has Tennis and Jump Rope (time / count / open) | [O] manual + [3P] retail specs | firmware-dependent |
| CIQ constants (`SPORT_TENNIS` 8, `SPORT_RACKET` 64 at API 4.1.6, `SUB_SPORT_TREADMILL` 1, `STREET` 2, `STRENGTH_TRAINING` 20, `MATCH` 22) | [O] API-doc extracts | the SDK changes (SDK 8.3+, API 5.2) |
| No CIQ `SPORT_JUMP_ROPE` found | [O] absence in extracts; forum says it is not provided | may be added in a later SDK |
| FIT `jump_rope` = 84 | [3P] here; [sib] from the FIT SDK | the FIT profile grows |
| Health Connect `TENNIS` 76, `STRENGTH_TRAINING` 70 | [O] | Jetpack library updates |
| Health Connect `RUNNING` 56 | [3P] | as above |
| Health Connect `RUNNING_TREADMILL` 57, `WALKING` 79, `OTHER_WORKOUT` 0, `HIIT` 36; no jump-rope type | [sib] / [M] | as above |
| Garmin Connect → Health Connect, one way, Android 14+, since about mid-2025 | [3P] several guides; [sib] | **high**: Garmin's app changes |

---

## 16. Sources

Compendium and energy cost
- Herrmann SD et al. 2024 Adult Compendium of Physical Activities. J Sport Health Sci 2024. https://pubmed.ncbi.nlm.nih.gov/38242596/ · https://pmc.ncbi.nlm.nih.gov/articles/PMC10818145/ · https://www.sciencedirect.com/science/article/pii/S2095254623001084
- Compendium site: running https://pacompendium.com/running/ · sports https://pacompendium.com/sports/ · adult compendium https://pacompendium.com/adult-compendium/
- 2024 Adult Compendium PDF: https://pacompendium.com/wp-content/uploads/2024/03/1_2024-adult-compendium_1_2024.pdf · mirror https://pacompendium.files.wordpress.com/2024/02/1_2024-adult-compendium_1_2024.pdf
- 2024 tracking guide (codes across editions): https://pacompendium.com/wp-content/uploads/2024/03/4_2024_adult-compendium-tracking-guide-1-2024.pdf
- 2011 Compendium (for the "2011:" comparisons): https://cdn-links.lww.com/permalink/mss/a/mss_43_8_2011_06_13_ainsworth_202093_sdc1.pdf
- Third-party 2024 running table (used only where marked [3P]): https://calorique.io/faq/met-values-walking-running-cycling-by-pace/ · https://www.studocu.com/en-ca/document/university-of-toronto/basic-human-nutrition/2024-adult-compendium-of-physical-activities-met-values-codes/141328843
- ACSM metabolic equations: https://www.depts.ttu.edu/ksm/_documents/grad/acsm_comps/6c-23-2013_HFI_Metabolic_Calculations.pdf · https://www.unm.edu/%7errobergs/478Steady%20State%20VO2%20Prediction%20Equations.doc
- Jones AM, Doust JH. A 1% treadmill grade most accurately reflects the energetic cost of outdoor running. J Sports Sci 1996;14(4):321–327. https://pubmed.ncbi.nlm.nih.gov/8887211/

Heart rate and wearables
- Keytel LR et al. Prediction of energy expenditure from heart rate monitoring during submaximal exercise. J Sports Sci 2005;23(3):289–297. https://pubmed.ncbi.nlm.nih.gov/15966347/
- Head-hauling and grain-grinding study (Keytel overestimates): https://pmc.ncbi.nlm.nih.gov/articles/PMC10200677/
- Fuller D et al. Reliability and validity of commercially available wearable devices… JMIR mHealth uHealth 2020;8(9):e18694. https://mhealth.jmir.org/2020/9/e18694
- Umbrella review of wearable validity: https://doi.org/10.1007/S40279-022-01665-4
- Wrist HR in racket sports (Fitbit Charge 4): https://pmc.ncbi.nlm.nih.gov/articles/PMC11735015
- Variable accuracy of wearable HR monitors during aerobic exercise: https://pubmed.ncbi.nlm.nih.gov/28709155/
- Chest strap preferred with heavy wrist movement (Mio FUSE): https://bop.unibe.ch/ciss/article/download/7565/10560

Training load and concurrent training
- Haddad M et al. Session-RPE method for training load monitoring: validity, ecological usefulness, and influencing factors. Front Neurosci 2017. https://www.frontiersin.org/articles/10.3389/fnins.2017.00612/full
- sRPE and Edwards TRIMP in high-intensity functional training (timing 0–30 min): https://pmc.ncbi.nlm.nih.gov/articles/PMC6162408
- Impellizzeri FM et al. Acute:chronic workload ratio: conceptual issues and fundamental pitfalls. IJSPP 2020. https://opus.lib.uts.edu.au/handle/10453/141898
- Schumann M et al. Compatibility of concurrent aerobic and strength training… Sports Med 2022;52:601–612. https://pubmed.ncbi.nlm.nih.gov/34757594/
- Lundberg TR et al. (fibre hypertrophy sub-analysis, 2022): https://pmc.ncbi.nlm.nih.gov/articles/PMC9474354

Platforms
- Connect IQ `Toybox.Activity`: https://developer.garmin.com/connect-iq/api-docs/Toybox/Activity.html
- Connect IQ `Toybox.ActivityRecording`: https://developer.garmin.com/connect-iq/api-docs/Toybox/ActivityRecording.html
- Connect IQ SDK 8.3 announcement (activity filters, `SUB_SPORT_TRAIL`): https://forums.garmin.com/developer/connect-iq/b/news-announcements/posts/connect-iq-sdk-8-3-now-available
- Jump rope in Connect IQ (forum): https://forums.garmin.com/developer/connect-iq/f/discussion/361538/jump-rope-activity
- Racket sports and sub-sport API levels (forum): https://forums.garmin.com/developer/connect-iq/f/app-ideas/353155/pickleball-is-the-fastest-growing-sport-in-america-shouldn-t-there-be-a-sport-activityrecording-sport_pickleball
- FIT sport values in open-source code (jump_rope 84, treadmill 1, strength 10/20): https://github.com/shenghaoc/runplay-studio/pull/267 · https://github.com/danielededo/activity-hub/pull/29
- epix (Gen 2) Standard/Pro owner's manual, activities: https://www8.garmin.com/manuals/webhelp/GUID-E5C62F3F-DCE3-4197-8CA5-E419B2A55D12/EN-US/GUID-E03FFCFD-15AD-401E-A15D-715629C6DBF0.html
- Garmin activity profiles on epix: https://support.garmin.com/en-GB/?faq=MPJr9ggV2o9oOuCk1cYW86 · spec sheet https://the5krunner.com/specs/garmin/epix-pro/
- Garmin strength-training recording (sets on the watch): https://www8.garmin.com/manuals/webhelp/GUID-4A2FC8FE-7025-4AEC-946E-097B31131B45/EN-US/GUID-573EC4B6-D45B-46E7-BE37-FB542CBB4FC1.html
- Health Connect `ExerciseSessionRecord`: https://developer.android.com/reference/androidx/health/connect/client/records/ExerciseSessionRecord · workouts guide https://developer.android.com/health-and-fitness/health-connect/experiences/workouts
- Garmin Connect → Health Connect (reports): https://www.phonearena.com/news/garmin-smartwatch-google-health-connect-support_id171891 · https://www.notebookcheck.net/Garmin-and-Health-Connect-integration-on-the-way-to-smartwatch-users.1022327.0.html · https://www.zonetraininglog.com/faq/connect/android/garmin

Competitor apps
- Hevy, exercise performance by type (cardio, duration): https://help.hevyapp.com/hc/en-us/articles/35382889578135-Exercise-Performance-Tracking-in-Library-Weight-Bodyweight-Cardio-and-Duration-Based-Exercises · https://www.hevyapp.com/features/exercise-performance/
- Strong (App Store listing): https://apps.apple.com/app/strong/id464254577
- Strava sport types and changing them: https://support.strava.com/en-us/articles/15402005-supported-sport-types-on-strava · https://support.strava.com/hc/en-us/articles/216919397-Change-Activity-Type · uploads API https://developers.strava.com/docs/uploads/
- Apple Watch Training Load: https://support.apple.com/guide/watch/apde4c07a6cf · review https://dcrainmaker.com/2024/07/apples-training-load-vitals-watchos11.html · https://www.tomsguide.com/wellness/smartwatches/im-a-marathoner-and-have-been-testing-apple-watchs-training-load-feature-heres-the-pros-and-cons

In this repository
- `src/core/types.ts`, `src/core/db.ts`, `src/core/energy.ts`, `src/core/rotation.ts`, `src/core/repo.ts`, `src/core/backupShape.ts`, `src/core/stats.ts`, `src/core/id.ts`
- `src/features/schedule/schedule.ts`, `src/features/home/train.ts`, `src/features/home/useTrain.ts`, `src/features/home/TrainPage.tsx`
- `src/features/history/HistoryPage.tsx`, `src/features/history/data.ts`, `src/features/progress/data.ts`, `src/features/progress/lib/weeks.ts`, `src/features/progress/components/WeeklyMuscleSets.tsx`, `src/features/settings/backup.ts`
- `docs/V2-CONTRACTS.md` §7–§8, `docs/DECISIONS.md`, `docs/v3-research/garmin-recording.md`
