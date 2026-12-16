# Spotter v3: specification

Sources: the owner's v3 request (§0) and the five research files in `docs/v3-research/`, all dated
9 December 2026: `anatomy-rendering.md` [ana], `regional-work.md` [reg], `garmin-recording.md` [gar],
`activities.md` [act] and `stretching.md` [str]. This file is the single reference for the v3 build.
Where a research file disagrees with it, this file wins, and §2 lists each conflict and how it was
settled. The research files keep the full evidence, tables and source lists, and this file cites them as
`[act §4.2]`. For everything v3 does not change, the v2 documents stay binding: `V2-SPEC.md`,
`V2-CONTRACTS.md` and `DECISIONS.md` D1–D18.

**Status:** draft for the owner, 9 December 2026, revised the same day after an adversarial review (the
changelog is just before §17). It was written in the research and specification phase: no app code,
data or tests were changed. The decisions only the owner can make are in the final section, in Hebrew.
Until one is answered, the build follows the recommendation given there, unless that decision is marked
as blocking.

**Owner answers (9 December 2026). They override the §17 recommendations they touch; every other
§17 decision still follows its recommendation.**
- **Delivery:** no intermediate releases. One final v3 APK (and one watch `.prg`) after all of
  phases 1, 2a, 2b, 3, 4 and 5 are built, reviewed and audited. Phase 6 stays optional.
- **Phone (decision 2):** a Samsung Galaxy flagship on the newest Android (One UI 8 / Android 16), but
  the owner will change phones: everything must work well on any Android from `minSdk` up, Pixel and
  Samsung alike. Health Connect is available (Android 14+); keep the FIT / ZIP route too.
- **Strength on the watch today (decision 16):** the owner starts Garmin's own Strength activity from
  the watch. The v3 request asks for Spotter to record and stream live heart rate, so the default is
  Spotter recording (option (א), `garminRecord: true`), with a clear setting that explains the trade-off
  (Garmin's rep counting, Sets tab and muscle map are lost while Spotter records) and switches to option
  (ד): keep Garmin Strength, Spotter backfills heart rate and calories after sync.
- **Tennis (decision 13):** all of singles / doubles and match / practice. The form asks each time with
  chips and preselects the last used choice.
- **Hand (decisions 31, 38):** right-handed, one-handed backhand (extra sets for the right shoulder and
  wrist emphasis). No shoulder injury: the sleeper stretch may be offered, still off by default.
- **Profile (decision 7):** the owner will fill in sex and birth year in the app. Never hard-code any
  personal data in code, tests or docs (the repository is public).
- **Treadmill (decisions 8, 15):** running only (no incline-walk variant). Show both speed in km/h and
  pace in min/km everywhere a treadmill or run speed appears, and accept either as input.
- **Jump rope (decision 14):** all options (count, rounds, work time, double-unders).
- **Stretching (decisions 32, 33, 40):** no equipment (bodyweight, floor and wall only; substitute every
  strap / band / bench item). Sessions up to about 40 minutes are fine. No fixed stretching days for now,
  but routines can be added to the week like everything else.
- **Leg-extension seat (decision 29):** unknown, so the default (upright) stays.
- **Notifications:** the owner will spend most of a workout in the notification shade and on the lock
  screen, so those surfaces get first-class design (docs/V3-WORKOUT-UX.md, once written).

**Binding for every v3 screen, as in v2:**
- Hebrew first (RTL) and English; dark and light; 44 px targets; reduced motion; offline.
- Verbal nouns for actions and gender-neutral Hebrew (D14). The app name never carries gender agreement
  (D17).
- Kept ids (D17): application id and namespace `app.forma.training`, the Dexie database `forma`, the
  `forma.*` storage keys, the notification channel ids, the backup format id `forma-backup`, and the
  watch app UUID `d486cfd7-3e24-43ad-9edf-33c6edf910d5`.
- New localStorage keys use the `forma.` prefix. File names offered to the user say `spotter`.

**Evidence labels:**
- **[verified]**: checked at a primary source (in a research pass or in this pass) or in this repository.
- **[reported]**: seen only in search extracts, abstracts, forums or secondary pages.
- **[design]**: a choice this spec makes.
- **[device]**: must be confirmed on the owner's phone (model not yet known) or on the Epix Pro (Gen 2)
  51 mm.

Platform facts are as of December 2026. §15 lists the date-sensitive ones.

---

## 0. The owner's request (scope)

- **(a) Anatomy.** An anatomical muscle layer on the 3D demos, showing fibre direction and how hard each
  region of a muscle works in each exercise (for example upper vs lower chest), with the best
  biomechanical accuracy the evidence allows.
- **(b) Garmin.**
  - The watch app records the workout as a Garmin activity, saved to Garmin Connect.
  - It sends live heart rate and calories to the phone. They are stored with the workout and shown in
    focus mode and history.
  - Activities that other Garmin apps recorded reach Spotter (Health Connect or other routes).
- **(c) More activities.** Outdoor running, treadmill, tennis singles and doubles, jump rope and others.
  They can be logged by hand or recorded on the watch, with duration, distance and pace, heart rate,
  calories and effort.
- **(d) Stretching.** A guided stretching and flexibility session in the app.

---

## 1. Goals and non-goals

### Goals

| Area | Goal | Measured by |
|---|---|---|
| a | Muscles drawn on the existing mannequin in all 44 clips: borders, tendons, and fibre direction that is true to each muscle's architecture (fan, pennate) | §8.7 acceptance criteria 1–4; fibre-direction test within ±15° |
| a | A work map per exercise: 4 relative levels per region, each with an evidence grade and its sources | contract tests (§12.1); every one of the 44 exercises has a map |
| a | Honesty: anatomy, computed mechanics and cited physiology are kept apart and never blended into one number | §8.5 rules; no %EMG anywhere |
| a | No new deformation, no new runtime assets, no extra draw call, at most +1.5 ms per frame on the owner's phone | §8.6 budgets [device] |
| a | Clip motion: unchanged by the muscle layer. If the owner answers decision 28 "yes", the 44 clips are audited for joint range, bar path and shoulder-blade motion (§8.8) | the §8.8 range tests in the existing clip validation |
| b | Spotter workouts saved in Garmin Connect as Strength Training activities with heart rate, calories and one lap per set. Spotter's own lap and session fields (reps, load, sets, volume) show in Connect only if the spike or a Store beta allows it (§7.2, decision 20) | device acceptance (§12.5) |
| b | Live heart rate and Garmin calories in focus mode; a heart-rate card in History; stored with the session | ≥ 98 % of seconds stored after a 60-minute run with the phone screen off [design target]; the e2e checks in §12.3 |
| b | Runs, tennis and jump rope recorded with Garmin's own apps arrive in Spotter, from phase 2a on, without waiting for the watch work | Health Connect import on Android 14+ [device]; FIT or ZIP import otherwise |
| c | Log 5 activity types (run, treadmill, tennis, jump rope, other) in under 30 s each, with a calorie estimate that shows its method and range | e2e tests; §6.2 calorie fixtures |
| c | Activities sit next to lifting without bending it: the A/B rotation, the planned days and volume stay lifting-only | schedule tests (§12.1) |
| d | Guided, timed stretching that runs hands-free: holds per side, auto-advance, cues, and the watch able to drive it | machine and parity tests; a 20-minute device run |
| all | v2 behaviour unchanged for existing lifting flows; v2 backups restore; v2 and v3 watch apps work with v2 and v3 phones | migration and compatibility tests (§12) |

### Non-goals in v3

- **Anatomy:**
  - no third-party anatomy meshes and no volumetric muscle meshes (the latter only as the optional P3
    showcase, §3 phase 6);
  - no percentages, no EMG numbers and no animated "EMG flicker";
  - no change to clip motion in phase 3. The shoulder blade stays approximate (§14 risk 14) unless the
    owner's answer to decision 28 adds the §8.8 audit.
- **Running:** no running app. That means no phone GPS, routes, splits, race PRs or "best efforts" from
  manual logs, and no run recorder in the Connect IQ app.
- **Garmin routes not used:** the Garmin Connect Developer Program (including the "Personal" tier),
  unofficial Garmin login libraries, the Garmin Health SDK, and a Bluetooth heart-rate broadcast.
- **Writing out:** nothing is written to Health Connect, and FIT export is a later option (phase 6).
- **Garmin Connect display:** no "Sets" tab or muscle map for Spotter recordings. Connect IQ cannot write
  FIT `set` messages [gar §2.5]. While Spotter records a workout, Garmin's own Strength activity cannot
  run, so its rep counting is not available for that workout (decision 16 asks how the owner records
  lifting today).
- **Claims:** no claim that stretching prevents injury or speeds recovery, and no acute:chronic
  "injury risk" ratio.
- **Stretching extras:** no new animated clips for stretches in v3.0 (stills instead). Voice prompts,
  screen-off auto-advance without the watch, and self-tests come in phase 6.
- **Activities extras:** fixed activity days in the schedule and interval mode come in phase 6.
- **Platform:** no iOS-specific work, no cloud sync, and no renaming of the `forma` ids.

---

## 2. Decisions this spec takes

The research files were written in parallel and disagree in places. These are the settled answers.
The ones marked *owner* are also in the final section, because only the owner can confirm them.

| # | Topic | Conflict between the files | Decision |
|---|---|---|---|
| X1 | Dexie version | [gar §3.7] and [act §9.2] each sketch their own `version(3)` | **One v3 block, landed in phase 1, holding every new table** (`activities`, `heartRate`). One owner of `db.ts`. No upgrade function. Later phases add no version unless a new index is needed |
| X2 | Where activities live | [gar §4.1] imports become sessions; [act §0] keeps a separate table; [str §7.8] stretching uses `Session` | **Run, treadmill, tennis, jump rope and other → `Activity` (own table). Guided stretching → `Session` with `kind: 'stretch'`.** Imported Strength is skipped. Imported Stretching / Yoga are offered as `Activity` type `other` with a label |
| X3 | Heart-rate series key | `sessionId` [gar] vs `ownerId` [act] | **`ownerId`** plus `owner: 'session' \| 'activity'`. Session and activity ids share one id space (`core/id` `uid()`, 12 characters [verified]) |
| X4 | Device calories | [gar §3.9] stores Garmin's total and does not convert; [act §4.1] converts to active | **Store the device number raw (`kcalTotal`). Make it active on read (total − 1 kcal per kg per hour), and use the active value for every sum and comparison.** The raw total is shown in the calorie sheet. Which number is the headline is an *owner* decision. The comment in `energy.ts` (watches show active kcal) is corrected |
| X5 | What counts as "secondary" | levels 1–2 [ana §5.2] vs level 2 only [reg §4.3] | **Level 2 only = secondary (0.5 set). Level 1 is drawn but never counted.** This keeps D16. Without a map, a v2 secondary is drawn at level 2 |
| X6 | Evidence grades | A–D [ana] vs strong / moderate / weak / reasoning [reg] | **A** = ≥ 2 longitudinal trials agree; **B** = one regional trial, or consistent acute data plus mechanics; **C** = one EMG study, extrapolation, or mechanics only; **D** = expert opinion only. `contested: true` is a separate flag. The [reg] "weak" grade = B + contested, or C |
| X7 | Derived primary / secondary | [reg §7] changes several lists | Computed from the maps, but **behind the switch `volumeFromWorkMap`, off** until the owner approves the list in §8.4 (*owner*) |
| X8 | Region ids | — | **[ana §5.1] atlas plus 4 regions:** `supraspinatus`, `quadratus-lumborum`, `gluteus-minimus`, `tibialis-anterior`. Adductor brevis and pectineus fold into `adductor-longus`. One source file, `src/data/anatomy/regions.ts`; a contract test rejects unknown ids |
| X9 | Watch `ak` values | — | `strength` (when absent), `stretch`, `run`, `treadmill`, `tennis`, `jumprope`, `cardio`. They map to the catalog ids `run`, `treadmill`, `tennis`, `jump-rope` and `other` in `src/data/activities.ts` |
| X10 | Stretching and the schedule | [str §7.8]: templates are `ProgramWorkout`s in `program.workouts`; [act §6.1]: only lifting marks a day | **Stretch routines never enter `program.workouts`.** About 30 non-test files read `.workouts`, and the rotation, presets, reminders, editors, pickers and relocalize all treat each entry as a lifting workout [verified, grep]. Routines live in their own program-independent table, `routines` (§4.1, §4.3), so a program switch keeps them and a v2 build never sees them. Each routine has its own weekday slot (`days`), separate from the lifting `WeekdayPlan`, so a mobility day can share a day with lifting. `trainedOn` becomes kind-aware (§6.3): a lifting day is done only by a lifting session; a stretch slot is done only by a stretch session and is never "missed". Activities never move the rotation or mark a day |
| X11 | Effort scales | — | **Session effort is 0–10 (modified CR-10), never the 6–10 set RPE**, and never used in e1RM or progression. It is optional in the lifting finish sheet (*owner*) |
| X12 | Protocol version | — | **`p` stays 1.** Every addition is an optional key or a new message type, which v2 already ignores [verified in code, gar §1] |
| X13 | Licence | [ana] asks whether the repo is public | **D18 says the repository is public.** So reference material is used only for authoring; no mesh or image is shipped. If an outline is traced from BodyParts3D (CC BY 4.0 [reported]), it is credited in Settings → About. Z-Anatomy (CC BY-SA 4.0) content is not adapted |
| X14 | Imports of Garmin Strength | [gar §4.3]: FIT keeps the native sets | In v3, a FIT or Health Connect Strength record only **backfills** heart rate and calories into an overlapping Spotter session, as that session's segment 0 (X17). If there is no such session, it is offered as `other` ("כוח (Garmin)"). Mapping Garmin's exercise categories to Spotter exercises is phase 6 [design] |
| X15 | Imports vs the watch recorder | [gar] puts the Health Connect / FIT import and `Recorder.mc` in one phase | **Split.** The import (phase 2a) needs only the Kotlin plugin, `minSdk` 26 and the phone's Android version; it shares no code with the watch. It ships right after phase 1. The watch recorder and live heart rate are phase 2b, after the device spike |
| X16 | Hold adjustments from the watch | first draft: `hold` carries ± seconds | **Absolute.** `GarminLink` drops a `cmd` equal to the previous one (same `c`, `v`, `rv`) within 1.5 s (`DEDUPE_MS`, `WorkoutWatch.Message.sameAs`) [verified in code], so two quick +10 s presses would lose one. `hold` carries the new total hold in seconds and the `sk` it applies to, and the reducer and the mirror apply it idempotently (§5.4) |
| X17 | Imported heart rate for a Spotter session | §4.3 keys series by `[ownerId+segment]`, where a segment is a watch-app reopen | **Segment 0 is reserved** for an imported or backfilled series of a session (source `health-connect` or `fit`). Watch segments start at 1. Stats prefer the watch segments and use segment 0 only to fill their gaps |

**Decision-log entries to add when the owner approves** (next free number D19; this spec does not edit
`DECISIONS.md`):
- **D19:** X1, a single Dexie v3.
- **D20:** X2, activities in their own table, stretching as `Session.kind`, and stretch routines in
  their own table, outside `program.workouts` (X10).
- **D21:** X10, only lifting moves the rotation and marks lifting days; stretch slots are a separate,
  never-missed plan.
- **D22:** X4, active kcal everywhere, with device totals stored raw.
- **D23:** X3 and X17, a 1 Hz heart-rate series keyed by owner id and segment (0 = imported), anchored to
  the phone clock.
- **D24:** the Spotter watch app records only the sessions the phone drives (strength, stretching). Runs,
  tennis and jump rope use Garmin's own apps plus Health Connect on Android 14+, with FIT / ZIP files as
  the fallback. The import ships before the watch recorder (X15).
- **D25:** X12, the protocol stays `p: 1`; watch commands that change a value carry the absolute value
  (X16).
- **D26:** the anatomy layer is rig-native muscle sheets on the existing skin.
- **D27:** X5–X7, ordinal levels with A–D evidence.
- **D28:** stretching is focus mode with `pace: 'auto'`, uses stills, and its copy makes no
  injury-prevention claim.
- **D29:** `minSdk` 26.
- **D30:** `@garmin/fitsdk` is bundled only in the APK, under Garmin's FIT licence (§15).

---

## 3. Phased delivery

Each phase ships a usable, signed APK (D18) that installs over the previous version with all data kept.

| Phase | APK | What the owner gets | Needs first | Dev-days* | Gate before the next phase |
|---|---|---|---|---|---|
| **1** | v3.0 | Log runs, treadmill, tennis singles / doubles, jump rope and "other". Calories show their method and range. Activities appear in History, Progress and Train. Optional session effort. Distance unit and an optional profile. Under the hood: the whole Dexie v3 (including the empty `routines` table) and the backup changes | logging answers (decisions 5–15); MET values checked against the official 2024 Compendium PDF, or the owner's choice in decision 4 | 17–25 | MET table checked, or its unchecked rows labelled "approximate" (decision 4); Garmin device spike done (§7.7) |
| **2a** | v3.1 | Runs, tennis and jump rope recorded with Garmin's own apps arrive in Spotter: through Health Connect on Android 14+, or from a FIT / ZIP file. A one-tap effort chip for each import. Heart-rate and calorie backfill for Spotter sessions | the phone's model and Android version (decision 2); minSdk 26 (decision 3). It needs no watch work | 7–10 | Health Connect permission screen and a real import on the owner's phone [device], or the FIT / ZIP route when the phone is below Android 14 |
| **2b** | v3.2 | Spotter workouts recorded on the watch and saved to Garmin Connect. Live heart rate and Garmin kcal in focus mode, and recovery on the rest panel. A heart-rate card in History. A prompt that opens Spotter on the watch | spike results; decisions 16, 20 and 21 | 9–12 + 2–3 device rounds | device acceptance (§12.5) |
| **3** | v3.3 | Clay / Muscles / Work-map views on the 3D figure. Fibre direction, regions and evidence for the chest, deltoids, triceps and quadriceps. Work-map data for all 44 exercises (other muscles at group level). Volume switch, off | style answers (decisions 22–30) | 11–17 | P1 acceptance (§8.7) and the owner's go / no-go |
| **4** | v3.4 | Guided stretching: a pre-tennis warm-up, two post-lift cool-downs, a 19-minute mobility session and Quick 5, with their own weekday slots. Hands-free from the watch. Recorded as flexibility training once phase 2b's recorder is installed | phase 1; stretching answers (decisions 31–42). Phase 2b only for the optional recording | 28–36 | device tests (§12.5) |
| **5** | v3.5 | The remaining ~25 muscles, a scapula frame for the shoulder-blade muscles, and the work map as the exercise page's default view. If decision 28 is "yes": the §8.8 clip-accuracy audit | phase 3 "go" | 11–16, + 5–10 for the audit, + 5–8 for skinned shoulder-blade motion | coverage criteria (§8.7 applied to all muscles); the §8.8 range tests when the audit is chosen |
| **6** | later | The owner picks from: screen-off stretching without the watch, voice prompts, mobility self-tests, three animated stretch clips, interval mode, fixed activity days, a curated "other" list, Spotter-recorded intervals, FIT export, mapping Garmin Strength sets, the volumetric P3 showcase | owner's choice | 3–40 | per item |

\* Developer-days for one developer who knows the codebase (the research files' estimates, plus QA).
Agent wall-clock time is shorter. The breakdown is in §13. The core total for phases 1–5 is about
83–116 dev-days, without the optional §8.8 audit. The version numbers follow the default order; a phase
moved forward takes the next free number.

**Why this order:**
1. **Phase 1 goes first** for four reasons.
   - It lands the one shared schema (X1) that areas b, c and d all need, so no later phase touches the
     Dexie version or the backup format again.
   - Activities are the only area with no hardware unknowns and no visual-style decision.
   - It gives weekly value at once: the owner plays tennis.
   - It is the lowest risk to v2, because a separate table changes no existing read path.

   The one-day Garmin device spike runs in parallel, so phase 2b is built on facts from the owner's watch
   rather than on forum reports.
2. **Phase 2a follows at once** because it gives (b) and (c) their automatic route without any watch
   work (X15).
   - It needs only phase 1's `heartRate` table and `Activity` type (imports land as activities), the
     Kotlin plugin and `minSdk` 26.
   - Under D24 the owner records runs, tennis and jump rope with Garmin's own apps, so until 2a ships
     those activities can only be typed in again by hand.
   - If the phone is on Android 14+ and decisions 2 and 3 are answered before phase 1's build starts,
     the Health Connect part may ship inside phase 1's APK instead.
3. **Phase 2b is next.**
   - Its device test rounds take calendar time, so they should start early.
   - It adds the watch recorder (`Recorder.mc`), which phase 4 uses for its optional stretch recording.
   - Whichever of 2b and 4 ships first changes the watch app; the other adds to it. Both keep the v2
     button map for strength sessions.
4. **Phase 3** has no data or file overlap with phases 1–2 (`src/demo3d/**`, `src/data/anatomy/**`).
   - A separate workstream can build it in parallel and ship it in the first APK after its gate passes.
   - It is numbered 3 because the 4-muscle prototype needs the owner's go / no-go before the larger
     investment in phase 5.
   - If the owner ranks (a) first (decision 1), it moves to the front with no other change.
5. **Phase 4** is the largest phase. It depends on phase 1 only.
   - It reuses the stable focus machine and phase 1's `routines` table.
   - Stretch sessions are recorded on the watch only when phase 2b's recorder is installed; before that,
     the watch still drives the session hands-free (§9.6).
   - Its stills can tint the stretched muscle with the phase 3 layer when it exists, and plain clay
     otherwise.
   - It needs the owner's dominant hand, equipment and days.
6. **Phase 5** comes only after the owner has seen the prototype. **Phase 6** items are small and
   independent, picked by the owner.

**Definition of done for every phase** (the v2 gates, `V2-SPEC.md` §8 and `V2-CONTRACTS.md` §9):
- `npx tsc -b` clean.
- Unit, Java and e2e tests green.
- Screenshots of every new or changed screen, he/en × dark/light × 360/412 px, looked at and fixed.
- An adversarial review of the phase's diff.
- A completeness audit against this spec.
- An upgrade test from the previous APK with real data.
- A Hebrew QA report (`docs/V3-QA-REPORT.md`, one section per phase) and the APK from CI.
- `versionCode` + 1 per phase.

---

## 4. Data model

### 4.1 Types (`@/core/types`, all additive)

Every field is optional or lives in a new table, so no stored v1 or v2 row changes shape.

```ts
/* ── Sessions and sets ── */
interface Session {                       // v2 fields unchanged
  kind?: 'stretch'                        // (d) missing = lifting. Any non-empty kind is "not lifting" (isLifting)
                                          //     a stretch session has programId and workoutId null
  routineId?: ID                          // (d) the StretchRoutine it was started from
  templateId?: string                     // (d) the bundled template, e.g. 't3-mobility' (kept if the routine is deleted)
  afterSessionId?: ID                     // (d) a cool-down started from this lifting session's done view
  effort?: number | null                  // session effort 0–10 (modified CR-10); not the set RPE
  metrics?: SessionMetrics                // (b) device summary; may arrive after endedAt
}
interface WorkoutSet {
  startedAt?: number                      // (b) start of the working phase (focus mode only)
  side?: 'left' | 'right' | null          // (d) per-side holds and reps
}

/* ── Exercises and programs ── */
type ExerciseKind = 'strength' | 'stretch' | 'mobility' | 'drill'
type MuscleGroup = 'chest' | 'back' | 'shoulders' | 'arms' | 'legs' | 'core' | 'mobility'   // + 'mobility'
const GROUP_MAIN_MUSCLE: Record<MuscleGroup, MuscleId | null>   // types.ts; mobility → null (§4.5)
interface ExerciseDef {
  kind?: ExerciseKind                     // default 'strength'
  perSide?: boolean
  sideRef?: LocalizedText                 // what "right" means: "the kneeling (back) leg"
  stretched?: MuscleId[]                  // tinted in stills; never counted as volume
  hold?: { defaultSec: number; pnf?: { pushSec: number; cue: LocalizedText } }
  equipmentNote?: LocalizedText           // "strap or towel"
}
interface ProgramExercise {
  pace?: 'manual' | 'auto'                // default 'manual' (v2 behaviour)
  holdSec?: number
  transitionSec?: number                  // countdown before the next item (auto pace)
  sidePolicy?: 'both' | 'dominant-extra' | 'dominant-only'
  extraDominantSets?: number
}
// ProgramWorkout is unchanged: program.workouts holds lifting workouts only (X10).

/* ── Stretch routines (d) ── table `routines`, program-independent (X10) */
interface StretchRoutine {
  id: ID
  templateId?: string                     // bundled template (stretchTemplates.ts); name and description
                                          //   resolve from it in the current language, so no relocalize
  name?: string                           // set only when the owner renames the routine
  role: 'warm-up' | 'cool-down' | 'mobility' | 'quick'
  exercises: ProgramExercise[]            // same slot shape as a lifting workout (pace, holdSec, sidePolicy…)
  days?: WeekdayIndex[]                   // before 3.2 its own weekday slot; Dexie v4 moves it into weekPlan (§4.3)
  offerAfter?: ID[]                       // lifting ProgramWorkout ids whose done view offers this cool-down
  record?: boolean                        // false = guide only, no Garmin recording (T1)
  hidden?: boolean                        // a bundled routine is hidden, never deleted (seeding rule, §4.2)
  createdAt: number
  updatedAt: number
}

/* ── Garmin (b) ── */
interface SessionMetrics {
  source: 'watch' | 'health-connect' | 'fit'
  kcalTotal?: number                      // as reported; Garmin activity kcal include resting [reported]
  kcalActive?: number                     // only when a source states active kcal (HC ActiveCaloriesBurned)
  hrAvg?: number
  hrMax?: number
  zones?: number[]                        // the watch's zone bounds (`z`), 6 numbers
  zoneSec?: number[]                      // derived cache: seconds in zones 1–5
  distanceM?: number
  garmin?: { recorded: boolean; saved: boolean | null; segments: number; sport?: number; subSport?: number }
}
interface HeartRateSeries {
  ownerId: ID                             // a Session.id or an Activity.id (one id space)
  owner: 'session' | 'activity'
  segment: number                         // watch: 1, then 2+ when the watch app was reopened mid-workout;
                                          // 0 = an imported or backfilled series (X17)
  source: 'watch' | 'health-connect' | 'fit'   // segment 0 is never 'watch'
  t0: number                              // epoch ms (phone clock) of sample 0
  stepSec: number                         // 1 (imports are resampled to 1 s)
  bpm: number[]                           // 0 = no reading
  updatedAt: number
}

/* ── Activities (c) ── as [act §9.1], plus importKeys: */
interface Activity {
  id: ID
  type: string                            // ActivityTypeId; kept as a string, so an unknown id from a newer backup shows as "other"
  label?: string                          // required for 'other'
  variant?: string                        // tennis 'singles' | 'doubles'; treadmill 'run' | 'walk'
  mode?: string                           // tennis 'match' | 'practice'
  startedAt: number
  endedAt: number | null                  // null while a phone-timer activity is live
  durationSec: number                     // moving time; the basis for energy and pace
  distanceM?: number | null
  elevationGainM?: number | null
  segments?: { durationSec: number; speedKmh: number; inclinePct: number }[]   // treadmill
  jumps?: { count?: number | null; rounds?: number | null; workSec?: number | null; doubleUnders?: boolean }
  tennis?: { result?: 'won' | 'lost' | 'unfinished' | null; score?: string | null
             sets?; format?; points?; watch?; watchPending? }   // the last five: a match kept on the watch (3.1.0, §7.10)
  intensity?: 'light' | 'moderate' | 'vigorous' | null
  hrAvg?: number | null
  hrMax?: number | null                   // typed by the lifter
  kcal?: number | null                    // typed ACTIVE kcal; overrides every estimate
  effort?: number | null                  // 0–10 session effort
  notes?: string
  sessionId?: ID | null                   // a warm-up linked to a lifting session
  metrics?: SessionMetrics                // device summary
  externalKey?: string                    // 'hc:<metadata.id>' | 'fit:<hash>:<start>'; omitted (never null) for manual entries
  importKeys?: string[]                   // further source keys after an imported-vs-imported merge (§7.5); not indexed
  source: 'manual' | 'phone' | 'watch' | 'health-connect' | 'fit'
  createdAt: number
  updatedAt: number
}
```

**Settings, additive** (`getSettings` merges defaults, so nothing is migrated):

| Key | Type | Default | Phase |
|---|---|---|---|
| `distanceUnit` | `'km' \| 'mi'` | from `units` (kg → km) | 1 |
| `treadmillSpeedUnit` | `'kmh' \| 'mph'` | `'kmh'` | 1 |
| `profile` | `{ sex?: 'male' \| 'female'; birthYear?; restingHr?; maxHr? }` | `{}`. It is a Settings field, and `exportBackup` writes the whole settings table [verified, repo.ts], so it is **in every backup file**. The copy says so (§10.1 row 15); a new phone gets it back from a restore | 1 |
| `askSessionEffort` | boolean | `true` (*owner*) | 1 |
| `healthConnectImport` | `{ enabled: boolean; auto: ActivityTypeId[] }` | `{ enabled: false, auto: ['run', 'treadmill', 'tennis'] }`. Types in `auto` are added at once; every other type waits for review (decision 11) | 2a |
| `garminRecord` | boolean ("Save workouts to Garmin Connect") | per decision 16 (recommended: `true`, or `false` under its option (d)) | 2b |
| `watchHeartRate` | boolean. Off sends `hs: 0` to the watch, which then stops `hr` sends altogether (§5.2) | `true` | 2b |
| `openWatchApp` | boolean ("Ask the watch to open Spotter") | `true` | 2b |
| `volumeFromWorkMap` | boolean | `false` (*owner*) | 3 |
| `showReasoningSplits` | boolean | `false` | 3 |
| `dominantHand` | `'right' \| 'left'` | asked when the first stretch session starts | 4 |
| `backhand` | `'one' \| 'two'` | — | 4 |
| `guidedTicks` | boolean (3-2-1 ticks) | `false` | 4 |
| `guidedVoice` | boolean | `false` | 6 |

Per-device conveniences go in localStorage, read and written in try/catch with a working default:
- `forma.demo3d.mode`: the last 3D viewer mode;
- `forma.history.filter`.

`meta` rows, which are not backed up:
- `activity.live:<id>`: the pause intervals of a live phone-timer activity;
- `import.hc`: `{ changesToken, lastRunAt, dismissed[] }`. A backup import resets it (§4.4).

### 4.2 Bundled data (code, not Dexie)

| File | Holds | Phase |
|---|---|---|
| `src/data/activities.ts` | the catalog of 5 types: fields, calorie rule, bounds, kcal band, `ak` / FIT / Health Connect mapping, icon [act §3.1] | 1 |
| `src/data/compendium.ts` | the MET rows of §6.2, each with its code and a `checked` flag; a test fixture compares them with the official PDF | 1 |
| `src/data/anatomy/regions.ts` | the ~55 regions: id, code, roll-up `MuscleId` (or null), depth, he/en name | 3 |
| `src/data/anatomy/muscles.ts` | `MuscleDef` for ~40 muscles [ana §4.1]: attachments in segment frames, architecture, regions in (u, v), refs | 3 (P1 groups), 5 (rest) |
| `src/data/anatomy/workMaps.ts`, `sources.ts` | one `RegionalWorkMap` per exercise and variant [reg §4–§6], plus the typed source table [reg §10] | 3 |
| `docs/research/exercises-stretch.json` + `docs/research/cues/<id>.json` | 30 stretch and mobility items, merged into `exercises.generated.ts` by `scripts/build-exercises.mjs` (the v2 pipeline) | 4 |
| `src/data/stretchTemplates.ts` | T1, T2-A, T2-B, T3 and Quick 5 (he/en names, items, timings, `role`). They are seeded into the `routines` table whenever it is empty and the owner opens Stretching. They are never written into a program, so a program switch, "Delete all data" or a restore of an older backup leaves the owner with a working set. A bundled routine can be hidden, not deleted, so it does not come back by itself | 4 |

### 4.3 Dexie v3 (`src/core/db.ts`, append-only)

```ts
// v3: one block for areas b, c and d. No upgrade(): the new tables start empty; old tables are untouched.
this.version(3).stores({
  activities: 'id, startedAt, type, sessionId, &externalKey',
  heartRate: '[ownerId+segment], ownerId',
  routines: 'id',                         // stretch routines (phase 4 fills it; landed now so no later version bump)
})
```

- **`&externalKey` is unique, and IndexedDB does not index a row that lacks the key path.** So manual
  entries never collide. The rule is to omit the field, never to store `null` [reported; tested in §12.1].
- **The live activity is found by scan:** the newest `startedAt` with `endedAt == null`. The table is
  small, and IndexedDB cannot index `null`.
- **New fields need no index:** `Session.kind`, `metrics`, `effort`, `afterSessionId` and
  `WorkoutSet.side` / `startedAt` are filtered in JS.
- **"Delete all data"** clears `d.tables`, so it covers the new tables automatically [verified in code,
  act §1.5].

**3.2: Dexie v4 (D48, V3-WORKOUT-UX §3.17).**

```ts
this.version(4)
  .stores({ weekPlan: 'weekday', dayPlans: 'day' })
  .upgrade((tx) => migrateRoutineDaysToPlan({ routines: tx.table('routines'), weekPlan: tx.table('weekPlan'), meta: tx.table('meta') }, uid))
```

- `weekPlan` holds one `WeekPlanDay` per weekday: its items in order (`PlanItem`: a routine, an
  activity type with an optional label, and the position of the lifting workout).
- `dayPlans` holds one `DayPlan` per date with its own list (additions, swaps, skips).
- Lifting days stay in `Program.schedule`.
- The upgrade writes each routine's `days` into `weekPlan` and removes the field. It runs once,
  guarded by a `meta` flag.

### 4.4 Backup (`repo.ts`, `backupShape.ts`)

- **Format unchanged.** `format: 'forma-backup'`, and **`BACKUP_VERSION` stays 1**: `checkBackup`
  rejects `version > 1` [verified], so a bump would lock older builds out of the lifting data.
- **New optional arrays.** `data.activities?: Activity[]`, `data.heartRate?: HeartRateSeries[]` (kept by
  default; *owner*, decision 9) and `data.routines?: StretchRoutine[]`.
- **Validation (new):**
  - `activityOk`: id, type, `startedAt`, `durationSec`; `endedAt` a number or null; the optional
    numbers are numbers or null; segments are numeric triples.
  - `heartRateOk`: `ownerId` string, `segment`, `t0`, `stepSec`, and `bpm` a number array.
  - `routineOk`: id, `role`, and `exercises` passing the v2 slot check.
  - At most one live activity per file.
  - **Duplicate `externalKey`s** (a hand-edited or merged file): the row with the newest `updatedAt`
    is kept and the others are dropped and counted, because `bulkPut` on the unique `&externalKey` index
    would throw `ConstraintError` and abort the whole restore. Tested.
  - Sessions with a `kind` pass the v2 `sessionOk` unchanged.
- **Orphans** are counted in the import summary next to `droppedSets`:
  - an `Activity.sessionId` that points nowhere is cleared, not dropped (the activity is real data on
    its own);
  - a heart-rate series whose owner is missing is dropped;
  - an orphan `Session.afterSessionId` is cleared.
- **Replace-all, as today.** Import clears `activities`, `heartRate` and `routines` too. So a backup
  made before v3 (no such keys) removes this phone's activities and heart rate, and the confirmation
  says so with counts (§10.1, row 16). Routines are seeded again the next time Stretching opens.
- **Device state that must follow the restore** (it is not in the file):
  - `meta` `import.hc` is reset: the changes token is cleared and `lastRunAt` is set to the newest
    `startedAt` of an imported activity in the file, minus 2 days (or cleared when there is none). The
    next import re-reads by time range from there, and `externalKey` dedupe skips what the file already
    holds. Without this, Garmin activities newer than the backup would never be imported again, because
    the token is past them.
  - Pending native watch files (`files/watch/<sid>.jsonl`, §7.4) whose session is not in the file are
    deleted, so a later drain cannot attach heart rate to a session that no longer exists.
- **v2 backups restore unchanged**: no activities, no heart rate, no routines, sessions without `kind`.
  Tested.
- **An older (v2.x) build restoring a v3 backup** restores the lifting data and ignores the new arrays.
  Programs, the rotation, presets, reminders and the editor are untouched, because routines are not in
  `program.workouts` (X10). It does show stretch sessions wrongly:
  - they appear in History as free workouts titled with the routine name, and their sets show as
    missing exercises, because v2's library has no stretch items (v2 skips missing exercises in its
    stats, so volume is unaffected);
  - v2's `trainedOn` counts any finished session, so a day with only a stretch session shows as
    trained in the week strip and suppresses that day's missed prompt.

  The phase 4 release notes say so: restore a v3 backup only into v3.
- `meta` is still not backed up (the import cursor and live-activity pauses are per device).

### 4.5 The "kind" checklist: every read path that assumed "a session is a lifting workout"

Each path gets a test. They all use one helper, `isLifting(session)` (`kind == null`), from
`@/core/kinds`.

**Programs are untouched (X10).** About 30 non-test files read `program.workouts` [verified, grep]:
rotation, schedule (`defaultWeekdays`, `presetDays`, `resolveDays`, `nextTrainingDay`, `trainedWorkout`),
`reminderPlan`, the Train page and its parts, the program list and both editors, the workout start
pickers (`workout/hooks`, `workout/data`), onboarding's `programChoice`, `settings/relocalize`,
Progress (`progress/data`), the exercise library (`exercises/data`, `LibraryPage`), focus mode's
controller, backup and the migrations. Because stretch routines never enter `program.workouts`, none of
them changes. Two contract tests guard this:
- seeding, editing and running routines leaves every `programs` row deep-equal to before;
- `ProgramWorkout` gains no field in v3 (a type-level test), so a routine cannot be stored as one.

**Session paths:**

| Path (today) | v3 rule |
|---|---|
| `repo.getActiveSession` / `startSession` | one live session of any kind. `startSession` gains `kind` and `routine`; a stretch session has `programId` and `workoutId` null. A live **activity** is separate and never blocks a workout |
| `repo.finishSession` (deletes a session with no ticked set) | unchanged: stretch holds are sets |
| `schedule.trainedOn` (V2-CONTRACTS §8: any finished session that started that day) | becomes `trainedOn(sessions, day, kind)`, phase 4 (§6.3). The week strip, the hero and the missed prompt keep using one rule, now per kind |
| `rotation.nextWorkout` / `train.ts` last finished | lifting sessions only. Stretch sessions have no `workoutId`, and an explicit `isLifting` filter guards it |
| `useTrain`: break note, last finished, week streak, starts | lifting only (the streak is decision 5) |
| `scheduleWeek`, `buildWeek`, `weekSessionCount`, `weekProgress` ("N/M workouts") | lifting only, plus day marks and a "+ n" clause for activities and stretch sessions (§6.3) |
| `missedWorkout` | lifting days only. Stretch slots and activities are never "missed" |
| `reminderPlan` | lifting days only. Stretch slots get no reminder in v3 |
| `energy.estimateSessionEnergy` | lifting: minus the minutes of a linked warm-up activity (§6.5); stretch sessions: their own rule (§9.3) |
| Progress summary, `WeeklyMuscleSets` (its session count and kcal), weekly hard sets, PRs, e1RM, PREVIOUS | lifting only. Stretch definitions have empty `primary` / `secondary` |
| `stats.ts` `setsPerMuscle` (line 367: `[GROUP_MAIN_MUSCLE[ex.group]]` when `primary` is empty) | `GROUP_MAIN_MUSCLE` becomes `Record<MuscleGroup, MuscleId \| null>` with `mobility: null`; a null main muscle counts as nothing. A test pins that a mobility item with empty `primary` adds no `undefined` key |
| `CustomExerciseSheet` (`RELATED: Record<MuscleGroup, MuscleId[]>`, the group picker) | `RELATED.mobility = []`. The `mobility` group is **not offered** for custom exercises in v3: it is reserved for the bundled stretch items, so a custom exercise always counts toward a muscle |
| Exercise library list and filters; the exercise picker | stretch items only under the "Stretching" chip (§10.4 row 45). The lifting workout editor's picker never offers them; the routine editor offers only them |
| History list and calendar; `progress/data` session colour | plate colour only for lifting; glyphs for stretch sessions and activities |
| Focus mode, native session bridge, watch `state` | lifting and stretch sessions, never activities |

---

## 5. Watch protocol extensions (compatible with v2)

### 5.1 Rules

- **Version and compatibility.** Messages still carry `p: 1`.
  - A side ignores message types and keys it does not know. v2 does this already [verified, gar §1]:
    `Session.mc` ignores a non-`state` `t` and unknown keys, and `WorkoutWatch.parse` returns `null` for
    an unknown `t` before it updates `watchHeardAt`.
  - **New keys are scoped to their message type.** For example, `st` in `rec` is not `st` in `state`.
- **Who owns what.** The phone owns the **workout** (sets, reps, loads, undo, pace). The watch owns the
  **recording** (create, lap, save, discard). The phone owns the **stored** heart-rate series; the watch
  keeps only unconfirmed samples.
- **Time.** Times stay relative to the phone clock (`ts`, and the anchor rule in §7.3). The watch's
  absolute clock is never used.
- **One message in flight on each side**, as in v2. Commands always go before queued heart-rate
  batches, but a press made while an `hr` batch is already in flight waits for that one transmit
  (`Link.mc`, `SEND_TIMEOUT_MS` 8 s at worst) [verified in code]. To keep that rare, the watch sends no
  `hr` batch for 2 s after any button press.
- **Values, not deltas.** A command that changes a value carries the new absolute value, because the
  phone drops a `cmd` equal to the previous one within 1.5 s (X16).

### 5.2 phone → watch `state`: new optional keys

| Key | Type | Phase | Meaning |
|---|---|---|---|
| `sid` | string | 2b | The session id (12 characters). It is in every non-idle state from a v3 phone, and **its presence tells the watch that the phone speaks v3** |
| `rec` | `1`? | 2b | Record this session on the watch. Absent or 0: do not record (heart rate may still stream) |
| `hs` | `0`? | 2b | Heart-rate streaming off (`watchHeartRate` off): the watch sends no `hr` and keeps no ring. Absent = on |
| `ak` | string? | 2b | Activity kind (X9). Absent = `strength` |
| `hg`, `hn` | number? | 2b | Heart-rate ack: segment `hg` of `sid` is stored up to offset `hn` (seconds) |
| `wkg` | number? | 2b | Numeric load in kg of the set `r` describes (for the lap field); absent for bodyweight |
| `ls`, `le` | string? | 2b | Idle states only, for 10 minutes after a workout ends. `ls` = the session that ended; `le` = `save` (finished) or `discard` (discarded, or deleted because nothing was ticked) |
| `au` | `1`? | 4 | Auto pace: count the hold down from `d`, the countdown from `rl`, and use the auto button map |
| `lr` | `'l' \| 'r'`? | 4 | Side of the set the screen is about |
| `cu` | number[]? | 4 | Sub-cue offsets inside the current hold, in seconds (PNF: `[5]`) |
| `pz` | `1`? | 4 | Paused: freeze `el` / `rl` at their sent values |
| `sw` | `1`? | 4 | This countdown is a side switch (same item next), which picks the countdown's words (D54: no longer the vibration) |
| `sk` | number? | 4 | Step key of the set the screen is about: `exerciseIndex × 100 + setIndex` |
| `rd` | number? | 3.2.0 | The rest display (D57): bit 1 the rest counts up, bit 2 the count shows the rest's length. Absent = 0, the time left alone |
| `wf` | number[]? | 3.2.0 | The watch fields (D56), codes in order: 1 time, 2 heart rate, 3 zone, 4 set, 5 exercise, 6 workout time, 7 kcal, 8 previous set, 9 sync dot. The watch keeps the last list; absent keeps it |

None of these collide with the v2 keys. The v2 keys are `t p ts ph ex sn sc en ec w r k d el rl nx sd
st wt rv` [verified, V2-CONTRACTS §7]. `WorkoutWatch.state()` (Java) and `toWatchState()` (JS) add the
same keys field for field. The existing mirror test is extended to cover them.

### 5.3 watch → phone: new message types (phase 2b)

| Message | When | Keys |
|---|---|---|
| `{t:'hr', p:1}` | every 5 s, only when nothing is in flight or queued, no button was pressed in the last 2 s, and the last `state` carried `sid` and no `hs: 0` | `sid`; `g` (segment, from 1); `o` (offset in s of the first sample); `h` (bpm array, 0 = none, at most 120); `e` (ms since segment start, at send); `kc?` (kcal so far); `dm?` (metres, runs) |
| `{t:'rec', p:1}` | on each recording change | `sid`; `g`; `st` ∈ `started` \| `saved` \| `discarded` \| `failed`; `sp?` / `ss?` (the sport / sub-sport used); `z?` (6 zone bounds from `UserProfile`); `partial?`; `err?`. With `saved`: `dur` (timer ms), `kc`, `ha`, `hm`, `laps` |

Any `hr` or `rec` also updates `watchHeardAt`, as `hello` does.

### 5.4 watch → phone: new `cmd` values (phase 4, sent only when the state has `au`)

| `c` | `v` | Meaning |
|---|---|---|
| `pause`, `resume` | — | START in auto pace |
| `hold` | the **new total** hold or countdown in seconds; the command also carries `sk` | UP: the watch adds 10 s to its own current target and sends the result, e.g. `{c:'hold', v:50, sk:304}`. Absolute and idempotent (X16): two quick presses send 50 then 60, so the 1.5 s dedupe can never drop one. The phone applies it only while the cursor is on the set `sk` names |
| `ae` | the `sk` it counted down | **auto end** of a hold. Sent when the watch's local countdown reaches 0 and no newer `state` arrived within 1.5 s |
| `as` | the `sk` | **auto start** after a countdown, under the same rule |

DOWN in auto pace sends the existing `finish` (in a hold) or `start` (in a countdown).

**Race safety.** The phone maps `ae` / `as` to `autoEnd` / `autoStart` with the set id that `sk` names,
not the current cursor's set. The reducer and the native mirror apply the command only if the cursor is
still on that set and in that phase. Whichever side advances first wins, and the other side's edge is a
no-op. Today `rv` is used only to drop duplicate commands within 1.5 s, not stale ones [verified,
str §9.2], which is why `sk` is needed.

### 5.5 Compatibility matrix

| Watch \ phone | v2 phone | v3 phone |
|---|---|---|
| **v2 watch** | v2 | The new keys are ignored. No `hr` or `rec` arrives, so there is no Garmin recording and no heart rate. Stretch sets show as timed sets counting up, with rests counting down. Settings shows "update the watch app to record" once |
| **v3 watch** | No `sid` arrives, so nothing is recorded and no `hr` is sent (which also spares the battery). No `au` arrives, so the manual button map applies. Exactly v2 behaviour | full v3 |

### 5.6 Watch app changes (`garmin/`)

- **Permissions.** Add `Fit`, `FitContributor`, `Sensor` and `UserProfile` [reported, gar §2.9].
  `Positioning` is not added: no runs in the Spotter watch app. A sideloaded app shows no prompt.
- **New `Recorder.mc`.** It holds the session lifecycle (§7.1), the sport fallback chain, laps, the FIT
  fields and the heart-rate ring buffer. It sits off the button path, and every call is guarded.
- **`resources/fit_contributions.xml`.** It sets the lap and session field labels, in English ASCII.
  Garmin Connect shows no developer field without these labels [reported]. It reads them from the app's
  Connect IQ Store record, so for a **sideloaded** app the fields reportedly stay in the FIT file but do
  not show in Connect (§7.2, decision 20) [reported]. The file is written either way: Spotter's own FIT
  import reads the fields.
- **FIT strings.** The session `:name` is `"Spotter"`. **No text field and no Hebrew ever goes into
  FIT**: a non-ASCII name was reported to crash with an error that try/catch cannot catch [reported].
- **Screens.** A red recording dot. Heart rate on the rest screen (*owner*). An exit confirmation when
  recording. In phase 4: auto-pace screens and the button map (§9.6).
- **`tools/check.mjs`.** New checks: the symbols compile for `epix2pro51mm`, no `stop()` call outside
  save and discard, and ASCII-only FIT strings.

---

## 6. Activities (area c)

### 6.1 Types and fields

Every type has these fields:
- date and start time (default: now minus the duration);
- **duration** (required);
- average and maximum heart rate;
- active kcal, typed (it overrides every estimate);
- session effort 0–10;
- notes;
- "Part of today's workout", offered while a lifting session is live or ended in the last 2 h.

| Field | run | treadmill | tennis | jump rope | other |
|---|---|---|---|---|---|
| distance (km / mi) | optional (needed for pace) | optional (from the display, or computed) | – | – | optional |
| pace / speed | any two of distance, time and pace fill the third | speed (km/h or mph, per entry) | – | – | – |
| incline %, segments (speed × incline × min) | – | optional ("+ segment") | – | – | – |
| variant | – | run / walk | **singles / doubles (required)** | – | – |
| mode, result, score | – | – | match / practice; won / lost / unfinished; score by sets (below) | – | – |
| rounds, total skips, work seconds, double-unders | – | – | – | optional | – |
| label, intensity | – | – | – | – | **label required**; light / moderate / vigorous |

- **Storage units** are canonical: seconds, metres, km/h, %, bpm, kcal. The display converts, as it does
  for kg and lb.
- **Pace** shows as `m:ss /km`.
- **Tennis duration** is court time.
- **Tennis score (3.2.0, D62).** The form takes the score by sets, not as free text: a row per set with
  my games and the opponent's, each picked on a keypad (0–7) in one tap, the keypad moving on to the
  other side by itself. A 7–6 set adds a "שובר שוויון" line for the loser's points (0–15), under the
  loser's games. "+ מערכה" adds a set (at most five) and, after level sets, "+ שובר שוויון מכריע" adds
  the deciding match tiebreak, where picking the loser's points fills the winner's 10 (11 after 9). ✕
  removes the last row. The score reads left to right, me first, as everywhere else. The score comes
  before the result, and the result follows the score (`suggestResult`: won or lost when every row is
  over and one side took more sets, otherwise unfinished) until the lifter picks one; a stored result
  counts as picked. The stored text is unchanged ("6-4 7-6(5) 10-8", `parseScore` / `formatScoreRows`
  in `core/tennisScore`) and is written only when a number changes, so a watch match or an old entry
  opened and saved keeps its text. A score the rows cannot hold ("6-4 2-1 ret.") opens as the text
  field; "הקלדה חופשית" switches to the text field at any time, and "לפי מערכות" back when it reads.
- **Jump rope:** rest between rounds counts as zero active kcal.
- **Other:** the last 5 labels used show up as chips [act §3.3].

### 6.2 Calories

**Active kcal everywhere**, the same convention `energy.ts` uses: `(MET − 1) × kg × h`.

**Sources, in priority order:**
1. typed by the lifter;
2. a device's active kcal;
3. a device's total made active (`total − kg × h`);
4. an estimate:
   - speed-based for running;
   - the ACSM grade term on the treadmill;
   - Keytel heart rate for continuous activities, when the profile has sex and birth year, there are at
     least 10 min of HR, and the average is ≥ 90 bpm;
   - the Compendium value by type.

For tennis and jump rope with heart rate, the estimate is the **mean of the MET and HR estimates**: wrist
HR is least accurate in racket sports [reported].

**Estimates are computed on read and never stored.** A corrected table therefore fixes old entries too.

**Bodyweight:** the day's logged value, else the latest, else 75 kg with the v2 prompt to log it.

**Compendium values used.** They come from the 2024 Adult Compendium, which covers ages 19–59 [act §4.2].
**Every row should be checked against the official PDF before phase 1 ships.** Each row in
`compendium.ts` carries `checked: boolean`. Decision 4 offers three ways: allow `pacompendium.com` in
the session's network settings; the owner downloads the 2024 Compendium PDF (or the pages for codes
02, 12 and 15) into the session or the repository; or ship with the unchecked rows marked
`checked: false`, whose estimates the calorie sheet labels "approximate". The release is not blocked
on this: §14 risk 2 puts the MET error at about 10 % at most, inside every band shown (±15–35 %).

| Use | Code: MET | Status |
|---|---|---|
| run, no speed | 12020 jogging general: 7.5 | [reported, official page extract] |
| run speed anchors (km/h → MET), interpolated; clamped to 7.32–17.70, with 7.5 as the floor. Each anchor is the code's mph × 1.609344 (the midpoint for a range), kept to 2 decimals as in [act §4.9] | 7.32 → 7.8 (12029), 8.21 → 8.5 (12030), 9.90 → 9.3 (12050), 11.27 → 11.0 (12070), 12.07 → 11.8 (12080), 12.87 → 12.0 (12090), 13.84 → 12.5 (12100), 14.48 → 13.0 (12110), 17.70 → 16.8 (12130) | 12029, 12030 and 12070 are third-party only; 12060 is conflicting, so not used |
| treadmill grade | ΔMET = 0.9 · v · grade / 3.5 (v in m/min, ACSM) | [reported] |
| treadmill walk | ACSM walking `VO2 = 0.1·v + 1.8·v·grade + 3.5` | from memory; must be checked |
| tennis | singles match 8.0 (15690); practice 6.8 (15675); doubles match 6.0 (15680); doubles light, or effort ≤ 3, 4.5 (15685) | [reported, official extract]; the doubles mapping is [design] |
| jump rope | double-unders 10.0 (15554); ≥ 120/min 12.3 (15550); 100–119/min or unknown 11.8 (15551); < 100/min 8.3 (15552) | [reported, official extract] |
| other | light 2.5, moderate 4.5, vigorous 7.0 | [design] |
| stretch session (§9.3) | 02101 stretching, mild: 2.3 | [reported]: search extract of pacompendium.com's conditioning page, this pass, 9 Dec 2026 (the page itself was blocked) |

**Keytel 2005**, without VO2max [act §4.7]:
- men: `−55.0969 + 0.6309·HR + 0.1988·kg + 0.2017·age`;
- women: `−20.4022 + 0.4472·HR − 0.1263·kg + 0.074·age`.

Both give kJ/min. Divide by 4.184 for kcal/min, then subtract `kg/60` per minute and floor at 0.

**Bands**, shown as "likely range":

| Method | Band |
|---|---|
| typed | none |
| device | none ("Garmin's estimate") |
| run speed | ±15 % |
| treadmill grade, or walking | ±20 % |
| Keytel | ±25 % |
| tennis or jump rope | ±30 % |
| other, or a run with no speed and no HR | ±35 % |

**Test fixtures** (80 kg man, age 35; [act §4.9]). MET is compared within ±0.05 and kcal within ±3
(the run: 10.256 with the anchors above, 555.4 kcal; with anchors rounded to one decimal it would be
10.23):

| Entry | Result |
|---|---|
| Run 8.0 km in 45:00 | MET 10.26, ≈ 555 kcal (470–640) |
| The same run with HR 150 and no distance | Keytel ≈ 610 |
| Treadmill 30 min at 10 km/h, 2 % | MET 10.29, ≈ 370 |
| Tennis singles, 60 min | 560 |
| Tennis doubles, 90 min | 600 |
| Jump rope, 10 × 1 min with 1,100 skips | ≈ 145 |

Each entry has a "how this was estimated" sheet, as the lifting `EnergySheet` does today. It shows every
available estimate side by side, so a 30 % gap from Garmin is visible.

### 6.3 Schedule, rotation and counts

| Question | Rule |
|---|---|
| Does an activity move A/B? | No |
| Tennis on a planned lifting day | The day stays `today`, and becomes `missed` tomorrow if nothing was lifted. The strip shows an activity mark. The missed prompt reads "Tennis on Tuesday · A is still waiting" |
| A rest day with tennis | Stays `rest`, with the mark |
| "N/M workouts this week", break note, progression | Lifting only, followed by "· + 2 activities (2 h 10 min)" |
| Week streak | Lifting only (*owner*) |
| Rest-day screen | Gains "Log an activity" |
| Code, **phase 1** | `scheduleWeek` and `buildWeek` take an optional `activities` argument and return `activities: ActivityRef[]` per day. `DayState`, `weekProgress` and `missedWorkout` are unchanged in phase 1, because activities are not sessions and `trainedOn` never sees them |
| Code, **phase 4** (stretch sessions exist from here) | V2-CONTRACTS §8 defines one rule, `trainedOn` = any finished session that started that day, for the week strip, the hero and the missed prompt. It becomes **`trainedOn(sessions, day, kind)`**, still one rule for all three, applied per kind: the lifting `DayState` uses `kind = 'lifting'`. `missedWorkout` and `weekProgress` count lifting days only and never look at stretch slots. `ScheduleDay` gains `stretch?: { routineIds: ID[]; done: boolean }` from the routines' `days`, drawn as a small mobility mark. A stretch session adds to the "+ n" clause. V2-CONTRACTS §8 gets a v3 note when phase 4 lands |
| Stretch slots and lifting days | **Separate.** Each routine's `days` is its own slot, so a mobility session can sit on a lifting day or a rest day without replacing the lifting plan (`WeekdayPlan` holds one lifting workout id per day and is unchanged). A stretch slot is done by any finished stretch session that day and is never "missed" |

The activity help sheet carries one line about concurrent training: "Running and lifting on the same day
is fine; a few hours apart is slightly better for power." Its source is the Schumann 2022 meta-analysis
[reported]. There is no warning and no rescheduling.

### 6.4 Weekly load

There are three numbers:
1. **Minutes by kind:** lifting, mobility, running, racket, conditioning and other. Always shown.
2. **Active kcal:** lifting plus activities. Always shown.
3. **Session-RPE load** = effort × minutes (Foster). Shown only for a week where **≥ 80 % of minutes
   carry an effort rating**. Missing ratings are never imputed. Imported activities arrive unrated, so
   from phase 2a each import offers the one-tap effort chip (§7.5); without it, the 80 % gate would hide
   the load in most weeks.

The week is compared with "your 4-week average", without a risk label: the ACWR evidence is contested,
Impellizzeri 2020 [reported].

### 6.5 Live activity, warm-ups and double counting

- **"Start activity"** shows a phone stopwatch with pause and resume.
  - `startedAt` and the pause intervals are kept in Dexie and `meta`, so a killed app resumes with the
    right elapsed time.
  - No foreground service.
  - "End" opens the log form, prefilled.
  - A live activity running past its type's `maxMin` asks "Still going?" (run 360, treadmill 180,
    tennis 300, jump rope 90, other 360 min).
- **"Add cardio"**, in the live lifting workout's menu, creates an `Activity` with `sessionId` set.
  - It is folded into that session in History.
  - Its minutes inside the session are **removed from the lifting energy estimate**.
  - A linked session that is deleted asks whether to delete the warm-up too. "Keep" is the default, and
    undo restores both.
- **A live lifting session and a live activity may coexist on the phone.** The watch records only one
  Garmin session at a time.
- **The other edge cases in [act §11] are binding:**
  - midnight belongs to the start day;
  - unit toggles;
  - soft range warnings that never block (speed bounds, HR 30–230, average above maximum, cadence above
    300);
  - an entry under 1 min is rejected;
  - an unknown type is shown as "other" and survives a round trip;
  - moving a session moves its linked activities.

---

## 7. Garmin (area b)

### 7.1 Recording lifecycle (watch, `Recorder.mc`)

The watch records in two cases. A **phone session** is driven by the phone's states (the table below).
From 3.1.0 a **tennis match** started and scored on the watch is driven by `TennisRun` through the same
Recorder, with the match id as its `sid` and each part as a segment `g` (§7.10). One recording runs at a
time: starting a match first saves a phone session's recording (what was recorded is kept), and while
a match records, a phone state with `rec: 1` gets `rec failed` with `err: "busy"` once per `sid` and
changes no recording, segment or sensor. The rows below are the phone-session case.

| Event | Action |
|---|---|
| A `state` with `sid`, `rec: 1`, an active phase, and no recording for that `sid` | `Sensor.setEnabledSensors([HR])`, then `createSession` with the sport for `ak` and the fallback chain (sport, sub) → (sport, generic) → (training, generic) → generic, each attempt in try/catch. Then `start()`, create the fields, and send `rec started`. If every attempt fails: send `rec failed` and keep streaming HR from `Sensor` |
| A set starts (ready / rest → working), not the first set | Write the closing lap's fields, then `addLap()`. A lap is one set plus the rest after it. Use the watch's own optimistic START, so the lap is on time |
| Idle state with `ls` = the session and `le: save` / `discard` | Write the session fields, `stop()`, then `save()` / `discard()`, then send `rec`. A save sends the summary |
| Another `sid` arrives, or idle without `ls`, while recording | Save; the data is kept |
| `AppBase.onStop()` while recording (edge swipe, glance, wrist-off, passcode, Exit) | Save the partial activity and send `rec saved partial` on a best-effort basis. Reopening the app mid-workout starts segment g + 1. The done view says "Saved in 2 parts". Connect IQ cannot continue a recording session after the app exits, so the parts stay separate activities in Garmin Connect; from 3.2.0 the screen comes back at once from the kept state (D58) |
| Rests, phone "pause", overtime | **Never `stop()`**. About 1 min stopped closes the app on Epix / fēnix 7, bug CIQQA-981 [reported] |

**Sport map** [gar §2.4]; FIT values [verified], each pair accepted only after a [device] check:

| Kind | Sport / sub-sport (FIT) | Fallback |
|---|---|---|
| strength | `training` 10 / `strength_training` 20 | — |
| stretch | `training` 10 / `flexibility_training` 19 | `yoga` 43 |
| treadmill | `running` 1 / `treadmill` 1 | `indoor_running` 45 |
| jump rope | `jump_rope` 84 | `training` / `cardio_training` 26 |
| tennis | `tennis` 8 / generic 0 | `generic` 0 (a match kept on the watch) |
| other | `training` / `cardio_training` 26 | — |

The Spotter watch app records the rows for strength and stretch (phone sessions) and, from 3.1.0,
tennis (a match kept on the watch, §7.10). The other rows are needed for imports and for phase 6.

### 7.2 FIT content (ids frozen once shipped)

| Id | Message | Name | Type | Value |
|---|---|---|---|---|
| 1 | lap | `exercise` | UINT8 | exercise number `en` |
| 2 | lap | `set` | UINT8 | set number `sn` |
| 3 | lap | `reps` | UINT16 | the final reps `r` |
| 4 | lap | `load` | FLOAT32, unit kg | `wkg`; nothing is written for bodyweight |
| 5 | lap | `seconds` | UINT16 | held time `d`, for timed sets |
| 10 | session | `sets` | UINT16 | sets in the session |
| 11 | session | `reps` | UINT16 | reps in the session |
| 12 | session | `volume` | UINT32, kg | volume in the session |

A tennis match adds lap ids 20–23 and session ids 30–36 (§7.10). `garmin/tools/check.mjs`
(`FROZEN_FIT_FIELDS`) fails when the ids in `Recorder.mc` differ from the frozen list.

Not written: string fields, `:nativeNum` (until confirmed on the device), and record-level fields.
Heart rate, calories and time are native.

**Garmin Connect shows:**
- a Strength Training activity with time, the HR chart, average and maximum HR, zones, calories and a
  lap table with each lap's time and heart rate;
- **the fields above (reps, load, seconds, sets, volume) only if Connect has the app's field labels.**
  Developers report that Connect takes them from the app's Connect IQ Store record, so a sideloaded
  app's fields stay in the FIT file but are not displayed; the reported fix is to upload the app to the
  Store as a private beta [reported: forum threads 299371 and 6793 below, seen as search extracts;
  forums.garmin.com and developer.garmin.com were blocked, so not verified]. Spotter's watch app is
  sideloaded (`GarminLink.STORE_LISTED = false`), and CI signs every build with a throwaway key
  [verified in code, `garmin-watch.yml`], which a Store app cannot use: a Store app's updates must be
  signed with the key it was first uploaded with [reported]. Spike step 2 (§7.7) checks this on the owner's account, and
  decision 20 chooses between (a) no Spotter fields in Connect, kept in the FIT file for Spotter's own
  FIT import, and (b) a private Store beta with a permanent developer key in the CI secrets (in the
  spirit of D18), installed through the Connect IQ Store or Garmin Express instead of USB;
- **no Sets tab and no muscle map** [reported, three sources];
- training load, intensity minutes and Body Battery effects, very likely [reported], to be confirmed in
  the spike.

### 7.3 Live stream and anchoring

- **Watch side.**
  - Every 4th tick of the 250 ms timer (about 1 Hz), read `currentHeartRate`: from
    `Activity.getActivityInfo()` while recording, else from `Sensor.getInfo()`.
  - The value goes into a `ByteArray` ring of 7,200 entries (2 h, 7.2 KB), **indexed by time, not by
    tick count** [gar §3.4]: index = `floor((System.getTimer() − segStartMs) / 1000)`. Connect IQ timer
    callbacks jitter and drift, so counting ticks would misplace samples against the phone's
    `anchor + (o + i) × 1000` and against per-set heart rate. A second with no tick is written as 0;
    a second with two ticks keeps the later reading.
  - Every 5 s, when the link is idle, send the unconfirmed samples, at most 120.
  - When a `state` arrives with `hn` more than 10 behind the sent pointer, rewind to `hn`.
  - `hr` batches never enter `Link`'s command queue, and none is sent within 2 s of a button press
    (§5.1).
  - With `hs: 0` in the last `state`, nothing is read or sent.
- **Phone side.**
  - The anchor per (sid, g) is `min(receivedAtMs − e)`; the least-delayed message wins.
  - Sample i of a batch sits at `anchor + (o + i) × 1000`. Merging is idempotent by offset.
  - `hn` rides on the next `state` the phone sends anyway. A received `hr` never triggers a `state` by
    itself.

### 7.4 Phone native and JS

- **Native.**
  - `WorkoutWatch.parse` gains `hr` and `rec`.
  - A new class, `WatchMetrics`:
    - anchors each (sid, g);
    - appends one JSON line per batch to `files/watch/<sid>.jsonl`;
    - keeps the latest `{bpm, kcal, at}` and `hn`;
    - emits a plugin event, `'metrics'`.
  - `WorkoutSession.stop(outcome)` remembers `ls` / `le`.
- **The plugin gains** `getWatchMetrics(sid)`, `ackWatchMetrics(sid, upToLine)`,
  `dropWatchMetrics(keepSids)` (after a backup restore, §4.4), `addListener('metrics')`,
  `setGarminRecording(on)` and `openWatchApp()` (§7.9).
  - A file outlives process death.
  - JS drains it on resume, on `'metrics'` (throttled), and after `stop`, because `rec saved` arrives
    after the workout has finished.
- **The ongoing notification** shows "♥ 128" natively.
- **JS: `@/core/heartRate`** holds pure helpers: `mergeBatches`, `anchor`, `stats(series, range)`,
  `zoneTime`, `setHeartRate(series, set)` (the set's peak and mean, and the drop 60 s into the rest) and
  `resample(samples, stepSec)`.
- **Storage.** One series per (owner, segment) at 1 Hz, about 12 KB per hour as JSON and about 3 MB a
  year. Charts downsample on the fly.
- **Set times.** Focus mode writes `WorkoutSet.startedAt`: the `logSet` effect gains `startedAt` =
  `phaseStartedAt`.
- **Zones** come from the watch (`z`). For imports, they come from the profile's maximum HR, else from
  `208 − 0.7 × age` (Tanaka) when the birth year is known, else there are none.

### 7.5 Health Connect import (phase 2a; main route for other Garmin activities)

**What Garmin Connect writes** [reported, Garmin support FAQ and press, mid-2025 onward; date-sensitive]:
- It is turned on in Garmin Connect's settings. It is one way only.
- **Android version: sources conflict.** Garmin's FAQ extracts and a 2025 Garmin forum post say
  **Android 14+**; a third-party guide says the Play Store Health Connect app on Android 13 and lower
  also works [reported; support.garmin.com and support.google.com were blocked, so not verified].
  Health Connect itself runs on Android 9+ as a Play Store app and is built into Android 14+ [verified,
  developer.android.com availability guide]. **The spec plans for Android 14+ only**: on 9–13, Garmin
  data in Health Connect is treated as probably unavailable, and the spike (§7.7 step 6) checks it on
  the owner's phone.
- After each watch sync, it writes the exercise session, heart rate, calories, distance and speed.
- On first enable, it backfills about 2 weeks.
- Garmin types with no Health Connect equivalent arrive as a generic workout.
- **The spacing of activity HR samples is unknown** [device]. The import does not assume one: it fills
  a gap between two readings up to 2.5 times the series' typical spacing (the lower median of its steps),
  at least 10 s and at most 60 s (`hrFillGapSec`), so a 1 s FIT series fills 10 s and a 15 s Health
  Connect series 38 s.

**The app side:**
- **Permissions (read only):** `READ_EXERCISE`, `READ_HEART_RATE`, `READ_TOTAL_CALORIES_BURNED`,
  `READ_ACTIVE_CALORIES_BURNED`, `READ_DISTANCE`, `READ_SPEED`, `READ_RESTING_HEART_RATE` (3.1.0, the
  resting value of the day nearest the session, within 7 days, stored as `metrics.hrRest`), and optionally
  `READ_HEALTH_DATA_HISTORY` (otherwise only the last 30 days are readable).
  - No background permission and no route permission.
  - The manifest adds a rationale activity (`ACTION_SHOW_PERMISSIONS_RATIONALE`), an `activity-alias`
    for `VIEW_PERMISSION_USAGE`, and `<queries>` for `com.google.android.apps.healthdata` [verified,
    developer.android.com].
  - Whether the permission screen opens for a sideloaded build is [device].
- **Plugin:** a small, read-only **Kotlin plugin of our own** (`HealthConnectPlugin`), using
  `androidx.health.connect:connect-client` **1.1.0** stable [verified].
  - It declares only these permissions.
  - The app module gains the Kotlin Android plugin; it is Java-only today.
  - Fallback: `@capgo/capacitor-health` **8.14.1**. Its 9.x needs Capacitor 9 (9.0.0 came out 30 Nov
    2026; the app pins 8.3.7) [verified, npm]. Its manifest declares many permissions.
- **`minSdk` goes from 24 to 26** (*owner*). The alternative is the 1.2.0 alpha client.
- **Flow:**
  - On open and resume, at most once per 15 min, read the `ExerciseSessionRecord`s since the cursor,
    filtered to the data origin `com.garmin.android.apps.connectmobile`.
  - Then read the `HeartRateRecord` samples in each record's range, and aggregate total and active
    calories and distance.
  - The changes token is kept in `meta` (`import.hc`).
  - **An expired or rejected token** (Health Connect expires unused tokens; the exact period is
    [reported]) falls back to a time-range read from `lastRunAt − 2 days`, then takes a fresh token.
    `externalKey` dedupe makes the overlap harmless.
  - **`DeletionChange`** entries from `getChanges` are matched by `hc:<recordId>`. A matching activity
    is never deleted silently: History shows "Removed in Garmin Connect. Remove here too?" with Remove /
    Keep. Keep clears its `externalKey` link (the activity becomes a manual copy).
- **Mapping (X2):**

  | Health Connect type | Becomes |
  |---|---|
  | `RUNNING` 56 | run |
  | `RUNNING_TREADMILL` 57 | treadmill (run) |
  | `TENNIS` 76 | tennis. Asks "singles or doubles?" once and remembers the answer as the default |
  | `OTHER_WORKOUT` 0, `HIGH_INTENSITY_INTERVAL_TRAINING` 36 | offered with a type picker (jump rope arrives here: Health Connect has no jump-rope type) |
  | `STRETCHING` 71, `YOGA` 83 | offered as `other` with a label |
  | `WALKING` 79 | not imported unless the owner opts in |
  | `STRENGTH_TRAINING` 70 | heart-rate and calorie backfill only (X14) |

- **Dedupe (one module, `@/core/importDedupe`), in this order:**
  1. a unique `externalKey` (`hc:<metadata.id>`, `fit:<hash>:<start>`);
  2. **skip** a record that overlaps ≥ 50 % of a Spotter session whose `metrics.garmin.recorded` is set
     (that is Spotter's own recording coming back);
  3. **imported vs imported:** an existing imported activity of the same family that overlaps the new
     record by ≥ 80 % (of the shorter one) is the same Garmin activity. This covers one activity seen
     once through Health Connect and once from a FIT file, and an activity that returns from Health
     Connect under a new `metadata.id` after an edit or re-sync in Garmin Connect. The two merge into
     one row. FIT fields replace Health Connect fields, because FIT is richer (laps, sub-sport, native
     sets); otherwise the newer record's fields win. The lifter's own fields (effort, notes, tennis
     result, variant) are always kept. The row keeps its first `externalKey`, and the other key goes
     into `importKeys` (not indexed), which rules 1 and 3 and the `DeletionChange` match also read;
  4. a **soft match** with a manual activity: same family, |Δstart| ≤ 10 min and |Δduration| ≤ 15 %.
     It is offered as "Merge with the manual log?", which keeps the lifter's effort, notes, tennis result
     and typed treadmill distance, and takes the device's time, heart rate and kcal.
- **Backfill (X17):** Garmin-origin heart rate that overlaps a Spotter session is stored as that
  session's **segment 0** (source `health-connect` or `fit`). Stats and charts use the watch segments
  first and take segment 0 only for seconds the watch segments lack. It never overwrites a watch
  segment, and a later reopen of the watch app still starts at the next watch segment.
- **Mode:** `healthConnectImport = { enabled, auto }`. Types listed in `auto` are added at once; any
  other type is shown in History as a review card with "Add" / "Dismiss". Recommended `auto`: run,
  treadmill and tennis (decision 11).
- **Effort for imports.** An imported activity has no effort rating. After any import, the History card
  and Train show a non-blocking, one-tap 0–10 chip ("How hard was Tuesday's tennis?"), offered for 7
  days and then dropped. Unrated imports stay in the "some of this week has no rating" line (§6.4).

### 7.6 FIT import (phase 2a; second route)

- **Where files come from, honestly.** This route is weaker than Health Connect:
  - the Garmin Connect Android app has no FIT export [reported, Garmin forum threads];
  - Garmin Connect web's "Export Original" downloads a **.zip** that holds the .fit [reported, Strava
    and TrainingPeaks help pages]. On the phone it needs the browser's desktop mode, or a computer;
  - the watch's `GARMIN/Activity/*.fit` is reachable over USB as an MTP device, which many Android
    phones cannot mount from a watch [reported]. A computer is the dependable path.
- **Files.** The owner picks a `.fit` **or a `.zip`**; the picker reuses `BackupFilePlugin`. A zip is
  unpacked inside the same lazy chunk (with a small inflate library, or the browser's
  `DecompressionStream` [device]), and every `.fit` inside it is imported.
- **Decoder.** `@garmin/fitsdk` **21.223.0**, lazy-loaded (1.5 MB unpacked) [verified]. Its licence
  limits it to the licensee's internal use (§15, D30), so it is bundled only in the APK's lazy chunk.
- **Mapping.** `session` → type, start, timer time, kcal, HR and distance; `record` → the series; `lap`.
  `set` messages are read but used only for X14 in v3.
- **Dedupe.** `externalKey = fit:<hash>:<start>`, plus the overlap, imported-vs-imported and
  soft-match rules of §7.5.

### 7.7 Device spike (in phase 1, gate for phase 2b; step 6 also informs 2a)

Use a minimal watch app with the phase 2b permissions, built and sideloaded the way Spotter is today.

1. **Sport pairs.** Try `training/strength_training`, `training/flexibility_training`, `tennis`,
   `running/treadmill` and `jump_rope`, and log which pairs throw.
2. **A 20-minute recording.** Laps at each set start and the §7.2 fields. Then check:
   - Garmin Connect, Android and web: the type, laps, HR, kcal and training load;
   - **with this sideloaded build, do the lap and session developer fields (reps, load, sets, volume)
     show in Connect Android and web?** The answer settles decision 20;
   - Health Connect: the type, the HR spacing and the kcal;
   - the FIT file itself, including the developer fields.
3. **Exit paths.** Menu Exit, edge swipe, glance, watch face, wrist-off, and 15 min idle (the reported
   Epix "auto exit when not moving" bug, CIQQA-3355).
4. **Streaming.** `hr` every 5 s for 60 min with the phone screen off. Measure the delivery rate, the
   latency (`e` against the receive time) and the battery cost with and without streaming.
5. **The pause bug.** `stop()` for 70 s, then `start()`: is CIQQA-981 still present on this firmware?
6. **Health Connect on this phone.** Which Android version the phone runs; whether Garmin Connect offers
   Health Connect sharing there; and, after one synced activity, whether it appears in Health Connect
   (type, HR spacing, kcal). This needs only the phone, so it can run on day one of phase 1.
7. **Opening the watch app from the phone.** Call the Connect IQ Mobile SDK's
   `ConnectIQ.openApplication` once: does the Epix show a "Launch Spotter?" prompt, and does accepting
   it open the app? Is the prompt shown again each time, and does it restart an app that is already
   open? [reported: forum threads below describe a prompt with "Just this once / Always / No" since
   CIQ 3.2, a restart when the app is open, and a black screen on some Edge devices; the method is not
   in the SDK's README, so not verified.]
8. **Alongside Garmin's Strength activity.** With Garmin's native Strength activity recording, can the
   Spotter watch app be opened at all, and if so, does it stream heart rate with `rec: 0` while the
   native activity keeps recording? This decides what option (d) of decision 16 gives. The expected
   answer is no: a native activity and a Connect IQ app do not run together [design inference], so
   under (d) heart rate and kcal arrive only after sync (backfill), with no live heart rate and no watch
   control of Spotter.

Results go into `docs/GARMIN.md`. If a sport pair is rejected, the §7.1 table changes before phase 2b.

### 7.8 Calories policy (X4) in screens

- **Headline:** the device value made active, labelled "Garmin (resting removed)" (*owner*,
  decision 17).
- **Live, in focus mode:** the latest `kc` from the `hr` stream, made active by the same rule (minus
  `kg / 60` per elapsed minute) and labelled by the same headline rule, sits in the top bar next to the
  heart chip and on the rest panel. It is hidden when no `kc` has arrived (recording off or failed, or
  a v2 watch). §10.2 rows 17–18.
- **Calorie sheet:** the raw Garmin total, Spotter's estimate and the method.
- **Sums** (Progress week, history rows) always add active to active.
- **Linked warm-ups (D73):** a warm-up linked to a workout and inside it counts once, as its own
  activity. The estimate leaves out its minutes (§6.5); a watch-recorded workout's Garmin number loses
  the same share of time in the week's sum.

### 7.9 Opening the watch app (phase 2b)

Recording and heart rate both depend on the Spotter watch app being open, and today nothing prompts it:
`openGarminApp` opens only Garmin Connect, or its Play listing, because the app is not in the Store
[verified in code, `GarminLink.openStore`].
- **With `openWatchApp` on** (default; decision 21), when a focus session starts with Garmin enabled and no `hello`
  has arrived within 20 s, the phone calls `ConnectIQ.openApplication` **once per session** [reported,
  §7.7 step 7]. If the spike shows that it restarts an open app or is unreliable, this call is dropped
  and only the chip below remains.
- **Always:** while no `hello` has arrived, focus mode shows a chip, "Open Spotter on the watch to
  record" (or "…to see heart rate" when recording is off), which disappears on the first message.

### 7.10 Tennis on the watch (3.1.0)

The owner can keep a match's score on the watch. Spotter's watch app then records the match itself and
sends the phone one summary when the match ends; the phone turns it into one tennis activity. The
decisions are D40 (the watch records), D41 (key map), D42 (summary and ack), D43 (format defaults) and
D44 (no live score). The key map, screens, summary layout, tests and the owner's device checks are in
`GARMIN.md` "Tennis on the watch (D40–D44)"; the native and JS interfaces are in V3-CONTRACTS §16.

- **On the watch.**
  - Idle START (not a tap) opens setup: who serves first, START for the format. Choosing the server
    starts the match and its recording: sport Tennis (generic when the watch refuses it), named
    "Spotter Tennis", one lap per set. When the recording cannot start, the watch says so and the
    match can still be scored ("Score anyway").
  - The engine is `Tennis.mc` (pure): the state is 31 Numbers, the log holds codes 0 (point to me),
    1 (point to the opponent) and 2 (server switch). After a 7-6 tiebreak set, the player who served
    first in the tiebreak receives first in the next set; a match tiebreak is served by the next server
    in turn; ends change after the odd games of a set (90 s rest, none after a set's first game) and at
    a set end when that set's game total is odd; every set end that does not end the match has a
    120 s break; nothing follows the deciding set. Score text: owner first, ASCII hyphens, "7-6(5)",
    a match tiebreak as "10-8", an unfinished set as it stood.
  - **Parts.** An app exit, a lock or a crash ends a part; the next start shows RESTORE ("continue",
    "end and save", "delete"); 3.2.0 (D58): after less than 10 minutes away, when the match can
    continue, it goes straight back to PLAY as "continue" does. "Continue" starts part `g + 1` and
    revision `v + 1`. At most 8 parts,
    each at most 12 h, the match at most 7 days. "End and save" from RESTORE ends the match at its
    last stored time (`tnLive`), not at the save: hours may pass, and the phone matches Garmin records
    to the match by its span.
  - While a match is open, a phone workout's state updates Session underneath but does not take the
    screen or buzz.
- **The summary and its ack.** `{t:"tennis", p:1, m:"tw<epoch s>", v, st:"end", a, b, du, f, g, r,
  pw, pl, pn, ps, pz, kc, ha, hm}` plus `ws` / `t0`. The watch keeps it in `tnPend` (up to 10,
  across restarts) and resends it in rounds until a phone state carries `tk:[mid, v, hg, hn]` with
  `v` ≥ the sent one. The match's heart rate streams as `hr` with `sid = mid` and is acknowledged only
  through `tk`'s `hg` / `hn`. `st:"live"` is never sent. While tennis is on the screen every other
  watch message carries `tn:1`, so the phone keeps its own rest-end alert for a phone workout.
- **Phone native (`TennisStore.java`).** `WorkoutWatch.parse` checks the summary (the bounds of
  `parseSummary` in `src/core/tennisScore.ts`). The store keeps the newest revision per match in
  `files/tennis/<mid>.json`, `GarminLink` acknowledges it with `tk` for 10 minutes, and JS hears the
  event `'tennis'`. A malformed body with a valid `m` and `v` is kept for diagnostics and acknowledged
  to the watch, but never replaces a good revision JS has not taken. After JS acknowledges a match, a
  tombstone answers its resends. Caps: malformed summaries 7 days or 10, all summaries 60 days or 50,
  a match's heart-rate files 7 days.
- **Phone JS: the upsert** (`tennisWatchSyncer.ts`, `tennisWatchMatch.ts`). It runs on app start, on
  resume and on `'tennis'`, inside the import turn. For each listed summary:
  - Step 1: deleted (`watch:<mid>` dismissed, or the parts inside a dismissed `wspan:` span) →
    acknowledged and dropped.
  - Steps 2–3: the activity with id = `mid`, else the one holding the key `watch:<mid>` → a newer
    revision replaces the watch's fields.
  - Step 4: imported tennis or generic activities with ≥ 50 % of their own span inside the match's
    parts → the watch's fields go into the one with the most overlap (its id stays, `watch:<mid>` joins
    its keys); each other one is absorbed (keys and heart rate join, the row goes) unless the lifter
    rated, noted or named it.
  - Step 5: a hand-logged or live phone-timer tennis entry over the match does not stop it: the match
    is added next to it, and the entry is never changed.
  - Step 6: otherwise a new activity with id = `mid` and `source: 'watch'`.

  Then JS acknowledges with the `v` native listed (only when the summary's own `v` is that one) and
  drains the match's heart rate. A summary that native flagged `bad`, that fails `parseSummary`, or
  whose id differs from the listed one is never acknowledged. The watch owns score, result, sets,
  points, format, parts, times, duration and the device summary; the lifter owns notes, effort,
  intensity, variant, mode and label. In the form, a watch match's time, duration, heart rate and kcal
  are read-only (as for an import); an edit keeps sets, points, format and `watch`, and a retyped score
  hides the per-set rows.
- **Schema** (`Activity.tennis`, additive, no Dexie version change): `sets` (rows `[games me, games
  opp, tiebreak me, tiebreak opp, kind]`, kind 0 games, 1 7-6 tiebreak, 2 match tiebreak, 3
  unfinished), `format`, `points`, `watch {mid, v, from: 'summary' | 'fit', parts, pauses?, log?, n?}`
  and `watchPending`. A backup row with malformed tennis detail fields (or a `result` other than won,
  lost or unfinished) keeps the activity without them and counts them (`droppedTennisFields`).
- **Heart rate.** The lines of a `tw…` id go to the activity with that id or key. With no activity yet
  they wait unacknowledged for up to 3 days. `dropWatchMetrics` after a restore keeps every `tw…` id.
- **Dedupe with Health Connect and FIT** (`importDedupe.ts`; adds to the rules of §7.5). Order: 1 (with
  the redirect) → the FIT of a match → 2w → the dismissed span → 2 → 3 → live → 4.
  - Rule 1 redirect: a refreshed known key on a watch match backfills it instead of merging, so a
    re-read never replaces the watch's moving time or device summary.
  - The FIT of a match (Spotter's match fields): `match_id` gives the `mid`. The activity with that id or
    key is backfilled. With none, and `watch:<mid>` not dismissed, the activity is made from the FIT
    fields (`watch-fit`, `watch.from: 'fit'`), so the score survives a summary that never arrives. A
    FIT file of a later part updates a FIT-derived score (and adds its kcal and heart rate); an earlier
    part arriving late does not change it. A summary always replaces FIT-derived fields.
  - 2w: a tennis or generic record with ≥ 50 % of its own span inside a watch match's parts →
    `backfill-activity`. Its key and heart rate join the match, kcal only when the row has neither
    total nor active kcal. Score, times, duration, source and the lifter's fields are never touched.
  - The dismissed span: such a record mostly inside a deleted match (`wspan:<startSec>-<endSec>`, one
    per part) is skipped.
  - Rule 3 on a watch match backfills it (never `merge`).
  - A "Spotter Tennis" record that arrives before its summary is added with `tennis.watchPending` and
    the hint "כדי להוסיף את הניקוד, צריך לפתוח את ספוטר בשעון." The summary then merges into it (step 4).
  - Deleting a watch match, or a pending "Spotter Tennis" entry, dismisses `watch:<mid>` and its
    `wspan:` spans; undo removes them.
- **FIT developer fields** (`F_TN_*` in `Recorder.mc`; ids frozen with §7.2's):

  | Id | Message | Name | Type | Value |
  |---|---|---|---|---|
  | 20, 21 | lap | `games_me`, `games_opp` | UINT8 | games in the set |
  | 22, 23 | lap | `tb_me`, `tb_opp` | UINT8 | tiebreak points in the set |
  | 30, 31 | session | `sets_me`, `sets_opp` | UINT8 | sets won |
  | 32 | session | `result` | UINT8 | 0 unfinished, 1 won, 2 lost |
  | 33, 34 | session | `points_me`, `points_opp` | UINT16 | points won |
  | 35 | session | `match_id` | UINT32 | the epoch seconds in the match id |
  | 36 | session | `format` | UINT32 | `sets + 10·ad + 100·tb + 1000·mtb + 10000·dbl + 100000·first` |
- **Not in 3.1.0:** a live score on the phone (D44); a merge offer between a watch match and a
  hand-logged entry over it (a follow-up); a "waiting for the Garmin import" hint.

### 7.11 Rep counting and what Garmin gets (3.2.0, D71–D73)

**What Connect IQ allows** [verified in the SDK 9.2.0 docs unless marked]:
- No rep count of Garmin's own. `Activity.Info`, `ActivityRecording`, `ActivityMonitor` and
  `SensorHistory` have no reps or sets; Garmin's strength app keeps its counter to itself
  [reported: forums 225471, 280011].
- The raw accelerometer: `Sensor.registerSensorDataListener` (API 2.3.0) with `:accelerometer`
  `{:enabled, :sampleRate}` and `:period` (at most 4 s); one request per app at a time;
  `Sensor.getMaxSampleRate()`; samples in milli-g (25 Hz on recent watches [reported]).
- A recording is `ActivityRecording.Session`: start, stop, save, discard, `addLap`,
  `createField`. There is no call for a strength set, and `FitContributor` writes session, lap and
  record fields only. So a Connect IQ app cannot write FIT `set` messages (exercise, reps, weight,
  set timing), the data behind Garmin Connect's Sets tab, volume and muscle map [reported: forum
  225471].

**Rep counting (D71).** With **Count reps** on (Settings › Watch and controls › On the watch,
`watchRepCount`, default off), each set of a built-in exercise whose hands move carries `mv`, its
movement class (`src/data/repMotion.ts`: 1 press, 2 pull, 3 squat or hinge, 4 curl or extension, 5
raise, 6 fly). Leg machines, the pull-up, the hanging leg raise, holds and the lifter's own exercises
carry none and are not counted. In manual pace the phone sends the cursor set's `mv` (V3-CONTRACTS
§15.3), and `nn` carries the next one. On the watch (`RepSensor.mc`, `RepCount.mc`):
- the accelerometer runs only during a counted set: on when the set starts on the watch screen
  (within 3 s of its start), off at done, cancel, a timed set, the end and leaving the app; 25 samples
  a second (the watch's maximum if lower), delivered once a second;
- the count shows small on the set screen in place of the target: "80 ק״ג × 5/8", "11/15 חזרות" (the
  count alone without a target);
- at done the count is the `log` entry's `v`, and the phone logs it as the set's reps; the rest's
  UP / DOWN correct it as before. A count under a third of the target or over three times it is not
  sent, and the target stays.

The detector, its synthetic test sets and its accuracy are in D71 and GARMIN.md. Accuracy on real
lifts needs the owner's sets (device checks R1–R7).

**What Garmin gets (D72).** A Spotter recording is sport Training, sub-sport Strength training (10 /
20) [verified in code, `Recorder.mc`; Generic fallbacks]. Garmin computes the calories, heart-rate
zones, Training Effect, load and the Body Battery drain from the watch's heart rate as for any watch
activity [reported: forum 163835; device check R8]. Each set is a lap; Spotter's lap and session
fields (§7.2, ids unchanged) hold the per-set and total numbers, the lap's reps being the final logged
number. Connect shows them only for a Connect IQ Store app (decision 20). No new FIT field for the
automatic count.

**Phone-only activities (D73).** No path to Garmin exists for an activity logged only on the phone:
Garmin Connect does not read Health Connect, a hand-uploaded FIT from another app gets no training load
[reported: forums 433344, 277301], and Garmin's Connect developer API has no upload for a consumer app
[reported: DC Rainmaker, October 2026]. With the Garmin companion on, the live stopwatch and a new log
show one quiet line: "רק פעילות שמתחילים בשעון נספרת ב‑Garmin." / "Garmin counts only activities
started on the watch."

---

## 8. Anatomy and regional work (area a)

### 8.1 Renderer: muscle sheets on the existing skin [ana §3.3, §4]

- **Muscle definitions.** Each muscle is a `MuscleDef`:
  - origin, insertion and optional via (wrap) attachment polylines, in the rig's segment frames;
  - its architecture: parallel, fusiform, fan, unipennate, bipennate or multipennate, with pennation
    angles from architecture tables;
  - tendon fractions and a belly profile;
  - named sub-regions in (u, v);
  - the roll-up to the v2 `MuscleId`, the joints it crosses, and its authoring refs.

  Definitions are mirrored left and right.
- **The bake.** It runs once, when the figure is built.
  - Each skin vertex over a muscle gets (u, v): u across the muscle, v along the fibres.
  - Each vertex keeps its two strongest muscles in **new attributes with distinct names**: `aAnatId`
    vec2, `aAnatW` vec2 and `aAnatUV` vec4. Today's `aMusIdx` / `aMusW` vec4 (body.ts,
    mannequin-view.ts) stay as they are for clay mode, the v2 highlight fallback and focus mode
    [verified in code].
  - **The two slots are ordered by muscle id, not by strength**, so neighbouring vertices never swap
    slots and interpolation never blends one muscle's (u, v) with another's. Where two neighbouring
    vertices carry different muscle pairs, the fragment shader takes the slot with the larger
    interpolated weight.
  - The relief from the belly profile replaces today's hand-placed muscle patches; the bony-landmark
    patches stay.
- **Nothing new is skinned.** The figure stays one `SkinnedMesh` with 39,455 vertices, 75,864 triangles
  and 29 bones, drawn in one draw call [verified, ana §1.2]. All 44 clips deform exactly as today.
- **Shader.**
  - **Fibre lines** are iso-lines of the architecture pattern: `u` for parallel and fan, `u + k·v` for
    unipennate, `|u − c| + k·v` for bipennate, and a triangle wave over the raphes for multipennate.
    They are anti-aliased with `fwidth` and fade to the mean tone when closer than about 3 px.
  - Tendons are pale, and borders get grooves.
  - It needs `highp` in the fragment shader [device].
- **Work map.** It reads an **80 × 40 RGBA8 data texture** (the 80 × 32 work tiles, one row for the
  v2 groups and the clay fades, and seven rows of static per-muscle parameters, so the shader needs no
  per-muscle uniforms; ana.md): one 8 × 4 tile per muscle and side, with
  R = level, G = evidence, B = stabiliser and A = deep.
  - R (level) is ordinal and may be smoothed inside a tile. G, B and A are categories and must never be
    blended, so they are read with `texelFetch` (WebGL2), which does no filtering. R is read with
    `texture()` and linear filtering, with the per-tile coordinate **clamped to texel centres**
    (`[0.5, 7.5] / 8` across and `[0.5, 3.5] / 4` along, inside the tile), so a sample near u or v = 0
    or 1 never bleeds from the neighbouring muscle's tile.
  - Switching exercise rewrites about 10 KB, with no rebuild.
  - Today's `uPrim[22]` / `uSec[22]` arrays move into this texture, because uniform arrays would approach
    the WebGL2 minimums (256 vertex / 224 fragment vectors) [reported].
- **Per frame, on the CPU,** each muscle's length (origin → via → insertion) is measured from the solved
  pose. It is stored as `L/L_rest` and `dL/dt` in packed vec4 uniforms.
  - It drives an optional belly bulge of at most 6 mm, only for the biceps, triceps, deltoid, quadriceps
    and calves.
  - It drives the glow timing: the glow shows while *that* muscle shortens under load.
- **Deep muscles** are drawn only as a dashed outline with a faint fill, under a "deep" label: brachialis,
  vastus intermedius, biceps femoris short head, soleus, rhomboids, iliopsoas, internal oblique,
  pec minor and the rotator cuff.
- **Phase 5 (P2b): a scapula frame for the muscle layer only.** Upward rotation follows a published
  curve, McClure 2001 [reported]. Until it exists, the trapezius, serratus, rhomboids and pec minor show
  cited levels only, with no length-based timing. Skinning is not changed.
- **API.**
  - `DemoCanvas` and `PoseStill` gain `anatomy?: 'clay' | 'muscles' | 'work'` (default `'clay'`) and
    `workMap?: RegionalWorkMap`.
  - The still cache key includes the mode.
  - `DiagramSpec` `pose` gains an optional `mode`, so a cue diagram can show fibre direction.
- **Style.** The default is the illustrative "atlas" look: muscle red-brown, pale tendons and fibre lines.
  In the work map the anatomy is desaturated, with a single-hue ramp to the accent (`--accent`) in 4
  steps. Lightness carries the order, so it survives colour blindness. No rainbow (*owner*).

### 8.2 Data contract (`src/data/anatomy/workMap.ts`)

[reg §4], aligned with [ana §5.2]:

```ts
type WorkLevel = 0 | 1 | 2 | 3                // ordinal, RELATIVE within the exercise; never %MVIC
type Evidence = 'A' | 'B' | 'C' | 'D'         // X6
type Basis = 'hypertrophy' | 'acute-imaging' | 'hd-emg' | 'emg' | 'moment-arm' | 'length' | 'expert'
interface RegionWork {
  region: RegionId; work: 1 | 2 | 3
  along?: { proximal: WorkLevel; middle?: WorkLevel; distal: WorkLevel }   // only when sourced; max(along) === work
  mode?: 'dynamic' | 'isometric'
  peakAt?: 'lengthened' | 'mid' | 'shortened'
  evidence: Evidence; contested?: boolean; basis: Basis[]; sources: SourceKey[]
  side?: 'l' | 'r' | 'both'; note?: LocalizedText
}
interface RegionalWorkMap { exerciseId: string; variant: string; evidence: Evidence; regions: RegionWork[] }
```

**Level meanings:**
- **3:** the target, the muscle that limits the set. Counts as 1 set.
- **2:** a major synergist. Counts as 0.5 set.
- **1:** a minor synergist or isometric stabiliser. Drawn, never counted.

**Rendering rules:**
1. **Uniform unless sourced.** A muscle whose regions differ only on C or D evidence is drawn flat, at its
   maximum level. `showReasoningSplits` reveals those splits, hatched.
2. **Contested or limited evidence** gets a screen-space diagonal hatch, distinct from the fibre lines.
3. **The variant must match the clip.** Otherwise the group-level highlight is shown instead.
4. **Stabilisers** (level 1, isometric) are outline only.
5. **Exercises without a map** fall back to the v2 highlight: primary → 3 and secondary → 2 on all of a
   group's regions.

**Default variants** follow each exercise's `setup` text and clip [reg §6]. They are:
- the 45° back extension as a hip hinge;
- an upright leg-extension seat;
- calf raises with toes straight and knees nearly straight;
- the squat to parallel.

The owner may change these (*owner*). Other set-ups are separate entries keyed by `variant`.

### 8.3 What the map shows strongly in v3

These are the regional claims with moderate or strong support [reg §0]. Everything else is drawn at the
muscle level or flat.
- **Leg extension → rectus femoris.** The squat and the leg press barely train it; they train the vasti,
  gluteus maximus and adductor magnus. Grade A.
- **Incline press → clavicular pec**, flat press → sternocostal pec. Grade B, with the 30° vs 43° angle
  contested.
- **Overhead triceps extension → all heads more, the long head most.** Grade B, Maeo 2023.
- **Incline curl → proximal elbow flexors; preacher curl → distal.** Grade B, Kassiano 2025. The split
  between the biceps heads is C.
- **Seated leg curl → biarticular hamstrings** more than the lying curl. Grade B, Maeo 2021.
- **Straight-knee calf raise → gastrocnemius.** Grade B, Kinoshita 2023.
- **Hip abduction → gluteus medius / minimus and upper gluteus maximus.** Grade B; the regional result was
  seen only in a secondary summary.

Across the 44 exercises the row grades come to 2 A, 26 B, 11 weak and 5 reasoning only.

### 8.4 Derived lists and weekly volume (X5, X7)

- **`primary`** = the muscles with any region at level 3.
- **`secondary`** = the muscles at level 2.
- **Volume credit** = 1 / 0.5 / 0.

With `volumeFromWorkMap` **on**, these replace today's lists everywhere volume is counted. That includes
past weeks, because volume is computed on read.

The changes against today [reg §7]:
- **leg press:** glutes become secondary;
- **back squat:** hamstrings and abs leave secondary;
- **conventional deadlift:** hamstrings become secondary;
- **45° back extension:** lower back becomes secondary (isometric);
- **hip abduction:** glutes become primary;
- **decline bench, both lateral raises:** front delts leave secondary;
- **hip thrust:** quads and adductors leave secondary;
- **Bulgarian split squat:** hamstrings leave secondary;
- **both leg curls:** calves leave secondary;
- **pull-up:** abs leave secondary;
- **seated row:** lower back leaves secondary;
- **face pull:** side delts leave secondary;
- **ab crunch machine:** hip flexors leave secondary;
- **hanging leg raise:** lats leave secondary;
- **skull crusher:** forearms leave secondary;
- **Romanian deadlift:** upper back leaves secondary.

Eleven more changes, where the maps' A/B evidence or the X5 rule (an isometric stabiliser is level 1 and
does not count) decides; where only C/D evidence decided, the maps keep today's list (15 alignments,
`docs/v3-research/derived-lists.md`):
- **flat barbell bench press, push-up:** upper chest becomes secondary (as the dumbbell bench press already has it);
- **pec deck:** upper chest becomes secondary (both parts grew about equally in the 12-week trial);
- **45° back extension:** upper back leaves secondary;
- **standing overhead press, dip, push-up:** abs leave secondary (isometric, as in the pull-up);
- **plank:** front delts, glutes and quads leave secondary (isometric stabilisers);
- **lat pulldown:** traps become secondary (as in the pull-up).

The derived lists therefore differ from today's by more than the first 21 changes; the contract test pins the full
set (`ALL_CHANGES` = the 21 above + `ADDITIONAL_CHANGES`).

A contract test pins this list. The switch's explainer sheet shows it to the owner before any number
moves.

### 8.5 Honesty rules

| Claim | Source | Shown as |
|---|---|---|
| **Anatomy:** where a muscle is, its attachments, its fibre direction | atlases (Gray's 1918, public domain in the US [reported]), BodyParts3D renders (reference only), architecture tables | Muscles mode, and always under the work map |
| **Mechanics:** muscle length and shortening in this clip | **computed** from the rig each frame | glow timing; the dev overlay; tests. Never shown as a number |
| **Physiology:** how much each region works | **cited** in the work map, with its grade | heat levels, hatching, the legend "Relative effort in this exercise, not EMG", and sources under the viewer |

Computed and cited values are never blended into one number. Sub-region borders are never sharper than
the data.

### 8.6 Performance budgets (owner's phone, DPR 1.6) [ana §4.8]

| Budget | Target |
|---|---|
| Draw calls for the figure | unchanged: 1 |
| Frame time while playing | ≤ +1.5 ms against clay |
| Shader compile | ≤ 150 ms |
| Bake | ≤ 200 ms, else move it to a build-time binary (~0.3–0.4 MB) |
| GPU memory | ≤ +1.5 MB |
| Lazy 3D chunk | ≤ +40 KB gzipped |
| Runtime assets | none |
| Uniforms | well under 256 vertex / 224 fragment vectors |

### 8.7 Acceptance criteria (P1 in phase 3; the same criteria for every muscle in phase 5)

1. Pec major (3 parts), deltoid (3), triceps (3 heads) and quadriceps (RF, VL, VM; VI as a deep outline)
   are baked on both sides. Outlines are within about 1 cm of the reference at the bind pose, and u, v
   are valid everywhere.
2. The fibre-direction check points are within ±15° of the reference fixture. The pec fan converges to
   the humerus, and the deltoid and rectus femoris feather patterns are visible at the three-quarter
   close-up.
3. Fibre lines are continuous across the torso / arm seam (offset under one line width) at the bind pose
   and at the bottom of the bench press.
4. Contact sheets of the 44 clips × front / side / three-quarter in `muscles` mode show no artefact that
   clay mode lacks. The bulge is ≤ 6 mm, and the existing contact tests pass.
5. Flat and incline bench differ only as the cited data says, with hatching where the evidence is
   contested. Legends and badges are in he and en. The 4 levels stay distinguishable under a deuteranopia
   simulation.
6. The §8.6 budgets are met on the owner's phone [device].
7. Size budgets are met.
8. **Mechanics checks:**
   - The computed triceps long-head length is longer in the overhead extension clip than in the
     pushdown clip.
   - **Rectus femoris excursion.** Its concentric ΔL / L_rest in the leg-extension clip is at least
     about 2× the squat's, and |ΔL / L_rest| through the squat stays small (under 5 %). This tests the
     §8.3 claim directly: the rectus femoris shortens through the leg extension, while in the squat the
     hip and knee changes cancel. (An earlier draft compared lengths "at an equal knee angle" with the
     wrong sign: at an equal knee angle the length depends only on hip flexion, which shortens the
     muscle. The leg-extension seat reclines 15°, about 75° of hip flexion, `leg-extension.ts`
     `recline: 15`; the squat's bottom has thighs below parallel plus forward trunk pitch, well over
     90°, `barbell-back-squat.ts`. A correct rig gives a **longer** rectus femoris in the leg extension
     at an equal knee angle.)
   - Every level-3 region in the P1 clips shortens in the concentric phase, or is marked isometric.
     Each failure is explained.
9. A cue still renders and caches in each mode.
10. The owner watches a screen recording on the phone and decides go / no-go on the style, and on whether
    the volumetric P3 showcase is wanted.

### 8.8 Clip-accuracy audit (only if decision 28 is "yes"; phase 5)

The owner asked for "perfect animations" with maximal biomechanical accuracy. The muscle layer
(§8.1–§8.7) does not move a single joint, and a muscle layer makes motion errors more visible: a
deltoid glowing on a lateral raise whose arm path is wrong, or a trapezius drawn over a shoulder blade
that does not rotate. Today `rig/validate.ts` (run by `validate.test.ts` for every clip, 48 samples per
loop) checks physical consistency: reach, joint limits, contacts, floor, flips and knee tracking
[verified in code]. It does not check that a clip's range of motion matches the exercise.

- **Audit.** For each of the 44 clips, a table of its key joints with a cited range: for example
  shoulder abduction in the lateral raise, elbow flexion in curls, hip and knee flexion and trunk pitch
  at the squat's and deadlift's bottom, scapular retraction in rows and face pulls, and shoulder
  flexion with upward rotation overhead. Sources: the exercise's own setup text, the regional-work
  sources [reg], and published kinematics for the main lifts, each tagged [verified] or [reported] as
  elsewhere.
- **Enforced in the existing tests.** `validate.ts` gains a `rom` check: each clip declares its
  expected ranges (`clip.expect?: { joint, min, max, at: 'start' | 'end' | 'range' }[]`), and
  `validate.test.ts` fails when the solved pose leaves them by more than 5°. Bar or handle paths get the
  same treatment where the clip has a prop (for example, a near-vertical bar path in the squat and the
  deadlift, within 5 cm of mid-foot).
- **Fixes.** Clips that fail are corrected, with the contact sheets (§12.4) re-reviewed.
- **Optional: skinned shoulder-blade motion.** Today the scapula is not a bone (29 bones, §8.1). Adding
  a scapula bone driven by the McClure 2001 curve, with re-weighting of the upper back and shoulder,
  would move the skin, not only the muscle layer. It touches every clip and the bind pose, so it is a
  separate yes / no inside decision 28.
- **Effort.** The audit table and `rom` tests: 3–4 dev-days; clip fixes: 2–6, depending on how many
  fail; skinned shoulder-blade motion: 5–8 [design estimates].

If decision 28 is "no", clip motion is unchanged in v3, and §1 and §14 risk 14 say so.

---

## 9. Stretching (area d)

> **Lane note (W2, 9 December 2026):** STRETCH part 1 is built early by a parallel lane. Read
> `docs/v3-requests/stretch.md` before you start any stretching work.

### 9.1 Evidence rules for content and copy [str §2]

- **Holds.**
  - Static holds default to **30 s**; priority targets get 45 s, or 2 PNF cycles.
  - A PNF cycle is a **5 s gentle push** (about 20–30 % effort) → relax and breathe out → a **25 s**
    deeper stretch.
  - Intensity is "a clear stretch, about 6–7/10, never pain".
- **Before activity.**
  - Static holds before tennis are capped at **30 s** and are always followed by dynamic items.
  - **No static stretching before lifting.** As a habit it had a small strength cost, ES −0.43
    (Thomas 2023) [reported].
- **Copy** says "range of motion and how your body feels". It never says "prevents injury" or "speeds
  recovery". Afonso 2021 found no recovery effect, and Lauersen 2014 no reduction in injuries.
- **Shoulder.**
  - The cross-body stretch is the default for both arms, with extra sets for the dominant arm.
  - The **modified sleeper is opt-in and off by default**: pain-free only, and never offered when there
    is a history of instability.
  - The pec stretch stays at low abduction (45–60°).
- **Hips.** Absolute hip internal rotation is checked on both sides; there is no "lead hip" rule
  (Ellenbecker 2007; Moreno-Pérez 2016).

### 9.2 Templates

Timings come from the research script [str §5]: a 5 s get-ready and 3 s switch in T1, and 10 s and 5 s in
T2 and T3. Items are ordered by body position.

| Template | Time | Items | Garmin |
|---|---|---|---|
| **T1 pre-tennis dynamic warm-up** (watch-first) | 9.0 min; 7.6 min without the band items | raise; front-back and side leg swings; walking lunge with rotation; arm circles; band external rotation; band pull-apart; single-leg balance; pogo hops; split step + sprint; lateral bounds; shadow strokes | guide only (`record: false`), so Garmin's own Tennis activity can start straight after |
| **T2-A cool-down after A** | 6.6 min | cross-body (D, N, D); low doorway pec; wrist flexor; wrist extensor; thread the needle | separate short flexibility activity (*owner*), once phase 2b's recorder is installed |
| **T2-B cool-down after B** | 6.9 min | cross-body (dominant); wall calf, straight knee; wall calf, bent knee; half-kneeling hip flexor; supine hamstring; figure-4 | as T2-A |
| **T3 mobility** (1–2× a week) | 18.8 min; 17.6 without the raise; 20.1 with the opt-in sleeper | easy raise; cross-body 45 s (D, N, D); Cossack squat; wall calf ×2; wrist flexor and extensor; hip flexor **PNF**; thread the needle; 90/90; hamstring **PNF**; figure-4 45 s | flexibility activity |
| **Quick 5** (optional) | 5.0 min | cross-body, dominant, 2 × 30 s; hip flexor; hamstring; bent-knee calf | flexibility activity |

- **Done view.** Focus mode's done view offers "Cool-down (7 min)?". The routine is the one whose
  `offerAfter` lists the finished lifting workout. If none does (for example after a program switch,
  when the stored ids no longer match), it is the cool-down routine whose items' `stretched` muscles
  overlap most with the session's primary muscles; with no overlap, nothing is offered [design].
- **Stretch days.** Each routine's `days` is its own weekday slot (§6.3), set in the Stretching screen,
  not in the program editor. Train shows a planned routine as a small card under the lifting hero, and
  its day mark in the strip. **3.2:** routines are planned in the weekly plan with every other activity
  (V3-WORKOUT-UX §3.17). The routine page shows its days with a link there. Today lists a planned
  routine under "עוד היום", or leads with it.
- **Progression** [str §5.5]: weeks 3–6 offer +15 s, or a 3rd PNF cycle, on the targets marked "felt
  tight".
- **A soft weekly target** of about 5 min per priority target per side is shown, never nagged.

### 9.3 Model and logging

- **Items.** Stretch items are library `ExerciseDef`s with `kind: 'stretch' | 'mobility' | 'drill'`,
  group `mobility`, `logType: 'duration'` for holds and reps for mobility reps, plus `perSide`,
  `sideRef`, `hold` and `stretched`. `primary` and `secondary` stay empty, so **weekly volume is
  unaffected**.
- **Set expansion.** A per-side slot expands to sets when the session starts:
  - `both` × 2 → D, N, D, N;
  - `dominant-extra` 2 + 1 → D, N, D.

  The order and the labels live in the data, and the machine only reads `PlanSet.side`.
- **Session and sets.** A stretch session is a `Session` with `kind: 'stretch'`, `routineId` and
  `templateId`, and with `programId` and `workoutId` null, so no program code path can mistake it for a
  lifting workout. A cool-down also stores `afterSessionId`. Each hold is a `WorkoutSet` with
  `durationSec` = the time actually held, plus `side`.
- **Energy.** `(2.3 − 1) × kg × h` over the session's duration, with a ±35 % band. T1 uses "other:
  moderate", 4.5 [design], until a verified code replaces it.
- **History.**
  - A compact card: template, minutes, items, and per-target seconds per side.
  - A cool-down is folded under its lifting session.
  - The calendar shows a mobility glyph.

### 9.4 Focus machine (`@/features/focus/machine`, additive) [str §8.3]

1. **Plan.** `PlanExercise` gains `pace`, `transitionSec` and `perSide`. `PlanSet` gains `side` and
   `cueAt?: number[]`. `FocusCursor` gains `pausedAt?` and `holdSec?`, the target including any +10 s.
2. **New events:**
   - `PAUSE {at}`;
   - `RESUME {at}`, which shifts `phaseStartedAt` and `restEndsAt` by the pause;
   - `SET_HOLD {setId, holdSec, at}`: **absolute** (X16). It is a no-op unless `cursor.setId === setId`,
     so a repeat is harmless. The phone's +10 s button dispatches it with the current target + 10, and
     the watch's `hold` command carries the total it computed;
   - `AUTO {at, setId, edge: 'end' | 'start'}`. It is a no-op unless `cursor.setId === setId` and the
     phase matches the edge, which makes it **idempotent**.
3. **Reuse.** `AUTO end` reuses the working → rest branch of `tap()`, and `AUTO start` the rest → working
   branch. `logValues` is unchanged: the duration is already net of pauses.
4. **`nextAfter`.** After an auto-paced item, the rest before a *new* item is `transitionSec`; between
   sides it is the slot's `restSec`.
5. **Selector `autoDue(plan, state) → { at, edge, setId } | null`.** The controller holds one timeout and
   dispatches `AUTO` with `at = due.at`, so a logged hold equals its target.
6. **Quiet rests.** An auto-paced rest emits `startRest` with `quiet: true`. The controller then **does not
   call the global rest timer**: no RestDock, no rest notification and alarm, and no rest-end alert.
7. **Native commands (additive):** `pause`, `resume`, `setHold` (`v` = the new total seconds, `id` =
   the set that `sk` names), `autoEnd` / `autoStart`. `NativeCommand` gains `id?` (the set id).
   - `WorkoutMirror` mirrors all of them, with the same idempotence rule.
   - A JUnit case sends two UP presses within 1.5 s (`hold` 50 then 60) and checks that both apply and
     the final target is 60 s; a third, repeated `hold` 60 is dropped by the dedupe with no effect.
   - `SessionPlanStep` gains `side` and `pace`.
   - The notification shows [Pause] [Skip] and no per-hold alert.
8. **v2 untouched.** Every new branch sits behind `pace === 'auto'`. v2 strength sessions keep their exact
   behaviour, and the existing machine snapshots stay unchanged.

### 9.5 Cues (WebAudio tones, never taking exclusive audio focus)

| Event | Phone sound | Phone haptic | Watch vibration |
|---|---|---|---|
| Hold starts | one short high tone | tap | 1 short |
| PNF push → relax | one soft mid tone | select | 1 short |
| Hold ends → side switch | two tones | double tap | 2 short |
| Countdown ends → next item | the existing A5-A5-E6 beep | success | 1 short (D54: every hold starts as a set starts; was 1 long) |
| Session done | beep + rising tone | success | 3 long |

- 3-2-1 ticks are optional and off by default.
- Voice prompts are phase 6, opt-in. A Hebrew voice depends on the phone's speech engine [reported], so
  English or tones are the fallback.
- `restSound` and `restVibration` are relabelled "Timer sounds" and "Timer vibration".
- Whether the tones duck or pause Spotify is [device].

### 9.6 Screen-off, interruptions and the watch

- **Phase 4.**
  - Guided sessions keep the screen on (`useKeepAwake`).
  - **With the watch app open,** the watch counts holds and countdowns down locally from the last
    `state`, vibrates at each boundary and sends `ae` / `as`. The session survives the phone screen
    turning off.
  - **Without the watch, the session pauses when the app is hidden.** On return, a sheet offers
    "Continue from …", the default, or "Jump to where the plan would be now".
- **Phase 6.** Native auto-advance in the foreground service, with sounds and vibration. It needs a
  20-minute screen-off test. The current Doze frequency limit for exact alarms is unconfirmed [reported].
- **Watch buttons in auto pace:**

  | Button | Action |
  |---|---|
  | START | pause / resume |
  | DOWN | skip |
  | UP | +10 s |
  | BACK | undo |
  | long BACK | menu |

  The display shows the item name (in the watch language), the side, "1/2", a big countdown, and "Next:
  …" or "Switch → L".
- **Recording** (only once phase 2b's recorder is installed; before that the watch drives the session
  without recording). One lap per **item**, not per hold. T1 is guide only by default, because the
  owner then starts Garmin's Tennis activity, and a Connect IQ app and a native activity cannot record
  together [design inference].
- **Garmin's own Mobility activity** is not confirmed on the Epix Pro (Gen 2) [reported]. Sessions
  recorded with it, or with Yoga, arrive through Health Connect (§7.5).

### 9.7 Visuals

- **Every item is authored as a rig pose**, built from a `side` parameter (like `plank.ts`). During the
  session it is shown as a cached **still**:
  - a single still for items 1–12 and 26;
  - a still with an arrow for 18, 19, 21, 24 and 25;
  - a strip of 2–3 stills for 13, 14, 15, 20, 22 and 23;
  - text only for the on-court drills 16, 17 and 27–30.

  That is about 32 stills [str §10].
- **New rig helpers:** quadruped, half-kneeling, supine, side-lying and floor 90/90 poses. **4 props:**
  wall, door frame, strap and band.
- **Stills tint the `stretched` muscle** in a tint distinct from "working". Sides are rendered, never
  mirrored, for RTL.
- **No new animated clips in v3.0.** The 90/90, Cossack squat and world's greatest stretch are candidates
  for phase 6.

### 9.8 The weekly whole-body session (3.1.0)

- **The request:** one general stretching session of about 40 minutes, built for the most range of
  motion per minute invested. The owner's answer to "how often and what": **once a week, the whole
  body**. Research, sources and evidence labels: `docs/v31-research/stretch-40.md`.
- **What the research says, in short** (§0 of that doc):
  - static stretching raises range of motion; the gain per muscle levels off at about 4 min per
    session and 10 min per week (Ingram 2025);
  - frequency was not a moderator in the meta-analyses (Ingram 2025, Konrad 2024), but their studies
    ran a median of 5 sessions a week; the one volume-matched trial found 3 short sessions better
    than 1 long one (Nakamura 2020), and the expert consensus recommends daily stretching;
  - so once a week probably gives less than the same time spread over the week (the evidence is
    mixed, hence "probably"), and still more than nothing (Kaczorowski 2026: once a week, 2 × 60 s,
    +3.9 cm);
  - total time per muscle is what counts, so one long hold per side is as good as several short
    ones and saves the switches (Johnson 2014); static and PNF give similar chronic gains, both
    above dynamic stretching (Konrad 2024); PNF is used on one item, the hamstrings.
- **The routine:** bundled template `t4-full-40` "מתיחות לכל הגוף" / "Full-body stretch":
  - role mobility, recorded on the watch, no cool-down offer, no default weekday (the owner picks
    one on the routine page, like any routine);
  - 16 items in the order standing → wall → kneeling → floor, every region of the brief:
    neck, triceps and lats, posterior shoulder (dominant side twice), forearm flexors and
    extensors, chest, gastrocnemius, soleus, hip flexors and quads, thoracic rotation, lats and low
    back in flexion, adductors, hip rotation, hamstrings (PNF, 3 cycles), glutes and hip rotators,
    low back and obliques in rotation;
  - 60 s per side for every region, 75 s for the priority targets (forearms, calves, hip flexors,
    hip rotators), the butterfly 2 × 60 s with both sides at once;
  - 10 s to get ready before an item, 5 s between holds: **2 385 s = 39.75 min**, shown as "40 דק׳";
    with the opt-in modified sleeper 2 460 s = 41 min. The sleeper is side-lying, so in this routine
    it comes after the supine twist, at the end of the floor part (`SLEEPER_AFTER` per template; T3
    keeps it after the cross-body stretch);
  - no warm-up item and no dynamic drill: 89 % of the session is spent holding a stretch.
- **Four new library items (31–34)** for the regions no existing static item covered, each with the
  full data row (D14 Hebrew, "when to stop"), a rig pose and committed stills: `neck-side`,
  `overhead-triceps`, `butterfly` (no side) and `supine-twist`.
- **The honest line:** the Stretching list row and the routine page carry one line under the
  length: "פעם בשבוע עדיף על כלום, אבל כנראה משפר את טווח התנועה פחות מאותו זמן שמחולק על כמה ימים." /
  "Once a week beats nothing, but probably gains less range than the same time spread over several
  days." No claim of injury prevention or faster recovery.
- **Dose line:** an item with no side held more than once reads "2 × 60 שנ׳" / "2 × 60 s".
- **Existing installs:** the next start seeds the routine once, listed after the other bundled
  routines and before the lifter's own. Seeding adds only a missing id, and a bundled routine is
  hidden, never deleted, so a hidden copy stays hidden. Seeding reads the stored sleeper setting
  itself (the screen's settings hook answers with the defaults until IndexedDB has loaded), so a
  lifter with the sleeper on gets it in the new routine too.

| # | Acceptance | Checked by |
|---|---|---|
| S1 | The session runs 38–42 min as the runtime counts it, with or without the sleeper, for either hand (2 385 s; 2 460 s) | `src/data/stretches.test.ts` "T4" |
| S2 | Every region of the brief is stretched by at least one item; every weekly priority target gets time | `src/data/stretches.test.ts` "T4" |
| S3 | Static holds of at least 60 s; PNF only on the hamstrings; 75 s on the priority targets; the dominant shoulder 60 + 60 s; no drill, raise or Cossack squat | `src/data/stretches.test.ts` "T4" |
| S4 | Order standing → wall → kneeling → floor, each once, also with the opt-in sleeper (after the supine twist) | `src/data/stretches.test.ts` "T4" |
| S5 | Items 31–34 have complete rows and valid stills on both sides (the butterfly one), within the image budget | `src/data/stretches.test.ts`, `src/demo3d/clips/stretch/stretch.test.ts` |
| S6 | Seeded once; listed after the bundled routines and before the lifter's own on an update; the sleeper joins it when on, read from the stored setting, also when it was turned on before the Stretching screen was first opened | `src/features/stretching/lib/model.test.ts`, `e2e/stretch-full40.spec.ts` |
| S7 | The list row shows 40 min, 16 items and the honest line; the routine page shows the blurb and the line; he and en | `e2e/stretch-full40.spec.ts` |
| S8 | A weekday can be set; the Train card shows the routine that day | `e2e/stretch-full40.spec.ts` |
| S9 | Start opens the guided runtime: 60 s holds, the side switch, the dominant shoulder's extra round; "finish now" keeps the 3 items held, skips 13, and saves a stretch session of this routine | `e2e/stretch-full40.spec.ts` |
| S10 | No horizontal scroll at 360 px; he/en × dark/light × 360×640 and 412×915 screenshots looked at | `e2e/stretch-full40.spec.ts` gallery (`STRETCH40_SHOTS`) |

---

## 10. Screens: new and changed

Copy rules:
- **Hebrew comes first**, with verbal nouns for actions (D14), gender-neutral, and "האפליקציה" as the
  subject where a verb would agree with the name (D17).
- **Numbers, times, paces and units are LTR runs** inside `<bdi>` / `ltrRun`.
- **Charts keep time left → right** (D9).
- **Sides are words** ("ימין / שמאל"), never arrows.
- **Colour is never the only cue:** zones carry their number, levels their name, activities an icon.
- Units: ק״מ (km), קמ״ש (km/h), דק׳ (min), שע׳ (h), קק״ל (kcal).

### 10.1 Phase 1: activities and the foundation

| # | Screen | Change | he | en |
|---|---|---|---|---|
| 1 | Train header | "+" opens a sheet | רישום פעילות · התחלת פעילות | Log activity · Start activity |
| 2 | Type picker sheet | 5 large tiles, plus chips for recent "other" labels | ריצה · הליכון · טניס · קפיצה בחבל · אחר | Run · Treadmill · Tennis · Jump rope · Other |
| 3 | Log activity (`/activity/new/:type`) | per-type form (§6.1), live calorie placeholder, sticky save; soft warnings inline, never blocking | מתי · משך · מרחק · קצב · מהירות · שיפוע · ‎+ מקטע‎ · יחידים / זוגות · משחק / אימון · תוצאה · סבבים · קפיצות · זמן עבודה · עצימות · הוספת דופק · ≈ 555 קק״ל · לפי קצב · המאמץ באימון (0–10) · חלק מהאימון של היום · שמירה | When · Duration · Distance · Pace · Speed · Incline · + Segment · Singles / Doubles · Match / Practice · Result · Rounds · Skips · Work time · Intensity · Add heart rate · ≈ 555 kcal · from pace · Session effort (0–10) · Part of today's workout · Save |
| 4 | Calorie sheet | method, band, bodyweight used, every estimate side by side | איך חושבו הקלוריות · טווח סביר · לפי קצב / לפי דופק / לפי סוג הפעילות / Garmin, בלי קלוריות מנוחה | How this was estimated · Likely range · from pace / from heart rate / by activity type / Garmin, resting removed |
| 5 | Live activity card (Train) and screen | stopwatch with pause; end opens the form; stale prompt | טניס · ‎00:42:10‎ · השהיה · המשך · סיום · הפעילות עדיין נמשכת? | Tennis · 00:42:10 · Pause · Resume · End · Still going? |
| 6 | Week strip | activity icon under the day number (a11y label); "+ n" clause | טניס, שעה ו-30 דק׳ · ועוד 2 פעילויות (2 שע׳ 10 דק׳) | Tennis, 1 h 30 min · + 2 activities (2 h 10 min) |
| 7 | Missed prompt | copy variant when an activity happened that day | ביום שלישי: טניס · אימון A עדיין מחכה | Tennis on Tuesday · A is still waiting |
| 8 | Rest-day hero | secondary button | רישום פעילות | Log an activity |
| 9 | Live workout menu | warm-up linked to the session | הוספת אירובי | Add cardio |
| 10 | Lifting finish sheet | optional 0–10 with the CR-10 words; skippable (*owner*) | כמה קשה היה האימון? · 0 מנוחה · 2 קל · 3 בינוני · 5 קשה · 7 קשה מאוד · 10 מרבי · דילוג | How hard was the session? · 0 rest · 2 easy · 3 moderate · 5 hard · 7 very hard · 10 maximal · Skip |
| 11 | History list | merged timeline; filter chips; activity rows; calendar glyphs (at most 3, then "+n") | הכול · כוח · פעילויות · טניס · זוגות · 1:30 שע׳ · ≈ 600 קק״ל | All · Lifting · Activities · Tennis · Doubles · 1:30 h · ≈ 600 kcal |
| 12 | Activity detail (`/history/activity/:id`) | stats by type, calories, effort and load, notes, linked workout, edit, delete + undo | ידני · עומס · עריכה · מחיקה · הפעילות נמחקה · ביטול | Manual · Load · Edit · Delete · Activity deleted · Undo |
| 13 | Progress week card | an activities row; kcal = lifting + activities; load bar when ≥ 80 % rated | פעילויות: 2 טניס, ריצה אחת · 3 שע׳ · עומס שבועי · לעומת ממוצע 4 שבועות · חסר דירוג מאמץ לחלק מהשבוע | Activities: 2 tennis, 1 run · 3 h · Weekly load · vs 4-week average · Some of this week has no effort rating |
| 14 | Progress per family (`/progress/activity/:family`) | running: weekly distance, pace per run (axis inverted, labelled), longest run, best average pace ≥ 3/5/10 km (not "PR"); tennis: hours, match record; jump rope: skips, skips per minute | מרחק שבועי · קצב בכל ריצה · מהיר יותר ↑ · הריצה הארוכה ביותר · הקצב הממוצע הטוב ביותר · שעות טניס · מאזן משחקים | Weekly distance · Pace per run · faster ↑ · Longest run · Best average pace · Tennis hours · Match record |
| 15 | Settings | Units → distance; new Profile group | מרחק: ק״מ / מייל · פרופיל · מין · שנת לידה · דופק במנוחה · דופק מרבי · משמש רק להערכת קלוריות ואזורי דופק. נשמר בטלפון הזה ובקובצי הגיבוי, ולא נשלח לשום מקום | Distance: km / mi · Profile · Sex · Birth year · Resting heart rate · Maximum heart rate · Used only for calorie and heart-rate-zone estimates. Kept on this phone and in your backup files, and never sent anywhere |
| 16 | Backup import confirmation | counts what replace-all removes | בטלפון יש 12 פעילויות שאינן בגיבוי הזה, והן יימחקו. | 12 activities on this phone are not in this backup and will be removed. |

**UX batch 3 (V3-WORKOUT-UX §3.16, D46).** Rows 1–2: one sheet, "הוספת פעילות", with a remembered
"רישום | התחלה עכשיו", "חזרה על האחרון", the type grid and the stretching row. Row 3: duration chips;
heart rate, calories, effort and notes under a closed "פרטים נוספים"; "קצב (דק׳ לק״מ)". Row 8: a
visible "רישום פעילות" on Train on any day; the Train header has no tools button. Row 11: a week
strip with a "חודש" toggle; workout rows read "אימון A". Row 15: Settings is ten closed groups (General
open).

### 10.2 Phases 2a and 2b: Garmin

Rows 22 (the import part), 23, 24, 25 and 46 come in phase 2a; the rest in 2b.

| # | Screen | Change | he | en |
|---|---|---|---|---|
| 17 | Focus top bar | heart chip coloured by zone, with the zone number in the a11y label; dim "♥ –" when the last sample is over 15 s old; hidden without watch data. **Live Garmin kcal** beside it (§7.8), labelled by the decision 17 rule and hidden when no `kc` has arrived. A chip "Open Spotter on the watch" while no `hello` has arrived (§7.9) | דופק 128, אזור 3 · ‎212‎ קק״ל (Garmin, בלי מנוחה) · כדי להקליט, צריך לפתוח את ספוטר בשעון | Heart rate 128, zone 3 · 212 kcal (Garmin, resting removed) · Open Spotter on the watch to record |
| 18 | Focus rest panel | recovery (the set's peak → now), a 3-minute sparkline, and the live kcal so far | התאוששות ‎♥ 142 → 118‎ · עד עכשיו ‎212‎ קק״ל | Recovery ♥ 142 → 118 · 212 kcal so far |
| 19 | Focus done view | average and maximum HR, kcal with its source, recording status | דופק ממוצע 131 · מרבי 168 · 380 קק״ל (Garmin) · נשמר ב-Garmin Connect · נשמר בשני חלקים · ההקלטה בשעון נכשלה · לא הוקלט בשעון | Avg 131 · max 168 · 380 kcal (Garmin) · Saved to Garmin Connect · Saved in 2 parts · Watch recording failed · Not recorded on the watch |
| 20 | Session detail | HR card: chart with zone bands and set markers, time in zones; tapping a set shows its peak and recovery. Energy card shows the source first | דופק · זמן באזורים · שיא בסט 154 · אחרי דקה 121 · Garmin (בלי מנוחה) · הערכה | Heart rate · Time in zones · Set peak 154 · after 1 min 121 · Garmin (resting removed) · Estimate |
| 21 | History row | meta line | ‎♥ 131 · 380 קק״ל‎ | ♥ 131 · 380 kcal |
| 22 | Settings → Watch and controls | recording, HR, opening the watch app, Health Connect status and the auto-import types, FIT / ZIP import; one-time notice for a v2 watch; on Android 13 or lower, a line that Garmin's sharing needs Android 14 and a pointer to the file route | שמירת אימונים ב-Garmin Connect · דופק מהשעון · בקשה מהשעון לפתוח את ספוטר · ייבוא מ-Garmin דרך Health Connect · מחובר · ייבוא אחרון לפני 5 דק׳ · נכנסים אוטומטית: ריצה, הליכון, טניס · ייבוא קובץ FIT או ZIP · כדי להקליט ב-Garmin צריך לעדכן את אפליקציית השעון · השיתוף של Garmin עם Health Connect דורש אנדרואיד 14 ומעלה. אפשר לייבא קובץ מ-Garmin Connect באתר | Save workouts to Garmin Connect · Heart rate from the watch · Ask the watch to open Spotter · Import from Garmin via Health Connect · Connected · last import 5 min ago · Added automatically: run, treadmill, tennis · Import a FIT or ZIP file · Update the watch app to record to Garmin · Garmin's sharing with Health Connect needs Android 14 or later. You can import a file from Garmin Connect on the web |
| 23 | Health Connect rationale (native activity, required) | what is read and why | האפליקציה קוראת מ-Health Connect רק אימונים, דופק, קלוריות ומרחק שנרשמו ב-Garmin Connect. היא לא כותבת דבר, ושום מידע לא יוצא מהטלפון. | Spotter reads only workouts, heart rate, calories and distance that Garmin Connect recorded. It writes nothing, and nothing leaves the phone. |
| 24 | History import cards and sheets | review cards; merge; tennis variant; generic type picker; removed-in-Garmin prompt | מ-Garmin: ריצה · ‎42:10 · 7.1‎ ק״מ · הוספה · התעלמות · מיזוג עם הרישום הידני? · יחידים או זוגות? · אימון מ-Garmin, 12 דק׳: איזה סוג? · הפעילות נמחקה ב-Garmin Connect. למחוק גם כאן? · מחיקה · השארה | From Garmin: Run · 42:10 · 7.1 km · Add · Dismiss · Merge with the manual log? · Singles or doubles? · Workout from Garmin, 12 min: which type? · Removed in Garmin Connect. Remove here too? · Remove · Keep |
| 25 | Activity detail | HR chart and zones for imported entries; device fields read-only | מ-Garmin Connect דרך Health Connect | From Garmin Connect via Health Connect |
| 26 | Watch | red recording dot; HR on the rest screen (*owner*); exit confirmation while recording (in the watch language) | ההקלטה ב-Garmin תישמר כמו שהיא | The Garmin recording will be saved as it is |
| 46 | Effort chip for imports (History card and Train) | one tap on 0–10 with the CR-10 words; non-blocking; dropped after 7 days | כמה קשה היה הטניס ביום שלישי? · דילוג | How hard was Tuesday's tennis? · Skip |

### 10.3 Phase 3: anatomy

| # | Screen | Change | he | en |
|---|---|---|---|---|
| 27 | Exercise page 3D viewer | segmented control (remembered per device); the order follows the reading direction | חימר · שרירים · מפת עבודה | Clay · Muscles · Work map |
| 28 | Work-map legend | 4 swatches, hatch key, "not EMG" note | גבוה · בינוני · נמוך · מייצב · ראיות מוגבלות או שנויות במחלוקת · מאמץ יחסי בתרגיל הזה, לא מדידת EMG | High · Moderate · Low · Stabiliser · Limited or contested evidence · Relative effort in this exercise, not EMG |
| 29 | Region sheet (tap on the figure, or a list row) | name, level, evidence badge, note, sources (open externally), deep label | החזה הגדול, החלק הבריחי · ראיות חזקות / בינוניות / מוגבלות · שנוי במחלוקת · מקורות · שריר עמוק, מוצג על פני השטח | Pectoralis major, clavicular part · Strong / Moderate / Limited evidence · Contested · Sources · Deep muscle, shown on the surface |
| 30 | "Muscles in this exercise" list under the canvas | the same data as text, for screen readers and colour-blind use | השרירים בתרגיל | Muscles in this exercise |
| 31 | Settings → Training | the volume switch with its change sheet (§8.4); the reasoning-splits toggle | ספירת נפח לפי מפת העבודה · הצגת פיצולים משוערים | Count volume from the work map · Show reasoning-only splits |
| 32 | Cue sheet diagrams | may use `mode` (fibre direction); cached per mode | — | — |

Focus mode's 3D background stays clay, dimmed as today.

### 10.4 Phase 4: stretching

| # | Screen | Change | he | en |
|---|---|---|---|---|
| 33 | Train | a "Stretching & mobility" entry; the "+" sheet adds it; template cards with time and equipment | מתיחות וניידות · חימום לפני טניס · 9 דק׳ · שחרור אחרי A · שחרור אחרי B · ניידות · 19 דק׳ · 5 דקות · צריך: רצועה או מגבת | Stretching & mobility · Pre-tennis warm-up · 9 min · Cool-down after A · Cool-down after B · Mobility · 19 min · Quick 5 · Needs: strap or towel |
| 34 | First start | dominant hand and backhand | יד דומיננטית · ימין · שמאל · בקהנד ביד אחת / בשתי ידיים | Dominant hand · Right · Left · One- / two-handed backhand |
| 35 | Get-ready / transition card | item, side as a word, still, first cue, equipment, countdown; a tap starts now | מתיחת כתף אחורית ביד חוצה · ימין · התחלה עכשיו | Cross-body shoulder stretch · Right · Start now |
| 36 | Hold screen | big countdown with a drain bar, side badge, "Set 1/2", rotating cue, small still; Pause and Skip in the lower area; +10 s beside the countdown; PNF sub-cue | השהיה · דילוג · ‎+10‎ שנ׳ · סט 1 מתוך 2 · ימין: ברך ימין על הרצפה · לחיצה עדינה לתוך הרצועה ← שחרור, נשיפה והעמקה קלה | Pause · Skip · +10 s · Set 1 of 2 · Right: right knee on the floor · Push gently into the strap → Relax, breathe out, go a little deeper |
| 37 | Switch screen | words only | החלפה: צד שמאל | Switch: left side |
| 38 | Stretch done view | total time, items done and skipped, seconds per target per side this week against the soft target, "felt tight" chips, HR with the watch | הושלם · 12 פריטים · 1 דולג · כתף אחורית (דומיננטית): 4:30 השבוע מתוך 5:00 · הרגיש תפוס היום | Done · 12 items · 1 skipped · Posterior shoulder (dominant): 4:30 this week of 5:00 · Felt tight today |
| 39 | Lifting done view | cool-down offer | שחרור (7 דק׳)? · התחלה · לא עכשיו | Cool-down (7 min)? · Start · Not now |
| 40 | Resume after hide (no watch) | continue or jump | המשך מ: מכופפי ירך · שמאל (הושהה ‎2:10‎) · מעבר למקום שבו התוכנית הייתה עכשיו | Continue from Hip flexor · left (paused 2:10) · Jump to where the plan would be now |
| 41 | Routine editor (from the Stretching screen; the program editor is unchanged) | items; slot hold seconds and side policy; the routine's own days, independent of the lifting days; hide a bundled routine | מתיחות · החזקה: 30 שנ׳ · צדדים: שניהם / סט נוסף לצד הדומיננטי / דומיננטי בלבד · ימים · הסתרה | Stretching · Hold: 30 s · Sides: both / extra dominant set / dominant only · Days · Hide |
| 42 | Settings → Timer | relabel; 3-2-1 ticks | צלילי טיימר · רטט טיימר · ספירה 3-2-1 | Timer sounds · Timer vibration · 3-2-1 ticks |
| 43 | History | stretch card; cool-down under its workout | ניידות · 19 דק׳ · 12 פריטים | Mobility · 19 min · 12 items |
| 44 | Notification and watch | "Hip flexor · Right · 0:23" [Pause] [Skip]; the watch's auto-pace screens and button map (§9.6) | מכופפי ירך · ימין · השהיה · דילוג | Hip flexor · Right · Pause · Skip |
| 45 | Library | "Stretching" filter chip; stretch items' pages show the hold, sides and contraindications | מתיחות · מתי לעצור | Stretching · When to stop |

**UX batch 3 (V3-WORKOUT-UX §3.16).** Row 33: a routine planned for today is one ▶ row under the
workout's Start; the Stretching screen's rows have their own ▶. Row 41: the routine's Start is a
sticky "התחלה · 40 דק׳"; the editor's items are closed rows, one open at a time, with ↑ ↓ (no drag).
Row 43: a stretch session's page is titled by its routine, never "אימון".

**Item names.** Hebrew drafts are in [str §6.1]; the owner reviews them.

**Copy review.** Every stretch string is checked against §9.1 before phase 4 ships.

---

## 11. Content work

| Content | Size | Format and source | Review | Phase |
|---|---|---|---|---|
| Activity catalog | 5 types: he/en names, icons, fields, bounds, help sheets, the CR-10 words | `src/data/activities.ts` [act §3] | owner answers on tennis, rope and treadmill defaults | 1 |
| Compendium table | ~25 MET rows | `src/data/compendium.ts`, each row checked against the 2024 PDF or flagged `checked: false` | decision 4 | 1 |
| Calorie method sheets | 7 methods, he/en | strings | adversarial review | 1 |
| Health Connect rationale, import strings | ~15 strings | Android strings, he/en app strings | copy review | 2a |
| Garmin field labels, watch strings | ~20 strings | `fit_contributions.xml` (ASCII; shown in Garmin Connect only under decision 20 (b) or if the spike shows that sideloaded labels display), `resources*/strings.xml` | — | 2b |
| Region atlas | ~55 regions, he/en names | `regions.ts` [reg §3] | contract tests | 3 |
| Muscle definitions | ~40 muscles (P1: 4 groups) | `muscles.ts`, placed against Gray's plates and BodyParts3D renders; the fibre-reference fixture has 8+ check points per muscle | §8.7 tests | 3, 5 |
| Work maps | 44 default maps + ~11 variants; ~60 source keys | `workMaps.ts`, `sources.ts`, transcribed from [reg §5–§6, §10] | contract tests; owner answers on set-ups | 3 |
| Stretch items | 30 items: he/en names, 2–4 rich cues each (v2 cue format), contraindications, grade, side reference, hold defaults, PNF | `docs/research/exercises-stretch.json`, `docs/research/cues/<id>.json` [str §6] | content validator; owner reviews the names; over-claiming check | 4 |
| Templates | T1, T2-A, T2-B, T3, Quick 5 | `stretchTemplates.ts`, seeded into the `routines` table; a test checks timings ±5 % against [str §5] | owner answers on equipment and days | 4 |
| Clip ranges (only with decision 28 "yes") | key joints of 44 clips, each with a cited range | `clip.expect` in each clip file; §8.8 | `validate.test.ts` | 5 |
| Stills | ~32 (13 single, 5 with an arrow, ~14 in strips); 4 props, 5 pose helpers | `src/demo3d` clips and still engine | render-and-review pass, as v2 did for its 158 stills | 4 |
| Cue review (3.2) | 44 exercises and 34 stretch items: every field in he and en, the target muscle and the substitutions it prevents, sources | `docs/research/exercises-*.json`, `docs/research/cues/<id>.json`, `stretches.ts`; claims in `docs/CUES-SOURCES.md`, positions for the clips in `docs/EXERCISE-TECHNIQUE.md` (D65) | `exercises.content.test.ts`, `scripts/cue-lines.mjs` | 3.2 |
| Professional names (3.2) | 78 names in he, en and fr | he/en in the research JSON and `stretches.ts`, fr in `src/data/namesFr.ts` (D66) | `namesFr.test.ts`; checked against French and Hebrew coaching sources | 3.2 |

---

## 12. Test plan

### 12.1 Unit tests (vitest)

- **Phase 1.**
  - Migration:
    - a v2 database with programs, sessions, sets and memos opens under v3 with everything intact and
      empty new tables;
    - a fresh v3 database opens.
  - Keys and backup:
    - `externalKey` uniqueness, and that missing keys never collide;
    - a backup round trip with activities and heart rate;
    - a v2 backup restores, and the confirmation counts are right;
    - an orphan `sessionId` is cleared, and an orphan series is dropped;
    - an unknown activity type survives a round trip;
    - at most one live activity per file;
    - two activities with the same `externalKey` in a file: the newest is kept, the other counted, and
      the restore does not throw;
    - a restore resets `import.hc` to the newest imported activity minus 2 days (or clears it);
    - a `routines` array round-trips, and a backup without it restores with an empty table.
  - Energy:
    - the §6.2 fixtures and bands (MET ±0.05, kcal ±3);
    - rows with `checked: false` are labelled "approximate";
    - interpolation clamps;
    - grade and walking terms;
    - jump-rope and tennis codes;
    - Keytel's gates;
    - device-to-active conversion;
    - warm-up minutes subtracted from the lifting estimate.
  - Schedule and history:
    - an activity on a planned day leaves `today` / `missed`;
    - `nextWorkout` ignores activities and stretch sessions;
    - `weekProgress` counts lifting only;
    - a rest day stays `rest`;
    - every §4.5 session path has a test;
    - `stats.setsPerMuscle` with a `mobility` item and empty `primary` adds nothing (no `undefined`
      key);
    - the history merge and folding;
    - `sessionLoad` and the 80 % rule;
    - the [act §11] edge cases.
- **Phase 2a.**
  - Import mapping and every dedupe rule, in order: `externalKey`, own-recording overlap,
    imported-vs-imported (the same activity through Health Connect and FIT; a new `metadata.id` after
    an edit), and the manual soft match. FIT fields replace Health Connect fields; the lifter's fields
    survive.
  - `DeletionChange` → the remove / keep prompt; an expired token → a range re-read from
    `lastRunAt − 2 days`.
  - `healthConnectImport.auto` sends listed types straight in and the rest to review.
  - Backfill writes segment 0 only, and stats take segment 0 only for seconds the watch segments lack.
  - FIT decoding against synthetic files made with the `@garmin/fitsdk` Encoder, and a `.zip` holding
    two `.fit` files.
  - The Health Connect flow against a mocked plugin.
  - The effort chip writes `effort` and disappears after 7 days.
- **Phase 2b.**
  - The `@/core/heartRate` helpers: idempotent merge, minimum anchor, stats, zones, per-set HR, resample.
  - `toWatchState` and `WorkoutWatch.state` match field for field, including the new keys (`hs`).
  - Ack and rewind logic, and calorie labels and sums, including the live kcal made active.
  - The open-watch-app rule: one call per session, only after 20 s without `hello`, never with
    `openWatchApp` off.
- **Phase 3.**
  - Contract:
    - every library id has exactly one map whose `variant` matches its clip;
    - every region and source id exists;
    - `max(along) === work`;
    - A and B rows have sources, and non-uniform levels are sourced;
    - the derived primary list is non-empty;
    - the derived lists equal the approved §8.4 table.
  - Renderer:
    - atlas coverage: every `MuscleId` maps to a region;
    - bake sanity: no NaN, u and v in [0, 1], left and right mirror;
    - fibre-direction fixture;
    - mechanics consistency and the §8.7 #8 checks (the rectus femoris excursion ratio, not an
      equal-knee-angle length);
    - the work-map texture: categorical channels are read with `texelFetch`, and a sample at u or v = 0
      or 1 never returns a neighbouring tile's value;
    - slot order is by muscle id, so no two adjacent vertices swap muscles between slots;
    - contact tests pass with the bulge;
    - the still cache key includes the mode;
    - a uniform-count budget.
- **Phase 4.**
  - Routines and the schedule:
    - seeding and editing routines leaves every `programs` row deep-equal (§4.5);
    - seeding happens when the table is empty, survives a program switch, and a hidden bundled routine
      does not return;
    - `trainedOn(sessions, day, kind)`: a stretch session never marks a lifting day; a lifting session
      never marks a stretch slot; a stretch slot is never missed; `weekProgress` and `missedWorkout`
      ignore stretch slots;
    - the cool-down offer by `offerAfter`, then by muscle overlap after a program switch.
  - Machine:
    - pause and resume shift the times;
    - `AUTO` is idempotent for a stale set or the wrong phase;
    - transition vs switch length;
    - the dominant-extra order;
    - the duration logged after a pause;
    - `SET_HOLD` is absolute and idempotent (+10 s twice = +20 s);
    - PNF `cueAt`;
    - v2 manual-pace snapshots unchanged.
  - Converters: `sessionPlan` side and pace, and the §5.2 keys.
  - Content: template timings, and the validator for the 30 items.

### 12.2 Android and watch

- **JUnit.**
  - `WorkoutWatchTest`: parse `hr` and `rec`, the new `cmd` values and the state keys.
  - New `WatchMetricsTest`: anchor, append, ack truncation and rewind.
  - `WorkoutMirrorTest` parity for pause, resume, setHold and autoEnd / autoStart.
  - `WorkoutWatchTest` / `GarminLink`: two `hold` presses within 1.5 s (50, then 60) both apply (§9.4).
  - Kotlin tests for the Health Connect mapping.
  - `notificationIds.test.ts` still passes: any new id comes from the workout-session block, 7400–7499.
- **Watch.**
  - `tools/check.mjs` (compile for `epix2pro51mm`, the §5.6 checks).
  - Simulator runs of the recording lifecycle, the fallback chain, the ring buffer and rewind, and the
    auto-pace countdown.
  - A simulator run with a slowed, jittering timer (for example 300–400 ms ticks): samples land at
    their time index, skipped seconds hold 0, and the phone's per-set heart rate matches a reference.
  - `hs: 0` stops `hr` sends; no `hr` is sent within 2 s of a button press.

### 12.3 End-to-end (Playwright, 390 and 360 px)

The v2 suite passes unchanged. New flows per phase:

- **Phase 1:**
  - log each type, edit, delete and undo;
  - History filters and the merged list;
  - the week-strip mark and the missed variant;
  - a backup round trip with the pre-v3 confirmation.
- **Phase 2a:**
  - the import review, merge, tennis prompt and removed-in-Garmin prompt against a mocked plugin;
  - a FIT and a ZIP import;
  - the effort chip on History and Train.
- **Phase 2b:**
  - a mocked bridge emits `metrics` events → the focus heart chip, **the live kcal in the top bar and
    on the rest panel** (asserted with its label, and asserted absent when the events carry no `kc`),
    rest recovery, done view and history HR card;
  - the "Open Spotter on the watch" chip shows until the first `hello`.
- **Phase 3:** mode switch, the region sheet and the volume switch's sheet.
- **Phase 4:**
  - T2-A with fake timers from start to done, with pause, +10 s, skip and undo;
  - the hide and resume sheet;
  - the cool-down offer from the lifting done view.

### 12.4 Visual

- Screenshots of every screen in §10, he/en × dark/light × 360/412 px, looked at and fixed (as v2).
- **Anatomy:** contact sheets of the 44 clips × 3 views in `muscles` mode, and the work-map legend under
  a deuteranopia simulation.
- **Stills:** all ~32 stills, reviewed.

### 12.5 Device tests (owner's phone and watch)

- **Phase 1:** the spike (§7.7).
- **Phase 2a:**
  - Health Connect opens its permission screen for the sideloaded build;
  - a run and a tennis match recorded natively import with heart rate (Android 14+), or the same two
    arrive from a ZIP exported from Garmin Connect web.
- **Phase 2b:**
  - each exit path saves an activity that shows in Garmin Connect;
  - a 60-minute session with the phone screen off stores ≥ 98 % of seconds after resends;
  - **command latency with streaming:** a press waits behind at most one in-flight `hr` batch, and the
    p95 press-to-phone latency with streaming on is at most the v2 baseline (streaming off) + 1 s,
    measured over at least 100 presses;
  - the battery cost of streaming is measured and reported. The target is ≤ 1.5 %/h extra [design];
    above it, use 10 s batches during rests;
  - the open-watch-app prompt (§7.9) behaves as the spike found.
- **Phase 3:**
  - the §8.6 budgets with remote WebView profiling;
  - `highp` fibre lines;
  - one low-tier device if available.
- **Phase 4:**
  - T3 with the screen on;
  - T1 driven from the watch with the phone screen off;
  - Spotify playing while the cues sound;
  - a 15-minute idle recording.

### 12.6 Reviews

Each phase gets:
- an adversarial multi-lens review, as in v2;
- a completeness audit against this spec;
- a copy review: Hebrew naturalness, D14 and D17, and no over-claiming.

---

## 13. Effort per phase

Developer-days, from the research estimates [act §12, gar effort, ana §7.4, reg effort, str §11], plus QA.

| Phase | Breakdown | Total |
|---|---|---|
| 1 | Types, Dexie v3, repo, backup, the §4.5 filters and tests: 3–4 · calorie engine: 2 · picker and form: 3–4 · History: 2–3 · Train and schedule: 1–2 · Progress: 2–3 · live timer: 1–2 · settings and session effort: 0.5–1 · Garmin spike app and session: 1–2 · QA and release: 1–2 | **17–25** |
| 2a | Health Connect (Kotlin plugin, minSdk, rationale, flow, deletions, token fallback): 2.5–3.5 · activity mapping, the four dedupe rules and merge: 2–2.5 · FIT and ZIP: 1.5–2 · effort chip, segment-0 backfill: 0.5–1 · QA: 0.5–1 | **7–10** |
| 2b | Watch (recorder, time-indexed HR buffer, messages, `hs`, manifest, check): 2–3 · native (`WatchMetrics`, state keys, plugin, `openWatchApp`): 2–2.5 · JS (contract, Dexie use, helpers, focus chips with live kcal, history card, settings): 3.5–4.5 · QA: 1–2 | **9–12** + 2–3 device rounds |
| 3 | P0 infrastructure, modes, data texture, overlay: 2–3 · P1 four groups, tests, 44-clip QA: 5–8 · work-map data, variants, contract tests: 1.5–2.5 · viewer UI, legend, region sheet, volume switch: 1–2 · QA: 1 | **11–17** |
| 4 | Data model and settings: 2 · content (30 items, templates): 3–4 · machine and controller: 3–4 · UI: 3–4 · cues: 1 · native parity: 2–3 · watch: 3–4 · stills: 10–12 · QA: 1–2 | **28–36** (a cut without stills is ~18–24, not recommended) |
| 5 | P2, the remaining ~25 muscles: 8–12 · P2b scapula frame: 2–3 · QA: 1. Only with decision 28 "yes": the §8.8 audit and `rom` tests 3–4 and clip fixes 2–6 (5–10 in all); skinned shoulder-blade motion 5–8 | **11–16** (+ 5–10, + 5–8) |
| 6 (options) | Screen-off native stretching: 2–3 · voice: 1–2 · self-tests: 3–4 · three animated clips: 3–4 · interval mode, fixed activity days, curated "other" list: 3–5 · Spotter-recorded intervals: 2–3 [design] · FIT export: 1–2 [design] · Garmin Strength set mapping: 3–5 [design] · P3 volumetric showcase: 5–10 | 3–40 |

**Core v3 (phases 1–5): about 83–116 dev-days**, plus 5–18 if decision 28 adds the clip audit and
skinned shoulder-blade motion.

---

## 14. Risks

| # | Risk | Area | Mitigation |
|---|---|---|---|
| 1 | Much of the evidence was read at abstract or snippet level. PubMed, PMC, pacompendium.com, developer.garmin.com, the Garmin forums and support, dbarchive.biosciencedbc.jp and simtk.org were blocked in the research sessions | all | allow these hosts, or the owner supplies the Compendium PDF (decision 4); a check gate per phase. Unchecked MET rows ship labelled "approximate" rather than blocking phase 1 |
| 2 | Wrong MET anchors: three running anchors are third-party only and 12060 conflicts. Run kcal could be off by up to about 10 % | c | official-PDF fixture test |
| 3 | Spotter's calories differ from Garmin's (by 20–30 % on tennis). Wearables are not accurate for energy either | b, c | always show the source and the band; one headline rule; no "corrected" claims |
| 4 | Total and active calories get mixed | b, c | X4: stored raw, made active on read, one sum rule, labels |
| 5 | Garmin recordings lost or split by exit paths, the "auto exit when not moving" bug, or the pause bug | b | save in `onStop`; segments; never `stop()`; the spike; a hint on the watch |
| 6 | A sport pair is rejected on API 5.2, or a non-ASCII string crashes | b | fallback chain and `rec failed`; ASCII-only FIT |
| 7 | Battery and delivery cost of 5 s streaming | b | measure; 10 s batches in rests |
| 8 | The Health Connect route is unproven: Android 14+ (sources conflict on 13 and lower), Garmin's switch, unknown HR spacing, no jump-rope type. The FIT route needs Connect web or a computer, because the Android app has no FIT export | b, c | manual logging stands alone; ZIP-aware FIT import; spike step 6 on day one; best-effort labelling |
| 9 | Duplicates across the watch stream, Health Connect, FIT and manual logs, and re-synced or deleted Garmin activities | b, c | one dedupe module with four ordered rules; `DeletionChange` prompt; token fallback (§7.5) |
| 10 | Raising minSdk to 26 and adding Kotlin to a Java-only module | b | check the owner's phone; a small plugin; `@capgo` as the fallback |
| 11 | The heat map is read as measured fact; weak splits drawn confidently | a | 4 ordinal levels; hatching; flat by default; the "not EMG" legend; sources |
| 12 | Volume numbers move when the derived lists switch on | a | switch off; a sheet listing the changes; owner approval |
| 13 | The surface layer looks like a painted mannequin | a | relief and grooves; P1 go / no-go; optional P3 |
| 14 | The shoulder is approximate: no scapular rotation in the skin, and clip motion is not audited against cited ranges | a, d | cited levels only until P2b; stills as position guides; decision 28 can add the §8.8 audit and skinned shoulder-blade motion |
| 15 | Android GPU limits or fragment precision | a | data texture; `highp` check on the device; low-tier test |
| 16 | Licence drift, given a public repository (D18) | a | references only; credit if anything is traced; re-check BodyParts3D at the source |
| 17 | Focus-mode regressions from auto pace | d | everything behind `pace === 'auto'`; v2 snapshots; Java parity |
| 18 | Phone and watch both advance a stretch | d | `AUTO` keyed by `sk` / set id, idempotent |
| 19 | Screen off with no watch stalls JS timers | d | screen kept on and pause on hide in phase 4; native timing in phase 6 after a device test |
| 20 | Cue sounds pause the owner's music | d | short WebAudio tones; Spotify test |
| 21 | Over-claiming in stretch copy, or shoulder irritation | d | copy review against §9.1; sleeper opt-in; low-abduction pec stretch |
| 22 | Low adherence (TennisReady was null, with 8 % good adherence) | d | short sessions; T2 offered at the end of lifting; schedule slots |
| 23 | Schedule semantics: "I played tennis, why is A missed?" | c | the copy variant; *owner* decision on the streak |
| 24 | Backup compatibility: an old build ignores activities and routines, shows stretch sessions as free workouts with missing exercises, and counts them as trained days; a pre-v3 backup wipes activities | all | routines kept out of programs (X10); the import confirmation counts; the import cursor reset (§4.4); release notes |
| 25 | Scope creep toward a running app | c | non-goals (§1) |
| 26 | The total effort (83–116 dev-days, more with the §8.8 audit) | all | every phase ships on its own; the owner can reorder or stop after any phase; smaller cuts are listed |
| 27 | Spotter's lap and session fields invisible in Garmin Connect for a sideloaded app | b | spike step 2; decision 20 (accept, or a private Store beta with a permanent key) |
| 28 | The owner has to open the watch app at every workout, or nothing is recorded | b | the §7.9 chip and, if the spike allows, `openApplication` |
| 29 | Garmin's FIT SDK licence: internal use only, no making it available to third parties (§2(c)); the repository is public | b | §15 licence row; bundled only in the APK; never commit built chunks; fallback decoder |

---

## 15. Verification status and date-sensitive facts

| Fact | Status | Re-check |
|---|---|---|
| Code facts (schema v2, backup v1 and its checks, focus machine, watch protocol v1, rig limits, mesh counts) | [verified] in this repository on 9 Dec 2026 | — |
| The repository is public | [verified] D18 | — |
| Epix Pro (Gen 2) 51 mm: API 5.2.0, watch app 768 KB, Hebrew in its language list | [verified] from a mirror of Garmin's device file | SDK Manager; firmware may raise the API level |
| Connect IQ SDK pinned at 9.2.0; 9.3.0 reported in October 2026 | pin [verified], 9.3.0 [reported] | developer.garmin.com |
| ActivityRecording has no pause, no `set` messages, fields only on record / lap / session; invalid sports throw; lifecycle bugs | [reported] | API docs, Garmin forums |
| FIT profile 21.223.0, `set` = 225, sport values; `@garmin/fitsdk` 21.223.0 | [verified] Garmin GitHub and npm | — |
| Health Connect API, permissions, 30-day limit, connect-client 1.1.0 / 1.2.0-alpha06 | [verified] developer.android.com | library releases |
| Garmin → Health Connect: one way, the data list, ~2-week backfill | [reported] | support.garmin.com FAQ, **high date sensitivity** |
| Garmin → Health Connect needs Android 14+ | [reported], **sources conflict** (Garmin FAQ extracts and a 2025 forum post say 14+; a third-party guide says the Play Store app on 13 and lower). Health Connect itself: Play Store app on Android 9–13, built in on 14+ [verified, developer.android.com] | spike step 6 on the owner's phone; support.garmin.com |
| Sideloaded Connect IQ apps: FitContributor fields are written to the FIT file but not shown in Garmin Connect, which reads the labels from the Store record; a private Store beta is the reported fix | [reported], forum search extracts, 9 Dec 2026 | spike step 2; forums.garmin.com |
| Store apps must be updated with the key they were first signed with | [reported] | developer.garmin.com |
| `ConnectIQ.openApplication` (Mobile SDK): asks the watch to open an app; a prompt on the watch since CIQ 3.2; restarts an open app; black screen on some Edge devices | [reported], forum extracts; not in the SDK's GitHub README [verified, this pass] | spike step 7 |
| Garmin Connect Android app has no FIT export; Connect web's "Export Original" downloads a .zip | [reported], Garmin forum threads; Strava and TrainingPeaks help pages | Garmin Connect release notes |
| `@garmin/fitsdk` licence: "limited license … for Licensee's internal business purposes"; §2(c) forbids making the SDK "or any features or functionality" available to third parties; §2(a) keep Garmin's notices | [verified] LICENSE.txt fetched this pass | at each SDK upgrade, and before any public release of an APK |
| Health Connect changes tokens expire when unused | [reported] (the period is not confirmed here) | developer.android.com |
| Garmin Developer Program paused and reopened on 21 Oct 2026 with tiers | [reported], sources conflict | developer.garmin.com |
| Capacitor 9.0.0 out (30 Nov 2026); `@capgo/capacitor-health` 8.14.1 | [verified] npm | — |
| 2024 Compendium values, including 02101 stretching, mild = 2.3 | [reported] official-page extracts. pacompendium.com could not be resolved from this session either | the official PDF before phase 1 ships, or rows shipped as `checked: false` (decision 4) |
| BodyParts3D licence CC BY 4.0 (changed 2025); OpenSim model licences | [reported] / unknown | dbarchive.biosciencedbc.jp, simtk.org |
| Regional-work and stretching study results | [reported] at abstract level; some only secondary (Attarieh 2026 regional result, Nunes 2020 direction) | PubMed / PMC full text; the lat pulldown vs row MRI trial NCT07360236 is pending (re-check in 2027) |
| WebView WebGPU, WebGL limits, Doze alarm limits, WebView background timers | [reported] | device tests |

**Licence of bundled third-party code (D30; in the spirit of X13).** The anatomy sources are reference
material only (X13). `@garmin/fitsdk` is code that ships, and its npm licence field is "SEE LICENSE IN
LICENSE.txt". That file grants a limited licence for internal use, and its §2(c) forbids making the
SDK, or its features, available to any third party [verified, fetched this pass]. It does not say
whether a personal APK counts. The repository is public (D18), `dist/` is git-ignored [verified], and
there is no Pages deploy, so only the APKs carry the decoder. Note that GitHub Actions artifacts of a
public repository can be downloaded by any signed-in GitHub user [reported]. Rules:
- bundle it only in the APK's lazy FIT chunk, never in a web deploy;
- keep Garmin's notices (its §2(a)) in the chunk and in Settings → About;
- never commit built chunks;
- re-check before any public release, and before sharing an APK with anyone but the owner;
- **fallback:** a small in-house decoder for the five messages Spotter reads (`file_id`, `session`,
  `lap`, `record`, `set`), written from the public FIT protocol description, about 1–2 dev-days.

---

## 16. Sources

The full, tagged lists are in the research files: [ana §10], [reg §10], [gar Sources], [act §16] and
[str Sources]. The sources this spec's decisions rest on:

- **Repository:** `docs/V2-SPEC.md`, `docs/V2-CONTRACTS.md` §1, §5–§8, `docs/DECISIONS.md` (D9, D13, D14,
  D16–D18), `src/core/{db,repo,backupShape,types,rotation,energy,id}.ts`, `src/features/focus/machine.ts`,
  `garmin/source/*.mc`, and `android/.../{GarminLink,WorkoutWatch,WorkoutMirror}.java`.
- **Garmin and FIT:**
  - https://github.com/garmin/fit-javascript-sdk/blob/main/src/profile.js
  - https://www.npmjs.com/package/@garmin/fitsdk
  - https://github.com/garmin/connectiq-apps/blob/master/device-apps/namaste/source/NamasteModel.mc
  - https://developer.garmin.com/connect-iq/api-docs/Toybox/ActivityRecording.html
  - https://forums.garmin.com/developer/connect-iq/i/bug-reports/epix-f7-bug-app-exits-when-activity-recording-session-is-stopped-for-1-minute
  - https://forums.garmin.com/developer/connect-iq/f/discussion/441539/has-anyone-been-able-to-map-strength-exercises-to-garmin-connect
  - https://the5krunner.com/2026/03/24/garmin-connect-plus-strength-apps/
  - https://support.garmin.com/en-US/?faq=JToBEy0jfe6pIygark2Ui5
  - FitContributor fields of a sideloaded app (search extracts, not opened):
    https://forums.garmin.com/developer/connect-iq/f/discussion/299371/sideloaded-datafield-app-doesn-t-seem-to-save-fit-contributor-fields-to-fit-file
    and https://forums.garmin.com/developer/connect-iq/f/discussion/6793/fitcontributor-custom-filed-how-to-visualize-it-in-garmin-connect
  - `openApplication` (search extracts, not opened):
    https://forums.garmin.com/developer/connect-iq/f/discussion/237001/mobile-sdk-openapplication-behaviour-in-ciq-3-2-just-this-once-always-no,
    https://forums.garmin.com/developer/connect-iq/f/discussion/311033/launch-a-device-app-from-companion-android-ios-app,
    https://forums.garmin.com/developer/connect-iq/i/bug-reports/calling-openapplication-from-connectiq-mobile-sdk-results-in-black-screen
  - Connect IQ Android SDK README (checked; no `openApplication`):
    https://github.com/garmin/connectiq-android-sdk
  - FIT SDK licence: https://raw.githubusercontent.com/garmin/fit-javascript-sdk/main/LICENSE.txt
  - "Export Original" as a .zip: https://support.strava.com/hc/en-us/articles/216917807-Exporting-Files-from-Garmin-Connect,
    https://help.trainingpeaks.com/hc/en-us/articles/204070844-How-can-I-export-my-Garmin-Connect-Activi
  - FIT export questions on Garmin's forum:
    https://forums.garmin.com/apps-software/mobile-apps-web/f/garmin-connect-web/352637/how-to-download-a-fit-file-out-of-connect
- **Health Connect:**
  - https://developer.android.com/health-and-fitness/guides/health-connect/develop/get-started
  - https://developer.android.com/health-and-fitness/guides/health-connect/develop/read-data
  - https://developer.android.com/reference/kotlin/androidx/health/connect/client/records/ExerciseSessionRecord
  - https://developer.android.com/jetpack/androidx/releases/health-connect
  - https://developer.android.com/health-and-fitness/guides/health-connect/plan/availability
  - Garmin and Health Connect on Android 14:
    https://forums.garmin.com/apps-software/mobile-apps-web/f/garmin-connect-mobile-andriod/349054/syncing-garmin-connect-with-health-connect-in-android-14
    and https://www.androidcentral.com/wearables/garmin/heres-everything-garmin-will-and-wont-share-with-google-health-connect
  - https://www.npmjs.com/package/@capgo/capacitor-health
- **Energy and load:**
  - Herrmann et al. 2024, the 2024 Adult Compendium: https://pubmed.ncbi.nlm.nih.gov/38242596/
  - https://pacompendium.com/conditioning-exercise
  - https://pacompendium.com/sports/
  - Keytel 2005: https://pubmed.ncbi.nlm.nih.gov/15966347/
  - Jones & Doust 1996: https://pubmed.ncbi.nlm.nih.gov/8887211/
  - Haddad 2017: https://www.frontiersin.org/articles/10.3389/fnins.2017.00612/full
  - Impellizzeri 2020: https://opus.lib.uts.edu.au/handle/10453/141898
  - Schumann 2022: https://pubmed.ncbi.nlm.nih.gov/34757594/
  - Fuller 2020: https://mhealth.jmir.org/2020/9/e18694
- **Anatomy rendering:**
  - https://webgl2fundamentals.org/webgl/lessons/webgl-cross-platform-issues.html
  - Choi & Blemker 2013: https://pmc.ncbi.nlm.nih.gov/articles/PMC3808403
  - Ward 2009: https://pmc.ncbi.nlm.nih.gov/articles/PMC2650051
  - McClure 2001: https://pages.uoregon.edu/biomech/obl/articles/2001_mcclure_jses2001.pdf
  - https://dbarchive.biosciencedbc.jp/en/bodyparts3d/lic.html
  - https://github.com/Z-Anatomy/Models-of-human-anatomy
- **Regional work:**
  - Maeo 2023: https://pubmed.ncbi.nlm.nih.gov/35819335/
  - Maeo 2021: https://pubmed.ncbi.nlm.nih.gov/33009197/
  - Maeo (knee extension vs leg press, MSSE ahead of print): https://www.fisiologiadelejercicio.com/wp-content/uploads/2026/02/hypertrophic_effects_of_single__versus_multi_joint.1002-1.pdf
  - Kubo 2019: https://link.springer.com/doi/10.1007/s00421-019-04181-y
  - Plotkin 2023: https://www.frontiersin.org/journals/physiology/articles/10.3389/fphys.2023.1279170/full
  - Kassiano 2025: https://pubmed.ncbi.nlm.nih.gov/39809454/
  - Kinoshita 2023: https://www.frontiersin.org/articles/10.3389/fphys.2023.1272106/full
  - Larsen 2025 (leg extension): https://pubmed.ncbi.nlm.nih.gov/39699974/
  - Chaves 2020: https://pmc.ncbi.nlm.nih.gov/articles/PMC7449336
  - Rodríguez-Ridao 2020: https://www.mdpi.com/1660-4601/17/19/7339
  - Pec deck 2025: https://pubmed.ncbi.nlm.nih.gov/40266636/
  - Attarieh 2026: https://ro.ecu.edu.au/ecuworks2022-2026/9653
  - Bourne 2017: https://pubmed.ncbi.nlm.nih.gov/27660368/
  - NCT07360236: https://clinicaltrials.gov/study/NCT07360236
- **Stretching:**
  - Behm 2016: https://pubmed.ncbi.nlm.nih.gov/26642915/
  - Kay & Blazevich 2012: https://pubmed.ncbi.nlm.nih.gov/21659901/
  - Thomas 2018: https://pubmed.ncbi.nlm.nih.gov/29506306/
  - Bandy 1994: https://pubmed.ncbi.nlm.nih.gov/8066111/
  - Behm 2023: https://pubmed.ncbi.nlm.nih.gov/37962709/
  - Thomas 2023: https://pubmed.ncbi.nlm.nih.gov/36525533/
  - Afonso 2021: https://www.frontiersin.org/articles/10.3389/fphys.2021.677581/full
  - Warneke 2025 (Delphi): https://pubmed.ncbi.nlm.nih.gov/40513717/
  - Sharman 2006: https://pubmed.ncbi.nlm.nih.gov/17052131/
  - Feland & Marin 2004: https://pmc.ncbi.nlm.nih.gov/articles/PMC1724882
  - McClure 2007: https://search.pedro.org.au/search-results/record-detail/18480
  - Iida 2025: https://pubmed.ncbi.nlm.nih.gov/40843660/
  - Ellenbecker 2007: https://sponet.de/sponet/Record/4013325
  - Moreno-Pérez 2016: https://dspace.umh.es/handle/11000/30827
  - Garmin Mobility manual: https://www8.garmin.com/manuals/webhelp/GUID-C144B465-A0C8-4FE9-AFE6-41A3FE3F1D9A/EN-US/GUID-A1206E70-C8A7-4201-A692-0C4697F19274.html
  - Android Doze: https://developer.android.com/training/monitoring-device-state/doze-standby

---

## Changelog

**9 December 2026, review round 1.** An adversarial review raised 25 issues. Each was checked against
the code and the research files before it was accepted; none was rejected.

| # | Issue | Resolution |
|---|---|---|
| 1 | Stretch templates stored in `program.workouts`, read as lifting workouts by about 30 files | X10 rewritten: routines in their own `routines` table with their own days; §4.1–§4.5, §9.2–§9.3, §10.4 row 41, §12.1; §4.4's note on older builds rewritten |
| 2 | §6.3 "unchanged" vs per-kind done rules; one workout id per weekday | §6.3 split into phase 1 and phase 4 rules (`trainedOn(sessions, day, kind)`); separate stretch slots; decision 33 |
| 3 | FitContributor fields not shown for a sideloaded app | §5.6, §7.2, §11, §7.7 step 2; new decision 20 |
| 4 | Rectus femoris check had the wrong sign | §8.7 #8 and §12.1 replaced with an excursion check; the same correction in [ana §7.3] |
| 5 | `hold` ± seconds lost to the 1.5 s dedupe | X16; §5.1, §5.4, §9.4 (`SET_HOLD`, `setHold`), JUnit case |
| 6 | Health Connect / FIT import waited on watch work | X15; phases 2a and 2b (§3, §13); phase 4 depends on phase 1 only |
| 7 | Garmin sharing on Android 9–13; weak FIT route | §7.5, §7.6 (ZIP, honest file sources), §7.7 step 6; decision 2 |
| 8 | Lifting with Garmin's Strength activity today | decision 16 asks first and adds option (d); §1 non-goal; §7.7 step 8 |
| 9 | Profile said "this phone only" but is in backups | §4.1 and §10.1 row 15 copy; decision 7 |
| 10 | "Perfect animations" and clip motion | new §8.8 audit; §1; §3 phase 5; §13; risk 14; new decision 28 |
| 11 | No live kcal in focus mode | §7.8; §10.2 rows 17–18; §12.3 |
| 12 | Imports arrive without effort, so the 80 % gate hides the load | effort chip (§7.5, §6.4, §10.2 row 46, §12) |
| 13 | Dedupe gaps: HC + FIT, re-synced ids, deletions, expired tokens | §7.5 four ordered rules, `importKeys`, `DeletionChange`, token fallback |
| 14 | `healthConnectImport` type could not express the policy | `{ enabled, auto }` (§4.1, §7.5, decision 11) |
| 15 | "No command waits behind a heart-rate batch" unmeasurable | §5.1 and §12.5 restated (at most one batch; p95 ≤ baseline + 1 s); 2 s quiet after a press |
| 16 | Ring buffer indexed by tick count | §7.3: index by time; §12.2 slow-timer simulator test |
| 17 | `watchHeartRate` could not stop the watch streaming | `hs: 0` key (§5.2, §5.3, §7.3, §4.1) |
| 18 | Restore left the import cursor and watch files; duplicate `externalKey` aborts the restore | §4.4; §7.4 `dropWatchMetrics`; §12.1 |
| 19 | Phase 1 blocked on pacompendium.com | §6.2 and decision 4: the owner can supply the PDF, or rows ship as "approximate" |
| 20 | Nothing prompts the owner to open the watch app | new §7.9; §7.7 step 7; `openWatchApp` setting |
| 21 | Work-map texture filtering, tile bleed, attribute name clash, slot swaps | §8.1; §12.1 |
| 22 | FIT SDK licence not checked | §15 licence note, D30, risk 29; §7.6 |
| 23 | Run anchors rounded to one decimal broke the MET fixture | §6.2 anchors to 2 decimals (mph × 1.609344), fixture tolerance |
| 24 | `GROUP_MUSCLE` name, `stats.ts` `[undefined]`, `RELATED` | §4.1, §4.5 (real names; null main muscle; mobility not offered for custom exercises) |
| 25 | No place for backfilled heart rate in the series key | X17: segment 0 (§4.1, §7.5) |

**Owner decisions renumbered.** New: 20 (Spotter fields in Garmin Connect), 21 (asking the watch to
open Spotter) and 28 (clip motion). The old 20–25 are now 22–27, the old 26–27 are now 29–30, and the
old 28–39 are now 31–42.

**13 December 2026, release 3.1.0.** Tennis kept on the watch (D40–D44): new §7.10; §7.1 covers a
match's recording; §7.2 points to the tennis FIT ids; §4.1 adds the watch's `tennis` fields; §18.5
line 4 counts a watch match. The watch redesign is D45, described in `GARMIN.md`.

**16 December 2026, release 3.2.0.** The owner's batched requests: the app's structure, the weekly plan,
Today, the end estimate and the launch (D47–D52); the watch's buttons, buzzes, time of day, fields, rest
display and resume (D53–D58); the phone's design pass, settings pages, tennis score by sets, rest display
and the notification card's overtime (D59–D64); the cue review and professional names (D65–D67); the
clips (D68–D70); rep counting on the watch and what Garmin gets (D71–D73); three languages (D74–D76, §19).

---

## 17. החלטות שמחכות לבעלים

> **תשובות הבעלים (9 בדצמבר 2026)** מופיעות בתחילת הקובץ, תחת "Owner answers": טלפון סמסונג עם
> האנדרואיד החדש ביותר (אבל צריך להתאים לכל אנדרואיד); Strength של Garmin מהשעון היום; טניס בכל
> הצורות; יד ימין, בקהנד ביד אחת, בלי פציעה; הליכון לריצה בלבד, עם קמ״ש וגם דק׳ לק״מ; קפיצה בחבל עם כל
> האפשרויות; מתיחות בלי ציוד, עד כ-40 דקות, בלי ימים קבועים בינתיים; מכונת פשיטת ברכיים לא ידועה.
> בלי גרסאות ביניים: APK סופי אחד.

אלה ההחלטות שרק הבעלים יכולים לקבל: העדפה, עובדה על הציוד או על הגוף, או הסכמה. לכל החלטה מופיעים
אפשרויות והמלצה. עד שמגיעה תשובה, הבנייה ממשיכה לפי ההמלצה. החלטות שמסומנות **חוסמת** עוצרות את השלב שלהן
עד שיש תשובה. בסוגריים מצוין השלב שבו צריך את התשובה.

### א. כללי

1. **סדר השלבים** (לפני שלב 1).
   - אפשרויות:
     - (א) פעילויות ובסיס הנתונים, אחר כך ייבוא מ-Garmin (2א), הקלטה בשעון (2ב), אנטומיה, מתיחות;
     - (ב) אנטומיה קודם;
     - (ג) מתיחות קודם.
   - **המלצה: (א).** כך בסיס הנתונים המשותף נבנה פעם אחת, ופעילויות נותנות ערך כבר מהשבוע הראשון בלי
     תלות בשעון או בסגנון. הייבוא מ-Garmin לא תלוי בעבודה על השעון, ולכן הוא מגיע מיד אחרי שלב 1. אב-הטיפוס
     של האנטומיה לא נוגע בשום קובץ של שלבים 1–2, ואפשר לפתח אותו במקביל. המתיחות תלויות רק בשלב 1, ואפשר
     להקדים אותן לפני ההקלטה בשעון.
2. **הטלפון: דגם וגרסת אנדרואיד** (שלב 2א, **חוסמת** לייבוא דרך Health Connect).
   - צריך לדעת איזה טלפון זה, ובאיזו גרסת אנדרואיד הוא.
   - באנדרואיד 14 ומעלה: ייבוא דרך Health Connect, אחרי הפעלת השיתוף בהגדרות של Garmin Connect.
   - באנדרואיד 13 ומטה: כנראה אין שם נתונים של Garmin ב-Health Connect. המקורות סותרים, והבדיקה ביום
     הראשון של שלב 1 תכריע. במקרה כזה הייבוא הוא מקובץ: באתר של Garmin Connect (בדפדפן של הטלפון במצב
     "גרסת מחשב", או במחשב) מורידים קובץ ZIP של הפעילות, וספוטר קורא אותו. באפליקציה של Garmin Connect
     בטלפון אין ייצוא קבצים.
   - הדגם קובע גם את בדיקת הביצועים של שכבת השרירים.
   - **המלצה:** לבדוק בהגדרות הטלפון (מידע על הטלפון) ולמסור את שני הפרטים.
3. **העלאת גרסת האנדרואיד המינימלית ל-8.0** (minSdk 26, שלב 2א).
   - אפשרויות: להעלות, או להשאיר 24 ולהשתמש בגרסת אלפא של הספרייה.
   - **המלצה: להעלות.** כל טלפון מהשנים האחרונות עומד בזה, וגרסת אלפא היא סיכון מיותר.
4. **אימות ערכי הקלוריות וגישה לאתרים** (לפני כל שלב).
   - ערכי ה-MET צריכים בדיקה מול ה-PDF הרשמי של ה-Compendium 2024, ועובדות על השעון צריכות אימות מול
     התיעוד של Garmin. בסשנים האלה האתרים היו חסומים.
   - אפשרויות:
     - (א) לאפשר בהגדרות הרשת של הסשן את האתרים האלה:
       - pacompendium.com
       - pubmed.ncbi.nlm.nih.gov
       - pmc.ncbi.nlm.nih.gov
       - developer.garmin.com
       - forums.garmin.com
       - support.garmin.com
       - dbarchive.biosciencedbc.jp
       - simtk.org
     - (ב) להוריד את ה-PDF של ה-Compendium 2024 (או רק את העמודים של הקודים 02, 12 ו-15) ולצרף אותו לסשן
       או למאגר;
     - (ג) לצאת בלי הבדיקה: שורות שלא נבדקו יסומנו "משוער" בגיליון הקלוריות.
   - **המלצה: (א), או לפחות (ב).** אם אף אחת מהן לא מתאפשרת, (ג), בלי לעכב את שלב 1. הטעות הצפויה בערכי
     ה-MET היא עד כ-10 %, בתוך טווח ההערכה שמוצג בכל מקרה (±15–35 %).
5. **מה נחשב "יום אימון"** (שלב 1).
   - אפשרויות:
     - (א) רק אימון כוח מסמן יום כ"בוצע", מקדם את הסבב A/B ונספר ברצף השבועות. פעילויות ומתיחות
       מוצגות בשורה נפרדת;
     - (ב) כל פעילות שומרת על רצף השבועות, אבל לא מסמנת יום כוח;
     - (ג) כל פעילות נחשבת אימון.
   - **המלצה: (א).** כך "A עדיין מחכה" נשאר נכון, והתוכנית לא מתעוותת.
6. **שאלת המאמץ (0–10)** (שלבים 1 ו-2א).
   - בסוף אימון כוח: כן (אפשר לדלג), או לא.
   - פעילויות שמיובאות מ-Garmin מגיעות בלי דירוג. אחרי כל ייבוא תופיע שאלה קצרה בלחיצה אחת ("כמה קשה היה
     הטניס ביום שלישי?"), שאפשר לדלג עליה, והיא נעלמת אחרי שבוע.
   - **המלצה: כן, בשני המקרים.** בלי הדירוג הזה העומס השבועי לא מוצג ברוב השבועות. זה סולם נפרד מ-RPE של
     סט, ולא משפיע על התקדמות או על שיאים.
7. **פרופיל: מין ושנת לידה, ובאופן רשות גם דופק במנוחה ודופק מרבי** (שלב 1).
   - הפרופיל נשמר בטלפון ובקובצי הגיבוי, ולא נשלח לשום מקום. כך שחזור גיבוי בטלפון חדש מחזיר אותו.
   - אפשרויות: למלא, או להשאיר ריק.
   - **המלצה: למלא.** בלי הפרופיל אין הערכת קלוריות לפי דופק, ואזורי הדופק באים רק מהשעון.
   - בגיל 60 ומעלה עוברים לטבלת המבוגרים של ה-Compendium, ולכן צריך לציין זאת.
8. **יחידות** (שלב 1).
   - ק״מ וקמ״ש, או מייל? האם המסילה בחדר הכושר מציגה קמ״ש או מייל לשעה?
   - **המלצה:** ק״מ וקמ״ש, עם מתג מהירות בכל רישום הליכון.
9. **גיבוי נתוני הדופק** (שלב 2א). מדובר בכ-3 MB בשנה.
   - **המלצה: לכלול בגיבוי.**

### ב. פעילויות

10. **איך מקליטים ריצה, טניס וקפיצה בחבל** (שלב 2א).
    - אפשרויות:
      - (א) באפליקציות של Garmin בשעון, וייבוא לספוטר דרך Health Connect או מקובץ;
      - (ב) כפתור התחלה באפליקציית השעון של ספוטר.
    - **המלצה: (א).** לאפליקציות של Garmin יש GPS, קצב, עצירה אוטומטית ומונה קפיצות. בספוטר הן יצאו
      חלשות יותר ועם באגים של השהיה. כפתור בספוטר יתווסף רק לאינטרוולים במסילה או בחבל, בשלב 6, אם יהיה
      בו צורך.
11. **ייבוא אוטומטי או באישור** (שלב 2א).
    - אפשרויות: הכול אוטומטי, הכול באישור, או בחירה לפי סוג פעילות.
    - **המלצה: לפי סוג.**
      - ריצה, הליכון וטניס נכנסים אוטומטית.
      - אימון כללי, קפיצה בחבל, מתיחות או יוגה מוצעים בהיסטוריה עם "הוספה" או "התעלמות".
      - הרשימה נשמרת בהגדרות, ואפשר לשנות אותה בכל זמן.
12. **ימים קבועים לטניס או לריצה** (שלב 6).
    - אם יש ימים קבועים, אפשר להוסיף ללוח השבועי ימי פעילות מתוכננים, שאף פעם לא יסומנו "הוחמץ".
    - **המלצה:** לבנות את זה רק אם יש ימים קבועים.
13. **טניס: בעיקר יחידים או זוגות, חברתי או תחרותי** (שלב 1).
    - התשובה קובעת את ברירת המחדל לחישוב הקלוריות:
      - זוגות במשחק: 6.0 MET;
      - זוגות קליל: 4.5 MET;
      - יחידים: 8.0 MET.
    - **המלצה:** ברירת המחדל תהיה מה שהכי נפוץ, ואפשר לשנות אותה בכל רישום.
14. **קפיצה בחבל: האם סופרים קפיצות (או שהשעון סופר), האם יש דאבל-אנדר, והאם עובדים בסבבים** (שלב 1).
    - **המלצה:** להציג סבבים וספירה, ודאבל-אנדר כמתג.
15. **הליכון: ריצה בלבד או גם הליכה בשיפוע** (שלב 1).
    - **המלצה:** לתמוך בשתיהן, עם ריצה כברירת מחדל.
    - הליכות יומיות לא ייובאו מ-Garmin, אלא אם יוחלט אחרת.

### ג. גרמין

16. **איך מוקלטים אימוני הכוח היום, והאם ספוטר יקליט אותם ל-Garmin Connect** (שלב 2ב).
    - קודם שאלה: האם אימוני הכוח מוקלטים היום עם פעילות ה-Strength של Garmin בשעון?
    - ההקלטה של ספוטר ופעילות ה-Strength של Garmin לא יכולות לרוץ באותו זמן. במעבר להקלטה של ספוטר,
      Garmin Connect מקבל זמן, דופק, קלוריות וטבלת הקפות (הקפה לכל סט), אבל מאבד את ספירת החזרות של השעון,
      את לשונית הסטים, את רשימת התרגילים ואת מפת השרירים של Garmin. כל אלה נמצאים ממילא בספוטר.
    - אפשרויות:
      - (א) ספוטר מקליט תמיד, עם מתג בהגדרות;
      - (ב) ספוטר מקליט רק כשמפעילים;
      - (ג) שאלה בכל אימון;
      - (ד) להמשיך עם פעילות ה-Strength של Garmin. ספוטר לא מקליט, ומשלים דופק וקלוריות אחרי הסנכרון
        (מ-Health Connect או מקובץ). כנראה שבמקרה כזה אין דופק חי במסך המיקוד ואין שליטה בספוטר מהשעון,
        כי אפליקציית השעון של ספוטר לא רצה לצד פעילות של Garmin. יום הבדיקה יאמת את זה.
    - **המלצה:** אם פעילות ה-Strength של Garmin בשימוש היום ולשונית הסטים ב-Garmin Connect חשובה: (ד).
      אחרת: (א), כי ההקלטה מזינה את עומס האימון, דקות העצימות וה-Body Battery של Garmin, ונותנת דופק חי
      ושליטה מהשעון.
17. **איזה מספר קלוריות מוצג בכותרת, וגם בזמן האימון** (שלב 2ב).
    - אפשרויות:
      - (א) המספר של Garmin כמו שהוא, כולל קלוריות מנוחה;
      - (ב) המספר של Garmin בלי קלוריות המנוחה, כדי שיתחבר נכון לשאר;
      - (ג) ההערכה של ספוטר.
    - **המלצה: (ב).** אותו כלל גם לספירה החיה במסך המיקוד. המספר המקורי והערכת ספוטר יוצגו בגיליון
      הפרטים.
18. **דופק גם במסך השעון, במסך המנוחה של ספוטר** (שלב 2ב).
    - **המלצה: כן.**
19. **יום בדיקה אחד עם השעון והטלפון לפני שבונים את שלב 2ב** (במהלך שלב 1).
    - הבדיקה כוללת:
      - הקלטה של 20 דקות, ובדיקה אם השדות של ספוטר (חזרות, משקל) מופיעים ב-Garmin Connect;
      - בדיקת כל דרכי היציאה מהאפליקציה;
      - שעה של שידור דופק כשמסך הטלפון כבוי;
      - האם Garmin Connect משתף ל-Health Connect בטלפון הזה (אפשר כבר ביום הראשון);
      - האם הטלפון יכול לבקש מהשעון לפתוח את ספוטר;
      - האם אפליקציית השעון של ספוטר נפתחת לצד פעילות Strength של Garmin.
    - **המלצה: כן.** כמה מהעובדות על השעון נשענות על דיווחים בפורומים בלבד.
20. **השדות של ספוטר ב-Garmin Connect** (שלב 2ב).
    - לפי דיווחים של מפתחים, Garmin Connect לא מציג שדות של אפליקציה שהותקנה ידנית בכבל, כי הוא קורא את
      שמות השדות מהרישום שלה בחנות Connect IQ. בלי זה, חזרות, משקל, סטים ונפח לא יופיעו ב-Garmin Connect.
      הם כן נשמרים בקובץ הפעילות, וספוטר קורא אותם. יום הבדיקה יאמת את זה.
    - אפשרויות:
      - (א) לוותר: ב-Garmin Connect יופיעו זמן, דופק, קלוריות וטבלת הקפות, בלי חזרות ומשקל;
      - (ב) להעלות את אפליקציית השעון לחנות Connect IQ כגרסת בטא פרטית. זה דורש מפתח מפתחים קבוע בסודות של
        ה-CI (כמו מפתח החתימה הקבוע של אפליקציית הטלפון, D18), וההתקנה בשעון תהיה דרך החנות או Garmin
        Express ולא בהעתקה בכבל.
    - **המלצה: (א)**, ומעבר ל-(ב) רק אם יום הבדיקה מראה שהשדות חסרים והם חשובים. הנתונים המלאים נמצאים
      ממילא בספוטר.
21. **בקשה מהשעון לפתוח את ספוטר** (שלב 2ב).
    - ההקלטה והדופק עובדים רק כשאפליקציית השעון פתוחה. אם היא לא נפתחה 20 שניות אחרי תחילת האימון,
      הטלפון יכול לבקש מהשעון לפתוח אותה, והשעון ישאל אם לפתוח.
    - אפשרויות: בקשה אוטומטית פעם אחת בכל אימון, או רק תזכורת במסך המיקוד.
    - **המלצה: בקשה אוטומטית**, עם מתג בהגדרות, אם יום הבדיקה מראה שהיא עובדת בלי להפעיל מחדש אפליקציה
      שכבר פתוחה. התזכורת במסך המיקוד מופיעה בכל מקרה.

### ד. אנטומיה ומפת עבודה

22. **סגנון** (שלב 3).
    - אפשרויות:
      - (א) איור בסגנון אטלס: גוון שריר, גידים בהירים וקווי סיבים;
      - (ב) ריאליסטי: שריר אדום מבריק.
    - **המלצה: (א).** הוא קריא יותר במסך טלפון וזול יותר לחישוב.
23. **איפה זה מופיע** (שלב 3).
    - אפשרויות:
      - (א) מתג "חימר · שרירים · מפת עבודה" ליד הדמות הקיימת;
      - (ב) החלפה מלאה של הדמות.
    - **המלצה: (א).**
      - עד שכל השרירים מכוסים (שלב 5), ברירת המחדל נשארת חימר.
      - אחר כך ברירת המחדל בעמוד התרגיל עוברת למפת עבודה.
      - במצב מיקוד נשארת דמות החימר.
24. **שרירים עמוקים** (שלב 3).
    - אפשרויות: קו מקווקו על פני השטח, או חתך אמיתי.
    - **המלצה: קו מקווקו.** חתך אמיתי רק אם תוחלט תצוגת התלת-ממד המלאה (P3).
25. **ארבע רמות יחסיות עם תג ראיות, במקום אחוזים** (שלב 3).
    - **המלצה: כן.** המחקר לא תומך במספרים מדויקים יותר מזה.
26. **פיצולים שנשענים על השערה בלבד** (שלב 3). למשל: שליש עליון ותחתון של הגב הרחב, בטן עליונה ותחתונה,
    ראשי הדו-ראשי בכפיפת פטישים, "חזה תחתון".
    - אפשרויות: להציג, להציג בקווקו, או להסתיר.
    - **המלצה:** לצייר את השריר אחיד כברירת מחדל, עם מתג "הצגת פיצולים משוערים" שמציג אותם בקווקו.
27. **ספירת הנפח השבועי לפי מפת העבודה** (שלב 3). ראו את רשימת השינויים ב-§8.4.
    - אפשרויות:
      - (א) לאשר ולהפעיל;
      - (ב) להשאיר מאחורי מתג כבוי עד שהרשימה נקראה;
      - (ג) לא להפעיל בכלל.
    - **המלצה: (ב), ואחרי עיון ברשימה (א).**
    - בכל מקרה, "משני" הוא רק רמה 2 (חצי סט). רמה 1 מוצגת אבל לא נספרת, בדיוק כמו היום (D16).
28. **"אנימציות מושלמות": רק שכבת השרירים, או גם תיקון התנועה** (שלב 5).
    - שכבת השרירים לא משנה את התנועה של 44 הקליפים. היום התנועה עוברת בדיקות עקביות פיזיקלית (טווח הגעה,
      מגבלות מפרקים, מגע ורצפה), אבל אין בדיקה שטווח התנועה תואם את התרגיל. גם השכמה לא זזה עם העור, ולכן
      הכתף מקורבת בהרחקות, בחתירות, ב-face pull ובתרגילים מעל הראש. שכבת שרירים תבליט שגיאות כאלה.
    - אפשרויות:
      - (א) רק שכבת השרירים, והתנועה נשארת כמו היום;
      - (ב) גם ביקורת דיוק לכל קליפ: טווח התנועה של המפרקים העיקריים מול טווח מתועד ממקור, נאכף בבדיקות
        האוטומטיות, ותיקון הקליפים שנכשלים (5–10 ימי עבודה);
      - (ג) כמו (ב), ובנוסף תנועת שכמה אמיתית בעור (עוד 5–8 ימי עבודה).
    - **המלצה: (ב).** זה הפירוש הסביר ל"אנימציות מושלמות", והעלות מתונה. (ג) רק אם אחרי אב-הטיפוס הכתף
      נראית לא נכונה.
29. **הגדרות ביצוע שקובעות את המפה** (שלב 3).
    - **פשיטת גב 45°:** ציר ירך או גלגול של עמוד השדרה? **המלצה:** ציר ירך, כמו בתיאור התרגיל.
    - **מכונת פשיטת ברכיים:** מושב זקוף או נוטה לאחור? **המלצה:** לפי המכונה בחדר הכושר. ברירת המחדל
      היא זקוף.
    - **תאומים:** כפות רגליים ישרות וברכיים כמעט ישרות? **המלצה:** כן.
    - **עומק סקוואט:** עד מקביל או עמוק יותר? **המלצה:** עד מקביל.
30. **אחרי אב-הטיפוס** (סוף שלב 3).
    - ההחלטה אם להמשיך לכל השרירים, ואם לבנות תצוגת שרירים תלת-ממדית אמיתית ל-2–3 שרירים (5–10 ימי
      עבודה).
    - **המלצה:** להחליט אחרי צפייה בהקלטת מסך מהטלפון.

### ה. מתיחות

31. **יד דומיננטית, ובקהנד ביד אחת או בשתיים** (שלב 4).
    - התשובה קובעת את הסטים הנוספים לכתף הדומיננטית ואת הדגש על שורש כף היד.
32. **איפה מותחים ואיזה ציוד יש** (שלב 4): רצפת חדר הכושר, בית או מגרש; רצועה או מגבת, גומייה בתיק
    הטניס, קיר, משקוף, ספסל.
    - **המלצה:** התבניות יחליפו פריטים שאין להם ציוד בפריטים חלופיים.
33. **מתי** (שלב 4).
    - לכל שגרת מתיחות יש ימים משלה, נפרדים מימי הכוח. כך סשן ניידות יכול להיות גם ביום של אימון כוח,
      בלי להחליף אותו. יום מתיחות אף פעם לא מסומן "הוחמץ", ושגרות המתיחות נשמרות גם בהחלפת תוכנית.
    - אילו ימים לסשן הניידות של 19 דקות?
    - האם להציע שחרור של 7 דקות אחרי כל אימון כוח, או רק אחרי B?
    - **המלצה:** שחרור מוצע בסוף כל אימון (A עם T2-A, B עם T2-B), וסשן ניידות ביום קבוע אחד או שניים, גם
      בימי כוח אם זה נוח.
34. **מסך דולק** (שלב 4).
    - אפשרויות:
      - (א) המסך נשאר דולק במהלך סשן של 7–19 דקות;
      - (ב) חובה לעבוד גם עם מסך כבוי בלי שעון (שלב 6).
    - **המלצה: (א).** כשאפליקציית השעון פתוחה, הסשן ממשיך גם כשמסך הטלפון כבוי.
35. **הנחיות קוליות** (שלב 6).
    - אפשרויות: בעברית, באנגלית, או בלי.
    - **המלצה:** בלי בשלב 4. בשלב 6 זה אופציונלי, כי עברית תלויה במנוע הדיבור של הטלפון, ואם אין עברית
      עוברים לאנגלית או לצלילים.
36. **הקלטה ל-Garmin Connect** (שלב 4, רק אחרי שלב 2ב).
    - האם להקליט את סשני המתיחות?
    - האם השחרור אחרי אימון כוח הוא חלק מאימון הכוח, או פעילות נפרדת?
    - **המלצה:**
      - ניידות ו-5 דקות: פעילות גמישות;
      - שחרור: פעילות נפרדת קצרה;
      - חימום לפני טניס: בלי הקלטה, כדי שאפשר יהיה להתחיל מיד את פעילות הטניס של Garmin.
37. **חימום לפני טניס: טלפון או שעון בלבד** (שלב 4).
    - **המלצה:** השעון מוביל, והטלפון נשאר בתיק.
38. **היסטוריה של הכתף** (שלב 4, **חוסמת** רק לגבי מתיחת סליפר). האם יש כאב בשכיבה על הצד עם היד
    קדימה, חוסר יציבות או פריקה בעבר?
    - **המלצה:** מתיחת הסליפר כבויה כברירת מחדל בכל מקרה. אם יש היסטוריה כזו, היא לא מוצעת בכלל.
39. **סשן "5 דקות" בימים בלי אימון** (שלב 4).
    - **המלצה:** להציע אותו כאפשרות, בלי תזכורות.
40. **תמונות לכל פריט** (שלב 4).
    - אפשרויות:
      - (א) כ-32 תמונות סטילס מהדמות (10–12 ימי עבודה);
      - (ב) טקסט וקישור לתלת-ממד בספריית התרגילים.
    - **המלצה: (א).** בשכיבה על הרצפה, תמונה היא העזר העיקרי.
41. **בדיקות ניידות עצמיות כל 6–8 שבועות, עם הטלפון כמד-זווית** (שלב 6).
    - **המלצה:** אופציונלי, ורק אם יש עניין לעקוב.
42. **שמות המתיחות בעברית** (שלב 4).
    - הטיוטה נמצאת ב-`docs/v3-research/stretching.md` §6.1.
    - **המלצה:** לעבור עליה ולסמן שמות שלא נשמעים טבעיים.

---

## 18. Version 3.1.0: effort from heart rate (tennis first)

The owner asked for tennis to say how hard a session was from the heart rate the watch measured, not
only from a rating by feel. The research is in `docs/v31-research/tennis-hr-effort.md`; its section
numbers are cited as [hr §n]. Everything here works on data the app already imports (§7.5, §7.6): no
schema change, no new permission, nothing stored.

### 18.1 What is worked out (`src/core/hrEffort.ts`, pure)

- **Input:** the activity's combined heart-rate series (`combinedHeartRate`, 1 s), its moving seconds,
  and the profile. A gap of up to 60 s between two readings is filled in a straight line first (the
  import fills by the series' own spacing, but a series stored before that was filled only up to 10 s)
  [hr §4]. Maximum and resting heart rate come from `zoneProfile` (§7.4): the profile's own
  maximum first, else Tanaka from the birth year; the resting value is the profile's, else Garmin's of
  that day read from Health Connect (`metrics.hrRest`), and either counts only with an own maximum [hr §5].
- **Per second:** the share of the heart-rate reserve (Karvonen) with a resting value; without one,
  %HRR ≈ (%HRmax − 37 %) / 0.64 (Swain 1994) [hr §3.1].
- **To CR-10:** piecewise linear through the ACSM bands on Foster's words: 0 % → 0, 30 % → 1.5,
  40 % → 2.5, 60 % → 4.5, 90 % → 7.5, 100 % → 10 [hr §3.2]. Each band edge sits half-way between two
  whole values, so the rounded effort always shows the band's own words: very light 0–1, light 2,
  moderate 3–4, vigorous 5–7, near-maximal 8–10. The session's **effort** is the mean, rounded to a whole
  0–10 value; its **load** is the unrounded mean × moving minutes, the same unit as session-RPE load.
- **Time in zones** uses the five zones of the heart-rate chart (`zoneLowerBounds`); readings under
  zone 1 are counted apart. Edwards' TRIMP is kept in the result for later comparisons, not shown.
- **No effort** (`status: 'none'`, with a reason): no series (`no-hr`); under 10 minutes of readings
  (`too-short`); readings over less than half of the moving time (`gaps`); no maximum (`no-max`).
- **Approximate** (shown as "≈5"): the maximum is estimated from age, there is no resting value,
  readings cover under 80 % of the time, filled seconds are more than a fifth of the time with heart
  rate (`sparse`), or readings stay more than 2 bpm above the maximum for 30 s or longer (the maximum
  looks low).

### 18.2 Which activities

Every finished activity with a stored series gets the effort from heart rate: tennis first, and any
other activity with heart rate (runs, rope, imported workouts). Lifting never uses it: a lifting
session's load stays the rating by feel (§6.4), and a Garmin Strength record stored as an activity
("כוח (Garmin)") gets no heart-rate effort either (`hrEffortApplies`).

### 18.3 On screen

| # | Screen | Change | he | en |
|---|---|---|---|---|
| 47 | Activity detail | An "Effort" group before the heart-rate card: the effort from heart rate (number, CR-10 word, zones bar easy → hard, time in zones 4–5), the rating by feel on its own row, the load with what the weekly load counts, and a footer on how it was worked out (method and values, wrist accuracy for racket sports, gaps, a maximum that looks low, the rule). Without an effort: the reason, and for tennis a row that opens the setup check | מאמץ לפי דופק · 5 · קשה · אזורים 4–5: 17 דק׳ · מאמץ לפי תחושה · לא דורג · עומס · העומס השבועי סופר את המאמץ לפי דופק · צריך דופק מרבי או שנת לידה בפרופיל. · הגדרת טניס עם דופק | Effort from heart rate · 5 · hard · Zones 4–5: 17 min · Effort by feel · Not rated · Load · Weekly load counts the heart-rate effort · Needs a maximum heart rate or a birth year in the profile. · Set up tennis with heart rate |
| 48 | History row, activity page lists | where a rating would be: the effort from heart rate, both when both exist (never merged) | מאמץ לפי דופק 5 · מאמץ 3 (לפי דופק 5) | HR effort 5 · Effort 3 (HR 5) |
| 49 | Progress, weekly load | the weekly load follows §18.4; a line says how much of it came from heart rate | כולל 1 שע׳ 15 דק׳ שנספרו לפי דופק | Includes 1 h 15 min counted from heart rate |
| 50 | Settings › Watch and controls | "Tennis with heart rate": a row with a one-line status and a sheet with one line per need, each with a state word, and what to do when it is missing | טניס עם דופק · חסר דבר אחד · מוכן · משוער · חסר | Tennis with heart rate · One thing is missing · Ready · Approximate · Missing |

### 18.4 The weekly load

The rating by feel comes first; the effort from heart rate counts only for an activity without one
(`countedEffort`). Reasons [hr §7.4]: session RPE is the measure the weekly load was built on (§6.4),
in tennis it tracks heart-rate load only moderately (r = 0.74 in training sessions and 0.57 in simulated
matches, Gomes 2015), and heart rate overstates the metabolic cost of the stop-start game (Fernandez 2006). Heart rate fills the gaps,
so an unrated tennis session no longer leaves the week under the 80 % gate. The detail page and the
weekly card both say which of the two counted.

### 18.5 The setup check (Settings › Watch and controls › Tennis with heart rate)

One line each, in this order; a missing line says what to do, and the two Spotter can fix are fixed
in the sheet:

1. Garmin Connect shares with Health Connect: the import's status (§7.5); in a browser, the FIT route.
2. Heart rate read from Health Connect: the permission (only once connected).
3. Tennis is added automatically: a switch on `healthConnectImport.auto`.
4. Last tennis: its date and whether its heart rate arrived. It counts an import (Health Connect or
   FIT) and, from 3.1.0, a match kept on the watch (`tennis.watch` set, §7.10), whose heart rate
   arrives live or with the import.
5. Maximum heart rate: own (ready), from the birth year (approximate) or missing; opens the number sheet.
6. Resting heart rate: own (ready) or missing (approximate); opens the number sheet.

The footer recommends a chest strap for tennis [hr §4].

### 18.6 Not in 3.1.0

- Garmin's FIT `total_training_effect`, `total_anaerobic_training_effect` and `training_load_peak`
  (session fields 24, 137, 168) are not read or shown: they use Firstbeat's own model and scale, and
  Health Connect does not carry them [hr §6].
- Health Connect's resting heart rate reaches an entry imported or backfilled after 3.1.0, and only once
  the lifter has granted the new read: Health Connect's screen asks for it with the other reads when
  the import connects; a phone connected before 3.1.0 allows it in Health Connect's permissions for
  Spotter.
- The mapping is the general ACSM one, not fitted to tennis; in match play it is expected to read the
  same as the rating by feel or up to about two points above it [hr §3.3].

### 18.7 Acceptance

| # | Check | Measured by |
|---|---|---|
| T1 | A tennis entry with heart rate (138 ± 18 bpm, 75 min) and a profile of 60 / 185 shows "מאמץ לפי דופק 5 · קשה", the zones bar, the load and the footer with "60–185" | e2e `tennis-hr.spec.ts` |
| T2 | History shows "מאמץ לפי דופק 5" where a rating would be; with a rating, "מאמץ 3 (לפי דופק 5)" | e2e |
| T3 | The weekly load counts the unrated tennis from heart rate and says so; once rated by feel, the line goes | e2e |
| T4 | The rating by feel wins the load; both values stay on screen | e2e; `activityProgress.test.ts` |
| T5 | Without a maximum the entry says why and opens the setup check | e2e |
| T6 | The setup check lists every need with a state word; typing the maximum and resting values turns it to "Ready" | e2e; `tennisSetup.test.ts` |
| T7 | CR-10 anchors, every whole %HRR inside its ACSM band's words, monotonic mapping, Karvonen and %HRmax paths, gaps up to 60 s filled, gates (10 min, 50 %, 80 %), notes, age maximum, zones, Garmin Strength left out | `hrEffort.test.ts` |
| T9 | The rating by feel shows its word only on an anchor; the footer says the effort is an average and when readings were filled | `HrEffort.test.tsx` |
| T8 | he / en × dark / light at 360 × 640 and 412 × 915: no clipping, ranges read low–high, product names unbroken | gallery `TENNIS_SHOTS=<dir>` |

## 19. Version 3.2: three languages (D74–D76)

### 19.1 The choice

- Settings › General › Language and the first onboarding screen list עברית, English and Français, each
  in its own name. The onboarding title is followed by the same title in the two other languages.
- A fresh install opens in Hebrew, whatever the phone's language. An install from before 3.2 keeps the
  language it had; at start-up the database's `settings.locale` wins over the first paint's guess.
- The direction follows the language: Hebrew right to left, English and French left to right. Sheets,
  charts, the keypad, the calendar and every number isolate follow it.

### 19.2 French

- Every strings dict has `fr` with the shape of `en`: a missing key fails tsc.
  `src/i18n/locales.test.ts` checks the keys, arities, placeholders, French left as a copy of the
  English, and French typography.
- Typography: a no-break space before ":", a narrow no-break space before ";", "?", "!" and inside « »,
  the ’ apostrophe, "55 %", "1 h 30", 24 h times, n < 2 singular, month headings with a capital.
- Numbers on screen: a decimal comma and a narrow no-break space between thousands ("82,5", "51 408").
  The value inside an input and every file keep "82.5"; a typed comma still parses. The keypad's
  decimal key shows "," in French.
- Exercise text: `docs/research/fr/<id>.json` maps each localized path to its French;
  `scripts/build-exercises.mjs` merges it and `scripts/fr-content.mjs check` checks completeness,
  numbers, list lengths, typography and the 64-character cue line. `scripts/cue-lines.mjs` measures the
  French cue lines (two lines at most at 360 px).
- Stretches, routines, activities, the Garmin import labels, programs and anatomy carry `fr` in their
  data. Android has `values-fr`.

### 19.3 Exercise names (D75)

- One name, in the app's language, by its professional name (D66). In Hebrew the English name stays
  under it; English and French show no second name.
- Search matches the name and aliases in every language.

### 19.4 The watch (D76)

- The phone sends the exercise name and the weight label in the watch's language, and `lg` in every
  non-idle state.
- The watch's language is the app's. Settings › Watch and controls › "Watch in English" (off by
  default, shown when the app is not in English) puts the whole watch in English.
- The watch picks its own words from one table per language by `lg` (Connect IQ chooses resource
  languages by the watch's system language only). Before the first `lg` it uses its system language.

### 19.5 Acceptance

- The UX tour runs in he, en and fr (`UX_TOUR_LANG`) at 390 and 360 px; a native reader of each
  language finds no leftover, truncation, broken line or wrong direction.
- `watch-render.mjs --lang he,en,fr` renders every watch screen on the three sizes.
