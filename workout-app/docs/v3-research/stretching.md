# v3 research: stretching and mobility sessions (area d)

Area (d) of the v3 request: a stretching and flexibility session in Spotter. It covers:

- what the evidence says about static vs dynamic stretching, when to stretch, how long and how often;
- the tennis-specific mobility priorities;
- three session templates and the content list behind them;
- the guided experience: timed holds, per-side switching, auto-advance, sound and vibration cues;
- how to build it on top of focus mode, the rest timer and the watch link that already exist;
- whether each item needs a 3D clip or a still is enough.

Scope and labels:

- Date: 9 December 2026. Research and specification only. No app code, data or tests were changed;
  this file is the only file written.
- Starting point: the owner's earlier dossier
  `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/program-review/tennis-mobility.md`
  (dated 7 Dec 2026, fact-checked 8 Dec). Section 4 below re-checks its stretching claims.
- Code studied (branch `claude/workout-tracking-app-ls1czg`): `src/features/focus/{machine,controller,sessionPlan,useFocusController}.ts`,
  `src/features/focus/components/Hero.tsx`, `src/features/timer/{timerStore,api,cue,nativeSync,useKeepAwake}.ts`,
  `src/native/haptics.ts`, `src/core/types.ts`, `src/data/exerciseMeta.ts`, `src/demo3d/{CLIPS.md,clips/plank.ts,rig/pose.ts,still/*}`,
  `android/.../{WorkoutSession,WorkoutMirror,WorkoutWatch,WorkoutNotifications,GarminLink}.java`,
  `garmin/source/{Session,Feedback,Protocol}.mc`, `docs/V2-CONTRACTS.md` §5–7, and the sibling v3 files
  `garmin-recording.md`, `anatomy-rendering.md`, `regional-work.md`.
- Evidence labels:
  - **[V]**: checked in this session against an abstract, index record or official page, as returned by a
    web search.
  - **[V2]**: only a secondary summary was seen (a press release, review or app-store snippet).
  - **[R]**: carried from the owner's dossier and not re-checked in this session.
  - **[code]**: checked in this repository.
  - **[inferred]**: my own reasoning, design or estimate; it needs a test or a decision.
- Evidence grades for the training claims follow the dossier: **[A]** meta-analysis or consistent RCTs,
  **[A−]** meta-analysis with a material limit, **[B]** single or small RCTs, cohorts, mechanistic data,
  **[C]** expert practice, consensus or reasoning.
- **Access limits.** Direct page fetches from `pmc.ncbi.nlm.nih.gov` and `www.uni-bayreuth.de` failed
  (the hosts are outside this session's allowed network). PubMed, PMC and BMJ were also blocked for the
  dossier. So no full text was opened. Every number marked [V] comes from an abstract or index record
  surfaced by search. Those hosts have to be allowed in the session's network settings before a
  full-text check.

---

## 0. Recommendation (short)

1. **Ship three guided templates plus one optional micro-session** (§5):
   - **T1 pre-tennis dynamic warm-up**: 7.6–9.0 min, on court, hands-free on the watch, no static holds.
   - **T2 post-lift cool-down**: two variants of about 7 min, T2-A after workout A (upper) and T2-B after
     workout B (legs and pull).
   - **T3 standalone mobility**: 18.8 min, 1–2 times a week. This is the "third session" the owner asked
     for instead of a third lifting day.
   - **Optional "Quick 5"**: a 5-minute session for the four priority targets, on 3 or more other days.
2. **Dose rules** (§2.6):
   - Static holds default to **30 s**. Priority targets get **45 s**, or 2 PNF cycles.
   - Usually 1–2 sets. Sides alternate, dominant side first, and the dominant shoulder gets extra sets.
   - Aim at a clear stretch of about 6–7/10, never pain.
   - Static stretching goes **after** lifting or tennis, or on its own day. It never goes before
     lifting, and never as a long hold before serving or sprinting.
3. **Say plainly what stretching does** in the app's copy:
   - it raises range of motion **[A]** and lowers muscle stiffness;
   - it does **not** prevent injuries overall, speed recovery or build meaningful muscle **[A]/[C]**.
   The tennis value is targeted range: the dominant shoulder's internal rotation, hip rotation and
   extension, thoracic rotation, calves and wrists (§3).
4. **Build it as focus mode with an "auto" pace, not as a new engine** (§8). Each hold is a timed set
   with a `side`, and each side switch or move to the next item is a short "rest". Every change sits
   behind a per-exercise `pace: 'auto'` flag, so v2 strength sessions keep their exact behaviour. The
   additions are:
   - holds that count down, not up, and end on their own;
   - auto-start after the side-switch and transition countdowns;
   - pause and resume;
   - +10 s on a hold;
   - transitions that **do not** go through the global rest timer and its notifications;
   - a sub-cue inside PNF holds.
   Everything else is reused: storage, history, undo, skip, keep-awake, haptics, the beep, the native
   notification and the watch link.
5. **Cues** (§7.4). Each event gets its own short synthesised sound plus a haptic:
   - hold start;
   - the PNF "relax and go deeper" moment;
   - side switch;
   - next item (the existing A5-A5-E6 "rest over" beep);
   - done.
   A 3-2-1 tick is optional. Voice prompts are an opt-in phase-2 feature, because a Hebrew voice
   depends on the phone's speech engine. Spotter must never pause the owner's music.
6. **Screen-off behaviour** (§7.6):
   - Phase 1 keeps the screen on during guided sessions.
   - When the watch app is open, the watch keeps the session running with the phone screen off: it
     buzzes at each boundary and sends idempotent "auto" commands.
   - Without the watch, the session pauses when the app is hidden.
   - Phase 2 adds native auto-advance in the Android foreground service.
7. **Watch** (§9):
   - Additive keys on the existing `state` message: `au`, `lr`, `cu`, `pz`, `sw`, `sk`.
   - The watch counts down holds itself, with distinct vibration patterns.
   - In auto-paced sessions the buttons change: START pauses, DOWN skips, UP adds 10 s.
   - Stretch sessions are recorded as `training` / `flexibility_training` (FIT sub-sport 19), with one
     lap per item.
   - The pre-tennis warm-up is "guide only" (no recording) by default, so the owner can start Garmin's
     own Tennis activity straight after.
8. **Visuals: no new animated clips in v3.0** (§10). Every item is authored as a rig pose: a hold clip
   like `plank.ts`, built from a `side` parameter. It is shown during the session as a cached
   **still**, with arrows for simple dynamic moves and a 2–3-frame strip for multi-phase moves. On-court
   drills get text only. That is about 32 stills, roughly 10–12 dev-days including new floor and kneeling
   helpers and 4 small props. Animating everything would be about 25–35 dev-days **[inferred]**.
   Candidates for a later clip: 90/90, Cossack squat, world's greatest stretch.
9. **Effort** (§11): Phase 1 is about 27–34 dev-days, visuals included **[inferred]**. Phase 2 (screen-off
   native timing, voice, self-tests) is about 6–9 more, plus 3–4 for three animated clips.
10. **The dossier mostly holds up** (§4). The corrections that matter:
    - its 26–30-minute standalone session is trimmed to the 15–20 minutes requested;
    - "lead-hip IR deficit" is softened, because elite tennis players show no hip-rotation asymmetry
      (Ellenbecker 2007) but many have low hip IR on both sides (Moreno-Pérez 2016);
    - PNF contractions should be gentle (about 20%, 3–6 s);
    - static stretching right **before** lifting carries a small strength cost when done as a habit
      (ES −0.43; Thomas 2023), which strengthens the "after, not before" rule.

---

## 1. What exists today (from the code) [code]

| Piece | What it does today | What stretching needs |
|---|---|---|
| Focus state machine (`features/focus/machine.ts`, 790 lines) | Phases `ready → working → rest → done`. `TAP` starts and finishes sets. A `duration` exercise **counts up** in `working`, and `TAP` logs `at − phaseStartedAt` (`logValues`). `rest` counts down to `restEndsAt`, then runs overtime until a `TAP`. Rest length = the *from* exercise's `restSec` (`nextAfter`). There is undo, skip, jump and a native replay (`NATIVE`), but **no pause**. | Count-down holds that end on their own; an automatic start after a transition; pause and resume; per-side labels; separate switch and transition lengths |
| Hero (`components/Hero.tsx`) | `working` shows the set timer counting up. `BigLoad` shows `formatClock(durationSec)` for timed sets. | A countdown with a drain bar, a side badge and a cue line |
| Rest timer (`features/timer/timerStore.ts`, `api.ts`, `sync.ts`) | One global rest, as an absolute `endsAt` persisted in localStorage. Drives the RestDock, the Android rest notification and its alarm, and the "rest over" cue. | Must **not** fire for 5-second side switches: that would mean a notification and an alarm every 30 s |
| Cue (`timer/cue.ts`), haptics (`native/haptics.ts`) | A synthesised A5-A5-E6 beep (WebAudio, no asset) and `success()` haptics. Settings `restSound`, `restVibration`. | Four or five distinct short cues (§7.4) |
| Keep-awake (`timer/useKeepAwake.ts`) | Ref-counted and honours `settings.keepScreenOn`. | On for guided sessions |
| Native session (`WorkoutSession.java`, `WorkoutMirror.java`, `WorkoutNotifications.java`) | A foreground service (`specialUse`) with the ongoing notification. Its chronometer counts down (`setChronometerCountDown`). Mirrors the reducer for presses from the notification, music buttons and watch while JS is paused. Arms an exact alarm for the rest end (`setExactAndAllowWhileIdle`). Timed steps log `at − phaseStartedAt` (`WorkoutMirror` l. 529). | Pause and auto semantics mirrored natively (phase 2: native auto-advance) |
| Watch (`garmin/source/Session.mc`, `Feedback.mc`, `WorkoutWatch.java`) | Shows timed sets (`k: 'time'`, `d`). Counts the rest down locally from `rl` and vibrates at its end (`Feedback.restEnd`, `VibeProfile`). Commands `start`, `finish`, `skip`, `reps`, `undo`, `end`. The phone drops a repeated identical `cmd` within 1.5 s (`DEDUPE_MS`) but does not check `rv` for staleness. | A local hold countdown, patterns for switch, next and done, and auto commands that are safe against races |
| Data (`core/types.ts`, `data/exerciseMeta.ts`) | `LogType` includes `duration` (`plank` is the only built-in). `WorkoutSet` has no `side`. `ExerciseDef.category` is `compound` or `isolation`. Weekly volume is computed in `core/stats.ts` from `primary` / `secondary`. | `side` on a set, an exercise `kind`, `holdSec` and `sidePolicy` on a program slot, a session `kind` |
| 3D (`src/demo3d`) | `plank.ts` (99 lines) is an isometric hold shown as a slow breathing loop. `PoseStill` renders any clip frame offscreen to a cached image, with muscle tint, rings and arrows. The rig has: spine flex, lateral flexion and twist in two joints; FK arms with humeral rotation; FK legs with rotation; wrist flexion; root yaw, pitch and roll. It has **no scapular rotation** (`anatomy-rendering.md` §1.3). | A pose per item (§10) |

---

## 2. What the evidence says, and what the app may claim

### 2.1 Static vs dynamic: acute effects (right before activity)

- **Static stretching (SS) has a dose-dependent cost.**
  - Behm, Blazevich, Kay & McHugh 2016 (*APNM* 41(1):1–11), systematic review **[V, A]**:
    - holds of 60 s or more per muscle group cut performance by a mean −4.6%; shorter holds by −1.1%;
    - SS gave a moderate +2.2% benefit at long muscle lengths;
    - dynamic stretching (DS) gave small-to-moderate improvements when done within minutes of activity;
    - all forms raised ROM, typically for **under 30 min**.
  - Kay & Blazevich 2012 (*MSSE* 44(1):154–164) **[V]**: holds under 30 s had a pooled effect of −1.1%
    and no detrimental effect; holds of 30–45 s had no significant effect **[V2 for the 30–45 s
    detail]**. Harm appears mainly at 60 s or more.
  - Simic, Sarabon & Markovic 2013 (*Scand J Med Sci Sports* 23(2):131–148; 104 studies) **[V, A]**:
    - pooled strength −5.4% (95% CI −6.6 to −4.2%);
    - the smallest effects came with stretches of **45 s or less**;
    - SS should not be the *only* warm-up activity.
- **Inside a full warm-up, short static stretches do not matter.** Blazevich et al. 2018 (*MSSE*
  50(6):1258–1266; 20 male team-sport athletes; randomised crossover) placed 5 s SS, 30 s SS, DS or no
  stretching inside a full dynamic warm-up. No condition changed flexibility, sprint, jump or
  change-of-direction performance **[V, B]**.
- **Dynamic stretching.** It improves ROM and subsequent force, power, sprint and jump performance.
  Controlled DS is preferable to fast ballistic stretching (Opplert & Babault 2018, *Sports Med*
  48:299–325, review) **[V, B]**.
- **Tennis.**
  - Adding stretching to a 5-minute warm-up did not change serve speed or accuracy in 83 adults of
    mixed level (Knudson 2004, *JSCR* 18(3):654–656) **[V, B]**.
  - In 26 young elite players, dynamic and upper-limb plyometric warm-ups raised ball speed by 1–3%
    over a traditional warm-up, and SS changed nothing (Gelen 2012, *JSSM* 11(4):600–605) **[V, B]**.
  - In junior elite players, a dynamic warm-up gave faster 20 m sprints, higher jumps and faster, more
    accurate serves right after the warm-up and at 30 min of play (Ayala et al. 2016, *PLoS One*)
    **[V; authors R]**.

**For the app:** the pre-tennis template is dynamic and potentiating. A static hold before play is an
optional extra for one specific tight spot, capped at **30 s** and followed by dynamic items. That is
inside every review's "no meaningful cost" zone.

### 2.2 Chronic effects: range of motion and dose

- **Stretching raises ROM.**
  - Konrad et al. 2024 (*J Sport Health Sci* 13(2):186–194): stretch training for 2 weeks or more raises
    ROM. Static and PNF stretching beat dynamic and ballistic, and females gained more than males
    **[V, A]**.
  - Carried from the dossier **[R]**: overall ES 1.002 (95% CI 0.84–1.17), from 77 studies and 186 effect
    sizes; duration, intensity and frequency were not significant moderators. This session saw the
    77/186 counts only on a third-party copy.
- **Weekly time matters more than session time.** Thomas, Bianco, Paoli & Palma 2018 (*Int J Sports Med*
  39(4):243–254; 23 studies) **[V, A−]**:
  - static protocols gave larger gains than ballistic or PNF;
  - weekly frequency was positively associated with ROM;
  - the authors suggest **at least 5 min per week per muscle, on 5 or more days a week**.

  This partly conflicts with Konrad's null moderators, so the app treats 5 min a week as a soft target,
  not a threshold.
- **30 s is enough per hold.**
  - Bandy & Irion 1994 (*Phys Ther*; 57 adults): 30 s and 60 s hamstring holds beat 15 s and no
    stretching, and 30 s equalled 60 s **[V, B]**.
  - Bandy et al. 1997: 60 s was no better than 30 s, and 3 sessions a day were no better than 1 **[V, B]**.
  - A later study in adults over 65 favoured 60 s **[V2]**. That is not this owner.
- **A single session gives a small acute gain.** Behm et al. 2023 (*Sports Med Open* 9:107; 47 studies,
  110 effect sizes) **[V, A−]**:
  - ES 0.555 (95% CI 0.434–0.677) versus a non-active control;
  - technique, intensity, training status and sex did **not** moderate it;
  - hamstring and calf tests improved, the hip-adductor test did not;
  - GRADE: moderate.
- **Intensity.** Higher static-stretch intensities gave larger ROM gains in 8 studies, but the authors
  call for more research (Bryant et al. 2023, *J Funct Morphol Kinesiol* 8:37) **[V; authors V2]**. An
  earlier review could not define the role of intensity for lack of quality studies (Apostolopoulos
  et al. 2015) **[V2]**.

  **For the app:** "a clear stretch, about 6–7 out of 10, never pain" **[C]**.
- **Gains fade partly without practice.** After 2–6 weeks of stopping, part of the gain is lost
  (ES −0.41), but ROM stays above baseline (Konrad, Warneke et al. 2025, *Sports Med Open*; 13 studies)
  **[R; existence V]**.
- **Consensus.** The Delphi statement (Warneke … Wilke 2025, *J Sport Health Sci* 14:101067; 20 experts,
  ≥ 80% agreement) **[V]** agrees that stretching raises ROM and reduces stiffness. Its practical
  numbers, as reported in a press summary **[V2]**:
  - for a short-term ROM gain, at least **2 sets of 5–30 s**, whatever the technique;
  - to reduce stiffness over the long term, at least **4 min of static stretching, 5 times a week**.

### 2.3 PNF (contract-relax) parameters

- Sharman, Cresswell & Riek 2006 (*Sports Med*, review) **[V]**:
  - when a contraction of the target muscle is included, hold it **about 3 s at no more than 20% of
    maximal voluntary contraction**;
  - "active" PNF, which uses the opposing muscle, gives the largest ROM gains;
  - the classic explanation (autogenic or reciprocal inhibition) is not supported.
- Feland & Marin 2004 (*BJSM* 38(4):e18; RCT, 72 young men) **[V, B]**: 6-s contractions at 20%, 60% or
  100% of maximal contraction (3 per session, daily for 5 days) gave the same hamstring gains, all
  better than control.

**For the app:** one PNF cycle is a **5 s gentle push (about a quarter of your strength) → relax and
breathe out → 25 s deeper stretch**, 2–3 cycles. The sub-cue at 5 s is the only extra cue focus mode
needs (§8.3). This reconciles the dossier's "5 s at about 30%" with the 3–6 s, 20% evidence.

### 2.4 Strength, hypertrophy, recovery, injury

- **Before lifting.** In a meta-analysis of 35 studies (n = 1179) **[V, A−]**:
  - adding chronic stretching to resistance training had no overall effect on strength (ES −0.15, n.s.);
  - stretching done **before** resistance-training sessions had a small negative effect (k = 7,
    ES −0.43, p = 0.014);
  - the authors suggest stretching in sessions apart from lifting.

  (Thomas, Ficarra, Nunes et al. 2023, *JSCR* 37(5):1145–1156.) Static stretching alone raised dynamic
  strength a little (ES 0.33) **[V]**.
- **Hypertrophy and strength** **[V/R, A]**:
  - Chronic static stretching gives small strength gains (d = 0.30) and smaller hypertrophy gains
    (d = 0.20), mostly in untrained people and at high doses (Warneke et al. 2024, *Sports Med Open*
    10:45).
  - The Delphi panel agrees it does not contribute substantively to muscle growth.
- **Recovery.** Post-exercise stretching did not beat passive recovery for soreness at 24, 48 or 72 h,
  or for strength (Afonso et al. 2021, *Front Physiol* 12:677581; 11 RCTs, 10 meta-analysed, 229
  participants; about 70% at high risk of bias) **[V, A−]**.
- **Injury.**
  - Stretching programmes did not reduce sports injuries (RR 0.963, 0.846–1.095; Lauersen 2014)
    **[R, A]**. The Delphi panel calls it "not an all-encompassing injury-prevention strategy" **[V]**.
  - The possible exception is acute muscle strains in sprint-type activity when stretching sits inside a
    warm-up (Behm 2016) **[V, B weak]**.
- **Resistance training builds ROM too.** Full-range resistance training improves ROM about as much as
  stretching (Alizadeh 2023; Afonso 2021, *Healthcare*) **[R, A−]**. The owner's seated leg curl, pec
  deck, overhead triceps work and deep leg press already load long muscle lengths.

### 2.5 When to stretch: the decision table

| Moment | What to do | Why | Grade |
|---|---|---|---|
| Before tennis | Dynamic warm-up with potentiation (T1). An optional 30 s static hold for one tight spot, then dynamic items | Dynamic and plyometric warm-ups raise serve speed; static adds nothing; holds ≤ 30 s inside a full warm-up cost nothing | B / A |
| Before lifting | Dynamic RAMP warm-up (dossier §9.1). **No** routine static stretching | Habitual pre-lift stretching had a small strength cost (ES −0.43) | A− |
| Right after lifting | T2 cool-down, about 7 min, 30 s holds | Convenient and warm. No strength cost, but no recovery effect either; it is ROM practice | A− (no recovery effect) |
| After tennis | T3 or T2-B, or the Quick 5 | Same: convenient ROM practice | C |
| Standalone day | T3, 18–20 min | The owner's preferred "third session"; adds weekly stretch time where lifting does not reach | A / A− |
| Daily (optional) | Quick 5 on priority targets | Weekly time and frequency are associated with ROM gains | A− |

### 2.6 Dose rules the app adopts (defaults, all editable)

| Rule | Default | Source |
|---|---|---|
| Static hold | 30 s; 45 s for priority targets in T3 | Bandy 1994/1997 [B]; Thomas 2018 [A−] |
| Sets per side | 1 in T2, 1–2 in T3; dominant posterior shoulder +1 | Delphi (≥ 2 sets for a short-term effect) [C]; dossier §8.7 |
| PNF | 5 s gentle push → 25 s stretch, 2–3 cycles | Sharman 2006; Feland & Marin 2004 [B] |
| Intensity | "Clear stretch, 6–7/10, never pain, breathe slowly" | Bryant 2023 [B, inconclusive]; [C] |
| Pre-activity static hold | At most 30 s, always followed by dynamic items | Kay 2012, Simic 2013, Blazevich 2018 [A/B] |
| Weekly target | About 5 min per priority target per side (soft target) | Thomas 2018 [A−]; Delphi [C] |
| Side order | Alternate sides, dominant first, extra dominant sets at the end | [C], for even pacing and clarity |
| Retest | Every 6–8 weeks; add a set where nothing changed | dossier §9.3 [C] |

---

## 3. Tennis-specific mobility

### 3.1 Priorities

| Target | Why | Evidence | What the app does |
|---|---|---|---|
| **Dominant shoulder IR and total rotation (GIRD)** | Tennis players' dominant shoulder loses IR and gains ER (Ellenbecker 2002, 117 elite juniors: dominant TROM 149.1° vs 158.2°). "Pathological" GIRD = IR loss > 18–20° *plus* TROM loss > 5° (Manske 2013). The link to injury is mixed across overhead sports (Clarsen 2014 vs Hoppe 2022). | [R, B/C] | Cross-body stretch for both arms, extra sets for the dominant arm. Modified sleeper optional and off by default. **Never** stretch the dominant shoulder into more ER or horizontal abduction: pec stretch at low abduction only. |
| **Hip internal rotation** | Symptomatic professionals had a lead-hip IR deficit (Vad 2003) [R]. But in 147 elite players there was **no** side-to-side hip rotation difference, and asymmetry > 10° was uncommon (15% IR, 9% ER in males; Ellenbecker 2007, *AJSM* 35(8):1371) [V]. About **30% of elite males had hip IR under 25°** on both active and passive tests (Moreno-Pérez 2016, *Phys Ther Sport* 19:43–48; 81 males, 28 females) [V]. | B (descriptive) | 90/90 switches and IR lift-offs on both sides, and figure-4 for the external rotators. The self-test looks at **absolute** IR on each side, not a lead-hip rule. |
| **Thoracic rotation** | Strokes need trunk rotation, which spares the lumbar spine [C]. An 8-week multimodal programme in 22 young competitive players moderately raised thoracic mobility and serve velocity and accuracy, but stretching cannot be isolated from it (*Front Sports Act Living* 2023, 10.3389/fspor.2023.1128075) [V, B]. | C / B | Thread the needle (T2-A, T3), walking lunge with rotation (T1) |
| **Hip flexors and quadriceps** | Serve hip and trunk extension [C]. | C | Half-kneeling hip-flexor stretch with side reach (PNF in T3) |
| **Hamstrings** | Lunges and wide reaches [C]. The seated leg curl already loads them long [R]. | C (stretch ROM: A) | Supine strap hamstring (PNF in T3) |
| **Calf and ankle dorsiflexion** | Landings, lunges, running. Acute stretching gains in the calf were confirmed by Behm 2023 [V]. | C / A− | Wall calf with straight knee (gastrocnemius) and bent knee (soleus) |
| **Wrist flexors and extensors** | Forehand and backhand loading. For lateral elbow pain, stretching **plus** strengthening has moderate short-term support over ultrasound and friction massage (2013 *BJSM* systematic review) [V]. No prevention evidence exists. | C | Short wrist-flexor and wrist-extensor holds (T2-A, T3). Eccentric wrist work belongs in lifting, not here. |

### 3.2 Posterior shoulder: which stretch

- **Cross-body stretch (McClure 2007).** In people with posterior shoulder tightness, 15 per group: the
  sleeper stretch gained 12.4° of IR, not significantly different from control (p = 0.586) or from the
  cross-body group (p = 0.148). The cross-body stretch was more effective than no stretching. Its
  "+20°" figure was seen only in a secondary copy (*JOSPT* 37(3):108–114) **[V, B]**.
- **Head to head in tennis players (Anjupriya 2023).** 30 male recreational lawn-tennis players aged 20–35
  with an IR deficit over 15°. Modified sleeper vs modified cross-body, 3–5 repetitions once a day for
  4 weeks: both improved IR and DASH, no difference, **no control group** (*Sci Rep* 13:9124) **[V, B]**.
- **Meta-analysis (Iida 2025).** 6 studies, 255 overhead athletes with GIRD: stretching beat control by
  about 7° of IR (1–13°) and 6° of horizontal adduction (1–11°). Sleeper, or sleeper plus cross-body,
  was significant. Benefits were larger with at least 4 weeks of follow-up and in asymptomatic athletes.
  **No included study isolated the cross-body stretch** (*PM&R*, Epub Aug 2025; 2026;18(2)) **[V, A−]**.
- **Newer RCT (2025).** 24 adolescent baseball players (mean 11.6 y): cross-body alone vs cross-body
  plus sleeper, daily for 3 weeks. Cross-body stretching "alone or with sleeper" reduced posterior
  shoulder tightness. The between-group result was not seen (*Cureus*, PMID 41141136) **[V, B]**.
- **A 2024 review** (16 RCTs) rated the certainty that stretching reduces GIRD as *very low*
  (*Appl Sci* 14(16):7166) **[V]**.

**Choice for the app:**

- **Cross-body is the default** for both arms. It is better tolerated, shows a gain in every trial that
  tested it, and needs no lying down.
- **The modified sleeper is an opt-in add-on** for the dominant arm, pain-free only. The pooled
  significant effect came mainly from sleeper-based protocols, but the sleeper position can provoke
  anterior shoulder pain **[C]**.
- **This order rests on tolerance, not on proven superiority.**

### 3.3 Optional self-tests (phase 2)

These are the dossier's 6–8-weekly checks, stored as dated values so the app can show progress and
raise the dose where nothing changed:

- supine shoulder IR and ER at 90° abduction, with a phone inclinometer. Flag: IR loss > 18–20° *and*
  TROM loss > 5° vs the other side (Manske 2013) [R];
- seated hip IR on each side. Flag: under 25° (Moreno-Pérez 2016) [V, descriptive cut-off];
- knee-to-wall, each side;
- active knee extension;
- modified Thomas test.

The phone's motion sensor is enough for the first three **[inferred]**. These are self-checks, not
diagnoses. Pain, clicking or a big side difference means "see a physio", and the app should say so.

---

## 4. Verification of the earlier dossier (tennis-mobility.md)

| Dossier claim | Section | This check | Status |
|---|---|---|---|
| Behm 2016: ≥ 60 s −4.6%, < 60 s −1.1%; ROM gains last < 30 min; stretch inside a warm-up followed by dynamic activity | §8.1 (marked "not re-verified") | Abstract confirms all figures, plus SS +2.2% at long muscle lengths | **Verified** |
| "Short static holds (under 60 s) followed by dynamic work cost essentially nothing" | §1.6 | Consistent with Kay & Blazevich 2012. Simic 2013 puts the smallest effects at ≤ 45 s. Blazevich 2018 found no effect of 5 s or 30 s inside a full warm-up. | **Holds; app caps pre-activity holds at 30 s** |
| Behm 2023 acute ROM ES ≈ 0.56, "journal not confirmed" | §8.1 | *Sports Med Open* 9:107; 47 studies, 110 effect sizes; ES 0.555 (0.434–0.677); technique not a moderator; GRADE moderate | **Verified, journal added** |
| Konrad 2024: ES 1.002; static and PNF > ballistic or dynamic; females > males | §8.2 | Direction, technique and sex findings confirmed. ES and study counts seen only via the dossier and a third-party copy. | **Partly verified** |
| Thomas 2018: weekly time; static > ballistic and PNF; ≥ 5 min a week, ≥ 5 days | §8.2 | Confirmed | **Verified** |
| PNF: "5 s contract at about 30%, then 20–30 s stretch" | §9.3 | Sharman 2006: about 3 s at ≤ 20% MVC. Feland & Marin 2004: 6-s contractions at 20%, 60% and 100% equally effective. | **Adjusted** to a 5 s gentle (≈ 20–30%) push |
| Lead-hip IR deficit as a tennis priority (Vad 2003) | §8.7 | Ellenbecker 2007 found no hip-rotation asymmetry in 147 elite players; Moreno-Pérez 2016 found 30% of elite males with IR < 25° | **Softened**: check absolute IR on both sides |
| McClure 2007: sleeper +12.4°, n.s.; cross-body about +20° | §8.7 | Sleeper 12.4°, p = 0.586 vs control, p = 0.148 vs cross-body confirmed; cross-body "more effective than no stretching" confirmed; "+20°" still secondary only | **Mostly verified** |
| Iida 2025: IR +7° (1–13), horizontal adduction +6° (1–11); significant with sleeper or sleeper + cross-body | §8.7 | Confirmed; also no study isolated cross-body, and the benefit is larger with ≥ 4 weeks of follow-up | **Verified, detail added** |
| Anjupriya 2023 | §8.7 | Confirmed (Sci Rep 13:9124) | **Verified** |
| Afonso 2021 (*Front Physiol*): no recovery effect | §8.5 ("not re-verified") | Confirmed: 11 RCTs, 229 participants, null at 24, 48 and 72 h, about 70% at high risk of bias | **Verified** |
| Delphi 2025 | §8.4 | Confirmed (20 experts, ≥ 80%). Practical numbers added from the press summary [V2]. | **Verified + added** |
| Thoracic rotation priority [C] | §8.7 | One multimodal programme in young players improved thoracic mobility and serve | **Unchanged grade; B for the multimodal package** |
| Wrist stretches [C] | §8.7 | 2013 review: stretching + strengthening has moderate short-term support for lateral elbow pain (treatment) | **Unchanged for prevention** |
| Session of 26–30 min, 1–3 times a week | §9.3 | Owner asked for 15–20 min. Trimmed to 18.8 min by dropping the pec and lat items to T2-A and using 2 PNF cycles. | **Changed** |
| Not re-checked in this session | — | Lauersen 2014/2018, Alizadeh 2023, Afonso 2021 (*Healthcare*), Warneke 2024 subgroup details, Konrad/Warneke 2025 detraining numbers, Ellenbecker 2002, Manske 2013, Vad 2003, Clarsen 2014, Hoppe 2022 | **[R]** |

New evidence used here that the dossier did not have:

- Bandy 1994/1997 (30 s holds);
- Kay & Blazevich 2012 and Simic 2013 (acute dose);
- Blazevich 2018 (stretching inside a full warm-up);
- Opplert & Babault 2018 (dynamic stretching);
- Thomas et al. 2023 (stretching before lifting, ES −0.43);
- Feland & Marin 2004 and Sharman 2006 (PNF);
- Bryant 2023 (intensity);
- Ellenbecker 2007 and Moreno-Pérez 2016 (hips);
- the 2025 cross-body RCT;
- the 2023 thoracic programme.

---

## 5. Session templates

Timings come from a script (`scratchpad/stretching/timing2.py`). It counts a get-ready countdown before
each item and a switch gap between holds:

- T1: 5 s get-ready and 3 s switch;
- T2 and T3: 10 s get-ready and 5 s switch.

Items are ordered by body position (standing, then kneeling, then the floor), so the owner gets down
to the floor once. The first item starts on a tap.

### 5.1 T1: pre-tennis dynamic warm-up (on court, watch-first)

| # | Item | Dose | Time |
|---|---|---|---|
| 1 | Raise: jog, skips, side shuffle, carioca | 90 s; cue at 30 s and 60 s to change drill | 95 s |
| 2 | Front-to-back leg swings | 20 s per side (≈ 10 swings) | 48 s |
| 3 | Side-to-side leg swings | 20 s per side | 48 s |
| 4 | Walking lunge with rotation | 40 s (≈ 5 per side, alternating) | 45 s |
| 5 | Arm circles and cross-body swings | 30 s | 35 s |
| 6 | Band external rotation at the side *(needs a band)* | 25 s per side (≈ 12–15) | 58 s |
| 7 | Band pull-apart *(needs a band)* | 25 s (≈ 15) | 30 s |
| 8 | Single-leg balance | 15 s per side | 38 s |
| 9 | Pogo hops | 25 s (2 × 10) | 30 s |
| 10 | Split step + 3–5 m reactive sprint | 40 s (4–6 reps) | 45 s |
| 11 | Lateral bounds | 20 s (3 per side) | 25 s |
| 12 | Shadow strokes and serves, building speed | 40 s | 45 s |
| | **Total** | | **542 s = 9.0 min** (7.6 min without the band items) |

The template then hands over to mini-tennis, baseline rallying and serves at rising pace. The app does
not time those.

- Every item is time-boxed, so the whole warm-up runs hands-free from the watch.
- There are no static holds.
- Evidence: Gelen 2012, Ayala 2016 [B]; RAMP framework [C]. TennisReady (an unsupervised warm-up RCT in
  579 adult recreational players) was null with 8% good adherence [R]. So the app presents T1 as
  performance and readiness, **not** injury protection.

### 5.2 T2: post-lift cool-down (two variants, about 7 min)

**T2-A, after workout A (upper body):**

| # | Item | Dose | Time |
|---|---|---|---|
| 1 | Cross-body posterior shoulder | 30 s: dominant, non-dominant, dominant | 110 s |
| 2 | Low doorway pec stretch | 30 s per side | 75 s |
| 3 | Wrist-flexor stretch | 30 s per side | 75 s |
| 4 | Wrist-extensor stretch | 30 s per side | 75 s |
| 5 | Thread the needle | 6 slow reps per side | 63 s |
| | **Total** | | **398 s = 6.6 min** |

**T2-B, after workout B (legs and pull):**

| # | Item | Dose | Time |
|---|---|---|---|
| 1 | Cross-body posterior shoulder | 30 s, dominant only | 40 s |
| 2 | Wall calf, straight knee | 30 s per side | 75 s |
| 3 | Wall calf, bent knee | 30 s per side | 75 s |
| 4 | Half-kneeling hip-flexor stretch | 30 s per side | 75 s |
| 5 | Supine strap hamstring | 30 s per side | 75 s |
| 6 | Supine figure-4 | 30 s per side | 75 s |
| | **Total** | | **415 s = 6.9 min** |

Focus mode's done view offers it: "Cool-down (7 min)?". This keeps the owner's long lifting sessions
from growing beyond about 7 minutes.

### 5.3 T3: standalone mobility (15–20 min, 1–2 times a week)

| # | Item | Dose | Time |
|---|---|---|---|
| 1 | Easy raise: bike, rope or marching *(skip right after tennis)* | 60 s | 70 s |
| 2 | Cross-body posterior shoulder | 45 s: dominant, non-dominant, dominant | 155 s |
| 3 | Cossack squat (bodyweight or 4–8 kg goblet) | 2 × 30 s, alternating, 2 s pause at the bottom | 75 s |
| 4 | Wall calf, straight knee | 30 s per side | 75 s |
| 5 | Wall calf, bent knee | 30 s per side | 75 s |
| 6 | Wrist-flexor stretch | 30 s per side | 75 s |
| 7 | Wrist-extensor stretch | 30 s per side | 75 s |
| 8 | Half-kneeling hip flexor, **PNF** | 2 cycles per side (5 s push + 25 s stretch) | 145 s |
| 9 | Thread the needle | 6 slow reps per side | 63 s |
| 10 | 90/90 hip switches and IR lift-offs | 60 s | 70 s |
| 11 | Supine strap hamstring, **PNF** | 2 cycles per side | 145 s |
| 12 | Supine figure-4 | 45 s per side | 105 s |
| | **Total** | | **1128 s = 18.8 min** (17.6 min without the raise) |

Optional add-on: modified sleeper, dominant only, 2 × 30 s, pain-free. It adds 75 s, for 20.1 min in
total.

Alternates the owner can swap in:

- couch stretch for the hip flexor;
- kneeling bench lat stretch;
- world's greatest stretch or inchworm, for variety.

The Copenhagen, Nordic and band-ER prehab block from the dossier stays in the lifting days, not here,
to keep T3 under 20 min.

### 5.4 Weekly dose and the optional Quick 5

The plan is T3 twice a week plus T2-A and T2-B once each. Static seconds per side per week (PNF
counted as 25 s of stretch per cycle):

| Target | Seconds per side per week | With Quick 5 three times a week |
|---|---|---|
| Posterior shoulder, dominant | 270 s (4.5 min) | 450 s (7.5 min) |
| Posterior shoulder, non-dominant | 120 s | 120 s |
| Hip flexors | 130 s | 220 s |
| Hamstrings | 130 s | 220 s |
| Hip external rotators | 120 s | 120 s |
| Gastrocnemius / soleus | 90 s / 90 s | 90 s / 180 s |
| Wrist flexors / extensors | 90 s / 90 s | 90 s / 90 s |

**Quick 5** (300 s = 5.0 min):

- cross-body, dominant, 2 × 30 s;
- half-kneeling hip flexor, 30 s per side;
- supine hamstring, 30 s per side;
- wall calf with bent knee, 30 s per side.

Reading: only the dominant shoulder reaches Thomas 2018's 5-minute soft target without the Quick 5.
That matches the dossier's priorities, because lifting already loads hamstrings, pecs and calves at
long lengths [R]. The app shows a "minutes per target this week" line and suggests the Quick 5 when a
retest shows no change. It does not nag.

### 5.5 Progression

- **Weeks 1–2:** template defaults.
- **Weeks 3–6:** the app offers +15 s, or a 3rd PNF cycle, on the 2–3 tightest targets the owner marks.
- **Week 7 on:** retest (§3.3). Keep what improved, add a set to what did not.
- **Plateau:** expect one after 2–3 months [C].
- **After a break:** part of the gain fades within weeks, so the app nudges after 14 days without a
  mobility session [R].

---

## 6. Content list

### 6.1 Index

Kind:

- **S** = static hold;
- **P** = static with a PNF variant;
- **M** = controlled mobility reps;
- **D** = dynamic;
- **A** = activation or potentiation.

Side = which limb "right / left" refers to, the one being stretched or worked. **Dom+** = the dominant
side gets extra sets.

Visual (see §10):

- **St** = one still;
- **St+A** = still with a motion arrow;
- **Strip** = 2–3 stills;
- **—** = text only.

| # | id | Hebrew | English | Kind | Target | Default dose | Side refers to | Visual | Grade |
|---|---|---|---|---|---|---|---|---|---|
| 1 | `cross-body-shoulder` | מתיחת כתף אחורית ביד חוצה | Cross-body posterior shoulder stretch | S | Posterior shoulder (posterior cuff, capsule), shoulder IR | 30–45 s, Dom+ | the arm being pulled across | St | B |
| 2 | `sleeper-modified` *(opt-in)* | מתיחת סליפר מותאמת (שכיבה על הצד) | Modified sleeper stretch | S | Shoulder IR | 30 s, dominant only | the arm on the floor | St | A− (small) / caution C |
| 3 | `doorway-pec-low` | מתיחת חזה במשקוף, מרפק נמוך | Low doorway pec stretch | S | Pec major, at 45–60° abduction | 30 s | the arm on the frame | St | C |
| 4 | `kneeling-lat-bench` *(alt)* | מתיחת גב רחב בכריעה מול ספסל | Kneeling bench lat stretch | S | Lats, triceps long head, overhead flexion | 30–45 s, both arms | — | St | C |
| 5 | `half-kneeling-hip-flexor` | מתיחת מכופפי ירך בכריעה על ברך אחת | Half-kneeling hip-flexor stretch | P | Iliopsoas, rectus femoris, hip extension | 30 s, or PNF 2–3 cycles | the kneeling (back) leg | St | C (PNF technique A) |
| 6 | `couch-stretch` *(alt)* | מתיחת ספה (ארבע-ראשי ומכופפי ירך) | Couch stretch | S | Rectus femoris, hip flexors | 30–45 s | the leg against the wall | St | C |
| 7 | `supine-hamstring` | מתיחת ירך אחורית בשכיבה עם רצועה | Supine strap hamstring stretch | P | Hamstrings | 30 s, or PNF 2–3 cycles | the raised leg | St | B (Bandy) / A (PNF technique) |
| 8 | `figure-4` | מתיחת "ארבע" בשכיבה | Supine figure-4 stretch | S | Glutes, deep hip external rotators | 30–45 s | the crossed leg | St | C |
| 9 | `calf-wall-straight` | מתיחת שוק בקיר, ברך ישרה | Wall calf stretch, straight knee | S | Gastrocnemius | 30 s | the back leg | St | C (acute calf gains: A−) |
| 10 | `calf-wall-bent` | מתיחת שוק בקיר, ברך כפופה | Wall calf stretch, bent knee | S | Soleus, ankle dorsiflexion | 30 s | the back leg | St | C |
| 11 | `wrist-flexor` | מתיחת כופפי שורש כף היד | Wrist-flexor stretch | S | Wrist and finger flexors | 30 s | the stretched arm | St (close) | C |
| 12 | `wrist-extensor` | מתיחת פושטי שורש כף היד | Wrist-extensor stretch | S | Wrist extensors (ECRB) | 30 s | the stretched arm | St (close) | C (with strengthening, treatment: B) |
| 13 | `thread-the-needle` | השחלת מחט (סיבוב גב עליון בשש נקודות) | Thread the needle (quadruped T-spine rotation) | M | Thoracic rotation | 6 slow reps per side | the arm that threads under | Strip (2) | C |
| 14 | `hip-90-90` | 90/90 לירכיים: החלפות והרמות | 90/90 hip switches and IR lift-offs | M | Hip IR and ER | 60 s (8 switches + 5 lift-offs per side) | alternates | Strip (3) | C (hip-IR relevance: B) |
| 15 | `cossack-squat` | סקוואט קוזאק | Cossack squat | M (loaded) | Adductors, hip and ankle at end range | 2 × 30 s, alternating | alternates | Strip (2) | A− (resistance training builds ROM) |
| 16 | `raise-court` | חימום: ריצה קלה, דילוגים, צעדי צד וקריוקה | Raise: jog, skips, side shuffle, carioca | D | Temperature, footwork | 90 s | — | — | C |
| 17 | `raise-easy` | חימום קל: אופניים, חבל או הליכה במקום | Easy raise: bike, rope or marching | D | Temperature | 60 s | — | — | C |
| 18 | `leg-swing-sagittal` | הנפות רגל קדימה-אחורה | Front-to-back leg swings | D | Hip flexors, hamstrings (dynamic) | 20 s per side | the swinging leg | St+A | B (DS) |
| 19 | `leg-swing-frontal` | הנפות רגל לצדדים | Side-to-side leg swings | D | Adductors, abductors (dynamic) | 20 s per side | the swinging leg | St+A | B |
| 20 | `lunge-rotation` | מכרע הליכה עם סיבוב גו | Walking lunge with rotation | D | Hip flexors, thoracic rotation | 40 s | alternates | Strip (2) | B |
| 21 | `arm-circles` | סיבובי ידיים והנפות ידיים חוצות | Arm circles and cross-body swings | D | Shoulder | 30 s | — | St+A | C |
| 22 | `worlds-greatest` *(alt)* | "המתיחה הגדולה בעולם" | World's greatest stretch | D | Hip flexors, adductors, thoracic rotation | 3 per side | the front leg | Strip (3) | C |
| 23 | `inchworm` *(alt)* | הליכת תולעת | Inchworm | D | Hamstrings, shoulders | 3 reps | — | Strip (3) | C |
| 24 | `band-er-0` | סיבוב חיצוני עם גומייה, מרפק צמוד לגוף | Band external rotation at the side | A | Infraspinatus, teres minor | 25 s per side | the working arm | St+A | B (transfer) |
| 25 | `band-pull-apart` | פתיחת גומייה | Band pull-apart | A | Rear delts, mid and lower traps | 25 s | — | St+A | C |
| 26 | `single-leg-balance` | שיווי משקל על רגל אחת | Single-leg balance | A | Ankle and hip control | 15 s per side | the standing leg | St | A (as a programme) |
| 27 | `pogo` | ניתורי פוגו | Pogo hops | A | Calf and Achilles stiffness, potentiation | 25 s | — | — | B |
| 28 | `split-step-sprint` | ספליט-סטפ וזינוק קצר | Split step and short reactive sprint | A | Reaction, acceleration | 40 s | — | — | B |
| 29 | `lateral-bound` | ניתורים לצדדים | Lateral bounds | A | Lateral push-off | 20 s | — | — | B |
| 30 | `shadow-strokes` | חבטות צל והגשות צל | Shadow strokes and serves | A | Stroke rehearsal, upper-body potentiation | 40 s | — | — | B (Gelen 2012) |

The Hebrew names are drafts for the owner's review **[inferred]**. The cue texts below are English. The
content phase writes the he/en pairs in the v2 cue format (`docs/research/cues/<id>.json`, with `richCues`).

### 6.2 Item details

Every static item also carries the general rules in §6.3. Grades and sources are in §6.1 and §2–3.

**1. Cross-body posterior shoulder**
- **Cues:**
  - Stand tall. Bring the arm across at shoulder height and hold above the elbow with the other hand.
  - Keep the shoulder blade back and down; do not let it slide forward.
  - Pull gently until you feel the back of the shoulder, not the front.
- **Contraindications:**
  - a pinch at the front or top of the shoulder: lower the arm, or stop;
  - recent dislocation or instability;
  - acute shoulder pain.
- **Evidence:** McClure 2007 [V, B]; Anjupriya 2023 [V, B]; 2025 RCT [V, B].

**2. Modified sleeper (opt-in)**
- **Cues:**
  - Lie on the stretching side, rolled back 20–30° (the "modified" part).
  - Elbow at shoulder height, bent 90°.
  - With the other hand, ease the forearm toward the floor, very gently.
- **Contraindications:**
  - any anterior shoulder pain, impingement signs or instability;
  - stop if it pinches.
- **Evidence:** Iida 2025 (sleeper-based protocols significant, about 7°) [V, A−]; caution [C].

**3. Low doorway pec**
- **Cues:** forearm on the frame with the elbow **below** shoulder height (45–60°); step through gently;
  keep the ribs down.
- **Contraindications:** anterior instability; tingling into the hand.
- **Evidence:** [C].
- **Note:** never at 90° abduction on the dominant side (dossier §8.7).

**4. Kneeling bench lat (alternate)**
- **Cues:** elbows on the bench, hands together; sit the hips back; let the chest sink; breathe into the
  side ribs.
- **Contraindications:** shoulder pain overhead.
- **Evidence:** [C].

**5. Half-kneeling hip flexor (PNF in T3)**
- **Cues:**
  - Kneel on a pad. Tuck the pelvis and squeeze the back-leg glute.
  - Shift forward only until the front of the hip pulls.
  - Reach the same-side arm up and over.
  - **PNF:** press the back knee down into the floor gently for 5 s, relax, breathe out, shift a little
    further.
- **Contraindications:**
  - knee pain on the pad;
  - low-back pain when you arch: keep the pelvis tucked.
- **Evidence:** [C]; PNF technique [A].

**6. Couch stretch (alternate)**
- **Cues:** back knee near the wall, shin up the wall; tuck the pelvis; stay upright only as far as
  comfortable.
- **Contraindications:** kneecap or knee pain (deep knee flexion).
- **Evidence:** [C].

**7. Supine strap hamstring (PNF in T3)**
- **Cues:**
  - Lie on your back with a strap or towel around the foot and the other leg straight.
  - Raise the leg with the knee *almost* straight until you feel the back of the thigh.
  - **PNF:** press the heel into the strap gently for 5 s, relax, breathe out, draw the leg a little
    closer.
- **Contraindications:**
  - tingling or burning down the leg (nerve tension): bend the knee, ease off;
  - a recent hamstring strain: wait until it is cleared.
- **Evidence:** Bandy 1994/1997 [V, B]; Feland & Marin 2004 [V, B].

**8. Supine figure-4**
- **Cues:** cross the ankle over the opposite knee, foot flexed; pull the bottom thigh toward you; keep
  the pelvis flat.
- **Contraindications:** knee pain (keep the ankle flexed and the knee out of torsion); a hip pinch at
  the front.
- **Evidence:** [C].

**9–10. Wall calf, straight and bent knee**
- **Cues:**
  - Hands on the wall, back heel down, toes forward.
  - Straight knee for the gastrocnemius; bend the back knee for the soleus.
  - Keep the arch from collapsing.
- **Contraindications:** Achilles pain at the heel insertion (avoid deep dorsiflexion) [C]; recent calf
  strain.
- **Evidence:** Behm 2023 (acute calf gains) [V, A−]; otherwise [C].

**11–12. Wrist flexor and wrist extensor**
- **Cues:**
  - Elbow straight.
  - Flexors: palm forward, pull the fingers back gently.
  - Extensors: make a soft fist, palm down, bend the wrist down and turn it slightly in.
  - 30 s, no pain.
- **Contraindications:**
  - acute lateral or medial elbow pain: gentle only;
  - ulnar-sided wrist pain or ECU snapping: avoid forced extension with ulnar deviation.
- **Evidence:** [C]; treatment context: 2013 *BJSM* review [V].

**13. Thread the needle**
- **Cues:**
  - On hands and knees, hips over knees.
  - Slide one arm under the body palm-up, shoulder toward the floor.
  - Then open it toward the ceiling, following the hand with your eyes.
  - Move slowly; breathe out at the end of the range.
- **Contraindications:** wrist or knee pain: use fists or a cushion; acute back pain.
- **Evidence:** [C].

**14. 90/90 switches and IR lift-offs**
- **Cues:**
  - Sit with both knees bent at 90°, one in front and one to the side.
  - Switch sides by turning the knees over without using your hands, if you can.
  - **Lift-off:** lift the back foot a few centimetres, keeping the knee down.
- **Contraindications:** a hip pinch at the front: reduce the range; knee pain from rotation.
- **Evidence:** [C]; hip IR relevance: Vad 2003 [R], Moreno-Pérez 2016 [V].

**15. Cossack squat**
- **Cues:**
  - Wide stance. Sit into one hip with that heel down; the other leg straight, toes up.
  - Pause 2 s at the bottom.
  - Use a goblet weight only if it is pain-free; raise the heel on a plate if the ankle is limited.
- **Contraindications:** knee or hip pain; groin strain in the last weeks.
- **Evidence:** resistance training builds ROM (Alizadeh 2023) [R, A−].

**16–17. Raise**
- **Cues:** easy, conversational pace; change the drill at each cue.
- **Contraindications:** none specific.
- **Evidence:** RAMP framework [C].

**18–19. Leg swings**
- **Cues:** hold the fence; controlled swings that grow over the set; stay tall; no bouncing at the end.
- **Contraindications:** recent hamstring or groin strain: smaller range.
- **Evidence:** DS [V, B].

**20. Walking lunge with rotation**
- **Cues:** long step; rotate the chest **toward the front leg**; keep the front knee over the foot.
- **Contraindications:** knee pain on lunging.
- **Evidence:** DS [B].

**21. Arm circles and cross-body swings**
- **Cues:** small circles growing to large, both directions, then relaxed swings across the chest.
- **Contraindications:** shoulder pain overhead: keep below shoulder height.
- **Evidence:** [C].

**22. World's greatest stretch (alternate)**
- **Cues:** lunge; drop the same-side elbow toward the instep; rotate that arm up to the sky; then
  straighten the front leg.
- **Contraindications:** knee or back pain.
- **Evidence:** [C].

**23. Inchworm (alternate)**
- **Cues:** hinge down, walk the hands out to a plank, walk the feet in with the knees soft.
- **Contraindications:** wrist or back pain.
- **Evidence:** [C].

**24. Band external rotation at the side**
- **Cues:** towel between elbow and ribs; rotate the forearm out slowly; 2 s back in.
- **Contraindications:** pain on rotation.
- **Evidence:** part of the OSTRC shoulder programme (elite handball) [R, B, transfer].

**25. Band pull-apart**
- **Cues:** arms straight at chest height; pull the band to the chest by squeezing the shoulder blades;
  no shrug.
- **Contraindications:** none specific.
- **Evidence:** [C].

**26. Single-leg balance**
- **Cues:** soft knee; eyes forward. Progress with eyes closed or a head turn.
- **Contraindications:** none.
- **Evidence:** balance programmes cut ankle sprains, mostly after a previous sprain [R, A]. One
  warm-up set is not that programme.

**27. Pogo hops**
- **Cues:** stiff ankles, quick contacts, small height.
- **Contraindications:** Achilles or calf pain; knee pain.
- **Evidence:** potentiation [B].

**28. Split step and short reactive sprint**
- **Cues:** split step as if the opponent hits; sprint 3–5 m to the side you choose; walk back.
- **Contraindications:** any lower-limb pain.
- **Evidence:** [B, junior studies].

**29. Lateral bounds**
- **Cues:** push off the outside leg; stick the landing for 1 s.
- **Contraindications:** ankle instability without balance work yet.
- **Evidence:** [B].

**30. Shadow strokes and serves**
- **Cues:** forehand, backhand, serve, from 50% to 90% speed.
- **Contraindications:** shoulder pain on the serve.
- **Evidence:** Gelen 2012 (dynamic and plyometric upper-limb warm-up raised ball speed) [V, B].

### 6.3 General safety rules (shown once per template, and in "?" sheets)

- Stretch to a clear pull (6–7/10), never pain. Breathe slowly. No bouncing in static holds.
- Stop and skip the item on:
  - sharp or pinching pain;
  - tingling, numbness or burning;
  - joint clicking with pain.
- Skip the area for now after:
  - an acute strain or sprain (first days);
  - a recent fracture or surgery.

  Follow the physio's plan instead [V2: Physiopedia, NFPT].
- Hypermobile joints: work in the mid-range and prefer the loaded items (Cossack, 90/90) to long
  passive holds [V2].
- Before serving or sprinting: no static hold longer than 30 s, and always dynamic items after it.
- The app's copy never says "prevents injury". It says "range of motion and how your body feels".

---

## 7. Guided UX

### 7.1 Flow (auto pace)

```
[Template card] --Start--> [Get ready: item 1, still, cue, 10 s] --auto--> [HOLD right 0:30 ▼]
   --auto--> [Switch: "Left side" 5 s] --auto--> [HOLD left 0:30 ▼]
   --auto--> [Next: item 2 card, 10 s] --auto--> [HOLD ...] ... --> [Done: summary]

Any time:  Pause / Resume   ·   +10 s (hold or countdown)   ·   Skip (end this hold or countdown now)
           Back (undo the last step)   ·   Menu: jump to an item, end session
PNF hold:  0–5 s "Push gently into the strap"  →  cue  →  5–30 s "Relax, breathe out, go deeper"
Reps item: "6 slow reps, right side" with an optional soft pacing tick; tap Done (or a time box)
```

### 7.2 Screens (reusing focus-mode components)

- **Get ready / transition card.** This is focus mode's `rest` phase in auto pace. It shows:
  - the item name;
  - the **side as a word** ("ימין" / "Right") plus a badge on the still;
  - the still (§10);
  - the first cue;
  - the equipment ("strap or towel");
  - the countdown (FitLine numerals, DrainBar).

  Tap = start now.
- **Hold screen.** This is the `working` phase. It shows:
  - a big **countdown** (Hero / FitLine at hero size, tabular numerals);
  - a drain bar;
  - the side badge;
  - "Set 1/2";
  - one cue line that rotates every 10–15 s through the item's 2–3 cues;
  - a small still in the corner.

  The big button area is split into Pause and Skip (the 55–60% lower-screen rule from the v2 audit
  stays). +10 s sits beside the countdown.
- **Switch screen.** The countdown plus "Switch: Left side". Words only, no left/right arrows: arrows are
  ambiguous in RTL and in a mirrored still.
- **Done.** Reuses `DoneView`:
  - total time;
  - items done and skipped;
  - per-target seconds per side this session and this week, against the soft target (§5.4);
  - "Felt tight today" chips per target, which feed the progression in §5.5;
  - with the watch: average heart rate (area b).
- **Large text.** `useLargeText` mode for reading from 1–2 m away on the floor.

### 7.3 Controls

| Control | Hold (`working`) | Countdown (`rest`) | Notes |
|---|---|---|---|
| Tap the big area / Pause | pause / resume | pause / resume | A paused hold freezes; the elapsed time excludes the pause |
| Skip | end the hold now (logs the time held) | start the next hold now | Same as today's TAP semantics |
| +10 s | extend this hold | extend this countdown | Like ±15 on the rest dock |
| Back (undo) | — | return to the previous hold (restores it) | Existing UNDO |
| Menu | jump to an item, end the session | same | Existing JUMP_TO / FINISH |
| Volume keys | — | — | Not used: they control music |

### 7.4 Cues

Settings reuse `restSound` and `restVibration`, relabelled "Timer sounds" and "Timer vibration".
There are two new toggles: 3-2-1 ticks (off by default) and voice (off by default, phase 2).

| Event | Phone sound (WebAudio, synthesised, no asset) | Phone haptic | Watch (`Attention.vibrate`) | Voice (opt-in) |
|---|---|---|---|---|
| Hold starts | one short high tone (≈ 1.3 kHz, 80 ms) | `tap` | 1 short (≈ 200 ms) | "Right side, 30 seconds" |
| PNF: push → relax | one soft mid tone | `select` | 1 short | "Relax, breathe out, go deeper" |
| Last 3 s of a hold (opt.) | quiet ticks | none | none | none |
| Hold ends → side switch | two tones, down then up | double `tap` | 2 short | "Switch: left side" |
| Countdown ends → next item | the existing A5-A5-E6 beep (`playRestOverBeep`) | `success` | 1 long (≈ 600 ms) | "Next: hip flexor, right" |
| Session done | the beep plus a rising tone | `success` | 3 long | "Done" |

**Audio rules:**

- Short tones mix over the owner's music, never taking exclusive audio focus. Reviewers of a leading
  stretch app complain that its timer sounds stop other audio, and ask for a beep at transitions and
  for voice cues **[V2]**.
- Whether WebAudio in the Android WebView ducks or pauses Spotify is **[inferred]**. Test it on the
  owner's phone.
- No Android notification is posted per hold (a hold is far too frequent for that). The ongoing
  notification only updates.

**Voice (phase 2):**

- Plugin: `@capacitor-community/text-to-speech`. Version 8.0.0 exists **[V]**; its Capacitor 8 peer
  dependency was not confirmed.
- A Hebrew voice depends on the phone's speech engine. A 2021 developer report says Google's engine did
  not speak Hebrew for them **[V2]**.
- So the app falls back to English voice or tones only, and says why in Settings.

### 7.5 Side order and the dominant side

- New setting `dominantHand: 'right' | 'left'`, asked the first time a stretch template starts. It is
  shared with tennis logging in area (c).
- **Order:** dominant first, then alternate. Extra dominant sets come at the end. Example, cross-body in
  T3: D, N, D.
- Each item defines what "side" refers to (column "Side refers to" in §6.1). The hold screen says it in
  words: for the hip-flexor stretch, "Right: right knee on the floor".

### 7.6 Interruptions and screen-off

- **Phase 1 (JS-driven):**
  - Guided sessions keep the screen on (`useKeepAwake`, on by default for stretch sessions).
  - The **watch** (when its app is open) counts down locally, buzzes at each boundary and sends
    idempotent auto commands (§9.2). So a session survives the phone screen turning off.
  - **Without a watch, the session pauses when the app is hidden.** On return, a sheet offers:
    "Continue from Hip flexor · left (paused 2:10)" or "Jump to where the plan would be now". The
    default is *continue*: JS timers are throttled or stopped when the WebView is backgrounded **[V2]**,
    so the owner heard no cues while away.
- **Phase 2 (native):** the native mirror gains the same auto semantics and runs boundaries inside the
  existing foreground service, with sounds and vibration. Then a stretch session works with the screen
  off and no watch. Doze facts **[V]**:
  - `setAlarmClock()` alarms fire normally;
  - `setExactAndAllowWhileIdle()` is the documented way to fire during Doze. A per-app frequency limit
    exists in Android's documentation history, but its current value was not confirmed here.

  Boundaries every 30–45 s therefore need either a partial wake lock held by the foreground service for
  the session's length, or one alarm per boundary. Which works on the owner's phone is **[inferred]**:
  test it with the screen off for 20 minutes.
- **Phone call or app switch:** the session pauses automatically (visibility hidden, without a watch).
  With a watch it keeps going, and the watch's START pauses it.

### 7.7 RTL and Hebrew

- Sides are always words ("ימין / שמאל"), never arrows.
- Numbers and times use `bidiSafe` / `ltrRun` (`timer/bidi.ts`).
- Stills are not mirrored for RTL: a mirrored figure would swap the body side.
- Watch names follow `watchLanguage`, since watch fonts may lack Hebrew.

### 7.8 Logging, history and schedule

- A stretch session is a normal `Session` with `kind: 'stretch'`. The list of activity kinds belongs to
  area (c).
- Each hold is a `WorkoutSet` with `logType: 'duration'`, `durationSec` = the time actually held, and
  the new `side`. Reps items log reps.
- History shows a compact card: template, minutes, items, per-target seconds per side.
- **Weekly muscle volume is unaffected.** Stretch definitions keep `primary: []` / `secondary: []` and
  carry a separate `stretched: MuscleId[]`. `core/stats.ts` counts only `primary` and `secondary`
  **[code; verify the empty-array path in its tests]**.
- **Schedule.** Templates are `ProgramWorkout`s with `kind: 'stretch'`, so the v2 weekday schedule,
  reminders and "trained today" logic work without changes. A design decision: does a stretch session
  count as "trained" for a lifting day? Recommended: no. It counts for its own slot only.
- **T2 is linked**, not merged. The cool-down is a separate stretch session that stores
  `afterSessionId`. Focus mode's done view offers it. History shows it under the lifting session.

---

## 8. Architecture: reusing focus mode and the timer

### 8.1 Options

| | A. Extend focus mode with `pace: 'auto'` (**recommended**) | B. A separate "timeline" engine, sharing the UI |
|---|---|---|
| Storage, history, backup, undo, skip, jump, classic view | reused | must be rebuilt or adapted |
| Native notification and watch | reused: steps already carry `durationSec` and `restAfterSec`, and the watch already shows timed sets | new message shapes |
| Risk to v2 strength sessions | low if every new branch is behind `pace === 'auto'` | none |
| New logic | pause, resume, auto edges, hold extension, transition length, side labels, quiet rests | the whole engine, plus a new native mirror |
| Estimated logic cost | 3–4 dev-days + native parity 2–3 | 5–7 + native 4–5 **[inferred]** |

Option B's advantage is a simpler mental model: a guided session is a deterministic timeline. A
adopts that advantage where it matters by making the auto edges **pure and time-stamped** (§8.3), so
replaying them is deterministic.

### 8.2 Data model additions (all additive; no Dexie index change)

```ts
// core/types.ts (sketch)
type ExerciseKind = 'strength' | 'stretch' | 'mobility' | 'drill'     // ExerciseDef.kind?, default 'strength'
type Side = 'left' | 'right'
interface ExerciseDef {
  kind?: ExerciseKind
  perSide?: boolean
  sideRef?: LocalizedText            // "the kneeling leg"
  stretched?: MuscleId[]             // what the still tints; never counted as volume
  hold?: { defaultSec: number; pnf?: { pushSec: number; cue: LocalizedText } }
  equipmentNote?: LocalizedText      // "strap or towel"
}
interface WorkoutSet      { side?: Side | null }
interface ProgramExercise { pace?: 'manual' | 'auto'; holdSec?: number; transitionSec?: number;
                            sidePolicy?: 'both' | 'dominant-extra' | 'dominant-only'; extraDominantSets?: number }
interface ProgramWorkout  { kind?: 'strength' | 'stretch' }
interface Session         { kind?: string /* owned by area (c) */; afterSessionId?: string; templateId?: string }
interface Settings        { dominantHand?: 'right' | 'left'; guidedTicks?: boolean; guidedVoice?: boolean }
```

A per-side slot expands to sets when the session starts:

- `sidePolicy: 'both'` with 2 sets → D, N, D, N;
- `'dominant-extra'` with 2 + 1 → D, N, D.

The order and labels therefore live in the data, and the machine only reads `PlanSet.side`.

### 8.3 Focus-machine changes (contract level)

1. `PlanExercise`: `pace`, `transitionSec`, `perSide`. `PlanSet`: `side`, `cueAt?: number[]` (PNF:
   `[5]`).
2. `FocusCursor`: `pausedAt?: number` and `holdSec?: number` (the target including +10 s).
3. New events:
   - `PAUSE {at}`.
   - `RESUME {at}`: shifts `phaseStartedAt` and `restEndsAt` by the pause length.
   - `ADJUST_HOLD {deltaSec, at}`.
   - `AUTO {at, setId, edge: 'end' | 'start'}`. It is applied only when `cursor.setId === setId` and
     the phase matches the edge (`end` needs `working`, `start` needs `rest`). Otherwise it is a no-op,
     which makes it **idempotent**.
4. `AUTO end` reuses the working → rest branch of `tap()`. `AUTO start` reuses the rest → working
   branch. `logValues` stays the same: the duration is `at − phaseStartedAt`, already net of pauses
   because of the shift.
5. `nextAfter`: when the next set belongs to another exercise and the from-exercise is auto-paced, the
   rest is `transitionSec`; otherwise `restSec` (the switch). v2 behaviour is unchanged for manual pace.
6. New selector `autoDue(plan, state) → { at, edge, setId } | null`:
   - `working` + auto + not paused → `phaseStartedAt + holdSec·1000`;
   - `rest` + auto → `restEndsAt`.
7. Effects: an auto-paced rest emits `startRest` with **`quiet: true`**. The controller then does not
   call the global `startRest()` (no RestDock, no rest notification or alarm, no "rest over"
   notification). It only schedules the cue.
8. Native commands, additive: `pause`, `resume`, `adjustHold` (`v` = ± s), `autoEnd` / `autoStart`
   (with the set id). `NativeCommand` gains an optional `id?: string` for the set id.

### 8.4 Controller and cues

- `useFocusController` keeps **one** timeout for `autoDue(...).at`. When it fires, it dispatches `AUTO`
  with `at = due.at`, not `Date.now()`, so a logged hold equals its target and tests are deterministic.
- On resume after a background gap:
  - with a watch, it drains native commands first (the watch may already have advanced);
  - without a watch, it applies the pause-on-hide policy (§7.6).
- Cue scheduling is derived from the state, as the rest cue is today (`finishedAt`):
  - `hold start` on entering `working`;
  - `push→relax` at `phaseStartedAt + cueAt[i]`;
  - `switch` or `next` on entering `rest`, by whether the next set has the same exercise;
  - `done`.
- `timer/cue.ts` gains `playGuidedCue(kind)` with the tones in §7.4 (same WebAudio approach, 8 ms ramps).

### 8.5 Rest timer: what is reused, what is bypassed

- **Reused:**
  - `cue.ts` (WebAudio context and unlock);
  - `haptics`;
  - `useKeepAwake`;
  - `useLargeText`;
  - `DrainBar`;
  - `formatClock`;
  - the bidi helpers;
  - the timer settings.
- **Bypassed for auto-paced rests:**
  - the `useTimer` store and `startRest()`;
  - the RestDock;
  - `RestTimerNotifications` and its alarm.

  A 5-second switch must not create a rest notification and alarm every 30 s, and the global store
  allows only one rest at a time.
- **Manual-paced items inside a stretch template** (for example Cossack with a real rest) still use the
  normal rest timer.

### 8.6 Native session (Android)

- `toSessionPlan` steps gain `side` and `pace`, and `durationSec` is the hold target.
- `WorkoutMirror` mirrors `pause`, `resume`, `adjustHold` and `autoEnd` / `autoStart` exactly as the
  reducer does, with the same idempotence rule. The existing parity tests (`WorkoutMirrorTest`,
  `WorkoutWatchTest`) extend naturally.
- **Notification while stretching:**
  - "Hip flexor · Right · 0:23", with the existing countdown chronometer;
  - buttons [Pause / Resume] [Skip];
  - no per-hold alert;
  - the rest-end alert is suppressed for quiet rests.
- **Phase 2:** native auto-advance plus native cues (SoundPool or `ToneGenerator`, Vibrator) inside the
  foreground service, as in §7.6.

### 8.7 Tests to add

- Machine:
  - pause and resume shift `phaseStartedAt` and `restEndsAt`;
  - `AUTO` idempotence (a stale `setId`, the wrong phase);
  - `transitionSec` vs switch;
  - dominant-extra expansion order;
  - the logged duration after a pause;
  - +10 s;
  - PNF `cueAt`;
  - v2 manual-pace snapshots unchanged.
- `sessionPlan`: side and pace in steps; the watch keys in §9.2.
- Java parity: the same scenarios through `WorkoutMirror`.
- Templates: generated plans match the timings in §5 within ±5% (the same arithmetic as the script).
- A content test, in the style of `exercises.content.test.ts`: every stretch item has he and en names,
  2–4 cues, contraindications, a grade, a visual and a `sideRef` when `perSide`.

---

## 9. Watch support

### 9.1 What the watch does in a stretch session

- **Display:**
  - item name in the watch language;
  - side (R / L);
  - "1/2";
  - a big **countdown** in the hold (`d − el`, counted locally);
  - in the countdown, "Next: …" or "Switch → L".
- **Local timing:** the watch counts down holds and transitions from the last `state`, exactly as it
  already counts down rests (`_rl0`, `Session.mc`). It vibrates with the §7.4 patterns at its predicted
  boundaries.
- **Pre-tennis:** the whole T1 can run from the wrist. The phone stays in the bag.

### 9.2 Protocol additions (additive; `p` stays 1)

Keys added to phone → watch `state`. They do not collide with the v2 keys or with `garmin-recording.md`
§3.5:

| key | type | meaning |
|---|---|---|
| `ak` | `"stretch"` | activity kind (defined in `garmin-recording.md` §3.5) |
| `au` | `1`? | auto pace: count the hold down from `d` and the countdown from `rl`; apply the new button map (§9.3) |
| `lr` | `"l"` \| `"r"`? | side of the set the screen is about |
| `cu` | number[]? | sub-cue offsets in seconds inside the current hold (PNF: `[5]`) |
| `pz` | `1`? | paused: freeze `el` / `rl` at their sent values |
| `sw` | `1`? | this countdown is a side switch (same item next), for the vibration pattern |
| `sk` | number? | step key of the set the screen is about: `exerciseIndex × 100 + setIndex`. Derived from the plan, so the phone can turn it back into a set id with no lookup table |

New watch → phone `cmd` values:

| `c` | `v` | meaning |
|---|---|---|
| `pause`, `resume` | — | START in auto pace |
| `hold` | ± seconds | UP: +10 s |
| `ae` / `as` | the `sk` it counted down | **auto end** of the hold / **auto start** after the countdown. Sent by the watch when its local countdown reaches 0 **and** no newer `state` arrived within 1.5 s. |

- **Race safety.** The phone maps `ae` / `as` to `autoEnd` / `autoStart` with the set id that `sk`
  names, **not** the current cursor's id. The reducer or mirror applies it only if the cursor is still
  on that set and in that phase (§8.3). So whichever side advances first wins, and the other's edge is
  a no-op.
- **Why a new key is needed.** Today `rv` is used only to drop a repeated identical `cmd` within 1.5 s
  (`GarminLink` `DEDUPE_MS`). Nothing checks it for staleness **[code]**.
- **Compatibility.**
  - An old v2 phone drops unknown `c` values: `WorkoutWatch.parse` returns `null` for them **[code]**.
  - An old v2 watch ignores `au` / `lr` / `cu` / `pz` / `sw` / `sk`. It shows a timed set counting up
    and the rest counting down, which is usable.

### 9.3 Buttons in auto pace (Epix Pro: START, BACK, UP, DOWN, LIGHT)

| Button | Hold | Countdown | Today (manual pace) |
|---|---|---|---|
| START | pause / resume | pause / resume | start / finish set |
| DOWN | skip: end the hold now | skip: start now | reps − in rest |
| UP | +10 s | +10 s | reps + in rest |
| BACK | undo (previous hold) | undo | undo |
| long BACK | menu: end session | menu | menu |

### 9.4 Recording (with area b)

- `ak: 'stretch'` → `training` / `flexibility_training`. `SUB_SPORT_FLEXIBILITY_TRAINING` = 19 is
  listed in the Connect IQ docs since API 1.0.0 **[V]**.
- The fallback chain and the try/catch around `createSession` follow `garmin-recording.md` §2.4. A
  forum report says an invalid sport or sub-sport for a device throws **[V2]**.
- **One lap per item, not per hold:** about 12 laps, readable in Garmin Connect.
- HR and calories stream as in area (b). Calories for stretching are small; label them, never inflate
  them.
- **T2 cool-down: an owner decision.**
  - (a) Default: a separate short flexibility activity.
  - (b) Alternative: keep the strength recording open and add the cool-down as laps.

  (b) needs the phone to delay "save" until the cool-down ends or is declined **[inferred]**.
- **T1 pre-tennis:** `rec: 0` (guide only) by default. A Connect IQ device app and Garmin's own Tennis
  activity cannot record at the same time **[inferred]**, and the owner will record tennis natively
  (sibling recommendation). The warm-up must therefore end before he starts Tennis on the watch.

### 9.5 Garmin's own Mobility activity

- Newer Garmin watches have a **Mobility** activity (Activities > Gym > Mobility), with active and rest
  intervals or downloaded mobility workouts and on-watch prompts. Garmin's manuals for the Venu 4 and
  Forerunner 570 document it **[V]**.
- No source confirmed it on the **Epix Pro (Gen 2)**. The May 2025 feature update for that family listed
  other items **[V2]**. Treat it as **unavailable on the owner's watch** until checked on the device.
- Either way it cannot follow Spotter's templates or log per side to Spotter. A session the owner
  records with it (or with Yoga) would still reach Spotter through the Health Connect import in area (b)
  as `STRETCHING` / `YOGA`.

---

## 10. 3D clip, still or illustration

**Rule:**

- **Author every item as a rig pose**: a "hold clip" like `plank.ts`, a single pose with an optional
  breathing loop, built by a function of `side`.
- **Show stills during the session.** No WebGL runs while the owner lies on the floor, which saves
  battery and avoids layout cost, and the image is glanceable at 1–2 m.
- **The 3D viewer stays available** in the exercise's library page.
- **No new visual style**: hand-drawn or SVG figures would be a second visual language next to the
  158 existing v2 pose stills.
- **Stills tint the stretched muscle** (`stretched: MuscleId[]`) in a tint distinct from the "working"
  one. Coordinate the tint with `anatomy-rendering.md` (fibre direction could later show the lengthening
  axis).
- The posterior shoulder has no `MuscleId` of its own. Use `rear-delts` plus a ring at the shoulder
  until the regional atlas adds infraspinatus and teres minor.

**Rig feasibility [code + inferred]:**

- Already possible: spine twist (thread the needle, lunge with rotation), humeral rotation (sleeper,
  band ER), FK hip rotation (90/90, figure-4), wrist flexion (wrist stretches), root pitch and roll
  (lying poses).
- **Missing:**
  - helpers for **quadruped**, **half-kneeling** (knee contact), **supine**, **side-lying** and
    **long-sitting / 90-90 floor** poses. `b4-floor.ts` covers only prone and plank;
  - four small props: **wall** (a plane), **door frame**, **strap**, **band**.
- **No scapular rotation:** the posterior-shoulder and lat stills will be approximate around the
  shoulder blade. That is acceptable for a position guide.

**Per-item decision (§6.1 "Visual"):**

| Visual | Items | Stills |
|---|---|---|
| One still | 1–12, 26 | 13 |
| Still + arrow (`PoseOverlay` arrow) | 18, 19, 21, 24, 25 | 5 |
| Strip of 2–3 stills | 13, 14, 15, 20, 22, 23 | ≈ 14 |
| Text only (on-court drills the owner knows) | 16, 17, 27–30 | 0 |
| **Animated clip** | none in v3.0. Later candidates: 14 (90/90), 15 (Cossack), 22 (world's greatest stretch), where the transition *is* the lesson | — |

Each side is rendered from the side parameter, not by flipping the image, because overlay labels and
any asymmetric prop would flip too.

**Cost [inferred]**, from the sizes of today's clips: `plank.ts` is 99 lines, `push-up.ts` 118 and the
shared floor helpers 102.

| Work | Estimate |
|---|---|
| New pose helpers and 4 props, with validator contacts | 2–3 dev-days |
| About 13 static hold poses | ≈ 0.25 dev-day each → 3–4 days |
| About 19 more stills for arrows and strips | 3–4 days |
| Render-and-review pass over every still (as v2 did for its 158 stills) | 1 day |
| **Total** | **≈ 10–12 dev-days** |
| *For comparison:* animating all 24 non-text items as looping clips (0.75–1.5 days each, plus helpers) | ≈ 25–35 dev-days |

---

## 11. Effort and phasing [inferred]

| Phase | Work | Estimate |
|---|---|---|
| **1. Guided stretching (v3.0)** | Data model and settings (`kind`, `side`, `pace`, `holdSec`, `sidePolicy`, `dominantHand`) | 2 days |
| | Content: 30 items he/en, cues, "?" sheets, contraindications, grades; 4 templates | 3–4 days |
| | Focus machine (§8.3) + controller (§8.4) + tests | 3–4 days |
| | UI: template picker, hold, switch and transition screens, done summary, T2 offer in DoneView | 3–4 days |
| | Cues (sound, haptic) and audio-mixing check | 1 day |
| | Native mirror parity + notification buttons + Java tests | 2–3 days |
| | Watch: keys, local countdown, vibration patterns, button map, `ae` / `as`, recording kind | 3–4 days |
| | Visuals (§10) | 10–12 days |
| | **Total** | **≈ 27–34 dev-days** |
| **2. Later** | Native auto-advance with the screen off and no watch (§7.6), with device tests | 2–3 days |
| | Voice prompts (TTS, Hebrew fallback) | 1–2 days |
| | Self-test module (§3.3) and dose suggestions | 3–4 days |
| | Animated clips for 90/90, Cossack, world's greatest stretch | 3–4 days |

A smaller first cut is possible without stills, using text and the item's 3D library entry. It is
**≈ 17–22 dev-days** (phase 1 minus the visuals). It is not recommended: in the owner's floor position, a picture is the main aid.

---

## 12. Risks

| Risk | Mitigation |
|---|---|
| Over-claiming (stretching "prevents injury", "speeds recovery") | Copy reviewed against §2.4; "?" sheets show the grade |
| Shoulder irritation from the sleeper stretch or deep pec stretches | Sleeper opt-in and pain-free only; pec stretch at low abduction; a pinch means stop |
| Regressions in v2 focus mode | Every new branch behind `pace === 'auto'`; v2 machine tests unchanged; parity tests in Java |
| Screen-off with no watch (WebView paused) | Phase 1 keeps the screen on and pauses on hide; phase 2 adds native timing after a device test |
| Double advance (phone and watch both advance) | Idempotent `AUTO` keyed by set id and phase |
| Timer sounds stopping music | Short WebAudio tones, no media session, test with Spotify |
| Hebrew voice not available | Voice opt-in; fallback to English voice or tones |
| Templates overrunning (getting down to the floor takes longer than 10 s) | Position-ordered templates; `transitionSec` adjustable; the done view shows the real time |
| Adherence: TennisReady was null with 8% good adherence [R] | Short sessions; T2 offered at the end of lifting; schedule slots and reminders reuse v2 |
| Rig fidelity (no scapular rotation) | Stills are position guides; captions say what to feel |
| Evidence gaps: tennis-specific trials are few; this owner may already have normal ROM | Self-tests (phase 2) decide whether daily shoulder work is needed |

---

## 13. Questions for the owner

1. **Hands and strokes.** Which is your dominant hand? One- or two-handed backhand? (This sets the
   dominant-side sets and the wrist emphasis.)
2. **Where you stretch.** Gym floor, home or court? Do you have a strap or towel, a band in the tennis
   bag, a wall, a door frame, a bench?
3. **Days.** Which days for T3? Do you want T2 offered after every lifting session, or only after B?
4. **Screen.** Is a screen that stays on during a 7–19-minute session fine? Or must it work with the
   screen off and no watch (phase 2)?
5. **Voice.** Do you want voice prompts? In Hebrew or English? (Hebrew depends on the phone's speech
   engine.)
6. **Garmin recording.** Record stretch sessions to Garmin Connect? Should the post-lift cool-down be
   part of the strength activity, or a separate one?
7. **On court.** For the pre-tennis warm-up, will you look at the phone, or should it be watch-only?
8. **Shoulder history.** Any shoulder pain in a sleeper-like position? Any history of instability or
   dislocation?
9. **Self-tests.** Would you do a 5-test mobility check every 6–8 weeks with the phone as an
   inclinometer?
10. **Quick 5.** Do you want the optional 5-minute session on non-training days?

---

## 14. Date-sensitive facts and verification log

| Fact | Status (9 Dec 2026) |
|---|---|
| Capacitor 8.3.7, `@capacitor/haptics` 8.0.2, `@capacitor-community/keep-awake` 8.0.1 in `package.json` | [code] |
| `@capacitor-community/text-to-speech` 8.0.0 published | [V]; Capacitor 8 peer dependency not confirmed |
| Hebrew voice in Google's on-device speech engine | unconfirmed; an anecdotal 2021 report says no [V2] |
| Connect IQ `SUB_SPORT_FLEXIBILITY_TRAINING` = 19, since API 1.0.0 | [V] (docs as surfaced by search; developer.garmin.com not fetched) |
| `createSession` throws on an invalid sport for the device | [V2] forum |
| Garmin "Mobility" activity on Venu 4 / Forerunner 570 | [V] manuals; **not confirmed on the Epix Pro (Gen 2)** |
| Android Doze: `setAlarmClock()` fires normally; `…AllowWhileIdle()` alarms may fire in Doze | [V] developer.android.com Doze page |
| A per-app frequency limit on `setExactAndAllowWhileIdle()` | unconfirmed in this session |
| WebView JS timers stop or throttle in the background (Capacitor) | [V2] community reports; Capacitor 8 specifics not confirmed |
| Stretch-app UX complaints (sounds stopping music, no transition beep) | [V2] app-store reviews, 2026 |

**How the numbers here were produced:**

- Template times and weekly doses: `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/stretching/timing2.py`
  (first draft `timing.py`; that draft's T3 was 25.3 min and led to the trims in §5.3).
- Literature: web search abstracts and index records only (see Access limits at the top).

---

## Sources

**Acute effects and warm-ups**
- Behm DG, Blazevich AJ, Kay AD, McHugh M 2016. Acute effects of muscle stretching on physical performance, range of motion, and injury incidence in healthy active individuals: a systematic review. *APNM* 41(1):1–11. [V] https://pubmed.ncbi.nlm.nih.gov/26642915/
- Kay AD, Blazevich AJ 2012. Effect of acute static stretch on maximal muscle performance: a systematic review. *MSSE* 44(1):154–164. [V] https://pubmed.ncbi.nlm.nih.gov/21659901/ · https://ro.ecu.edu.au/ecuworks2012/623
- Simic L, Sarabon N, Markovic G 2013. Does pre-exercise static stretching inhibit maximal muscular performance? A meta-analytical review. *Scand J Med Sci Sports* 23(2):131–148. [V] https://pubmed.ncbi.nlm.nih.gov/22316148/
- Blazevich AJ et al. 2018. No effect of muscle stretching within a full, dynamic warm-up on athletic performance. *MSSE* 50(6):1258–1266. [V] https://researchcommons.waikato.ac.nz/entities/publication/0da811b3-7b6e-402b-8a37-f7b6b7d89498 · https://ro.ecu.edu.au/ecuworkspost2013/4363
- Opplert J, Babault N 2018. Acute effects of dynamic stretching on muscle flexibility and performance: an analysis of the current literature. *Sports Med* 48:299–325. [V] https://pubmed.ncbi.nlm.nih.gov/29063454/
- Knudson DV et al. 2004. Stretching has no effect on tennis serve performance. *JSCR* 18(3):654–656. [V] https://pubmed.ncbi.nlm.nih.gov/15320640/
- Gelen E et al. 2012. Acute effects of static stretching, dynamic exercises, and high volume upper extremity plyometric activity on tennis serve performance. *JSSM* 11(4):600–605. [V] https://www.jssm.org/jssm-11-600.xml-Fulltext
- Ayala F et al. 2016. Acute and time-course effects of traditional and dynamic warm-up routines in young elite junior tennis players. *PLoS One*. [V; authors R] https://pmc.ncbi.nlm.nih.gov/articles/PMC4829215 · https://dspace.umh.es/handle/11000/30757

**Chronic effects, dose, PNF**
- Konrad A et al. 2024. Chronic effects of stretching on range of motion with consideration of potential moderating variables. *J Sport Health Sci* 13(2):186–194. [V/R] https://pubmed.ncbi.nlm.nih.gov/37301370/
- Thomas E, Bianco A, Paoli A, Palma A 2018. The relation between stretching typology and stretching duration: the effects on range of motion. *Int J Sports Med* 39(4):243–254. [V] https://pubmed.ncbi.nlm.nih.gov/29506306/
- Bandy WD, Irion JM 1994. The effect of time on static stretch on the flexibility of the hamstring muscles. *Phys Ther*. [V] https://pubmed.ncbi.nlm.nih.gov/8066111/
- Bandy WD et al. 1997. The effect of time and frequency of static stretching on flexibility of the hamstring muscles. *Phys Ther*. [V] https://pubmed.ncbi.nlm.nih.gov/9327823/
- Behm DG et al. 2023. Acute effects of various stretching techniques on range of motion: a systematic review with meta-analysis. *Sports Med Open* 9:107. [V] https://pubmed.ncbi.nlm.nih.gov/37962709/ · https://doaj.org/article/de530a5c3ffa4ee99b73e52e542239b2
- Bryant et al. 2023 (authors as given by a secondary summary). The effects of static stretching intensity on range of motion and strength: a systematic review. *J Funct Morphol Kinesiol* 8:37. [V] https://pubmed.ncbi.nlm.nih.gov/37092369/ · https://eprints.worc.ac.uk/12823/1/jfmk-08-00037.pdf
- Apostolopoulos et al. 2015. The relevance of stretch intensity and position: a systematic review. [V2] https://pubmed.ncbi.nlm.nih.gov/26347668/
- Konrad A, Warneke K et al. 2025. Detraining effects following chronic stretching training on range of motion. *Sports Med Open*. [R] https://pmc.ncbi.nlm.nih.gov/articles/PMC12638565/
- Warneke K, Thomas E, Blazevich AJ, … Wilke J 2025. Practical recommendations on stretching exercise: a Delphi consensus statement of international research experts. *J Sport Health Sci* 14:101067. [V] https://pubmed.ncbi.nlm.nih.gov/40513717/ · press summaries [V2]: https://www.eurekalert.org/news-releases/1110660 · https://www.uni-bayreuth.de/en/press-release/scientific-recommendations-stretching (not fetchable from this session)
- Sharman MJ, Cresswell AG, Riek S 2006. Proprioceptive neuromuscular facilitation stretching: mechanisms and clinical implications. *Sports Med*. [V] https://pubmed.ncbi.nlm.nih.gov/17052131/
- Feland JB, Marin HN 2004. Effect of submaximal contraction intensity in contract-relax PNF stretching. *BJSM* 38(4):e18. [V] https://pmc.ncbi.nlm.nih.gov/articles/PMC1724882 · https://search.pedro.org.au/search-results/record-detail/11407

**Strength, hypertrophy, recovery, injury**
- Thomas E, Ficarra S, Nunes JP, Paoli A, Bellafiore M, Palma A, Bianco A 2023. Does stretching training influence muscular strength? A systematic review with meta-analysis and meta-regression. *JSCR* 37(5):1145–1156. [V] https://pubmed.ncbi.nlm.nih.gov/36525533/
- Warneke K et al. 2024. Effects of chronic static stretching on maximal strength and muscle hypertrophy: systematic review and meta-analysis with meta-regression. *Sports Med Open* 10:45. [V/R] https://pubmed.ncbi.nlm.nih.gov/38637473/
- Afonso J et al. 2021. The effectiveness of post-exercise stretching in short-term and delayed recovery of strength, range of motion and delayed onset muscle soreness: a systematic review and meta-analysis of RCTs. *Front Physiol* 12:677581. [V] https://www.frontiersin.org/articles/10.3389/fphys.2021.677581/full
- Lauersen JB et al. 2014; Alizadeh S et al. 2023; Afonso J et al. 2021 (*Healthcare*). [R] See the dossier's reference list.

**Tennis-specific**
- McClure P et al. 2007. A randomized controlled comparison of stretching procedures for posterior shoulder tightness. *JOSPT* 37(3):108–114. [V] https://search.pedro.org.au/search-results/record-detail/18480
- Anjupriya D et al. 2023. Effects of modified sleeper stretch and modified cross-body stretch on upper limb functions and shoulder ROM in tennis players. *Sci Rep* 13:9124. [V] https://www.nature.com/articles/s41598-023-35977-w
- Iida et al. 2025. Role of stretching interventions in enhancing the shoulder range of motion in overhead athletes with GIRD: systematic review and meta-analysis. *PM&R* (2026;18(2)). [V] https://pubmed.ncbi.nlm.nih.gov/40843660/
- Cross-body versus combined sleeper stretch for posterior shoulder tightness: a randomized controlled trial (adolescent baseball players). *Cureus* 2025. [V] https://pubmed.ncbi.nlm.nih.gov/41141136/
- Is stretching effective for reducing glenohumeral internal rotation deficit? A systematic review and meta-analysis. *Appl Sci* 2024;14(16):7166. [V] https://mdpi.com/2076-3417/14/16/7166
- Ellenbecker TS et al. 2007. Descriptive profile of hip rotation range of motion in elite tennis players and professional baseball pitchers. *Am J Sports Med* 35(8):1371–1376. [V] https://sponet.de/sponet/Record/4013325
- Moreno-Pérez V et al. 2016. Descriptive profile of hip range of motion in elite tennis players. *Phys Ther Sport* 19:43–48. [V] https://dspace.umh.es/handle/11000/30827
- Effects of an 8-week multimodal program on thoracic posture, glenohumeral range of motion and serve performance in competitive young tennis players. *Front Sports Act Living* 2023. [V] https://www.frontiersin.org/journals/sports-and-active-living/articles/10.3389/fspor.2023.1128075/full
- 2013 systematic review of exercise therapy for lateral and medial epicondylitis. *BJSM*. [V] https://bjsm.bmj.com/content/early/2013/05/23/bjsports-2012-091990.full
- Vad 2003, Ellenbecker 2002, Manske 2013, Clarsen 2014, Hoppe 2022, Pas 2020 (TennisReady). [R] See the dossier's reference list.

**Safety practice**
- Physiopedia: Stretching. [V2] https://www.physio-pedia.com/Stretching
- NFPT: Stretching and improving flexibility. [V2] https://nfpt.com/stretching-and-improving-flexibility/

**Platform**
- Garmin Connect IQ API: Toybox.ActivityRecording. [V via search] https://developer.garmin.com/connect-iq/api-docs/Toybox/ActivityRecording.html
- Garmin forum: createSession with an invalid sport or sub-sport causes an exception. [V2] https://forums.garmin.com/developer/connect-iq/i/bug-reports/calling-activityrecording-createsession-with-invalid-sport-or-sub_sport-causes-exception
- Garmin manual: Recording a Mobility Activity (Venu 4 / Forerunner 570 family). [V] https://www8.garmin.com/manuals/webhelp/GUID-C144B465-A0C8-4FE9-AFE6-41A3FE3F1D9A/EN-US/GUID-A1206E70-C8A7-4201-A692-0C4697F19274.html
- Garmin wearables product update, May 2025 (fēnix 7 / epix Gen 2 family). [V2] https://www8.garmin.com/wearables/PDF/WearablesSoftwareUpdate/2025/May2025.pdf
- Android Developers: Optimize for Doze and App Standby. [V] https://developer.android.com/training/monitoring-device-state/doze-standby
- Android Developers: Schedule alarms. [V] https://developer.android.com/training/scheduling/alarms
- Capacitor Background Runner docs (background JS outside the WebView). [V2] https://capacitorjs.com/docs/apis/background-runner
- `@capacitor-community/text-to-speech` 8.0.0 README. [V] https://cdn.jsdelivr.net/npm/@capacitor-community/text-to-speech@8.0.0/README.md
- Hebrew TTS on Android, developer forum (2021). [V2] https://www.b4x.com/android/forum/threads/tts-for-hebrew.136831
- Bend: Stretching & Flexibility, App Store listing and reviews. [V2] https://apps.apple.com/us/app/-/id1513988468 · https://justuseapp.com/en/app/1513988468/bend-stretching-flexibility/reviews
