# 3.1.0 research: a 40-minute, once-a-week, whole-body stretching session

The owner's words (10 December 2026): a general session of stretching only, about 40 minutes,
that is by the research as efficient as possible: the most benefit for the time spent. To the lead's
question, the owner answered: once a week, and it must cover everything, the whole body.

This file answers two things:

- what the evidence says about getting chronic range of motion (ROM) per minute invested, for a lifter
  who also plays tennis, stretching **once a week**, about 40 minutes, covering the whole body;
- the session that follows from it: the bundled template `t4-full-40` ("מתיחות לכל הגוף"), and the four
  library items it needed.

It builds on `docs/v3-research/stretching.md` (9 December 2026; "stretching.md" below), which covered
acute effects, tennis priorities, the posterior shoulder, PNF parameters, the copy rules and the
runtime. Nothing there is repeated unless this question changes it.

**Labels.**

- **[V-full]**: the full text was read in this session (a PDF or a PMC page).
- **[V]**: checked in this session against an abstract or index record, as returned by a web search.
- **[V2]**: only a secondary summary was seen (a search summary of the abstract, a citing paper, a
  press release).
- **[R]**: carried from stretching.md and not re-checked here.
- **[code]**: checked in this repository.
- **[inferred]**: my own reasoning, design or arithmetic.
- Training-claim grades as in stretching.md: **[A]** meta-analysis or consistent RCTs; **[A−]**
  meta-analysis with a material limit; **[B]** single or small RCTs, mechanistic data; **[C]** expert
  practice, consensus or reasoning.

**Access.** PMC pages (`pmc.ncbi.nlm.nih.gov`) opened in this session; PubMed answered with a browser
check, and `sciencedirect.com`, `scielo.br`, `codarts.nl` and `fisiologiadelejercicio.com` do not
resolve from here. The Ingram 2025 full text was read from a PDF copy that a search surfaced.

---

## 0. The answer in short

1. **Stretching does raise ROM, and the effect is large** when it is repeated for weeks: Hedges'
   g = 0.96 over 189 studies (Ingram 2025) and ES ≈ 1.0 over 77 studies (Konrad 2024) [V-full, A].
2. **Weekly time per muscle drives the gain, with diminishing returns.** Ingram 2025 found no
   further gain beyond **10 min per muscle per week** (chronic; the spline was significant, p = 0.02)
   and, for the acute effect, beyond **4 min per muscle per session** (that spline was not
   significant, p = 0.22) [V-full, A−]. Thomas 2018 found larger gains with ≥ 5 min per muscle per
   week than below it [V, A−].
3. **Once a week is the weakest-supported part of the request. Plainly: the same 40 minutes spread over
   2–3 days a week would very likely give more.**
   - The one volume-matched trial: 6 min once a week vs 2 min three times a week, 6 weeks, 24 men.
     Only the three-times group improved ankle ROM and stiffness; the once-a-week group did not
     change (ROM p = 0.25, stiffness p = 0.32) (Nakamura 2020) [design V-full via its companion
     paper; result V2, B].
   - A 2026 RCT where people stretched once a week (2 × 60 s, 6 weeks) still improved (+3.9 cm on a
     reach test vs −0.3 cm in controls; Kaczorowski 2026) [V-full, B].
   - The meta-analyses found frequency was **not** a moderator (Ingram 2025: p = 0.95; Konrad 2024:
     p = 0.42), but their studies ran a median of **5 sessions a week** (IQR 3–7), so once a week sits
     at the edge of the data [V-full]. Ingram adds that Thomas's frequency effect did not account for
     total volume [V-full].
   - So the evidence that spreading beats one sitting is suggestive, not settled: the app says
     "probably" (§6).
   - The expert consensus recommends **daily** stretching, 2–3 sets of 30–120 s per muscle (Delphi
     2025) [V-full, C].

   So the session is designed to make the most of one weekly sitting, and the app says honestly
   what to expect.
4. **What makes 40 minutes efficient** (§3):
   - **Static holds**, with **PNF on one item.** Static and PNF give similar chronic gains, and both
     beat dynamic or ballistic stretching (ES 1.0 and 1.28 vs 0.55; Konrad 2024) [V-full, A].
   - **One long hold per side (60–90 s)** instead of several short ones. Total time is what counts
     (Johnson 2014: 3 × 30 s = 9 × 10 s; Cipriani 2003) [V, B], and every extra set costs a switch.
   - **Every region gets time** (about 1–2 min per side), because 40 minutes cannot reach the
     4-minute plateau for 16 regions. Time spent low on the curve is worth the most.
   - **Extra time for the tennis and lifting priorities**: dominant posterior shoulder 2 min; hip
     flexors, hamstrings, hip rotators, calves and forearms 75–90 s.
   - **Holds that cover several muscles or both sides at once**: the wall quad and hip-flexor stretch,
     overhead triceps (triceps + lat), the kneeling lat stretch (lats + low back), the seated
     butterfly (both adductors in one hold), the supine twist (low back + trunk + glute).
   - **No separate warm-up.** In the one trial, 10 min of stair climbing before a single session of
     hamstring stretching did not significantly add to the length gained over 24 h (de Weijer 2003;
     56 adults; not a multi-week study) [V, B]. No study shows a warm-up adding to the chronic gain,
     so its minute goes into holds.
   - **Intensity: to a clear stretch, mild discomfort, never pain.** Intensity did not moderate the
     gain in the meta-analyses [V-full, A−]. Direct comparisons favour "mild discomfort" over
     "comfortable", and pain adds nothing (Melo, via Ingram 2025) [V2, B].
5. **The session** (§4): 16 items in the order standing → wall → kneeling → floor. It runs **2 385 s =
   39.75 min** as the runtime counts it, and 2 460 s (41 min) with the opt-in modified sleeper.
   **89 % of it is holding**; the rest is getting ready (10 s) and switching sides (5 s).
6. **Four new library items**, because those regions had no fitting static stretch (§5): side neck
   stretch, overhead triceps stretch, seated butterfly, supine knee-drop twist.

---

## 1. The question, made precise [inferred]

- **Outcome:** chronic ROM (passive and active joint range), not acute "loosening", not soreness,
  not injury.
- **Cost:** minutes in the session, including getting into position and switching sides.
- **Constraints:**
  - once a week, about 40 minutes (38–42 as the runtime counts it);
  - the whole body: neck, chest, shoulders with the posterior capsule, lats, triceps, forearm flexors
    and extensors, thoracic spine, lower back, hip flexors, quads, adductors, glutes and hip external
    rotators, hamstrings, gastrocnemius and soleus;
  - no equipment: floor and wall only (decision 32);
  - a lifter (full-range lifting already loads several muscles at long lengths) and a right-handed
    tennis player (the dominant shoulder's internal rotation, hip rotation, thoracic rotation, calves
    and wrists matter most; stretching.md §3).

---

## 2. The evidence

### 2.1 Does stretching raise ROM, and by how much

- **Ingram et al. 2025** (*Sports Med* 55(3):597–617; systematic review, multilevel meta-analysis and
  meta-regression; 189 studies, 6 654 adults, searched to June 2024) [V-full, A]:
  - acute static stretching: g = 0.63 (95 % CI 0.52–0.75);
  - chronic static stretching: g = 0.96 (0.84–1.09); g = 0.87 with the outliers removed;
  - not moderated by intensity, age, sex, training status, weekly session frequency or intervention
    length;
  - people with poor baseline flexibility gained more (g difference −0.34 for average flexibility,
    p = 0.01);
  - certainty of evidence (GRADE): low for the acute effect, moderate for the chronic effect;
  - the studies are mostly hamstrings (47 %) and plantar flexors (32 %); the shoulder (6 %), hip (4 %),
    quadriceps (4 %) and spine (4 %) are thin;
  - typical study dose: 1 stretch, 30 s (IQR 30–60) per hold, 3 sets (1–4), 2.5 min per session,
    **5 sessions a week (3–7)**, 6 weeks (4–8).
- **Konrad et al. 2024** (*J Sport Health Sci* 13(2):186–194; 77 studies, 186 effect sizes, 3 870
  participants) [V-full, A]:
  - overall ES 1.002 (0.840–1.165);
  - static 1.005 (66 measures), PNF 1.283 (11), ballistic/dynamic 0.550 (8); static and PNF both beat
    ballistic/dynamic (p = 0.012) and did not differ from each other (p = 0.28);
  - total duration (p = 0.73), frequency (p = 0.42) and intensity (p = 0.54) were not moderators;
    many studies used about 1 000 s in total;
  - no difference between muscles (p = 0.13).
- **Thomas et al. 2018** (*Int J Sports Med* 39(4):243–254; 23 studies) [V, A−]:
  - static protocols gave larger gains than ballistic or PNF;
  - weekly time spent stretching mattered when it was **≥ 5 min**; time within a single session did not;
  - weekly frequency was positively associated with ROM;
  - the authors suggest **at least 5 min per week, on 5 or more days a week**.
- **Delphi consensus, Warneke et al. 2025** (*J Sport Health Sci* 14:101067; 20 experts, ≥ 80 %
  agreement) [V-full, C]:
  - stretching improves ROM acutely and chronically, "although alternative interventions (e.g.
    resistance training) are available";
  - chronic ROM: "**2–3 sets daily, each held for 30–120 s per muscle**", static or PNF preferred over
    dynamic, aiming at the highest weekly volume (95 % agreement);
  - acute ROM: at least 2 bouts of 5–30 s, any technique (95 %).

### 2.2 Weekly time per muscle, and diminishing returns

- **Ingram 2025** fitted a cubic spline (knots at 3, 8, 16 and 173 min a week) [V-full, A−]:
  - "no notable increases in flexibility beyond 10 min of static stretching per week" per muscle group
    (test of the spline terms p = 0.02);
  - acute: no further gain beyond **4 min per muscle within one session** (spline terms p = 0.22,
    so this acute threshold is a weak estimate);
  - the authors say plainly that the plateau may partly reflect the literature, whose median dose is
    2.5 min per session and 12.5 min a week.
- **Cipriani et al. 2012** (*JSCR* 26(8):2119–2129; 53 adults, hamstrings): as reported by Ingram,
  7 min a week was as good as 14, and both beat 3.5; stretching daily or three times a week was
  equally effective, provided people stretched at least twice a day [V-full via Ingram; abstract
  V2].
- **Thomas 2018**: 5–10 and 10+ min per muscle per week both gave larger gains than < 5 min, and were
  similar to each other (as summarised by Ingram) [V-full via Ingram].
- **Much larger doses work, but only as daily practice.** 60 min a day for 6 weeks beat 30 and 10 min
  a day for ankle ROM (Warneke et al., as reported by Ingram) [V-full via Ingram, B]. That is not a
  40-minute-a-week option.

**What this means for 40 minutes [inferred]:**

- Even Thomas's 5 min a week for 16 regions, per side, would be about 160 minutes, and Ingram's
  10-minute plateau twice that. 40 minutes cannot reach either for every region.
- The owner asked for everything, so every region gets time. Every region then sits below the
  plateau, on the part of the curve where more time still pays (Cipriani 2012: 7 min a week beat
  3.5; Thomas: ≥ 5 beat < 5). Whether the first minute pays more than the fifth is not known: the
  curve below about 3 min a week is barely sampled. Spreading the time is therefore the owner's
  choice made efficient (no region wasted past a plateau), not a tested optimum, and the priorities
  get a little more.
- With one session a week, the weekly dose per muscle **is** the session dose: about 1–2 min per side.
  That is below Thomas's 5-minute mark and Ingram's 10-minute plateau. The design cannot fix this inside
  one 40-minute sitting; §6 says what would.

### 2.3 Does once a week work at all, and how well

| Study | Design | What it found | Label |
|---|---|---|---|
| **Nakamura et al. 2020**, *J Biomech* 103:109670 | 24 men, 6 weeks, calf; **volume matched**: 360 s once a week vs 120 s three times a week | Dorsiflexion ROM and muscle stiffness changed **only** in the three-times group; in the once-a-week group neither changed (p = 0.25 and p = 0.32); the authors conclude that a higher frequency is needed | [B] design V-full (the companion paper's methods); result V2 (search summaries of the abstract; the abstract itself could not be opened) |
| Nakamura et al. 2020, *PLoS One* (companion) | Same groups: 360 s a week either way | Strength, thickness and pennation did not change in either group (ROM is reported in the companion paper above) | [V-full] |
| **Kaczorowski et al. 2026**, *J Clin Med* 15(15):5783 | RCT, 48 active adults 18–25, **one supervised session a week for 6 weeks**: 2 × 60 s forward bend at maximal tolerable discomfort (120 s a week), vs full-range Romanian deadlifts, vs control | Reach +3.9 cm (95 % CI 2.1–5.8) vs −0.3 cm in controls (between-group d = 1.65); the deadlift group +1.8 cm. Limits: 16 per group, no allocation concealment, a warm-up only in the trained groups, a compound reach test | [V-full, B] |
| Marques et al. 2009, *Braz J Med Biol Res* | Hamstrings, 1, 3 or 5 times a week | Three times a week was more effective than once or five times (as cited by Nakamura 2020 *PLoS One*); that five did worse than three makes it a noisy signal | [V2, B] |
| Rancour et al. 2009, *JSCR* 23:2217–2222 | After 4 weeks of daily stretching, 2–3 days a week for 4 weeks | Kept the gain (89.1° → 93.2°, n.s.) | [V2, B]: maintenance, not once a week |
| Ingram 2025; Konrad 2024 | Meta-regression | Frequency not a moderator (p = 0.95; p = 0.42), but the studies ran 3–7 sessions a week | [V-full, A−] |
| Delphi 2025 | Consensus | Daily, 2–3 sets, highest weekly volume | [V-full, C] |

**Plain reading [inferred]:**

- Once a week is not useless: the 2026 RCT saw a clear gain from just 2 minutes a week.
- But it is the least studied dose. The only head-to-head trial that matched the weekly minutes found
  that one weekly session did **less** than the same minutes on three days; the meta-analyses found
  no frequency effect, but their studies seldom went below 3 sessions a week.
- So 40 minutes once a week should improve range of motion, probably more slowly and with more
  uncertainty than the same 40 minutes split over 2–3 days. The app says so in one line, with
  "probably" (§6).

### 2.4 Time per stretch, and sets × holds vs one long hold

- **Total time is what counts, not how it is split.**
  - Johnson et al. 2014 (*Phys Ther Sport*; RCT, 34 adults with tight hamstrings): 9 × 10 s and
    3 × 30 s, both 90 s in all, 6 days a week for 6 weeks, gave the same gain (p = 0.9), both above
    control [V, B].
  - Cipriani et al. 2003 (*JSCR* 17(2):274–278): 10 s and 30 s holds with the same 2 min a day gave the
    same hip-flexion gain over 6 weeks [V, B].
  - Ingram 2025 models volume as cumulative time per muscle [V-full].
- **Hold length.** Bandy 1994/1997: 30 s equalled 60 s **when stretching daily** [R, B]. The Delphi
  range for chronic ROM is 30–120 s per hold [V-full, C].
- **For this session [inferred]:**
  - With one session a week, the weekly dose has to be gathered in that one sitting.
  - One long hold per side, **60–90 s**, gathers it with the fewest switches. Each extra set costs a
    5 s switch and a re-entry into the position.
  - So the template uses single holds per side, except where a second round or PNF cycles serve a
    purpose (the dominant shoulder's extra set; PNF on the hamstrings; the butterfly in two 60 s holds,
    because a 2-minute hold is hard to sustain).

### 2.5 Intensity

- **Meta-analyses: no moderation.** Ingram 2025, chronic: low g = 0.82, moderate 1.05, high 0.84, all
  n.s. Konrad 2024: low −0.92 vs high −1.05, p = 0.54 [V-full, A−].
- **Direct comparisons favour more than "comfortable"**, as summarised by Ingram 2025 [V-full via
  Ingram, B]:
  - Melo: "mild discomfort" and "pain" beat comfort-level stretching, and did not differ from each other;
  - Nakamura (plantar flexors, 4 weeks): very high intensity gained more dorsiflexion than very low;
  - Oba and Hatano reported more with higher intensity.
- **Muscle architecture** changes only with high intensity or high volume (Panidi et al. 2023, *Sports
  Med Open*; 19 studies, 467 people): fascicle length SMD 0.17 at rest, 0.39 while stretched [V, A−].
- **Ingram's conclusion:** "stretching beyond the point of discomfort or pain is unnecessary".
- **For the app:** "a clear stretch, mild discomfort, about 6–7 out of 10; never pain" (stretching.md
  §2.6, unchanged) [C].

### 2.6 Technique per minute: static, PNF, dynamic and mobility drills

- **Chronic ROM per session:** static ≈ PNF > dynamic/ballistic (Konrad 2024; ES 1.0 / 1.28 / 0.55)
  [V-full, A]. Thomas 2018 ranked static above PNF [V, A−]. The Delphi panel prefers static or PNF
  [V-full, C].
- **Per minute [inferred]:**
  - a PNF cycle is a 5 s gentle push plus 25 s of stretch, so a PNF minute holds the end position for
    a little less time than a static minute;
  - no trial shows PNF giving more per minute.

  PNF is therefore used on **one** item: the hamstrings. There the PNF evidence is most direct
  (Feland & Marin 2004; Sharman 2006 [R, B]), the library already carries the cue, and a gentle
  contraction is a practical way to reach the end of the range in the longest hold of the session. All
  other holds are static.
- **Dynamic and loaded mobility drills give less ROM per minute.**
  - Bodyweight-only resistance training did **not** significantly improve ROM (Alizadeh et al. 2023,
    *Sports Med* 53:707–722; 55 studies), while resistance training as a whole improved it (ES 0.73
    vs controls) and matched stretching (ES 0.08 vs stretching, p = 0.79) [V, A−].
  - So the **Cossack squat** (bodyweight, dynamic) is replaced here by a **static adductor stretch**.
  - Two moving items stay, because they serve ranges no static item in the library reaches: thread the
    needle (thoracic rotation) and 90/90 (hip internal rotation, often low in tennis players;
    Moreno-Pérez 2016 [R, B]). Each gets 60 s.

### 2.7 Warm-up and order

- **A warm-up did not significantly add to the gain, in the one trial there is.** In 56 adults with
  tight hamstrings, 10 min of stair climbing before one session of static stretching (3 × 30 s) gave
  no significantly greater hamstring length over the next 24 h than stretching alone (+10.3° vs
  +7.7° at 24 h, n.s.; de Weijer, Gorniak & Shamus 2003, *JOSPT* 33(12):727–733) [V, B]. It is a
  single session followed for a day, not a training study, and the small groups leave room for a
  modest benefit.
- **Warmth raises ROM acutely** (Ingram 2025 notes this and excluded such studies) [V-full], but the
  question here is the chronic gain.
- **Stretching one area raises ROM elsewhere for a while.** In the non-local meta-analysis: SMD 0.86;
  holds over 240 s gave 1.24, n.s. vs shorter (Behm et al. 2021, *Sports Med* 51:945–959) [V, A−].
  Items late in a long session may feel easier for this reason. It is not a chronic effect.
- **No study compares orders for chronic ROM** [inferred]. The order is chosen for time and comfort:
  - standing first (no floor contact, easy to start cold), then the wall, then kneeling, then floor;
  - the owner gets down to the floor once and never stands up again;
  - side switches stay inside an item (dominant side first, as in all Spotter routines).
- **Decision:** no separate warm-up item. The session starts with the gentlest standing holds (neck,
  arms, shoulder). The 70 s a raise would cost go into holds. Spotter's other routines keep their
  raises. [C]

### 2.8 Stretches that cover several muscles, and both sides at once [C, anatomy]

| Hold | What it stretches together |
|---|---|
| Wall quad and hip-flexor stretch (knee bent, hip extended) | Rectus femoris (quads) and iliopsoas (hip flexors), the two front-of-hip targets in one position |
| Overhead triceps (shoulder flexed, elbow fully bent) | All three triceps heads, plus the lat when leaning to the other side |
| Kneeling lat stretch, hips back (extended child's pose) | Both lats, the long head of the triceps, and the lower back in flexion |
| Supine knee-drop twist | Lower back in rotation, the obliques, the glute of the top leg; the outstretched arm opens the chest |
| Seated butterfly | **Both** adductor groups in one hold: half the time of a per-side adductor stretch |
| Straight-knee wall calf | Gastrocnemius (and part of the soleus); the bent-knee version targets the soleus |
| Supine figure-4 | Glute max and the deep hip external rotators together |

### 2.9 What lifting already gives, and the tennis priorities

- **Resistance training improves ROM about as much as stretching**, except with body mass alone
  (Alizadeh 2023) [V, A−]. The owner's program already loads the pecs, lats, hamstrings and quads at
  long lengths.
- **The ranges lifting does not reach get the extra time** (stretching.md §3) [R, B/C]:
  - the dominant shoulder's internal rotation (posterior shoulder): cross-body stretch, dominant side
    2 × 60 s. McClure 2007 and Iida 2025 are discussed in stretching.md §3.2;
  - hip extension (hip flexors);
  - hip rotation;
  - thoracic rotation;
  - calves;
  - the forearm flexors and extensors.
- **Less flexible areas gain more** (Ingram 2025, baseline flexibility) [V-full, A−]. Spotter's
  existing progression already offers +15 s on targets marked "felt tight" (stretching.md §5.5)
  [code: `features/stretching/lib/progression.ts`].

### 2.10 What stretching does not do (copy rules, unchanged)

- It does not prevent injuries overall, speed recovery or build meaningful muscle (stretching.md §2.4;
  the Delphi panel agrees) [R/V-full, A].
- The app's copy keeps to "range of motion and how the body feels"; a test enforces it [code:
  `src/data/stretches.test.ts`].

---

## 3. Design rules for the session [inferred, from §2]

| Rule | Choice | Why |
|---|---|---|
| Technique | Static holds; PNF on the hamstrings only; 2 short mobility items where no static item fits | §2.6 |
| Hold | One hold per side: **60 s** for every region; **75 s** for the priority targets; dominant posterior shoulder 60 + 60 s; hamstrings 3 PNF cycles (90 s per side) | §2.2, §2.4, §2.9 |
| Coverage | Every region of the brief, at least 60 s per side (or 60 s with both sides at once) | §2.2: spread time while low on the curve |
| Intensity | "A clear stretch, mild discomfort, 6–7/10, never pain" | §2.5 |
| Transitions | 10 s to get ready before each item, 5 s between sides (as T2/T3) | the runtime's model [code `expand.ts`] |
| Order | Standing → wall → kneeling → floor; no warm-up item | §2.7 |
| Total | 38–42 min as the runtime counts it | the owner's "about 40" |

---

## 4. The session: `t4-full-40` "מתיחות לכל הגוף" / "Full-body stretch"

Runtime arithmetic (`features/stretching/lib/expand.ts`): an item takes **10 s get-ready + every hold +
5 s between holds** [code].

| # | Item (id) | Position | Hold | Sets | Seconds | Regions |
|---|---|---|---|---|---|---|
| 1 | Side neck stretch (`neck-side`, **new**) | standing | 60 s | L, R | 135 | neck (upper trapezius) |
| 2 | Overhead triceps (`overhead-triceps`, **new**) | standing | 60 s | L, R | 135 | triceps, lats |
| 3 | Cross-body posterior shoulder (`cross-body-shoulder`) | standing | 60 s | D, N, D | 200 | posterior shoulder and capsule; dominant 120 s |
| 4 | Wrist-flexor stretch (`wrist-flexor`) | standing | 75 s | L, R | 165 | forearm flexors |
| 5 | Wrist-extensor stretch (`wrist-extensor`) | standing | 75 s | L, R | 165 | forearm extensors |
| 6 | Low wall pec stretch (`doorway-pec-low`) | at the wall | 60 s | L, R | 135 | chest, front shoulder |
| 7 | Wall calf, straight knee (`calf-wall-straight`) | at the wall | 75 s | L, R | 165 | gastrocnemius |
| 8 | Wall calf, bent knee (`calf-wall-bent`) | at the wall | 75 s | L, R | 165 | soleus |
| 9 | Wall quad and hip-flexor stretch (`couch-stretch`) | kneeling at the wall | 75 s | L, R | 165 | hip flexors, quads |
| 10 | Thread the needle (`thread-the-needle`) | on all fours | 60 s | L, R | 135 | thoracic spine (rotation) |
| 11 | Kneeling lat stretch (`kneeling-lat-bench`) | kneeling, hips back | 90 s | both | 100 | lats, lower back (flexion) |
| 12 | Seated butterfly (`butterfly`, **new**) | sitting | 60 s | × 2, both | 135 | adductors |
| 13 | 90/90 switches (`hip-90-90`) | sitting | 60 s | both | 70 | hip internal and external rotation |
| 14 | Supine hamstring, **PNF** (`supine-hamstring`) | lying | 3 × 30 s | L ×3, R ×3 | 215 | hamstrings |
| 15 | Supine figure-4 (`figure-4`) | lying | 75 s | L, R | 165 | glutes, hip external rotators |
| 16 | Supine knee-drop twist (`supine-twist`, **new**) | lying | 60 s | L, R | 135 | lower back (rotation), obliques |
| | **Total** | | | | **2 385 s = 39.75 min** | |

- **With the opt-in modified sleeper** (Settings; dominant arm, 2 × 30 s): +75 s → **2 460 s =
  41.0 min**. Both are inside 38–42 minutes. The sleeper is side-lying, so it comes **after item 16**,
  the supine twist, and the floor part stays together; after item 3 (as in T3) it would send the
  owner down to the floor and back up between the standing items. A setting turned on before the
  routine is first seeded is read from the database, so the sleeper is never lost on an update.
- **Holding vs moving:** 2 130 s of holds; 160 s of get-ready (16 × 10 s); 95 s of switches
  (19 × 5 s). **89 % of the session is spent in a stretch.**
- **Seconds per side** (time in the position, per run):
  - neck, triceps, chest, thoracic spine and the lower-back twist: 60;
  - dominant posterior shoulder 120, the other shoulder 60;
  - wrist flexors and extensors, gastrocnemius, soleus, hip flexors and quads, glutes and hip rotators:
    75 each;
  - hamstrings 90 (75 of stretch after the three 5 s pushes);
  - lats and low back in flexion: 90, both sides at once;
  - adductors: 120, both sides at once;
  - hip rotation (90/90): 60, alternating.
- **What changed against T3 (mobility, 18.8 min):**
  - every region of the body is covered;
  - holds are longer;
  - the Cossack squat and the raise are gone (§2.6, §2.7);
  - the hip flexor is covered by the wall version, which adds the quads.

---

## 5. New library items (and why)

The library had 30 items (stretching.md §6). Checked region by region against the brief [code]:

| Region | Existing item | Fits? | Decision |
|---|---|---|---|
| Neck | none | no | **new: `neck-side`**: side bend toward the opposite shoulder, the stretched shoulder kept down, the other hand resting on the head (no pulling) |
| Triceps | `kneeling-lat-bench` reaches only the long head (elbows straight); its still tints only `triceps.long` | partly | **new: `overhead-triceps`**: elbow fully bent overhead, all three heads, plus the lat |
| Lower back | `kneeling-lat-bench` flexes the lumbar spine but names the lats | partly | kept for flexion, plus **new: `supine-twist`** for rotation (low back, obliques, glute) |
| Adductors | `cossack-squat` is bodyweight and dynamic (§2.6); `hip-90-90` rotates the hip | not as a static stretch | **new: `butterfly`**: both sides in one static hold |
| Everything else | as in §4 | yes | used as is |

Each new item has:

- the full data row: names, aliases, side reference, dose, set-up, steps with "why" lines, "when to
  stop", D14 Hebrew;
- a rig pose and committed stills (`scripts/stretch-stills.mjs`), looked at;
- the library tests (counts, copy rules, lookup, still validity).

Evidence grade for all four: **C**. Each is a standard stretch from practice; no trial isolates it.
The cervical and lumbar data in Ingram 2025 are thin: 3 neck studies and 2 low-back studies, the
latter with a sit-and-reach test [V-full].

---

## 6. What to expect, said honestly (the app's line)

- **The routine page and the Stretching list** carry one line:

  > פעם בשבוע עדיף על כלום, אבל כנראה משפר את טווח התנועה פחות מאותו זמן שמחולק על כמה ימים.
  >
  > Once a week beats nothing, but probably gains less range than the same time spread over several days.

  "Probably", because the frequency evidence is mixed: one small volume-matched trial and Thomas's
  association favour spreading, while the two large meta-analyses found no frequency effect (§2.3).

  The gains in these studies are measured after weeks of training (the once-a-week RCT ran 6 weeks,
  §2.3), not after one session; the line stays one sentence so it fits the list row at 360 px.

- **What would give more, if the owner ever wants it** (never nagged) [inferred]:
  - the existing **Quick 5** on 2 other days raises the 4 priority targets toward Thomas's
    5-minute weekly mark;
  - splitting the 40 minutes into two sessions of 20 would match the frequency evidence better.

  The owner chose once a week; the session is the best 40 minutes for that choice.
- **What it will not do:** prevent injuries, speed recovery, or add muscle (§2.10).

---

## 7. Limits of this answer

- The **dose-response plateau** (Ingram 2025) comes mainly from hamstring and calf studies with daily or
  near-daily stretching. Whether it holds for the neck, the trunk or the shoulder, or for one weekly
  session, is not known [V-full].
- The **once-a-week evidence** is two small trials pointing different ways (Nakamura 2020 null at
  6 min a week; Kaczorowski 2026 positive at 2 min a week, held at maximal tolerable discomfort). The
  abstract of Nakamura 2020 could not be opened here; its result comes from search summaries [V2].
- The **shape of the dose curve below about 3 min a week** is barely sampled, so "spread the time"
  rests on the owner's "everything" and on no region being past a plateau, not on a tested optimum
  [inferred].
- **Per-minute comparisons of techniques** are inferred from per-session effects; no trial measured
  gain per minute including transitions [inferred].
- The **time split between regions** is a reasoned allocation, not a tested one [inferred].

---

## 8. Review (10 December 2026)

A second pass re-opened the sources it could reach and changed this file and the app where a claim or
a design choice did not hold:

- **Re-checked and confirmed:** Ingram 2025 (full text: 189 studies, 6 654 adults, g = 0.63 / 0.96,
  frequency p = 0.95, the 4- and 10-minute thresholds, the median study dose, the intensity rows,
  Cipriani 2012 and the Melo / Nakamura / Oba / Hatano comparisons as Ingram reports them); Konrad 2024
  (PMC: 77 studies, ES 1.002, static 1.005, PNF 1.283, ballistic/dynamic 0.550, technique p = 0.012,
  static vs PNF p = 0.28, duration p = 0.73, frequency p = 0.42, intensity p = 0.54, muscle p = 0.134);
  the Delphi consensus (PMC: 20 experts, 80 % threshold, "2–3 sets daily, each held for 30–120 s",
  95 %); Kaczorowski 2026 (PMC, all figures); Nakamura 2020 *PLoS One* (PMC: the groups and the cited
  Marques result); Panidi 2023 (PMC: 19 studies, 467 people, SMD 0.17 and 0.39); Thomas 2018, Johnson
  2014, Alizadeh 2023, Behm 2021 and de Weijer 2003 (abstract level).
- **Corrected:** the GRADE certainty (low acute, moderate chronic, not "moderate for the main
  effects"); the acute 4-minute threshold's weakness (p = 0.22); Cipriani 2012 (daily = three times a
  week at two bouts a day); de Weijer 2003 is a single session over 24 h, not a training study;
  Alizadeh 2023 compares resistance training as a whole with stretching, not "loaded full-range"
  training; Kaczorowski stretched at maximal tolerable discomfort; the "steep early part of the curve"
  claim is replaced by what the data do show (§2.2).
- **Design and app changes that rest on these:** the honest line says "probably" (§6); the opt-in
  sleeper comes after the supine twist, in the floor part (§4), and is read from the stored setting
  when the routine is seeded.
- **Not re-checked here** (hosts not reachable from this session): the Nakamura 2020 *J Biomech*
  abstract (result still from search summaries), Cipriani 2003, Rancour 2009, Johnson 2014's "6 days a
  week" and "p = 0.9", and Konrad's "about 1 000 s in total".

---

## Sources

- Ingram LA, Tomkinson GR, d'Unienville NMA, Gower B, Gleadhill S, Boyle T, Bennett H 2025. Optimising the dose of static stretching to improve flexibility: a systematic review, meta-analysis and multivariate meta-regression. *Sports Med* 55(3):597–617. doi:10.1007/s40279-024-02143-9. [V-full] https://pubmed.ncbi.nlm.nih.gov/39614059/
- Konrad A, et al. 2024. Chronic effects of stretching on range of motion with consideration of potential moderating variables: a systematic review with meta-analysis. *J Sport Health Sci* 13(2):186–194. [V-full] https://pmc.ncbi.nlm.nih.gov/articles/PMC10980866/
- Thomas E, Bianco A, Paoli A, Palma A 2018. The relation between stretching typology and stretching duration: the effects on range of motion. *Int J Sports Med* 39(4):243–254. [V] https://pubmed.ncbi.nlm.nih.gov/29506306/
- Warneke K, Thomas E, Blazevich AJ, … Wilke J 2025. Practical recommendations on stretching exercise: a Delphi consensus statement of international research experts. *J Sport Health Sci* 14:101067. [V-full] https://pmc.ncbi.nlm.nih.gov/articles/PMC12305623/
- Nakamura M, Sato S, Hiraizumi K, Kiyono R, Fukaya T, Nishishita S 2020. Effects of static stretching programs performed at different volume-equated weekly frequencies on passive properties of muscle–tendon unit. *J Biomech* 103:109670. doi:10.1016/j.jbiomech.2020.109670. [V2] https://pubmed.ncbi.nlm.nih.gov/32035662/
- Nakamura M, et al. 2020. The effects of static stretching programs on muscle strength and muscle architecture of the medial gastrocnemius. *PLoS One* 15(7):e0235679. [V-full; its methods give the groups of the *J Biomech* paper: 1 × 360 s vs 3 × 120 s a week, 12 men each, 6 weeks] https://pmc.ncbi.nlm.nih.gov/articles/PMC7347101/
- Kaczorowski M, Jaskulski K, Góra K, Usiądek S, Pytko W, Wiszomirska I 2026. Effects of low-volume static stretching and full range-of-motion resistance training on flexibility in physically active young adults: a randomized controlled trial. *J Clin Med* 15(15):5783. [V-full] https://pmc.ncbi.nlm.nih.gov/articles/PMC13467512/
- Marques AP, Vasconcelos AA, Cabral CM, Sacco IC 2009. Effect of frequency of static stretching on flexibility, hamstring tightness and electromyographic activity. *Braz J Med Biol Res*. [V2, cited by Nakamura 2020 *PLoS One*] https://www.scielo.br/j/bjmbr/a/HVYYgp6qkJWw3wfzRjy96yh/
- Rancour J, Holmes CF, Cipriani DJ 2009. The effects of intermittent stretching following a 4-week static stretching protocol: a randomized trial. *JSCR* 23(8):2217–2222. [V2] https://www.bisp-surf.de/Record/PU200912006700
- Cipriani DJ, Terry ME, Haines MA, Tabibnia AP, Lyssanova O 2012. Effect of stretch frequency and sex on the rate of gain and rate of loss in muscle flexibility during a hamstring-stretching program. *JSCR* 26(8):2119–2129. [V2; as reported by Ingram 2025] https://search.pedro.org.au/search-results/record-detail/33329
- Johnson AW, Mitchell UH, Meek K, Feland JB 2014. Hamstring flexibility increases the same with 3 or 9 repetitions of stretching held for a total time of 90 s. *Phys Ther Sport*. [V] https://search.pedro.org.au/search-results/record-detail/41971
- Cipriani D, Abel B, Pirrwitz D 2003. A comparison of two stretching protocols on hip range of motion: implications for total daily stretch duration. *JSCR* 17(2):274–278. [V] https://search.pedro.org.au/search-results/record-detail/15727
- Bandy WD, Irion JM 1994; Bandy WD, Irion JM, Briggler M 1997. *Phys Ther*. [R] https://pubmed.ncbi.nlm.nih.gov/8066111/ · https://pubmed.ncbi.nlm.nih.gov/9327823/
- Panidi I, et al. 2023. Muscle architecture adaptations to static stretching training: a systematic review with meta-analysis. *Sports Med Open*. doi:10.1186/s40798-023-00591-7. [V] https://www.ncbi.nlm.nih.gov/pmc/articles/PMC10271914/
- Alizadeh S, et al. 2023. Resistance training induces improvements in range of motion: a systematic review and meta-analysis. *Sports Med* 53:707–722. [V] https://pubmed.ncbi.nlm.nih.gov/36622555/
- de Weijer VC, Gorniak GC, Shamus E 2003. The effect of static stretch and warm-up exercise on hamstring length over the course of 24 hours. *JOSPT* 33(12):727–733. [V: abstract via search; one session, 24 h follow-up] https://search.pedro.org.au/search-results/record-detail/15728
- Behm DG, Alizadeh S, Drury B, Granacher U, Moran J 2021. Non-local acute passive stretching effects on range of motion in healthy adults: a systematic review with meta-analysis. *Sports Med* 51(5):945–959. [V] https://link.springer.com/article/10.1007/s40279-020-01422-5
- Carried from `docs/v3-research/stretching.md` [R]: Feland & Marin 2004; Sharman, Cresswell & Riek 2006; McClure 2007; Iida 2025; Moreno-Pérez 2016; Ellenbecker 2007; Afonso 2021; Lauersen 2014; Thomas et al. 2023 (strength).
