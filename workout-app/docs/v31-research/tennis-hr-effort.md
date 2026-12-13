# 3.1.0 research: tennis effort from heart rate

The owner (10 December 2026): "In tennis I want an option for a session that measures heart rate and
can say what the effort was, so that it is not only by my feeling." His answer to the lead: he records
tennis with Garmin's own Tennis activity on the watch; Spotter imports it with its heart rate (Garmin
Connect → Health Connect, Android 14+; FIT / ZIP files as the fallback) and works out the effort.

This file answers six questions: which heart-rate (HR) measures of internal load are valid for tennis
and other intermittent racket sports (§1); how they relate to session RPE (§2); how to turn one of them
into an honest 0–10 effort and a load comparable with session-RPE load (§3); how accurate wrist HR is in
racket sports (§4); what to do when resting or maximum HR is missing (§5); what a FIT file adds (§6).
§7 is the design taken from it, §8 the honest limits, §9 the sources.

*Prepared 10 December 2026 for the TENNIS lane of 3.1.0.*

**Evidence legend** (on every claim):
- **[O]**: the primary source's own text (abstract or full text) seen in this session, fetched from
  PubMed Central or read in a search engine's extract of the publisher's page.
- **[R]**: reported by a review or another paper that cites the primary source; the primary text was
  not seen in this session.
- **[M]**: from my own knowledge of the literature, not re-checked in this session. Treat as to be
  verified.
- **[verified]**: checked against a file in this session (the FIT SDK profile, the app's code).
- **[code]**: read in this repository today.
- **[design]**: a design choice of this lane, not a measured fact.

Network note: pmc.ncbi.nlm.nih.gov opened directly; www.ncbi.nlm.nih.gov, mhealth.jmir.org and
the UTS library repository did not resolve from this session, so those papers are known from PMC copies or
search extracts only.

---

## 0. Answer in short

1. **The valid HR measures are time in zones, Edwards' summated-zone TRIMP and Banister's TRIMP**; Lucia's
   TRIMP needs lab ventilatory thresholds and is out of reach for this app (§1).
2. **Session RPE agrees with HR load in tennis, but not perfectly**: r = 0.74 over 384 professional
   training sessions, 0.57 in simulated matches and 0.99 in 13 official matches (Gomes et al. 2015) [O].
   Across sports the agreement with Edwards' TRIMP is r ≈ 0.5–0.9, weakest in short intermittent work
   and in resistance training (Haddad et al. 2017) [O].
3. **The effort**: every second of HR becomes an intensity as a share of the heart-rate reserve, that
   share becomes a CR-10 value through the ACSM intensity table, and the session's effort is the mean of
   those seconds, rounded to a whole number on the same 0–10 scale and words the app already uses. The
   load is that effort × minutes, the same unit as session-RPE load (§3) [design].
4. **Wrist HR in racket sports is the weakest case for optical sensors**: in the one study that measured
   tennis against a chest strap, a wrist band was off by 8.9 % on average (MAPE), with limits of
   agreement from −37 to +25 bpm and 23 % of the time flagged as artefact (Ceugniez et al. 2025, 2
   players) [O]. So the number is shown as an estimate, never with a decimal, and the app says so (§4).
5. **Missing values**: the profile's maximum and resting HR first; Health Connect's resting HR cannot be
   read by this build (no permission, no native read; adding one needs an Android change outside this
   lane); an age-based maximum (Tanaka) only with a birth year, flagged approximate; otherwise the app
   says what is missing and computes nothing (§5).
6. **FIT adds Garmin's Training Effect** (aerobic and anaerobic, 0.0–5.0) and a training-load number.
   They come from a proprietary model, are missing on the Health Connect route the owner uses, and are
   not shown in 3.1.0 (§6).
7. **Which effort feeds the weekly load when both exist: the rating by feel.** The heart-rate effort
   counts when there is no rating. Reasons in §7.4.

---

## 1. Heart-rate measures of internal load

| Measure | How it is computed | Needs | Fit for tennis |
|---|---|---|---|
| Mean HR, %HRmax | session mean | max HR | Simple; hides the intermittent pattern. Tennis matches average 60–80 % HRmax (140–160 bpm in trained adults) [O: Fernandez et al. 2006]. |
| %HRR (Karvonen) | (HR − rest) / (max − rest) | rest and max HR | Corrects for the resting HR; the ACSM intensity table is written in %HRR [R: Garber et al. 2011]. |
| Time in zones | seconds in 5 bands of %HRmax (or %HRR) | max HR (and rest) | Shows the shape of the session; the bands are the ones Garmin uses by default (50/60/70/80/90 %) [M]. The app already shows them [code: `ImportedHeartRate.tsx`]. |
| Edwards' TRIMP | Σ minutes in zone × zone weight 1–5 (50–60 % HRmax = 1 … 90–100 % = 5) | max HR | The HR method most compared with session RPE; "not validated with a known physiological response" [O: Haddad et al. 2017]. Original: Edwards 1993 [M]. |
| Banister's TRIMP | minutes × ΔHRratio × 0.64·e^(1.92·ΔHRratio) (men; 0.86·e^(1.67·x) women), ΔHRratio = %HRR | rest and max HR, sex | Weights hard minutes exponentially (after the blood-lactate curve) [M: Banister 1991; Morton et al. 1990]. Built on mean HR of steady exercise; in pooled karate kata sessions (8 athletes) it did not track session RPE (r = 0.13, p = 0.77; Edwards r = 0.53, not significant) [O: Bok et al. 2022, re-checked in review]. |
| Lucia's TRIMP | minutes below VT1 × 1, VT1–VT2 × 2, above VT2 × 3 | ventilatory thresholds from a lab gas test | Individual and physiological, but the app has no thresholds [M: Lucia et al. 2003]. Not usable. |

Tennis-specific facts that matter for any HR measure [O: Fernandez et al. 2006]:
- rallies last 5–10 s with 10–20 s of rest (work : rest ≈ 1:1 to 1:4); the ball is in play only
  20–30 % of the time on clay and 10–15 % on fast courts;
- blood lactate stays low (1.8–2.8 mmol/l), with peaks up to 8 mmol/l in long rallies;
- VO2 in play is about 50 % of VO2max (46–56 %), i.e. ACSM "moderate", while HR averages 140–160 bpm
  in trained players aged 20–30 (60–80 % of the maximum), rising to 190–200 bpm in long rallies;
- HR does not fall between rallies: VO2 recovers faster than HR, so the HR–VO2 relation **overstates**
  the metabolic cost of play; heat and dehydration raise HR further. "Heart rate responses should be
  interpreted with caution."

So in tennis HR misses the short anaerobic bursts (it lags them) and at the same time stays high in the
pauses. Both errors are known; neither has a correction that the literature agrees on [O/R as above].

## 2. Relation to session RPE

- **Foster et al. 2001** (cycling, steady and interval; basketball practice): a consistent relation
  between session-RPE load and an HR zone method, with the session-RPE score higher in absolute terms.
  Conclusion: session RPE is valid across many types of exercise [O: abstract].
- **Impellizzeri et al. 2004** (soccer): session-RPE load correlated with Edwards', Banister's and
  Lucia's TRIMP at r = 0.50–0.85, every one significant [O: abstract].
- **Haddad et al. 2017** (review): Edwards' TRIMP vs session RPE r = 0.54–0.78 (soccer), 0.77–0.85
  (basketball), 0.56–0.86 (taekwondo, but 0.31 in its intermittent / plyometric / speed sessions),
  0.63–0.91 (swimming); resistance training: Edwards 0.52, Banister 0.25 (Alexiou & Coutts 2008). Some
  authors advise using session RPE together with a physiological measure [O: PMC full text].
- **Tennis, Gomes et al. 2015** (12 professional players, 18 years old): session RPE vs the HR method
  r = 0.74 over 384 on-court training sessions, 0.57 over 23 simulated matches, 0.99 over 13 official
  matches; "session RPE is a practical way to quantify internal training load" in tennis [O: abstract
  via search extract; R: Haddad 2017 names the HR method as Edwards' TRIMP].
- **Tennis RPE values**: match play 12.5 (SD 2.1) and 13 (SD 2.1) on the 6–20 scale, with studies
  ranging from 11 ("light") to 14 ("somewhat hard"); 4 (SD 1) on a 1–10 scale (Novas et al.) [O:
  Fernandez et al. 2006, Table 2 and text, re-checked in review]. Murphy et al. (2014) is cited for
  junior players and their coaches perceiving the load of a session differently [R: Haddad 2017].

What this means for the app: session RPE is the measure validated across *all* of the owner's training
(lifting included), and it agrees well enough with HR load in tennis. HR load adds an objective view that
does not depend on mood or memory, but it is not the better measure for tennis; it is a second opinion.

## 3. An honest 0–10 effort, a comparable load, and the zones behind it

### 3.1 From one second of HR to an intensity

- With rest and max HR: %HRR = (HR − rest) / (max − rest), clamped to 0–100 % [M: Karvonen].
- With max only: %HRR ≈ (%HRmax − 37) / 0.64, after Swain et al. 1994 (%HRmax = 0.64·%VO2max + 37,
  with %HRR ≈ %VO2R) [R: the abstract gives 63, 76, 89 and 92 %HRmax at 40, 60, 80 and 85 %VO2max,
  which this line reproduces within 1 point (62.6, 75.4, 88.2, 91.4); the equation itself was not seen
  in this session]. This is exactly the correspondence the ACSM table uses between its %HRmax and
  %HRR columns: 57 % ↔ 31 %, 64 % ↔ 42 %, 77 % ↔ 62 %, 96 % ↔ 92 % [verified arithmetic against the
  table below]. It is flagged "approximate".

### 3.2 From intensity to CR-10

The ACSM classification (Garber et al. 2011, Table 4) [R: the %HRR, %HRmax and %VO2max columns of the
first three rows were matched in review against a secondary table that cites Garber 2011; the vigorous
and near-maximal rows are M]:

| Intensity | %HRR | %HRmax | RPE 6–20 | CR-10 words (Foster's modified scale) |
|---|---|---|---|---|
| Very light | < 30 | < 57 | < 9 | 0–1 rest / very, very easy |
| Light | 30–39 | 57–63 | 9–11 | 2 easy |
| Moderate | 40–59 | 64–76 | 12–13 | 3–4 moderate / somewhat hard |
| Vigorous | 60–89 | 77–95 | 14–17 | 5–7 hard / very hard |
| Near-maximal | ≥ 90 | ≥ 96 | ≥ 18 | 8–10 → maximal |

The 6–20 → CR-10 column follows the shared verbal anchors (13 "somewhat hard" ↔ 4, 15 "hard" ↔ 5,
17 "very hard" ↔ 7, 19–20 ↔ 10) [design, after Borg's anchors]. The app's own words are 0 rest, 2 easy,
3 moderate, 5 hard, 7 very hard, 10 maximal [code: `EFFORT_ANCHORS`].

The mapping is piecewise linear through (%HRR → CR-10): **0 → 0, 30 → 1.5, 40 → 2.5, 60 → 4.5,
90 → 7.5, 100 → 10** [design]. Each ACSM band edge sits half-way between two whole values, so once the
effort is rounded every band shows exactly the CR-10 values of the table above: very light 0–1, light 2,
moderate 3–4, vigorous 5–7, near-maximal 8–10 [verified: `hrEffort.test.ts` checks every whole %HRR].
Between 40 % and 90 % it is one straight line, CR-10 = 2.5 + (%HRR − 40) / 10: the middle of
"moderate" (50 %) gives 3.5, which matches the middle of its RPE band (12.5 ↔ between 3 and 4), and the
start of "vigorous" (60 %) gives 4.5, shown as 5 ("hard").

*Corrected in review (10 December 2026):* the first build put the band edges on whole values (30 → 1,
40 → 3, 60 → 5, 90 → 8). After rounding, the top part of each band then showed the next band's word
(55–59 %HRR, still "moderate", read 5 "hard"; 85–89 %, still "vigorous", read 8; 38–39 %, "light", read
3), about half a point above the table on average.

### 3.3 From seconds to the session

- **Effort** = the mean of the per-second CR-10 values over the seconds that have a reading, rounded to a
  whole number (the app's effort is whole; a decimal would claim a precision wrist HR does not have)
  [design]. A mean keeps the measure readable ("the average second felt like…") and is what session RPE
  is compared with in the studies above (load ÷ minutes).
- **Load** = the unrounded effort × the entry's moving minutes: the same arbitrary unit as Foster's
  session-RPE load (effort × minutes), so the two can sit in one weekly sum [design].
- **Time in zones**: the five zones the app already draws (50/60/70/80/90 % of max, or of the reserve
  when the profile has both values) [code: `zoneLowerBounds`], as one bar, with the time in zones 4–5
  in words. Edwards' TRIMP (Σ zone-minutes × 1–5) is computed from the same zones and kept in the
  result for comparison with the literature; it is not shown on its own (its scale means nothing to a
  reader) [design].
- **Why not Banister as the headline**: it needs sex and resting HR, its exponential weights were made
  for steady endurance work, and it agreed least with session RPE in intermittent and resistance work
  (r = 0.13 pooled karate; 0.25 resistance training) [O: Bok 2022; Haddad 2017]. [design]

A check against the literature [O: Fernandez 2006; arithmetic: design]:
- The middle of tennis' 60–80 %HRmax is 70 %HRmax ≈ 52 %HRR (Swain), an effort of 3.7, shown as 4
  ("moderate"). The metabolic cost points the same way: VO2 in play is about 50 % of VO2max (46–56 %),
  ACSM "moderate".
- In absolute terms, trained adult players average 140–160 bpm. With a resting HR of 60 and a maximum of
  190, that is 62–77 %HRR, an effort of 4.7–6.2 (5–6, "hard").
- Players rate match play 12.5–13 on the 6–20 scale (between CR-10 3 and 4) and 4 ± 1 on CR-10.

So **in match play the HR effort is expected to read the same as the rating by feel, or up to about two
points above it** when HR runs high (heat, nerves, a low resting HR); the direction is what the HR–VO2
dissociation in §1 predicts. *Corrected in review:* the first build took 75 % as the middle of 60–80 %
and concluded "about one point above". The app keeps both numbers visible and does not correct the gap
with an invented factor.

## 4. Wrist HR accuracy in racket sports

- **Ceugniez, Devanne & Hermand 2025** (Fitbit Charge 4 on the non-dominant wrist vs a Polar H10 chest
  strap, in the field) [O: PMC full text]:
  - tennis (2 players, 3 sessions, 4.9 h): bias −6.2 bpm, MAPE 8.9 % (SD 7.4), mean absolute error 12.8
    bpm, limits of agreement −37.2 to +24.8 bpm, ICC 0.42, CCC 0.88, 22.7 % of the time artefact;
  - badminton: bias −16.5 bpm, MAPE 16.2 %; running: bias 0.1 bpm, MAPE 1.2 %;
  - the authors conclude that the device "should not be used for activities with 'sharp' and random arm
    and wrist movements, such as soccer and racket sports" [O: re-checked in review].
- **Garmin wrist sensors** (no tennis study found): Forerunner 225 MAPE 7.9–24.4 % across intensities;
  vívosmart HR+ −14.3 % (SD 20.5) in high-intensity bike intervals and −0.5 % on a treadmill; Fenix 5
  MAPE 13 % in trail running against a chest strap [R: search extracts of JMIR mHealth 2017, 2018 and
  PLOS ONE 2020]. The owner's Epix Pro (Gen 2) uses a newer sensor; no independent tennis validation of
  it was found [M].
- **Direction of the error**: wrist sensors mostly *under*-read at high intensity and in arm-heavy work
  (negative bias above) [O/R]. In tennis this pushes the HR effort down, against the HR–VO2 effect of §1
  that pushes it up. Neither can be corrected per session [design].

What it means for the number shown:
- whole numbers only, with "≈" whenever an input is estimated (§5) or readings are missing for more than
  a fifth of the session [design];
- an honest line under it: computed from HR against the profile's resting and maximum HR; wrist HR in
  tennis is less accurate, so this is an estimate [design];
- the gaps the import already leaves (no reading for more than 10 s stays empty, `HR_FILL_GAP_SEC`)
  count as missing, never as zero [code: `resampleHeartRate`];
- **Health Connect's sample spacing is not known.** How often Garmin Connect writes an activity's HR
  into Health Connect (every second, or every 15–60 s) is not documented and was not found in review
  [unverified; also open in `docs/v3-research/garmin-recording.md`]. A series with one reading every
  15 s would leave 14 of every 15 seconds empty after the import's 10 s fill, and the first build
  rejected it as "gaps". *Added in review:* before anything is worked out, a gap of up to 60 s between
  two readings is filled in a straight line (HR moves little within a minute; rallies last 5–10 s), and
  a series that was mostly filled is marked approximate with its own line ("sparse") [design]. Gaps
  over 60 s stay missing. The first real import on the owner's phone settles which case applies;
- a chest strap paired with the watch removes most of the error; Garmin records it into the same
  activity [M]. The setup check mentions it as an option, not a requirement.

## 5. When resting or maximum HR is missing

| Value | Source, in order | Evidence | What the app does |
|---|---|---|---|
| Max HR | 1. the profile's `maxHr` | the lifter's own value (a test, or the highest seen in a hard session) | used as is |
| | 2. an age estimate, only with a birth year: Tanaka 208 − 0.7 × age | equation from a meta-analysis (351 studies [M: not re-seen in review]); error about ±10–11 bpm for one person (SEE 11.4 bpm in a later comparison of prediction equations) [O: abstract; R: SEE] | used, flagged "approximate"; 10 bpm moves %HRR by about 8 points, i.e. almost one effort point |
| | 3. neither | | nothing is computed; the app says "add the maximum HR or a birth year in the profile" |
| Rest HR | 1. the profile's `restingHr` (only with the lifter's own max, the rule the zones already follow, W3-A17) | [code: `zoneProfile`] | %HRR (Karvonen) |
| | 2. Health Connect `RestingHeartRateRecord` | Garmin Connect writes resting HR to Health Connect [M]; **this build cannot read it**: the plugin asks for exercise, heart rate, calories, distance and speed only [code: `HC_READS`, `HealthConnectRules.kt`] | not read in 3.1.0; adding it needs a new permission and a native read (an Android change outside this lane). Filed for the lead. |
| | 3. none | | %HRR estimated from %HRmax (§3.1), flagged "approximate" |

The age-based maximum is never mixed with a typed resting HR (the zones rule above); the setup check says
that a typed maximum makes the resting HR count.

A session can show the profile maximum to be too low: when the readings stay more than 2 bpm above it for
30 s or more, the app clamps them at 100 % and says the maximum looks low [design].

## 6. What a FIT file adds

The FIT `session` message carries Garmin's own load numbers [verified: FIT SDK 21.223.0 `profile.js`]:
- field 24 `total_training_effect` (uint8, scale 10: 0.0–5.0, aerobic Training Effect);
- field 137 `total_anaerobic_training_effect` (uint8, scale 10);
- field 168 `training_load_peak` (sint32, scale 65536: Garmin's EPOC-based "exercise load").

They come from Firstbeat's EPOC model, described in the vendor's white papers, with no independent
validation in tennis found [M]. Health Connect has no such fields, so on the owner's main route (Garmin
Connect → Health Connect) they never arrive [M; code: `HcDetails`]. Showing them only for file imports
would give two different "effort" numbers depending on the route, next to the feel rating and the HR
effort. **Decision: not read and not shown in 3.1.0** [design]. If the owner wants Garmin's Training
Effect, Garmin Connect shows it on the same activity.

## 7. The design taken (3.1.0)

### 7.1 The pure module (`src/core/hrEffort.ts`)

Input: the activity's 1 Hz series (0 = no reading), its moving seconds, the profile, the activity's
date (for the age). Output, either:
- `ok`: effort (whole 0–10) and the unrounded value, load, seconds in zones 1–5 and under zone 1,
  seconds with readings and coverage, mean and peak HR, the max and rest used and where each came from,
  the basis (reserve or max), Edwards' TRIMP, seconds above the maximum, `approximate` and the notes
  behind it (`age-max`, `no-rest`, `gaps`, `sparse`, `max-exceeded`);
- `none`: why nothing is computed: `no-hr`, `too-short` (under 10 minutes of readings), `gaps`
  (readings for under half of the moving time), `no-max`.

Gates [design]: gaps of up to 60 s between two readings are filled first (§4); then at least 10
minutes of readings (the same floor as the Keytel calorie estimate, `KEYTEL_MIN_SEC`), and readings for
at least 50 % of the moving time; "approximate" under 80 %, or when filled seconds are more than a fifth
of the time with HR.

### 7.2 Which activities

Every finished activity with an HR series, tennis first [design]. Not lifting sessions: HR load
under-reads resistance training (Edwards r = 0.52, Banister r = 0.25 against session RPE) [O: Haddad
2017], and the lifting session keeps its feel rating only. *Added in review:* the same holds for a
Garmin Strength record that found no Spotter session to join and was stored as an activity ("כוח
(Garmin)"): it takes no effort from HR (`hrEffortApplies`).

### 7.3 Shown next to the feel rating, never merged

The detail shows both rows, "מאמץ לפי דופק" and the rating by feel, each with its own number; the list
shows the HR effort where a rating would be ("מאמץ לפי דופק 5", or "מאמץ 6 (לפי דופק 5)" with both).
The rating by feel keeps its word only on an anchor (0, 2, 3, 5, 7, 10), as the rating chips show it;
the HR effort carries the word of its band.

### 7.4 The weekly load rule: feel first, HR when there is no rating

When an activity has both, **the rating by feel feeds the weekly load**; the HR effort feeds it only
when there is no rating [design, from §2 and §4]:
1. the weekly load sums lifting and activities, and session RPE is the one method validated across all
   of them, resistance training included; HR load is not valid for lifting [O: Foster 2001; Haddad
   2017];
2. in tennis, session RPE agrees with HR load (r = 0.74 in training) and also captures what HR misses
   (short anaerobic bursts, the strokes, heat) [O: Gomes 2015; Fernandez 2006];
3. wrist HR in racket sports carries a ±30 bpm agreement band in the only field study [O: Ceugniez 2025],
   so it is the noisier of the two;
4. the HR effort still fills every unrated entry, so a week of imported tennis that was not rated now
   reaches the 80 % gate and shows a load, which is what the owner asked for: a number that does not
   depend on remembering to rate.

The detail page states which one counted ("העומס השבועי סופר את הדירוג לפי תחושה" / "… את המאמץ לפי
דופק"), and the weekly card says how many minutes were counted from HR.

### 7.5 Not done (and why)

- No blend of the two numbers (an average would hide a disagreement) [design].
- No correction factor for tennis' HR–VO2 gap: none is established [design].
- No Lucia TRIMP (no thresholds), no Garmin Training Effect (§6), no Health Connect resting HR (§5).

## 8. Honest limits

- The CR-10 mapping is built from the ACSM table and Borg's verbal anchors, not fitted to tennis data.
  It agrees with tennis RPE in direction, not to the point; in match play expect the HR effort to read
  the same as feel or up to about two points higher (§3.3).
- The effort is a time average: a few hard rallies weigh no more than their seconds, while session RPE
  is one global judgement that is usually higher than HR zone scores in absolute terms (Foster 2001).
- How densely Health Connect carries Garmin's HR is unknown (§4); gaps of up to a minute are filled.
- Wrist HR in tennis has a wide agreement band in the one study found (two players). The owner's watch
  model has no tennis validation.
- An age-predicted maximum is off by about 10 bpm for one person; the effort can then be off by a point.
- The tennis-specific session-RPE validation (Gomes 2015) was seen as an abstract only.

## 9. Sources

- Alexiou H, Coutts AJ. A comparison of methods used for quantifying internal training load in women
  soccer players. Int J Sports Physiol Perform. 2008;3(3):320–330. [R: via Haddad 2017]
- Banister EW. Modeling elite athletic performance. In: MacDougall JD, Wenger HA, Green HJ, eds.
  Physiological Testing of the High-Performance Athlete. Human Kinetics; 1991:403–424. [M]
- Bok D, Jukić N, Foster C. Validation of session ratings of perceived exertion for quantifying
  training load in karate kata sessions. Biol Sport. 2022;39(4):849–855. PMC9536392. [O]
- Ceugniez M, Devanne H, Hermand E. Reliability and accuracy of the Fitbit Charge 4 photoplethysmography
  heart rate sensor in ecological conditions: validation study. JMIR Mhealth Uhealth. 2025;13:e54871.
  PMC11735015. [O]
- Edwards S. The Heart Rate Monitor Book. Fleet Feet Press; 1993. [M]
- Fernandez J, Mendez-Villanueva A, Pluim BM. Intensity of tennis match play. Br J Sports Med.
  2006;40(5):387–391. PMC2653872. [O]
- Foster C, Florhaug JA, Franklin J, et al. A new approach to monitoring exercise training. J Strength
  Cond Res. 2001;15(1):109–115. PubMed 11708692. [O: abstract]
- Garber CE, Blissmer B, Deschenes MR, et al. ACSM position stand: quantity and quality of exercise…
  Med Sci Sports Exerc. 2011;43(7):1334–1359. PubMed 21694556. [R: table via a secondary source; M]
- Gomes RV, Moreira A, Lodo L, Capitani CD, Aoki MS. Ecological validity of session RPE method for
  quantifying internal training load in tennis. Int J Sports Sci Coach. 2015;10(4):729–737.
  doi:10.1260/1747-9541.10.4.729. [O: abstract via search extract; R: Haddad 2017]
- Haddad M, Stylianides G, Djaoui L, Dellal A, Chamari K. Session-RPE method for training load
  monitoring: validity, ecological usefulness, and influencing factors. Front Neurosci. 2017;11:612.
  PMC5673663. [O]
- Impellizzeri FM, Rampinini E, Coutts AJ, Sassi A, Marcora SM. Use of RPE-based training load in
  soccer. Med Sci Sports Exerc. 2004;36(6):1042–1047. PubMed 15179175. [O: abstract]
- Lucia A, Hoyos J, Santalla A, Earnest C, Chicharro JL. Tour de France versus Vuelta a España: which is
  harder? Med Sci Sports Exerc. 2003;35(5):872–878. [M]
- Morton RH, Fitz-Clarke JR, Banister EW. Modeling human performance in running. J Appl Physiol.
  1990;69(3):1171–1177. [M]
- Murphy AP, Duffield R, Kellett A, Reid M. Comparison of athlete–coach perceptions of internal and
  external load markers for elite junior tennis training. Int J Sports Physiol Perform. 2014;9(5):751–756.
  [R]
- Swain DP, Abernathy KS, Smith CS, Lee SJ, Bunn SA. Target heart rates for the development of
  cardiorespiratory fitness. Med Sci Sports Exerc. 1994;26(1):112–116. [M]
- Tanaka H, Monahan KD, Seals DR. Age-predicted maximal heart rate revisited. J Am Coll Cardiol.
  2001;37(1):153–156. PubMed 11153730. [O: abstract; SEE R]
- Garmin FIT SDK 21.223.0, `profile.js` (session fields 24, 137, 168). [verified]
- Review only, search extracts: a secondary table citing Garber 2011 (ACSM bands); a later comparison of
  HRmax prediction equations giving Tanaka's SEE as 11.4 bpm (paper not identified). [R]
- Wrist-sensor studies seen in search extracts only: Forerunner 225 (JMIR Mhealth Uhealth 2017,
  PMC5374271); Fitbit and Garmin vívosmart HR+ in intervals (JMIR Mhealth Uhealth 2018;6(12):e10338);
  trail running incl. Fenix 5 (PLOS ONE 2020, PMC7458324). [R]

## 10. Review check (10 December 2026)

Each key claim was re-opened in review. **Verified** = the source text was seen in review;
**consistent** = a secondary text or extract agrees; **not verifiable here** = nothing could be opened.

| Claim | Source | Result |
|---|---|---|
| HR 140–160 bpm, 60–80 %HRmax; VO2 ≈ 50 % (46–56 %) VO2max; RPE 12.5–13 and 4 ± 1; ball in play 20–30 % / 10–15 %; lactate 1.8–2.8 mmol/l; "interpreted with caution"; HR–VO2 "overestimates" | Fernandez 2006 (PMC2653872) | verified |
| Tennis wrist vs chest strap: 2 players, 3 sessions, 4.9 h; bias −6.2; MAPE 8.9 %; MAE 12.8; LoA −37.2/+24.8; ICC 0.421; CCC 0.884; artefact 22.7 %; badminton and running values | Ceugniez 2025 (PMC11735015) | verified (the "for research or training purposes" wording was not found; replaced by the authors' own conclusion) |
| Edwards vs session RPE per sport; resistance 0.52 / 0.25; Gomes 12 players, 18.4 y, 384 sessions, 0.74 / 0.57 / 0.99, Edwards' TRIMP; "not validated with a known physiological response" | Haddad 2017 (PMC5673663) | verified |
| Gomes 2015: professional players; 384 training sessions, 23 simulated, 13 official matches; r 0.74 / 0.57 / 0.99 | search extract of the abstract | consistent; full text not seen |
| Karate kata: Banister r = 0.13 pooled | Bok 2022 (PMC9536392) | verified (8 athletes; Edwards pooled r = 0.53, n.s.) |
| Soccer r = 0.50–0.85, 19 players, Edwards / Banister / Lucia | Impellizzeri 2004 | consistent (abstract via repository and PubMed extracts) |
| Session RPE consistent with HR scores, higher in absolute terms | Foster 2001 | consistent (PubMed extract) |
| ACSM %HRR / %HRmax / RPE bands | Garber 2011, Table 4 | consistent for very light to moderate (secondary table); vigorous and near-maximal from memory |
| %HRmax = 0.64·%VO2max + 37 | Swain 1994 | consistent with the abstract's means; the equation itself not seen |
| HRmax = 208 − 0.7 × age; SEE | Tanaka 2001; later comparison | formula consistent; SEE 11.4 bpm (R) |
| FIT session fields 24, 137, 168 | FIT SDK 21.223.0 `profile.js` | verified |
| Garmin wrist sensors in other sports (Forerunner 225, vívosmart HR+, Fenix 5) | JMIR 2017, 2018; PLOS ONE 2020 | not verifiable here (search extracts only, as before) |
| Edwards 1993, Banister 1991, Morton 1990, Lucia 2003 | books / older papers | not verifiable here |
| Garmin → Health Connect HR sample spacing | none found | not verifiable here (§4) |

**Corrected in review:** the CR-10 band edges (§3.2), the tennis check and the "about one point above
feel" conclusion (§3.3, §8), the Ceugniez quote (§4), the list format (§7.3) and the detail's wording
(§7.4). **Added in review:** filling gaps of up to 60 s and the "sparse" note (§4, §7.1), and leaving
Garmin Strength records out (§7.2).

