# Training science → Spotter app logic (written when the app was called Forma)

Research brief for the logic in `src/core/lifting.ts`, `src/core/progression.ts`, `src/core/stats.ts`
and the defaults in `src/data/programs.ts`. Written 2026-12-02.

## Read this first: how this was sourced

- **The web was not reachable for this brief.** The session's shared web-search budget was already
  used up before this task began. `pubmed.ncbi.nlm.nih.gov` and `www.frontiersin.org` also failed to
  resolve, because they are outside this session's network allowlist. **No source was re-read for this
  document.** Every literature claim comes from my training knowledge (cutoff mid-2026).
- **Confidence tags.**
  - **[H]** I am confident of the claim.
  - **[M]** I am confident of the gist, but the exact figures need a check.
  - **[L]** This is my recollection or a coaching heuristic. Verify it before quoting it to users.
- **Links.** Paper links are PubMed title searches, so they resolve even if a DOI I recall is wrong.
  To verify them, allow `pubmed.ncbi.nlm.nih.gov` and `doi.org` in the environment, then re-run a
  check pass.
- **What is verified.** Everything tagged **[computed]** was produced by running code in this repo:
  the formula tables in `scratchpad/e1rm.py`, plus probes of the real `src/core` functions run with
  `node_modules/.bin/jiti`. Those numbers and bug findings are verified.

---

## 0. TL;DR: recommended changes

| Area | Current | Recommendation | Why |
|---|---|---|---|
| e1RM formula | 1 → w; 2–10 mean(Epley, Brzycki); 11–12 Epley; >12 null | **Keep the formula.** Headline e1RM and e1RM PRs should use only sets with **performed reps ≤ 10**. Sets with 11–12 reps feed the trend chart only, marked as low confidence. | The blend is within −1.5 % of the RTS chart for 2–10 reps [computed]. All equations lose accuracy above ~10 reps and vary by exercise (LeSuer 1997, Reynolds 2006, Nuzzo 2024). |
| RIR adjustment | adds 0–4 RIR to reps | **Cap the RIR shift at 3** (only RPE ≥ 7 counts). **PR detection uses unadjusted reps.** | A self-reported "RPE 6" now creates a fake e1RM PR [computed probe]. RIR estimates miss by ≈1 rep and get worse further from failure (Halperin 2022). |
| Deload (−10 %) | `round(load*0.9, inc)` | `min(floorTo(load*0.9, inc), load − inc)` | **Bug:** for loads ≤ 5×increment the "deload" returns the **same** weight (12.5→12.5, 10→10, 20→20 on a 5 kg stack) [computed]. |
| Weight jump | always +inc once all sets ≥ top | Jump only when the predicted reps at the new load are ≥ repMin. Otherwise progress reps past the top (soft cap repMax+3) and then jump. | Dumbbell and isolation jumps are 10–25 % of the load, which costs ~6 reps. The current rules cycle forever: jump → miss → miss → −10 % → back to the same weight [computed]. |
| Rep target | one target = weakest+1 | **A target per set**: each set below the top gets +1 rep. | A single target under-prescribes the stronger sets. |
| Break detection | none | Days since the exercise was last done: 11–20 → hold the load; 21–41 → −10 %; 42–90 → −20 %; >90 → −30 % and flag for recalibration. | Strength holds for about 3 weeks of detraining and declines after that (Bosquet 2013). These thresholds are a heuristic. |
| Rest defaults | barbell 150–180, machine 120–150, isolation 60–75, core 60 | Compound barbell **180 s**, compound machine/DB **120 s**, isolation **90 s** (60–75 s is fine for laterals, calves and abductors), core **60 s**. | Rest under 60 s slightly reduces hypertrophy. There is little extra gain beyond ~90 s (Singer 2024). 3 min beat 1 min in trained men (Schoenfeld 2016). |
| Warm-up | bar×10, 40×8, 60×5, 75×3, 85×1 for every compound | Scale the ramp by working reps. Drop the 85 % single when working sets are ≥ 8 reps. Never prescribe the bar for DB or machine work. Give later compounds for the same muscles a single feeder set. Isolations get none. | The current ramp is good for heavy barbell work and wasteful for hypertrophy sets and later exercises. `warmupRamp(30)` called without a `barKg` prescribes a 20 kg "bar" for dumbbells [computed]. |
| Plates | greedy, 1.25 kg smallest, lb plates converted to kg | Add 0.5 kg as an optional plate. Calculate in the plate's own unit (45 lb bar, not 20 kg). Use exact integer arithmetic. Use DP when plate counts are limited. | Greedy fails for limited counts, e.g. 30 kg/side with {20, 15} and no 10s or 5s. A 20 kg bar is not a 45 lb bar (0.41 kg off). |
| Weekly volume | 1 to the exercise's coarse group + 0.5 per other secondary group | Count **per muscle**: 1.0 for each primary muscle, 0.5 for each secondary (fractional method, Pelland 2024). Count only hard sets (RPE ≥ 6 or unrated). Start the week on **Sunday** in `he`. | The coarse groups "arms" and "legs" make a 10–20 band meaningless: legs need ~4× that. The `primary[]` list is currently ignored. |
| Volume of DB sets | load × reps | ×2 when `perHand` (two dumbbells). Keep e1RM and PRs per dumbbell. | `perHand` exists but `setVolume` ignores it. |
| Assisted bodyweight | e1RM uses BW − assistance | **No e1RM PR or weight PR for assisted sets.** PRs become "least assistance" and "reps at the same assistance". | **Bug:** BW 80, −10×6 then −20×12 registers an **e1RM PR** while the assistance doubled [computed probe]. |
| Decline bench | barbell decline in program A | Swap the second press for a **30° incline**. If the decline stays: ≤10–15°, a stable base, feet anchored, dumbbells or Smith. | Decline offers no reliable lower-pec advantage over flat. 30° incline adds clavicular-head stimulus (Lauver 2016; Rodríguez-Ridao 2020; Chaves 2024). |

---

## 1. Estimated 1RM

### 1.1 Formulas (w = load, r = reps to failure)

| Name (year) | 1RM = | Notes |
|---|---|---|
| Epley (1985) | `w·(1 + r/30)` | Gives 1.033 w at r = 1, so 1 rep must be special-cased. |
| Brzycki (1993) | `w·36/(37 − r)` | Exact at r = 1. Asymptote at 37 reps. Its author advised r ≤ 10. Equals Epley exactly at r = 10. |
| Lombardi (1989) | `w·r^0.10` | Flattens quickly: −7 % vs RTS at 10 reps. |
| Mayhew et al. (1992) | `100w/(52.2 + 41.9·e^(−0.055r))` | Derived from bench press. Gives **1.089 w at r = 1**, so 1 rep must be special-cased. |
| Wathan (1994) | `100w/(48.8 + 53.8·e^(−0.075r))` | Gives 1.013 w at r = 1. The closest match to RTS for 2–10 reps. |
| O'Conner et al. (1989) | `w·(1 + 0.025r)` | Most conservative. |
| Lander (1985) | `100w/(101.3 − 2.67123r)` | Close to Brzycki. |

### 1.2 What the accuracy studies say

- **LeSuer et al. 1997** (JSCR 11:211) [M]. Seven equations were tested in 67 untrained students on bench press, squat and deadlift, with sets taken to failure at ≤ 10 reps.
  - All equations were reasonable for **bench press**. Mayhew and Wathan were closest.
  - Squat was predicted less well. Wathan was the best.
  - **Every equation significantly under-predicted deadlift** (roughly 10 % or more).
  - Takeaway: accuracy depends on the lift, and the same set of reps means different things on different exercises.
- **Reynolds, Gordon & Robergs 2006** (JSCR 20:584) [M]. A **5RM predicted 1RM better than a 10RM, and much better than a 20RM**, on chest press and leg press. Error grows with reps.
- **Nuzzo et al. 2024** (Sports Med 54:303, meta-regression of reps at %1RM) [M].
  - Average reps at a given %1RM vary widely between people. The prediction intervals span many reps at 70–80 % 1RM.
  - Reps also vary between exercises. Lower-body and machine exercises (leg press) allow more reps than upper-body free weights at the same %.
  - Training status and sex had smaller effects.
- **Hoeger et al. 1990** [M] found the same pattern. At 80 % 1RM, trained men did ~19 reps on the leg press but ~12 on the bench press and only ~7 on the leg curl.
  - A 19-rep leg-press set therefore overestimates 1RM by ~30 % with any standard formula.
- **Implications for Forma:**
  1. e1RM is a **within-exercise trend metric**, not a true max. Never compare it across exercises.
  2. Trust it most at ≤ 10 reps, and best at ≤ 6 reps.
  3. For machines and isolation exercises, label it as a strength trend rather than "your 1RM", or show "best set" instead.

### 1.3 Forma's blend against the RTS chart [computed]

- **What the RTS chart is.** The RTS (Tuchscherer, *Reactive Training Manual*, 2008; reproduced in Helms et al. 2016) is one sequence
  `f(n)`. n = reps + RIR, and half-RPEs are linear interpolations, so **"RIR adds unperformed reps" is exactly the RTS model.**
- **The sequence:** f(1..15) = 100, 95.5, 92.2, 89.2, 86.3, 83.7, 81.1, 78.6, 76.2, 73.9, 70.7, 68.0, 65.3, 62.6, 59.9 % [M on the values; they are the widely reproduced chart].
- **How to read the table:** each cell is the multiplier 1RM/w, with the difference from RTS in brackets.

| n | RTS | Epley | Brzycki | Lombardi | Mayhew | Wathan | **Forma** |
|---|---|---|---|---|---|---|---|
| 1 | 1.000 | 1.033 (+3.3 %) | 1.000 | 1.000 | 1.089 (+8.9 %) | 1.013 (+1.3 %) | **1.000** |
| 2 | 1.047 | 1.067 (+1.9) | 1.029 (−1.8) | 1.072 (+2.4) | 1.114 (+6.4) | 1.051 (+0.4) | **1.048 (0.0)** |
| 3 | 1.085 | 1.100 (+1.4) | 1.059 (−2.4) | 1.116 (+2.9) | 1.140 (+5.1) | 1.090 (+0.5) | **1.079 (−0.5)** |
| 5 | 1.159 | 1.167 (+0.7) | 1.125 (−2.9) | 1.175 (+1.4) | 1.190 (+2.7) | 1.166 (+0.6) | **1.146 (−1.1)** |
| 8 | 1.272 | 1.267 (−0.4) | 1.241 (−2.4) | 1.231 (−3.2) | 1.263 (−0.7) | 1.277 (+0.3) | **1.254 (−1.4)** |
| 10 | 1.353 | 1.333 (−1.5) | 1.333 (−1.5) | 1.259 (−7.0) | 1.309 (−3.2) | 1.347 (−0.4) | **1.333 (−1.5)** |
| 11 | 1.414 | 1.367 (−3.4) | 1.385 (−2.1) | 1.271 (−10.1) | 1.332 (−5.8) | 1.382 (−2.3) | **1.367 (−3.4)** |
| 12 | 1.471 | 1.400 (−4.8) | 1.440 (−2.1) | 1.282 (−12.8) | 1.354 (−7.9) | 1.415 (−3.8) | **1.400 (−4.8)** |
| 15 | 1.669 | 1.500 (−10.2) | 1.636 (−2.0) | 1.311 (−21.5) | 1.417 (−15.1) | 1.509 (−9.6) | – |

**Findings:**

- **Accuracy.** For 2–10 reps the blend sits 0 to −1.5 % under RTS. That is a slightly conservative bias, and it is smaller than the spread between people.
  - Wathan tracks RTS within ±0.7 % for 2–10 reps.
  - Switching formula would buy ≤ 1.5 % and **shift every user's historical e1RM**. It is not worth it.
- **Continuity.** Epley = Brzycki at r = 10, so the 10 → 11 handover has no step.
- **Bias at 11–12.** Epley is the lowest estimate there (−3 to −5 %). That is a good bias for PR detection, because it produces fewer false PRs.
- **`weightForReps`.** It averages the two inverses rather than inverting the averaged formula. The round-trip error is ≤ 0.04 % (100 → 100.036 kg at 3–4 reps). Cosmetic only.

### 1.4 RPE / RIR

- **The scale.** RIR-based RPE (Zourdos et al. 2016; Helms et al. 2016) [H]: RPE 10 = 0 RIR, 9 = 1, 8 = 2, 7 = 3, and so on. Half-points mean "maybe one more".
- **How accurate people are.** Halperin et al. 2022 (Sports Med; scoping review and exploratory meta-analysis) [M]:
  - Lifters mis-predict reps-to-failure by **≈1 rep on average**, usually underestimating.
  - Predictions are **more accurate closer to failure** (≤ 3–5 RIR) and on heavier, lower-rep sets.
  - Predictions made far from failure (RPE ≤ 6) are unreliable.
- **Current code.** `rpeToRir` clamps RIR to 0–4, so RPE 5 is treated as RPE 6. Because adding RIR can push n above 12, a 12-rep set at RPE 8 currently gets **no** e1RM at all.

### 1.5 Evaluation of the current `estimate1RM`

- **Sound:**
  - The special case for 1 rep.
  - The 2–10 blend.
  - Epley for 11–12.
  - The `>12 → null` cutoff.
  - RIR applied as extra reps, which is RTS-consistent.
- **Issues:**
  1. **PRs from claimed RPE** [computed probe].
     - History: 100×6 and 105×5. A new set of 100×5 @ RPE 6 gets n = 9, e1RM 129.3, and fires an `e1rm` PR, even though the set is objectively worse than both history sets.
     - Fix: PR logic uses **performed reps only**. The RPE-adjusted e1RM is an opt-in chart overlay.
  2. **Reps 11–12 drive the headline number.**
     - High-rep sets on machines inflate it (see Hoeger above).
     - Fix: the headline e1RM and e1RM PRs come only from performed reps ≤ 10. 11–12 stays on the chart as a hollow, low-confidence dot.
  3. **RIR cap.** Use at most 3 RIR (RPE ≥ 7). Ignore lower RPE for e1RM.

### 1.6 Spec

```ts
export const E1RM_HEADLINE_MAX_REPS = 10   // PRs + "Est. 1RM" tile
export const E1RM_CHART_MAX_REPS = 12      // trend chart (11–12 drawn as low-confidence)
export const E1RM_MAX_RIR = 3              // RPE < 7 ignored for the adjustment

estimate1RM(w, reps, rir = 0, { forPR = false } = {}) {
  const adj = forPR ? 0 : Math.min(E1RM_MAX_RIR, Math.max(0, rir))
  const n = reps + adj
  if (reps > (forPR ? E1RM_HEADLINE_MAX_REPS : E1RM_CHART_MAX_REPS)) return null
  if (n === 1) return w
  if (n <= 10) return (epley(w, n) + brzycki(w, n)) / 2
  if (n <= 15) return epley(w, n)          // conservative continuation for RIR-shifted sets
  return null
}
```

- Display e1RM rounded to 0.5 kg or 1 lb, prefixed with "≈".
- Show its provenance: "≈ 118 kg · from 100 × 6 @ RPE 9".
- For `category === 'isolation'` or `equipment === 'machine'`, title the tile "Strength trend (e1RM)" and lead with "Best set".

---

## 2. Progression

### 2.1 Double progression: standard practice [H]

1. Pick a rep range, e.g. 8–12.
2. Keep the load until **all** working sets reach the top of the range at acceptable effort.
3. Then add the smallest practical increment and restart near the bottom of the range.

Common variants:

- **Total-reps threshold.** Increase when the sum of reps reaches sets × top. Liftosaur's `sum` progression works this way [L].
- **"Top set + back-offs".** Only the first set must hit the top.
- **RPE gate.** Increase only if the last set was ≤ RPE 9.

Range width must absorb the load jump: **1 rep ≈ 2.5–3.5 % of e1RM** in the 5–12 rep zone (Epley slope 1/30).

### 2.2 How competitors generate suggestions [L]

All of this is from memory and could not be checked this session.

- **Alpha Progression.**
  - Logs reps and RIR per set and keeps a per-exercise strength estimate.
  - The next session's load and reps aim at the plan's target RIR and rep range.
  - Beating the target raises the load in proportion. Missing it holds the load or lowers it.
  - Its plans have built-in deload weeks.
- **RP Hypertrophy app.**
  - Runs mesocycles of 4–6 weeks plus a deload week.
  - Target RIR ramps down each week, roughly 3 → 2 → 1 → 0.
  - After each muscle's session it asks about **pump, soreness/recovery, workload and joint pain**. The answers add or remove sets (about 0 to +2 per muscle per week) and hold or raise the load.
  - The deload week has about half the sets at lighter loads.
- **Liftosaur.**
  - Users program progressions in Liftoscript. The built-ins include:
    - `lp`: linear progression with a configurable increment, successes before an increase, a decrement after N failures (e.g. −10 % after 3 failures).
    - `dp`: double progression (increment, min reps, max reps).
    - `sum`: the total-reps trigger.
    - Custom state-variable logic.
- **Boostcamp.**
  - Coach-written programs (GZCLP, nSuns, 5/3/1, PHUL, creator programs) expressed as % of 1RM or training max.
  - Loads are computed from the stored 1RM/TM. AMRAP results update the TM in programs that use them.
  - There is no generic per-set algorithm.
- **StrongLifts 5×5** [M].
  - +2.5 kg per session (+5 kg on deadlift).
  - After 3 failed sessions at a weight, deload 10 %.
- **Strong and Hevy.** Neither auto-progresses. They show the "previous" values. Hevy's routine rep ranges are a planning aid only.

### 2.3 Increments by equipment

These are defaults for `incrementKg`. Users override them per exercise through `ExercisePrefs.incrementKg`.

| Equipment | kg default | lb default | Notes |
|---|---|---|---|
| Barbell, upper body (bench, OHP, row) | **2.5** (1.25/side) | 5 | Offer 1.0 when the user has 0.5 kg fractional plates. |
| Barbell, lower body (squat, RDL, deadlift) | **2.5** (5 for novices on deadlift) | 5–10 | |
| EZ / Smith | 2.5 | 5 | Smith bar weight varies (≈ 6–25 kg). Make it user-entered. |
| Dumbbells (per hand) | **2** | 5 | kg racks are usually 1 kg steps to 10 kg, then 2 or 2.5 kg steps. Let the user pick their rack: {1, 2, 2.5}. |
| Machine, selectorized stack | **5** | 10 | Real stacks come in 2.5, 4.5, 5, 7 and 10 kg plates. Many have a 1.25–2.5 kg add-on "half plate". |
| Cable stack | **2.5** | 5 | 2:1 pulleys halve the effective load. Use the pin number as the logged value only if it stays consistent. |
| Weighted bodyweight (belt) | 2.5 | 5 | Or progress reps first. |
| Assisted machine | **−5** assistance | −10 | Progress by *removing* assistance. |

### 2.4 The coarse-increment problem [computed]

This table shows predicted reps after a single jump, starting from a set at the top of the range. It uses Forma's own e1RM inverse.

| Load → new load (jump %) | Top of range | Predicted reps after jump |
|---|---|---|
| Bench 100 → 102.5 kg (+2 %) | 8 | ~7.2 |
| 60 → 62.5 kg (+4 %) | 12 | ~10.3 |
| DB 20 → 22 kg (+10 %) | 12 | ~8.5 |
| DB 10 → 12 kg (+20 %) | 12 | **~5.6** |
| Lateral raise 8 → 10 kg (+25 %) | 15 | **~6.5** |
| Stack 40 → 45 kg (+12 %) | 12 | ~7.7 |
| Stack 25 → 30 kg (+20 %) | 15 | ~7.9 |

- Any jump above about (repMax − repMin) × 3 % of the load drops the lifter below repMin.
- **Loop with the current rules:** jump → below min → hold → below min again → −10 %. Rounding then lands back on the old load (§2.6), and the cycle repeats.

### 2.5 Deloads and breaks

**Reactive deload (misses).**
- Repeated failure at the same load: 2–3 consecutive sessions below repMin → reduce 5–10 % and rebuild.
- StrongLifts, GZCLP and Liftosaur's `lp` defaults all fit this pattern: 3 failures → −10 %.
- Forma's "2 sessions → −10 %" is fine for hypertrophy ranges.

**Scheduled deloads** [M].
- Surveys of coaches find deloads every ~4–8 weeks (median ≈ 5–6), lasting ~1 week.
- Volume drops ~30–50 % and intensity is kept or slightly reduced (Bell et al. 2022/2024).
- Coleman et al. 2024 (PeerJ) [M]: a 1-week training break in the middle of a 9-week program gave similar hypertrophy and slightly smaller lower-body strength gains than continuous training.
- App guidance: offer a deload suggestion after about 6 weeks of uninterrupted training, or when e1RM is stalled or falling across ≥ 2 key lifts for 3 sessions. Never force it.

**Detraining and breaks.**
- Bosquet et al. 2013 meta-analysis [M]: maximal strength is largely preserved for up to **~3 weeks** without training and declines progressively after that. Untrained or recently trained people lose it faster.
- Ogasawara et al. 2013 [M]: a "6 weeks on / 3 weeks off" schedule matched continuous training for hypertrophy and 1RM over 24 weeks. Losses during breaks were regained quickly ("muscle memory").

**Break heuristic** [L]. Key it on days since **this exercise** was last done:

| Gap | Suggestion |
|---|---|
| ≤ 10 d | Normal rule |
| 11–20 d | Hold the load. No increase this session. |
| 21–41 d | −10 % |
| 42–90 d | −20 % |
| > 90 d | −30 % and mark the exercise "recalibrate": the first session's RPE re-anchors it |

- Show a session-level "Welcome back" banner when the **whole log** has been idle for ≥ 14 days.
- Use the RIR feedback from that first session to re-converge quickly.

### 2.6 Evaluation of the current rule set

**Correct:**
- All sets ≥ top → +increment and reset to repMin.
- Hold after a single miss.
- Deload after 2 consecutive misses at the same load.
- Modal working load.

**Bugs [computed probe of `suggestNext`; two sessions at 7/6/6 and 7/6/5 reps, range 8–12]:**

| Load / increment | Returned "deload" weight |
|---|---|
| 12.5 / 2.5 | **12.5** (no-op) |
| 10 / 2.5 | **10** |
| 20 / 5 (stack) | **20** |
| 10 / 2 (DB) | **10** |
| 40 / 5 | 35 ✓ |

- Cause: `Math.round(load*0.9 / inc)` rounds back up whenever 10 % of the load is less than inc/2.

**Gaps:**
1. No feasibility check on the weight jump (§2.4).
2. A single rep target for all sets.
3. No break detection.
4. RPE is ignored. Hitting the top at RPE 10 on every set is still a pass in classic double progression, which is fine, but RPE could be an optional accelerator.

### 2.7 Recommended algorithm

```ts
const floorTo = (v: number, s: number) => Number((Math.floor(v / s + 1e-9) * s).toFixed(3))

function suggestNext(history, repMin, repMax, inc, now = Date.now()): Suggestion {
  const last = /* latest session with working sets */
  if (!last) return { kind: 'new', weightKg: null, reps: repMin }
  const load = workingLoad(last.sets)!, reps = repsAt(last, load)          // per-set array

  // 0. Break detection (days since this exercise)
  const gapD = (now - last.completedAt) / 864e5
  if (gapD > 20) {
    const pct = gapD > 90 ? 0.30 : gapD > 41 ? 0.20 : 0.10
    return { kind: 'deload', reason: 'break', weightKg: Math.min(floorTo(load * (1 - pct), inc), load - inc), reps: repMin }
  }
  if (gapD > 10) return { kind: 'hold', reason: 'break', weightKg: load, reps: Math.min(...reps) }

  // 1. Top of range on every set → try to add load, but only if it is feasible
  if (reps.every(r => r >= repMax)) {
    const e1 = Math.max(...reps.map(r => estimate1RM(load, r)!))
    const next = load + inc
    const predicted = repsForLoad(e1, next)                    // inverse of estimate1RM
    if (predicted >= repMin || Math.min(...reps) >= repMax + 3)
      return { kind: 'weight', weightKg: next, reps: Math.max(repMin, Math.floor(predicted)) }
    return { kind: 'reps', reason: 'increment-too-big', weightKg: load, perSet: reps.map(r => r + 1) }
  }

  // 2. Two consecutive sessions below repMin at the same load → real deload
  if (belowMinTwiceAtSameLoad) {
    return { kind: 'deload', weightKg: Math.max(0, Math.min(floorTo(load * 0.9, inc), load - inc)), reps: repMin }
  }
  if (reps.some(r => r < repMin)) return { kind: 'hold', weightKg: load, perSet: reps.map(r => Math.max(r, repMin)) }

  // 3. Rep progression, per set
  return { kind: 'reps', weightKg: load, perSet: reps.map(r => Math.min(repMax, r + 1)) }
}
```

**Optional RPE accelerator.** If every set is at the top **and** the last set's RPE is ≤ 7, suggest +2 increments, still subject to the feasibility check.

**UI copy:**
- "increment-too-big" → "Next jump is +20 %. Keep 10 kg and aim for 13 reps, or use a 1 kg add-on."

---

## 3. Rest periods

**Evidence:**

- **Schoenfeld et al. 2016** (JSCR 30:1805) [H gist, M details].
  - 21 resistance-trained men did 3 sets of 8–12RM on 7 exercises, 3×/week for 8 weeks.
  - **3-min rest beat 1-min rest** for squat and bench 1RM and for anterior-thigh muscle thickness. Triceps showed a trend.
- **Singer et al. 2024** (Front Sports Act Living 6:1429789, Bayesian meta-analysis) [M].
  - There is a **small hypertrophy advantage for rest > 60 s** over shorter rest.
  - **No appreciable additional benefit beyond ~90 s.**
  - Authors' practical take: rest at least ~90 s and use longer rest when it helps keep reps up.
- **Grgic et al. 2017 review** [M]: longer rest tends to favour trained lifters. The evidence is mixed in novices.
- **Longer rest preserves reps** (load × reps), which is the mechanism behind the effect.
- **Refalo et al. 2023 and Robinson, Pelland et al. 2024** [M]. Their work on proximity to failure and volume dose-response implies that whatever lets you take each set close to failure with good reps matters more than the clock.
  - Hypertrophy is similar from about 0 to 3 RIR when sets are equated.
  - Strength is largely insensitive to proximity to failure.
  - Practical result: rest is a **minimum** and the lifter goes when ready.

**Forma defaults.** Each value is a minimum. The timer shows ±15 s and +30 s buttons.

| Type | Default | Range shown in UI | Examples |
|---|---|---|---|
| Compound barbell (and heavy DB compounds) | **180 s** | 150–240 (≤ 5-rep work: 180–300) | squat, bench, OHP, RDL, row |
| Compound machine / cable / DB | **120 s** | 90–180 | leg press, hack squat, chest press, lat pulldown, seated row, pull-up |
| Isolation | **90 s** | 60–120 | curls, extensions, pec deck, leg ext/curl |
| Small-muscle isolation | 75 s | 60–90 | laterals, rear delts, calves, abductors |
| Core | **60 s** | 45–90 | crunch machine, leg raise, plank |
| Superset (antagonist pair) | 60 s between exercises, 120 s after the pair | | |

**Changes to `programs.ts`:**
- Bench 150 → **180** (150 is fine as an upper/lower-body split default).
- Leg extension, leg curl and arm isolations 75 → **90**.
- Keep 60 s for laterals, face pulls, calves, abduction and core.

---

## 4. Warm-ups

**Evidence** [M].
- Specific warm-up sets (the same lift at a lighter load) improve subsequent strength performance (McCrary et al. 2015, BJSM systematic review of upper-body warm-ups).
- Adding a short general warm-up to the specific sets helped leg-press 1RM in Abad et al. 2011.
- There is no evidence that warm-ups improve hypertrophy. Their purpose is performance and readiness, so **keep warm-up fatigue low**: few reps as the load climbs, and no sets near failure.

**Current ramp [computed]:**
- 100 kg → 20×10, 40×8, 60×5, 75×3, 85×1.
- 60 kg → 20×10, 25×8, 35×5, 45×3, 50×1.
- At hypertrophy loads (working set ≈ 70–77 % 1RM for 8–12 reps), 85 % of working weight is only ~60–65 % 1RM. The single adds time, not readiness.

**Comparison with Hevy.** Hevy's 40/60/80 % default is lean. Its rep counts are as briefed and were unverified this session. Forma's 5-step ramp is better for heavy (≤ 6-rep) barbell work and overkill for 10–15-rep machine work.

**Recommended spec.** Loads are a percentage of the working weight, rounded to loadable values and de-duplicated.

| Working reps | Ramp |
|---|---|
| ≤ 5 (heavy) | bar×10 · 40 %×6–8 · 60 %×4–5 · 75 %×3 · 85 %×1–2 · (≥ 120 kg: 92 %×1) |
| 6–9 | bar×10 · 40 %×8 · 60 %×5 · 80 %×3 |
| ≥ 10 | (bar×10) · 50 %×8–10 · 75 %×4 |

**Rules:**
1. Only **barbell, EZ and Smith** get a "bar" step. Dumbbells and machines start at 40–50 % of working load.
   - Dumbbells: round to the rack.
   - Machines: round to the stack step.
2. Prescribe the **full ramp only for the first exercise of a movement pattern** (squat, hinge, horizontal press, vertical press, horizontal pull, vertical pull).
   - Later compounds hitting the same muscles get **one feeder set**: 60–70 % × 4–6.
3. **Isolations: no warm-up by default.**
   - Offer 1 × 50 % × 10–12 when the isolation is the first exercise for that joint in the session (e.g. leg extension first), or when the user has flagged a joint note.
4. Keep the existing skip rule: no near-max single when working weight < 2.5 × bar.
5. Never let a warm-up equal or exceed working weight (already done).
6. Warm-ups never count toward volume, PRs or progression (already done).

---

## 5. Plate calculator standards

### 5.1 Bars [H unless noted]

| Bar | Weight | Notes |
|---|---|---|
| Men's Olympic (IWF/IPF) | **20 kg** | 2200 mm long, 28 mm grip (IWF), 50 mm sleeves |
| Women's Olympic | **15 kg** | 2010 mm long, 25 mm grip |
| Technique / training | 10 kg (also 5–7 kg aluminium) | |
| EZ curl | 7–12 kg, commonly 10 [M] | Varies by brand. Make it user-editable. |
| Trap / hex | 20–30 kg [M] | User-editable |
| Smith machine | ≈ 6–25 kg [M] | Counterbalanced bars are lighter. User-editable. |
| lb: standard / women's / technique | **45 lb** (20.41 kg) / 35 lb / 15 lb | Calculate in lb. Don't use 20 kg. |
| Competition collars | 2.5 kg each (IWF/IPF) | Off by default. Gym spring clips are ~0.1 kg and ignored. |

### 5.2 Plate sets

- **kg:** 25 / 20 / 15 / 10 / 5 / 2.5 / 1.25, plus **0.5 as an optional "fractional"** plate (IWF change plates also include 2 / 1.5 / 1 / 0.5; IPF adds 0.25).
  - Current `DEFAULT_PLATES_KG` lacks 0.5. Add it behind a toggle.
- **lb:** 45 / 35 / 25 / 10 / 5 / 2.5, with optional 55, 100 and fractional 1.25.

### 5.3 IWF colour code [H for IWF; M for IPF details]

| Plate | Colour | Hex suggestion | Approx Ø, calibrated steel (drawing only) [L] |
|---|---|---|---|
| 25 kg | Red | `#D32F2F` | 450 mm |
| 20 kg | Blue | `#1565C0` | 450 mm |
| 15 kg | Yellow | `#F9A825` | 400 mm |
| 10 kg | Green | `#2E7D32` | 325 mm |
| 5 kg | White | `#F5F5F5` (needs a dark outline) | 230 mm |
| 2.5 kg | Red, small (IWF). IPF uses black. | `#D32F2F` / `#212121` | 190 mm |
| 2 kg | Blue, small (IWF) | `#1565C0` | 180 mm |
| 1.5 kg | Yellow, small (IWF) | `#F9A825` | 175 mm |
| 1.25 kg | Chrome (IPF / gyms) | `#B0BEC5` | 160 mm |
| 1 kg | Green, small (IWF) | `#2E7D32` | 160 mm |
| 0.5 kg | White (IWF) / chrome | `#F5F5F5` / `#B0BEC5` | 135 mm |

- **Bumper plates** (10–25 kg) are all 450 mm and differ in thickness. That is fine for a "bumper" drawing style.
- **lb colours** have no governing standard. Use the common bumper convention: 55 red, 45 blue, 35 yellow, 25 green, 10 white; 5 and 2.5 are small and chrome or black.
- **Diagram rules:**
  - Draw one side, heaviest plate innermost.
  - Plate height is proportional to Ø and plate width to thickness.
  - Label each plate.
  - Show "per side" and a "total" check.
  - Give white plates an outline in both themes.
  - Never rely on colour alone (a11y): always print the number.

### 5.4 Algorithm notes

- **Use exact arithmetic.** Work in integer units: grams, or 0.25 lb × 4.
- **Greedy is optimal** for the standard sets with unlimited plates.
  - With limited `counts`, it can fail. Example: 30 kg/side with {20×1, 15×2} and no 10s or 5s. Greedy picks 20 and gets stuck, while 15+15 works.
  - Use a small DP or BFS that minimises plate count. Target space ≤ 300 kg/side ÷ 0.25 = 1200 states, which is trivial.
- **When the target is unreachable,** return both the nearest-under and the nearest-over loads.
- **Unit mismatch.** `DEFAULT_PLATES_LB_AS_KG` paired with a 20 kg bar mis-states lb setups by 0.41 kg. Carry `barKg` per unit system.

---

## 6. Weekly hard sets per muscle

### 6.1 Evidence

- **Schoenfeld, Ogborn & Krieger 2017** (J Sports Sci 35:1073) [H gist, M figures].
  - A graded dose-response for hypertrophy: **< 5 sets/week ≈ 5.4 % growth, 5–9 ≈ 6.6 %, ≥ 10 ≈ 9.8 %**.
  - Each extra weekly set adds ≈ 0.37 %.
- **Baz-Valle et al. 2022** (J Hum Kinet) [M]: 12–20 weekly sets per muscle is a reasonable range for trained lifters. There was no clear additional benefit above that.
- **Pelland et al. 2024** (SportRxiv preprint; later published in a journal; dose-response meta-regressions on weekly volume and frequency) [M].
  - **Hypertrophy keeps rising with volume, with diminishing returns.**
  - **Strength flattens at much lower volumes.**
  - Frequency matters little once volume is equated.
  - The volume was counted **fractionally**: direct set = 1, indirect (synergist) set = 0.5. That method fit as well as or better than direct-only or total counting.
  - This is the basis for Forma's fractional counting.
- **Refalo et al. 2023 / Robinson et al. 2024** [M]: sets need to be **hard**, within roughly 0–3 (to 4) RIR, to count fully.

### 6.2 RP volume landmarks

Source: Israetel / Renaissance Periodization. These are coaching heuristics, not study outputs [L, from memory].

| Muscle | MV | MEV | MAV | MRV |
|---|---|---|---|---|
| Chest | 4 | 6 | 12–20 | 22 |
| Back (lats + upper back) | 6 | 10 | 14–22 | 25 |
| Quads | 6 | 8 | 12–18 | 20 |
| Hamstrings | 3 | 4–6 | 10–16 | 20 |
| Glutes | 0 | 0 | 4–12 | 16 |
| Side delts | 0–6 | 8 | 16–22 | 26 |
| Rear delts | 0 | 6 | 12–18 | 22–26 |
| Front delts | 0 | 0 | 6–8 | 12 |
| Biceps | 4–5 | 8 | 14–20 | 26 |
| Triceps | 4 | 6 | 10–14 | 18 |
| Calves | 6 | 8 | 12–16 | 20 |
| Abs | 0 | 0 | 16–20 | 25 |
| Traps | 0 | 0 | 12–20 | 26 |

Key: MV = maintenance volume, MEV = minimum effective volume, MAV = maximum adaptive volume, MRV = maximum recoverable volume.

### 6.3 Dashboard spec

**Counting:**
- Count **per muscle**, not per coarse group. Each `primary` muscle gets 1.0 and each `secondary` muscle gets 0.5.
- If a muscle appears in both lists, take the max of the two, not the sum.
- Group into about 12 display muscles: chest, back (lats + upper back), side delts, rear delts, front delts, biceps, triceps, quads, hamstrings, glutes, calves, abs. Keep the coarse 6 groups only as filters.
- **Hard set:** a done, non-warm-up set with reps > 0 and (RPE ≥ 6 or unrated). Sets with RPE < 6 count 0.
- **Window:** a calendar week whose first day follows the locale. **`he` = Sunday** (Israel). `en` follows the device locale.
  - Also show a rolling 7-day view in the detail screen.

**Bands.** Colour plus text label, never colour alone.

| Weekly fractional sets | Label |
|---|---|
| < 4 | "Maintenance" (grey) |
| 4–9 | "Some growth" (muted) |
| **10–20** | **"Productive"** (accent). This is the default target band. |
| 21–25 | "High: watch recovery" |
| > 25 | "Very high: probably more than you recover from" |

- Muscle-specific overrides from the RP table: front delts and glutes are 0–12 (pressing and squatting already cover them), side delts and biceps go up to ~22, and triceps 10–18.

**Why the current `setsPerGroup` is misleading:**
- It ignores `primary[]` and credits only `ex.group`.
- "arms" pools biceps and triceps, and "legs" pools quads, hamstrings, glutes and calves.
- Worked example: the owner's A/B program at 2×A + 2×B per week. This assumes the generated muscle lists match the usual anatomy.
  - Per muscle the counts would be roughly: chest 24, triceps ~24, **biceps ~36** (24 direct + pull-up/row indirect), back ~24, quads 16, side delts 8, rear delts 8+, calves 8.
  - The coarse view would show "arms 40+" and "legs ~50", which is meaningless against a 10–20 band.
  - The per-muscle view correctly flags biceps above RP's MRV and side delts at MEV.
  - At 3 sessions a week, multiply by 0.75.

---

## 7. PRs worth tracking

| PR | Definition | Applies to |
|---|---|---|
| **e1RM** | Best `estimate1RM` from **performed reps ≤ 10**, with no RIR adjustment | weight_reps; weighted BW (load = BW + added) |
| **Heaviest weight** | Max load for ≥ 1 rep. For BW exercises: max **added** load > 0. | weight_reps, weighted BW |
| **Rep PR at load** | More reps than ever at the **same** load, with tolerance ±0.05 kg. A rep PR at a load never used before is not a PR. | all |
| **Rep-max table** | Best load for each rep count 1–12 (the "nRM" table that Strong shows) | weight_reps |
| **Best set volume** | max(load × reps), where load includes the ×2 for two dumbbells | weight_reps |
| **Session volume** | Σ working-set volume for the exercise in one session | weight_reps |
| **Max reps (BW)** | At 0 added load | bodyweight_reps |
| **Least assistance** | Smallest assistance for ≥ N reps (N = the user's rep floor, default 5) | assisted |
| **Longest hold** | Max duration, optionally at a load | duration |

**Edge cases and rules:**

1. **Assisted exercises** (weight < 0).
   - Disable e1RM and weight PRs. Celebrate only:
     - Less assistance (−20 → −15 kg).
     - More reps at the same assistance.
     - The first unassisted rep (a 0 kg milestone).
   - Current code: the weight PR is correctly gated by `w > 0`, but **the e1RM path fires** [computed probe]. At BW 80, history −10 kg × 6 (e1RM 82.6), a new set at −20 kg × 12 scores Epley 84.0 → `['e1rm']`.
2. **Bodyweight drift.**
   - For BW exercises, e1RM uses the bodyweight logged on the set's date.
   - `exerciseSeries` already does this via `bodyweightAt`, but `prsForSet` and `buildPRBook` use one bw for all history. The chart and the PR badge can therefore disagree.
   - Use the per-date bodyweight in both, and **never award a PR whose only cause is a heavier bodyweight**: require added load or reps to improve.
   - If no bodyweight has ever been logged, compute no e1RM. Show reps and added-load PRs only.
3. **RPE-adjusted e1RM never awards PRs** (§1.5).
4. **Units.**
   - Store kg. Compare with an epsilon of ≈ 0.05 kg, not 1e-9.
   - Otherwise a lb↔kg round trip (100 lb = 45.359 kg, re-entered as 45.36) can mint or block PRs.
5. **First session:** no PRs (already implemented).
6. **History edits and deletes:** recompute the PR book from scratch. It is cheap per exercise.
7. **Drop sets, failure and myo-reps:** they count for rep and volume PRs at their own load. They are excluded from e1RM PRs if flagged `drop`.
8. **Variants are separate exercises.**
   - Never merge DB bench with barbell bench, or decline with flat. Decline has a shorter ROM and allows more load.

---

## 8. Bodyweight and dumbbell logging conventions

### Bodyweight exercises (`bodyweight_reps`)

- **The logged field is the delta:**
  - `+kg` = added load (belt, vest, DB between the feet).
  - `−kg` = assistance (machine counterweight).
  - `0` = strict bodyweight.
  - Hevy splits these into "Weighted Bodyweight" and "Assisted Bodyweight" exercise types [M]. Forma's single signed field is cleaner. Show it as "+10 kg" or "−20 kg assist", never as a bare negative number.
- **Effective load** = BW(date) + delta. Use it for e1RM and volume on pull-ups, chin-ups and dips.
  - Precisely, a pull-up moves ~95 % of BW (the hands and forearms stay fixed). Ignore this and use 1.0, as other apps do.
- **Push-ups:** ground reaction force is ~64 % BW in a standard push-up, ~49 % from the knees, and ~70–75 % with the feet elevated (Ebben et al. 2011) [M].
  - If push-ups get volume at all, use `bwFactor = 0.65`. Otherwise count them as reps only.
  - Add an optional `bwFactor` per exercise: pull-up/chin-up/dip 1.0, push-up 0.65, others 0 (reps only).
- **Bands** are not kilograms. Log them as a tag, e.g. "band: red", and exclude band sets from load-based PRs.
- **Progression for pull-ups:**
  1. Reps first, within the range.
  2. Then +2.5 kg added load.
  3. For assisted work, step down assistance by one stack plate.
  - Program A/B's `pull-up 8 × 5–12` works with the signed delta and this progression.

### Dumbbells

- **Log the number on one dumbbell.** This is the industry convention (Strong, Hevy) [M], and it matches what the user reads off the rack.
- **Volume:**
  - `perHand` (two DBs at once, e.g. DB bench or seated curl): × 2.
  - Single-DB unilateral work (one-arm row): × 1 per side. If reps are logged per side and both sides are done, multiply the set by 2.
  - Split the current `perHand` flag into `loadMultiplier: 1 | 2` and `unilateral: boolean`. `bulgarian-split-squat` is both: two DBs and one leg at a time.
- **e1RM and PRs stay per dumbbell**, so they compare with themselves. The UI shows "per hand" next to the load (the i18n key already exists).

---

## 9. Bench angle and regional chest development

### Evidence

- **Lauver, Cayot & Scheuermann 2016** (Eur J Sport Sci 16:309) [M].
  - Trained men, EMG at −15°, 0°, 30° and 45°.
  - **Upper (clavicular) pec activity was highest at 30–45°.** 45° shifted more work to the anterior deltoid.
  - **Decline did not produce more lower-pec activity than flat.**
  - The authors favoured ~30° for the upper chest.
- **Rodríguez-Ridao et al. 2020** (IJERPH 17:7339) [M].
  - 0°, 15°, 30°, 45° and 60° at matched relative loads.
  - Upper pec peaked at **30°**.
  - Middle and lower pec were highest at **0–15°** and fell as incline rose.
  - Anterior deltoid activity rose steadily with angle and dominated at ≥ 45°.
  - Triceps were unaffected.
- **Trebs et al. 2010** (JSCR) [M]: clavicular activity rose up to ~44°, sternocostal activity fell with incline, and anterior deltoid activity rose.
- **Glass & Armstrong 1997** (JSCR) [M]: lower pec EMG was higher in decline (−15°) than incline (+30°). Upper pec did not differ. The study had no flat comparison.
- **Chaves et al. 2024** (Int J Exerc Sci; 8-week training study in untrained young men, flat vs incline bench) [M].
  - The **incline group grew the clavicular (upper) region more.**
  - Middle and lower regions grew similarly in both groups. Flat was at least as good there.
  - Strength gains were specific to the trained angle.
- **Overall:**
  - Flat already trains the sternocostal and lower regions near-maximally.
  - ~30° adds upper-chest stimulus without turning the lift into a shoulder press.
  - Decline has EMG data only and no hypertrophy trial showing an advantage over flat.

### Recommendation for a lifter who builds a decline by putting plates under the foot end of a flat bench

- **The evidence:** a decline press gives little that a flat press doesn't. It has a slightly shorter range of motion and is no better than flat for the lower chest, so the improvised setup carries real risk for little gain.
  - Stacked plates can shift or let the bench tip.
  - A flat bench has no foot rollers, so the lifter slides toward the head end.
  - Rack and J-hook heights no longer match the bar path, which makes un-racking at a slope awkward.
- **Better programming:** keep the flat bench press as the main press and **replace the decline slot with a 30° incline press**, barbell or dumbbell. The evidence supports that for upper-chest growth.
  - For a lower-chest bias, use dips or high-to-low cable flyes.
- **If they still want the decline,** keep it shallow, **about 10–15° at most**. The angle is θ = asin(h / L), where L is the leg-to-leg distance of the bench, typically 1.0–1.2 m:
  - 10° needs ~17–21 cm of lift.
  - 15° needs ~26–31 cm, which means about 4–8 stacked iron plates. That is too unstable.
- **Safer ways to get the lift:**
  - Use one wide, flat, non-slip base, such as a bumper plate or a purpose-built step, not a stack.
  - Check that the bench can't rock.
  - Anchor the feet with knees bent over the raised end.
  - Use dumbbells or a Smith machine with safeties rather than a free barbell from J-hooks.
  - Have a spotter.
- **In the app:** log the decline as its own exercise and never merge its e1RM with flat bench.

App note: the A program currently has flat bench plus barbell decline. Suggest the incline swap in the decline exercise's notes or alternatives, which already include `incline-barbell-bench-press`.

---

## References

Links are PubMed title searches, chosen so they resolve even if a DOI I recall is wrong. They were not re-opened this session.

- Epley B. *Poundage Chart*. Boyd Epley Workout, 1985. Brzycki M. "Strength testing: predicting a one-rep max from reps-to-fatigue." *JOPERD* 64(1):88–90, 1993. Lombardi VP. *Beginning Weight Training*, 1989. Wathan D. In: *Essentials of Strength Training and Conditioning*, 1994. Mayhew JL et al. *J Appl Sport Sci Res* 6:200, 1992.
- LeSuer DA et al. 1997, "The accuracy of prediction equations for estimating 1-RM performance in the bench press, squat, and deadlift." *JSCR* 11(4):211–213. https://pubmed.ncbi.nlm.nih.gov/?term=accuracy+of+prediction+equations+for+estimating+1-RM+performance+bench+press+squat+deadlift
- Reynolds JM, Gordon TJ, Robergs RA 2006, "Prediction of one repetition maximum strength from multiple repetition maximum testing and anthropometry." *JSCR* 20(3):584–592. https://pubmed.ncbi.nlm.nih.gov/?term=Prediction+of+one+repetition+maximum+strength+from+multiple+repetition+maximum+testing+and+anthropometry
- Nuzzo JL et al. 2024, "Maximal number of repetitions at percentages of the one repetition maximum: a meta-regression and moderator analysis…" *Sports Med* 54:303–321. https://pubmed.ncbi.nlm.nih.gov/?term=Maximal+Number+of+Repetitions+at+Percentages+of+the+One+Repetition+Maximum+meta-regression
- Hoeger WWK et al. 1990, "Relationship between repetitions and selected percentages of one repetition maximum…" *J Appl Sport Sci Res* 4(2):47–54. Not in PubMed. Search the title.
- Helms ER et al. 2016, "Application of the repetitions in reserve-based rating of perceived exertion scale for resistance training." *Strength Cond J* 38(4):42–49. https://pubmed.ncbi.nlm.nih.gov/?term=Application+of+the+Repetitions+in+Reserve-Based+Rating+of+Perceived+Exertion+Scale
- Zourdos MC et al. 2016, "Novel resistance training-specific RPE scale measuring repetitions in reserve." *JSCR* 30(1):267–275. https://pubmed.ncbi.nlm.nih.gov/?term=Novel+Resistance+Training-Specific+Rating+of+Perceived+Exertion+Scale+Measuring+Repetitions+in+Reserve
- Tuchscherer M. *The Reactive Training Manual*, 2008. This is the RTS RPE chart.
- Halperin I et al. 2022, "Accuracy in predicting repetitions to task failure in resistance exercise: a scoping review and exploratory meta-analysis." *Sports Med* 52:377–390. https://pubmed.ncbi.nlm.nih.gov/?term=Accuracy+in+Predicting+Repetitions+to+Task+Failure+in+Resistance+Exercise
- Schoenfeld BJ et al. 2016, "Longer interset rest periods enhance muscle strength and hypertrophy in resistance-trained men." *JSCR* 30(7):1805–1812. https://pubmed.ncbi.nlm.nih.gov/?term=Longer+Interset+Rest+Periods+Enhance+Muscle+Strength+and+Hypertrophy+in+Resistance-Trained+Men
- Singer A et al. 2024, "Give it a rest: a systematic review with Bayesian meta-analysis on the effect of inter-set rest interval duration on muscle hypertrophy." *Front Sports Act Living* 6:1429789. https://pubmed.ncbi.nlm.nih.gov/?term=Give+it+a+rest+Bayesian+meta-analysis+inter-set+rest+interval+hypertrophy
- Grgic J et al. 2017, "The effects of short versus long inter-set rest intervals in resistance training on measures of muscle hypertrophy: a systematic review." *Eur J Sport Sci*. https://pubmed.ncbi.nlm.nih.gov/?term=short+versus+long+inter-set+rest+intervals+muscle+hypertrophy+systematic+review
- Refalo MC et al. 2023, "Influence of resistance training proximity-to-failure on skeletal muscle hypertrophy: a systematic review with meta-analysis." *Sports Med* 53:649–665. https://pubmed.ncbi.nlm.nih.gov/?term=Influence+of+Resistance+Training+Proximity-to-Failure+on+Skeletal+Muscle+Hypertrophy
- Robinson ZP, Pelland JC et al. 2024, "Exploring the dose–response relationship between estimated resistance training proximity to failure, strength gain, and muscle hypertrophy: a series of meta-regressions." *Sports Med*. https://pubmed.ncbi.nlm.nih.gov/?term=Exploring+the+Dose-Response+Relationship+Between+Estimated+Resistance+Training+Proximity+to+Failure
- Pelland JC et al. 2024, "The resistance training dose-response: meta-regressions exploring the effects of weekly volume and frequency on muscle hypertrophy and strength gain." SportRxiv preprint. https://sportrxiv.org/ (search the title). Journal version: https://pubmed.ncbi.nlm.nih.gov/?term=resistance+training+dose+response+meta-regressions+weekly+volume+frequency+Pelland
- Schoenfeld BJ, Ogborn D, Krieger JW 2017, "Dose-response relationship between weekly resistance training volume and increases in muscle mass." *J Sports Sci* 35(11):1073–1082. https://pubmed.ncbi.nlm.nih.gov/?term=Dose-response+relationship+between+weekly+resistance+training+volume+and+increases+in+muscle+mass
- Baz-Valle E et al. 2022, "A systematic review of the effects of different resistance training volumes on muscle hypertrophy." *J Hum Kinet* 81:199–210. https://pubmed.ncbi.nlm.nih.gov/?term=Baz-Valle+resistance+training+volumes+muscle+hypertrophy+systematic+review
- Israetel M / Renaissance Periodization, "Training volume landmarks for muscle growth" and the per-muscle guides. https://rpstrength.com/blogs/articles/training-volume-landmarks-muscle-growth (URL from memory)
- Bosquet L et al. 2013, "Effect of training cessation on muscular performance: a meta-analysis." *Scand J Med Sci Sports* 23(3):e140–149. https://pubmed.ncbi.nlm.nih.gov/?term=Effect+of+training+cessation+on+muscular+performance+meta-analysis
- Ogasawara R et al. 2013, "Comparison of muscle hypertrophy following 6-month of continuous and periodic strength training." *Eur J Appl Physiol* 113:975–985. https://pubmed.ncbi.nlm.nih.gov/?term=Comparison+of+muscle+hypertrophy+following+6-month+of+continuous+and+periodic+strength+training
- Bell L et al. 2024, "Deloading practices in strength and physique sports: a cross-sectional survey." *Sports Med Open*. https://pubmed.ncbi.nlm.nih.gov/?term=Deloading+practices+in+strength+and+physique+sports+cross-sectional+survey
- Coleman M et al. 2024, "Gaining more from doing less? The effects of a one-week deload period during supervised resistance training on muscular adaptations." *PeerJ*. https://pubmed.ncbi.nlm.nih.gov/?term=Gaining+more+from+doing+less+one-week+deload+period
- McCrary JM, Ackermann BJ, Halaki M 2015, "A systematic review of the effects of upper body warm-up on performance and injury." *Br J Sports Med* 49:935–942. https://pubmed.ncbi.nlm.nih.gov/?term=systematic+review+of+the+effects+of+upper+body+warm-up+on+performance+and+injury
- Abad CCC et al. 2011, "Combination of general and specific warm-ups improves leg-press one repetition maximum compared with specific warm-up in trained individuals." *JSCR* 25(8):2242–2245. https://pubmed.ncbi.nlm.nih.gov/?term=Combination+of+general+and+specific+warm-ups+improves+leg-press+one+repetition+maximum
- Ebben WP et al. 2011, "Kinetic analysis of several variations of push-ups." *JSCR* 25(10):2891–2894. https://pubmed.ncbi.nlm.nih.gov/?term=Kinetic+analysis+of+several+variations+of+push-ups
- Lauver JD, Cayot TE, Scheuermann BW 2016, "Influence of bench angle on upper extremity muscular activation during bench press exercise." *Eur J Sport Sci* 16(3):309–316. https://pubmed.ncbi.nlm.nih.gov/?term=Influence+of+bench+angle+on+upper+extremity+muscular+activation+during+bench+press+exercise
- Rodríguez-Ridao D et al. 2020, "Effect of five bench inclinations on the electromyographic activity of the pectoralis major, anterior deltoid, and triceps brachii during the bench press exercise." *IJERPH* 17(19):7339. https://pubmed.ncbi.nlm.nih.gov/?term=Effect+of+Five+Bench+Inclinations+on+the+Electromyographic+Activity+of+the+Pectoralis+Major
- Trebs AA, Brandenburg JP, Pitney WA 2010, "An electromyography analysis of 3 muscles surrounding the shoulder joint during the performance of a chest press exercise at several angles." *JSCR* 24(7):1925–1930. https://pubmed.ncbi.nlm.nih.gov/?term=electromyography+analysis+of+3+muscles+surrounding+the+shoulder+joint+chest+press+several+angles
- Glass SC, Armstrong T 1997, "Electromyographical activity of the pectoralis muscle during incline and decline bench presses." *JSCR* 11(3):163–167. https://pubmed.ncbi.nlm.nih.gov/?term=Electromyographical+activity+of+the+pectoralis+muscle+during+incline+and+decline+bench+presses
- Chaves SFN et al. 2024, "Effects of horizontal and incline bench press on neuromuscular adaptations in untrained young men." *Int J Exerc Sci*. https://pubmed.ncbi.nlm.nih.gov/?term=Effects+of+Horizontal+and+Incline+Bench+Press+on+Neuromuscular+Adaptations+in+Untrained+Young+Men
- IWF *Technical and Competition Rules & Regulations*, sections on the barbell and discs. https://iwf.sport/ → Documents. IPF *Technical Rules Book*. https://www.powerlifting.sport/rules
- Competitor behaviour (Alpha Progression, RP Hypertrophy, Liftosaur, Boostcamp, Hevy, Strong, StrongLifts) is from memory and unverified. See also `docs/research/competitors.md`.
