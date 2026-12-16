# v3 research: clip-accuracy audit (V3-SPEC §8.8)

Decision 28 = (ב): every library clip's main joint ranges are measured through the rig, compared
with a cited documented range, and enforced by an automated test. Scope: the 44 exercise clips (all
but `idle-stand`). Prepared 2026-12-09.

## 0. Result

- **193 checks on 44 clips: 192 pass, 1 waived.** 35 clips passed as authored, **8 were fixed**
  (the decline bench press and the skull crusher in round W3b, after their cue texts changed), and
  **the bent-over row keeps one waived check** with a cited reason (the check still runs; see §5).
- Before the fixes, 8 clips left a documented range by more than the tolerance: leg extension (knee
  10° short of straight), standing overhead press (forearms 18.8° off vertical from the front in the
  rack), parallel-bar dip (forearms up to 23.9° off vertical), leg press (hip flexion 134°), back
  squat (hip flexion 140.6°), conventional deadlift (hip flexion 133°), decline bench press (hip
  extension 53°) and bent-over row (forearms 36° off vertical at the top).
- Five clips follow a standing barbell path: squat, deadlift, Romanian deadlift, bent-over row and
  overhead press. Every sample keeps the bar centre within 5 cm of the mid-foot (§6).
- Owner decision 29 defaults are encoded as checks:
  - the 45° back extension is a hip hinge (spine flexion 0°);
  - the leg-extension seat is upright (hip 75°);
  - the leg-press calf raise keeps the knees straight (10°);
  - the squat goes to parallel (thigh 93° from vertical).
- `src/data/anatomy/clipVariants.ts` needed no change: every set-up name still describes its clip.
  For example, `sled-45-mid-platform` puts the feet in the middle of the plate, `parallel` puts the
  hip joint about 2.5 cm below the knee joint, and `upright-seat` is recline 15.

## 1. Method

- **Measurement** (`src/demo3d/rig/rom.ts`).
  - Angles are anatomical angles from neutral standing. They are taken from the *solved* pose, that
    is, the joint centres and segment frames the viewer draws, never from the clip's `PoseSpec`.
  - The full definition table is in the file header. The ones used most:
    - `hipFlex`: the femur in the pelvis frame;
    - `kneeFlex` and `elbowFlex`: the solver's hinges;
    - `thighIncline` and `trunkIncline`: against world vertical;
    - `trunkThigh`: 180° minus the included angle;
    - `forearmFrontal` and `forearmSagittal`: the forearm off vertical, seen from the front or from
      the side;
    - `shoulderHoriz`: 90 means out to the side;
    - `clavicleProtraction`: about a fixed sternoclavicular point.
  - Arm and leg angles are for the left side unless marked (r). The clips are mirror-symmetric
    except the one-arm row.
- **Expectations** (`ClipExpect` in `src/demo3d/clips/rom.ts`). Each clip lists its checks in its
  own `expect`. A check names:
  - the joint;
  - when to read it;
  - the documented `min…max`;
  - the source ids;
  - a note quoting the cue or number it encodes.

  When a check is read:

  | `at` | Meaning |
  | --- | --- |
  | `start` | t = 0 |
  | `end` | the rep's turnaround (`phases[1].at`) |
  | `range` | max − min over 96 samples |
  | `all` | every one of 96 samples lies inside |
- **Main joints.** For each clip the audit checks:
  - the joints the clip's cue names;
  - the joint or joints that carry the movement;
  - where the posture puts the hip deep into flexion, the hip against its normal limits.
- **Tolerance: 5°** (the spec), on angles only. This is about the inter-rater error of
  goniometry [recalled].
- **Bar path:** |fore-aft offset of the bar centre from the mid-foot| ≤ 5 cm, with no extra
  tolerance. "Fore-aft" is measured along the feet's mean heading.
- **Enforcement.**
  - `src/demo3d/rom.test.ts` has one test per clip. It also checks:
    - source integrity: every cited id exists, and every source is cited unless it is marked
      `gapOnly` (a known gap) or `waiverOnly` (cited by a waiver's reason, by its id in brackets);
    - that every waiver's reason cites a source of the table;
    - the angle definitions against known poses;
    - that the waiver list is exactly the one in §5 and that the waived check still fails, so
      fixing one or breaking another shows up.
  - `validateClip` reports a `rom` issue for any unwaived failure, so the contact-sheet tool flags it
    too.

## 2. Sources (`src/demo3d/clips/rom-sources.ts`)

No source was verified against its primary full text: PMC and publisher pages were not reachable
from the build environment. The `checked` column says what was done:

- **repo:** read in this repository.
- **reported:** the number was found in an abstract, an index page or a secondary summary.
- **recalled:** from memory, not re-read.

| Id | Source | Checked | Used for |
| --- | --- | --- | --- |
| `cues` | each exercise's setup text and cues, `docs/research/cues/<clip id>.json` | repo | most per-exercise angles (lean, elbow flare, end positions) |
| `decision29` | owner decision 29, `docs/V3-SPEC.md` | repo | hinge back extension, upright leg-extension seat, straight-knee calf raise, parallel squat |
| `aaos1965` | AAOS, *Joint Motion: Method of Measuring and Recording*, 1965 | recalled | normal limits (hip flexion 120°, extension 30°; knee 135°; elbow 150°; shoulder 180°) |
| `roach1991` | Roach & Miles, Phys Ther 1991;71:656 ([doi](https://doi.org/10.1093/ptj/71.9.656)) | recalled | hip flexion about 121°, extension about 19° |
| `scJoint` | sternoclavicular range ([Kenhub](https://www.kenhub.com/en/library/anatomy/sternoclavicular-joint)) | reported | clavicle protraction and retraction about ±15–20° |
| `glassbrook2017` | Glassbrook et al., JSCR 2017 ([PubMed 28570490](https://pubmed.ncbi.nlm.nih.gov/28570490/)) | reported | high-bar trunk lean at parallel (35–45° [recalled]) |
| `squatDepth` | parallel-depth definitions ([PMC4064719](https://pmc.ncbi.nlm.nih.gov/articles/PMC4064719/)), StrengthLog | reported | parallel = thigh about horizontal; knee about 100–125° |
| `escamilla2001` | Escamilla, MSSE 2001;33(1) ([PubMed 11194098](https://pubmed.ncbi.nlm.nih.gov/11194098/)) | reported | squat and leg-press knee flexion |
| `escamilla2000` | Escamilla et al., MSSE 2000 ([PubMed 10912892](https://pubmed.ncbi.nlm.nih.gov/10912892/)) | reported | conventional deadlift lift-off (trunk 45–60°, thigh 60–75°, knee 60–80° [recalled]) |
| `mckenzie2022` | McKenzie et al., IJERPH 2022 ([PMC9603242](https://pmc.ncbi.nlm.nih.gov/articles/PMC9603242/)) | reported | bar-dip peak shoulder extension 78 ± 10° |
| `maeo2021` | Maeo et al., MSSE 2021 ([PubMed 33009197](https://pubmed.ncbi.nlm.nih.gov/33009197/)) | reported | seated leg curl at a hip angle of about 90° |
| `maeo2023` | Maeo et al., EJSS 2023 ([PubMed 35819335](https://pubmed.ncbi.nlm.nih.gov/35819335/)) | reported | overhead triceps: shoulder about 180°, elbow 90–0° |
| `larsen2025` | Larsen et al., 2025 ([PubMed 39699974](https://pubmed.ncbi.nlm.nih.gov/39699974/)) | reported | upright leg-extension seat (hip 90° vs 40°) |
| `kassiano2023` | Kassiano et al., JSCR 2023 ([PubMed 37015016](https://pubmed.ncbi.nlm.nih.gov/37015016/)) | reported | leg-press calf raise from −25° to +25° at the ankle |
| `benchGrip` | grip-width and shoulder-abduction studies ([search](https://pubmed.ncbi.nlm.nih.gov/?term=bench+press+grip+width+shoulder+abduction)) | reported | elbow flare 45–70° at a medium grip |
| `mcclure2001` | McClure et al., JSES 2001 | recalled | gap only: scapular upward rotation, which the rig does not have (§8) |

## 3. Per-clip results

Format: `joint [side] when measured (documented)`. A † marks a value outside the documented range
but inside the 5° tolerance; it passes, and it is listed so that it can be tightened later.

| Clip | Checks: measured (documented, °) | Sources | Result |
| --- | --- | --- | --- |
| `barbell-bench-press` | elbowFlex start 8.9 (0…15); shoulderAbduct end 59 (45…70); forearmFrontal end 2.7 (0…10) | cues, benchGrip | pass |
| `rope-triceps-pushdown` | elbowFlex start 100 (90…105); elbowFlex end 0.1 (0…5); upperArmIncline all 2.5…5.4 (0…10); trunkIncline all 12…13.3 (10…15) | cues, maeo2023 | pass |
| `leg-extension` | kneeFlex start 95 (90…100); kneeFlex end 3 (0…5); hipFlex all 75 (60…90) | cues, decision29, larsen2025 | fixed |
| `decline-barbell-bench-press` | trunkIncline all 105.3 (100…110); elbowFlex start 10 (0…15); shoulderAbduct end 62.1 (45…70); forearmFrontal end 2 (0…10); kneeFlex all 85 (80…90); hipFlex all -2 (-30…125) | cues, benchGrip, aaos1965, roach1991 | fixed (W3b: the feet on a second six-plate stack each, as the setup text now says) |
| `incline-barbell-bench-press` | trunkIncline all 62.5 (60…75); elbowFlex start 10 (0…15); shoulderAbduct end 47.4 (45…60); forearmFrontal end 0.8 (0…10); kneeFlex all 88.3 (80…100) | cues, benchGrip | pass |
| `dumbbell-bench-press` | elbowFlex start 9 (0…15); shoulderAbduct end 49.7 (45…60); forearmFrontal end 1.2 (0…10); kneeFlex all 89.8 (80…100) | cues | pass |
| `incline-dumbbell-press` | trunkIncline all 62.5 (60…75); elbowFlex start 9 (0…15); shoulderAbduct end 56.9 (45…60); forearmFrontal end 0 (0…10); kneeFlex all 88.3 (80…100) | cues | pass |
| `seated-dumbbell-shoulder-press` | trunkIncline all 6.7 (0…15); forearmFrontal start 1.6 (0…10); forearmSagittal start 3.9 (0…10); shoulderHoriz start 66.1 (60…70); shoulderElev end 173.2 (160…180); elbowFlex end 8 (0…15) | cues, aaos1965 | pass |
| `standing-overhead-press` | forearmFrontal start 6.8 (0…10); forearmSagittal start 6.7 (0…10); trunkIncline all 0…6.3 † (0…5); shoulderElev end 168.2 (160…180); elbowFlex end 7 (0…10); bar over mid-foot -1.9 cm (±5) | cues, aaos1965 | fixed |
| `lying-ez-bar-skull-crusher` | upperArmIncline all 164.7…168 † (165…170); elbowFlex start 8.6 (0…15); elbowFlex end 122.4 (110…130); kneeFlex all 80.4 (80…100) | cues | fixed (W3b: the cue now stops with the forearms clearly past parallel, the bar by the hairline) |
| `barbell-hip-thrust` | trunkThigh end 3.9 (-5…5); trunkIncline end 85.3 (80…100); kneeFlex end 89.6 (80…100) | cues | pass |
| `overhead-cable-triceps-extension` | trunkIncline all 31.3 (25…35); shoulderElev all 167 (150…180); elbowFlex start 140 (90…150); elbowFlex end 6 † (0…5) | cues, maeo2023, aaos1965 | pass |
| `cable-lateral-raise-bilateral` | upperArmIncline end 85.7 (80…95); shoulderHoriz end 66 † (60…65); elbowFlex all 18 (15…20); trunkIncline all 5.7 (0…10) | cues | pass |
| `face-pull` | elbowFlex start 8 (0…15); trunkIncline all 2.3…4.3 (0…10); upperArmIncline end 88.3 (80…95); shoulderHoriz end 96.9 (80…100); shoulderRotation end 78.2 † (80…100); clavicleProtraction start 8.8 (5…20); clavicleProtraction end -13.5 (-20…-10) | cues, scJoint | pass |
| `cable-reverse-fly` | elbowFlex all 11.9…12.3 (10…15); upperArmIncline all 86.1…89.6 (75…95); shoulderHoriz start -12.8 (-30…0); shoulderHoriz end 101 † (80…100) | cues | pass |
| `cable-crossover` | elbowFlex all 26…27.5 (20…30); trunkIncline all 16.3 (10…20); shoulderHoriz start 116.3 (90…120); shoulderHoriz end 1.3 (-10…15) | cues, aaos1965 | pass |
| `seated-cable-row` | kneeFlex all 24.3…25.4 (20…30); trunkThigh range 19.5 (10…20); trunkIncline end 5 (0…10); elbowFlex start 7.9 (0…15); shoulderFlex end -14.9 (-60…-10); clavicleProtraction start 12.5 (5…20); clavicleProtraction end -13.1 (-20…-10) | cues, aaos1965, scJoint | pass |
| `lat-pulldown` | elbowFlex start 11.3 (0…15); trunkIncline all 12.3…13.8 (10…20); forearmFrontal end 11.5 † (0…10); kneeFlex all 82.1 (80…100) | cues | pass |
| `pec-deck` | elbowFlex all 18 (15…20); upperArmIncline all 74.1 † (75…90); shoulderHoriz start 98.1 (80…110); shoulderHoriz end -2.7 (-10…10) | cues, aaos1965 | pass |
| `ab-crunch-machine` | kneeFlex all 88 (80…100); hipFlex range 0 (0…10); spineFlex range 42 (25…60) | cues, aaos1965 | pass |
| `preacher-curl-machine` | elbowFlex start 15.1 (15…20); forearmIncline end 11.8 † (0…10); kneeFlex all 81.9 (80…100) | cues | pass |
| `leg-press` | kneeFlex start 12 (5…15); kneeFlex end 87 † (90…110); hipFlex all 89.5…127.7 † (-10…125) | cues, escamilla2001, aaos1965, roach1991 | fixed |
| `leg-press-calf-raise` | kneeFlex all 10 (0…15); ankleDorsi start 16 (15…25); ankleDorsi end -32 (-40…-25) | decision29, kassiano2023, aaos1965 | pass |
| `seated-leg-curl` | hipFlex all 90 (80…95); kneeFlex start 15 (0…20); kneeFlex end 113 (90…135) | cues, maeo2021, aaos1965 | pass |
| `hip-abduction-machine` | hipAbduct start 2 (0…5); hipAbduct end 40 (35…45); hipFlex all 78 † (80…95); kneeFlex all 90 (80…100) | cues, aaos1965 | pass |
| `hip-adduction-machine` | hipAbduct start 40 (35…45); hipAbduct end 5 (0…5); hipFlex all 78 † (80…95); kneeFlex all 90 (80…100) | cues | pass |
| `lying-leg-curl` | kneeFlex start 6 (5…10); kneeFlex end 118 (110…130); hipFlex all 15 (0…20) | cues, aaos1965 | pass |
| `pull-up` | elbowFlex start 5 (0…5); shoulderElev start 168.1 (160…180); trunkIncline end 10.8 (10…15); elbowFlex all 5…143.6 (0…150) | cues, aaos1965 | pass |
| `back-extension-45` | trunkThigh start 2 (-5…5); trunkIncline start 45 (40…50); trunkThigh end 92 (80…100); spineFlex all 0 (-5…5); kneeFlex all 4 (0…10) | cues, decision29 | pass |
| `side-back-extension` | spineLateral start 12 (10…15); spineLateral end -35 (-40…-30); kneeFlex all 4 (0…10) | cues | pass |
| `parallel-bar-dip` | elbowFlex start 7 (0…10); trunkIncline start 14.3 (10…20); trunkIncline end 34.3 (25…35); upperArmIncline end 87.2 (80…95); forearmSagittal all 0…13.7 † (0…10); shoulderFlex end -54.1 (-80…-50) | cues, mckenzie2022, aaos1965 | fixed |
| `push-up` | elbowFlex start 7 (0…10); shoulderAbduct end 38.3 (30…45); forearmSagittal end 11.2 (0…15); trunkThigh all 2.1 (-5…5) | cues | pass |
| `plank` | elbowFlex all 88.4…88.6 (85…95); upperArmIncline all 2.6…2.7 (0…10); trunkThigh all 1.3…2 (-5…10); kneeFlex all 2 (0…10) | cues | pass |
| `hanging-leg-raise` | elbowFlex all 3.8…5 (0…10); kneeFlex all 3 (0…10); thighIncline end 95 (90…120); spineFlex end 15 (10…30) | cues | pass |
| `barbell-back-squat` | kneeFlex start 4 (0…10); thighIncline end 93.3 (88…100); kneeFlex end 125 (100…125); trunkIncline end 39 (30…50); hipFlex all 3.2…122.6 (-10…125); bar over mid-foot -0.3 cm (±5) | cues, decision29, squatDepth, escamilla2001, glassbrook2017, aaos1965, roach1991 | fixed |
| `conventional-deadlift` | thighIncline start 73.6 (60…75); trunkIncline start 57.3 (45…60); kneeFlex start 80.6 † (60…80); kneeFlex end 3 (0…10); trunkThigh end 4.7 (-5…5); elbowFlex all 0.1…8.6 (0…10); hipFlex all 6…124.3 (-10…125); bar over mid-foot -0.3 cm (±5) | escamilla2000, cues, aaos1965, roach1991 | fixed |
| `romanian-deadlift` | kneeFlex all 12…22 † (15…20); trunkIncline end 79.8 (60…90); elbowFlex all 0.1…7.8 (0…10); bar over mid-foot -0.3 cm (±5) | cues | pass |
| `barbell-bent-over-row` | trunkIncline all 56.4 (45…60); kneeFlex all 26 (15…30); elbowFlex start 5.5 (0…10); shoulderAbduct end 42.5 (35…55); forearmIncline start 7.4 (0…10); forearmIncline end 36.1 (25…40, since 3.2.0; waived before); bar over mid-foot -4.9…3.6 cm (±5) | cues, winter2009 | passes |
| `bulgarian-split-squat` | trunkIncline start 7.7 (5…15); trunkIncline end 19.7 (15…25); thighIncline end 88.7 (85…100); kneeFlex start 8 (0…10) | cues | pass |
| `seated-dumbbell-curl` | trunkIncline all 26.7 (20…30); upperArmIncline all 9…10.9 † (0…10); elbowFlex start 6 (0…10); elbowFlex end 136 (120…150) | cues, aaos1965 | pass |
| `seated-hammer-curl` | trunkIncline all 26.7 (20…30); upperArmIncline all 7.9…10.2 † (0…10); elbowFlex start 6 (0…10); elbowFlex end 132 (120…150) | cues, aaos1965 | pass |
| `barbell-curl` | elbowFlex start 7.2 (0…10); upperArmIncline all 4.8…14.4 (0…20); elbowFlex end 136.4 (120…150) | cues, aaos1965 | pass |
| `dumbbell-lateral-raise` | upperArmIncline end 90 (80…95); shoulderHoriz end 60 (60…70); elbowFlex all 15 (10…20); trunkIncline all 10 (5…15) | cues | pass |
| `one-arm-dumbbell-row` | trunkIncline all 78 (75…90); elbowFlex all 9.6 (0…15); elbowFlex (r) start 4 (0…10); forearmIncline (r) all 6.1…9 (0…10); shoulderFlex (r) end -24.7 (-60…-20); clavicleProtraction (r) start 9.7 (5…20) | cues, aaos1965, scJoint | pass |

## 4. Fixes

Each fix was checked on before and after contact sheets (front, side, back and three-quarter views at
four times). The validator (reach, contacts, ground) stays green.

| Clip | Was | Now | Change |
| --- | --- | --- | --- |
| `leg-extension` | knee 10° at the top | knee 3° | The lever goes to 87° (was 80°), so the legs are straight "or within a few degrees" as the cue says. |
| `standing-overhead-press` | forearms 18.8° off vertical from the front in the rack | 6.8° front, 6.7° side; bar 1.9 cm behind the mid-foot | The rack elbow target moves out and forward (`lo`), so the elbows sit under the hands and a little in front of the bar. |
| `parallel-bar-dip` | forearms up to 23.9° off vertical | max 13.7° †; upper arm 87° from vertical, shoulder extension 54° | The knees bend 90° (thighs 12° forward), the lean eases in early and reaches 35° (target; 34.3° measured, the cue says "about 30°"), and the bottom elbow is 100° (was 106°). This keeps the centre of mass back, so the shoulders travel over the hands. |
| `leg-press` | hip flexion 134° | 89.5…127.7° †; knee 12…87° | The feet move to the middle of the plate and the toes turn out 25° (the cue allows 10–30°). The bottom is 87° of knee flexion ("about 90°"). Lower feet would open the hip further, but they push the ankle past the rig's dorsiflexion limit (about 38°). |
| `barbell-back-squat` | hip flexion 140.6° at the bottom | 122.6°; thigh 93°, knee 125°, trunk 39°, bar 0.3 cm behind the mid-foot | 18° of the lean moves from the pelvis to the lumbar spine at the bottom (`LUMBAR_BOTTOM`). The thorax angle and the bar path are unchanged. The thorax-on-pelvis flexion at the bottom is 11°, and the back still reads flat on the contact sheet. |
| `conventional-deadlift` | hip flexion 133° at lift-off | 124.3°; thigh 73.6°, trunk 57.3°, knee 80.6° †, bar 0.3 cm behind the mid-foot | The same method, with 10° at lift-off that is gone by lockout (`LUMBAR_START`). |

The anatomy acceptance test (`src/demo3d/anatomy/acceptance.test.ts`), `validate`, `clip-phases` and
`owner-setup` stay green with these poses.

## 5. Waivers

A waived check still runs. `rom.test.ts` asserts that it still fails, so a fix shows up and the waiver
must then be removed.

Round W3b closed two of the three waivers of the first audit:
- **`decline-barbell-bench-press`** (hip extension 53° with the feet on the floor): the setup text now
  puts each foot on a step or a second plate stack as high as the first (commit 537c5f9). The clip
  stands each foot on its own stack of six plates (`PlateStack`), knees bent 85°: the hip is at −2°.
- **`lying-ez-bar-skull-crusher`** (the cue gave two bottoms): the cue now stops with the forearms
  clearly past parallel and the bar by the hairline (commit 537c5f9), so the check reads 110…130° and
  the clip's 122° passes.

One waiver remains:

1. **`barbell-bent-over-row`, forearms 36° off vertical at the top, against 0…10°.** Its reason now
   cites the segment proportions (`winter2009`), and a new check holds the forearms near vertical
   where the pull starts (7.4°, 0…10°).
   - The rig cannot reach this. With the bar on the upper belly, the shoulder-to-wrist distance at
     the top is 27 cm, against a 33 cm upper arm and a 26 cm forearm. Over the whole elbow circle the
     most vertical forearm is 35° (computed).
   - Touching at the navel with the torso at 60° gives 18° at best, but it moves the bar 11–14 cm
     behind the mid-foot, against the bar-path cue.

   - It is not the rig's torso. With the segment lengths of Winter (2009, after Drillis and Contini:
     upper arm 0.186 H, forearm 0.146 H), the point a forearm length straight above a bar on the upper
     belly lies only 15–20 cm from the shoulder joint when the torso leans 45–60°, so no 33 cm upper
     arm puts the elbow there. A real lifter's forearm tilts at the touch point too; it is vertical
     only with the torso near horizontal (a Pendlay row).

   The clip keeps the touch point and the bar path. The cue now says the forearms stay close to
   vertical through the pull and tilt as the elbows pass the torso, so round 3.2.0 (D70) replaced
   the waiver with a plain check: forearms 25…40° off vertical at the top (36°, cites `winter2009`).
   No waiver remains.

## 6. Bar paths (mid-foot ± 5 cm, every sample)

| Clip | Bar centre from the mid-foot |
| --- | --- |
| `barbell-back-squat` | 0.3 cm behind |
| `conventional-deadlift` | 0.3 cm behind |
| `romanian-deadlift` | 0.3 cm behind |
| `standing-overhead-press` | 1.9 cm behind (in the rack; the check holds the whole rep) |
| `barbell-bent-over-row` | 4.9 cm behind to 3.6 cm ahead (the arc of the pull) |

The benches, the hip thrust, the curls and the skull crusher are not balance-limited over the feet,
so they have no path check.

## 7. Known gaps

- **Scapular upward rotation.** The rig has no scapular upward rotation (McClure 2001: about 50° with
  full elevation [recalled]). Overhead clips show the glenohumeral part only, and it is not checked.
  Clavicle protraction and retraction are checked.
- **No primary-source check.** Every source is `reported` or `recalled` (§2), and the numbers should
  be re-read when full texts are reachable.
- **Bench presses: peak elbow flexion at the chest is not checked.** No reliable documented range
  was found. The forearm-vertical and elbow-flare cues are checked instead.
- **Ankle dorsiflexion is checked only on the calf raise.** The rig's dorsiflexion limit (about 38°)
  constrains the leg press and the squat but is not compared with a norm there.
- **Values inside the tolerance but outside the documented range** are marked † in §3. Notable
  ones:
  - dip forearms 13.7°;
  - leg press hip 127.7° and knee 87°;
  - deadlift knee 80.6°;
  - hip abduction and adduction hip 78°.
- **Bent-over row forearm** (§5). The cue's top position is not reachable at its own torso angle
  (cited in the waiver); the cue text is asked to change.
