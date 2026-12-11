# Integration ledger: content

This ledger covers the content lane of the v2 integration. That lane owns:
- `docs/research/**`
- `src/data/**`
- `scripts/build-exercises.mjs`
- `scripts/cue-rules.mjs`
- V2-CONTRACTS §3

It lists every request item that was considered. Each item has one of four outcomes:
- **done**, with the commit and how it was done;
- **already done before**, with the evidence;
- **declined**, with the reason;
- **HANDOFF**, saying who it goes to and what is needed.

Commits made in this lane:
- `3322b89`: content follow-ups from the cue and clip reviews. Covers the research JSONs, the cue files and the regenerated data.
- `5d1d647`: `chest` is the muscle, and arrows up and down are world vertical. Covers the validator, the tests and V2-CONTRACTS §3.
- `d825955`: units on the bare numbers in the cue Hebrew.

## content-P1.md

| Item | Outcome |
|---|---|
| §1 Seated DB curl and hammer curl on the 65° bench | **Already done before.** CLIPS did it in `310bcf9`. The cue files and setup cards say about 65° from the floor (about 25° back from vertical). |
| §2 Reverse fly pulleys about 8–10 cm above the shoulder, cables crossed | **Already done before.** CLIPS did it in `310bcf9` and `803586b`. The cue file says "8–10 cm (a hand's width) above the line of the shoulders" and uses `height: above-shoulder`, cables crossed. |
| §3 Decline clip at 13° against the 15° setup card | **Declined.** 13° is inside the 10–20° range the card gives, and the Bench prop cannot go steeper. CLIPS also left it unchanged. |
| §3 Overhead cable extension pulley `above-head`; pushdown toe distance | **Already done before.** P1 itself records that the content and the clips agree. |
| §4 Checked and consistent | No action needed. |
| §5 For CLIPS (curls, reverse fly at +0.13 m, new pose diagrams at 0.33 and 0.95) | **Already done before.** See CLIPS `310bcf9` and `803586b`. The phases are unchanged in `_clip-phases.json`. |
| §5 Optional: pushdown `bottomPause` about 1 s | **Declined** by CLIPS. It would be a retime, and the request marks it optional (clips.md §2). No content change is needed. |
| §5 For INTEGRATOR: decline "45–60°" → "45–70°" | **Done** in `3322b89`. In `exercises-a.json`, decline `execution_en/he[1]` and `motion_description` now say 45–70°. The cue file already said 45–70°. The decline `notes_en/he` also lost "you wrote" / "כתבת", which is second person (D14). |
| §5 For INTEGRATOR: lateral raise setup_he "ידית ליד אחת" → "ידית D בודדת" | **Done** in `3322b89`, in `exercises-a.json` `cable-lateral-raise-bilateral.setup_he[0]`. |

## content-P2.md

| Item | Outcome |
|---|---|
| §1 Face-pull clip pulley at the forehead | **Already done before.** CLIPS set `pulleyHeight: 1.69` in `cab77ae`. |
| §2 Nothing else wrong | No action needed. |
| §3 Face-pull research: setup_en/he[0], notes_en/he, motion_description | **Done** in `3322b89`. The new text reads "Set the pulley at forehead or eye level when standing tall – clearly above your shoulders" / "לכוון את הפולי לגובה המצח או העיניים בעמידה זקופה – בבירור מעל הכתפיים". The notes use the same height wording. `motion_description` now says "~160–168 cm above the floor for a 175 cm person". "Like Workout A" / "כמו אימון A" was also dropped from the notes, because the reverse fly now sits at a different height. |
| §3 Back-extension-45 (a): pad edge | **Done** in `3322b89`, in `exercises-b.json` setup_en/he[0], motion_description and notes. The new text reads "top edge just below the hip crease, the bony points of the pelvis clear above it" / "ממש מתחת לקפל המפשעה". |
| §3 Back-extension-45 (b): "torso close to vertical" | **Done** in `3322b89`. execution_en/he[0] now reads "(torso pointing diagonally down at the floor)" / "(הגו מצביע באלכסון אל הרצפה)", and motion_description matches. |

## content-L1.md

| Item | Outcome |
|---|---|
| §1 OHP rack wrist | **Already done before.** CLIPS fixed it in `0e2ebfc`. |
| §2 / §5 DB bench elbows at the bottom (now "should fix") | **Already done before.** CLIPS fixed it in `0e2ebfc`: about 59° at the bottom, inside the 45–60° band the cue shows. |
| §3 Shoulder-press handles a bit high | **Already done before.** CLIPS fixed it in `0e2ebfc`. |
| §4 RDL: no rack in the clip (info) | **Done** on the content side in `3322b89`. `exercises-staples.json` RDL setup_en/he[0] now says the hooks are at mid-thigh height ("מווים בגובה אמצע הירך"), matching the cue file and setup card. The clip is unchanged, as CLIPS noted. |
| §5 New pose diagrams: keep each phase inside its hold | **Already done before.** `_clip-phases.json` is unchanged (clips.md §1). Every listed phase still falls in its hold. One phase in this lane's edits sits outside a hold, on purpose: reverse fly 0.1 (see clips.md below). |
| §5 Contract question 1: arrow frame when the lifter is not upright | **Done** in `5d1d647`. The decision is: <ul><li>`up` / `down` are world vertical for every pose;</li><li>`forward` / `back` are the lifter's horizontal heading, and are never used on a lying lifter;</li><li>`in` / `out` must start from a left or right point.</li></ul> It is documented in V2-CONTRACTS §3 ("Arrow frame"), enforced by `scripts/cue-rules.mjs`, and tested by `src/data/exercises.diagrams.test.ts`. That test checks each arrow against the renderer's own `lifterDir` / `isLying`. Every existing arrow already complied, so no cue file needed a change. |
| §5 Contract question 2: `chest` is both a landmark and a muscle | **Done** in `3322b89` and `5d1d647`. The muscle wins: in cue files, `chest` is always the pec tint. A ring or an arrow at the chest uses `sternum`. The validator rejects arrows anchored at a muscle id, and the test checks that `chest` is the only name in both lists, so any new overlap fails. The rule is documented in V2-CONTRACTS §3. |
| §5 Tempo differences (diagram against clip) | **Declined.** The diagrams follow the research tempo. The gaps are inside the eccentric guideline, and CLIPS declined the retimes on purpose (clips.md §2). |

## content-L2.md

| Item | Outcome |
|---|---|
| §1 Push-up lockout | **Already done before.** CLIPS fixed it in `0e2ebfc`. |
| §2 Push-up forearms lean in | **Already done before.** CLIPS fixed it in `0e2ebfc` and `803586b`. |
| §3 Skull crusher lowering 2.4 s against "about three seconds" | **Declined.** It is inside the eccentric guideline, and CLIPS did not retime. |
| §4 Nothing else wrong | No action needed. |
| §5 Lowering time against tempo cues (curl, crossover, leg raise) | **Declined**, for the same reason as §3. |
| §5 Push-up `hand-position` (top against bottom) | **Done** in `3322b89`, together with clips.md fix round 1, item 4 below. |

## clips.md

| Item | Outcome |
|---|---|
| §1 Retiming: none | No action needed. Every cue phase is still in the same segment. |
| §2 Status table | Used as the evidence for the "already done before" rows above. |
| §3 PoseStill notes (arrow frame, `chest`, level semantics, `in` / `out`) | **Done** in `5d1d647`. They were adopted into V2-CONTRACTS §3. The level overlays are now spelled out: shoulder = shoulder-joint centres, hip = hip joints, pulley = mean pulley height. |
| §4 CUE-UI / integrator: `src/core/types.ts` overlay comment (world-vertical up / down, shoulder = joint line) | **Already done before.** It is outside this lane's paths, and another integration lane did it in `f4a20fa`. That comment agrees with V2-CONTRACTS §3 on the frame, on the levels and on `chest`. |
| §4 Content: face-pull `motion_description` "~160–168 cm" | **Done** in `3322b89` (see P2 §3). |
| Fix round 1, item 1: `chest` lost its ring; add `sternum` | **Done** in `3322b89`. `sternum` was added to five highlights: <ul><li>push-up `hand-position`;</li><li>push-up `chest-to-floor`;</li><li>dumbbell-bench-press `depth`;</li><li>pec-deck `start-position`;</li><li>cable-crossover `start-stretch`.</li></ul> All 158 pose stills were rendered and checked, and the rings show. |
| Fix round 1, item 2: reverse fly `cross-the-cables` cannot show the crossing | **Done** in `3322b89`, as CLIPS proposed. The diagram changed from `phase 0.96, view top, [lWrist, rWrist]` to `phase 0.1, view front, [lGrip, rGrip]`. 0.1 is early in the "out" segment, not a hold. That is on purpose: in the crossed stretch hold the hands are about 10 cm apart, so no hold can show the crossing. The still was rendered, and each cable runs from the far tower to the opposite hand. |
| Fix round 1, item 3: OHP `lockout` highlights `traps` (invisible from the front) | **Done** in `3322b89`. `traps` was dropped; the shoulder arrows carry the shrug. A similar case was fixed in the same commit: face-pull `elbows-high` dropped `rear-delts`, whose tint cannot be seen from its view. hip-abduction-machine `knees-out` now rings `lKnee` / `rKnee` instead of tinting abductors and glutes that cannot be seen from the front. V2-CONTRACTS §3 now says tints only show on the side that faces the camera. |
| Fix round 1, item 4: push-up `hand-position` wording | **Done** in `3322b89`. The text now reads "in line with the lower chest" / "בקו החזה התחתון", and the detail explains the top and the bottom in both languages. |
| Fix round 1, item 5: face-pull "~160–168 cm" | **Done** in `3322b89`. |

## cue-ui.md

| Item | Outcome |
|---|---|
| §4 Rename the old "My setup" section in two cue details | **Done** in `3322b89`. In face-pull and hip-adduction-machine, 'ההגדרות שלי' → 'המספרים שלי' and 'My setup' → 'My numbers'. A grep finds no other cue file using the old name. |
| §1 Focused controls under the tab bar; §2 hash race; §3 note; §5 setup-card heading; §6 tempo HTML note; §7 skip Technique; §8 memo key note | Not content items. They belong to the UI, navigation and FOCUS lanes, and this lane changed none of them. |

## Other request files

`focus.md`, `garmin.md`, `native.md` and `schedule.md` were searched for content paths (`docs/research`, `src/data`, cue files, `build-exercises`, `cue-rules`). None of them asks for anything here.

## Brief items (integration task)

| Item | Outcome |
|---|---|
| Decide the `chest` landmark-or-muscle rule, make the cue files consistent, document it in §3, and add a unit test | **Done** in `3322b89` and `5d1d647`. See L1 §5, question 2. |
| Decide the up / down frame for arrows, document it in §3, make the cue files consistent, and add a test | **Done** in `5d1d647`. See L1 §5, question 1. |
| Regenerate with `node scripts/build-exercises.mjs` (deterministic) | **Done** in `3322b89` and `d825955`. A second run leaves the file byte-identical (same md5). |
| `REQUIRE_ALL = true` | **Done** in `5d1d647`. All 44 exercises have rich cues. |
| Hebrew pass (D14, typos, numbers without units) | **Done** in `d825955`. All 44 cue files were read in full. A scripted scan of every Hebrew string found none of these: <ul><li>second-person pronouns (אתה / שלך / לך / אותך / לכם…);</li><li>gendered imperatives (שים / תן / קח / עשה…).</li></ul> The read found no typos. Six strings had a number with no unit, and each got the unit, along with its English twin: <ul><li>ab-crunch weight row;</li><li>cable-lateral-raise rep range;</li><li>dips "יותר מ־12 חזרות קלות";</li><li>pull-up "מינוס 20 ק״ג";</li><li>incline barbell "בין 15 ל־30 מעלות";</li><li>both incline setup rows "15–30° … 45°".</li></ul> |
| Keep the owner's corrections | **Verified intact.** <ul><li>Reverse fly: `above-shoulder`, 8–10 cm, cables crossed.</li><li>Both seated curls: 65°.</li><li>Face pull: `forehead`.</li><li>Pushdown: `top`.</li></ul> |

## Known gaps

- Range dashes are mixed across the cue files. Some use a hyphen ("3-5 ס״מ", "10-30°") and others an en dash ("10–15"). The meaning is the same, so they were left alone. Normalising them would touch 16 files for no change in meaning.

## Checks run (after `d825955`)

- `node scripts/build-exercises.mjs --check`: 44 of 44 cue files ok.
- `npx vitest run src/data`: 4 files, 20 tests passed.
- `npx vitest run` (full suite): 80 files, 1006 tests passed.
- `npx tsc -b`: clean.
