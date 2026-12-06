# Content batch L1: requests for the CLIPS agent

This comes from the cue and setup-card pass on these exercises:
- incline-barbell-bench-press, lying-leg-curl
- barbell-back-squat, conventional-deadlift, romanian-deadlift
- standing-overhead-press, seated-dumbbell-shoulder-press
- incline-dumbbell-press, dumbbell-bench-press
- lat-pulldown, barbell-bent-over-row

The pose diagrams in `docs/research/cues/<id>.json` were checked against each clip as it is now. Each phase was mapped to its segment with `_clip-phases.json`. Joint angles and grip positions were read from the clip sources, with a scratch vitest probe that calls `solvePose`.

None of these block the cue files. The text was written to match the clips as they are. Items 1 and 2 are worth fixing; items 3 and 4 are optional.

## 1. standing-overhead-press: wrists bent back too far in the rack position (should fix)

**What the clip does now.**
- In `src/demo3d/clips/standing-overhead-press.ts`, the arm spec uses `wristFlex: mix(-12, -58, p)`.
- So in the rack position, with the bar on the front delts, the wrist is extended about 58°.

**What the content says.** The `grip` cue says: "bar low in the palm, right over the forearm bones … the wrist bends back only slightly." Its front-view pose diagram is at phase 0.95, in the bottom hold.

**Request.** Reduce the rack-position extension to about 20–30° (for example `mix(-12, -25, p)`). Keep the bar over the forearm bones.

**Cue diagrams that depend on this.**
- `grip`: pose at phase 0.95, front view.
- `elbows-forward`: pose at phase 0.95, side view.

## 2. dumbbell-bench-press: elbows a little wider than the content range at the bottom (should fix, small)

**What the clip does now.** The header comment and `touchR: 0.32` give upper arms about 65–68° from the torso at the bottom, with vertical forearms.

**What the content says.**
- `exercises-staples.json` says 45–60°.
- The new `elbows` cue says "about 60°". Its compare diagram allows 45–65°, so the clip reads as the outer edge of "good".
- The incline dumbbell clip, at about 55°, is fine.

**Request.** If it can be done without breaking the vertical forearms, bring the bottom to about 55–60°. For example, a slightly lower touch point (`touchR` around 0.28–0.30), or a slightly narrower bottom.

**Cue diagrams that depend on this.**
- `forearms`: pose at phase 0.59, front view.
- `depth`: pose at phase 0.59, side view.
- Both must stay inside the bottom hold (0.552–0.632).

## 3. seated-dumbbell-shoulder-press: bottom handles sit a bit high (optional)

**What the clip does now.**
- `ABD = 70°` puts the upper arms about 20° below horizontal at the bottom.
- With vertical forearms, the handles end up about 23 cm above the shoulder joints, between ear and crown height. The header says "ear-to-crown".

**What the content says.**
- `exercises-staples.json` says "dumbbells at ear level or a little below".
- The new `depth` cue says "about ear height, elbows a little below the shoulders".
- The clip is close enough that the cue is not wrong.

**Request.** Optionally lower `ABD` to about 62–65°, which brings the handles to about ear height.

**Cue diagrams that depend on this.**
- `forearms-vertical`: pose at phase 0.96, front view.
- `elbows-forward`: pose at phase 0.96, top view.
- `depth`: pose at phase 0.96, three-quarter view, with a level overlay at the shoulder.
- Phase 0.96 must stay inside the bottom hold (0.917–1).

## 4. romanian-deadlift: no rack in the clip (info only)

**What the content says.**
- The cues and setup card say to unrack from J-hooks at about mid-thigh height. The research entry says hip height.
- Either way, the clip starts standing with the bar at the thighs and has no rack. That is fine.

**Request.** No change is needed. If a rack is ever added to the RDL scene, put the hooks at mid-thigh height.

## Phases the L1 cue diagrams use

If any of these clips is retimed, keep these phases inside the same hold, or tell content which phases to use instead.

| Clip | Phases used |
|---|---|
| incline-barbell-bench-press | 0.93 (top), 0.55 (touch) |
| lying-leg-curl | 0.97 (bottom), 0.3 (top squeeze) |
| barbell-back-squat | 0.92 (standing), 0.3, 0.56 (bottom), 0.7 |
| conventional-deadlift | 0.94 (set-up), 0.13 (off the floor), 0.35 (lockout) |
| romanian-deadlift | 0.3, 0.6 (bottom) |
| standing-overhead-press | 0.95 (rack), 0.08, 0.34 (lockout) |
| seated-dumbbell-shoulder-press | 0.96 (bottom) |
| incline-dumbbell-press | 0.59 (bottom) |
| dumbbell-bench-press | 0.59 (bottom) |
| lat-pulldown | 0.08 (blades down, arms still long), 0.3 (bar at the chest) |
| barbell-bent-over-row | 0.95 (arms long), 0.32 (bar at the belly) |

## 5. Review pass (adversarial content review)

The cue files were reviewed against the clips again. Items 1 and 3 still stand.

**Item 2 is now "should fix".** The `dumbbell-bench-press` `elbows` cue, its detail and its compare diagram now say 45–60°. That matches `exercises-staples.json` and the incline press. The clip's bottom, at about 65–68°, now sits outside the "good" range shown next to it. The same two diagrams still depend on it: `forearms` at 0.59 front and `depth` at 0.59 side.

**New pose diagrams.** If any of these clips is retimed, keep each phase inside its hold.

| Clip | Cue | Phase, view | Hold it sits in |
|---|---|---|---|
| lying-leg-curl | `roller-above-heels` | 0.97, side, `lCalfBack` | stretch |
| barbell-back-squat | `stance` | 0.92, front, ankles and toes | standing hold |
| conventional-deadlift | `shins-to-bar` | 0.94, three-quarter, knee, hip and shoulder | set-up on the floor |
| romanian-deadlift | `hips-forward` | 0.75, side, arrow forward at the pelvis | mid-ascent, inside `up` 0.628–0.872 |
| standing-overhead-press | `lockout` | 0.34, front, traps and elbows, up arrows at both shoulders | lockout hold, 0.28–0.402 |
| seated-dumbbell-shoulder-press | `back-on-pad` | 0.3, side, `sitBones`, `upperBack`, `headBack` | top hold, 0.262–0.345 |

**Contract questions for CUE-UI and CLIPS (no content change is blocked on them).**
1. *Arrow frame for lifters who are not upright.* An arrow is defined "in the lifter's own frame (forward = where the chest faces)". For a prone or supine body, `up` and `down` could mean toward the head and feet, or toward the ceiling and floor. Until that is pinned down, the lying-leg-curl `hips-down` diagram no longer uses an arrow; it highlights `hipFront` and `pelvis` instead. Please define `up` and `down` as world-vertical, or as the torso axis, in `types.ts`.
2. *`chest` is both a landmark and a muscle id.* As a landmark it is the nipple-line point; as a muscle it is the pecs. `dumbbell-bench-press` `depth` highlights `chest`, and either reading works there. `incline-dumbbell-press` `depth` and `incline-barbell-bench-press` `upper-chest-touch` now use the muscle `upper-chest`. Please decide which reading wins for a name that is in both lists.

**Tempo differences (minor, no clip change needed).** Each tempo diagram follows the research tempo, not the clip.

| Exercise | Diagram | Clip |
|---|---|---|
| lying-leg-curl, lowering | 3 s | 2.6 s |
| lat-pulldown, squeeze | 1 s | 0.5 s |
| barbell-bent-over-row, squeeze | 1 s | 0.45 s |
| romanian-deadlift, bottom pause | 0.5 s | 0.25 s |

Both dumbbell presses now say 2–3 s lowering with a 0.5 s pause, and their clips match that.
