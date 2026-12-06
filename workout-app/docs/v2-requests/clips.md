# CLIPS: status of requests, and notes for other owners

The CLIPS role owns `src/demo3d/**` and `docs/research/cues/_clip-phases.json`. This file has three parts:
- what was done with the requests addressed to CLIPS (content L1, L2, P1, P2, the owner's corrections);
- what PoseStill does with the cue-diagram contract;
- requests to other owners.

## 1. Retiming: none

No clip changed its timing. `docs/research/cues/_clip-phases.json` is unchanged; only its comment line was edited. Every cue phase listed in content-L1/L2/P1/P2 still falls in the same hold.

`src/demo3d/clip-phases.test.ts` now keeps the file in step with the clips. It fails when a clip's segments no longer match the file. To regenerate the file after a deliberate retime, run `WRITE_CLIP_PHASES=1 npx vitest run src/demo3d/clip-phases.test.ts`. Whoever retimes a clip logs the old → new segment starts here.

## 2. Requests addressed to CLIPS

`src/demo3d/clips/owner-setup.test.ts` pins every change below.

| Request | Status | What the clip does now | Commit |
|---|---|---|---|
| Owner / P1 §1: seated DB curl and hammer curl on a 65° bench | done | Adjustable bench: seat flat at its lowest, back 65° from the floor. Trunk ~28° from vertical. Upper back, shoulders and head on the pad. Feet flat, knees ~90°. Upper arms vertical in world space and still (small forward drift at the top only). Dumbbells clear the seat. | 310bcf9 |
| Owner / P1 §2: reverse fly pulleys above the shoulders | done | `PULLEY_ABOVE_SHOULDER = 0.10`, i.e. shoulder-joint centre + 10 cm, both towers on the same hole. Cables crossed, elbows soft and fixed (~12°), horizontal sweep out to a T at shoulder height. The crossed cables clear the face, and at the T they still run in front of the body. | 310bcf9 |
| P2 §1: face pull pulley at forehead | done | `pulleyHeight: 1.69` (≈ 0.95 × stature, forehead / eye level). Knees unchanged at ~20° (the review said that is acceptable). | cab77ae |
| Spec pulley table: pushdown on the top hole | done | `rope-triceps-pushdown` uses the tower's top hole. The other cable clips already matched the table. | cab77ae |
| L1 §1: OHP rack wrist | done | Wrist ~30° extended in the rack, bar over the forearm, elbows just in front of the bar. | 0e2ebfc |
| L1 §2 / §5: DB bench elbows at the bottom | done | ~59° of upper-arm abduction at the bottom, forearms vertical. Lockout between the nipple line and the shoulders. | 0e2ebfc |
| L1 §3: shoulder press handles a bit high (optional) | done | `ABD` 62: upper arms ~28° below horizontal at the bottom, dumbbells about ear height. | 0e2ebfc |
| L2 §1: push-up lockout | done | True lockout at the top. Flat palms in reach mode (`b4-floor` `flatReachHands`). Scapulae protract smoothly at the top. | 0e2ebfc |
| L2 §2: push-up forearms lean in | done | Hands 64 cm apart and 13 cm toward the feet from the shoulders. Forearms near vertical at the bottom, with the ~40° elbow flare kept. | 0e2ebfc |
| L1 §4: RDL rack | no change (info only) | If a rack is ever added, the hooks go at mid-thigh. | — |
| L2 §3, L1 §5, P1 §5: tempo differences (skull crusher 2.4 s lowering; curls, crossover and leg raise 2.6 s; pushdown squeeze 0.45 s; others) | not done, on purpose | Optional per the requests. Changing any of them is a retime that would move cue phases, and the brief says no gratuitous retiming. | — |
| P1 §3: decline bench 13° vs 15° | not done | Within the 10–20° range. The Bench prop's steepest decline setting is 13°. | — |

## 3. PoseStill and the cue-diagram contract (for CUE-UI and content)

PoseStill is in `src/demo3d/still/PoseStill.tsx`; the props are those of V2-CONTRACTS §4. These notes cover how it reads the contract, including the two contract questions in content-L1 §5.

- **Arrow frame (L1 §5, question 1).**
  - `up` and `down` are world vertical, for every pose, lying ones included.
  - `forward` is where the chest faces: for a lying lifter that is the chest's normal (toward the ceiling when supine); for anyone else it is the horizontal heading.
  - `in` and `out` run along the body's left–right axis, toward or away from the midline. The side is taken from the joint name (`l…` / `r…`), or else from where the point sits.
  - Suggested wording for `types.ts`, line 167 (CUE-UI or integrator owns that file): "up / down = world vertical; forward = where the chest faces".
- **A name that is both a landmark and a muscle (L1 §5, question 2).** The muscle wins. `chest` in `highlight` tints the pecs and draws no ring. For a ring at the nipple-line touch point, use the `sternum` landmark (or `upper-chest` for a tint).
- **Arrows pointing at or away from the camera.** When an arrow's on-screen length falls below 30% of its full length, it is drawn as a depth marker instead: a circle with a dot when the motion comes toward the viewer, a cross when it goes away.
- **`level: 'pulley'`.** Draws the mean pulley height of the clip's cable props, at the figure's depth. A clip with no pulley draws nothing for that overlay. Use it only on cable clips.
- **`level: 'shoulder'`.** Drawn at the shoulder-joint centres. The comment in `types.ts` says "acromion", which sits ~3–5 cm higher. The joint centre is the height that hands "at shoulder height" meet; the reverse fly's T lies on this line.
- **Angle labels.** They show the 3D interior angle at the joint, rounded to the nearest 5°. A straight elbow reads ~180°, so the label shows 180 − the clip's flexion. Pick phases inside a hold, so the number matches the cue text.
- **Rings.** A ring is dashed when the body hides the point from that view, as with the far elbow in a side view. The test is a capsule approximation of the body.
- **Framing.**
  - Every still of a clip uses the same scale: the figure's bounds over the whole loop, at the viewer's preset angles. `'three-quarter'` is the clip's hero camera.
  - Equipment near the body stays in frame. Far equipment, such as a cable tower's top beam, can be cropped.
  - In a top view, beams or parts between the camera and the body are faded, as the viewer fades them.
- **Cost.** Stills render only when they come within 300 px of the viewport, one at a time. They are cached by exercise, phase, view, colours, tinted muscles, a 40 px size bucket and the dpr. The first still of a session pays for loading three.js and the GL setup, about 2 s on software GL. Later stills take ~0.1–0.2 s each.

## 4. Requests to other owners

- **CUE-UI / integrator (`src/core/types.ts`, around lines 165–168).** Please pin the arrow frame as in §3: "up / down = world vertical". Please also note that `level: 'shoulder'` is the shoulder-joint line, or change the word "acromion" if you prefer the comment to match what is drawn. No code depends on this; it is documentation only.
- **Content (`docs/research/exercises-a.json`, face-pull setup and motion description).** P2 §3 already raised this. The clip is now at 1.69 m (forehead / eye level), so "~160–180 cm" in `motion_description` should read "~160–168 cm".
