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
| Owner / P1 §2: reverse fly pulleys above the shoulders | done | `PULLEY_ABOVE_SHOULDER = 0.13`: 13 cm above the shoulder-joint centres, which is ≈ 8–9 cm above the acromion line (the top of the shoulder sits ~4–5 cm above the joint centre), as spec §1.4 asks. Both towers on the same hole. Cables crossed, elbows soft and fixed (~12°), horizontal sweep out to a T at shoulder height. The crossed cables clear the face, and at the T they still run in front of the body. The test measures from the acromion (joint centre + 4.5 cm). | 310bcf9, 803586b |
| P2 §1: face pull pulley at forehead | done | `pulleyHeight: 1.69` (≈ 0.95 × stature, forehead / eye level). Knees unchanged at ~20° (the review said that is acceptable). | cab77ae |
| Spec pulley table: pushdown on the top hole | done | `rope-triceps-pushdown` uses the tower's top hole. The other cable clips already matched the table. | cab77ae |
| L1 §1: OHP rack wrist | done | Wrist ~30° extended in the rack, bar over the forearm, elbows just in front of the bar. | 0e2ebfc |
| L1 §2 / §5: DB bench elbows at the bottom | done | ~59° of upper-arm abduction at the bottom, forearms vertical. Lockout between the nipple line and the shoulders. | 0e2ebfc |
| L1 §3: shoulder press handles a bit high (optional) | done | `ABD` 62: upper arms ~28° below horizontal at the bottom, dumbbells about ear height. | 0e2ebfc |
| L2 §1: push-up lockout | done | True lockout at the top. Flat palms in reach mode (`b4-floor` `flatReachHands`). Scapulae protract smoothly at the top. | 0e2ebfc |
| L2 §2: push-up forearms lean in | done | Hand centres 70 cm apart (`HAND_X` 0.35), 16 cm toward the feet from the shoulder joints. At the bottom (t = 0.58) the forearms lean ~9° from vertical seen from the front and ~11° seen from the side, the elbow is ~4 cm outside the wrist, and the elbow flare stays at ~39°. The mat is now 90 cm wide, so both hands rest on it. At the top the wrists are in line with the lower chest (the sternum), ~16 cm toward the feet from under the shoulders, arms ~15° from vertical; see §4. | 0e2ebfc, 803586b |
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
- **A name that is both a landmark and a muscle (L1 §5, question 2).** The muscle wins. `chest` in `highlight` tints the pecs and draws no ring (`buildOverlays` skips every muscle id; pinned by `overlay.test.ts`). For a ring at the nipple-line touch point, use the `sternum` landmark (or `upper-chest` for a tint). Until fix round 1 the code still drew a ring for `chest` as well; the stills that lose that ring are listed in §4.
- **Arrows pointing at or away from the camera.** When an arrow's on-screen length falls below 30% of its full length, it is drawn as a depth marker instead: a circle with a dot when the motion comes toward the viewer, a cross when it goes away.
- **`in` arrows.** An `in` arrow takes at most 40% of the on-screen room between its joint and the body's midline, so a left / right pair never meets or overlaps. With too little room (knees together, shoulder blades close in a back view) it is drawn outside the joint, pointing at it (→ ● ● ←). Arrows paint above rings.
- **`out` arrows from crossed hands.** An `out` arrow from a joint that has crossed the midline (the reverse fly's crossed start) crosses it too, as the hand will. When it would run into the other hand's arrow, it starts past that hand's ring, so the pair reads ← ●● →, never as one double-headed arrow.
- **`level: 'pulley'`.** Draws the mean pulley height of the clip's cable props, at the figure's depth. A clip with no pulley draws nothing for that overlay. Use it only on cable clips.
- **`level: 'shoulder'`.** Drawn at the shoulder-joint centres. The comment in `types.ts` says "acromion", which sits ~3–5 cm higher. The joint centre is the height that hands "at shoulder height" meet; the reverse fly's T lies on this line.
- **Angle labels.** They show the 3D interior angle at the joint, rounded to the nearest 5°. A straight elbow reads ~180°, so the label shows 180 − the clip's flexion. Pick phases inside a hold, so the number matches the cue text.
- **Rings.** A ring is dashed when the body hides the point from that view, as with the far elbow in a side view. The test is a capsule approximation of the body.
- **Framing.**
  - Every still of a clip uses the same scale: the figure's bounds over the whole loop, at the viewer's preset angles. `'three-quarter'` is the clip's hero camera.
  - Equipment near the body stays in frame. Far equipment, such as a cable tower's top beam, can be cropped.
  - Equipment that covers the near half of the figure from more than 25 cm in front of it (a cable tower or weight stack in a front view, the leg-press sled, a barbell plate in a side view, a top beam in a top view) is drawn as a thin outline of its silhouette, not as the viewer's 22% fade. Only its part in front of the figure (or on open background) is stroked; nothing behind the body is drawn over it.
  - What stays solid (`still/held.ts`, unit-tested with the real props): what a hand holds, as a whole unit. A unit is held when the surface of any of its meshes lies within 3.5 cm of a grip or palm point (a dumbbell with its heads, a bar with its sleeves, a machine's lever with its handles, a rope or handle attachment). A barbell's plates are a unit of their own, so they can still be outlined while the bar stays; the same goes for a cable tower behind the rope. Pads tied to the body by the clip's surface contacts (seat, back pad, arm pad, foot platform) also stay solid, unless on their own they hide at least 6% of the figure (the leg-press platform seen from the feet).
- **Labels.** Angle and level labels are placed clear of rings, arrows, markers, arcs, other labels and the figure (`still/labels.ts`).
- **Accessible name.** The still's name is the cue text (or "<exercise> — demo still") followed by what the overlay shows: angles with their values, the level lines, the arrows and the marked points, with numbers bidi-isolated.
- **Cost.** Stills render only when they come within 300 px of the viewport, one at a time. They are cached by exercise, phase, view, colours, tinted muscles, a 40 px size bucket and the dpr. The first still of a session pays for loading three.js and the GL setup, about 2 s on software GL. Later stills take ~0.1–0.2 s each.

### Fix round 2 (review of the stills)

No clip timing changed; `_clip-phases.json` is unchanged.

| Finding | What changed | Commit |
|---|---|---|
| Held dumbbells and bars were outlined (the old test looked only at vertices within 5 cm of a hand) | The held test measures each mesh's surface; whole units stay solid. Re-shot: seated-hammer-curl `neutral-grip` and `wrists-straight`, dumbbell-bench-press `depth`, incline-dumbbell-press `depth` / `elbows`, seated-dumbbell-shoulder-press `elbows-forward` / `back-on-pad`, one-arm-dumbbell-row `hand-is-hook`, barbell-bent-over-row `elbows-back`. | da9dea0 |
| Pads the body rests on were outlined, and the outline was stroked across the lifter | Pads tied to the body by surface contacts stay solid (unless they hide a large share of the figure on their own). The outline is depth-tested, so a part behind the body is never stroked over it. Re-shot: incline-dumbbell-press and preacher-curl-machine. | da9dea0 |
| Side words in descriptions ("left back of the thigh", "שוק אחורית שמאל") | English puts the side on the limb ("back of the left thigh"); Hebrew parts are construct forms (גב שוק, גב ירך, חלק עליון של ירך). | 0cdf81a |
| Two `out` arrows from crossed hands merged into one ↔ | See "`out` arrows from crossed hands" above. | 15f26c3 |

## 4. Requests to other owners

- **CUE-UI / integrator (`src/core/types.ts`, around lines 165–168).** Please pin the arrow frame as in §3: "up / down = world vertical". Please also note that `level: 'shoulder'` is the shoulder-joint line, or change the word "acromion" if you prefer the comment to match what is drawn. No code depends on this; it is documentation only.
- **Content (`docs/research/exercises-a.json`, face-pull setup and motion description).** P2 §3 already raised this. The clip is now at 1.69 m (forehead / eye level), so "~160–180 cm" in `motion_description` should read "~160–168 cm".

### Fix round 1: requests to content (`docs/research/cues/*.json`)

None of these needs a clip change or a retime; all phases below are unchanged.

1. **`chest` no longer draws a ring.** These stills lost the ring they had at the chest landmark. Where a ring is wanted, add `sternum` to `highlight` (and keep `chest` for the tint):
   - push-up `chest-to-floor` and `hand-position` (0.58, side). From the side at the bottom the pecs face the mat, so the tint hardly shows: these two need `sternum` to mark anything at the chest.
   - dumbbell-bench-press `depth` (0.59, side).
   - pec-deck `start-position` (0.96, top).
   - cable-crossover `start-stretch` (0.97, top).
2. **cable-reverse-fly `cross-the-cables` (0.96, top) cannot show the crossing.** In the crossed hold the hands sit only ~10 cm apart and the wrists ~2 cm apart, so from above the two wrist rings merge and the two cables seem to leave one spot. Proposal: `"phase": 0.1, "view": "front", "highlight": ["lGrip", "rGrip"]`. There the hands are ~48 cm apart on the way out and each cable visibly runs from the far tower to the opposite hand, crossing in front of the sternum. Phase 0.8 (on the way back, hands ~25 cm apart) also works. The dev gallery shows it: `dev-demo.html?stills`, "front · cables crossed, hands apart".
3. **standing-overhead-press `lockout` (0.34, front) highlights `traps`.** The mannequin's trapezius regions are on the back of the torso, so nothing is tinted from the front. Either drop `traps` from `highlight` (the shoulder arrows already carry the "shrug up at the top" cue) or use the `back` view.
4. **push-up `hand-position` wording.** At the top the wrists are in line with the lower chest (the sternum), ~16 cm toward the feet from directly under the shoulders, with the arms ~15° from vertical. That is what puts them under the elbows at the bottom. "Under the shoulders or slightly toward the feet" is loose for that; "hands in line with the lower chest" matches both ends.
5. **face-pull** (repeat of §4 above): `motion_description` "~160–180 cm" should read "~160–168 cm".
