# Content batch P1: requests for the CLIPS agent

This comes from the cue and setup-card pass on these exercises:
- barbell-bench-press, decline-barbell-bench-press, pec-deck
- rope-triceps-pushdown, overhead-cable-triceps-extension
- cable-lateral-raise-bilateral, cable-reverse-fly
- ab-crunch-machine
- seated-dumbbell-curl, seated-hammer-curl, preacher-curl-machine

The pose diagrams in `docs/research/cues/<id>.json` were checked against each clip as it is now: the phase was mapped to its segment with `_clip-phases.json`, and the joint angles and props were read from the clip sources.

## 1. seated-dumbbell-curl and seated-hammer-curl: switch from a flat bench to the 65° reclined bench (must fix, spec §1.3)

**What the clip does now.**
- `src/demo3d/clips/seated-dumbbell-curl.ts` holds `makeSeatedCurl`, which the hammer clip also uses. It builds a flat `Bench` with no backrest.
- The trunk is vertical (`root.pitch: 0`) and the figure sits at the foot end of the bench.

**What the content now says.** This is in the research entries, both cue files and both setup cards:
- An adjustable bench, with the SEAT at its LOWEST setting.
- The BACKREST at about 65° from the floor, which is about 25° back from vertical.
- Hips all the way back. The upper back, the shoulders and the back of the head stay ON the pad for the whole set.
- Knees about 90°, feet flat, hip-width or a little wider.

**Arms.**
- The upper arms hang VERTICALLY in world space. Relative to the reclined thorax, that is about 25° of shoulder extension at the bottom: FK `flex` ≈ −25 instead of the current 1.
- Keep the ~10° abduction and the slight external rotation so the dumbbells clear the seat.
- The dumbbells hang beside the seat, level with or slightly behind the hips.
- At the top, the upper arm may drift forward 5–10° at most in world space. The current drift goes up to 12°, measured relative to the thorax.

**Top of the rep.**
- Elbow about 135–145°. The current 136° is fine.
- With vertical upper arms, the forearms stop about 35–45° short of vertical.
- The header comment "forearms just past vertical at the top" is inaccurate. The content now says the forearms stop a little short of vertical and that this is normal.

**Cue diagrams that depend on this clip.**
- `arms-hang-vertical`: pose at phase 0, side view, angle overlay at `lShoulder`. It should read about 25° once the bench is reclined; on the flat-bench clip it reads about 0°.
- `pinky-up` (dumbbell curl) and `neutral-grip` (hammer curl): pose at phase 0.33, front view. Phase 0.33 must land inside the top squeeze hold.
- If you retime the clip, keep phase 0 at the bottom with the arms straight, and keep 0.33 inside the top hold. Otherwise, tell content which phases to use instead.

**Camera.** A more side-on azimuth (60–90°) shows the recline best. The current 38° is fine as long as the backrest reads clearly.

## 2. cable-reverse-fly: raise the pulleys from shoulder height to about 8–10 cm above it (must fix, spec §1.4)

**What the clip does now.**
- `src/demo3d/clips/cable-reverse-fly.ts` sets `pulleyHeight: S_MID.joints.lShoulder[1] - 0.01`, which is about 1.43 m.
- The header comment says "pulleys at shoulder height".

**What the content says.**
- The setup card has `pulley.height: 'above-shoulder'` with the note "about 8–10 cm (a hand's width) above shoulder height, both sides on the same hole".
- Cue `pulleys-above-shoulder` draws a pulley diagram at that height.
- This follows the owner's correction that the right rear-delt exercise uses fairly straight arms. Spec §1.4 adds the pulleys slightly above shoulder height.

**Request.**
- Set `pulleyHeight` to `lShoulder[1] + 0.08…0.10`, about 1.51–1.53 m for this figure, and update the header comment.
- The hands stay at shoulder height, so the arc does not change. The cables now drop slightly from each pulley to the hand.
- After the change, please check two things:
  - the crossed cables still clear the face at the start;
  - at the T, the cables still run in front of the body. That is what keeps tension at the end of the sweep.

**Already consistent with the content, no change needed:**
- crossed cables (left hand on the right tower)
- crossover line 45 cm in front of the body (the content says stand 30–45 cm behind the pulley line)
- elbows fixed at about 12° (the content says 10–15°)
- a horizontal arc out to a T
- D-handles (the content allows the cable ball stops or single D-handles)

## 3. Minor and optional
- **decline-barbell-bench-press.** The clip is about 13° (six plates, the steepest the Bench prop allows). The setup card says about 15°, with 10–20° acceptable. That is within range, so no change is needed. If the prop can go to 15°, it would match exactly.
- **overhead-cable-triceps-extension.**
  - The pulley is 1.80 m on a 1.78 m figure, which is `above-head`. That is exactly what the content now uses: "a few holes below the top – lower than for the pushdown – about the top of your head". This matches the owner's note "back to the pulley, pulley slightly lower".
  - Spec §2 said "~forehead/head height"; content settled on `above-head`.
  - The rear foot is about 0.60 m in front of the tower, with a 30° lean and a staggered stance. All of this matches the setup card, so no change is needed.
- **rope-triceps-pushdown.** The toes are about 0.6 m from the tower, and the content says 40–60 cm. That is fine.

## 4. Checked and consistent, no change needed
- **barbell-bench-press:** forearms vertical at the bottom; J-shaped bar path from the lower chest to over the shoulders; head on the pad.
- **pec-deck:** fixed 18° elbow (the content says 15–20°); hands in line with the chest when open; handles meet in front of the sternum; back and head on the pad.
- **cable-lateral-raise-bilateral:** both pulleys at the lowest setting (0.14 m) with cables crossed; figure centred on the pulley line; scapular plane about 25°; elbows at 18°; about 85° abduction.
- **ab-crunch-machine:** about 42° of spinal flexion with the pelvis fixed; chin slightly tucked; hands at chin height; shins on the rollers.
- **preacher-curl-machine:** 45° pad; elbows on the pivot; about 17° to about 125°; the upper arms never leave the pad.

## 5. Adversarial review of batch P1: follow-ups

The joint angles below were measured from the clips with `solvePose` at each cue diagram's phase.

**For CLIPS: the in-progress clip edits were checked against the reviewed content (they were uncommitted in the working tree at review time).**
- `seated-dumbbell-curl` and `seated-hammer-curl`:
  - The trunk is about 28° from vertical, with the upper back and head on the pad.
  - At phase 0, the upper arm is vertical in world space and about 29° behind the thorax. The `arms-hang-vertical` angle overlay will read about 29°, and the content says "slightly behind the torso, about 25°", which is fine.
  - At phase 0.33 (squeeze hold), the forearms are 36–40° short of vertical. This matches the cues.
  - The phases are unchanged. No further request.
- `cable-reverse-fly`:
  - The pulley is now the shoulder-joint centre + 0.10 m. The contract's `above-shoulder` band (5–12 cm above the acromion) covers this.
  - Optional: if you want exactly "8–10 cm above the acromion", note that the acromion sits a few cm above the joint centre, so that would be about +0.12 m.
- New pose diagrams from this review:
  - **hammer curl `wrists-straight`:** side view, phase 0.33, wrist angle overlay. It needs the handle to stay at a right angle to the forearm, with no radial or ulnar deviation. The current `wristFlex` 0→6 in a neutral grip is fine.
  - **ab crunch `lock-legs-sit-tall`:** side view, phase 0.95 (stretch hold). It shows the shins on the rollers and the sit bones and lower back on the pad.
- **Optional, rope-triceps-pushdown:** the bottom squeeze hold is 0.45 s. The research tempo and the cue now say about 1 s. A `bottomPause` of about 0.8–1.0 s would match.

**For INTEGRATOR: these research entries are outside CONTENT-PROGRAM's ownership, so they were left unchanged.**
- **`decline-barbell-bench-press` execution_en/he:** change "45–60°" to "45–70°".
  - The cue (now `elbows-tucked`) says 45–70°, the same as the flat bench.
  - The clip's tuck is about 67° humeral elevation at the bottom (phase 0.55). It is built with forearms vertical to the floor, which on a decline naturally gives about 60–67°.
- **`cable-lateral-raise-bilateral` setup_he:** change "ידית ליד אחת" to "ידית D בודדת". The original reads as "a handle next to one". The cue file and setup card already use the new wording.
