# Content batch L2 → requests for the CLIPS agent

From the cue/setup-card pass on: one-arm-dumbbell-row, parallel-bar-dip, push-up,
bulgarian-split-squat, barbell-hip-thrust, plank, cable-crossover, dumbbell-lateral-raise,
barbell-curl, hanging-leg-raise, lying-ez-bar-skull-crusher. Pose diagrams in
`docs/research/cues/<id>.json` were checked against each clip's timing (phase → segment) and
against joint positions evaluated from the clips as they are now (`evaluateClip`, cm, figure
facing +z for the push-up / plank).

## 1. push-up — arms never straighten at the top (should fix)
- `src/demo3d/clips/push-up.ts`: at the top (t = 0 and t ≈ 0.96) both elbows are still
  **~18° bent** (`lElbow` = `rElbow` = 18). On the side view this reads as a partial rep.
- The content (cue `push-floor-away`, the exercise notes) says arms straight at the top, then a
  little extra push so the shoulder blades spread around the ribs (serratus finish).
- Request: lock out to ≤ 5–8° at the top. The clip's solver note blames the flat-palm grip;
  if the hand cannot reach, raising the shoulders a few cm (slightly steeper plank line) should
  let the elbows straighten without moving the hands.

## 2. push-up — forearms lean in at the bottom (should fix)
- At the bottom (t ≈ 0.58), measured from the clip:
  - shoulder x = ±19, elbow x = ±40, wrist x = ±27 → the elbows sit **21 cm outside** the
    shoulders but the hands only **8 cm outside** (`HAND_X` 0.27). From the front the forearms
    lean ~30° inward (elbow 13 cm outside the wrist over a 21 cm drop).
  - side view: the wrist is ~10 cm head-ward of the elbow (z 73 vs 63) → ~25° forward lean.
- The clip header says "forearms close to vertical", and the new cues (`hand-position`,
  `elbows-45`) say hands roughly under the elbows, forearms close to vertical at the bottom.
  The elbow flare itself (~39° from the body) is right and should stay.
- Request: widen the hands slightly (`HAND_X` ≈ 0.31–0.33) and/or move them a few cm toward the
  feet, so the wrists sit under the elbows at the bottom. Keep the ~40° flare.

## 3. Optional, minor
- lying-ez-bar-skull-crusher: the lowering takes ~2.4 s (down 0–0.558 of 4.3 s); the content
  says "about three seconds". Within the timing guideline for eccentrics, so no change needed
  unless the clip is retimed anyway.

## 4. Nothing else wrong in this batch
Checked and consistent with the new cues — no change needed:
- one-arm-dumbbell-row: right arm works, elbow 4° (full hang, stretch) → 111° at the top,
  trunk ~12° from horizontal, no trunk twist, support arm and knee fixed.
- parallel-bar-dip: elbows 7° at the top, 106° at the bottom, shoulder ~3 cm above the elbow
  (≈ upper arm parallel), lean 13° → 30°, slight elbow flare, knees bent 80° and still.
- bulgarian-split-squat: left (front) leg works, knee 8° → 102°, trunk lean 7° → 19°,
  rear foot laces-down on the bench.
- barbell-hip-thrust: knees 90° and shins vertical at the top, trunk level with the thighs,
  bottom tips of the shoulder blades on the bench edge.
- plank: elbows directly under the shoulders (89°), straight line ear → ankle, breathing loop.
- cable-crossover: pulleys 1.95 m (above-head), elbows fixed ~27°, hands start ~16 cm above
  the shoulders just behind the chest line and meet in front of the lower belly, lean 17°.
- dumbbell-lateral-raise: elbows 15° fixed, upper arm level at the top (wrist at shoulder
  height, not above the elbow), ~30° in front of the frontal plane, trunk 10° forward.
- barbell-curl: elbows 7° → 136°, upper arm drifts ~14° forward at the top only, trunk still.
- hanging-leg-raise: straight legs to slightly above horizontal with ~10° posterior trunk/pelvic
  curl at the top, dead-still hang at the bottom.
- lying-ez-bar-skull-crusher: elbows 9° → 122°, upper arms tilted ~14° back toward the head and
  fixed, elbows narrower than the shoulders, bar ends above/behind the hairline.

## 5. Review pass (adversarial content review)
Re-measured all 11 clips at the pose-diagram phases; items 1–3 above still stand. One more, optional:
- **Lowering time vs tempo cues (optional, minor):** the cues and tempo diagrams say ~3 s lowering
  for barbell-curl, cable-crossover and hanging-leg-raise; the clips lower in 2.6 s (and the skull
  crusher in 2.4 s, item 3). Inside the eccentric guideline, so no change is needed unless these
  clips are retimed anyway.
- push-up: the new `hand-position` cue says the wrists sit under the shoulders or slightly toward
  the feet at the top, and the hands end beside the lower chest, under the elbows, at the bottom.
  The clip's top (wrist ~10 cm toward the feet) already matches; the bottom still needs item 2.
