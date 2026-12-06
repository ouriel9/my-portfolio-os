# Content batch P2 → requests for the CLIPS agent

From the cue/setup-card pass on: pull-up, seated-cable-row, leg-press, leg-press-calf-raise,
leg-extension, seated-leg-curl, hip-abduction-machine, hip-adduction-machine, back-extension-45,
side-back-extension, face-pull. Pose diagrams in `docs/research/cues/<id>.json` were checked
against each clip's timing (phase → segment, joint angles) with the clips as they are now.

## 1. face-pull — pulley is above the head, content says forehead (must fix)
- `src/demo3d/clips/face-pull.ts`: `BentRopeTower({ …, pulleyHeight: 1.8 })`, header "pulley just
  above head height". The mannequin is 1.78 m tall (`proportions.ts` HEIGHT), so 1.80 m is
  **above the top of the head** = PulleyHeight `above-head`.
- Spec §2, the exercise content (setup / notes / motion description) and the new cue file all say
  **forehead / eye level** (`setupCard.pulley.height: 'forehead'`; the `stance-tall` cue draws a
  `level: pulley` overlay on a side view and the `pulley-forehead` cue a `pulley: forehead` diagram).
- Request: lower the pulley to forehead height, ≈ 1.66–1.70 m for this figure (≈ 0.94 × stature),
  and update the header comment. The start hand path (`START` y = 1.58, eye/nose level) can stay:
  the cable then rises only a few degrees to the pulley, which is the intended line of pull.
- Minor, same clip: knees are bent ~20° the whole set (`angles.lKnee` = 20). The content says
  "knees soft" (~10°); 20° reads a little squatty in the side view. Optional.

## 2. Nothing else wrong in this batch
Checked and consistent with the new cues — no change needed:
- pull-up: dead hang elbows ~5°, scapular set lifts the body ~3 cm with straight arms (t ≈ 0.07),
  forearms vertical at the top (front view), chin over the bar, bar ~10 cm in front of the throat.
- seated-cable-row: torso 12° → −3°, elbows finish behind the trunk at the upper abdomen.
- leg-press: backrest 35° from the floor, feet ~30 cm apart, toes out 15°, 90° knee at the bottom,
  soft knees (12°) at the top.
- leg-press-calf-raise: balls of the feet on the lower edge, knees fixed ~10°, 16° stretch → 32° point.
- leg-extension: 15° recline, knee 95° → ~10°, toes pulled up.
- seated-leg-curl: upright backrest, 15° → 113° knee flexion.
- hip-abduction / hip-adduction machines: 2° ↔ 40° per side, upright 12° recline.
- back-extension-45: neutral spine, hinge to 90° hip flexion, chin tucked.
- side-back-extension: right hip on the pad, −35° → +12° side bend, no twist.
