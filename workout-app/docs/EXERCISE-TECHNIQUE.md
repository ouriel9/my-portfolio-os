# Exercise technique spec (for the 3D clips and the loops)

What every exercise animation must show, derived from the 3.2 cues (D65, D67). One block per
exercise, then the stretch items. Each block names the target, the set-up, the start and end
positions (joint angles, scapula, spine and pelvis, head), the path of the bar, handle or hands, the
range, the tempo, what the animation must make visible and what it must never show. "Clip today"
records where the current clip differs from the spec, read from its header and pose parameters in
`src/demo3d/clips/<id>.ts` (stretches: `src/demo3d/clips/stretch/`).

Conventions:
- Angles are joint angles: elbow and knee 180° = straight; shoulder flexion / abduction 0° = arm at the
  side; hip flexion 0° = standing; torso angle from vertical unless it says "from horizontal".
- Scapula words: protracted = slid forward around the ribcage (spread, "forward"); retracted = pulled
  toward the spine (pinched); elevated / depressed = up toward the ears / down; upward rotation = the
  lower tip swings out as the arm rises.
- Tempo codes are lowering-pause-lifting-hold, in seconds (the app's tempo row). For a pull or a curl
  the lowering phase is the return.
- The cues (docs/research/cues/<id>.json) are the source; when a cue changes, its block changes with it.

## Chest

### barbell-bench-press — Barbell Bench Press
- Target: pectoralis major (sternocostal emphasis; clavicular assists), front delts, triceps; joint action: shoulder horizontal adduction + flexion, elbow extension.
- Set-up: flat bench (pad top 43–45 cm) inside a power rack; J-hooks ~8–10 cm below the locked-out hands; safety arms 2–3 cm below the chest-touch height; eyes under the racked bar; hands ~75–85 cm apart (≈1.5× shoulder width), thumbs wrapped, bar on the heel of the palm; feet flat ~45–55 cm apart, slightly behind the knees.
- Start: arms vertical over the shoulder joints, elbows 0–10°, wrists neutral to ≤15° extended; head, upper back and glutes on the pad, lumbar lifted 3–6 cm (moderate arch); knees ~80–95°; scapulae retracted and depressed, shoulders pressed into the pad.
- End: bar on the lower sternum (at/just below the nipple line); elbows ~90–100°; forearms vertical in front and side views; upper arms 45–70° from the torso seen from above; elbows slightly below the bench plane; scapulae still retracted/depressed (no elevation); glutes on the pad.
- Path: sagittal shallow J – from over the shoulders down and 5–10 cm toward the feet to the lower chest; reverse up and back to over the shoulders. Moves: shoulders, elbows. Still: torso, pelvis, legs, scapulae (<1 cm).
- Range: bar touches the chest (no rebound) ↔ elbows straight with the bar over the shoulder joints.
- Tempo: 2-1-1-0 = 2 s lowering, ≤1 s motionless touch, 1 s press, 0 s hold (a breath at lockout).
- Must show: scapulae pinned through lockout (no reach); forearms vertical at the bottom (front view); arrow-shaped elbows (45–70°) from above; J bar path ending over the shoulders; glutes on the pad.
- Must not show: shoulders protracting off the pad at lockout; elbows flared to 90° with the bar drifting toward the neck; bar bouncing; glutes lifting; bar finishing over the chest.
- Clip today: matches the spec (SCAP_BENCH elevation −0.45 / protraction −0.75 held constant; grip solved for vertical forearms; touch 3.5 cm caudal of the chest landmark; J path via bezier; expect shoulderAbduct 45–70°). Minor: bottomPause 0.35 s vs ≤1 s in the code (fine); lockout elbows ~8° soft (within 0–10°).

### decline-barbell-bench-press — Decline Barbell Bench Press
- Target: pectoralis major (sternocostal), triceps, less front delt than flat; joint action: shoulder horizontal adduction with less flexion relative to the torso than flat (arm path closer to adduction/extension), elbow extension.
- Set-up: flat bench with its foot/seat end on a level, centred plate stack ~31 cm high (15°; 10–20° window), head end on the floor inside the rack; J-hooks ~8–10 cm below the locked-out hands; safety arms 2–3 cm below the touch height; feet planted wide on a step or second stack beside the bench (or ankles under rollers), knees ~80–90°; hands ~75–85 cm apart, thumbs wrapped.
- Start: supine on the slope, head ~25 cm below the hips; arms vertical to the floor over the shoulder joints (shoulder flexion ~75° to the torso), elbows 0–10°; scapulae retracted and depressed, pinned; hips fixed on the high end; moderate arch.
- End: bar on the lower sternum / bottom edge of the pecs; elbows ~90°; forearms vertical to the floor; upper arms 45–70° from the torso; elbows about level with the bench top; scapulae still pinned.
- Path: near-vertical to the floor, ≤5 cm drift toward the head near lockout; travel ~35–40 cm (≈10% shorter than flat). Moves: shoulders, elbows. Still: torso, pelvis, legs, scapulae; head below the hips throughout.
- Range: bar touches the bottom of the pecs ↔ elbows straight over the shoulders.
- Tempo: 2-1-1-0 = 2 s lowering, ≤1 s motionless touch, 1 s press, 0 s hold (a fresh breath at lockout).
- Must show: the bench slope (head lower than hips); feet fixed on the raised step; touch at the bottom of the pecs; vertical forearms; scapulae pinned at lockout.
- Must not show: bar to the upper chest or neck; body sliding toward the rack; shoulders lifting off the pad at lockout; feet on the bare floor with over-extended hips.
- Clip today: matches the spec (six-plate stack ≈13°, the steepest the Bench prop allows, inside the 10–20° window; SCAP_BENCH constant; feet on per-foot steps, knees ~85°; grip capped at 0.42 m half-width; near-vertical path). Nothing to change.

### incline-barbell-bench-press — Incline Barbell Bench Press
- Target: pectoralis major, clavicular (upper) part; front delts and triceps assist; joint action: shoulder flexion + horizontal adduction in an upward plane, elbow extension.
- Set-up: adjustable bench, backrest 30° (acceptable 30–45°, never steeper), seat tilted up ~10–15°, inside a rack or incline station; J-hooks 5–8 cm below the locked-out hands; safety arms a few cm below the touch point; hands ~70–80 cm apart (≈1.3–1.5× shoulder width), thumbs wrapped; feet flat about shoulder width, knees ~90°.
- Start: glutes in the seat crease, head/upper back/glutes on the pad, small arch; arms vertical to the floor over the shoulder joints (shoulder flexion ~120° to the torso), elbows 0–10°; scapulae retracted and depressed.
- End: bar on the upper chest 5–8 cm below the collarbones; elbows ~90–100°; forearms vertical to the floor (front and side); upper arms 45–60° from the torso; elbows slightly behind the torso plane; shoulders down (not shrugged) and still on the pad.
- Path: near-vertical to the floor over the upper chest, the last 3–5 cm drifting toward the face to finish over the shoulders. Moves: shoulders, elbows. Still: torso, pelvis, legs, scapulae.
- Range: bar touches the upper chest ↔ elbows straight over the shoulder joints.
- Tempo: 2-1-1-0 = 2 s lowering, ≤1 s motionless touch, 1 s press, 0 s hold.
- Must show: bench at 30°; touch high on the chest (under the collarbones); vertical forearms; scapulae pinned with the shoulders away from the ears at the bottom; hips in the seat crease.
- Must not show: backrest steeper than 45°; touch at the nipple line; shoulders shrugging at the bottom or rolling forward at lockout; hips lifting off the seat; elbows at 90°.
- Clip today: geometry matches (bench angle 30, seatAngle 12, SCAP_BENCH constant, touch ~6 cm under the collarbones, grip capped at 0.4 m half-width). Only the expect note on trunkIncline says "15–30°": the cues now say 30° default, 30–45° acceptable; keep the clip at 30°.

### pec-deck — Pec Deck Fly
- Target: pectoralis major (sternocostal and clavicular parts), anterior deltoid assisting; joint action: glenohumeral horizontal adduction with the arm abducted ~70–80°.
- Set-up: seat 45–55 cm so the vertical handles sit at mid-chest and the machine's pivots line up above the shoulders (elbows 3–8 cm below shoulder height); back pad upright (0–10°); range stop set so the open arms are 0–10° behind the frontal plane with the stack still lifted; palms forward around the vertical handles, relaxed grip; feet flat, knees ~90°.
- Start: (open) shoulder abduction ~70–80°, horizontal abduction 0–10° behind the frontal plane; elbows 15–20° (fixed); wrists neutral; hips and knees ~90°; spine neutral, upper back and back of the head on the pad; scapulae retracted and depressed, flat on the pad; hands level with the chest, 140–160 cm apart.
- End: (closed) ~90° of horizontal adduction (upper arms pointing forward), handles touching or ~5 cm apart, 35–45 cm in front of the sternum at mid-chest height; elbows still 15–20°; scapulae unchanged – retracted, depressed, on the pad (no protraction, no elevation); head on the pad.
- Path: each hand on a horizontal arc (radius 60–70 cm) about its shoulder's vertical axis at constant height; only the glenohumeral joints move; elbow angle, wrists, scapulae, torso, head and legs fixed.
- Range: open = upper arms in line with the torso (at most ~10° behind); closed = handles meet in front of the sternum.
- Tempo: 3-1-1-1 = 3 s opening (eccentric), 1 s pause at the stretch, 1 s closing (concentric), 1 s hold at the squeeze.
- Must show: shoulder blades staying flat on the pad at the squeeze (no forward roll of the shoulders); a constant 15–20° elbow bend; elbows slightly below shoulder height; the open position at the torso line with the stack still lifted; head on the pad.
- Must not show: shoulders protracting off the pad as the handles meet; elbows bending and straightening; arms above shoulder height; arms opening far behind the torso; plates touching between reps; shrugging.
- Clip today: matches the spec (SCAP elevation −0.25 / protraction −0.35 held for the set, ANGLE_OPEN 4°, ANGLE_CLOSED 103°, elbows ~18°); only the timing differs: eccentric 2.4 s and stretch pause 0.35 s vs 3 s and 1 s.

### incline-dumbbell-press — Incline Dumbbell Press
- Target: pectoralis major, clavicular (upper) part; front delts, triceps; joint action: shoulder flexion + horizontal adduction in an upward plane, elbow extension.
- Set-up: adjustable bench, backrest 30° (30–45° acceptable, never steeper), seat tilted up ~10–15°; glutes in the seat crease; feet flat about shoulder width, knees ~90°; handles turned ~20° in from pronated, thumbs wrapped.
- Start: arms straight (0–10°) and vertical to the floor directly over the shoulder joints (over the collarbones), the dumbbells' inner ends ~3–8 cm apart; head, upper back and glutes on the pad; scapulae retracted and depressed.
- End: dumbbells beside the upper chest, handles at upper-chest level or up to ~5 cm below; elbows ~90–100° and 5–10 cm below the backrest plane; forearms vertical; upper arms 45–60° from the torso; shoulders down (not shrugged), scapulae still pinned.
- Path: slight arc, up and inward to vertical arms over the shoulders; the hands converge only in the top third. Moves: shoulders, elbows. Still: torso, pelvis, legs, scapulae.
- Range: handles at/just below upper-chest level ↔ arms straight and vertical over the shoulders.
- Tempo: 3-1-1-0 = 3 s lowering, 1 s pause in the stretch, 1 s press, 0 s hold.
- Must show: bench at 30°; dumbbells beside the upper chest; vertical forearms; arms vertical to the floor at the top; shoulders away from the ears at the bottom.
- Must not show: arms finishing tilted toward the belly (flat-bench path); dumbbells touching; shoulders shrugging or rolling forward; hips leaving the seat.
- Clip today: mostly matches (bench 30°, seat 12°, touchR 0.44 upper chest, handleTurn 20, SCAP_BENCH constant). The bottom is ~4 cm shallow: bottomDrop +0.04 keeps the handles above the upper-chest surface; spec: level or up to ~5 cm below (bottomDrop ≤ 0). topToward 0.5: check that the arms end vertical to the floor over the shoulders. The trunkIncline expect note "15–30°" should read "30° (30–45° acceptable)".

### dumbbell-bench-press — Dumbbell Bench Press
- Target: pectoralis major (sternocostal emphasis), front delts, triceps (less than with a barbell); joint action: shoulder horizontal adduction + flexion, elbow extension.
- Set-up: flat bench (43–45 cm); feet flat a little wider than the shoulders, knees ~90°; dumbbells kicked up from the thighs; handles turned ~20–30° in from pronated, thumbs wrapped.
- Start: arms vertical to the floor directly over the shoulder joints (over the upper chest), elbows 0–10°, the dumbbells' inner ends ~3–8 cm apart, not touching; head, upper back and glutes on the pad, small arch; scapulae retracted and depressed.
- End: dumbbells beside the lower chest ~3–8 cm below the nipple line; handles at chest level or up to ~5 cm below; elbows ~90–100° and 5–10 cm below the bench surface; forearms vertical (front and side); upper arms 45–60° from the torso, just past the torso line; scapulae still pinned (no forward roll).
- Path: shallow arc – down, slightly apart and ~5–10 cm toward the feet; press up, slightly in and slightly toward the head to vertical arms over the shoulders; the hands converge only in the top third. Moves: shoulders, elbows. Still: torso, pelvis, legs, scapulae.
- Range: handles at/just below chest level ↔ arms straight and vertical over the shoulders.
- Tempo: 3-1-1-0 = 3 s lowering, 1 s pause in the stretch, 1 s press, 0 s hold.
- Must show: vertical forearms at the bottom; arrow-shaped elbows (45–60°); hands converging only near the top; dumbbells not touching at the top; shoulders still on the pad at lockout.
- Must not show: dumbbells clanking or pressed over the midline; arms ending tilted toward the feet; shoulders rolling forward at the top or bottom; elbows at 90°.
- Clip today: the top is short of the spec – topToward 0.55 puts lockout between the touch line and the shoulders (≈ over the nipple line), so the arms finish tilted toward the feet; spec: arms vertical over the shoulder joints (topToward ≈ 1). touchR 0.28 (≈8 cm below the nipple line) with the ~59° upper-arm angle, bottomDrop 0, handleTurn 30 and SCAP_BENCH constant all match.

### parallel-bar-dip — Parallel Bar Dip
- Target: pectoralis major (lower sternocostal fibres) and triceps brachii, anterior deltoid assisting; joint actions: shoulder flexion out of extension, elbow extension, scapular depression; a forward lean shifts emphasis to the chest, an upright torso to the triceps.
- Set-up: parallel bars 45–55 cm apart (inside to inside), 1.2–1.4 m high; neutral grip, palms facing each other; body suspended, knees ~90°, ankles crossed behind.
- Start: (top) elbows 0–7°, arms near vertical; shoulders depressed (long neck), scapulae neutral to slightly retracted; torso leaning ~15°, sternum lifted, spine neutral; head in line, eyes forward-down; hips and knees still.
- End: (bottom) elbows 90–100°, upper arms about parallel to the floor pointing back, shoulders level with the elbows; shoulder extension ~60–80° relative to the trunk; elbows flared 20–30° from the body; forearms within 10–15° of vertical, elbows over the hands; torso lean ~30°; scapulae slightly elevated but well below the ears and held back (no forward roll), chest open.
- Path: hands fixed; the body lowers 25–35 cm as the elbows travel straight back; the lean grows from ~15° to ~30° during the descent; legs and pelvis follow the trunk without swinging.
- Range: top = full elbow lockout with the shoulders pushed down; bottom = upper arms parallel to the floor, no deeper.
- Tempo: 2-1-1-0 = 2 s descent (eccentric), 1 s pause at the bottom, 1 s press (concentric), no hold at the top.
- Must show: shoulders pushed down at the top; the forward lean growing to ~30°; forearms near vertical under the elbows; stopping at upper arms parallel; full lockout.
- Must not show: sinking below parallel; shoulders up at the ears or rolling forward at the bottom; elbows flaring wide; kicking or swinging legs; half reps.
- Clip today: matches the spec (lean 15° → 35°, elbows ~7° → ~100°, upper arms ~parallel, forearms ≤13° from vertical, scapula elevation −0.55 → +0.05 and protraction −0.1 → −0.4 = held back; elevation must not exceed ~+0.1). Minor: elbow flare a little under 20° vs 20–30°; bottom pause 0.6 s vs 1 s.

### push-up — Push-Up
- Target: pectoralis major, triceps, front delts; serratus anterior at the top (scapular protraction); abs and glutes as anti-extension stabilisers; joint action: shoulder horizontal adduction + flexion, elbow extension, scapular protraction.
- Set-up: mat; hand centres ~60–70 cm apart (each hand ~5–10 cm outside the shoulder), fingers forward, hands in line with the lower chest; feet together or hip width on the toes; glutes squeezed, ribs pulled down.
- Start: arms straight (0–10°), ~15° off vertical with the hands slightly toward the feet; body one line head–heels at ~15–20° incline; scapulae protracted (spread around the ribs), not elevated; head in line, gaze just ahead of the hands.
- End: chest 3–8 cm above the floor, body nearly horizontal; elbows ~90–110°, upper arms 30–45° from the torso and just past the torso line; wrists under the elbows (forearms within ~10–15° of vertical); scapulae retracted (drawn together); body line unchanged.
- Path: the rigid body pivots about the toes; the elbows travel back toward the feet; the scapulae retract on the way down and protract on the way up, with a final few cm of protraction after the elbows straighten. Moves: shoulders, elbows, scapulae, ankles. Still: spine/pelvis line, hands, toes.
- Range: chest a few cm off the floor ↔ arms straight plus the protraction "plus".
- Tempo: 2-1-1-0 = 2 s lowering, 1 s pause above the floor, 1 s push (ending in protraction), 0 s hold.
- Must show: scapulae moving (together at the bottom, spread at the top); straight body line; arrow-shaped elbows (30–45°); chest arriving first.
- Must not show: scapulae held retracted the whole rep (bench style); winging or the upper back sinking between the blades at the top; hips sagging or piking; head pecking; elbows at 90°.
- Clip today: matches the spec (PROT_TOP 0.55 → PROT_BOTTOM −0.6 with smoothstep, elevation −0.2; elbows ~40°; hands 70 cm apart and 16 cm toward the feet; rigid board). The bottom is at the shallow edge: chest 8.5 cm above the mat vs 3–8 cm – could go 1–4 cm deeper.

### cable-crossover — High-to-Low Cable Crossover
- Target: pectoralis major, sternocostal part with its lower fibres emphasised by the downward line; anterior deltoid assisting; joint action: glenohumeral horizontal adduction combined with adduction/extension, from about shoulder height down toward the hips.
- Set-up: two towers 2.5–3.5 m apart, both pulleys on the same hole at 1.8–2.0 m, a D-handle on each; figure centred, ~30 cm in front of the tower line; split stance, front foot 40–50 cm ahead, knees 10–15°; torso leaning ~15° from the hips, neutral spine, sternum lifted.
- Start: (stretch) arms out to the sides in line with the cables, hands at or slightly above shoulder height and in line with or ≤10° behind the chest line; elbows 20–25° (fixed); palms forward and slightly down; wrists neutral; scapulae retracted and depressed; head neutral.
- End: (squeeze) hands meet or cross 5–10 cm, 25–35 cm in front of the body at navel-to-hip height; upper arms 30–45° below horizontal; elbows still 20–25°; palms facing each other or down; scapulae still retracted and depressed, sternum lifted (no protraction, no shoulder rounding).
- Path: each hand on an arc about its shoulder in a plane tilted 30–45° below horizontal (down, forward, in); only the glenohumeral joints move; feet, legs, torso lean, scapulae, elbow angle and wrists fixed.
- Range: start = upper arms at the chest line (≤10° behind); end = hands together in front of the lower belly/hips.
- Tempo: 3-0-1-1 = 3 s return to the stretch (eccentric), no pause (smooth turnaround), 1 s sweep in (concentric), 1 s hold at the squeeze.
- Must show: shoulder blades staying back at the squeeze (sternum up, collarbones wide); fixed elbow bend; the downward diagonal arc finishing at hip height; the torso angle unchanged; no shrug.
- Must not show: shoulders rounding/protracting as the hands meet; elbows bending into a press; hands drifting far behind the body at the stretch; shoulders pulled up toward the ears by the cables; torso rocking or bowing; hands finishing at chest height.
- Clip today: scapula protraction goes −0.45 → +0.05 over the sweep (`body(p)`: mix(-0.45, 0.05, …)), i.e. the blades slide forward at the squeeze; must stay ≈ −0.45 (retracted) for the whole rep. Rest matches (elbows ~25–29°, trunk 15°, hands end at hip height); timing close (eccentric 2.6 s vs 3 s, squeeze 0.8 s vs 1 s, stretch 0.3 s vs 0).

## Back

### pull-up — Pull-Up
- Target: latissimus dorsi (with lower/middle trapezius and rhomboids on the scapula, biceps/brachialis at the elbow); joint action: shoulder adduction + extension in the scapular plane, scapular depression then retraction and downward rotation, elbow flexion.
- Set-up: fixed bar ~2.3–2.4 m (feet ≥10 cm off the floor in the hang); pronated grip, 55–65 cm between the hands (1.2–1.5× shoulder width), thumbs wrapped; legs together slightly in front of the body, knees soft (or knees ~90° with ankles crossed).
- Start: dead hang, 1 s still; elbows 0–5° flexion; shoulders 160–170° elevation in the scapular plane, upper arms ~15–20° out from vertical; scapulae elevated and upwardly rotated (shoulders near the ears), neither retracted nor rounded forward; trunk vertical, hips 0–10° flexion, knees soft, ankles relaxed; head neutral.
- End: chin just over the bar, bar 5–10 cm in front of the throat; elbows beside the lower ribs, under the hands, forearms near vertical from the front; scapulae depressed + retracted + downwardly rotated (shoulders far from the ears); trunk 10–15° behind vertical with slight thoracic extension; head neutral; hip and knee angles unchanged.
- Path: hands fixed on the bar, the body rises ~45–60 cm; the first 3–5 cm come from scapular depression with straight arms, then the elbows sweep down and slightly back in the scapular plane; in the second half the shoulders drift ~10–15 cm behind the bar as the trunk leans back.
- Range: straight elbows with elevated scapulae (bottom) → chin over the bar with depressed, retracted scapulae (top).
- Tempo: 2-1-1-1 = 2 s lowering, 1 s pause in the dead hang, 1 s pull, 1 s hold at the top.
- Must show: shoulders clearly up by the ears in the hang and clearly down at the top; the 3–5 cm rise with straight arms before the elbows bend; elbows ending beside the ribs; chest (not face) toward the bar with the head neutral; still legs.
- Must not show: kipping or leg swing; chin craning; shrugged shoulders at the top; bent elbows at the bottom; a very wide grip.
- Clip today: matches the spec — HANG elev 0.6 / prot 0.1, SET elev −0.25 / prot −0.2 with straight arms (body rises ~3–4 cm), TOP elev −0.85 / prot −0.85; trunk pitch −8° + 5° thoracic extension ≈ 13° lean; legs fixed; grip 58 cm; timing 1.35 s pull / 0.7 s top hold / 2.3 s lowering / 0.85 s hang (top hold a little under the spec's 1 s, harmless).

### seated-cable-row — Seated Cable Row
- Target: latissimus dorsi and upper back (middle trapezius, rhomboids; teres major, posterior deltoid; biceps/brachialis); joint action: shoulder extension with the arm close to the body, scapular retraction + slight depression, elbow flexion.
- Set-up: low-row station, low pulley so the cable runs nearly horizontal to the upper abdomen; V-handle, neutral grip (palms facing); feet hip-width on the plates, knees 20–30° flexion fixed for the set; seat distance such that the stack is lifted with straight arms.
- Start: arms straight along the cable (elbows 0–8°, shoulders ~80–90° flexion); scapulae protracted (slid forward around the ribcage), not elevated; trunk upright or 10–15° forward from the hips with a neutral lumbar and thoracic spine; head in line; 1 s pause.
- End: handle touching the upper abdomen just below the sternum; elbows ~100–110° flexion, just behind the back line of the trunk, upper arms ≤20° abduction; scapulae retracted and slightly depressed (no shrug); trunk vertical (0–5° back at most); chest up; 1 s hold.
- Path: handle on a straight horizontal line at constant height (~25–30 cm above the seat); the hip hinge returns the trunk to vertical in the first ~60 % of the pull and never drives it; the elbows travel straight back along the ribs; on the return the elbows extend first, then the scapulae protract.
- Range: arms straight with protracted scapulae → handle at the upper abdomen with retracted scapulae.
- Tempo: 2-1-1-1 = 2 s return forward, 1 s pause in the stretch, 1 s pull, 1 s hold at the abdomen.
- Must show: the shoulder blades clearly forward at the stretch and clearly back at the finish; the spine staying long while the shoulders reach forward; elbows close to the ribs and ending behind the trunk; torso vertical at the finish.
- Must not show: lumbar or thoracic rounding at the reach; leaning back past vertical or rocking; shrugging; elbows flared with a high pull to the chest; locked knees.
- Clip today: matches the spec — trunk pitch 12° → −3° (finished at p = 0.6), spine flex 2 → −3; scapula protraction 0.75 → −0.9, elevation 0.05 → −0.4; handle path straight at the upper abdomen, ~3 cm off it at the end; knees soft and fixed; finish ~107° elbow flexion, ~19° abduction.

### back-extension-45 — 45° Back Extension
- Target: gluteus maximus and hamstrings (biceps femoris long head, semimembranosus, semitendinosus); joint action: hip extension from ~90° flexion to 0° with a neutral spine; erector spinae isometric (hold the spine, do not move it).
- Set-up: 45° hyperextension bench; thigh pad top edge just below the hip crease, ASIS clear above it; feet flat on the platform, hip width; roller behind the lower calves just above the heels; legs straight; arms crossed on the chest (or a plate on the sternum).
- Start: heels–hips–shoulders–head in one straight line on the 45° slope; hip 0°; knees 0–5°; ankles ~90°; spine neutral (no lumbar arch); neck in line, chin slightly tucked, gaze on the floor; scapulae neutral (not pinched, not shrugged).
- End: hip flexion 80–90° (torso 35–45° below horizontal, pointing diagonally at the floor); spine and neck angles unchanged; head ~30–50 cm above the floor.
- Path: trunk + pelvis rotate as one rigid segment about the hip axis (just above the pad's top edge); the head traces an arc (radius ~75–85 cm). Fixed: feet, knees, thighs on the pad, arms, spine shape, scapulae.
- Range: straight line (hip 0°) → the point where the pelvis stops tipping over the pad (~80–90° hip flexion), before any lumbar flexion; never past the straight line at the top (lumbar extension past neutral ≤ 5°).
- Tempo: 2-1-1-1 = 2 s lowering, 1 s pause at the bottom, ~1 s rise, 1 s hold in the straight line.
- Must show: the pelvis tipping forward over the pad (pad below the hip crease); a spine that keeps one shape top to bottom; the top ending exactly in the straight line; a neutral neck.
- Must not show: lumbar flexion / curling over the pad; arching past the straight line (hyperextension); head lifted to look forward; bent knees; swinging.
- Clip today: matches the spec (hip 0° → 90°, spine flex 0 throughout, neck flex 8°, scapula protraction −0.15 constant, timing 2.0 / 0.8 / 1.15 / 0.85 s).

### conventional-deadlift — Conventional Deadlift
- Target: gluteus maximus, adductor magnus, hamstrings (hip extension) and quadriceps (knee extension, floor to knee); erectors, lats and upper back isometric; joint action: hip and knee extension from a dead stop.
- Set-up: barbell with 45 cm plates on the floor (shaft ~22.5 cm high); heels 20–30 cm apart, toes out 10–15°; bar over the mid-foot, 2–3 cm from the shins; double overhand grip just outside the shins (~50 cm apart).
- Start: shins touching the bar, tilted 10–20° forward, knees pushed slightly out over the toes; knee flexion 60–80°; hip flexion 105–120°; hips above the knees and below the shoulders; torso 30–45° above horizontal; spine neutral and braced; arms straight (elbow 0–5°), vertical from the front, slanting slightly back from the side; shoulder blades directly over the bar, shoulders slightly in front of it; scapulae depressed (lats set), neutral (not retracted, not rounded forward, not shrugged); head in line, gaze ~2 m ahead.
- End: knees 0°, hips 0°, torso vertical, shoulders over hips, ribs over pelvis, no lumbar hyperextension; scapulae neutral, no shrug; arms hanging straight, bar on the mid-thigh (~75–80 cm).
- Path: bar in a vertical line over the mid-foot, touching (≤ 1 cm) the shins then the thighs. Floor→knee: knees extend, shins go vertical, torso angle nearly constant (rises ≤ ~6°), shoulders and hips rise at the same rate. Knee→lockout: hips extend to vertical. Lowering: hips back first with knees nearly straight until the bar passes the knees, then the knees bend. Fixed: feet, grip, straight elbows, spine shape, scapula position.
- Range: plates on the floor → full hip and knee extension.
- Tempo: 2-1-1-0 = 2 s lowering, 1 s dead stop on the floor (breath and brace reset), 1 s pull, 0 s hold at lockout.
- Must show: bar path vertical over the mid-foot and in contact with the legs; back angle unchanged until the bar passes the knees; hips between knees and shoulders at the start with the shoulder blades over the bar; neutral spine throughout; lockout with shoulders over hips and no lean back.
- Must not show: hips rising before the shoulders off the floor; bar drifting forward around the knees; lumbar rounding; elbows bending; lean back, shrug or scapular pinch at lockout; bounce off the floor.
- Clip today: matches the spec in bar path, leg contact, straight arms and lockout. Small gaps: thorax pitch 61° from vertical at the start (= 29° above horizontal, just under the 30–45° range); scapula protraction 0.15 → −0.1 (drift from slightly protracted to slightly retracted; spec holds one neutral position, ≈ 0); timing has a 0.5 s pause at lockout (spec 0) and 0.55 s on the floor (spec 1 s).

### lat-pulldown — Lat Pulldown
- Target: latissimus dorsi (with lower trapezius, rhomboids, teres major; biceps/brachialis); joint action: shoulder adduction + extension, scapular depression then slight retraction and downward rotation, elbow flexion.
- Set-up: seat so the thighs are horizontal and snug under the roller, knees ~90°, feet flat; long straight bar, pronated grip ~60–70 cm between the hands (~1.5× shoulder width), thumbs wrapped; cable vertical above or slightly in front of the head.
- Start: arms straight overhead (elbows 0–8°, shoulders ~170–180°); scapulae elevated and upwardly rotated by the load (shoulders toward the ears); torso 10–20° behind vertical (hips + a little thoracic extension, chest up), held for the set; head neutral, eyes on the bar.
- End: bar at the upper chest / collarbones, 3–5 cm in front of the chest; elbows down beside and just behind the ribs, under the bar, forearms near vertical from the front and the side; scapulae depressed, slightly retracted, downwardly rotated; torso angle unchanged; head neutral.
- Path: first the scapulae depress with straight arms (the bar drops a few cm), then the bar travels a near-vertical line in front of the face to the upper chest while the elbows sweep down and slightly back; hips, legs and torso angle fixed.
- Range: straight arms with elevated scapulae (top) → bar at the collarbones with depressed scapulae (bottom).
- Tempo: 3-0-1-1 = 3 s return (bar up), 0 s pause in the stretch, 1 s pull, 1 s hold at the chest.
- Must show: shoulders visibly elevated at the top and depressed at the bottom; the bar dropping a few cm before the elbows bend; a fixed 10–20° lean (no rocking); the bar passing in front of the face; elbows ending at the sides of the ribs.
- Must not show: leaning back past ~20° or rocking; the bar behind the neck; shrugged shoulders at the bottom; curled wrists; the stack touching down between reps.
- Clip today: matches the spec — pelvis pitch −9° + thoracic −5° ≈ 14° lean held all rep; scapula elevation 0.65 → −0.55 (drop finished by p = 0.32), protraction 0.15 → −0.5; 9 % of the bar travel happens during the scapular drop; the bar ends ~4.5 cm in front of the chest; grip 70 cm. Its 0.45 s stretch pause is longer than the spec's 0 s (harmless).

### barbell-bent-over-row — Barbell Bent-Over Row
- Target: latissimus dorsi and upper back (middle trapezius, rhomboids; posterior deltoid, teres major; biceps/brachialis), erector spinae isometric; joint action: shoulder extension with ~45° abduction (part horizontal abduction), scapular retraction, elbow flexion.
- Set-up: 20 kg barbell from the floor or a rack at mid-thigh; feet hip width, toes ~8° out; pronated grip a little wider than the shoulders (~1.1–1.3×), thumbs wrapped.
- Start: knees 15–25° flexion, shins near vertical, hips pushed back; torso 45–60° from vertical (30–45° above horizontal), spine neutral and braced; head in line, gaze on the floor ~1 m ahead; arms hanging straight (elbows 0–8°), bar just in front of the knees over the mid-foot; scapulae protracted (spread toward the floor), not elevated.
- End: bar touching the upper abdomen just below the sternum; elbows ~90–110° flexion, above the line of the back, ~40–45° out from the sides; scapulae retracted (slightly depressed, never elevated); torso angle, knees and head unchanged; 1 s hold.
- Path: bar on a near-vertical line slanting slightly toward the body, staying over the mid-foot; forearms near vertical through the pull, tilting only as the elbows pass the torso; legs, hips, torso angle and spine shape fixed.
- Range: straight arms with spread scapulae → bar on the upper abdomen with retracted scapulae.
- Tempo: 2-0-1-1 = 2 s lowering, 0 s pause at the bottom, 1 s pull, 1 s hold at the top.
- Must show: a fixed 45–60° torso with a neutral spine; scapulae visibly spreading at the bottom and drawing together at the top; elbows ~45° out ending above the back; the bar touching the upper abdomen over the mid-foot.
- Must not show: the torso rising or dipping (hip heave); lumbar rounding; shrugging toward the neck; the head craned to a mirror; a bar arcing forward off the mid-foot.
- Clip today: matches the spec — pelvis pitch 58° (torso ~35° above horizontal), knees 26°, spine flex −2.5 (braced); scapula protraction 0.55 → −0.9, elevation 0.05 → −0.12; elbows ~40–45° abduction; the bar touches the upper abdomen over the foot. The waived `forearmIncline end` check (forearms ~35° at the touch point) now agrees with the cue text ("the forearms tilt as the elbows pass the torso", the wording proposed in docs/v3-requests/ana.md), so the clip owner can replace the waiver with a start-only check.

### one-arm-dumbbell-row — One-Arm Dumbbell Row
- Target: latissimus dorsi and upper back (middle trapezius, rhomboids; teres major, posterior deltoid; biceps/brachialis); joint action: shoulder extension with the upper arm close to the body (≤15° abduction), scapular protraction → retraction, elbow flexion; the trunk resists rotation.
- Set-up: flat bench ~45 cm; (right arm working) left knee and shin on the pad, left hand flat under or just ahead of the left shoulder, left arm straight; right foot on the floor ~30–40 cm out to the side and back, knee 10–20°; dumbbell in a neutral grip, handle parallel to the bench.
- Start: torso facing the floor, close to horizontal (head end 10–15° higher), spine neutral, head in line, shoulders and hips level; right arm hanging straight (elbow 0–8°), dumbbell 15–25 cm above the floor; right scapula protracted toward the floor (right shoulder a few cm lower than the left) while the chest still faces the floor; 1 s stretch.
- End: right elbow ~100–110° flexion, above the level of the back, upper arm ~20–25° past the line of the torso and within ~15° of the body; dumbbell beside the lower ribs just in front of the hip, under the elbow; right scapula retracted, not elevated; trunk rotation ≤5°; 1 s hold.
- Path: the elbow travels up and back along the ribs (about a fist from them) toward the hip; the forearm stays near vertical, so the dumbbell follows a slight arc up and back; on the return the elbow straightens first, then the scapula protracts.
- Range: straight arm with protracted scapula → elbow just past the torso with retracted scapula.
- Tempo: 2-1-1-1 = 2 s lowering, 1 s pause in the stretch, 1 s pull, 1 s hold at the top.
- Must show: the working shoulder blade sinking toward the floor at the bottom and drawing toward the spine at the top; a level line across both shoulders and both hips; the elbow close to the ribs on an arc toward the hip; a near-vertical forearm.
- Must not show: the trunk twisting open; the elbow flaring out over the bench with a pull to the chest; the shoulder shrugging toward the ear; a rounded back or sagging hips; a bent arm at the bottom.
- Clip today: matches the spec — right scapula protraction 0.6 → −0.85, elevation 0.05 → −0.2; shoulder flexion ~80° (hanging) → −24° (extension), abduction 8° → 15°, elbow 4° → 111°; forearm kept vertical; trunk 12° head-up, fixed, no twist; support arm straight with a 10° soft elbow.

## Shoulders

### cable-lateral-raise-bilateral — Dual Cable Lateral Raise
- Target: lateral (middle) deltoid; joint action: glenohumeral abduction in the scapular plane, loaded most in the lower half (arm adducted, muscle lengthened) by the crossed low cables.
- Set-up: crossover, both pulleys at the lowest hole (~10–20 cm), single D-handles (or wrist cuffs); cables CROSSED in front of the hips (right hand → left tower, left hand → right tower); stand centred on the line between the pulleys, feet hip-width, knees 5–10°, torso upright or ≤10° forward.
- Start: hands in front of the hips, each 5–10 cm across the midline (forearms slightly crossed, the right wrist in front), shoulder abduction 0 to −10°, flexion 15–20°, elbows 15–20°, palms facing the body; scapula NEUTRAL (not retracted, not elevated).
- End: upper arms horizontal (abduction 80–90°) in a plane 25–30° forward of the frontal plane; elbows 15–20°, hands level with the elbows, palms down (neutral rotation); scapula upwardly rotated naturally (~20–30°), no shrug.
- Path: each hand on an arc from in front of the hips out and up to shoulder height in the 25–30° plane; each cable runs from the hand down and across the front of the body to the opposite low pulley; only the shoulders move (plus natural scapular rotation).
- Range: from hands crossed in front of the hips to upper arms parallel to the floor; no higher.
- Tempo: 3-0-1-0 = 3 s lowering, 0 s pause at the bottom, 1 s raise, 0 s hold (a brief touch) at the top.
- Must show: the X of the cables in front of the hips at the bottom; elbows leading, level with the shoulders at the top; the forward plane (top view: a wide V); no shrug; still torso.
- Must not show: same-side cables (no cross); shrugging; "pouring" at the top; arms above shoulder height; torso swing.
- Clip today: matches the spec (crossed routing, pulleys 0.14 m, plane ≈25° forward, elbow 18°, palms down at the top, scapula elevation −0.15 / protraction 0.05 = neutral); the eccentric is 2.4 s against the 3 s in the tempo (minor).

### face-pull — Face Pull
- Target: posterior deltoid (glenohumeral horizontal abduction / extension at ~90° abduction) and posterior rotator cuff (infraspinatus, teres minor: external rotation at the finish); rhomboids / middle trapezius isometric only (they hold the protracted scapula).
- Set-up: single tower, pulley at forehead / eye height standing tall (~0.95 × stature, clearly above the acromion), rope; pronated grip (palms down, knuckles up, thumbs toward the clip), hands just inside the end knobs; stance 1.2–1.5 m from the tower, feet hip-width or split, knees ~10°.
- Start: arms reaching toward the pulley, shoulder flexion 90–100°, abduction 10–15°, elbows 5–10° short of straight; hands 15–20 cm apart at eye height; scapula PROTRACTED (spread forward), not elevated; torso upright (≤10° lean back), pelvis neutral, head neutral.
- End: upper arms ~horizontal (abduction 80–90°), elbows level with the shoulders and IN the frontal plane (line of the torso), not behind it; elbow flexion 90–100°, forearms ~vertical; external rotation 70–90°, fists beside the temples above the elbows, 50–60 cm apart, rope midpoint 5–10 cm in front of the forehead; scapula STILL PROTRACTED, not elevated, not retracted.
- Path: hands straight back along the cable line toward the face, then over the last ~20 cm apart, up and back (external rotation); only the glenohumeral joints and elbows move; scapulae, torso, pelvis, legs, head still.
- Range: from arms long toward the pulley (scapula protracted) to upper arms in the line of the torso with ~90° external rotation; no further (further = retraction).
- Tempo: 2-0-1-1 = 2 s return, 0 s pause at the stretch, 1 s pull, 1 s hold at the finish (scapula still protracted).
- Must show: the gap between the shoulder blades unchanged from start to finish (back view); elbows at shoulder height through the pull; fists above the elbows at the finish; elbows in line with the torso, not behind it (top view); no shrug.
- Must not show: shoulder blades squeezed together at the finish or in the hold; elbows travelling behind the torso; elbows dropping to the sides (row); shrugging; leaning back.
- Clip today: scapula protraction mix(0.55, −0.85) = clearly RETRACTS (≈3.4 cm back) through the pull — must stay ≈ +0.5 for the whole rep (elevation 0.05 → −0.2 is fine); the `clavicleProtraction` expect at `end` (−20…−10 = retraction) must become protraction like the start (≈ +5…+20); the header comment ("shoulder blades squeezed") must change; `shoulderHoriz` end 80–100 and `shoulderRotation` end 80–100 already match; pulley 1.69 m and timing (1.15 / 0.7 / 2.2 / 0.35 s) match; `muscles.primary` lists upper-back (see the lead note).

### cable-reverse-fly — Cable Reverse Fly
- Target: posterior deltoid; joint action: glenohumeral horizontal abduction in the transverse plane at ~90° abduction, scapula held still (rhomboids / middle trapezius isometric).
- Set-up: crossover, both pulleys 8–10 cm above the acromion (same hole), cable ball stops or single D-handles; cables CROSSED (left hand → right tower, right hand → left tower); stand centred 30–45 cm behind the pulley line, feet hip-width, knees ~10°; neutral grip (palms facing, thumbs up).
- Start: arms forward at shoulder height, horizontally adducted 15–20° across the midline (hands crossed, one wrist ~3–5 cm above the other), elbows 10–15° flexed; scapula PROTRACTED (spread forward), not elevated; torso upright, pelvis neutral, head neutral.
- End: a T — shoulder abduction ~90°, upper arms IN the frontal plane (line of the torso), not behind it; elbows still 10–15°; hands at shoulder height ~150–170 cm apart; scapula STILL PROTRACTED, not elevated.
- Path: each hand on a horizontal circular arc (radius = arm length) at constant shoulder height; only the glenohumeral joints move; elbow angle, wrists, scapulae, torso, legs, head fixed.
- Range: from hands crossed ~15–20° past the midline to the T in the frontal plane (≈ 105–110° of horizontal abduction); no further.
- Tempo: 2-0-1-1 = 2 s return to the cross, 0 s pause at the stretch, 1 s opening, 1 s hold in the T.
- Must show: shoulder blades spread and unchanged through the rep (back view); hands at shoulder height along the whole arc; the fixed elbow bend; the cables still taut and coming from in front at the T.
- Must not show: blades squeezing together at the T; hands going behind the torso line; elbows bending (row); hands sinking toward the hips; shrugging.
- Clip today: scapula protraction mix(0.25, −0.35) from p 0.4 = RETRACTS at the T — must stay constant ≈ +0.25…+0.5 for the whole set; THETA1 = 92° (just behind the frontal plane) should be ≈ 88–90° (in line, not behind); the header comment ("shoulder blades retract slightly near the end") must change; elbow 12°, neutral thumbs-up grip, pulley 13 cm above the joint centre, crossed routing and timing (1.2 / 0.45 / 2.3 / 0.3 s) match.

### standing-overhead-press — Barbell Overhead Press
- Target: anterior deltoid (shoulder flexion / elevation) and triceps (elbow extension), with the lateral deltoid, clavicular pectoralis and the scapular upward rotators (upper / lower trapezius, serratus anterior).
- Set-up: barbell in a rack just below collarbone height; grip ~1.1–1.2 × shoulder width, bar low in the palm over the forearm bones, thumbs wrapped; feet hip-width, knees and hips locked, glutes tight, ribs down.
- Start: bar on the front delts / upper chest at collarbone level; forearms vertical from the front and the side, elbows slightly in front of the bar; shoulder flexion 15–25°, elbow flexion 150–160°, wrists ~30° extended; scapula neutral (not pinned back and down); whole body ≤5° back from the ankles, lumbar spine neutral; head neutral.
- End: elbows 0°, shoulder flexion 170–180°, upper arms beside the ears; bar over the shoulder joints, the back of the head and the mid-foot; scapula upwardly rotated (~50° at full elevation) and slightly elevated (~2 cm); torso vertical, ribs down; head through the arms.
- Path: bar in a vertical line over the mid-foot; head translates ~5 cm back (chin tuck) while the bar passes chin to forehead, then forward under the bar; feet, knees, hips, grip fixed.
- Range: collarbones to full lockout.
- Tempo: 2-0-1-1 = 2 s lowering, 0 s pause on the chest (no bounce), 1 s press, 1 s lockout hold.
- Must show: vertical forearms at the bottom; chin tuck then head through; the bar's vertical line over the mid-foot; the shoulders rising slightly at lockout (reach up); no lumbar arch.
- Must not show: the bar looping forward around the face; lower-back hyperextension or more than 5° of lean; blades held back and down at lockout; a knee dip.
- Clip today: matches the spec (vertical path over the mid-foot, chin tuck, lean −5° → 0°, scapula elevation 0.55 at lockout ≈ 2.75 cm plus the rig's rhythm, protraction ≈ 0 at the top); the lockout hold is 0.45 s against 1 s in the tempo (minor).

### seated-dumbbell-shoulder-press — Seated Dumbbell Shoulder Press
- Target: anterior deltoid (shoulder elevation in the scapular plane) and triceps, with the lateral deltoid and clavicular pectoralis; the scapular upward rotators at the top.
- Set-up: adjustable bench, backrest 75–90° (clip 85°), flat seat; glutes in the corner, upper back and head on the pad, ribs down; feet flat, wider than the hips, knees ~90°; dumbbells kicked up from the thighs.
- Start: upper arms just below horizontal (abduction 60–80°), 20–30° forward of the shoulder line (scapular plane); elbows 100–120°, forearms vertical from the front and the side; dumbbells at about ear height, ~10 cm outside the shoulders, palms forward (or slightly in); scapula set, not pinned (shoulders down and relaxed).
- End: elbows 0–10°, abduction 160–170°, upper arms beside the ears; dumbbells over the shoulder joints, 5–15 cm apart; scapula upwardly rotated and slightly elevated (~1–2 cm), NOT held retracted / depressed, not jammed to the ears.
- Path: a slight arc up and in — mostly vertical first, converging near lockout; torso, hips, legs and head on the bench fixed.
- Range: dumbbells at ear height (upper arms just below parallel, forearms vertical) to soft lockout.
- Tempo: 3-0-1-0 = 3 s lowering, 0 s pause at the bottom (no bounce), 1 s press, 0 s hold at the top.
- Must show: vertical forearms and the forward elbow plane at the bottom; the shoulders rising slightly as the arms reach lockout; upper back, glutes and head on the pad.
- Must not show: chest lifting off the pad / lumbar arch; elbows flared in the frontal plane; dumbbells drifting in front of the face; blades pinned back and down at lockout; clanging the dumbbells.
- Clip today: the scapula is fixed at elevation −0.15 / protraction −0.3 (bench-style depressed and retracted) for the whole rep — at lockout it should go to elevation ≈ +0.3 and protraction ≈ 0 (the rig's automatic rhythm adds only ~2.8 cm of rise); bottom geometry (abduction 62°, 25° forward, forearms vertical), the 85° bench and the top (elbow 8°) match; the eccentric is 2.4 s against 3 s in the tempo (minor).

### dumbbell-lateral-raise — Dumbbell Lateral Raise
- Target: lateral (middle) deltoid; joint action: glenohumeral abduction in the scapular plane.
- Set-up: two dumbbells; feet hip-width, knees ~5–10°, hip hinge ~10° forward with a neutral spine; neutral grip at the start (palms facing the thighs).
- Start: arms hanging beside / just in front of the thighs (~10–15° flexion, ~15° abduction so the dumbbells clear the thighs), elbows 15°; scapula NEUTRAL (not retracted, not elevated); head neutral.
- End: upper arms horizontal (abduction 80–90°) in a plane 20–30° forward of the frontal plane; elbows 15°, level with the shoulders; hands level with or just below the elbows; humeral rotation neutral, palms down, dumbbell level (front and back ends at the same height); scapula upwardly rotated naturally (~20–30°), not elevated, not retracted.
- Path: hands on an arc up and out in the scapular plane, elbows leading; shoulders move (abduction) with natural scapular upward rotation; legs, torso, head, elbow angle, wrists fixed.
- Range: from hands beside the thighs (not resting) to upper arms parallel to the floor; no higher.
- Tempo: 2-0-1-1 = 2 s lowering, 0 s pause at the bottom, 1 s raise, 1 s hold at shoulder height.
- Must show: elbows leading and level with the shoulders at the top; the 20–30° forward plane (top view: a wide V); dumbbells level, palms down; ear-to-shoulder gap unchanged (no shrug); still torso.
- Must not show: shrugging; thumbs / front end tipping down ("pouring"); hands above the elbows; arms above shoulder height; elbows bending more during the rep; torso swinging or leaning back.
- Clip today: matches the spec (plane 30°, elbow 15°, lean 10°, top at upper arm horizontal, neutral scapula: elevation −0.2 → −0.05, protraction ±0.05; timing 1.05 / 0.9 / 2.1 s). ROT_TOP = −6° internal rotation at the top is acceptable but should not grow — check that the dumbbell's front end is not lower than the back.

## Arms

### rope-triceps-pushdown — Rope Triceps Pushdown
- Target: triceps brachii, all three heads (the long head works at a short length with the arm at the side); joint action: elbow extension with the shoulder held still.
- Set-up: pulley at the top setting (~200–220 cm), rope; facing the tower, toes 40–60 cm from it, feet hip-width, knees 10–15°; hip hinge 10–15°; neutral grip just above the rope's end stops.
- Start: (top) upper arms vertical in world space beside the ribs (shoulder flexion ≈ the trunk lean, abduction ~5°, not flared); elbows 90–100° (forearms at or just above horizontal); wrists neutral; hands at lower-chest height, 10–15 cm apart, ~30 cm in front of the body; spine neutral, abs braced; scapulae neutral, slightly depressed and set back; head neutral; stack lifted.
- End: (bottom) elbows 0° (full lockout); forearms vertical; hands beside the front of the thighs ~30 cm apart, forearms pronated 30–45°, wrists straight; upper arms, scapulae and trunk unchanged.
- Path: hands on a downward arc (radius = forearm length, 30–35 cm) around fixed elbows, spreading outward over the last ~20°; only the elbows (plus slight forearm pronation) move.
- Range: from 90–100° of elbow flexion to full extension.
- Tempo: 2-0-1-1 = 2 s rise (eccentric), no pause at the top, 1 s push (concentric), 1 s hold at lockout.
- Must show: elbows staying at the sides of the ribs on the rise (no forward drift); upper arms vertical; the rope spreading beside the thighs with straight wrists; full lockout; a constant small trunk lean.
- Must not show: elbows drifting forward and back (shoulder extension); elbows flaring out (adduction joins in); leaning or rounding over the rope; hands rising to the face; bent wrists; partial reps.
- Clip today: matches the spec (elbows 100° → ~1°, upper arms vertical, trunk ~10°, scapula elevation −0.3 / protraction −0.15 fixed); only the lockout hold is 0.45 s vs 1 s.

### overhead-cable-triceps-extension — Overhead Cable Triceps Extension
- Target: triceps brachii, long head emphasised (lengthened by ~160–170° of shoulder flexion); joint action: elbow extension with the shoulder held in full flexion.
- Set-up: single tower, pulley at the lifter's chest height when standing tall (~120–130 cm for a 178 cm lifter), rope; back to the tower, rear foot ~60 cm in front of it; staggered stance, front foot 60–70 cm ahead, front knee 20–30°, rear knee ~10°, rear heel free; trunk ~30° forward from the hips.
- Start: (stretch) shoulder flexion 160–170° relative to the trunk (upper arms 40–50° above horizontal in world space), elbows pointing forward, shoulder-width, not flared; elbows 130–140°, hands behind the head at the base of the skull; neutral grip, wrists neutral; spine neutral, abs braced, ribs down (no lumbar arch); scapulae upwardly rotated and slightly elevated; head neutral; cable running back and down from the hands, clear of the neck; stack lifted.
- End: (lockout) elbows 0°, forearms in line with the upper arms, hands forward of and above the head, rope ends 15–25 cm apart; upper arms, scapulae and trunk unchanged; cable passing just above and behind the head.
- Path: hands on an arc (radius = forearm length, 30–35 cm) around fixed elbows, forward and up; only the elbows move.
- Range: from 130–140° of elbow flexion (hands at the base of the skull) to full extension.
- Tempo: 3-1-1-0 = 3 s return into the stretch (eccentric), 1 s pause there, 1 s extension (concentric), no timed hold at lockout (a brief ~0.5 s squeeze).
- Must show: upper arms fixed beside the ears; elbows forward and in; ribs down with a steady 30° lean; hands reaching the base of the skull; at the stretch the cable leaves the hands back and down, visibly crossing the forearms rather than running along them.
- Must not show: elbows flaring; upper arms dropping (pullover); lumbar arch / rib flare; a shallow stretch with the hands still above the head; the cable running along the forearms at the bottom.
- Clip today: pulley at 1.80 m (head height) → must move to ~1.20–1.30 m (chest), with the cable rest length reset so the stack stays lifted. On the clip's own pose the cable's moment arm about the elbow (negative = resists extension) from 1.80 m is −0.33 m at 45°, −0.11 m at 110°, 0 at ~124° and +0.09 m at 135° (assists extension), so the clip's deepest stretch is unloaded; from 1.30 m it is −0.31 m at 90°, −0.14 m at 125°, −0.07 m at 135°; from 1.10 m −0.13 m at 135°; for pulleys ≥1.10 m the cable stays ≥0.15 m from the head centre. Body matches (LEAN 30°, shoulder flexion ~168°, elbows 140° → ~6°, scapula elevation +0.3); timing short (eccentric 2.2 s vs 3 s, stretch pause 0.45 s vs 1 s).

### seated-dumbbell-curl — 65° Incline Dumbbell Curl
- Target: biceps brachii, long head lengthened at the shoulder; brachialis and brachioradialis assist; joint action: elbow flexion with full forearm supination, shoulder held in ~25° extension.
- Set-up: adjustable bench, seat at its lowest (flat), backrest 65° from the floor (25° back from vertical); one dumbbell per hand, handle left-right.
- Start: trunk reclined 25°, hips deep in the seat crease; upper back, both scapulae and back of the head on the pad; scapulae lightly retracted and depressed, flat on the pad, fixed; upper arms vertical (world) = shoulder extension ~25° relative to the trunk, abduction 5–10° to clear the seat; elbows 0–5°; forearms fully supinated (palms forward); wrists neutral; knees ~90°, feet flat hip-width; head neutral on the pad.
- End: elbows 135–145° flexion; upper arms still vertical (forward drift ≤ 5–10°); forearms pointing up-forward, 35–45° short of vertical; palms facing the shoulders, little-finger side slightly higher than the thumb side; wrists neutral (≤ 5° flexion); trunk, scapulae, head unchanged on the pad.
- Path: each dumbbell arcs forward and up around the elbow in the sagittal plane (radius 30–35 cm); supination increases slightly toward the top; only the elbows (and forearm rotation) move.
- Range: straight elbows with the upper arm behind the trunk line → full elbow flexion (135–145°) before the elbows move forward.
- Tempo: 3-0-1-1 = 3 s lowering, 0 s at the bottom, 1 s curl, 1 s hold at the top.
- Must show: the upper arm hanging vertical and visibly behind the reclined trunk line; scapulae and head staying on the pad; palms turning to face the shoulders at the top; forearms stopping short of vertical; full extension at the bottom.
- Must not show: shoulders rolling forward off the pad; head lifting; elbows swinging forward; palms drifting to a thumbs-up grip; wrists curling at the top; a deep 45° backrest.
- Clip today: matches the spec (backrest 65°, trunk ~25°, upper arms vertical, ≤ 7° drift, elbow 6° → 136°, pronation −78 → −84 = supinated, scapula protraction −0.4 / elevation −0.25 = back and down on the pad); lowering 2.6 s vs 3 s; wrist flexion ramps to 6° at the top (spec: ≤ 5°).

### seated-hammer-curl — 65° Incline Hammer Curl
- Target: the three elbow flexors – brachialis, brachioradialis and biceps brachii (smaller biceps share than with palms up); joint action: elbow flexion with the forearm held in neutral (mid-position), shoulder held in ~25° extension.
- Set-up: adjustable bench, seat at its lowest (flat), backrest 65° from the floor (25° back from vertical); one dumbbell per hand, handle front-to-back.
- Start: trunk reclined 25°, hips deep in the seat crease; upper back, both scapulae and back of the head on the pad; scapulae lightly retracted and depressed, flat on the pad, fixed; upper arms vertical (world), ~25° behind the trunk line, abduction 5–10°; elbows 0–5°; forearms neutral (palms facing the body, thumbs forward); wrists neutral; knees ~90°, feet flat hip-width; head neutral on the pad.
- End: elbows 130–145° flexion; upper arms still vertical (drift ≤ 5–10°); forearms 35–50° short of vertical; dumbbell heads in front of the shoulders, thumbs up and slightly back; forearm rotation unchanged (neutral); wrists neutral, handle at a right angle to the forearm.
- Path: each dumbbell arcs forward and up around the elbow in the sagittal plane (radius 30–35 cm); no forearm rotation; only the elbows move.
- Range: straight elbows with the upper arm behind the trunk line → full elbow flexion (130–145°) before the elbows move forward.
- Tempo: 3-0-1-1 = 3 s lowering, 0 s at the bottom, 1 s curl, 1 s hold at the top.
- Must show: the neutral grip held the whole rep (handles front-to-back); scapulae and head on the pad; upper arms vertical behind the trunk line; the handle staying perpendicular to the forearm; full extension at the bottom.
- Must not show: palms turning up mid-rep; the dumbbell tipping (wrist deviation); elbows swinging forward; shoulders rolling off the pad or torso rocking; a deep 45° backrest.
- Clip today: matches the spec (shared builder: backrest 65°, upper arms vertical, ≤ 7° drift, elbow 6° → 132°, pronation 2 = neutral throughout, scapula protraction −0.4 / elevation −0.25); lowering 2.6 s vs 3 s; wrist flexion ramps to 6° at the top (spec: ≤ 5°).

### preacher-curl-machine — Machine Preacher Curl
- Target: biceps brachii and brachialis (brachioradialis assists); joint action: elbow flexion with the forearms supinated, shoulder fixed in ~40–50° flexion on the pad.
- Set-up: selectorised preacher machine, arm pad sloping ~45°; seat height so the armpits sit on the pad's top edge; elbow joint axes coaxial with the lever pivot at the pad's lower end; underhand grip, hands ~35–45 cm apart (shoulder width); start-position stop (if any) set so the plates are still lifted at the bottom.
- Start: seated tall, chest lightly on the pad, backs of the upper arms flat on it (shoulder flexion 40–50°); shoulders down – scapulae neutral to slightly depressed, never elevated, not rolled forward over the pad; elbows 5–10° flexion (~170–175° included, not locked), plates off the stack; wrists neutral; knees ~90°, feet flat; head neutral.
- End: elbows 125–135° flexion, forearms about vertical, hands ~15–20 cm in front of the face at chin / upper-chest height; upper arms and elbows still on the pad; shoulders unchanged (no shrug, no roll forward); wrists neutral.
- Path: the handle travels on the lever's circle around the pivot (coaxial with the elbows, radius = forearm length), up and toward the face; only the elbows move.
- Range: 5–10° short of lockout → forearms about vertical.
- Tempo: 3-1-1-1 = 3 s lowering (slowing near the bottom), 1 s pause at the bottom with the plates lifted, 1 s curl, 1 s hold at the top.
- Must show: elbows on the pivot line; the backs of the arms never leaving the pad; the near-straight (but not locked) bottom with a visible pause; forearms stopping about vertical; shoulders staying down.
- Must not show: elbows lifting off the pad; shrugging or leaning back; shoulders rolling forward over the pad; a hard lockout or the stack landing at the bottom; half reps at the top; wrists curling.
- Clip today: bottom elbow is LEVER_START = 17° and the `expect` asks 15–20° short of lockout – the spec is now 5–10° (≈ 8°), so LEVER_START and the expect range need to change; top LEVER_END = 125° (forearms about vertical) matches; no scapula parameters (default neutral) – fine if the shoulders never elevate; timing 1.05 s curl, 0.9 s top hold, 2.6 s lowering, 0.6 s bottom pause vs 3-1-1-1.

### barbell-curl — Barbell Curl
- Target: biceps brachii (both heads), with brachialis and brachioradialis; joint action: elbow flexion with the forearms held fully supinated by the bar.
- Set-up: straight bar (fixed curl bar ~1.2 m or Olympic bar), underhand grip, hands 40–45 cm apart (shoulder width), thumbs wrapped; standing, feet hip-width.
- Start: shoulders 5–10° flexion (upper arms almost vertical beside the torso, just forward enough for the bar to rest on the front of the thighs), elbows 0–5°, forearms fully supinated, wrists neutral; hips 0°, knees 0–5° (soft); spine neutral, ribs stacked over the pelvis; head neutral; scapulae lightly retracted and depressed, fixed.
- End: elbows 135–145° flexion; upper arms ≤ 20° from vertical (drift ≤ ~8–10° beyond the start, elbows ≤ 5 cm forward); forearms still ~20–30° short of vertical, bar ~5–10 cm in front of the upper chest just under the chin; wrists neutral (≤ 5° flexion); torso, hips, scapulae unchanged (no shrug, no shoulders rolling forward).
- Path: the bar arcs forward and up around the elbows in the sagittal plane (radius = forearm length ≈ 30 cm); only the elbows move; legs, pelvis, torso, scapulae and (almost) the upper arms stay still.
- Range: straight elbows (0–5°) with the bar on the thighs → full elbow flexion (135–145°), stopping before the elbows travel forward.
- Tempo: 3-0-1-1 = 3 s lowering, 0 s at the bottom, 1 s curl, 1 s hold at the top.
- Must show: upper arms staying beside the torso; the bar drawing an arc, not a vertical line; full elbow extension with the bar touching the thighs; a vertical, motionless torso; shoulders level (not rising) at the top.
- Must not show: leaning back / hip drive; elbows swinging forward; shrugging or shoulders rolling forward at the top; wrists curling at the top; half reps; a bounce off the thighs.
- Clip today: matches the spec (elbow 5° → 138°, upper arms pinned until the forearm passes horizontal then +8°, scapula protraction −0.3 / elevation −0.25 = lightly back and down, wrist flexion ≤ 5°, torso fixed); timing 1.1 s curl, 0.8 s top hold, 2.6 s lowering, 0.15 s at the bottom – lowering slightly shorter than 3 s.

### lying-ez-bar-skull-crusher — EZ-Bar Skull Crusher
- Target: triceps brachii (long head moderately lengthened by ~100–110° of shoulder flexion); joint action: elbow extension with the shoulder held flexed.
- Set-up: flat bench 42–45 cm high; EZ bar, overhand on the inner bends, hands 15–25 cm apart, thumbs wrapped; supine, head supported near the end of the pad, feet flat, knees ~90°.
- Start: (top) upper arms tilted 10–20° from vertical toward the head (shoulder flexion 100–110°), elbows about shoulder-width pointing at the ceiling; elbows 0–10° (just short of a hard lockout); bar over the forehead/eyes, ~60 cm above the face; wrists straight; scapulae lightly retracted and depressed on the bench; spine neutral, buttocks and upper back on the bench; head on the pad.
- End: (bottom) elbows 110–130°, forearms slightly below horizontal, bar 3–5 cm above and slightly behind the hairline; upper arms, elbow width, scapulae and wrists unchanged.
- Path: bar on an arc (radius ≈ forearm length, ~30 cm) around fixed elbows toward the top of the forehead; only the elbows move.
- Range: from just short of lockout to a few cm from the head (110–130° at the elbow).
- Tempo: 3-0-1-0 = 3 s lowering (eccentric), smooth turnaround, 1 s extension (concentric), no hold.
- Must show: the upper arms' backward tilt staying constant; elbows pointing up at shoulder width; the bar stopping short of the head; no snap at lockout; scapulae flat on the bench.
- Must not show: upper arms swinging (pullover or press); vertical upper arms at the top; elbows flaring; the bar dropping fast or touching the head; wrists bent back.
- Clip today: matches the spec (UA_TILT 14°, START 6°, bottom ~120°, elbows ~29 cm apart, scapula elevation −0.3 / protraction −0.4); only the timing differs: lowering 2.4 s vs 3 s, a 0.3 s bottom pause and a 0.5 s top pause vs none.

## Legs

### leg-press — 45° Leg Press
- Target: quadriceps (vasti) and gluteus maximus + adductor magnus; joint action: knee extension and hip extension (closed chain).
- Set-up: plate-loaded 45° sled; backrest 35–45° from the floor (more recline = more hip room); feet flat in the middle of the platform, heels 25–35 cm apart, toes out 10–30°; hands on the side handles.
- Start: knees ~10° short of full extension, hip flexion ~75–85°, ankles ~0–10° dorsiflexion; tailbone, lower back, upper back and head on the pads; spine neutral; scapulae resting on the pad (not a target).
- End: knee flexion ~90–100°, hip flexion ~115–125° (just before the pelvis would roll off the pad), ankle dorsiflexion ~15–25° with the heels flat; knees over the 2nd–3rd toes; tailbone and lower back still on the pad.
- Path: the sled runs straight along the 45° rails; hips, knees and ankles bend together; the feet never move on the platform; the knees track the toes (slightly outward).
- Range: knees ~10° short of lockout to ~90–100° of knee flexion or the pelvis limit, whichever comes first.
- Tempo: 3-1-1-0 = 3 s lowering, 1 s pause at the bottom, 1 s pressing, 0 s at the top.
- Must show: pelvis and lower back fixed on the pad at the bottom; knees over the toes; heels flat; soft knees at the top.
- Must not show: the pelvis rolling off the pad (lumbar flexion) at the bottom; knees caving in; heels lifting; locked or snapped knees; hands on the knees.
- Clip today: backrest 35° from the floor, feet mid-plate, heels ~30 cm apart, toes out 25°, top 12° short of lockout – matches. Differences: bottom knee flexion 87° (spec 90–100°) while hip flexion peaks at 127.7° (spec ≤ ~125°, the pelvis limit) – both already flagged in docs/v3-research/clip-audit.md; bottom pause 0.7 s vs 1 s; descent 2.6 s vs 3 s.

### leg-press-calf-raise — Leg Press Calf Raise
- Target: gastrocnemius (both heads) and soleus; joint action: ankle plantar flexion with the knee straight (keeps the two-joint gastrocnemius long).
- Set-up: 45° leg-press sled, backrest ~45° from the floor (the lower back stays on the pad with straight legs); balls of the feet (metatarsal heads) on the LOWER edge of the platform, heels free below it; feet hip-width (~20–25 cm), toes straight up the rails; safety handles released only once the knees are straight; safety stops just below the working range if available.
- Start: stretch position – ankles ~20–25° dorsiflexed past neutral, heels below the edge; knees straight but not forced back (~5–10° flexion), hips ~70–80° flexion; pelvis, back and head on the pads; hands on the handles.
- End: ankles plantarflexed to end range (~30–40°), up on the balls of the feet; knee and hip angles unchanged; the heels rising in a straight line (no outward roll).
- Path: only the ankles move; the forefoot pushes the platform ~8–12 cm along the rails; pressure under the 1st–2nd metatarsal heads.
- Range: full dorsiflexion (end range, ~20–25°) to full plantar flexion.
- Tempo: 2-2-1-1 = 2 s lowering, 2 s pause in the stretch, 1 s lifting, 1 s hold at the top.
- Must show: the ball of the foot (not just the toes) on the edge; a deep stretch with the heels well below the edge and a visible pause; knees fixed and straight; a full rise.
- Must not show: bouncing out of the stretch; knees bending and straightening; only the toes on the edge; ankles rolling out at the top; short top-half reps.
- Clip today: backrest 45°, feet hip-width (22 cm), toes straight, knees fixed at 10°, top 32° of plantar flexion, 1 s squeeze – matches. Differences: the stretch is only 16° of dorsiflexion (spec 20–25°; Kassiano 2023 trained to 25°); stretch pause 1.5 s vs 2 s.

### leg-extension — Leg Extension
- Target: quadriceps, all four heads (the rectus femoris is the two-joint head: it also flexes the hip); joint action: knee extension (open chain).
- Set-up: selectorized machine; backrest fore/aft so the knee joint axis faces the lever pivot and the backs of the knees touch the seat edge; backrest reclined 10–30° if adjustable (hip flexion ~60–80°); shin roller on the lower shin 3–5 cm above the ankle; start stop at ~90–100° of knee flexion with the stack off its rest; hands on the side handles.
- Start: knees flexed ~90–100°, shins slightly back under the seat; ankles ~90° (toes up), feet not rotated; pelvis down in the seat, trunk against the backrest; head neutral.
- End: knees fully extended (0°), lower legs about horizontal; pelvis, trunk and thighs unchanged; ankles still ~90°.
- Path: the lower legs rotate about the knee axis on an arc (radius = shin length); the roller stays on the same spot of the shin; only the knees move, both legs together.
- Range: ~90–100° of knee flexion to 0°.
- Tempo: 3-0-1-1 = 3 s lowering, 0 s at the bottom (no touch-down), 1 s extending, 1 s hold at full extension.
- Must show: knee axis on the pivot; full extension with a 1 s hold; slow lowering to at least 90°; back and hips staying on the pad.
- Must not show: hips lifting or the trunk folding forward on the hard reps; pointed toes / the pad sliding; partial reps stopping at ~45°; the stack resting between reps; kicking.
- Clip today: recline 15° (hip ~75°, inside the upright default of decision 29), knee 95° → 3°, 1 s squeeze, ankles 6° → 14° dorsiflexed (toes up) – matches the spec. Only difference: lowering 2.6 s vs 3 s.

### seated-leg-curl — Seated Leg Curl
- Target: hamstrings (semitendinosus, semimembranosus, biceps femoris long head = two-joint; short head = one-joint); joint action: knee flexion with the hip held flexed ~90° or more (two-joint hamstrings at long length).
- Set-up: selectorized seated leg-curl machine; backrest upright (no recline), moved fore-aft until the knee joint (lateral femoral epicondyle) sits on the lever pivot; lower roller on the Achilles tendon just above the heels; thigh pad clamped just above the kneecaps, no gap; thighs parallel, hip-width; hands on the side handles.
- Start: hip ~90° flexion (trunk on the backrest) or ~105–110° (variant: trunk hinged 15–20° forward from the hips, lumbar spine neutral, pelvis tipping with the trunk); knee 0–10° flexion (straight or nearly), plates just off the stack; ankle fixed ~90°; pelvis at the back of the seat, neutral; head in line with the trunk; shoulders relaxed, scapulae neutral, hands lightly on the handles.
- End: knee 110–120° flexion (heels under the front edge of the seat); hip, pelvis, trunk, ankle unchanged; thighs still pinned under the pad.
- Path: heels sweep an arc (radius ≈ 35–40 cm) down and back about the knee/pivot axis in the sagittal plane; only the shanks and the lever move.
- Range: knee 0–10° → 110–120° flexion.
- Tempo: 3-0-1-1 = 3 s return (lowering), 0 s pause at the straight-knee bottom, 1 s curl (lifting), 1 s hold at full bend.
- Must show: knee joint exactly on the lever pivot (roller does not slide on the shin); thighs pinned under the pad; constant hip angle (no sliding forward, no recline); knees straight or nearly at the bottom with the stack still off; heels under the seat edge at the top.
- Must not show: buttocks sliding forward or trunk leaning back / pulling on the handles; a forward lean made by rounding the lower back; thighs lifting off the seat; plates resting between reps; ankle angle changing mid-set.
- Clip today: upright backrest (recline 0, hip ~90°), end 113° flexion, ankle ~neutral (2→6°), 1.1 s curl, 0.9 s squeeze, 2.6 s return — matches, except the start: LEVER_START 15 (knee 165° included) is short of the spec's 0–10° flexion at the bottom; set ~5–8° so the stretch end shows straight knees.

### lying-leg-curl — Lying Leg Curl
- Target: hamstrings (semitendinosus, semimembranosus, biceps femoris long and short heads); joint action: knee flexion with the hip nearly extended (the angled bench sets ~15–20° hip flexion).
- Set-up: prone leg-curl machine with an angled (hips-high) bench; kneecaps just past the end of the thigh pad, knee joints on the lever axle; roller on the Achilles tendon just above the heels; legs hip-width; hands on the front handles.
- Start: hip ~15–20° flexion (bench angle), front of the hip bones pressed into the pad; knee 0–10° flexion (straight or nearly), plates just off the stack; ankle fixed (gently plantarflexed ~10°, or neutral); chest and trunk on the pad, lumbar neutral; head resting, neck neutral; arms holding the handles, scapulae neutral.
- End: knee 110–120° flexion (shins past vertical, heels ~15–25 cm from the glutes); hip angle, pelvis, trunk and ankle unchanged.
- Path: heels arc up and toward the glutes about the knee/axle axis in the sagittal plane (radius ≈ 35–40 cm); only the shanks and the lever move.
- Range: knee 0–10° → 110–120° flexion.
- Tempo: 3-0-1-1 = 3 s lowering, 0 s at the bottom, 1 s curl, 1 s hold at the top.
- Must show: knees on the axle with the kneecaps free of the pad; front of the pelvis staying on the pad through the top of the curl; shins past vertical at the top; straight knees with the stack still off at the bottom.
- Must not show: buttocks rising / hip flexing and lower back arching near the top; kicking the weight up and dropping it; kneecaps on the pad; stopping at 90°; ankle angle switching.
- Clip today: hip 15° constant, start 6° (174° included), end 118°, 1.1 s curl, 0.9 s squeeze, 2.6 s lowering, hips on the pad — matches the spec. Minor: ankleFlex goes −8 → −14° during the rep; the cue says the ankle stays at one angle, so a constant value (~−10°) would match better.

### hip-abduction-machine — Seated Hip Abduction
- Target: gluteus medius and minimus, upper gluteus maximus (TFL as a synergist); joint action: hip abduction with the hip flexed ~90° (thighs swing apart in the horizontal plane).
- Set-up: seated abduction machine; pads on the outside of the knees / lower thighs; range selector so the knees start ~10 cm apart with the stack off its rest; footrests at the height where the shins are vertical; hands on the side handles; backrest ~10–15° recline (counts as upright).
- Start: hip ~90° flexion (back on the pad) — variant: trunk leaned forward from the hips 30–45° (hip up to ~135°), lumbar neutral, fixed for the set; hip abduction ~0–5° per side; knee ~90°; ankle neutral, feet on the footrests; pelvis deep in the seat, neutral; head neutral; shoulders relaxed, scapulae neutral, arms holding the handles.
- End: hip abduction ~35–45° per side (knees ~60–80 cm apart), stopping before the pelvis tilts or lifts; hip flexion, knees, pelvis and trunk unchanged.
- Path: knees on horizontal arcs (radius ≈ thigh length, 40–45 cm) about vertical axes through the hip joints; shins and feet travel with the thighs; trunk and pelvis still.
- Range: ~0–5° → 35–45° abduction per side.
- Tempo: 2-0-1-1 = 2 s return (in), 0 s at the start, 1 s out, 1 s hold at the widest point.
- Must show: pelvis fixed on the seat through the end range; the same torso angle every rep; a visible 1 s hold at the widest point; the return stopping just before the stack.
- Must not show: torso rocking or throwing forward; buttocks lifting or pelvis tilting at the end; legs snapping shut; a lean made by rounding the lower back.
- Clip today: upright, 12° recline, spread 2° → 40°, 1 s out, 1 s hold, 2.2 s return — matches the upright spec. The forward-lean variant isn't shown (fine; it is an option). Scapula −0.2 protraction/elevation is incidental.

### hip-adduction-machine — Seated Hip Adduction
- Target: adductor longus, brevis and magnus, pectineus, gracilis; joint action: hip adduction with the hip flexed ~90°.
- Set-up: seated adduction machine; pads on the inside of the knees / lower thighs; range selector at a stretch the lifter controls (~35–45° per side, not a maximal split); footrests at the height where the shins are vertical; hands on the side handles; backrest ~10–15° recline.
- Start: hip ~90° flexion and ~35–45° abduction per side; knee ~90°; ankle neutral, feet on the footrests; buttocks at the back of the seat, sacrum and lower back on the backrest; spine neutral; head neutral; shoulders relaxed, scapulae neutral, arms holding the handles.
- End: hip abduction ~0–5° per side (pads nearly touching); everything else unchanged.
- Path: knees on horizontal arcs (radius ≈ 40–45 cm) about vertical axes through the hip joints; shins and feet travel with the thighs; trunk and pelvis still.
- Range: ~35–45° → 0–5° abduction per side.
- Tempo: 3-1-1-1 = 3 s opening, 1 s pause in the stretch, 1 s closing, 1 s squeeze.
- Must show: a slow, even opening; a still 1 s pause at the stretch with the stack not touching; lower back staying on the pad at the wide end; pads nearly meeting at the end.
- Must not show: legs flung open or bouncing out of the stretch; hips sliding forward or the lower back peeling off the pad; torso rocking.
- Clip today: spread 40° → 5°, 1 s in, 1 s squeeze, 2.6 s opening, 0.8 s stretch pause, upright 12° recline — matches the spec.

### barbell-back-squat — Barbell Back Squat
- Target: quadriceps (vasti) and gluteus maximus + adductor magnus; joint action: knee extension and hip extension (closed chain); spinal erectors and abdominals hold the spine isometrically.
- Set-up: power rack, J-hooks at armpit height, safety pins 3–5 cm below the bar at the bottom; high bar on the upper traps just below C7, centred; grip just outside the shoulders, wrists straight; heels shoulder width, toes out 15–30° (clip 22°).
- Start: standing; knees 0–5°, hips 0–5°, torso ~5–10° forward so the bar is over the mid-foot; spine neutral and braced; head in line, gaze ~1.5 m ahead on the floor; scapulae retracted (pinched, a shelf for the bar), not elevated; elbows down and slightly back under the bar.
- End: bottom at parallel or slightly below – hip crease level with or just below the top of the kneecap; knee flexion ~115–125°, hip flexion ~100–120°, shins ~30–35° forward, torso ~35–45° from vertical; knees over the 2nd–3rd toes and ahead of the toes; pelvis not tucked (no visible lumbar rounding); heels flat; scapulae still retracted.
- Path: bar in a vertical line over the mid-foot; hips and knees bend together from the first instant; on the ascent hips and shoulders rise at the same rate (torso angle about constant through the first half); knees stay on the toe line.
- Range: standing (knees 0–5°) to at least parallel; deeper only while the pelvis stays neutral.
- Tempo: 3-0-1-1 = 3 s lowering, 0 s pause (controlled turnaround, no bounce), 1 s lifting, 1 s at the top (breath and re-brace).
- Must show: the bar over the mid-foot all the way; knees tracking the toes and passing them; parallel depth with a neutral pelvis; hips and shoulders rising together; heels flat.
- Must not show: knees caving in; hips shooting up before the shoulders; heels lifting; pelvis tucking / lumbar rounding at the bottom; bar on the neck, or elbows high behind with bent-back wrists.
- Clip today: matches on bar path (bar over the mid-foot, −0.3 cm), depth (thighIncline 93°), knee 125°, trunk 39°, toes out 22°, scapulae retracted (protraction −0.8). Check: lumbar flexion reaches ~16° at the bottom (LUMBAR_BOTTOM = 18° of posterior pelvic tilt) – make sure it does not read as a pelvic tuck; descent 2.5 s vs 3 s; top pause 0.7 s vs 1 s.

### romanian-deadlift — Romanian Deadlift
- Target: hamstrings (semitendinosus, semimembranosus, biceps femoris long head), gluteus maximus, adductor magnus; joint action: hip flexion under load (eccentric) and hip extension with the knee held at 15–20°; erectors and lats isometric.
- Set-up: barbell (45 cm plates) taken from hooks at mid-thigh height; feet hip width (heels ~25 cm), toes forward or out ≤ 10°; double overhand grip just outside the thighs (~50 cm).
- Start: standing; knees 15–20° flexion; hips 0°; spine neutral, ribs over pelvis; arms straight and vertical, bar against the thighs; scapulae depressed (lats set), neutral – not pinched back, not rounded forward; head in line.
- End: hips moved ~10–20 cm back, behind the heels; hip flexion 75–95°; torso 10–25° above horizontal; knees still 15–20° (change ≤ 5°); shins ≤ 10° forward; spine shape unchanged (no lumbar flexion, no posterior pelvic tilt); bar at mid-shin to just below the kneecap (~35–45 cm off the floor), ≤ 1 cm from the shins; shoulders slightly in front of the bar; scapulae in the same position as at the start; gaze on the floor ~1 m ahead.
- Path: the bar slides down the front of the thighs on a vertical line over the mid-foot; the torso pivots about the hips as one rigid unit; the pelvis moves straight back. Fixed: knee angle, elbows, spine shape, scapula position, soles flat.
- Range: standing → the point where the pelvis stops tipping forward (typically mid-shin); plates never touch the floor.
- Tempo: 3-1-1-0 = 3 s lowering, 1 s stop at the bottom, 1 s rise, 0 s hold at the top.
- Must show: hips travelling back with near-vertical shins; a constant knee bend; bar in contact with the thighs on a vertical path; a neutral spine at the bottom; standing tall with no lean back.
- Must not show: knees bending more during the descent (squat); lumbar rounding or pelvic tuck to reach lower; bar swinging forward of the knees; plates touching the floor; lean back or shrug at the top.
- Clip today: knee flexion 12° at the top → 22° at the bottom (spec 15–20°, change ≤ 5°, e.g. 16° → 20°); scapula protraction −0.3 → −0.05 (blades drift forward as the torso tilts; spec holds one value, ≈ −0.15); bottom pause 0.25 s (spec ~1 s); top pause 0.6 s (spec 0). Bar path, mid-shin depth (0.39 m) and the rigid spine match.

### bulgarian-split-squat — Bulgarian Split Squat
- Target: front-leg quadriceps and gluteus maximus (+ adductor magnus); joint action: front knee extension and hip extension; gluteus medius holds the femur in the frontal plane.
- Set-up: flat bench 40–50 cm (knee height or lower) behind; rear foot laces-down on the pad; front toes about one leg length (greater trochanter to lateral malleolus, ~80–85 cm at 1.75 m) from the bench edge (~1.3 leg lengths = glute variant); feet 15–20 cm apart side to side; a dumbbell in each hand, arms hanging straight, palms in.
- Start: front knee ~5–10°, front hip ~5–15°, torso ~10° forward of vertical with a neutral spine; rear hip extended ~10–20°, rear knee ~60–90°; head in line; scapulae neutral, slightly depressed by the dumbbells, not shrugged.
- End: front thigh about parallel (front knee ~90–105°), front shin ~15–30° forward, front heel flat, front hip ~85–100°, torso ~20° forward (up to ~30° in the glute variant), the lean from the hip with a neutral spine; rear knee 3–5 cm above the floor; front knee over the 2nd–3rd toe.
- Path: the body drops almost vertically (the head moves straight down and up); the rear knee goes straight down; the front knee travels forward over the toes; the dumbbells move straight up and down with the body.
- Range: front knee ~5–10° to front thigh parallel / rear knee 3–5 cm off the floor.
- Tempo: 3-1-1-0 = 3 s lowering, 1 s pause at the bottom, 1 s lifting, 0 s at the top.
- Must show: vertical drop; front heel flat; front knee on the toe line; the lean coming from the hip with a flat back; the rear foot resting on the bench.
- Must not show: the front heel lifting; the front knee caving in; spine rounding; drifting forward like a lunge; the rear knee straightening to push.
- Clip today: trunk 7.7° → 19.7°, front thigh parallel (88.7°), rear knee 5 cm above the floor, feet 18 cm apart – matches. Differences: the front shin is only ~12° forward at the bottom (spec 15–30°; Arakawa 2025 measured ~29–33° in both stances), which implies a stance longer than one leg length – stance length not measured; descent 2.5 s vs 3 s; bottom pause 0.7 s vs 1 s.

### barbell-hip-thrust — Barbell Hip Thrust
- Target: gluteus maximus (upper and lower); joint action: hip extension from ~90° flexion to 0° with the knee held near 90° (hamstrings slack at the knee); quads and adductors secondary.
- Set-up: flat bench ~40–45 cm high, sideways, braced; the bench edge just under the lower tips of the shoulder blades; padded barbell (45 cm plates) in the hip crease, just below the ASIS; feet flat, hip to shoulder width, toes out ~15°, heels ~40–50 cm in front of the buttocks so the shins are vertical at the top; hands just outside the hips steadying the bar.
- Start (bottom): buttocks 10–20 cm above the floor, plates just off the floor; hip flexion 80–100°; knees 110–130°; torso sloping down from the bench at 30–40° below horizontal; chin tucked (neck flexion ~25–35°); scapulae resting neutral on the bench, not shrugged; lumbar spine neutral.
- End (top): hip 0° (shoulders, hips, knees in one horizontal line); knees ~90°; shins vertical; ribs down; pelvis in a slight posterior tilt (~5°); lumbar spine neutral (no arch); chin still tucked, gaze forward toward the knees; knees over the toes.
- Path: the torso pivots about the bench edge (bench fixed); the hips and bar rise ~25–35 cm; the head moves with the torso. Fixed: feet, contact point, hands, chin tuck, lumbar shape.
- Range: plates just off the floor → full hip extension, nothing above the straight line.
- Tempo: 2-0-1-2 = 2 s lowering, 0 s pause at the bottom, 1 s drive, 2 s hold at the top.
- Must show: vertical shins and a straight shoulder–hip–knee line at the top; the slight posterior pelvic tilt with the ribs down; the chin tuck held all rep; the torso pivoting on the bench edge.
- Must not show: lumbar arch or rib flare above the line; head thrown back to the ceiling; knees caving in; bench contact at the neck; plates resting on the floor between reps.
- Clip today: matches the spec (top hip extension ~2° with a +2° lumbar tuck, neck flex 30°, shins vertical, timing 1.0 / 1.8 / 2.0 / 0.3 s); minor: a 0.3 s pause at the bottom (spec 0) and scapula elevation +0.05 (spec neutral, ≈ 0).

## Core

### ab-crunch-machine — Machine Crunch
- Target: rectus abdominis (obliques assist); joint action: thoracolumbar flexion (ribcage toward the pelvis) with a slight posterior pelvic tilt – not hip flexion.
- Set-up: seated crunch machine; lever pivot level between the lower ribs and the navel; seat ~45–50 cm; shins resting against the rollers, legs relaxed; handles beside the head at chin height, elbows bent ~110–120° and pointing forward and down.
- Start: sit bones on the seat, sacrum and lower back on the pad; hips ~90–100°, knees ~90°, ankles ~90°; spine neutral with its lumbar curve (abs longest); head neutral; upper arms fixed to the torso; scapula neutral, not shrugged; weight just off the stack.
- End: spine fully rounded, ~30–45° combined thoracic + lumbar flexion, lower ribs visibly closer to the pelvis; pelvis rolled back ≤10°; hip (thigh-to-pelvis) angle within 10° of the start; neck ~10° flexed (chin tucked, head in line with the upper back); scapula slightly protracted as the upper back rounds; arms unchanged relative to the torso; lungs empty.
- Path: chest and handles move forward and down on an arc around the machine pivot; the upper back rounds first, then the lower back; the return uncurls the lower back first. Arms (relative to the torso), sit bones, legs and feet stay still.
- Range: from upright with a neutral spine to the point where the spine can't round further; nothing beyond it (further forward travel would be the trunk tipping at the hips).
- Tempo: 3-0-1-1 = 3 s lowering (uncurl to upright), 0 s pause (top, weight stays off the stack), 1 s lifting (the curl), 1 s hold (bottom, air out).
- Must show: the ribcage-to-pelvis distance shrinking; a clearly rounded back at the bottom; sit bones and pelvis staying on the seat (no forward tip over the thighs); handles moving only with the trunk (arms locked to it); the head following the upper back.
- Must not show: a flat-back fold at the hips; arms pulling the handles down; legs lifting into the rollers; head jutting forward; the plates landing on the stack or a bounce.
- Clip today: spineFlex 0 → 42° with hipFlex expected 0–10°, arms riding with the thorax, scapula protraction 0.1 → 0.3 and neck 8 → 12° – matches the spec. Timing only: eccentric 2.3 s (spec 3 s) and a 0.45 s top pause labelled "stretch" (spec 0 s); curl 1.3 s and bottom hold 1.0 s match.

### side-back-extension — 45° Side Bend
- Target: external and internal obliques and quadratus lumborum of the top side; joint action: lateral flexion of the lumbar and lower thoracic spine in the frontal plane (eccentric on the way down, concentric on the way up).
- Set-up: 45° hyperextension bench, body turned 90°: side of the lower hip / upper thigh on the pad, top edge just below the iliac crest (the waist overhangs); legs straight; feet under the roller, stacked or top foot behind; arms crossed on the chest (light plate optional).
- Start (top): ~10–15° lateral flexion toward the ceiling past the straight line; chest facing straight sideways, shoulders stacked; pelvis resting on the pad; head in line with the trunk; scapulae neutral, not shrugged.
- End (bottom): ~30–40° lateral flexion toward the floor; pelvis unchanged on the pad (no lateral pelvic tilt); chest still facing sideways; no flexion, extension or rotation.
- Path: the trunk bends sideways in its own frontal plane, pivot at the waist just above the pad; head arc radius ~60–70 cm; the top-side ribs move away from, then toward, the top iliac crest. Fixed: legs, feet, pelvis, arms.
- Range: ~30–40° below straight → ~10–15° above straight (total ~40–55°).
- Tempo: 2-1-1-1 = 2 s lowering, 1 s pause in the side stretch, ~1 s rise, 1 s hold past straight.
- Must show: shoulders stacked through the whole rep (no rotation); the pelvis still on the pad while the ribs move; the top finish slightly past straight toward the ceiling; the set mirrored on the other side.
- Must not show: chest turning toward the floor or ceiling; forward or backward lean; the pelvis tipping with the trunk; bouncing at the bottom.
- Clip today: matches the spec (spine lateral +12° → −35°, pelvis fixed on the pad, no rotation, neck lateral 0.12 × trunk, timing 2.0 / 0.8 / 1.2 / 0.85 s).

### plank — Plank
- Target: rectus abdominis and obliques (isometric anti-extension); glutes and quads hold the pelvis and the knees; serratus anterior holds the scapulae on the ribcage.
- Set-up: exercise mat; forearm plank on the forearms and the balls of the feet.
- Start: elbows directly under the shoulders (upper arms vertical, ~90° to the torso), elbows ~90°, forearms flat, parallel, ~shoulder width, palms down; scapulae slightly protracted (~1–2 cm) and slightly depressed, upper back flat (not sunk, not humped); head in line with the spine, gaze between the hands; one line ears–shoulders–hips–knees–ankles; pelvis ~5–10° posterior tilt, lumbar flat (not rounded), lower ribs drawn down; hips 0° (no sag, no pike); knees 0°; feet hip width, toes tucked, foot ~70° to the mat; body ~10–15° from horizontal, shoulders ~30–35 cm above the floor.
- End: same as the start (isometric hold).
- Path: none; only a calm breath of the lower ribs (≤1 cm) with the belly braced and the pelvis still.
- Range: static; the set ends when the hips sag or the pelvic tilt is lost.
- Tempo: 0-0-0-30 = 0 s lowering, 0 s pause, 0 s lifting, 30 s hold (the whole set; 30–60 s).
- Must show: elbows under the shoulders (vertical upper arms); a flat upper back with the shoulder blades slightly spread; a straight head-to-heel line with a slight posterior pelvic tilt (flat lumbar); locked knees; a neutral neck.
- Must not show: sagging hips / arched lower back; piked hips; the chest sinking between the shoulder blades (retraction or winging); elbows behind the shoulders; the head lifted to the mirror or dropped.
- Clip today: matches the spec for the arms (upper arms solved vertical, elbows ~90°), scapula (protraction 0.35, +0.09 with the breath; elevation −0.15), legs (knees 2°) and neck (−4°). The posterior pelvic tilt is only implied by spine flex 1.5°; there is no explicit pelvic pitch, so the main abs cue (pelvis ~5–10° back, lumbar flat) is barely visible.

### hanging-leg-raise — Hanging Leg Raise
- Target: hip flexors (iliopsoas, rectus femoris) lift the legs; rectus abdominis and obliques hold the pelvis against them below parallel, then shorten in a posterior pelvic tilt + lumbar flexion at the top.
- Set-up: pull-up bar ~2.2–2.4 m high, overhand grip ~45–50 cm apart (shoulder width), pointed toes ~10 cm clear of the floor.
- Start: arms straight overhead (elbows 0–5°, shoulders ~170–180° flexed); scapulae depressed (active hang, shoulders away from the ears) but upwardly rotated; body vertical and still under the bar; hips 0–5°, knees 0°, legs together, ankles ~30° plantar flexed; pelvis ~5° posterior tilt, lower back flat; head neutral.
- End: hips ~70–90° flexed plus ~20–25° posterior pelvic tilt and ~10–20° lumbar flexion, so the legs sit at or slightly above horizontal (thighs ~90–110° from vertical); knees 0°; torso ~10–15° back from vertical (counter-balance); scapulae still depressed, elbows still straight.
- Path: the straight legs swing as one lever in a sagittal arc (radius ~90 cm) around the hips; from about horizontal the pelvis curls (tailbone forward and up, pubic bone toward the ribs); lowering reverses – the pelvis uncurls first, then the legs return to vertical and stop. Hands fixed; whole-body centre of mass stays under the bar.
- Range: legs vertical (hips 0–5°) to at least horizontal plus a full pelvic curl.
- Tempo: 3-1-1-1 = 3 s lowering, 1 s pause (dead stop at the bottom, body still), 1 s lifting, 1 s hold (top, pelvis curled).
- Must show: the pelvis already tilted back at the start and the lower back never arching while the legs rise; a visible pelvic curl / lumbar rounding at the top; shoulders down (long neck) for the whole set; a still body at the bottom with the legs stopping at vertical.
- Must not show: a swing or kip, legs passing behind the body; an arched lower back while the legs rise; a shrugged or passive hang; knees bending in the straight-leg version; elbows bending.
- Clip today: the hip / curl schedule matches (curl in the last ~60 % of the raise, pelvis pitch −25°, lumbar 15°, thighs ~95° from vertical, COM under the bar). Differences: (a) pelvis pitch starts at 0° and reaches −5° only with the lift – spec wants ~−5° (posterior tilt) before the legs move; (b) scapula elevation 0.3 → 0.12 – the shoulders start higher (toward a passive hang) and depress only as the legs rise; spec wants the active hang (≤ ~0.1) constant from the first frame; (c) bottom pause 0.45 s vs 1 s in the spec (raise 1.1 s, top hold 0.9 s, lowering 2.6 s are close).

## Stretching, mobility and drills

Conventions follow `src/demo3d/rig/pose.ts`: scapula protraction −1 (squeezed back) … +1 (reached
forward), elevation −1 (depressed) … +1 (shrug); root pitch + = tip forward, − = lean back; spine
flex + = bend forward, lateral + = toward the figure's left, twist + = upper part toward the left.
Left side = the item's side (sideRef). "Still today" compares with `src/demo3d/clips/stretch/*.ts`.

### cross-body-shoulder — Cross-body posterior shoulder stretch
- Target tissue: posterior deltoid, posterior rotator cuff (infraspinatus, teres minor), posterior glenohumeral capsule; joint action = glenohumeral horizontal adduction.
- Position: standing tall, pelvis and chest square (trunk twist 0 to +5° away from the pulled arm, never toward it); pulled arm across the chest at 60–90° shoulder flexion (at or just below shoulder height), horizontal adduction to end range (~40–50° past the sagittal plane), elbow soft (10–20°); other hand on the back of the upper arm just above the elbow; scapula HELD BACK and slightly down (protraction −0.1 to −0.3, elevation −0.2); head neutral.
- Hold: 30 s static, no bounce.
- Must show: the pulled arm's elbow near the opposite shoulder line; chest facing forward; the pulled side's shoulder blade staying back on the ribs (shoulder not wrapped forward); the hand above the elbow, not on the forearm.
- Must not show: the shoulder rolling forward / scapula protracted around the ribs; trunk turning toward the arm; shrug; the arm higher than the shoulder; pulling on the forearm.
- Still today: scapula l protraction +0.1 (slightly forward) → should be −0.1…−0.3; elevation −0.25 matches; arm at shoulder height, across ≈ 53° past straight-ahead, elbow soft, grip above the elbow, trunk twist +4 (away from the arm) all match.

### sleeper-modified — Modified sleeper stretch
- Target tissue: posterior capsule and posterior rotator cuff; joint action = glenohumeral internal rotation with the scapula pinned.
- Position: side-lying on the stretched side, trunk rolled back 20–30°; bottom shoulder flexed 90° (upper arm forward at shoulder height, on the floor), elbow 90°, forearm starting vertical; top hand just above the wrist easing the forearm down toward the feet side (IR); scapula pinned under the body (no protraction, no elevation); head supported; knees bent for balance.
- Hold: 30 s, pain-free, very gentle.
- Must show: the roll-back angle (chest turned partly to the ceiling); elbow level with the shoulder; forearm part way down (~30–45° from vertical), not to the floor; the trunk unchanged while the forearm moves.
- Must not show: the body rolled forward onto the arm; the shoulder lifted off the floor; the forearm forced to the floor; hand on the hand/fingers.
- Still today: rollBack 25°, elbow 90° at shoulder height, forearm eased 38°, top hand just below the wrist: matches. Scapula not set (default 0): fine.

### doorway-pec-low — Low wall pec stretch
- Target tissue: pectoralis major, mainly the clavicular (upper) part, and the anterior deltoid; joint action = horizontal abduction / extension at 45–60° abduction (no 90° abduction + external rotation on the dominant arm).
- Position: side-on to the wall; upper arm 45–60° from the body, elbow ~90°, forearm vertical on the wall, elbow in line with or just behind the body; chest turned 10–25° away from the wall; scapula set back and down (protraction −0.3, elevation −0.2); ribs down, lumbar neutral; head neutral.
- Hold: 30 s.
- Must show: elbow clearly below shoulder height; the chest turned away from the wall; shoulder blade back; the front of the shoulder not poking forward.
- Must not show: elbow at or above shoulder height; humeral head translating forward (shoulder rolled forward while the trunk turns); lumbar arch.
- Still today: arm ~50° and a little behind, forearm up the wall, chest twist −12 + yaw −8 (turned away): matches; scapula not set (0) → set protraction −0.3, elevation −0.2.

### kneeling-lat-bench — Kneeling lat stretch on the floor (no bench)
- Target tissue: latissimus dorsi (both sides), triceps long head (elbows straight), teres major; joint action = shoulder flexion past overhead with the pelvis moving away (lat lengthened from both ends).
- Position: kneeling, shins on the floor; hips pushed back toward the heels (thigh 20–30° above the shins, as far as the low back stays long); both arms straight overhead on the floor, shoulder-width, palms down; shoulders flexed ~170–180° with the chest sinking (thoracic extension), scapulae upwardly rotated and elevated (0.4–0.6); head between the arms.
- Hold: 30–45 s; breathing into the side ribs. Option: both hands walked to one side = more stretch on the opposite lat.
- Must show: hands fixed far ahead; hips back over the heels; chest low between the arms; arms beside the ears.
- Must not show: hips high above the knees with the back rounded (spine flexion instead of shoulder flexion); elbows bent; hands drifting back toward the knees.
- Still today: hipRise 48° leaves the hips well above the heels → sit further back (~20–30°); arms nearly straight, palms down, chest sinking (spine −6, thorax −4), scapula elevation 0.5: match.

### half-kneeling-hip-flexor — Half-kneeling hip-flexor stretch
- Target tissue: iliopsoas (iliacus, psoas major), rectus femoris and TFL of the kneeling leg; joint action = hip extension with the pelvis tilted posteriorly.
- Position: back knee on a pad under or slightly behind the hip; front foot flat, front knee ~90° over the ankle; pelvis POSTERIORLY tilted 5–10° from neutral (tailbone down), back-leg glute contracted; hip of the back leg extended 10–20° relative to the pelvis; lumbar neutral to slightly flexed, trunk upright; optional: same-side arm overhead and trunk side-bent 10–15° to the other side.
- Hold: 30 s; PNF: 5 s isometric pull of the back knee forward into the floor (hip flexion, ~25% effort), relax, re-tuck, shift forward.
- Must show: tucked pelvis with the trunk vertical; small forward shift; reach arm up and over; front knee over the ankle.
- Must not show: lumbar arch / anterior pelvic tilt; a long forward lunge that sends the front knee far past the toes while the pelvis tips forward; trunk leaning forward.
- Still today: hipExtension 20°, root pitch −8 (tucked), lumbar −2, lateral −12 away, left arm flex 165: matches the spec (keep lumbar ≥ −2, not more extension).

### couch-stretch — Wall quad and hip-flexor stretch
- Target tissue: rectus femoris (hip extension + deep knee flexion), iliopsoas; joint action = hip extension with knee flexion ~130–140°.
- Position: back knee on a pad near the wall, shin up the wall (knee flexion ~130–140°); front foot flat ahead, front knee ~90°; pelvis POSTERIORLY tilted (pitch ≤ 0, −5…−10), back glute contracted; trunk upright or leaning forward from the hips only as far as the tuck holds; lumbar neutral; hands on the front knee.
- Hold: 30–45 s.
- Must show: shin on the wall; tucked pelvis; trunk as upright as the tuck allows.
- Must not show: arched low back / pelvis tipped forward with the trunk upright; the hip of the back leg flexed (sitting back).
- Still today: root pitch +14 (pelvis tipped forward) and spine/lumbar extension (−4 / −4) show the arch the cue forbids → pitch −5…−10, lumbar 0…+4; knee flexion 138° and hands on the front thigh match.

### supine-hamstring — Supine hamstring stretch (hands behind the thigh)
- Target tissue: hamstrings (semitendinosus, semimembranosus, biceps femoris long head); joint action = hip flexion with knee extension.
- Position: supine; raised hip flexed 70–90° (to where the knee can nearly straighten), knee 5–15° short of straight, foot relaxed (no pulled-back toes); hands clasped behind the thigh; other leg straight on the floor (hip 0°, knee straight); pelvis neutral and down (no posterior roll, sacrum flat, the raised side's buttock on the floor); head and shoulders resting.
- Hold: 30 s; PNF: 5 s isometric press of the back of the thigh down into the hands (hip extension, ~25%), relax, draw closer.
- Must show: nearly straight raised knee; the floor leg straight and flat; pelvis on the floor.
- Must not show: the floor leg bent or lifting; the raised buttock lifting / pelvis curling; ankle pulled into dorsiflexion; hands on the knee joint.
- Still today: raised leg flex 84, knee 12, other leg flex 0 / knee 4, pelvis tilt 0: match; ankleFlex +10 (dorsiflexed) → 0 to −10 (relaxed).

### figure-4 — Supine figure-4 stretch
- Target tissue: deep hip external rotators (piriformis, gemelli, obturators) and gluteus maximus of the crossed leg; joint action = crossed hip flexion past 90° (to ~110–120°) with ~40–50° external rotation.
- Position: supine, sacrum flat and pelvis level; crossed ankle on the opposite thigh just above the knee, foot dorsiflexed; bottom thigh pulled toward the chest with both hands behind it (bottom hip ~110–120°); crossed knee falls out without being pushed; head and shoulders resting.
- Hold: 30 s.
- Must show: bottom thigh close to the chest; tailbone and both sides of the pelvis on the floor; flexed foot on the crossed leg.
- Must not show: pelvis rolling toward the crossed leg or lifting; a hand pushing the crossed knee; the ankle on the kneecap.
- Still today: bottom thigh flex 92°, knee 90, hands behind it, crossed ankle on the thigh below the knee: posture right; draw the bottom thigh further (~110–120°) so the crossed hip passes 90°.

### calf-wall-straight — Wall gastrocnemius stretch, straight knee
- Target tissue: gastrocnemius (crosses the knee); joint action = ankle dorsiflexion with the knee fully extended.
- Position: facing the wall, hands on it at shoulder height; back leg straight (knee 0°), heel down, foot pointing straight at the wall (no toe-out), arch neutral; one straight line heel–hip–shoulder–head leaning 25–35° toward the wall; front knee bent.
- Hold: 30 s.
- Must show: straight back knee; heel down; straight line from heel to head; foot straight.
- Must not show: hips piked back (hip flexion); heel lifting; foot turned out; arch collapsed.
- Still today: lean 30, back leg straight, heel planted, spine 0, toe [0.03,0,1] (straight): matches.

### calf-wall-bent — Wall soleus stretch, bent knee
- Target tissue: soleus and the Achilles (the gastrocnemius slack from ~20° knee flexion); joint action = dorsiflexion with the knee flexed.
- Position: as above with the back foot closer (shorter stance); back knee flexed 20–40°, forward over the toes; heel down; foot straight; arch neutral; trunk upright, hands on the wall.
- Hold: 30 s.
- Must show: bent back knee over the toes with the heel still down; shorter stance than the straight-knee still.
- Must not show: heel lifting; knee caving in; foot turned out.
- Still today: lean 12, backZ −0.22, hipY 0.87 (back knee bends), spine 4: matches.

### wrist-flexor — Wrist-flexor stretch
- Target tissue: wrist and finger flexors (FCR, FCU, palmaris longus, FDS / FDP) and pronator teres, from the medial epicondyle; joint action = elbow extension + forearm supination + wrist and finger extension.
- Position: standing; arm straight ahead at shoulder height, elbow straight (not hyperextended), forearm supinated (palm up); wrist extended 60–80° (fingers pointing down), fingers held straight; other hand on the palm side of the fingers drawing them back toward the body; shoulder relaxed (no shrug).
- Hold: 30 s.
- Must show: palm up / facing forward, fingers down; the other hand across the fingers (not just the palm); elbow straight.
- Must not show: elbow bent; shoulder hiked; only the palm pushed with the fingers curled.
- Still today: palm up, wristFlex −62 (extension), hand flat, reach 0.985 (elbow straight), right palm on the fingers: matches (this is the text now; the old text said palm out / fingers up).

### wrist-extensor — Wrist-extensor stretch
- Target tissue: extensor carpi radialis brevis (and longus), extensor digitorum, from the lateral epicondyle; joint action = elbow extension + forearm pronation + wrist flexion + ulnar deviation.
- Position: arm straight ahead at shoulder height, elbow straight; forearm fully pronated (palm down, may face slightly out); soft fist; wrist flexed 60–70° and ulnarly deviated ~15–20°; the other hand on the back of the hand; shoulder relaxed.
- Hold: 30 s.
- Must show: palm down, fist, wrist bent down and toward the little finger, elbow straight.
- Must not show: elbow bent; forearm rolled toward neutral (thumb up); bend toward the thumb side.
- Still today: wristFlex 62 and fist match; palm [−0.3,−1,0] is a little toward neutral → [0 … +0.2, −1, 0] (full pronation) and add ~15° ulnar deviation.

### thread-the-needle — Thread the needle (quadruped T-spine rotation)
- Target tissue: thoracic rotation (thoracic spine joints, rhomboid / mid-trap of the threading side, obliques); joint action = axial rotation of the thoracic spine with the pelvis still.
- Path: start quadruped, hips over knees, hands under shoulders, spine neutral. Frame 1 (under): threading arm slid under the body palm up, its shoulder and the side of the head toward the floor, thorax rotated ~30–40° toward the support side; support elbow may bend. Frame 2 (open): arm reaching to the ceiling in line with the chest, thorax rotated ~30–45° the other way, eyes on the hand. Hips stay over the knees in both frames (no lateral shift, no sitting back).
- Hold or path: 6 slow reps per side, breath out at each end.
- Must show: pelvis square and still between frames; chest rotation (not only the arm) in frame 2; head following the hand.
- Must not show: hips swaying sideways; the arm swinging behind the chest while the chest stays down; lumbar sag.
- Still today: twist −34 / +34, neck follows, right hand under the right shoulder: matches.

### hip-90-90 — 90/90 hip switches and lift-offs
- Target tissue: hip internal and external rotation range (posterior capsule, deep rotators, glute med / min anterior fibres for the IR lift-off), adductors.
- Path: sitting tall on both sit bones, trunk upright (≤ 10° lean), front hip flexed ~90° and externally rotated, front knee 90°; back hip abducted and internally rotated, back knee 90°; feet ~shoulder-width-plus apart. Switch: both knees rotate over to the other side through a knees-up middle frame; hands off the floor if possible. Lift-off: back foot raised 3–5 cm with the back knee on the floor.
- Hold or path: 60 s, 8 switches and 5 lift-offs per side.
- Must show: tall trunk; knees moving with the pelvis level; back knee on the floor in the lift-off.
- Must not show: leaning back on the hands; trunk tipping sideways; knee lifting in the lift-off.
- Still today: 90/90 left, knees-up, mirrored; lean 8: matches (lift-off frame not shown; not required).

### cossack-squat — Cossack squat (bodyweight)
- Target tissue: adductors of the straight leg (adductor longus, gracilis, magnus); full hip, knee and ankle flexion of the bending leg.
- Path: very wide stance, feet turned out 10–20°. Bottom: sat back into one hip (hip flexion ~100–110°, knee ~130°), that heel down, knee tracking over the 2nd–3rd toe; other leg straight, abducted, heel on the floor and toes up (hip ER); trunk inclined 20–30° from the hips with a long back; arms forward for balance; 2 s pause. Return by pushing through the heel.
- Hold or path: 2 × 30 s alternating, 2 s pause at the bottom.
- Must show: heel down on the bent side; knee over the toes; straight other leg with the toes up; long back.
- Must not show: knee caving in; heel lifting; rounded back; trunk folded toward the floor.
- Still today: wide start, sat into the left hip, right leg straight with toes up (ankleFlex 22), root pitch 26, spine flex 10: matches.

### raise-court — Raise: jog, skips, side shuffle, carioca
- Target: temperature and footwork (RAMP raise).
- Path: easy conversational pace; side shuffle low with knees bent, feet never meeting; carioca with the hips rotating under square shoulders.
- Must show / Must not show: text only.
- Still today: no still (text item).

### raise-easy — Easy raise: marching or jog on the spot
- Target: temperature.
- Path: marching or easy jog on the spot with knee lifts and arm swings until warm and breathing a little faster.
- Still today: no still (text item).

### leg-swing-sagittal — Front-to-back leg swings
- Target tissue: hamstrings (forward swing), hip flexors (back swing) of the swinging leg, dynamically.
- Path: side-on to the wall, inside hand on it; stance leg straight-ish (knee soft), pelvis level; swinging leg loose, knee soft, swinging from ~20–30° hip extension behind to ~50–70° flexion in front, growing over the set; trunk vertical and still.
- Must show: trunk upright at both ends; the arc centred on the hip.
- Must not show: lumbar arch at the back end; trunk rounding / pelvis tucking at the front end; a kicked, locked knee.
- Still today: arc −58…+24 (55° front, 25° back), trunk 0: matches.

### leg-swing-frontal — Side-to-side leg swings
- Target tissue: adductors (outward swing), abductors / TFL (swing across), dynamically.
- Path: facing the wall, both hands on it; pelvis level and square; swinging leg passes in front of the stance leg (~20° adduction) and out to ~40–45° abduction; toes pointing at the wall.
- Must show: pelvis level; leg passing in front of the stance leg.
- Must not show: pelvis hiking or rotating; foot turned out (turns it into a flexion swing).
- Still today: arc −22…+42 in front of the legs, pelvis pitch 6 toward the wall: matches.

### lunge-rotation — Walking lunge with rotation
- Target tissue: hip flexors of the back leg (dynamic hip extension), thoracic rotation.
- Path: long step; bottom: front knee ~90° over the mid-foot, back knee 5–10 cm off the floor, back hip extended; pelvis facing forward; thorax rotated 40–60° toward the front leg, arms with it; head turns with the chest.
- Must show: square pelvis with the chest turned; front knee over the mid-foot.
- Must not show: front knee caving in as the trunk turns; the pelvis turning with the chest; short step.
- Still today: lunge with spine twist +42 toward the (left) front leg, root yaw 0: matches.

### arm-circles — Arm circles and cross-body swings
- Target: shoulder range and temperature.
- Path: arms out at shoulder height, circles from small (~20 cm) to large, both directions; large circles with the scapulae moving (upward rotation overhead); ribs down; then relaxed horizontal swings across the chest and open.
- Must show: growing circles; no lumbar arch at the top.
- Must not show: arching the back to get the arms overhead; shrugging throughout.
- Still today: arms at 88° abduction with a 320° circle arrow at each hand: matches (small circle only).

### worlds-greatest — World’s greatest stretch
- Target tissue: hip flexors of the back leg, adductors and hip of the front leg, thoracic rotation, then hamstrings of the front leg.
- Path: frame 1: deep lunge, back leg straight with its glute squeezed, opposite hand on the floor inside the front foot, front-side elbow down to the instep. Frame 2: front-side arm rotated to the ceiling, chest turning with it (40–50°), eyes on the hand, hips low. Frame 3: both hands down, hips shifted back, front knee straightening, toes up.
- Must show: straight back leg; elbow inside the front foot; chest rotation with the arm; front leg straightening in frame 3.
- Must not show: hips rising during the rotation; back knee resting on the floor in frames 1–2; rounded back in frame 3.
- Still today: frames 1–3 as above; back leg on the toes nearly straight: matches.

### inchworm — Inchworm
- Target tissue: hamstrings and calves (hinge and feet walking in with straight-ish knees); trunk and shoulders in the plank.
- Path: frame 1: hinge from the hips, knees soft, palms on the floor ahead of the feet. Frame 2: high plank, shoulders over the hands, body in one line. Frame 3: feet walked in, hips high (pike), knees almost straight, heels lowered as far as the calves allow.
- Must show: plank in one line; high hips with nearly straight knees in frame 3.
- Must not show: sagging hips in the plank; deeply bent knees in frame 3.
- Still today: fold (pitch 96), high plank with protraction 0.35, pike with heelLift 14: matches.

### band-er-0 — Wall external rotation at the side (isometric)
- Target tissue: infraspinatus and teres minor; joint action = isometric glenohumeral external rotation at 0–10° abduction.
- Position: side-on to the wall (working side), elbow 90° at the side with a folded towel between elbow and ribs (~10° abduction), forearm pointing forward, back of the hand and forearm against the wall; scapula neutral (no shrug, not pinched); trunk square.
- Hold or path: 2 s press outward into the wall, slow release; ~12 presses.
- Must show: elbow at the side on the towel; forearm horizontal against the wall; rotation arrow about the upper-arm axis.
- Must not show: elbow lifting away from the body (abduction); shrug; trunk turning away from the wall.
- Still today: fk flex 2 / abduct 10 / rotate −12 / elbow 90, wall on the outside of the forearm, rotation arrow: matches.

### band-pull-apart — Pull-apart without a band
- Target tissue: posterior deltoid (horizontal abduction), middle and lower trapezius, rhomboids (retraction with slight depression).
- Path: start arms straight ahead at chest height, palms down, scapulae neutral; end arms in line with the shoulders (90° horizontal abduction from the start), elbows straight, scapulae retracted (−0.6…−0.8) and slightly depressed (−0.2), brief squeeze; ribs down.
- Must show: arms in one line at the end; blades together and down; no shrug.
- Must not show: shrug; lumbar arch / ribs flaring at the end; arms dropping below chest height.
- Still today: mid-path (30° out) with protraction −0.4 and arrows to the side: matches for a mid-path still.

### single-leg-balance — Single-leg balance
- Target: ankle and hip control of the standing leg (hip abductors keep the pelvis level).
- Position: standing on one leg, knee soft (5–15°), weight over the whole foot (heel, big-toe and little-toe balls), pelvis level (no drop on the lifted side), trunk upright; eyes on a fixed point.
- Hold: 15 s.
- Must show: level pelvis; soft standing knee.
- Must not show: pelvis dropping toward the lifted leg; trunk leaning over the stance leg.
- Still today: root roll −2, spine lateral 2, lifted foot by the calf: close; not checked numerically for pelvic drop.

### pogo — Pogo hops
- Target: ankle stiffness / Achilles elastic recoil.
- Path: small hops (3–8 cm) on the balls of the feet, knees almost straight, heels barely touching, ground contact as short as possible, arms relaxed for rhythm.
- Still today: no still (text item).

### split-step-sprint — Split step and short reactive sprint
- Target: reaction and the first step.
- Path: small hop timed to the imagined hit, landing on the balls of the feet slightly wider than the shoulders, knees bent; side chosen on landing; near foot opens toward it; 3–5 m sprint; walk back.
- Still today: no still (text item).

### lateral-bound — Lateral bounds
- Target: lateral push-off and landing control.
- Path: push off one leg sideways, land on the other on the forefoot rolling to the heel, knee bent ~30–45° over the middle of the foot, hips back, pelvis level, hold 1 s.
- Still today: no still (text item).

### shadow-strokes — Shadow strokes and serves
- Target: stroke rehearsal at rising speed.
- Path: forehand, backhand and serve from 50% to 90% speed, full hip and shoulder turn, full follow-through, split step between strokes.
- Still today: no still (text item).

### neck-side — Upper-trapezius stretch
- Target tissue: upper trapezius (and splenius capitis, levator scapulae) of the stretched side; joint action = cervical contralateral lateral flexion with slight flexion, scapula depressed.
- Position: standing or sitting tall; stretched-side arm hanging, scapula depressed (elevation −0.6…−0.8); head side-bent 30–40° away, neck flexed 10–20° (chin slightly down), NO rotation; other hand resting on the head above the ear (no pull).
- Hold: 30–60 s.
- Must show: stretched-side shoulder clearly lower than the other; ear toward the opposite shoulder; chin slightly down; hand resting, not pulling.
- Must not show: the stretched shoulder rising; the head turned; the hand pulling the head down.
- Still today: scapula elevation −0.7 matches; neck lateral −30 ok; neck flex 6 → 10–20; neck twist −6 → 0.

### overhead-triceps — Overhead triceps stretch
- Target tissue: triceps (all heads; long head needs the shoulder flexed), latissimus dorsi; joint action = full elbow flexion with full shoulder flexion.
- Position: standing tall; arm overhead (shoulder flexion ~160–170°), elbow fully flexed (~145°), elbow pointing at the ceiling beside the head, hand between the shoulder blades; other hand on the elbow easing it back; scapula upwardly rotated / elevated (natural overhead); ribs down, lumbar neutral; optional trunk lean 5–10° to the other side.
- Hold: 30–60 s.
- Must show: elbow up beside the head; hand behind the neck; trunk not arched.
- Must not show: lumbar arch; elbow drifting forward in front of the face; head pushed forward.
- Still today: arm flex 166, elbow 145, spine lateral −6, scapula elevation 0.45, spine flex 0: matches.

### butterfly — Seated butterfly stretch
- Target tissue: adductors (longus, brevis, pectineus; gracilis more with the heels farther out; posterior adductor magnus with more hip flexion); joint action = hip abduction + external rotation, plus hip flexion in the forward hinge.
- Position: sitting on the sit bones, pelvis upright or tipped forward (pitch +5…+15), long back; soles together, heels 20–40 cm from the groin; knees open; forward hinge from the hips (not spine flexion); hands holding the feet, elbows on the inner thighs near the knees.
- Hold: 60 s × 2.
- Must show: pelvis upright with a long back while hinging; knees open.
- Must not show: rounded lumbar spine with the pelvis rolled back; elbows pressing on the knee joints.
- Still today: pelvis pitch 4, spine flex 8 / thorax −4, hands on the feet: matches (elbows on the inner thighs not shown; optional).

### supine-twist — Supine knee-drop twist
- Target tissue: lumbar rotators and erector spinae, quadratus lumborum, obliques, glute / lateral hip of the top leg; joint action = pelvis rotated under a fixed thorax.
- Position: supine; knees bent ~90°, together; pelvis rotated 40–60° so both knees lower to the side; outstretched-arm shoulder flat on the floor (thorax flat), arm at shoulder height palm up; other hand may rest on the top knee; head neutral or turned toward the outstretched arm.
- Hold: 30–60 s, knees sinking with each exhale.
- Must show: both shoulders on the floor; knees stacked.
- Must not show: the outstretched shoulder lifting; the hand pushing the knee down.
- Still today: pelvis roll 50, thorax flat, both arms out, knees stacked on the floor: matches.
