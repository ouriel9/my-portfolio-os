# Anatomy layer: acceptance (V3-SPEC §8.7, phase 5)

The final check of the muscle layer after phase 5 (P5a girdle and back, P5b hip, leg and trunk, P5c
arm). Each §8.7 criterion is checked for every muscle group, by the automated tests listed under the
table and by the contact sheets. "[device]" items can only be checked on the owner's phone.

Re-run: `npx vitest run src/demo3d/anatomy src/data/anatomy src/features/exercises` and
`E2E_BASE_URL=http://localhost:<port>/ npx playwright test e2e/anatomy.spec.ts --project phone-390`.

## Muscle groups

56 of the 56 atlas regions are drawn, on 35 sheets (one sheet per region, test "§8.7 coverage").

| Group | Sheets (regions) | Deep (dashed outline) |
| --- | --- | --- |
| Chest | pectoralis major (clavicular, sternocostal, abdominal) | none |
| Shoulder | deltoid (anterior, lateral, posterior); rotator cuff (supraspinatus, infraspinatus, teres minor) | rotator cuff |
| Upper back | trapezius (upper, middle, lower); rhomboids; latissimus dorsi (upper, middle, lower); teres major; serratus anterior | rhomboids |
| Upper arm | triceps (long, lateral, medial); biceps (long, short); brachialis | brachialis |
| Forearm | brachioradialis; flexor group; extensor group | none |
| Trunk | rectus abdominis (upper, lower); external oblique; internal oblique; erector spinae (thoracic, lumbar); quadratus lumborum | internal oblique, quadratus lumborum |
| Hip | gluteus maximus (upper, lower; a patch on the leg's skin); gluteus medius; gluteus minimus; iliopsoas; tensor fasciae latae; sartorius | gluteus minimus, iliopsoas |
| Thigh | quadriceps (rectus femoris, vastus lateralis, vastus medialis); vastus intermedius; hamstrings (biceps femoris long head, semitendinosus, semimembranosus); biceps femoris short head; adductor longus; gracilis; adductor magnus | vastus intermedius, biceps femoris short head |
| Lower leg | gastrocnemius (medial, lateral); soleus; tibialis anterior | soleus |

## Criterion × group

Pass = met for every muscle in the group. A number points to a note below the table.

| §8.7 criterion | Chest | Shoulder | Upper back | Upper arm | Forearm | Trunk | Hip | Thigh | Lower leg |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1. Baked on both sides; outline within 1 cm; (u, v) valid | pass (1) | pass | pass | pass | pass | pass | pass | pass | pass |
| 2. Fibre direction within ±15° (checks per group) | pass, 8 | pass, 11 | pass, 22 | pass, 5 | pass, 5 | pass, 12 | pass, 9 | pass, 12 | pass, 5 |
| 2. Fan and feathers | pass (fan) | pass (feathers) | n/a | n/a | n/a (2) | n/a | n/a | pass (feathers) | n/a |
| 3. Seam: one skin mesh per muscle; the neighbouring mesh covers little | pass | pass | pass (3) | pass (3) | pass | pass | pass (3) | pass (3) | pass |
| 4. Contact sheets: no artefact clay lacks | pass (1) | pass | pass | pass | pass | pass | pass (4) | pass (4) | pass |
| 4. Bulge ≤ 6 mm, all 44 clips | pass | pass | pass | pass | pass | pass | pass | pass | pass |
| 5. Work map as cited; hatching where contested | pass | pass | pass | pass | pass | pass | pass | pass | pass |
| 5. Legends he / en; 4 levels apart under deuteranopia and protanopia | pass | pass | pass | pass | pass | pass | pass | pass | pass |
| 6. §8.6 budgets on the phone | [device] | [device] | [device] | [device] | [device] | [device] | [device] | [device] | [device] |
| 7. Size budgets | pass (5) | | | | | | | | |
| 8. Mechanics checks | pass | pass | pass | pass | pass | pass (6) | pass | pass | pass (7) |
| 9. A cue still renders and caches in each mode | pass (all groups) | | | | | | | | |
| 10. Owner go / no-go on the style | open: owner | | | | | | | | |

Where the checks live:

- 1: `outline.test.ts` (§8.7 #1: 95 % of border crossings within 1 cm, none past 1.2 cm, every muscle,
  both sides); `bake.test.ts` (finite values, (u, v) in [0, 1] inside the outline, left / right mirror,
  slots, every attachment within 1.6 cm of the skin).
- 2: `fibre.test.ts` (each sheet's fibre checks against the reference angle, the same direction on the
  baked skin, the pec fan converges, feathers either side of a raphe).
- 3: `outline.test.ts` (§8.7 #3: every muscle on one skin mesh; the share and reach of the neighbouring
  mesh over a muscle, at the bind pose and the bench-press bottom, per muscle).
- 4: the contact sheets below; `acceptance.test.ts` (every clip through every muscle part: finite
  lengths, rates, packed uniforms, bulge ≤ 6 mm); the clip contact tests in the full suite.
- 5: `workMaps.contract.test.ts` (sources, levels, grades, the A / B claims), `display.test.ts` (flat
  vs incline bench, hatching, the along split), `acceptance.test.ts` (§8.7 #5 lightness under
  deuteranopia and protanopia), `e2e/anatomy.spec.ts` and `AnatomyPanels.test.tsx` (legends, list).
- 8: `acceptance.test.ts` (§8.7 #8 groups below) and `mechanics.test.ts`.
- 9: `DiagramView.test.tsx` (a pose diagram's mode reaches the still) and `still/cache.test.ts` (the
  mode is in the cache key; a clay key is unchanged).

### Mechanics checks by group (§8.7 #8)

| Group | What the test asserts |
| --- | --- |
| Chest | bench press: pec longest at the chest, shortest at lockout; shortens up, lengthens down; cable crossover shortens it at the end of the fly; each part on its own line |
| Shoulder | deltoid wraps the humeral head (never shorter than its chord); face pull shortens the external rotators; lateral raise the supraspinatus |
| Upper back | rows and pull-downs shorten the retractors and the arm's adductors; pressing shortens the serratus; overhead stretches the latissimus; the deadlift holds the latissimus and middle trapezius within a fifth |
| Upper arm | triceps long head longer in the overhead extension than in the pushdown; every curl shortens both biceps heads (< −0.1), the brachialis (< −0.25); incline curl keeps the long head longer than the preacher and the standing curl; bench and pushdown lengthen the brachialis |
| Forearm | every curl shortens the brachioradialis (< −0.2); it ignores the shoulder (incline vs preacher within 0.04); the flexor and extensor groups hold within 0.08 through the curls (grip, isometric) |
| Trunk | crunch shortens the whole rectus; hanging leg raise the lower rectus; plank and back extension hold rectus and erector within 2 %; side back extension shortens the top side's obliques and quadratus lumborum |
| Hip | hip thrust shortens both gluteus maximus bands; abduction machine the gluteus medius and upper gluteus maximus; squat stretches the lower gluteus maximus more than the hamstrings |
| Thigh | rectus femoris: leg extension ΔL at least 2× the squat's, squat under 5 %; seated leg curl keeps the two-joint hamstrings longer than the lying curl; RDL and back extension stretch the hamstrings; adduction machine shortens the adductors |
| Lower leg | calf raise shortens the gastrocnemius and the soleus |
| All | every level-3 dynamic region with a sheet shortens over the concentric phases: 95 region × clip pairs over 44 clips, one explained exception |

### Notes

1. The pec's axillary end (v > 0.8) is not measured: there the outline runs into the armpit, where the
   torso's triangles stretch in overhead poses. In the pull-up its lateral border steps along the
   skin's triangles near the armpit. This predates P5c (the arm's sheets are baked on the arm's skin
   only) and comes from the torso mesh, not from the muscle data.
2. §8.7 #2 names the feathers of the deltoid and the rectus femoris only. The forearm's flexor and
   extensor groups are drawn multipennate too; their fibre checks sit at mid-feather (u 1/3 and 2/3),
   against −92° and −84° in the sagittal plane.
3. Where the neighbouring mesh covers part of a muscle, by design (each muscle has its own limit in
   the test; the shoulder muscles up to 10 %): the serratus under the arm (at most 20 %), the biceps
   short head and the brachialis under the torso's anterior axillary fold at the bind pose (11 % and
   7 %; nothing covers them with the arm out), the gluteus maximus patch under the buttock at the
   bind pose (16 %; it is there for deep hip flexion), the adductor longus and the gracilis where the
   thighs touch at the bind pose (about 55 %).
4. Open in another lane: the torso's bottom cap swings out behind the hips in deep hip flexion (the
   RDL bottom, the 45° back extension; request in `docs/v3-requests/ana.md`). Bare clay there, no
   muscle drawn wrong.
5. See the budgets below.
6. The conventional deadlift's thoracic erector is level 3 but holds its length (ΔL / L_rest about
   +0.002): the clip keeps the chest set. Listed as explained in the test.
7. The tibialis anterior has no level-3 clip; it is covered by the every-clip check only.

## Contact sheets (§8.7 #4)

All 44 clips and the idle stand, at t = 0, 0.25, 0.5 and 0.75: Muscles mode from the front, back,
side and three-quarter views, Work-map mode from the front and back (the dev harness,
`dev-demo.html?sheet=<clip>&anatomy=<mode>`). Arm close-ups with the worked-muscle framing
(`&focus=1`) for 14 clips that load the arm, in both modes from two sides, and Muscles-mode close-ups
of 8 of them from four sides. Nothing was found that clay lacks, apart from notes 1 and 4. The work
map reads as the data says: the incline curl lights the long head's proximal half, the preacher
curl the distal half, the hammer curl the brachioradialis.

## §8.6 budgets

| Budget | Measured | Status |
| --- | --- | --- |
| Draw calls | anatomy adds 0 (one mannequin draw; the harness scene is 13 calls in clay, muscles and work) | pass |
| GPU memory | 946,920 B attributes (39,455 vertices × 24 B) + 12,800 B data texture ≈ 0.96 MB (≤ 1.5 MB) | pass |
| Uniforms | two vec4 per muscle id (test) | pass |
| Runtime assets | none | pass |
| Lazy 3D chunk | anatomy code and data in the 3D chunk about 25 to 30 kB gzip (≤ 40 kB; from the source map, the shader text counted at most); P5c's arm data 2.2 kB of it. The work-map data is its own chunk (22 kB gzip), shared with the lists | pass |
| Bake (≤ 200 ms on the phone) | Chromium on the build container, cold load: 300 to 360 ms; at 4× CPU throttling 1.0 to 1.1 s. Node, warm: 220 to 260 ms (160 to 235 ms before the arm's five sheets) | over budget: request filed |
| Frame time (≤ +1.5 ms), shader compile (≤ 150 ms) | not measurable without the phone's GPU | [device] |

The bake was over the phone budget before P5c too. The request "Anatomy bake: over the 200 ms
budget" in `docs/v3-requests/ana.md` proposes the spec's build-time binary or a bake in a Web Worker
after a clay first frame.

## Device checks left

- §8.7 #6: frame time, shader compile and the bake on the owner's phone (`window.__anatomyBake` in the
  dev harness, or a performance trace of the exercise page).
- §8.7 #10: the owner watches a screen recording on the phone and decides go / no-go on the style.
