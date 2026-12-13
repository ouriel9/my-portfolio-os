# ANA requests

## Count weekly volume from the work map when `volumeFromWorkMap` is on
- What: when the setting is on, `WeeklyMuscleSets` counts sets with the derived primary / secondary
  lists from the work maps instead of today's lists. Off (the default, §17 decision 27) changes nothing.
- Where: `src/features/progress/components/WeeklyMuscleSets.tsx` (owned by ACT), the `useMemo` that
  builds `rows`. It is the only caller of `setsPerMuscle` in the app.
- Why: V3-SPEC X7 and §8.4. ANA must not edit `src/core/stats.ts`, and `setsPerMuscle` needs no change:
  `withWorkMapLists` wraps the lookup, so custom exercises and exercises without a map keep their own
  lists. Volume is computed on read, so past weeks follow the switch too, as §8.4 says.
- Proposal:
  ```ts
  import { withWorkMapLists } from '@/data/anatomy'
  // in the useMemo, replace the rows line:
  rows: muscleRows(setsPerMuscle(w.sets, settings.volumeFromWorkMap ? withWorkMapLists(lookup) : lookup)),
  // and add settings.volumeFromWorkMap to that useMemo's dependency list.
  ```
  `withWorkMapLists(lookup)` has the signature `<T extends Pick<ExerciseDef, 'primary' | 'secondary'>>(lookup:
  (id: string) => T | undefined) => (id: string) => T | undefined`. It keeps every other field of the
  exercise (`missing`, `kind`, `group`). The derived lists are cached per exercise id. The list of
  changes the switch's explainer sheet must show (§8.4) is `ALL_CHANGES` (with he / en reasons), from
  the same module. The full comparison is `docs/v3-research/derived-lists.md`.
- Status: applied in e14119e (`weekMuscleRows` in `src/features/progress/lib/weekVolume.ts`, test `weekVolume.test.ts`)

## V3-SPEC §8.4: the change list is longer than the spec says
- What: add the 11 changes below to the list in §8.4, and drop the sentence from [reg §7] that says
  everything else derives to today's lists.
- Where: `docs/V3-SPEC.md` §8.4 (owned by the lead).
- Why: [reg §5]'s table does not derive to only the 21 changes [reg §7] lists. Where the two
  disagreed and only C/D evidence decided, the maps keep today's list (15 level alignments, listed
  in `docs/v3-research/derived-lists.md`). The 11 that remain are backed by A/B evidence or by the X5
  rule that an isometric stabiliser is level 1 and does not count. The contract test pins the full
  list (`ALL_CHANGES` = the 21 from §8.4 + `ADDITIONAL_CHANGES`).
- Proposal: append to the §8.4 list:
  - **flat barbell bench press, push-up:** upper chest becomes secondary (as the dumbbell bench press already has it);
  - **pec deck:** upper chest becomes secondary (both parts grew about equally in the 12-week trial);
  - **45° back extension:** upper back leaves secondary;
  - **standing overhead press, dip, push-up:** abs leave secondary (isometric, as in the pull-up);
  - **plank:** front delts, glutes and quads leave secondary (isometric stabilisers);
  - **lat pulldown:** traps become secondary (as in the pull-up).

  The §8.3 row-grade count (2 A, 26 B, 11 weak, 5 reasoning only) matches the maps: 2 A, 26 B and
  16 C, of which 8 are contested.
- Status: applied in 5f2f53e (the 11 changes are in `docs/V3-SPEC.md` §8.4)

## Network: PubMed and PMC answer with a bot check
- What: from this sandbox, `pubmed.ncbi.nlm.nih.gov` and `pmc.ncbi.nlm.nih.gov` return a
  proof-of-work bot-check page instead of the article, and `eutils.ncbi.nlm.nih.gov` returns 403.
- Where: the source spot-check of `src/data/anatomy/sources.ts` (V3-SPEC §12.1, the anatomy rows).
- Why: the spot-check had to rely on search-engine extracts of the abstracts. Every source read that
  way is marked `verified: 'abstract'` or `'secondary'` with a `recheck` note. Nothing was worked around.
- Proposal: re-run the spot-check from a machine that can open PubMed (the sources with a `recheck`
  field first), or allow the NCBI E-utilities host for this environment. No code change.
- Status: open

## `DiagramSpec` pose gains an optional anatomy `mode` (V3-SPEC §8.1 API, §10.3 row 32)
- What: let a cue diagram ask for the muscle layer, so a still can show fibre direction.
- Where: `src/core/types.ts` (owned by the lead / integrator), the `pose` member of `DiagramSpec`.
- Why: `PoseStill` now takes `anatomy?: 'clay' | 'muscles' | 'work'` and the still cache key includes
  it (`src/demo3d/still/cache.ts`, clay keys unchanged); the diagram renderer can only pass it once
  the spec type carries it. ANA does not edit `src/core/**`.
- Proposal:
  ```ts
  // in DiagramSpec's pose variant
  /** The figure's look (V3-SPEC §8.1). Default 'clay'. */
  mode?: 'clay' | 'muscles' | 'work'
  ```
  and in `src/ui/diagrams/DiagramView.tsx` (its owner) pass `anatomy={spec.mode}` to `PoseStill`.
- Status: applied in 5455cd1 (`mode` on the pose variant, `anatomy={spec.mode}` in `DiagramView`, test `DiagramView.test.tsx`). The cue check accepts it since cacd0fb: `scripts/cue-rules.mjs` lists `mode` for a pose diagram and checks its value against `POSE_MODES` (clay, muscles, work; test `src/demo3d/still/poseMode.test.ts`, which also compares the list with the viewer's modes)

## V3-SPEC §8.1: the data texture is 80 × 40, not 80 × 32
- What: reword "an 80 × 32 RGBA8 data texture" to "80 × 40: the 80 × 32 work tiles, one row for the
  v2 groups and seven rows of static per-muscle parameters".
- Where: `docs/V3-SPEC.md` §8.1 "Work map" (owned by the lead).
- Why: §8.1 also moves `uPrim[22]` / `uSec[22]` into the texture; they need a row of their own (row 32:
  the clay highlight fades, or the group-level work map for muscles without a sheet yet). The static
  parameters sit in rows 33–38 so the shader needs no per-muscle uniforms at all: row 33 fibre-line
  count, tendon fractions and the deep flag; row 34 the head (band) count, band ends and groove width;
  row 35 the belly profile; rows 36–38 one row per head (architecture, pennation factor, raphe or
  compartment count, local or whole-muscle pattern); row 39 the box of a head that is not a whole-length
  band but has its own line of action (the medial head of the triceps), inside which the shader takes
  that head's own computed state (the 4th component of `uMuscleState`). The P1 heads (deltoid, triceps,
  quadriceps) each have their own architecture, so one row per muscle was not enough. Switching
  exercise still rewrites only rows 0–32 (about 10.5 KB); the whole texture is 12.8 KB.
- Proposal: the wording above. Code: `src/demo3d/anatomy/workTexture.ts`, `src/demo3d/anatomy/pattern.ts`.
- Status: applied in 5f2f53e (`docs/V3-SPEC.md` §8.1 says 80 × 40)

## Settings → Training: mount `AnatomySettings`
- What: the anatomy rows of Settings (V3-SPEC §10.3 row 31): "Count volume from the work map" with
  its change sheet, "What changes", and "Show reasoning-only splits".
- Where: `src/features/settings/SettingsPage.tsx` (integrator). The component is
  `src/features/settings/components/AnatomySettings.tsx`, strings in
  `src/features/settings/anatomyStrings.ts`.
- Why: nothing can turn `showReasoningSplits` or `volumeFromWorkMap` on until the rows are mounted.
  `AnatomySettings` renders rows only (and its sheet), so it goes inside the Training group, like
  `WorkoutScreenRow` inside Logging.
- Proposal:
  ```tsx
  import { AnatomySettings } from './components/AnatomySettings'
  // in the Training ListGroup, after the Tools row:
  <ListRow icon={<CalculatorIcon />} label={t.tools} description={t.toolsHelp} href={routes.tools()} />
  <AnatomySettings />
  ```
  Verified on a scratch copy with exactly this mount: `e2e/anatomy.spec.ts` "anatomy settings" passes
  (it skips itself until the rows are mounted). The volume switch only stores the flag; weekly volume
  follows it once the `WeeklyMuscleSets` request above is applied.
- Status: applied in 1f8ee34 (ANA-R mounted it, `SettingsPage.tsx` committed alone); the e2e test runs
  unskipped and finds the switch inside the Training group.


## Skull-crusher cue: "slightly past parallel" contradicts "above the hairline"
- What: the `lying-ez-bar-skull-crusher` cue gives two different bottoms in one paragraph. "Stop when
  the forearms are slightly past parallel to the floor" means about 76–91° of elbow flexion, because
  the arms are tilted 14° back. "A few centimetres above the hairline or slightly behind the head"
  needs about 120°, with the forearms about 45° past parallel.
- Where: `docs/research/cues/lying-ez-bar-skull-crusher.json`, the "lower to the hairline" cue (EN and
  HE). The clip is `src/demo3d/clips/lying-ez-bar-skull-crusher.ts`.
- Why: the clip-accuracy audit (V3-SPEC §8.8, `docs/v3-research/clip-audit.md` §5). The clip follows
  the hairline sentence, and its `elbowFlex end` check (76…91°) is waived until the text agrees.
- Proposal: keep the hairline, which gives the longer stretch the cue argues for, and reword the stop
  to "Stop when the forearms point clearly down past parallel, the bar a few centimetres above the
  hairline, and you feel a strong stretch in the back of the arm." Then the check becomes
  `elbowFlex end 110…130`, and the clip owner removes the waiver (`rom.test.ts` fails until then).
- Status: applied in 537c5f9 (cue text EN / HE and `src/data/exercises.generated.ts` regenerated). The waiver is gone since 8f9daf0 (W3-X04): the clip's bottom is checked at 110 to 130° of elbow flexion and sits at 122°

## Decline bench (improvised): feet on the floor force about 45° of hip extension
- What: the setup text has the feet "wide on the floor on either side of the plate stack, knees bent
  about 80–90°". With the bench's foot end about 31 cm up, the hip joint sits about 70 cm above the
  floor and the pelvis is 13° head-down. Even with vertical shins, the thigh drops about 27° below
  horizontal. The hip is then extended at least about 45° (computed), well past the normal 20–30°.
  Arching the back only moves that extension into the spine (about −40°).
- Where: `docs/research/cues/decline-barbell-bench-press.json`, the setup card and the
  "lock-feet-first" cue (EN and HE). The clip is `src/demo3d/clips/decline-barbell-bench-press.ts`.
- Why: the clip-accuracy audit (V3-SPEC §8.8, `docs/v3-research/clip-audit.md` §5). The clip's
  `hipFlex all` check (−30…125°) is waived because no pose that follows the setup text is inside the
  normal hip and spine ranges.
- Proposal: raise the feet for the improvised set-up. For example: "feet flat on a stable step or a
  second plate stack about as high as the first, on either side of the bench, knees bent about
  80–90° (or hook them under the rollers of a dedicated decline bench)". Raising the knees about
  30 cm brings the hip near neutral, at about 0–10° of extension (computed). The clip owner then
  re-poses the legs and props and removes the waiver.
- Status: applied in 537c5f9 (setup card, "lock-feet-first" cue and detail, EN / HE; `src/data/exercises.generated.ts` regenerated). The clip follows since 8f9daf0 (W3-X04): each foot stands on a second six-plate stack (`PlateStack`), the hip at −2° and the knees at 85°, and the waiver is gone

## Stretch stills: show them in the stretch hold and the Stretching list
- What: the stretch stills (V3-SPEC §9.7, decision 40 (א)) are committed: 53 WebP images (640 px,
  541 KB in all) for stretching.md §6.1 items 1–15 and 18–26, each side its own rendered pose, with
  `<StretchStill item side label size thumb />` (`src/demo3d/still/StretchStill.tsx`) and the lookup
  `stretchStill(id, side)` (`src/demo3d/still/stretchStills.ts`). Nothing shows them yet: when this
  lane finished there was no stretch catalogue, no Stretching screen and no still slot in the focus
  hold UI in the repo.
- Where: the focus hold UI's still slot for a stretch hold, and the Stretching screen's item list
  (the lanes that build them).
- Why: §9.7 puts a picture on every stretch with one (text only for items 16, 17 and 27–30).
- Proposal: in the hold, `<StretchStill item={exercise.id} side={set.side} label={name} size={320} />`;
  in a list row, `<StretchStill item={exercise.id} label={name} size={64} thumb />`. It renders
  nothing for a text-only or unknown item, so it can be placed unconditionally. The ids it knows are
  the research slugs (`cross-body-shoulder`, `half-kneeling-hip-flexor` …, list in
  `STRETCH_STILL_ITEMS`) and the item numbers; if the catalogue uses other ids, add one row per id to
  `STRETCH_STILL_ALIASES`. Items 3, 4, 7, 24 and 25 are drawn as the owner's no-equipment versions
  (wall instead of the door frame, floor instead of the bench, hands behind the thigh instead of a
  strap, a wall instead of a band, the pull-apart without a band; 18 and 19 with a hand on a wall),
  so their text should name the same set-up. The stretched muscle is tinted `#0099a0`, distinct from
  the working accent; if a legend is shown, it can say "stretched". After a change to the poses
  (`src/demo3d/clips/stretch`) or to the anatomy layer (for example the SCAP back muscles: item 4,
  the lats, is drawn in the clay look with a tint until the layer draws them), regenerate with
  `node scripts/stretch-stills.mjs` (its own Vite on port 5235) and commit the images and
  `stretchStills.data.ts`.
- Status: applied in e72cb5a and a44cf55 (`StretchStill` in the Stretching list, the routine page, the item sheet and the focus hold; stills show in `e2e/stretch-screens.spec.ts`). Regenerated in cb4181f after the last muscles (W3-X05): item 4 now draws the latissimus regions, the teres major and the long triceps head in the work-map look instead of clay

## Hip skinning: the torso's bottom cap swings out behind the hips in deep hip flexion
- What: with the hip flexed past about 90° and the knees nearly straight (the Romanian deadlift's
  bottom, t ≈ 0.5; the 45° back extension's bottom; the conventional deadlift's floor position), the
  torso mesh's bottom cap stretches back behind the hips into a pale dome. The cap is the torso's
  vertices at bind y ≈ 0.84–0.87, in all sectors, including the front and the sides. At the bind
  pose they sit inside the legs. Linear blend skinning between the pelvis and the thighs carries them
  out behind the buttocks, where no muscle can be drawn: the gluteus maximus sheet and its new
  leg-skin patch end at the real buttock and the top of the thigh. Painting those sectors would put
  the gluteus on the front and side of the cap in every other pose.
- Where: `src/demo3d/rig/body.ts`, the skin weights of the torso's bottom cap (the hip blend). It is
  seen in `?sheet=romanian-deadlift&anatomy=muscles` (side and back views at t = 0.5) and in
  `?sheet=back-extension-45`.
- Why: V3-SPEC §8.7 #1 and #3 at the bottom of the hinges: the clay between the buttock and the
  hamstrings should read as the gluteal fold, not as a bare dome. The anatomy layer cannot fix it
  without drawing on skin that is not there.
- Proposal: either (a) weight the cap's lower ring (bind y < 0.87) fully to the pelvis and pull it
  up and in, so it stays inside the thigh tops in flexion, or (b) add a corrective for hip flexion
  past 70°: the cap's back half follows the thigh's flexion by about half and is pushed forward
  along the pelvis' −z by the overlap. Either way, re-run `npx vitest run src/demo3d/anatomy` (the
  seam and outline tests measure the gluteus against the torso and leg meshes) and the clip
  consistency tests.
- Status: open

## Anatomy bake: over the 200 ms budget; precompute it or take it off the first frame
- What: the bake (muscle sheets, projection onto the skin, slot packing) runs on the main thread when
  the mannequin geometry is first built, in every mode, Clay included. Measured after P5c (35
  sheets): Chromium on the build container, cold page load, 300 to 360 ms (the whole geometry build
  470 to 530 ms); at 4× CPU throttling (a rough mid-range phone) 1.0 to 1.1 s. Node, warm: 220 to
  260 ms, against 160 to 235 ms before the five arm sheets (about +20 %). In Chromium the
  projection is about two thirds of it, the slot packing a fifth, building the sheets the rest. The phone budget is 200 ms (V3-SPEC
  §8.6), and it was already over before P5c.
- Where: `src/demo3d/rig/body.ts` (`buildMannequinGeometry`, the bake passes and `bakeSlots`);
  `src/demo3d/anatomy/bake.ts`; for option (a) also a generator under `scripts/` and the build.
- Why: V3-SPEC §8.6 "Bake ≤ 200 ms, else move it to a build-time binary (~0.3–0.4 MB)"; §8.7 #6.
  Since phase 5 the work map is the exercise page's default view, so the baked layer is what the page
  shows first.
- Proposal: (a) the spec's fallback: a script bakes once at build time and writes the four slot
  attributes (39,455 vertices × 24 B = 0.95 MB raw, about 0.3 to 0.4 MB compressed) next to a hash
  of `MUSCLE_DEFS`, the skin parameters and the vertex count; `buildMannequinGeometry` uses them when
  the hash matches and bakes otherwise (dev, tests). This adds a runtime asset, which §8.6 lists as
  "none", so it needs the owner's or the integrator's call. Or (b), no asset: build the geometry with
  empty slot attributes (clay draws at once), run the bake in a Web Worker (it is pure arithmetic on
  typed arrays) and upload the attributes when it posts back, about 0.3 to 1 s later on a phone. (b)
  stays in the anatomy lane; (a) needs the scripts lane. Either way, re-run
  `npx vitest run src/demo3d/anatomy` and measure `window.__anatomyBake` on the phone.
- Status: applied in 66f4a99 (option b; no asset). The first build is the clay geometry (no sheets,
  no projection, empty slot attributes) and draws at once; `bakeAnatomy` runs in a Web Worker
  (`src/demo3d/rig/bake.worker.ts`, 203 kB, 60 kB gzip, precached) and posts typed arrays back; the
  main thread copies them in and the relief and colours come in over 450 ms (at once under reduced
  motion). Production build, Chromium on the build container, cold, 3 runs each (before → after): the
  main-thread task that builds the figure 580 to 778 ms → 194 to 219 ms at 1×, 2088 to 2349 ms → 699
  to 880 ms at 4×; main-thread bake time 0 (landing 4 to 14 ms); the clay build alone 145 to 213 ms at
  1×, 512 to 701 ms at 4× (the v2 cost, not the bake). Guarded by `src/demo3d/rig/anatomyBake.test.ts`
  (the clay build runs no bake and costs under 0.7 of the in-place build in the same process; the
  worker's result equals the in-place bake bit for bit; landing under a tenth of the bake). The phone
  figure is still a device check (`window.__anatomyBake` in the dev harness: `clayMs`, `applyMs`,
  `landedMs`)

## Bent-over row cue: "at this point your forearms stay nearly vertical" is not reachable at the cued torso angle
- What: the `barbell-bent-over-row` cues "pull-to-belly" ("At this point your forearms stay nearly
  vertical") and "elbows-back" ("at the top ... your forearms are roughly perpendicular to the floor")
  describe a top position a lifter of normal proportions cannot reach with the torso at the cued
  45–60° from vertical and the bar on the upper belly.
- Where: `docs/research/cues/barbell-bent-over-row.json`, the two cues above (EN and HE). The clip is
  `src/demo3d/clips/barbell-bent-over-row.ts`; its `forearmIncline end` check (0…10°) stays waived.
- Why: with the segment lengths of Winter (2009; upper arm 0.186 H, forearm 0.146 H), the point a
  forearm length straight above a bar on the upper belly lies only 15–20 cm from the shoulder joint at
  a 45–60° lean, so no 33 cm upper arm puts the elbow there: at the touch point the forearm tilts
  about 35° (the rig, computed over the whole elbow circle). It is vertical only with the torso near
  horizontal. The forearms are near vertical where the pull starts (7.4°, now checked).
- Proposal: "pull-to-belly": "The forearms stay close to vertical through the pull; as the bar reaches
  your belly the elbows pass your torso and the forearms tilt a little." "elbows-back" self-check: "at
  the top your elbows are above the line of your back." Then the clip owner replaces the waived check
  with the pull-start check alone and removes the waiver in `src/demo3d/rom.test.ts`.
- Status: open (the waiver cites the reason, `winter2009` in `src/demo3d/clips/rom-sources.ts`)
