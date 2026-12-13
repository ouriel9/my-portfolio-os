# STRETCH part 1: lane note from the lead (9 December 2026, 15:25 UTC)

Status: landed in 9e83990, 9840633, cf16dc5, 1d02f5a, ac59239, e72cb5a, 8c5e63e, b05c026, 22cf483, ef3285c, 40e3f4a, c392c6e, c6149ac, 37165a4, c0257a6, da01e3e, bceda57, 99b2048, 4ef8b1e, 89285e2, eda8a7b, ba4fcea (lane W2-S)

To save about an hour, the lead moved STRETCH part 1 (stretching data, routines and the screens outside
focus mode: the STR1 brief) to an earlier parallel lane, W2-S. That lane's agent replaces the status line
above with "Status: landed in <commits>" and puts its final report below it when it is done.

**If you are W2-F's STR1 agent (label `stretch:data+screens`):** do not build it again.
- While the status says "building", do not edit `src/data/stretch*.ts`, `src/features/stretching/**` or
  the stretch rows in shared files. Wait: every 4 minutes run `python3 -c 'import time; time.sleep(240)'`,
  then read this file and `git log --oneline -8`. Wait at most 2.5 hours.
- When it says "landed": verify only. Run `npx tsc -b`, `npx vitest run` on the stretch test files, and
  `e2e/stretch-screens.spec.ts` on your own port, and look at two or three of its screenshots. Fix only a
  real defect, in a small commit. Your final message is the report below plus your verification results.
- If it still says "building" after 2.5 hours, say so in your report and stop.

**If you are the W2-S agent:** this note is about you. Build STR1 in full, then update the status line and
add your report below, and commit this file last.


---

# Report of the early lane W2-S (STRETCH part 1)

## What was built

- **Data.** 30 stretch, mobility and drill items (`src/data/stretches.ts`), group `mobility`, kind
  `stretch | mobility | drill`, no equipment, empty primary and secondary (weekly volume never sees them),
  Hebrew (D14) and English, evidence-safe copy, "when to stop" per item, the no-equipment substitutions with
  the research doses unchanged. Five bundled routines (`src/data/stretchTemplates.ts`): T1 pre-tennis warm-up
  (guide only, no recording), T2-A and T2-B cool-downs, T3 mobility, Quick 5. Their times equal the research
  times (a test pins them within 5 %).
- **Pure modules** (`src/features/stretching/lib/`): `expand` (per-side sets, dominant first, PNF cycles as
  separate sets, extra dominant sets), `energy` (MET 2.3, warm-up 4.5, net kcal, plus or minus 35 %), `offer`
  (cool-down offer: bound workout "A"/"B" first, else the stretched-muscle overlap), `seed` (idempotent
  seeding, never overwrites edits, days or hidden; sleeper sync), `weekly` (seconds per target per side),
  `progression` (tight marks, weeks 3 to 6, hold +15 s up to 60 s, PNF cycles up to 3), `model` (dose
  sentences, meta line, every editor edit).
- **Start.** `startStretchSession(routineId, opts)` in `src/features/stretching/startStretch.ts`.
- **Screens.** `/stretching` (routines with stills, "This week" per area per side against a soft target of 5
  minutes, progression offers, hidden routines, "New routine"), `/stretching/:id` (items with stills, item
  sheet with how, when to stop and the no-equipment version, weekday chips, Start) and
  `/stretching/:id/edit` (rename, hold, sides policy, PNF cycles, reorder, add, remove, duplicate, hide a
  bundled routine or delete the lifter's own). First Start asks the dominant hand and the backhand once.
- **Train.** A "Stretching today" card under the lifting hero on all three hero screens and while a session
  runs (no Start buttons then), a stretch mark on the fixed-days strip and the rotation strip (filled = done,
  regular = planned; a planned past day shows nothing, never "missed"), with accessible phrases.
- **History.** A compact row for a stretch session (minutes, items, kcal, seconds per side of the trained
  areas), a cool-down folded as one line under its lifting session (no row and no calendar glyph of its own),
  the existing calendar glyph for a stand-alone stretch session.
- **Settings.** A "Stretching" group: link to the screen, dominant hand, backhand, the modified sleeper
  (opt-in, off, behind a sheet with the safety copy; turning it on adds it to the mobility routine, off removes
  it from every routine), the 3-2-1 ticks. The timer sounds rows were relabelled in 1d02f5a.

## Entry points for the STRETCH runtime agents

- `startStretchSession(routineId, { afterSessionId?, dominant?, now? }, db?)` returns
  `{ ok: true, session, resumed } | { ok: false, reason: 'no-routine' | 'empty' }`.
  `src/features/stretching/startStretch.ts` (pure `buildStretchSession` beside it). The session is
  `kind: 'stretch'`, `programId` and `workoutId` null, `routineId`, `templateId`, `afterSessionId`; each
  `SessionExercise` snapshots `pace`, `holdSec`, `transitionSec`, `pnfCycles` and `restSec` (the gap between
  sides); each `WorkoutSet` is one hold with `side` and `durationSec` = the planned hold until logged. A PNF
  cycle is its own set. `finishSession` works unchanged.
- Hook for UI: `useStartStretch()` (`useStartStretch.tsx`: asks the hand once, starts, navigates to the live
  route) and `HandSheet`.
- Cool-down offer: `offerCoolDown(routines, session, sets, lookup)` in `lib/offer.ts`, then
  `startStretchSession(routine.id, { afterSessionId: session.id })`.
- "Felt tight today" chips on the done view: `markFeltTight(targetIds)` in `lib/progression.ts`; the targets are
  `STRETCH_TARGETS` (`@/data/stretches`).
- Energy: `stretchEnergy({ durationSec, bodyweightKg, role })` in `lib/energy.ts`.
- Per-set labels: `expandSlot` / `StretchSet` in `lib/expand.ts` (side, `dominant`, `pnf: { cycle, of }`).
- Item data: `getStretchItem(id)`, `stretchMeta(id)` (dose, stop list, substitution, grade, opt-in),
  `isStretchItem`. The stills lookup is `stretchStill(id, side)` (`src/demo3d/still/stretchStills.ts`,
  component `StretchStill`), keyed by the same ids. The modified sleeper (`sleeper-modified`) is skipped by
  `buildStretchSession` while `settings.stretchSleeper` is false.
- Routes: `routes.stretching`, `routes.stretchRoutine(id, edit?)`.

## Item ids (research slugs, also the stills keys)

1 cross-body-shoulder, 2 sleeper-modified (opt-in), 3 doorway-pec-low, 4 kneeling-lat-bench, 5
half-kneeling-hip-flexor, 6 couch-stretch, 7 supine-hamstring, 8 figure-4, 9 calf-wall-straight, 10
calf-wall-bent, 11 wrist-flexor, 12 wrist-extensor, 13 thread-the-needle, 14 hip-90-90, 15 cossack-squat, 16
raise-court, 17 raise-easy, 18 leg-swing-sagittal, 19 leg-swing-frontal, 20 lunge-rotation, 21 arm-circles, 22
worlds-greatest, 23 inchworm, 24 band-er-0, 25 band-pull-apart, 26 single-leg-balance, 27 pogo, 28
split-step-sprint, 29 lateral-bound, 30 shadow-strokes. Routine ids: `routine-t1-pre-tennis`,
`routine-t2-a-cooldown`, `routine-t2-b-cooldown`, `routine-t3-mobility`, `routine-quick-5`.

## Assumptions

- No equipment (decision 32): every strap, band, bench, door-frame or weight item is its no-equipment version
  with the research dose unchanged (list in the header of `src/data/stretches.ts`); template times are unchanged.
- The Hebrew names were reviewed (decision 42): 13, 20, 14, 6, 30 and the six no-equipment renames, listed in
  the same header.
- The dominant hand defaults to right until answered; the first Start asks it.
- Bundled routines are seeded when the Stretching screen or a routine page opens (idempotent); the cool-down
  `offerAfter` binds once, at seed time, to the active program's workouts named "A" and "B".
- A folded cool-down gets no calendar glyph (like a linked warm-up); a stand-alone stretch session does.

## Tests and results

- New unit tests: `lib/expand.test.ts`, `lib/model.test.ts` (seed, energy, offer, progression, weekly, start),
  `lib/model.ui.test.ts` (dose, list, every editor edit), `src/features/schedule/scheduleStretch.test.ts`,
  `src/features/history/historyStretch.test.ts` (fold, calendar, summary).
- `npx tsc -b`: clean. `npx vitest run`: 141 files, 2012 tests, all passed.
- `e2e/stretch-screens.spec.ts` (port 5225, projects phone-390 and phone-360): 8 of 8 passed.
- Screenshots (he and en, dark and light, 360 and 412 px; list, routine, item sheet, editor, Settings group,
  Train card, History) in the lane scratch folder
  `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/v3w2s-str1/`
  (`<locale>-<theme>-<width>-<n>-<screen>.png`, 56 files). Fixed after looking: editor steppers stacked
  vertically (now full width), lower-case side names at the start of a line, no chevron on the Settings
  pickers, the cool-down fold repeating the word.

## Known gaps

- The Train "+" menu (activities lane, `ActivitySheet`) has no stretching row; the Train card and the Settings
  row are the entries. Requested below.
- The library "Stretching" chip and an item page in the library are not built (ANA lane). Requested below.
- A stretch session opens the generic `/history/:id` session page (sets with durations and sides); a dedicated
  stretch detail is not built.
- The "+ n" clause on the Train week and the History month header does not count stretch sessions (they are not
  activities); a stretch session is shown only by its mark.
- The live stretch screen, the done view (cool-down offer card, "felt tight" chips) and the watch are the
  runtime agents' (W2-F), not this lane.

## Requests filed

- ACT lane: add a "Stretching and mobility" row to the Train "+" sheet (`ActivitySheet` menu) linking to
  `routes.stretching`.
- ANA lane: a "Stretching" chip in the library filters and an item page for stretch items (`isStretchItem`,
  `stretchMeta`, `StretchStill`); the stretch items are deliberately excluded from `selectableExercises`.

## What the lead must verify

- On a real phone: the Train card and the strip marks on a day with a planned routine, Start from the card,
  the first-start hand sheet, and that the live screen opens for a `kind: 'stretch'` session (runtime lane).
- Settings: the sleeper switch asks first and a routine without the sleeper starts without it.
- The shared-file edits, each in its own commit: `routes.ts` (8c5e63e), `App.tsx` (b05c026), `SettingsPage.tsx`
  (22cf483), `train.ts` (c392c6e), `useTrain.ts` (c0257a6), `ScheduleStrip.tsx` (c6149ac), `TrainParts.tsx`
  (37165a4), `TrainPage.tsx` (bceda57), `history/lib/timeline.ts` (99b2048), `HistoryPage.tsx` (89285e2).
