# Report: tennis-T-J-phone-js-review

T-J adversarial review: worktree /home/user/wt-tj, branch tennis-tj, base 15ef699. The builder's 10 commits (e7c9930..44aa519) were reviewed. All my fixes and their tests are in one signed commit:
b23a2f0 "Tennis on the watch (phone): review fixes for duplicates, deletes, calories and malformed input". It ends with the two required trailers; nothing was pushed, tagged or merged. 10 files changed, +436/−63. The working tree is clean apart from untracked node_modules.

Final checks, all run after the commit:
- `npx tsc -b`: pass.
- `CI=1 npx vitest run --maxWorkers=2`, full suite once: 167 files, 2456 tests, all pass.
- e2e, built bundle served with `vite preview --port 5342` and `E2E_BASE_URL=http://localhost:5342/` (the config hardcodes 4318). I stopped the server afterwards and port 5342 is free.
  - phone-390, specs tennis-watch, tennis-hr, activities, imports, backup, settings: 25 passed, 16 skipped. The skips are the screenshot gallery tests, which run only when a screenshot folder is set.
  - phone-360, all `@small` tests across every spec: 22 passed, 2 skipped (the focus-preview screenshot tests). This includes the tennis-watch he @small test.
- Proof the new tests catch the defects: with my src changes stashed, 12 of the new regression tests failed. The control tests and the 3.0.1 upgrade test passed both with and without the fixes. A temporary fuzz of fitTennis/mergeFitSets against the reference engine also passed: 1500 two-part and 1500 three-part cases. That temporary file was deleted.

## Defects confirmed and fixed (regression tests in src/features/activities/tennisWatch.test.ts, "review:" blocks)

a) **Duplicate after a revision or a later FIT part.** When a revision (upsert steps 2–3) or a later FIT part made a match longer, a Health Connect or imported row that now lay inside it stayed as a second entry.
   - Fix: new `absorbIntoMatch`/`absorbAll` in tennisWatchMatch.ts. It runs after a revision update and after a later FIT part (`backfillMatch` in imports/apply.ts). It absorbs imported tennis or generic rows with ≥50% of their own span inside the match; rows with owner fields stay.

b) **Keep made the next revision a duplicate and lost the heart rate.** Keep (`keepImported`) moved `watch:<mid>` into `externalKey` and set source 'fit' or 'manual'. Steps 2–3 and the HR drain looked only in `importKeys`, so the next revision created a duplicate and the HR lost its owner.
   - Fix: `keepImported` keeps `watch:` keys in `importKeys` and keeps source 'watch'.
   - New helper `heldMatchRow` and the drain's `watchOwner` look in both fields through `hasKey`. Rows already written by an older Keep are therefore found too.

c) **A deleted "Spotter Tennis" entry came back.** Deleting a Health Connect "Spotter Tennis" entry (`tennis.watchPending`) let the later summary or FIT file bring the match back.
   - Fix, delete side: `watchMatchKeys` (core/activities.ts) also writes `wspan:<startSec>-<endSec>` for pending rows; undo removes it.
   - Fix, import side: new `inDismissedSpan` in core/tennisScore.ts. It is checked in sync step 1 and in importDedupe's FIT tennis branch and rule 2w.
   - An ordinary deleted import still writes no span.

d) **Rule 3 could merge over a watch match** (same start ±60 s), overwriting its time, metrics and source.
   - Fix: when the existing row is a watch match, rule 3 now returns `backfill-activity`.

e) **The HR drain replaced whole-match numbers.** It overwrote the summary's hrAvg/hrMax with partial stream stats, and it dropped `metrics.modifiedAt`, which caused a re-merge on every Health Connect read.
   - Fix: new `drainedMetrics` in tennisWatchDrain.ts keeps hrAvg, hrMax and modifiedAt.

f) **A drained FIT-made match showed the stream's partial kcal** (80 shown instead of 380).
   - Fix: `drainedMetrics` keeps the larger kcalTotal. When the parts' kc sum is below the total, it strips kc from the parts so `metricsKcal` shows the total.

g) **A later FIT part did not add its kcal or HR.**
   - Fix: `laterFitPart` now returns merged metrics:
     - kcal is summed (kcalActive only when both parts have it);
     - max HR is the higher of the two;
     - average HR is weighted by duration;
     - a Garmin part is appended.

h) **The sync pass was not robust.**
   - Faults:
     - one throwing upsert aborted the whole pass;
     - a summary whose `v` differed from the listed `v` was still acknowledged;
     - `du` could be longer than the match span;
     - a part with `g` 0 was accepted.
   - Fix:
     - the upsert is wrapped in try/catch: a failed summary is skipped without acknowledgement and the loop continues;
     - a `v` mismatch counts as bad and is not acknowledged;
     - `parseSummary` clamps `du` to `b − a` and refuses `g < 1`.

i) **Unknown tennis result crashed History.** A backup with an unknown `tennis.result` crashed the History row lookup (`TENNIS_RESULT_NAMES[x][locale]`). This was pre-existing and is now hardened.
   - Fix: the backup check in core/backupShape.ts now validates `result`: won, lost or unfinished.
   - The repair string (droppedTennisFields, settings/strings.ts) was reworded in en and he to say the score details will be left out. It renders as a block span that wraps, so it is not cut at 360 px.

Also tested: the 3.0.1 schema upgrade. The test opens a raw Dexie database at v1–v3 with old-shape tennis rows, HR and a dismissed cursor. It reopens with the app schema (version 3, no migration needed, T-J made no schema change); all data is intact and a summary merges into it.

## Reviewed and found sound (no change)
- Native event and parse contract (`parseMatches`/`parseMatchEvent`): every call is caught; malformed input never throws and never writes.
- ScoreText bidi: `<bdi dir="ltr">` with one span per token. The he 360 screenshot reads "6–4 3–6 10–8" left to right.
- Timezone and date handling: no defect found.
- The builder's e2e spec checks real behaviour: token order, no duplicate after an HC import, acknowledgements.

## Rejected or accepted, with reasons
- The builder's deviations 1–8 stay as reported. They are documented design choices, not defects.
- The native HR file of a match that never gets a row: the drain keeps it 3 days unacknowledged and then never drains it. This is native-side cleanup, noted for the native lane.
- A bad summary is never acknowledged. This is by design (kept for diagnostics); native should cap or expire it.
- The review "add" answer for a record inside a dismissed span adds it. That is the owner's explicit choice.
- A summary without ha/hm keeps the first drain's HR stats. This is a rare, harmless stale edge.
- `laterFitPart` leaves part 1 without kc in `metrics.garmin`. It matters only for source 'fit', which ignores parts.

## Docs
Review notes were appended as section 8 of /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tj-docs-to-add.md:
- native `ackTennisMatch` must delete the stored file only when its v ≤ the acknowledged v;
- `wspan:` for deleted pending rows;
- Keep keeps `watch:` keys and source 'watch';
- absorption on revisions and later FIT parts;
- what the drain keeps;
- the rule 3 redirect;
- the backup result check and the reworded strings;
- the upgrade test;
- the native-side gaps.

docs/DECISIONS.md and docs/V3-*.md were not touched.

Files changed (all under /home/user/wt-tj/workout-app/src):
- core/activities.ts
- core/backupShape.ts
- core/importDedupe.ts
- core/tennisScore.ts
- features/activities/tennisWatch.test.ts
- features/activities/tennisWatchDrain.ts
- features/activities/tennisWatchMatch.ts
- features/activities/tennisWatchSync.ts
- features/imports/apply.ts
- features/settings/strings.ts
