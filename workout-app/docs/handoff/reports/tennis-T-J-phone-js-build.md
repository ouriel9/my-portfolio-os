# Report: tennis-T-J-phone-js-build

T-J (tennis on the phone, JS) is finished on branch `tennis-tj` in /home/user/wt-tj. There are 10 signed commits, e7c9930..44aa519, on base 15ef699. Nothing was pushed, tagged or merged, and `node_modules` is untracked and left out. All checks pass: `npx tsc -b`, the full vitest suite (`CI=1 npx vitest run --maxWorkers=2`: 167 files, 2437 tests), and the e2e runs on phone-390 and phone-360.

**Files (all under workout-app/)**

New:
- `src/core/tennisScore.ts`: score formatting, summary check, FIT score fields, the `watch:` and `wspan:` keys, `watchMetricsKeep`.
- `src/core/__fixtures__/tennis-golden.json` and `tennisGolden.ts` (the golden match and its loader).
- `src/native/tennisWatch.ts`: the native bridge.
- `src/features/activities/`:
  - `tennisWatchMatch.ts`: upsert steps 2–6, `matchFromFit`, `laterFitPart`.
  - `tennisWatchSync.ts`: step 1, sync, ack.
  - `tennisWatchDrain.ts`: heart-rate owner resolution.
  - `TennisWatchSync.tsx`: runs the sync.
- `src/features/activities/components/ScoreText.tsx` and `TennisDetail.tsx`: the score display, set rows, points, format and the open-on-watch hint.
- Tests: `tennisScore.test.ts`, `src/native/tennisWatch.test.ts`, `src/features/activities/tennisWatch.test.ts`, `src/features/activities/components/TennisDetail.test.tsx`, `e2e/tennis-watch.spec.ts`.

Modified: `core/types.ts`, `backupShape.ts`, `activities.ts`, `importCursor.ts`, `importDedupe.ts`, `importMap.ts`, `heartRateStore.ts`, `fit/activity.ts`, `fit/candidates.ts`, `features/imports/apply.ts`, `ActivityRow.tsx`, `ActivityDetailPage.tsx`, `ActivitySheet.tsx`, `ActivityFormPage.tsx`, `lib/draft.ts`, `activities/strings.ts`.

**Tests and results**
- vitest: all of §7.6 is covered:
  - score formatting against the golden match;
  - the six upsert cases, two Health Connect parts absorbed into one entry, and a live phone timer;
  - the rule 1 redirect, the segment-0 merge, and dismissal by span with undo;
  - FIT part 1, then part 2, then the summary (ends as `from 'summary'`);
  - revisions keep owner fields; 2w for HC tennis, HC generic, FIT plus activity, FIT alone, and an unrelated overlap;
  - drain resolution (session, activity by id, by key, unknown `tw` kept, dropped after 3 days);
  - backup keep list and the tennis-field repair; `useHrEfforts` on a watch match; native bridge parsing.
- e2e `e2e/tennis-watch.spec.ts`, with a fake native store that fires the `'tennis'` event:
  - Hebrew row reads "6–4 3–6 10–8 · ניצחון" and each set token is further right than the one before; English row reads "· Won";
  - the detail shows sets, points and format;
  - a later Health Connect import does not duplicate the match; Start › Tennis offers the watch option.
- e2e runs, against `vite preview --port 5341` (`E2E_BASE_URL`; the config hardcodes port 4318):
  - phone-390: the new spec plus tennis-hr, activities, imports, workout, workout-flow, garmin-live and backup — 38 passed, 16 gallery tests skipped.
  - phone-360 (`@small` tests only): 6 passed.
  - I stopped the server I started.

**Native contract defined (JS side, plugin `WorkoutSession`)**
- `getTennisMatches()` returns `{matches:[{mid, v, json (text or object), bad?}]}`.
- `ackTennisMatch({mid, v})` returns `{ok?}`; native deletes the file and writes the tombstone.
- Event `'tennis'` carries `{mid, v}`.
- JS acknowledges with native's `v` once the row is written. It never acknowledges a summary that is `bad`, fails the check, or has a different `mid`. A `st:"live"` summary is ignored.
- E2E stand-in: `window.__spotterTennisWatch`.
- **Needed from T-N:** on restore, JS passes session ids, activity ids and every `tennis.watch.mid` to `drop(keepSids)`. Native `drop` must also keep every `^tw\d+$` sid, because JS cannot list matches whose summary has not arrived.

**Hunks in shared files**
- `features/focus/watchSync.ts` (+5): a non-session id goes to `drainWatchActivity` (dynamic import).
- `features/focus/WatchMetricsSync.tsx` (+3/−1): the resume drain also covers recent watch matches.
- `app/AppShell.tsx` (+9): mounts the sync lazily.
- `settings/components/DataSection.tsx` (+4/−2) and `settings/strings.ts` (+6): restore keep list and the repair string.
- `imports/components/TennisHrSetup.tsx` (+2/−1): the setup check counts a watch match.
- `activities/ActivityFormPage.tsx` (+4/−3): edit keeps the watch fields.
- `src/native/workoutSession.ts` was not touched.

**Deviations from the design**
1. No soft-merge offer is shown when a match lands next to a hand-logged or live phone entry, or when an absorbed part holds owner fields; those entries just stay.
2. `tennis.watchPending` is an extra key. It marks a "Spotter Tennis" import that has no summary yet and drives the hint.
3. Kcal from 2w is filled only when the row has neither total nor active kcal.
4. An earlier FIT part arriving after a later one does not change a FIT-derived score.
5. Editing a watch match: time, duration, heart rate and kcal are read-only, and the edit keeps sets, points and format. A retyped score hides the per-set rows.
6. Three design strings were reworded to D14, which forbids second person (the open-on-watch hint, the start steps, and the plural "you" form). There are extra format variants for one set, no-ad, no tiebreak and a full final set.
7. The "waiting for the Garmin import" hint was not built; §5.7 defines no string for it.
8. Golden fixture: the shared `garmin/tools/fixtures/tennis-golden.json` does not exist yet. The loader and the e2e spec read it first and fall back to `src/core/__fixtures__/tennis-golden.json`. The two must be unified at merge.

Everything the docs need is in `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tj-docs-to-add.md`.

**Screenshots** are in `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tj-shots/`. There are 48: he/en × dark/light × 360/412, each with history row, detail top, detail sets, detail with the hint, start sheet and start steps. To regenerate, run the spec with `TJ_SHOTS=<dir>`. I reviewed them and fixed two problems:
- The detail-top shot was captured before the page rendered; it now waits for the heading.
- The English watch answer started lowercase when it stood alone; it is now capitalised.

Nothing is cut, misaligned or bidi-flipped: Hebrew scores read left to right inside their own LTR span.
