# Report: tennis-T-W1-engine-build

T-W1 (tennis engine and key map) is done. The tests pass, CI compiles the app with the new files, and four signed commits are on branch tennis-tw in /home/user/wt-tw (nothing pushed).

**Commits** (new files only; check.mjs, check-mutations.mjs and mc-module.mjs are untouched, and both modules load through mc-module.mjs as it is):
- a77b7d3 `workout-app/garmin/source/Tennis.mc`: the pure scoring engine.
- 0b8bcad `workout-app/garmin/tools/tennis.test.mjs` and `workout-app/garmin/tools/fixtures/tennis-golden.json`: the engine tests and the shared golden fixture.
  - The fixture has six cases, including "6-4 3-6 10-8", "7-6(5) 6-3", "6-7(4) 6-4 7-6(10)" and two unfinished matches. Each has the summary fields `f`, `log`, `pn`, `pl`, `g`, `r`, `pw` and the expected `score` text.
  - The phone lane can use `cases[].g` → `cases[].score` as its golden.
- 77f4e14 `workout-app/garmin/source/TennisMap.mc`: the press table for both wrists, plus the key rules (pairing of a press's events, fallback, hold, wrist-bend guard, deferred exit).
- fadf509 `workout-app/garmin/tools/tennis-map.test.mjs`.

**Tests**
- `tennis.test.mjs`: 214,618 checks covering every case in the design's test plan (§3.6). The 2,000-match fuzz (212k steps, about 10% undos, plus redos) runs in 0.3–0.5 s; the whole file takes about 0.4 s.
- `tennis-map.test.mjs`: 3,007 cells and key rules checked, in under 0.1 s.
- The full vitest suite passed: 163 files, 2,386 tests.
- **Mutation run:** I broke one rule at a time 50 times by hand.
  - The tests catch all 48 that change behaviour.
  - The other 2 change nothing. One is a dead line I then removed. In the other, `S_SRV` always equals `S_TBF` during a tiebreak, which the fuzz checks.
  - One miss was real: no test checked the serving side at an advantage deuce, so I added that test.

**CI compile-only tries**
- Run 48676372516 (`tw1-engine-b`, the final diff): **success**. check.mjs is clean, and the app builds for epix2pro51mm, epix2pro47mm and epix2pro42mm, as do both galleries.
- The new files raise no warnings; the only warnings are the two old ones in Gallery.mc.
- An earlier try, 48675036750 (`tw1-engine-a`), also succeeded.

**Deviations from the design** (details in the notes file):
1. The reserved state slot 15 is now `S_N`, the count of log entries applied. Without it, `apply` cannot set the set checkpoint index to the log length.
2. `replay` returns the events of the last entry it applied, as the undo section (§3.5) needs, instead of the state. It changes the state in place, so the caller already has it.
3. `side` takes the format too; without it, no-ad 3-3 can't be told from an advantage deuce.
4. `sets()` also lists a match tiebreak in progress, as `[0,0,tbm,tbo,3]`, shown as "5-3". The design said only a set with games is listed, and a match tiebreak has none.
5. The set end that finishes the match raises only `E_SET | E_MATCH`: no change of ends and no set break. `rest()` gives 0 there.
6. After the match, server switches and unknown codes are refused as well as points.
7. A tiebreak win also raises `E_GAME`.
8. In TennisMap, `act` takes flags: one says PLAY has something to undo (otherwise nope), one says the result can still be changed. `keyDown` can also return `A_WAIT` and `A_BEND`.
9. A menu key held 600 ms or more opens the menu even if it is released before the 250 ms tick sees the hold, so the outcome doesn't depend on tick timing.
10. I added the mirror case of the wrist-bend guard: START first, then BACK within 150 ms, gives no undo and no key map.
11. No key acts while the deferred exit is waiting.
12. `UNDO_HOLD_MS` (0) implements the design's "undo only after a hold" fallback as a single constant.

**Needs the integrating lane, after W2a merges**
- An exact patch for check.mjs and check-mutations.mjs: `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tw1-check-lists.patch`.
  - It adds the two tests to check.mjs's list, 16 tennis mutations to check-mutations.mjs, and a 300-match fuzz for each mutation run.
  - It applies cleanly to 15ef699. On a scratch copy, check.mjs passes in 0.59 s and check-mutations reports all 82 mutations caught in 27 s.
- If `src/core/tennisScore.ts` exists and loads in Node, `tennis.test.mjs` also checks its `formatScore` against the fixture. If it doesn't load, the test prints a note and carries on.

**Notes paths**
- Integration notes, including advice for T-W2a on where an undo should start its replay: `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tw1-integration-notes.md`
- Docs to add: `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tw1-docs-to-add.md`
