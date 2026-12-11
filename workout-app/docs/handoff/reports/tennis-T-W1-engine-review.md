# Report: tennis-T-W1-engine-review

I reviewed T-W1 and found three real defects, all in `TennisMap.mc`. All three are fixed with tests in two signed commits on `tennis-tw` (nothing pushed). The scoring engine (`Tennis.mc`) matched my independent reference scorer over 40,000 matches with no disagreement. The final compile-only CI try is run **48679377565** (tag `tw1-review-1796947903`), and it is green.

**Confirmed defects, fixed in commit 4c558cb**
1. **A wrist bend could open the menu when there was nothing to undo** (default `UNDO_HOLD_MS` 0).
   - BACK on PLAY gives nope at the first point of a match. A START right after it still started a hold, so a bend held 0.6 s opened the menu, and the next UP moved the highlight instead of scoring. This is the phantom-menu case §9.1 was meant to remove.
   - Fix: a bend is now detected from BACK's key-down (BACK still down, or BACK went down less than 150 ms ago and was the last key pressed), not from the undo BACK made. The bend returns `A_BEND` if BACK made an undo and `A_NOPE` if not. Either way START gets no hold and shows no key map.
2. **The design's one-constant fallback broke the bend guard** (`UNDO_HOLD_MS` 400, design §8).
   - There was only one hold slot, so START overwrote BACK's pending hold. A BACK-then-START bend held 0.6 s opened the menu.
   - A short START during a BACK hold, or a BACK 150 ms or more into a START press, dropped the other press with no buzz.
   - Fix: each key now has its own pending hold, so the key-state layout grew from 19 to 27 slots. The tests now load a copy of the module at 400 and run the hold, bend and pairing rules against it.
3. **A key code outside 0..3 scored a point to the opponent** and wrote into other keys' slots. On the watch, −1 or 11 would crash. `keyDown`, `keyRelease` and `keyFallback` now ignore such keys.

The new tests fail on the old code: the bend cases (long, nothing to undo), the 400 ms fallback cases, the unknown keys and the state layout.

**Test fix (commit f4625ec):** the "timer wraps" key test only ran negative times. JavaScript cannot model Monkey C's 32-bit wrap, so the comment now says what the test actually covers. Every time comparison in the module is a difference, which is correct on the watch.

**Rejected, or not a defect**
- **Engine rules:** no defects. I checked ITF rules 5, 7, 10, 29 and Appendix V (scoring, server order, change of ends, rest breaks, no-ad), the tiebreak server pattern A B B A, and the match tiebreak's first server. I also checked who serves the first game after a tiebreak set, the ends at a set end (and again after game 1 of the next set), and the 90 s and 120 s breaks.
- **Monkey C pitfalls:** none found. Monkey C gives `&` and `|` different precedence from JavaScript, but every mixed use is in parentheses. The only division in the code divides exactly, there is no Long or null path and no array index out of range, and the packed log is at most 4^15 − 1, which fits in a Number.
- **Best of 5:** out of v1 by the design (§3.2 allows only 1 or 3, and §8 says so). The engine treats any value other than 1 as best of 3.
- **A wrist bend on RESULT presses START, which saves:** the design accepts this in §8.
- **Undo, replay and checkpoints:** correct. Replaying from the checkpoint below `n` gives the same state as the design's literal method, and the events match the reference at every step.
- **Golden fixture:** each case matches my reference on sets, result, points won, the packed log and the score text. It also matches the phone lane's `formatScore` in wt-tj, which I only read.
- **Other tests:** none pass trivially. The fuzz, the undo-to-start replay and the table tests all check real outcomes.

**Fuzz result**
- `review-ref/fuzz.mjs` replays random logs through the engine and my reference and compares, at every step: events, rest, score and labels, status, server and side, pressure, `sets()`, `S_CK`, `S_N`, and the result.
  - The matches cover all 16 combinations of sets, ad, tiebreak and match tiebreak, with random undos (up to 15%), redos and server switches.
  - Two runs of 20,000 matches each (about 2.0 million steps per run, about 307,000 undos, 6,100 redos and 83,000 refused presses in total) found 0 disagreements.
- To check the reference itself: it caught all 7 rule mutants I planted in a copy of the engine.
- `review-ref/mapfuzz.mjs` sends 20,000 random press sequences through the key rules. On the fixed code there are 0 problems at both 0 and 400 ms: one action per press, no hand-side key scores, and the menu opens only on a clean 0.6 s hold. The old code had 142 and 513 failures.

**Other checks**
- `tennis.test.mjs` passes with 214,618 checks; `tennis-map.test.mjs` passes with 3,222 (was 3,007).
- `check.mjs` is clean.
- The full vitest suite passes: 163 files, 2,386 tests.
- I updated the check-lists patch because one mutation's anchor text no longer exists after the fix, and added two new mutations, so there are now 18 tennis mutations. With the patch applied to a scratch copy, `check-mutations` reports all 84 mutations caught.

**For the integrating lane**
- The tennis watch lane that writes TennisRun has not started yet, so the key-state change is safe. TennisRun should treat `ks` as opaque.
- When the wrist-bend guard redoes an undone set point, TennisRun should push that set's checkpoint again. The state is right without it, but the next undos would replay two sets instead of one.

**Files**
- `/home/user/wt-tw/workout-app/garmin/source/TennisMap.mc`
- `/home/user/wt-tw/workout-app/garmin/tools/tennis-map.test.mjs`
- Updated: `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tw1-check-lists.patch`
- Updated: `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tw1-integration-notes.md`
- Updated: `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tw1-docs-to-add.md`
- Reference and fuzzers: `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/review-ref/` (`ref.mjs`, `fuzz.mjs`, `mapfuzz.mjs`, `fixture-check.mjs`)
