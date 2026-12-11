# T-W1 integration notes (tennis engine + key map)

Branch `tennis-tw` (worktree /home/user/wt-tw), on top of 15ef69982614de8831ed988810d41f46826918d7, six signed commits (the last two from the review pass):

| Commit | Files |
|---|---|
| a77b7d3 the scoring engine as a pure module | `workout-app/garmin/source/Tennis.mc` |
| 0b8bcad engine tests, a 2,000-match fuzz and the shared golden fixture | `workout-app/garmin/tools/tennis.test.mjs`, `workout-app/garmin/tools/fixtures/tennis-golden.json` |
| 77f4e14 the key map and key rules as a pure module | `workout-app/garmin/source/TennisMap.mc` |
| fadf509 key map tests | `workout-app/garmin/tools/tennis-map.test.mjs` |
| 4c558cb a wrist bend never opens the menu; one pending hold per key | `TennisMap.mc`, `tennis-map.test.mjs` |
| f4625ec say what the negative-timer key test covers | `tennis-map.test.mjs` |

New files only. `check.mjs`, `check-mutations.mjs` and `mc-module.mjs` were not edited: both modules load through `mc-module.mjs` as it is.

## 1. The list edits for check.mjs and check-mutations.mjs (after W2a merges)

The exact edit is in `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tw1-check-lists.patch`. It applies cleanly to the files at 15ef699 (`git apply --check` passes on tennis-tw). If W2a has changed those lines, make the same three edits by hand:

1. **check.mjs, section 8 test list.** Add the two tennis tests to the list:
   ```js
   for (const [test, file] of [['tools/button-map.test.mjs', 'ButtonMap.mc'], ['tools/menu-model.test.mjs', 'MenuModel.mc'], ['tools/auto-edge.test.mjs', 'AutoEdge.mc'],
     ['tools/tennis.test.mjs', 'Tennis.mc'], ['tools/tennis-map.test.mjs', 'TennisMap.mc']]) {
   ```
   The patch also adds a line about them to the section 8 comment in the file header.
2. **check-mutations.mjs, MUTATIONS.** Add 18 tennis entries before `// Resources, manifest, brackets` (see the patch). Each anchor occurs once in its file.
3. **check-mutations.mjs, `check()`.** Pass `env: { ...process.env, TENNIS_FUZZ_MATCHES: '300' }` to the `spawnSync` of check.mjs. Every mutation then runs a 300-match fuzz instead of 2,000. A plain `check.mjs` (and CI) still runs all 2,000.

**Checked on a scratch copy of the app with the patch applied:**
- `check.mjs` passes in 0.59 s; it took 0.17 s before the tennis tests were listed.
- `check-mutations.mjs` reports "all 84 mutations caught" (the 66 existing plus 18 tennis), in about 45 s. (Review pass, 11 December: the bend mutation was re-anchored after the TennisMap fix below, and two were added.)

Order matters: the mutations are caught only once the tests are in check.mjs's list.

**Manual mutation run, beyond the 16 in the patch:**
- Of 50 hand mutations (one rule broken at a time), the tests catch all 48 that change behaviour.
- The other 2 are equivalent mutants:
  - `S_SRV = 1 - S_SRV` instead of `1 - S_TBF` in `tiebreakWon`. In a tiebreak `S_SRV == S_TBF` always holds, and the fuzz checks it.
  - A dead `KS_HOLD = -1` in the bend branch, which was then removed.
- The mutation list is `/tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tw1/mutations.json`, and its runner is `.../scratchpad/tw1/mutate.mjs`.

## 2. Test numbers
- `node workout-app/garmin/tools/tennis.test.mjs`:
  - 214,618 checks;
  - the fuzz runs 2,000 matches, 212,298 steps (about 20,700 undos, 620 redos and 6,700 refused presses after the end), in 0.3–0.5 s;
  - the whole file takes about 0.4 s.
- `node workout-app/garmin/tools/tennis-map.test.mjs`: 3,007 cells and key rules checked, in under 0.1 s.
- `TENNIS_FUZZ_MATCHES=<n>` sets the fuzz size. Below 2,000, the check that the fuzz reaches match tiebreaks, tiebreak sets and long sets is skipped.

## 3. CI compile
After the review fix: compile-only try `tw1-review-1796947903`, run 48679377565: **success** (same checks; no new warnings).

Before it: compile-only try `tw1-engine-b`, run 48676372516: **success**.
- `check.mjs` is clean.
- `monkeyc` builds the app for epix2pro51mm, epix2pro47mm and epix2pro42mm, and the he and en galleries.
- The new files raise no warnings. The only warnings are the two old ones in Gallery.mc.

An earlier try, `tw1-engine-a` (run 48675036750), also succeeded.

## 4. Where the code differs from the design, and why
1. **`S_RSV` (index 15) is now `S_N`, the number of log entries applied.** The design wants `S_CK` set to "the log length after this point" at a set end. `apply` has no other way to know the log length. A full replay of log[0..n) gives `S_N == n`, and a checkpoint copy carries it.
2. **`replay(fmt, st, log, at, n)` returns the events of the last entry it applied** (0 when none), as §3.5 needs, and changes `st` in place. The API table said it returns `st`, but the caller already holds that array.
3. **`side(fmt, st)` takes `fmt`.** Without it, the no-ad deciding point at 3-3 (receiver's choice, 2) cannot be told from an advantage deuce at 3-3 (right, 0).
4. **`sets(st)`.**
   - The current set is included when it has games, or tiebreak points.
   - A 7-point tiebreak in progress shows as `[6, 6, tbm, tbo, 3]`.
   - A match tiebreak in progress shows as `[0, 0, tbm, tbo, 3]`. The design said "when it has games", but a match tiebreak has none.
   - The golden fixture pins the score text for that row: "6-4 3-6 5-3".
5. **A set end that ends the match raises only `E_SET | E_MATCH`.** It gets no `E_ENDS` or `E_SETBREAK`, because there is no changeover after the match, and `rest()` gives 0 for any `E_MATCH`. Every other set end follows §3.3 exactly.
6. **After the match, `apply` refuses everything:** `L_SWAP` and unknown codes as well as points. The state stays unchanged in every case.
7. **A tiebreak win also raises `E_GAME`.** The tiebreak counts as the set's last game, 7-6 or 1-0. For haptics, take the highest flag.
8. **TennisMap API.**
   - The physical keys are `K_UP`, `K_DOWN`, `K_START` and `K_BACK`. TennisDelegate maps `KEY_UP`, `KEY_DOWN`, `KEY_ENTER` and `KEY_ESC` to them.
   - `act(screen, key, held, wrist, flags)` takes two flags:
     - `FL_UNDO`: PLAY has something to undo; without it, undo is nope.
     - `FL_OPEN`: RESULT came from an early end; without it, UP and DOWN are nope.
   - `act` never returns `A_NONE`.
   - The key-rule functions take `(ks, key, now, screen, wrist, flags)`. They are `keyDown`, `keyRelease` (for onKeyReleased and for every release behaviour: onSelect, onBack, onNextPage, onPreviousPage), `keyFallback` (onKey), `holdDue(ks, now, screen, wrist, flags)` (tick), `bendRevert`, `leave(ks, now)` and `leaveDue(ks, now)` (tick).
   - `fresh()` makes the key state once per app run, and `enter(ks, now)` runs when TennisView becomes the top view.
   - `keyDown` can return `A_WAIT`: the menu key went down and nothing happens yet, so no buzz.
   - `keyDown` can also return `A_BEND`: redo the entry just undone, buzz nope, and drop the undo toast. A bend whose BACK made no undo (nothing to undo yet, or BACK's hold had not finished) returns `A_NOPE` instead.
   - A press that returns `A_LEAVE` starts the deferred exit by itself. Call `leave()` for SAVED's 60 s timeout and for `yieldToPhone()`.
9. **A hold counts by its length, not by tick phase.** A release 600 ms or more after the key went down opens the menu, even if the 250 ms tick has not seen the hold yet. A release before 600 ms shows the key map. The design said a release before the tick opens the menu shows the key map, which would make a 0.7 s press depend on the tick phase.
10. **Added the mirror case of the wrist-bend guard.** If START goes down first and BACK follows within 150 ms on PLAY, BACK gets nope (no undo) and START's release shows no key map. The design covered only BACK first; a bend presses both buttons in either order.
    - Review fix (11 December): a bend is told by BACK's key-down, not by the undo it made. START down while BACK is down, or within 150 ms of BACK's key-down with no other key in between, never starts a hold, so a long bend cannot open the menu even when there was nothing to undo.
11. **No press acts while a deferred exit waits.** `keyDown` returns `A_NONE` then, and still tracks the press so the pop waits for its release. Otherwise an UP inside the 300 ms after BACK on SETUP would start a match while tennis is closing.
12. **`UNDO_HOLD_MS` (0) is the §8 fallback as one constant.** Above 0, BACK on PLAY undoes only after a hold of that length, and a short BACK is nope.
    - Review fix (11 December): each key now has its own pending hold (`KS_HOLD + key`, `KS_HOLD_AT + key`). With one shared slot, raising the constant let START overwrite BACK's hold, so a BACK-then-START bend held 0.6 s opened the menu.
    - tennis-map.test.mjs loads a copy of the module at 400 and runs the hold, bend and pairing rules there too. Raising the constant in the source still needs the PLAY BACK cells of the table test (short nope, held undo) and the "only the menu key holds" row changed.

## 5. Notes for T-W2a (TennisRun / TennisDelegate)
- **Undo replay start.** Replay from the last checkpoint whose index is *below* `n`, or from index 0 when `n` is 0. When `n` is exactly a set start, that means one set earlier.
  - That way `replay` returns the events of entry `n − 1`, and undoing the first point of a set brings back the set-end toast and the changeover.
  - Keep the set-start checkpoint itself in the list: drop only checkpoints with index > n, as the design says.
  - The test model `Match.rebuild()` in tennis.test.mjs does exactly this, and the fuzz checks it against a full replay at every step.
- **Checkpoints:** take one on `E_SET` without `E_MATCH`, as `[st[S_CK], copy(st)]`. A best of 3 then holds at most 3, counting `init`.
  - The wrist-bend redo of a set point: the undo dropped that set's checkpoint, so push it again when the redo's events carry `E_SET` without `E_MATCH`. The state is right either way, but without it the next undos replay two sets instead of one.
- **Key state:** `ks` is opaque to TennisRun: make it with `fresh()` and pass it to the key-rule functions; its layout (now 27 slots) may change.
- **Do not log a refused press.** `apply` returns `E_REFUSED` and changes nothing; buzz nope.
- **Menu on fallback firmware.** On a firmware that never sends onKeyPressed, the menu key arrives only as a short press through onKey, which gives the key map, so the menu cannot be reached by a hold. This is the same as the design; the epix Pro sends onKeyPressed.
- **Phone formatter check in tennis.test.mjs.** If `workout-app/src/core/tennisScore.ts` exists and loads in Node 22 (type stripping), the test also checks its `formatScore(g)` against each fixture `score`.
  - If the file does not load (for example an import without an extension), the test prints a note and goes on; vitest covers it then.
  - The phone lane (T-J) should use `workout-app/garmin/tools/fixtures/tennis-golden.json` as its golden: `cases[].g` → `cases[].score`.
