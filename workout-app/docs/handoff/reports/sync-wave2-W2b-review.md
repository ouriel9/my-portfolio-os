# Report: sync-wave2-W2b-review

## W2b adversarial review: result

I found six defects. Five are confirmed and fixed. The sixth (D3) was real in the original code, but once D1 was fixed it can only happen at an exact timing boundary; its one-line fix is in anyway. All lane checks pass and the compile-only watch try succeeded.

The fixes are in one commit, **ffbf3a4** "Watch sync: review fixes (phone restart, syncP, End workout, sk -1)", on branch sync-w2b. It sits on top of 5fab71d, is signed, and ends with the two required trailer lines. Nothing was pushed.

Files changed:
- /home/user/wt-w2b/workout-app/garmin/source/Session.mc
- /home/user/wt-w2b/workout-app/garmin/tools/session.test.mjs
- /home/user/wt-w2b/workout-app/garmin/tools/check-mutations.mjs

The tests were written first. Against the old Session.mc, 13 of 116 checks failed, covering D1, D2, D3, D4, D5 and D6. More assertions were added afterwards to catch the new mutations.

### Confirmed defects (all fixed)

**D1. A phone restart lost every pending press.** This breaks design T7 ("no lost press ... a phone restart").
- **Cause:** the phone keeps watch levels only in memory (`GarminLink.Levels`). After a restart it strips the v4 keys until a message carries `ws`. The watch's first state without `cy` then cleared `_pend` and switched to legacy.
- **Fix:** while presses are pending, a state without `cy` keeps them. The list is sent again at once; it carries `ws`, so the phone raises the level and acknowledges. The watch only goes legacy after states without `cy` have lasted `LEGACY_WAIT_MS` = 10 s (`_noCyAt`). Any v4 state restarts that wait. With nothing pending, it goes legacy at once and sends a hello.
- **Tests:**
  - "one state without cy (a restarted phone) keeps the presses ..." (it also covers a second restart later);
  - "without presses pending ... legacy at once, and a hello";
  - the rewritten "back to a phone without cy" test.

**D2. syncP was deleted when the app exited again before any state arrived.** Presses restored from the last run were lost. `syncSave` checked `_v4` only.
- **Fix:** it now checks `(_v4 || _restored)`.
- **Test:** "syncP survives an exit before the phone answered".

**D3. The heart-rate gate could stay stuck on.** `_link.cmdWaits` was only updated after the `if (!_v4) return` in `syncTick`. If the watch went legacy while a young press was pending, the gate stayed true and heart-rate batches stopped for good.
- **Fix:** `_link.cmdWaits = _v4 && syncBusy(now);` now runs before the early return.
- After D1, legacy only starts once the oldest press is at least 10 s old, so this is now reachable only at that exact boundary. Because of that, the matching mutation could not be caught and I left it out.

**D4. End workout could overtake pending presses.** The legacy `end` could reach the phone before the last set's log, which the phone then refused because the plan had ended. This happens when Link drops the list after two failures, or when a resend is queued behind `end`.
- **Fix:** in v4 mode with presses pending, End workout records `_endQ = nextQ - 1` and resends the list. `end` goes out with the first state whose `aq` covers `_endQ`.
  - A plan change (`sid`) cancels the waiting end.
  - Going legacy sends it, because those presses are lost anyway.
- **Tests:** "End workout waits until the phone has every press", "End workout with nothing pending goes at once", "a plan the phone replaced: no end", and "then a phone without sync v4: the end still goes".

**D5. Presses with no set (sk -1) were sent although the phone always drops them.** In the degraded REST/WORKING, the phone (`watchEntryToNative` and `WatchSync`, §15.4) accepts sk -1 only for start, log, and an undo with x 'l' in DONE. The watch still accepted reps, End rest, the undo of the logged set, Cancel set, finish and pause/resume with a haptic, then the phone silently ignored them.
- **Fix:** one rule at the top of `entry()` refuses these with nope and "Not now".
- **Tests:**
  - "the degraded REST refuses what the phone could not bind" (start and done still go with sk -1);
  - "Undo last set in DONE is undo sk -1".

**D6. A malformed state could crash the watch.** `record()` copied any String or Dictionary into the display record. A String in `ps`, `re`, `sd`, `nn.rl` and similar would throw in Monkey C arithmetic.
- **Fix:** text is kept only in `ex`, `w`, `nx` and `mm`, a dictionary only in `nn`, and every other value must be numeric or it is dropped.
- **Test:** "a malformed state keeps numbers numbers".

I added 14 mutations for these guards. Two existing mutation strings were updated because the code they match changed.

### Checked and rejected (no defect)

- **Resolution logic:** the watch (Sync/Cycle), the phone's Java (N2 `WatchSync.toNative`/`resolve`) and JS (`watchEntryToNative`/`resolveWatchBatch`) apply the same table, including the sk -1 rules.
- **Clock bounds and overflow:** the signs are right (L = tp − t3, U = tr − tw), `ws` stays below 2^31, and timer wrap is handled by taking differences.
- **Legacy start with sk -1:** harmless, because the 3.0.1 parser ignores `sk` on `start`.
- **The 0x7FFFFFFF guard value:** only reached while the clock is unknown, when ps ≥ 0.
- **Per-frame allocation:** none found.
- **Link:** a newer list never replaces the one in flight. The list carries no `c`, so a 3.0.x phone drops it without effect.

### Not fixed (minor, or a decision for someone else)

- **Contract wording:** design.md:193 and V3-CONTRACTS.md:834-836 say that if the first state is legacy, pending entries "become legacy cmd messages". The code drops them. Only presses restored from syncP can be in that position, because no press is accepted before the first state. With D1, a restarted v4 phone now recovers them. Converting minutes-old presses into undated legacy commands is risky, so I recommend changing the document instead.
- **V3-CONTRACTS §15 is now out of date** on three points: the 10 s keep, End workout waiting for acknowledgements, and the sk -1 refusals. I left the docs alone to avoid merge conflicts with N2. The integrator should add these.
- **The 10 s keep has a worst case:** if the phone is truly 3.0.x and presses were restored, the screen can stay stale for up to 10 s plus the next hello (`ALIVE_MS` 30 s). That needs a phone downgrade, so it is very rare.
- **Smaller nits:**
  - MainView leaves pen width 2 after the dot (cosmetic).
  - A resend can be duplicated while a list is in flight (this follows the design's schedule).
  - A queued state at app start can briefly mis-set the clock, or give a stray rest-end buzz.
  - `TP_WINDOW_MS` of 30 s accepts a very late state.
  - Auto pace's LAP in a hold sends x 's', which does nothing without a start entry (the builder's choice).
  - Cancel set is kept for 3.0.x phones (the builder's choice, following the repo docs).
- **For the integrator / N2:** the phone could seed the device level from the persisted WatchAck, so a restart never strips the v4 keys at all.

### Final check results (at ffbf3a4)

| Check | Result |
|---|---|
| `node workout-app/garmin/tools/check.mjs` | all passed (session 123; clock 167, sync 109, cycle 237, link 39, watch cases 347) |
| `node workout-app/garmin/tools/check-mutations.mjs` | all 117 caught (103 before) |
| `CI=1 npx vitest run --maxWorkers=2` | 163 files, 2443 tests passed |

**Watch try:** tag w2b-rv1, shots=false, run 48696439747, job 149684716544, conclusion success.
- The patch was 39160 characters.
- The app reported BUILD SUCCESSFUL with no warnings.
- The .prg is 235388 bytes on each of epix2pro51mm, epix2pro47mm and epix2pro42mm, against the builder's 234428. The review fixes add 960 bytes.
- The gallery builds are 256780 bytes (en) and 258860 bytes (he). Their two warnings (Gallery.mc:29 `_g` unused, and an unreachable `return` after `System.exit()`) are already at base 4a90a21.
- Peak memory is not in this log, because shots=false does not run the gallery. The fixes add only two Number fields and no per-frame allocation, so the builder's memory figure should still hold. A shots=true try would measure it.

The untracked symlink workout-app/node_modules was not committed.

The CI log is saved at /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/w2b-rv1.log, and the vitest log at /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/w2b-rv-vitest.log.
