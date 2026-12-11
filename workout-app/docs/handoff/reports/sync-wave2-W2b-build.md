# Report: sync-wave2-W2b-build

W2b (watch side of sync protocol v4) is done in /home/user/wt-w2b on branch sync-w2b, in 8 signed commits on top of 4a90a21. Nothing was pushed, tagged or merged. The watch try at HEAD compiles and its shots look right. Every check passes: check.mjs, all 103 mutations caught, and the full vitest suite (163 files, 2443 tests).

## Commits (oldest first)
Each commit passes check.mjs on its own (checked on a clean export of the commit), except where noted.
1. **23b33a7** Watch sync: pure modules follow the fixture's model.
   - Clock.pressTime no longer clamps a negative press time to 0. Only −1 means "unknown"; a real −1 becomes −2. Sync and Cycle now test for −1 instead of "< 0" / ">= 0". This matches V3-CONTRACTS §15.2 ("not clamped").
   - Cycle.started now uses `r = nr ?? r` and keeps `mm` and `rk`, as the fixture's TS watch model does. The clock, sync and cycle tests were adjusted to match.
2. **98af791** Watch sync: v4 messages, the link's list slot and t0 at transmit (Protocol, Link, Recorder, link tests, check.mjs gate rule).
   - In this commit alone, Session sends `hello(0)`; the next commit fixes it.
3. **417d6bc** Watch sync: the v4 press path, its states and the late dot. This covers Session, MainView, Txt, the strings, mc-class, watch-sim and the session tests.
4. **bd689b5** Watch sync: replay the fixture's watch cases through Session (new tools/watch-cases.test.mjs; check.mjs runs it; check-mutations copies the fixture).
5. **b63d768** Watch sync: mutations for the v4 guards, plus two new tests (an echo from another run, and a full queue with a list waiting).
6. **5b0bd8a** Watch gallery: the peak memory at a shot, in the log.
   - check.mjs allowlist gains `System.getSystemStats` and `System.Stats` (freeMemory, totalMemory, usedMemory), with a mutation.
7. **fbd92ce** Watch gallery: the sync v4 path (7 new steps, 42 to 48).
8. **5fab71d** Watch sync: keep Cancel set for 3.0.x phones. It reverses my earlier hiding of the item on legacy phones, because the repo's press table (V3-WORKOUT-UX §2.8.5) keeps it there as a plain undo.

## What each W2b step became
1. **Protocol:**
   - APP_LEVEL is 4. `hello(ws)` sends `{t, p, av:4, ws, t0}`.
   - `cmdV4(ws, rv, sid, pending)` sends `{t:'cmd', p:1, ws, t0, rv, sid, cs}`. Each entry is `[q, c, sk, v, pt, x, pl]` with the names from C_NAMES / X_NAMES.
   - `hr` and `rec` carry `ws` and `t0`.
2. **ws, Clock and timers:**
   - `syncInit` sets ws with `Sync.wsOf(Time.now, timer)`, unless pending presses are restored from storage.
   - `elapsed`, `elapsedMs` and `rlMs` read `ps`, `re` and `pu` from the display record through the Clock. A paused set freezes at `pu`.
3. **The v4 press path:** `entry()` runs Cycle.guard, then Sync.add, then Cycle.apply, then the haptic and redraw, then sends.
   - Refusals: an undo still waiting gives nope plus the undo toast; a bounce gives nope; 16 pending presses give "Phone not connected".
   - Starts, dones, reps, next reps, End rest (refused with "Not now" in overtime), pause/resume, hold, auto pace's skip (`finish`), Undo and Cancel set all go through it.
4. **applyV4 (design §8):**
   - A new `sid` resets the clock and clears pending presses. A state older than the last `tp` is ignored.
   - `tp` sets the clock's lower bound. The `tw`/`tr` echo sets the upper bound only when `aw` is this run's ws.
   - Then the acks are applied, the base record is built with the pending presses replayed on top, and the legacy fields are filled so the screens and recorder work unchanged.
   - The undo answer gives "Undone" or "Not undone". The override buzz plus "Phone: …" fires only for an acknowledged start, done or skip whose result the phone shows differently.
5. **Link:**
   - One waiting v4 list: a newer list replaces it, even while it waits for its retry, but never the one in flight.
   - A list gets one retry and is then dropped; Session resends on Sync's 1, 2, 4, then every 5 s schedule with no time limit. This replaces the 30 s CYCLE_MAX_MS cap for v4.
   - A list is never evicted to make room.
   - `t0` is restamped at every transmit, retries and heart-rate batches included.
   - The legacy rule that a plain undo is not retried is kept.
6. **Persistence:** `syncP = [ws, nextQ, sid, pending]` is saved in `stop()` and `leave()` while presses are pending, and deleted once they are acknowledged. If the first state after a restore has no `cy`, or has another `sid`, the restored presses are dropped.
7. **Recorder gate:** `Link.cmdWaits` is true while the oldest pending press is 0 to 10 s old, and `sendBatch` holds the heart-rate batch meanwhile. A static rule in check.mjs checks this, since the Recorder does not run in Node. `Link.ws` carries the run id into `hr` and `rec`.
8. **Late dot:** `syncLate(now)` is true after 5 s without an answer. MainView adds 5 lines: a hollow INK2 circle next to the red recording dot.
9. **Auto pace through cs:** `ae` / `as` go out once per edge after EDGE_WAIT_MS. They are not predicted, AutoEdge's own resend is off in v4, and Sync resends them. Hold, pause and resume are predicted by Cycle.

## Tests and mutations
- **check.mjs** passes all checks:

| Test | Result |
|---|---|
| clock | 167 |
| sync | 109 |
| cycle | 237 |
| link | 39 |
| session | 93 (about 17 new v4 tests) |
| watch cases | 347 checks |
| button map | 296 |
| menu | 776 |
| auto edge | 18 |

- **Watch cases:** the fixture's watch cases replay through the real Session, Link, Clock, Sync and Cycle. 29 of the 30 cases run; the one phoneOnly case is skipped, and the 3 legacy cases are compared on the legacy path.
- **check-mutations.mjs:** 103 of 103 caught (77 before, 26 new: 25 for the v4 guards plus the gallery stats member).
- **Full vitest** (`CI=1 npx vitest run --maxWorkers=2`): 163 files, 2443 tests pass. I changed no JS.

## CI watch tries (base 4a90a21)

| Try | Run id | Shots | Result | App .prg (epix2pro51/47/42 mm) |
|---|---|---|---|---|
| w2b-c1 | 48689528369 | no | success | 234460 bytes each |
| w2b-s1 | 48690501612 | yes | success | 234460 bytes each |
| w2b-s2 (final HEAD) | 48692083414 | yes | success | 234428 bytes each |

- **Size:** the final app is +12960 bytes (+12.7 KB) over 221468, and 29.8% of the 786432-byte limit.
- **Gallery builds:** en 255820 bytes, he 257900 bytes.
- **Peak memory** (the new "MEMORY peak" log line, gallery build): 101984 of 781888 bytes (13.0%), at step 47-v4-menu-working.
- **Warnings:** only the two Gallery warnings that were already there (`_g` unused; the statement after `System.exit`).
- **Shots:** 50 per language. The final set is decoded into /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/watch-shots/round-w2b/ (step 42 is GO, 43 predicted WORKING, 44 predicted REST, 45 REST, 46 late dot, 47 menu with Cancel set, 48 degraded REST). I looked at all of these in en and he:
  - GO shows "NOW".
  - The predicted WORKING timer starts at 0:01.
  - Done predicts the REST from `nn` (1:30, "Set 1 done", "Next: Set 2/4").
  - The phone's REST counts from its anchors (1:08, heart rate 126).
  - The hollow dot appears after 5.6 s without an answer.
  - The WORKING menu shows "Cancel set 2", End workout, Exit app.
  - The degraded REST shows "--" and "Next set".
  - The legacy shots are unchanged.

## Decisions where the design left a choice
- **Cancel set (v4):** sends `undo` with x `'s'` and the shown `sk`; J1 maps this to `{c:'undo', id, uk:'start', wg:1}`.
  - On 3.0.x phones it stays a plain undo, as the repo's V3-WORKOUT-UX §2.8.5 says. Design §6.8 and the press table say "hidden"; the repo doc wins.
- **Undo (v4):** "Undo last set" in REST sends x `'l'` with the shown `sk`. In DONE it sends x `'l'` with sk −1, which the phone treats as a plain undo.
  - Auto pace's LAP in a hold sends x `'s'`. A manual Undo in WORKING gives "Not now".
  - Undo is not predicted; the toast "Undoing..." stays up to 10 s.
  - After 10 s the toast is the new string "Undo waits for phone" / "הביטול ממתין לטלפון". The press stays pending.
- **End workout** stays the legacy `cmd end`, since there is no `end` code in `cs`.
- **Unknown clock:** while no state with `tp` has arrived, the time guards pass, because there is no time to guard with. A −1 press time is restamped once the clock is known.
- **Legacy start (WC25c):** the start always carries `sk`, −1 when unknown. WC25c then passes in the replay; the expectation guard's (sn, en) matching is unchanged.
- **Not built:** PARALLEL_CMD (design §6.6 item 6, optional, off by default).
- **Gallery link:** `galleryUse` now copies the session's ws to the gallery link. This is one line inside the existing hook; nothing was appended at the end of Session.mc or Recorder.mc.

## For N2 and the integrator
- **v4 switch and state keys the watch reads:**
  - The watch goes v4 on any state with `cy` ≥ 1. It reads `aw`, `aq`, `ad` (−1 when absent), `tp`, `tw`, `tr`, `ps`, `re`, `pu`, `pz`, `nd` and `nn`.
  - `nn` keys: sk, ex, sn, sc, en, w, nr, nx, mm, nd, rl, or `{ph:'done'}`.
  - A state without `cy` puts the watch back on the legacy path and drops its pending presses.
- **A restored run reuses its old ws and q counter.** The phone must accept presses under that old ws, and acks must name it in `aw`/`aq`.
- **`reps` from REST** uses the shown cursor `sk`.
- **The fixture and JS were not changed.** The three pure-module changes above (press time not clamped, `nr ?? r`, `mm` and `rk` kept) bring the watch in line with the fixture; S's sim test should get the same results.
- **Stale docs for the integrator:**
  - V3-CONTRACTS §15.0: the wave-2 watch column is now built.
  - §15.9: the CYCLE_MAX_MS note, and "Cancel set" in v4.
  - §15.10: Protocol now maps the codes to names.
  - GARMIN.md: the link section and the hollow dot.
- **Untracked symlink:** the worktree has an untracked `workout-app/node_modules` symlink to the main checkout's node_modules. It is not committed.

Files (all under /home/user/wt-w2b/workout-app/garmin):
- source/Protocol.mc
- source/Link.mc
- source/Recorder.mc
- source/Session.mc (the "Sync v4" region before "Timer")
- source/MainView.mc
- source/Txt.mc
- source/Clock.mc
- source/Sync.mc
- source/Cycle.mc
- source/Gallery.mc
- resources/strings/strings.xml
- resources-heb/strings/strings.xml
- tools/watch-cases.test.mjs
- tools/session.test.mjs
- tools/link.test.mjs
- tools/check.mjs
- tools/check-mutations.mjs
- tools/watch-sim.mjs
- tools/mc-class.mjs
