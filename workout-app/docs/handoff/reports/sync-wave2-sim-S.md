# Report: sync-wave2-sim-S

LANE S (sim test): finished. Branch sync-s in /home/user/wt-s, HEAD ba0410c. Nothing is pushed. Every commit is signed and ends with the two trailer lines.

## Commits on sync-s (oldest first)
- **7f5584c** Merge branches 'sync-w2b' and 'sync-n2' into sync-s. Octopus merge with parents 4a90a21, ffbf3a4 and f772ef8. It merged cleanly (`git show --cc` is empty).
- **bbda3f6** Watch sync v4 (phone): fixes to N2 code (workoutSession.ts, WatchSync.java).
- **97e6187** Watch sync v4 (watch): fixes to W2b code (Session.mc, Sync.mc, Clock.mc, Protocol.mc, Link.mc).
- **ae942bc** The sim harness:
  - watchCycle.sim.test.ts
  - watch-sim.mjs gets a radio mode
  - new file watch-sim.d.mts
- **ba0410c** GarminLink.Lane: a fix to N2 code. It also updates the sim's port of the Lane and makes every 4th seed lose SDK statuses.

**The integrator must take bbda3f6, 97e6187, ae942bc and ba0410c, in that order, on top of the w2b+n2 merge.** Merging sync-s@ba0410c does the same. The order matters:
- bbda3f6 and 97e6187 both regenerate the shared fixture liveView.json (case WC19: `pws` in the ack, then `pt` -1).
- The sim (ae942bc) fails without both fixes.
- ba0410c edits the sim file.

## Defects found and fixed
Each has a regression test, and each test was confirmed to fail without its fix.

**Phone, N2 code (bbda3f6):**
1. DONE's undo has no set id. It was accepted while another undo was still waiting for JS (`dq`/`dseq`), so two undos were applied. Seed 4872 showed the same across a watch restart, because `dseq` was reset by the new run. Now that undo is rejected while one is waiting, and `dseq` carries over into the new run.
2. A late message from the previous run, arriving after the watch restarted with a new `ws`, reset the ack and resolved presses again (seed 2320). The ack now records the previous run's ws in a new field `pws`, and a message from that run changes nothing.

Tests:
- WatchSyncTest: aLateMessageOfTheRunBeforeChangesNothing, aDoneUndoWhileOneIsDeferredIsRejected
- liveView.test.ts: "a late message of the run before (pws) changes nothing", "DONE's undo (no set) is rejected while an undo waits for JS (ad)…"

**Watch, W2b code (97e6187):**
3. The first state of a run that restores saved presses buzzed a false override.
4. A restored run lost its waiting undo. Fixed by `Sync.restored`.
5. A stale stripped state (same second or older) switched the watch back to legacy mode.
6. Link kept retrying a stale v4 list ahead of a newer one.
7. A press made during Exit's goodbye was lost. The session is now saved before the app exits.
8. Press times taken from a loose clock (mailbox start) were up to 15 s off (seed 7604). Now:
   - `pt` is sent only when `Clock.tight` (both bounds known, at most 2 s apart); otherwise it is -1 and the phone dates the press by its age.
   - Presses of this run are restamped when the clock tightens, and a tight clock restamps every pending press.
9. Snap-back after a restart (seed 8227). The last phone time seen is now saved as `syncT`, so an older state still in flight is ignored.

Tests: 6 new tests in session.test.mjs, plus new tests in sync, clock and link tests. check-mutations.mjs gets 13 new mutations, and all are caught.

**Phone, N2 code (ba0410c):**
10. When the SDK never reported one send's status, the Lane's first-in-first-out list of owed statuses credited every later status to the send before it. From then on each send ended only by its 6 s timer and was sent again, for the whole workout: one state every 6 s, and the reply to a press waited for the timer. `STATUS_LOST_MS` (20 s) never cleared it, because each owed entry was used up within 6 s. Seed 1567 showed it with `SIM_LOST_STATUS=1`.
    - Fix: when the send in flight times out after a status went to an older send that had already ended, that status was its own, so no status is owed for it any more.
    - Test: GarminLinkTest.aStatusThatNeverCameDoesNotShiftTheOnesAfterIt. Section V3-CONTRACTS §GarminLink is updated.

Seeds 6286 and 6406 were a fault in the sim's oracle, not a product defect: `setStartAt` steps at the end of a rest. The oracle now allows for it.

## Invariants checked (per seed)
- **I1 exactly once:** every press the watch accepted is handled exactly once (a reps value replaced while waiting: at most once). No press is lost across restarts.
- **I2 final log:** the phone's final JS log equals the intended log. Set ids, reps and loads must match exactly; times must be within the clock error (`LAT_MAX` + 500 ms).
  - Skipped when an undo waited past the watch's 10 s limit: then the phone's result wins by design (design §9 F12).
  - A set's start is not compared when it was logged from a rest within that error of the rest's end.
- **I3 convergence after the radio heals:** the first reply to the watch's presses leaves nothing pending, and at the end the watch shows the phone's state.
- **I4 timers:** once synced, the watch's rest countdown and set timer are within 1 s of the phone's.
- **I5 no snap-back:** no override buzz unless an undo waited past 10 s.
- **I6 clock and protocol:** the clock's bounds always hold the true offset; no back-dated time is later than its receipt; the watch never leaves sync v4 and never sends a legacy cmd.

## Run counts and times (final code, ba0410c)
**Default run (part of the suite), 4000 seeds:**
- 28.1 s, 249.8 h simulated
- 72140 presses (51966 accepted), 81027 batches
- 3395 restarts, 2755 disconnects
- convergence after the heal ≤ 28.5 s (mean 0.6 s)
- timers ≤ 162 ms apart; back-dated times ≤ 2998 ms off the press

**Extended runs, all passing:**

| Seeds | Mode | Time |
|---|---|---|
| 4001–19000 | default | 104.3 s |
| 19001–24000 | no watch mailbox | 33.6 s |
| 1–8000 | `SIM_LOST_STATUS=1` | 55.7 s |

**Total: 32000 seeds, 0 failures, 221.7 s, about 2011 h simulated, 577818 presses.**

## Remaining failing seeds
None.
- Seed 15575 is the one outlier: a back-dated time 3939 ms off. It is not a failure. A duplicate of an undo message was held about 3.9 s while the phone app was down. An undo's time is not used, and with `pt` -1 the error is the transit time, as designed.

## Other checks
- **Watch checks:** `node garmin/tools/check.mjs` passes (clock 176, sync 120, link 41, session 137, watch cases 361).
- **TypeScript:** `tsc -b` passes. liveView.test.ts: 151 passed.
- **Full vitest suite** (`CI=1 npx vitest run --maxWorkers=2`): 2449 passed, 1 failed, run at ae942bc.
  - The failure is src/demo3d/still/ExerciseLoop.test.tsx "fetches only the strip of the clip it shows". It passes alone (4/4); it looks like a timing flake under load, in code this lane did not touch.
  - Of the files vitest runs, ba0410c changes only the sim test, which passes.
- **Gradle** `testDebugUnitTest`: 21 classes, 260 tests, 0 failures, at ba0410c.

**Watch tries:**
- Run 48704244890 "Watch try sync-s-sim2-1796958847" (no shots): success.
- Run 48704757676 "Watch try sync-s-mem-1796959091" (with shots, patch taken from HEAD's garmin diff plus liveView.json): success.

| Measure | This branch | Comparison |
|---|---|---|
| .prg, epix2pro51mm / 47mm / 42mm | 237116 bytes each | W2b alone (w2b-rv1): 235388, so +1728 from this lane; original base 221468, so +15648 in total |
| Peak memory | 103280 of 781888 (13.2%), at 47-v4-menu-working | W2b: 101984 |

## Observations (not changed)
- The sim's phone Lane is a port of GarminLink.Lane, so any future Java change to the Lane must be copied into the sim.
- Presses made before the watch has shown its first v4 state go the legacy way and are not modelled: the owner in the sim waits for the first v4 state.
- Card (notification) presses from design §10.4 are not modelled.
- Fixture case WC19 is now dated by age (`pt` -1), because the first state does not carry this run's echo.

## Files
- /home/user/wt-s/workout-app/src/features/focus/watchCycle.sim.test.ts
- /home/user/wt-s/workout-app/garmin/tools/watch-sim.mjs
- /home/user/wt-s/workout-app/garmin/tools/watch-sim.d.mts
- /home/user/wt-s/workout-app/src/native/workoutSession.ts
- /home/user/wt-s/workout-app/android/app/src/main/java/app/forma/training/WatchSync.java
- /home/user/wt-s/workout-app/android/app/src/main/java/app/forma/training/GarminLink.java
- /home/user/wt-s/workout-app/android/app/src/test/java/app/forma/training/GarminLinkTest.java
- /home/user/wt-s/workout-app/android/app/src/test/java/app/forma/training/WatchSyncTest.java
- /home/user/wt-s/workout-app/garmin/source/{Session,Sync,Clock,Protocol,Link}.mc
- /home/user/wt-s/workout-app/garmin/tools/{session,sync,clock,link}.test.mjs
- /home/user/wt-s/workout-app/garmin/tools/check-mutations.mjs
- /home/user/wt-s/workout-app/src/features/focus/__fixtures__/liveViewCases.ts
- /home/user/wt-s/workout-app/src/features/focus/__fixtures__/liveView.json
- /home/user/wt-s/workout-app/src/features/focus/liveView.test.ts
- /home/user/wt-s/workout-app/docs/V3-CONTRACTS.md
- Raw sim output: /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/final-runs4.txt
