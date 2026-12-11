# Report: sync-wave2-N2-review

## N2 adversarial review: report (worktree /home/user/wt-n2, branch sync-n2)

I found and fixed three phone-side defects, and closed five test gaps that let mutations of the code go uncaught. Each defect was confirmed with a failing test first (stubs gave red), then fixed (green). I found no lost or doubled press and no clock-sign error on the phone side. All lane checks pass.

### Confirmed and fixed
1. **D1 (medium): after a phone process restart, a v4 watch dropped to legacy mid-workout.** Commit e6ccb18.
   - **Cause:** `GarminLink.Levels` lives only in memory. After a restart every send went out at level null, so the state had no `cy` until the watch spoke again, which can take up to the 30 s keepalive.
   - **What the owner felt:** the watch flipped to legacy mode. Timers became receipt-based, presses went out as legacy cmds, and the degraded rest and expectation guard came back.
   - **Fix:** `GarminLink.sendLevel(known, storedAck)` uses the known level. If there is none, it sends level 4 when a WatchAck is stored, because only a v4 message creates one. A hello still decides. `outgoingTo(...)` now builds the send so it can be tested.
   - **Tests:** `GarminLinkTest.aWatchWithAStoredAckIsSentV4BeforeItSaysAnything`. V3-CONTRACTS §15.1 updated.
2. **D2 (low-medium, threading): a settled deferred undo could reach the watch as "Not undone".** Commit 912b690.
   - **Cause:** `update()` runs `settleDeferredLocked` on the plugin thread and clears `dq` in the live ack at once. The state that shows the undo reaches the main thread only when the posted `onSessionChanged` runs. A main-thread send of the older REST state in between (a status, a retry, a heartbeat) read the live ack.
   - **What the owner felt:** the watch got `aq ≥ undoQ` without `ad` on a state where nothing was undone. Per design §8 that shows "Not undone" with the nope haptic, and then the undo arrives silently. The window is widest right after an app resume, when the main thread is busy.
   - **Fix:** each state now carries the acks from the moment it was built. `WorkoutWatch.Anchored.acks` is set with `pinAcks`, in both `refreshLocked` and `watchState`. At send, `WatchSync.asBuilt(built, live)` keeps the `ad` that was open at build time (same `ws`, live `dq == 0`). Everything else comes from the live ack.
   - **Tests:** `WatchSyncTest.aSendKeepsTheDeferralItsStateWasBuiltWith` and `WorkoutSessionTest.aStateBuiltBeforeTheDeferralSettledKeepsItsAd` (covers both the refresh state and a reply built meanwhile). V3-CONTRACTS §15.4 updated.
3. **D3 (low, I/O): the ack was written to disk on every watch message.** Commit f772ef8.
   - **Cause:** the echo (`echoT0`/`echoAt`) changes with every message, including an hr batch every 5 s. `putAckLocked` wrote the ack each time with `apply()`, which rewrites the whole prefs file (plan, snapshot, queue) every 5 s for the whole workout.
   - **Fix:** the ack is written only when ws, lastQ, dq, dseq or lastAt change (`Ack.sameButEcho`). The echo stays in memory; after a restart the next message brings it back.
   - **Tests:** `WorkoutSessionTest.theEchoAloneIsNotWrittenToDisk`. V3-CONTRACTS §15.6 updated.

### Test gaps closed (each survived a mutation before)
- **Back-dating batch shift `over` without t0:** dropping `- over` went unnoticed in both Java and JS. With t0 present, the per-entry clamp gives the same times, so only the no-t0 case shows it.
  - JS test in liveView.test.ts: commit ad8c270.
  - Java test `WatchSyncTest.withoutT0_oneShiftForTheBatchKeepsTheGapBetweenTwoPresses`: commit 66c6c13.
- **wg skipping the 2 s log guard:** `WatchSyncTest.aWatchLogRightAfterALogIsNotGuarded` (66c6c13).
- **A watch batch moves `touchedAt`:** a workout driven only from the watch is not saved as stale after 3 h. `WorkoutSessionTest.aWatchPressKeepsTheWorkoutFresh` (66c6c13).
- **Any message with `ws` raises the device to level 4:** this logic was inside `handle()`, where no test could reach it. It is now pulled out as `GarminLink.noteLevel`, tested by `GarminLinkTest.anyMessageWithWsRaisesItsDevice_aHelloSetsIt` (66c6c13).

### Mutation runs (Java; script in the scratchpad)
- **Run 1:** 46 mutants over 8 test classes, 39 caught.
  - M5, M23, M37b and M40 survived; all four are now caught (re-run; M40 as M40b).
  - M4, M8 and M33 survived and are equivalent:
    - **M4** (floor without lastLogAt): lastLogAt ≤ phaseStartedAt always holds.
    - **M8** (reps without the REST check): loggedSetId is only set in REST.
    - **M33** (Cancel matching without `loggedSetId == null`): nothing pushes an undo entry that has both a started and a logged set id.
- **New code:** N1–N9 caught, including the wiring in sendTo, refresh and watchState pinning. N6 was caught after the test was made stronger. N10 (`sameButEcho` ignoring `dq`) is equivalent, because `dq` and `dseq` always change together.

### Checked, no defect
- **Batch resolution:** Java `WatchSync.resolve`/`toNative`, JS `resolveWatchBatch`/`watchEntryToNative`, the fixture host and the WatchMetrics Live copy all resolve batches the same way.
- **Clock bounds:** tp, tr and tw stamp times only late, which keeps the L/U bounds valid; the signs are right.
- **32-bit values:** the age wraps correctly at 32 bits; values going out are clamped to int; `whole()` and `num()` reject fractions, NaN and Infinity, the same as `isWatchEntry`.
- **Ordering:** `Latest.offer` uses rv, and every send is built from the newest state, so tp never goes backwards for a given sid.
- **Deferral:** no loop; the watch's 10 s cap covers a JS that never wakes.
- **Malformed input:** an invalid entry is still acknowledged by its q. A full `cs` list gets one refresh.
- **LOCK and lock-free acks:** `putIfAbsent` handles the race with lazy loading.

### Rejected, with the reason
- **The ack is stored before the queue (apply order):** `apply()` merges both writes into one disk write, so the order cannot matter.
- **A message with no device while 2+ watches are known stores its ack under -1:** the SDK always passes a device.
- **A late message from an old ws resets the ack:** this is the shared JS design, and applying an entry again is safe because of its set binding.
- **tp order under a backwards wall-clock jump:** a design-level issue on the watch side.
- **stop() leaves `ad` on idle states:** this only happens after the workout ended, and the watch's 10 s cap covers it.
- **Auto-pace `ae`/`as` back-dated before the due time logs the hold short by the clock error (≤ about 0.5 s):** JS `autoEdge` has the same `min()` rule, so this is a note, not a defect.

### Notes for the watch lane (W2b)
- An auto-pace Undo must send `x='s'` during a hold (WORKING) and `x='l'` during a countdown (REST); the phone rejects `'l'` in WORKING.
- The Recorder gate and watch memory are on the watch side and were not reviewed here.
- After D1, `cy` stays on after a phone restart as long as an ack is stored. A watch app downgraded to 3.0.x gets v4 keys only until its first hello.

### Commits on sync-n2
All five are signed, end with the two trailer lines and contain no forbidden tags.
- ad8c270 (JS test)
- 66c6c13 (test gaps and noteLevel)
- e6ccb18 (D1)
- 912b690 (D2)
- f772ef8 (D3)

Nothing was pushed; local.properties and node_modules are not committed.

### Final checks
- `./gradlew --no-daemon --max-workers=2 testDebugUnitTest assembleDebug`: BUILD SUCCESSFUL, 257 JUnit tests, 0 failures or errors; app-debug.apk built.
- `npx tsc -b`: exit 0.
- `CI=1 npx vitest run --maxWorkers=2`, run once: 163 files, 2447 tests passed.

### Files changed
- /home/user/wt-n2/workout-app/android/app/src/main/java/app/forma/training/GarminLink.java
- /home/user/wt-n2/workout-app/android/app/src/main/java/app/forma/training/WatchSync.java
- /home/user/wt-n2/workout-app/android/app/src/main/java/app/forma/training/WorkoutSession.java
- /home/user/wt-n2/workout-app/android/app/src/main/java/app/forma/training/WorkoutWatch.java
- /home/user/wt-n2/workout-app/android/app/src/test/java/app/forma/training/GarminLinkTest.java
- /home/user/wt-n2/workout-app/android/app/src/test/java/app/forma/training/WatchSyncTest.java
- /home/user/wt-n2/workout-app/android/app/src/test/java/app/forma/training/WorkoutSessionTest.java
- /home/user/wt-n2/workout-app/docs/V3-CONTRACTS.md
- /home/user/wt-n2/workout-app/src/features/focus/liveView.test.ts

### Mutation scripts and results
- /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/mutate.py
- /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/mut-results.json
- /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/mut2-results.json
- /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/mut3-results.json
