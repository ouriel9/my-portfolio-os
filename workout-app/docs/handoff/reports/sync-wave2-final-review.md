# Report: sync-wave2-final-review

FINAL CROSS-LANE REVIEW OF WATCH SYNC v4 (as pushed at 0f66d07)
Worktree: /home/user/wt-fr, branch sync-fr. Nothing was pushed. The main checkout /home/user/my-portfolio-os was not modified.

Branch sync-fr: 4 commits on top of 0f66d071e747a5174537fbb5befa556b6da6cb5a. It NEEDS MERGING.
- 641b51b: Watch sync v4: the recorder gets the exercise of the set done on the watch. This came from the earlier run that was cut off. I checked it and kept it.
- 5ab1903: Watch sync v4: the Android bridge keeps wg and uk of a watch command. Fixes D3, the major one.
- 1948c3c: Watch sync v4: a state of the previous plan that arrives late is ignored. Fixes D1.
- 0eac670: Watch sync v4: one-set exercises keep their own exercise in the recorder. Fixes D2, which refines 641b51b.

Diff: 6 files, +147/−6.
- workout-app/garmin/source/Session.mc
- workout-app/garmin/tools/session.test.mjs
- workout-app/garmin/tools/watch-sim.mjs
- workout-app/src/native/workoutSession.android.ts
- workout-app/src/native/workoutSession.android.test.ts
- workout-app/src/features/focus/machine.v3.test.ts

Java and Kotlin are unchanged.

== COMMIT 641b51b (kept after checking) ==
The bug it fixes was real. Before it, every set done on the watch went to the recorder (FIT laps and session totals keyed ex×1000+set) as exercise 0, or as the next set's exercise.
- In v4, `_loggedEx` is set in fromDisplay from the exercise on screen before the move into REST.
- applyV3's legacy update is limited to `!_v4`.
- In v4, onLogged runs only for a phone REST whose gn and sk match what the display shows.
- Remaining gap: one-set exercises (D2 below), fixed in 0eac670.
- Limit that stays: on the very first state after start (no previous screen), the cursor's exercise is used, the same as legacy.

== DEFECTS ==
D3 (MAJOR, JS↔Java), fixed in 5ab1903.
- Cause: src/native/workoutSession.android.ts parseCommands (the only route native commands take into JS) copied c, at, seq, source, v, id, r, w and ph. It dropped `wg` and `uk`, which WorkoutSessionJson.command writes into the queue.
- JS native() bumps nativeSeq even when a command does nothing. WorkoutMirror rebuilds from the JS snapshot plus the commands JS has not acknowledged. Result:
  (a) A watch "Cancel set N", and auto pace's LAP in a hold (undo uk:'start'), reached JS as a plain UNDO of a log. That does nothing on a start entry whose logged list is empty. Java had already applied it and the watch toasted "Undone", then the next JS snapshot put the phone back to WORKING. Cancel set never stuck while the JS app was alive.
  (b) Without wg, JS applied LOG_GUARD_MS and UNDO_GUARD_MS (2 s) to watch presses. A back-dated done that the floor/lo clamp squeezes to within 2 s of the previous log was rejected by JS after Java had accepted it, so the set was silently un-logged.
  TAP is not affected, because isTapSource excludes 'watch'.
- The radio sim missed this because it feeds the machine directly.
- Fix: keep `wg` when it equals 1 and `uk` when it equals 'start'.
- Tests:
  - A parseCommands unit test that also asserts the Java serializer lines.
  - An end-to-end test in machine.v3.test.ts: a Java-shaped queue (start, then a done 1 s later, a start, and Cancel set, all marked wg) goes through parseCommands and then NATIVE. b2 is logged, the cursor is in REST before b3, nativeSeq is 4.
  - Both failed before the fix.

D1 (watch), fixed in 1948c3c.
- Cause: applyV4 had no ts check across plans. A new plan's tp counts from 0, so Sync.fresh cannot order it against the old plan's states.
- Effect: a delayed state of the previous plan (or an old idle) arriving after the new plan's state did all of this:
  - set `_sid` back to the old plan;
  - reset the Clock;
  - cleared the new plan's pending presses (probe: pending ["1:1"] became [], sid s1);
  - showed the old plan;
  - made Recorder.onState close or split the new plan's recording.
- Fix: before step 1, drop a state when `hasState && sid differs && ts < _lastTs && (_lastTs − ts ≤ 3600 || now − _startedAt ≤ BOOT_MS)`. This is the legacy rule, strict `<`. A later state of the old plan (newer ts) is still accepted.
- Test: in session.test.mjs (failed before the fix).

D2 (watch, refines 641b51b), fixed in 0eac670.
- Cause: with one-set exercises, a set logged from a REST ("already done", or a phone log the watch missed) goes from REST to REST with gn 1 → 1. `_loggedEx` did not move, so B's set 1 was recorded as A's (exercise 1) and overwrote key 1001.
- Fix: a rise in setsDone also marks a new set. setsDone counts only logged sets, so a skip does not move it. Cycle.done predicts sd+1, so the phone's confirming state does not trigger it a second time.
- Test: A → B by "already done" → C logged on the phone. Recorded as [1,1], then [2,1], then [3,1]. It failed before the fix.

Rejected, or noted with no fix:
- Undo "Undone" heuristic: when the phone rejects an undo but moved for another reason, the watch still shows "Undone". This is a protocol limit.
- Auto pace in v4 sends ae/as once and does not predict the hold edge. During a disconnect the display stays at 0 and the late ae is rejected and acknowledged. By design.
- End workout intent (`_endQ`) is not persisted across an app exit while it waits. Minor.
- TP_WINDOW 30 s accepts a very late mailbox state. Already in the open items.
- MainView pen width. Already known.
- Watch reboot with restored presses: safe. The echo is guarded by t3−tw ≥ 0, and L>U resets the clock.
- Two watches sending messages without a device id. Rare.
- D1's guard drops a genuine new plan for up to the size of a backward phone wall-clock jump made at the moment of the plan change. Legacy behaves the same.
- D2's guard: when the phone logs two sets while the watch is away, the recorder takes the exercise of the first one. The state does not carry the logged set's exercise.

== SCENARIOS TRACED (verdicts) ==
1. START pressed at t, radio 2.5 s late, then the phone restarts and the watch resends: OK.
   - The press resolves back-dated to at = raw = 600 000 session ms.
   - The resend is idempotent through the persisted ack (K_SEQ/ack) and the phase checks. sendLevel comes from the stored ack.
2. Done during a reconnect, with an age of 60 s: OK.
   - hi = R−60 s, and at is correct.
   - The forced state on reconnect plus the replay of pending presses gives no snap-back.
3. Undo after a log that arrives late: OK in the protocol.
   - Log then undo in one batch resolves to "Undone"; the deferred path (ad) works.
   - In production, Cancel set and guard-squeezed presses were broken by the JS bridge. That is D3, now fixed.
4. Auto pace across a disconnect: by design.
   - The display holds at 0, the late ae is rejected and acknowledged, no override.
5. 3.0.1 phone with a v4 watch: OK.
   - Legacy path. 3.0.1's GarminLink.handle and WorkoutWatch.parse ignore start's sk (checked at 160292c).
6. v4 phone with a 3.0.1 watch: OK.
   - stripV4, level 3 from hello. A stored ack for the same device id would add cy, which is harmless.
7. Clock skew of 4 s: acceptable.
   - Wall-clock skew affects only lateBy, within 10 s of slack.
   - Asymmetric transit error is half the difference, and a clock that is not tight sends pt −1. A guard can be off by the estimate error.
   - If the phone wall clock jumps back, states up to the jump are dropped by fresh().
8. Epoch-ms 32-bit overflow on the watch: OK.
   - The watch never receives epoch ms. tp, ps, re, pu and tr are clampInt session ms. ts is epoch seconds (below 2^31 until 2038). ws is below 1e9.
   - Timer-wrap arithmetic works by difference: Java (int)(t0−pl), JS |0.
   - The Node tools do not emulate the wrap.
9. App killed mid-set: OK.
   - Watch killed: syncP is restored with the same ws, and the list is resent after the first cy state.
   - Phone killed: acks and seq are persisted, and the level comes from the stored ack.
10. State of the old plan crossing the new plan's: DEFECT D1, fixed.
11. Extra: one-set exercises in the recorder: DEFECT D2, fixed.
12. Extra: Cancel set and squeezed back-dated done through the real JS bridge: DEFECT D3, fixed.

Shots in round-sync2 (contact-en and contact-he, v4 steps 42–48): correct.
- Steps covered: GO; WORKING 0:01; predicted REST 1:30 "Set 1 done"; phone REST 1:08 at 126 bpm; hollow dot beside the red dot; Cancel set 2 menu; degraded "--" / "Next set".
- Hebrew RTL is fine.
- No defects.

== TEST RESULTS ==
Watch tools:
- `node garmin/tools/check.mjs`: all passed. Clock 176, sync 124, cycle 237, link 41, session 151 (was 143), watch cases 361, button map 296, menu 776, auto edge 18.
- `node garmin/tools/check-mutations.mjs`: all 130 mutations caught.

Vitest:
- Targeted, src/features/focus/ plus src/native/workoutSession.android.test.ts: 18 files, 469 tests passed. This includes the radio sim watchCycle.sim.test.ts, which also passed on its own at 641b51b.
- `npx tsc -b`: clean.
- Full suite, `CI=1 npx vitest run --maxWorkers=2`: 2451 of 2452 passed, 163 of 164 files.
  - The one failure is src/demo3d/still/ExerciseLoop.test.tsx "fetches only the strip of the clip it shows".
  - It passes when run alone (4/4). It is a flake under load in code this branch does not touch.

Gradle: not run. No Java changed.

Compile-only watch try (shots=false):
- base 0f66d071e747a5174537fbb5befa556b6da6cb5a, tag sync-fr-1796963893, run 48714719375: success.
- The patch applied (Session.mc, session.test.mjs, watch-sim.mjs).
- BUILD SUCCESSFUL on all three devices.
- .prg size: 237468 bytes on epix2pro51mm, epix2pro47mm and epix2pro42mm. That is +352 over the 237116 baseline, against a limit of 786432.
- The only warnings are in Gallery.mc, from the gallery builds.
- Peak memory was not measured, because shots=false does not run the simulator. The last measured value was 103280/781888 (13%). These changes add only a few locals.

== MERGE ==
sync-fr needs merging into claude/workout-tracking-app-ls1czg. It is a fast-forward from 0f66d07: 641b51b, 5ab1903, 1948c3c, 0eac670. It has not been pushed.

