# Sync v4 wave 1: handoff from the integrator (pushed head 4a90a21)

## 5. Not done, left for wave 2

The Java test WatchMetricsTest.staleFilesArePruned can fail now and then: old.meta.json may be written 2 ms or more after old.jsonl and so not be stale yet. Fix:

```java
long then = old.lastModified(); assertTrue(new File(dir,"old.meta.json").setLastModified(then)); long now = then + WatchMetrics.STALE_FILE_MS + 1;
```

- I tested this fix locally (10/10) but did not commit it. A push that only touches Android files would not start the "Spotter Garmin watch app" workflow, and dispatching that workflow by hand sends a Telegram message.
- N2 should take this fix in.

Everything I started in the background has been stopped: vite preview, the CI wait loops and the monitors. No listeners remain on 5351–5353, and the working tree is clean.

## 6. What wave 2 must know

### W2b (watch v4 integration)
- **Where the code goes:** add a `// ---- Sync v4 ----` region before `// ---- Timer ----` in Session.mc (about line 837). Never append at the end of Session.mc or Recorder.mc.
- **Legacy path:** the v4 branch replaces the legacy expectation guard (`_expSk`/`_expSn`/`_expEn`, Session.mc:151–153 and :673–694) and the degraded REST. Keep both for states that have no `cy`.
  - The gallery states have no `cy`, so the gallery shows the legacy path. Add v4 gallery states.
- **Link:**
  - lift CYCLE_MAX_MS (30 s) for v4;
  - add the v4 cmd slot;
  - put the t0 stamping in the pump()/sendAux() loop, which uses `_inTx`;
  - keep the legacy rule that a plain undo is not retried.
- **Cancel set:** decide whether it sends `undo {x:'s'}`. Wave 1 shows the item in one-tap WORKING and sends a plain undo.
- **Codes:** C_*/X_* live in Sync.mc, not in Protocol.mc, so Protocol.mc must map them to strings.
- **Still to add:**
  - the Recorder `syncBusy` gate;
  - the MainView `syncLate` dot (W1 already changed 6 MainView lines);
  - W2a step 6: replay the fixture's `watch.cases` in Node.
- **Size:** the app is now 221468 bytes, +24.8 KB over base. W2a's modules use about 11.9 KB of T9's 12 KB budget, so a size decision is needed before W2b adds more.
- **Fixture mismatch:** the legacy expectation guard matches an unknown sk by (sn, en), but the fixture model treats sk −1 as "any set". Check WC25c.
- **Tests:** link.test.mjs and session.test.mjs now run inside check.mjs, so CI runs them. New mutations must be caught there.
- **Names:** keep the Session public names that Gallery.mc uses.

### N2 (phone v4)
- **`cs` batches:** `cs` bypasses isDuplicate, and a batch ends with a forced reply.
- **Per-device `outgoing`:**
  - strip WATCH_V4_KEYS by levelOf, and strip `nd` when there is no `au`;
  - add aw/aq/ad/tw/tr/tp at send time;
  - contentKey is computed before the per-device keys, so decide whether aq/ad count as content.
- **Levels:** any message with `ws` sets the level to at least 4.
- **Back-dating, as in J1:**
  - age = `Math.max(0,(int)(t0-pl))`, and 0 when there is no t0;
  - only pt −1 means "no clock";
  - the floor wins;
  - each q is handled once within a message;
  - `undo x:'l'` with sk −1 in DONE is a plain undo.
- **`nn`:** must equal the machine's TAP-on-copy, via an afterDone refactor of finishLogged.
- **Tests:**
  - WorkoutWatchSyncTest should replay `watch.cases`, skipping legacy and phoneOnly;
  - WorkoutLiveViewTest should replay pressesV4;
  - add a sync-v4 key group to the protocol-keys test in workoutSession.android.test.ts.
- **Deferred undo** will be common (WC16). Add a fixture case for a deferred Cancel set.
- **Known risks:**
  - the send runs on the main thread while holding LOCK;
  - the WatchMetricsTest flaky test and its fix (section 5).

### S (sim test)
- Write watchCycle.sim.test.ts.
- Load the Clock, Sync and Cycle modules with mc-module.mjs `loadModule`.
- Phone side: resolveWatchBatch, withWatchSync, `toWatchState(plan, snap, now, focus)` and WatchBatchHost.
- Use Cycle.moved for overrides and Cycle.key for order.
- tools/watch-sim.mjs with mc-class.mjs can already run the legacy Session.mc and Link.mc as JS.

### All lanes
- The design's "D35" is D38 in the repo, and V3-CONTRACTS §15.0 lists what wave 2 owns.
- A CI watch try with a patch over about 60k base64 chars is refused with HTTP 422. Push first, then dispatch with base = the pushed sha and an empty patch (see GARMIN.md).
- playwright.config hardcodes PORT 4318. To use another port, set E2E_BASE_URL.

Files: /home/user/my-portfolio-os/workout-app/docs/DECISIONS.md, /home/user/my-portfolio-os/workout-app/docs/V3-CONTRACTS.md, /home/user/my-portfolio-os/workout-app/docs/V3-WORKOUT-UX.md, /home/user/my-portfolio-os/workout-app/garmin/GARMIN.md (doc paths as in the repo), /home/user/my-portfolio-os/workout-app/garmin/tools/check.mjs, /home/user/my-portfolio-os/workout-app/garmin/tools/check-mutations.mjs, /home/user/my-portfolio-os/workout-app/garmin/tools/session.test.mjs