# Report: sync-wave2-N2-build

N2 (phone side of sync v4, Java) is finished. Steps 1–8 are done, along with the protocol-keys group, the deferred Cancel-set fixture case, the WatchMetricsTest flake fix and a fix for the LOCK/main-thread risk.

Final runs, all passing:
- **Gradle** `--no-daemon --max-workers=2 testDebugUnitTest assembleDebug`: BUILD SUCCESSFUL, 249 JUnit tests, 0 failures, and app-debug.apk was built.
- **`npx tsc -b`**: exit 0.
- **`CI=1 npx vitest run --maxWorkers=2`**: 163 files and 2446 tests passed (run once, at the end).

Worktree: /home/user/wt-n2, branch `sync-n2`, base 4a90a21b. Nothing was pushed. Every commit is signed and ends with the two trailers.

## Commits (oldest first)
1. c3661e2 WorkoutMirror: afterDone, the state after the cursor set is done (step 1)
2. b4c9eea WorkoutMirror: wg, undo of a start, END_REST bound to a set (step 2)
3. 23e266a WorkoutWatch: sync v4 state keys and the nn preview (step 3)
4. cd8d412 WorkoutWatch: parse the sync v4 batch (ws, t0, sid, cs) (step 4)
5. 20c88b5 Sync v4: WatchAck and pressWatchBatch with back-dating (step 5)
6. b465449 Sync v4: a deferred undo ends with the JS snapshot that covers it (step 6)
7. 466be8a GarminLink: sync v4 per device (levels, batches, outgoing) (step 7)
8. e795704 Sync v4: settle deferred undos in start() too (a gap in the design, see Decisions)
9. ac88175 WorkoutWatchSyncTest: replay the shared fixture's watch cases on the phone (step 8)
10. c015caf GarminLink: map a message without a device after the bye check (fixes an existing JS source check that commit 7 broke)
11. af747c0 Protocol keys test: the sync v4 key group
12. 9459b9a Watch fixture: WC17b, a deferred Cancel set
13. 80ad6a1 WatchMetricsTest: give old.meta.json the time of old.jsonl (the flake fix from the handoff)
14. bdc4a69 WatchMetrics: ackFor and liveBpm read a lock-free copy (the LOCK risk fix)
15. 63f6fa3 V3-CONTRACTS §15: what the phone side of sync v4 settled

## Steps
1. **afterDone.** `WorkoutMirror.afterDone(plan, snap, at)` is built from the code `finishLogged` already uses (nextOpen, restBetween, startOn, finishLogged, toDone). It starts the set if READY or REST, then finishes it. It returns null in DONE or for a bad input. A test checks it against the real start and finish on five plans.
2. **wg, uk and END_REST id.**
   - `Command.wg` and `uk` (only `"start"` with an undo). `wg` skips the tap, log, end and undo guards but keeps the set binding.
   - Undo with `uk:start` removes only that set's start entry (`UndoEntry.startedSetId`), and only if the set logged nothing.
   - `C_END_REST` with an id applies only when the cursor is that set.
   - `wg` and `uk` survive the queue JSON.
3. **State keys and nn.** `WorkoutWatch.state` puts `cy`, `ps`, `re`, `pu`, `nd` (manual READY/GO/REST on a timed set) and `nn`.
   - `nn` comes from `afterDone` → `state()` → PREVIEW_KEYS `sk ex sn sc en w nr nx mm rl nd`, or `{ph:"done"}`.
   - Also new: `SYNC_LEVEL=4`, `V4_KEYS` and `stripV4`.
4. **Parse.** `Message.ws/t0` is read on every message type. A cmd with `cs` and a whole-number `ws` becomes a batch: `Entry` follows the `isWatchEntry` rules, malformed entries are kept as invalid, and a missing sid becomes "".
5. **WatchAck and pressWatchBatch.**
   - New pure file **WatchSync.java**:
     - `Ack` (immutable, JSON);
     - `onMessage` and `onSnapshot`;
     - `put`, which writes tp/aw/aq/ad/tw/tr;
     - `toNative`, the entry table;
     - `resolve`, which does the back-dating exactly as in JS.
   - `WorkoutSession.pressWatchBatch` runs under one LOCK. It checks the press gate, stores the ack in prefs `watchAck.<id>` with apply() before the refresh, then does one refresh and emits after the lock.
   - The lock-free `watchAck(ctx, id)` reads the in-memory ack, and `onWatchMessage` updates the echo.
6. **Deferral.** An undo that leaves the mirror's `rev` unchanged sets `dq=q` and `dseq=seq`. It is settled in `update()` and in `start()`; a new session clears it.
7. **GarminLink.**
   - Any message with `ws` raises the device to level ≥ 4.
   - Batches go to `pressWatchBatch`.
   - `outgoing(state, hrAck, syncAck, level, now)` strips the v4 keys below level 4 (or when the level is unknown); otherwise it adds `cy` and WatchSync.put.
   - The content key is computed on that per-device message.
8. **Fixture tests.**
   - `WorkoutWatchSyncTest` replays every non-legacy watch case. It compares the commands, entries, ack and the level-4 reply (all keys except ts, wt and rv), and for `js` cases the ack and the push after `start()`. A mutation check confirmed it catches differences.
   - `WorkoutLiveViewTest` replays pressesV4.

## Tests added
- **WatchSyncTest** (8 tests, new).
- **WorkoutWatchSyncTest** (1 test, new; it runs every non-legacy case and checks that at least 25 cases and 25 batches ran).
- **WorkoutMirrorTest** +6 (45 in all).
- **WorkoutSessionTest** +6 (29 in all).
- **WorkoutWatchTest** +10 (39 in all).
- **GarminLinkTest** +3 (26 in all).
- **WatchMetricsTest** +1 (11 in all); without the fix it fails by timeout.
- **WorkoutLiveViewTest** +1 (7 in all).
- **JS:**
  - workoutSession.android.test.ts gains the sync v4 key group. Type-level checks keep the lists complete against WatchStateV4 and WatchNextPreview, and the strip and preview key lists must equal the JS lists.
  - liveView.test.ts gains a test for the pushes that end the deferred undos of WC16 and WC17b.
- **Fixture:** WC17b, regenerated with UPDATE_FIXTURES. The watch section now has 31 cases.

## Decisions where the design left a choice
- **`aw`, `aq` and `ad` count as content.** `tp`, `tw` and `tr` are clock keys. So a new ack, or the end of a deferred undo, goes out through the normal refresh, with no separate forced-push path.
- **Idle states at level ≥ 4** carry `cy` and `aw/aq/ad`, but no `tp/tw/tr` because they have no anchors.
- **The deferred undo also settles in `start()`.** JS calls start() whenever the plan changes, which an undo does. Only settling in update() would miss it.
- **A message without a device id** counts as that watch's when exactly one device is known, so levels and acks stay per device. The mapping sits after the bye check.
- **phoneOnly WC20b is replayed in Java** (the handoff said to skip it). It passes.
- **`rv` is ignored in the replay.** The phone's revision counts differently in JS and Java; only its order matters.
- **Levels are not persisted.** After the phone process restarts, a v4 watch gets the v3 state until its next message with `ws` (hr every 5 s, or the hello within 30 s).

## LOCK and main-thread risk
- **Measured on the JVM:**
  - one batch (resolve, press, queue, state with nn): about 30 µs, 56 µs with 50 commands queued;
  - `outgoing` plus the content key: about 5 µs per device;
  - `sendMessage` is a one-way binder call, so it does not wait for Garmin Connect.
- **The real wait was `WatchMetrics`.** `ackFor` (called at every send) and the notification's `liveBpm` both ran under LOCK on the main thread and waited on the store's monitor. JS's `read()` and `ack()` hold that monitor over file IO: 3.4 ms for an hour of samples and 15 ms at the 5000-line cap on the JVM, likely several times that on a phone.
- **Fix:** each session keeps an immutable copy of its ack and newest bpm (`WatchMetrics.Live`, in a ConcurrentHashMap). It is set when the meta loads or takes an hr batch and removed with the session's files. Only the first ask for a session in a process takes the lock.
- **No deadlock:** locks are always taken LOCK first, then the WatchMetrics monitor, and WatchMetrics calls nothing outside itself.
- **Pre-existing, not changed:** `saveQueue` writes the whole command log each time, so a queue JS never drains grows the cost (about 4 ms at 7000 commands).

## For W2b and the integrator
- **W2b, the watch app (Session.mc):**
  - It must read `cy ps re pu nd nn tp aw aq ad tw tr`. The protocol-keys group in workoutSession.android.test.ts checks only the Java side; add the Session.mc reads to that group.
  - The phone accepts `ws` and `t0` on every message type, and `cs` only on a `cmd` whose `ws` is a whole number.
  - Undo uses `x:'s'` for Cancel set; the phone maps it to `uk:start`.
- **Integrator:**
  - V3-CONTRACTS §15.1, §15.4, §15.7 and §15.8 were edited (the decisions above, the measured costs, 31 cases). I did not touch the §15.0 table, to avoid conflicts, so mark the "Phone Java" wave-2 row as built there.
  - The fixture gained WC17b, so the watch replay and the sim test from the W2b/S lanes will see 31 cases.
  - `local.properties` (sdk.dir) and the `workout-app/node_modules` symlink are untracked in the worktree and must not be committed.

Key files (all under /home/user/wt-n2/workout-app/android/app/src/):
- main/java/app/forma/training/WatchSync.java (new)
- WorkoutSession.java, GarminLink.java, WorkoutWatch.java, WorkoutMirror.java, WorkoutSessionJson.java, WatchMetrics.java
- test/java/app/forma/training/WorkoutWatchSyncTest.java and WatchSyncTest.java (new)

JS-side files touched:
- /home/user/wt-n2/workout-app/src/native/workoutSession.android.test.ts
- /home/user/wt-n2/workout-app/src/features/focus/__fixtures__/liveViewCases.ts and liveView.json
- /home/user/wt-n2/workout-app/src/features/focus/liveView.test.ts
- /home/user/wt-n2/workout-app/docs/V3-CONTRACTS.md
