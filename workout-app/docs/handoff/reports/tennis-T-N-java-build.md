# Report: tennis-T-N-java-build

## T-N report: tennis on the phone, native side

The merge of `tennis-tj` and the §5.4 native scope are both built. Gradle tests and `assembleDebug` pass, `tsc` is clean, and the tennis e2e passes.

One thing is not fully verified: the single full vitest run had 1 failure. It was a test that pins the GarminLink Java source. I updated that pin after the run, and `src/native` passes again, but the full suite was not run a second time.

Branch is `tennis-tn` in /home/user/wt-tn. Nothing was pushed, and nothing in other worktrees or docs/ was touched.

### Merge (Step 0)
- `git merge --no-ff tennis-tj` → 32ceaba, signed, with the trailers.
- **No conflicts.** No file changed on both sides since 15ef699.
  - The JS lane's hooks into `watchSync.ts`, `WatchMetricsSync.tsx`, `DataSection.tsx` and `AppShell.tsx` fit the wave 1/2 code unchanged.
- **Checks on the merged tree:**
  - `npx tsc -b` is clean.
  - Tennis and focus vitest: 21 files, 507 tests, all passing.

### Commits (all signed, all with the trailers)
- 9bde2c7: `WorkoutWatch` reads the `t:"tennis"` summary (+ `WorkoutWatchTennisTest`).
- cfafe15: `TennisStore` with tombstones (+ `TennisStoreTest`).
- 1d6f25d: GarminLink `tk`, the plugin methods and event, the `watchHeardAt` rule, WatchMetrics `tw` keep and expiry (+ tests in GarminLinkTest, WatchMetricsTest, WorkoutSessionTest).
- 79683e2: `workoutSession.android.test.ts`, updated source pin of the `watchHeardAt` rule.
- 9c39381: `tennisWatch.test.ts` now also pins the Java side of the contract.

### Files
Under `workout-app/android/app/src/`:
- main: `TennisStore.java` (new), `WorkoutWatch.java`, `GarminLink.java`, `WorkoutSessionPlugin.java`, `WatchMetrics.java`
- test: `TennisStoreTest.java` and `WorkoutWatchTennisTest.java` (new); `GarminLinkTest.java`, `WatchMetricsTest.java`, `WorkoutSessionTest.java`

Under `workout-app/src/native/`: `tennisWatch.test.ts`, `workoutSession.android.test.ts`.

`local.properties` was created and is git-ignored, not committed.

### The contract as built
- **Plugin `WorkoutSession`:**
  - `getTennisMatches()` → `{matches:[{mid, v, json(text), bad?:true, why?}]}`, oldest match first.
  - `ackTennisMatch({mid, v})` → `{ok}`. It deletes the file only when the stored v ≤ acked v, and sets the tombstone to max(tombstone, v). `ok:false` for an invalid mid or v.
  - Event `'tennis'` `{mid, v}` when a new or newer revision is stored.
- **`WorkoutWatch.parse`:**
  - Returns null (no store, no ack) when `m` is not `^tw\d{9,11}$`, `v` is not 1–999, `st` is `"live"`, or `p` is not 1.
  - Otherwise it checks the body by the same rules as JS `parseSummary`.
  - A malformed body is still kept and acknowledged, flagged `bad` with the key that failed, as bounded JSON (8 KB at most).
  - A good one keeps only the summary keys.
  - It never throws: it now catches RuntimeException, and a 6,000-map fuzz test covers it.
- **`TennisStore`:**
  - One file per match, `files/tennis/<mid>.json`, holding the newest v.
  - Tombstones: the newest 200, in SharedPreferences `spotter_tennis` (key `tombs`).
  - A resend at or below the stored v or the tombstone is acknowledged again, with no event.
  - A malformed revision never replaces a good one JS has not taken yet (acknowledged and dropped).
  - A failed write is not acknowledged, so the watch sends it again.
  - Limits: malformed summaries 7 days or 10 at most; any summary 60 days or 50 at most. Each one dropped leaves its tombstone.
- **GarminLink:**
  - A summary is stored, the event fires, and the watch gets a forced state in reply.
  - That device gets `tk:[mid, v, hg, hn]` on every state for 10 minutes. `hg`/`hn` come from `WatchMetrics.ackFor(mid)` at send time, or -1, -1 when nothing is stored.
  - `tk` counts in contentKey by `[mid, v]` only; `hg`/`hn` ride along.
  - `watchHeardAt` is not refreshed by a summary, by `tw` hr/rec, by `rec failed err:"busy"`, or by any message with `tn:1`.
- **WatchMetrics:** `drop(keepSids)` keeps every `^tw\d+$` id. A `tw` id's HR files expire after 7 days unwritten; sessions still expire after 30.

### Tests and results
- **Gradle** (`./gradlew testDebugUnitTest assembleDebug`, `--no-daemon --max-workers=2`): BUILD SUCCESSFUL. 23 classes, 293 tests, 0 failures, and the APK is built.
- **New JUnit coverage:**
  - parse: valid, 37 malformed shapes, not-a-summary and old shapes, a never-throws fuzz, and the golden summary;
  - store: keeps the latest, v ordering, tombstone re-ack, the 201st tombstone drops the oldest, ack v guard, bad vs good, caps and expiry, broken files;
  - GarminLink: forced reply, the `tk` 10-minute window per device, `tk` contents, contentKey, `showsWorkout`;
  - WatchMetrics: `drop` keeps `tw`, `tw` expiry;
  - a tennis rec does not touch the current session.
- **Mutation check:** 5 hand mutations of the new rules, all 5 caught.
- **`npx tsc -b`:** clean.
- **Full vitest** (`CI=1 --maxWorkers=2`, run once): 2,519 passed, 1 failed. The failure was the old pin of `GarminLink.onWatchMessage`. After updating it, `src/native` passes (6 files, 63 tests).
- **e2e:** `tennis-watch.spec.ts` on phone-390, against my own vite preview on 5371 via `E2E_BASE_URL`: 3 passed. The 8 gallery cases skip without `TJ_SHOTS`. The preview server is stopped.

### What T-W2b must match
1. **Summary shape** as `parseSummary` reads it:
   - `ps` rows `[start, end≥start, g≥1, saved 0/1]`, `pz` rows `[a, b≥a]`;
   - `f` with its first 6 entries as the format, `g` rows of exactly 5;
   - `pn` ≤ 15·`pl` length, `pl` ≤ 64 entries;
   - 0 < b−a ≤ 12 h.

   Otherwise the summary is kept as malformed and never reaches the log.
2. **Never send `st:"live"` in v1.** It is never acknowledged.
3. **`tk` repeats** for 10 minutes and may name a match that is no longer pending.
   - Its v can be higher than the one the watch sent (the phone holds a newer revision, or a tombstone).
   - Keep the rule "drop pending with `m==mid` and `v ≤ tk.v`".
4. **`hg`/`hn` in `tk` may be -1, -1.** `Recorder.onAck` must ignore `hg < 1`.
5. **A match's HR stream gets no ack during the match.** States carry the phone session's `hg`/`hn` only, and the only ack for a match is `tk`'s, in the 10 minutes after each summary. The stream must not depend on an ack.
6. **Only one `tk` per device:** the newest acknowledged summary. Several pending summaries may take more than one resend round.
7. **Every summary gets a forced state in reply** (the idle state when no workout runs), so the `onIdle` guard must hold.
   - A summary the phone failed to write gets a reply without `tk`. `PHONE_RESEND_MS` then bounds the resend loop.
8. **New and optional: `tn:1`.** While `TennisRun.onTop()`, put `tn:1` on Session's hellos and presses. Otherwise a hello from a phone workout running underneath marks the watch app as showing the workout, and the phone leaves the rest-end alert to the muted watch. Old phones ignore the key.
9. **Match id:** `"tw"` + `Time.now().value()` at the start. The phone accepts 9 to 11 digits.

### Notes for the lead
- Docs notes are in /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tn-docs-to-add.md. They cover the files, the contract, the store rules, the T-W2b list above, the deviations for the decision log, and the test results.
- **Deviations from the design:** the "bad never replaces good" rule, the `why` key, the `tn:1` mark, the busy-rec rule, live summaries neither stored nor acknowledged, and the caps and expiry numbers.
- The two native gaps the JS review raised are now built: expiry of a match's HR files, and the cap and expiry of malformed summaries.
