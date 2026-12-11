# T-N (tennis on the phone, native): what the docs need at merge

Branch `tennis-tn` (worktree /home/user/wt-tn). It starts at 0f66d07 (sync v4 waves 1 and 2) and has `tennis-tj` merged in (32ceaba). Nothing was written into docs/.

Where these notes go:
- V3-CONTRACTS, the Garmin / tennis section: §1–§4.
- NATIVE-V2.md: the files (§1) and the limits (§2).
- GARMIN.md: the protocol rows (§4) and §5.
- The decision log: §6.

## 1. Files

| File | What |
|---|---|
| `TennisStore.java` (new) | Holds the summaries until JS takes them. Keeps the tombstones, and the caps and expiry. |
| `WorkoutWatch.java` | `parse` reads `t:"tennis"` (`parseTennis`, `tennisProblem`, `tennisJson`). It also reads `tn` on any message, and adds `isTennisSid`, `isMatchId` and `ERR_BUSY`. |
| `GarminLink.java` | The tennis branch (`onTennis`), `tk` on sends (`TennisAcks`, `withTennisAck`), `tk` in `contentKey`, and `showsWorkout` (the `watchHeardAt` rule). |
| `WorkoutSessionPlugin.java` | `getTennisMatches()`, `ackTennisMatch({mid, v})`, and the event `'tennis'`. |
| `WatchMetrics.java` | `drop` keeps every `tw…` id. A `tw…` id's files expire after 7 days (`TENNIS_STALE_MS`). |
| Tests | `TennisStoreTest`, `WorkoutWatchTennisTest` (new); `GarminLinkTest`, `WatchMetricsTest`, `WorkoutSessionTest` (added to). On the JS side, `src/native/tennisWatch.test.ts` now pins the Java side of the contract, and `workoutSession.android.test.ts` pins the new `watchHeardAt` rule. |

## 2. The summary: how native reads it (`WorkoutWatch.parse`)

**Not a message at all** (`parse` returns null: no store, no ack, and `watchHeardAt` is not touched):
- `m` is not `^tw\d{9,11}$`;
- `v` is not a whole number from 1 to 999;
- `st` is `"live"` (the v1 phone ignores it);
- `p` is not 1.

**A good summary** follows the rules of `parseSummary` in `src/core/tennisScore.ts`, so JS can read any body that native keeps as good. `tennisWatch.test.ts` checks the shared limits.
- `a` and `b` are whole numbers ≥ 1, with 0 < b − a ≤ 12 h;
- `st` is absent or `"end"`;
- `f` holds ≥ 6 numbers: sets 1 or 3, the other five each 0 or 1;
- `g` has ≤ 3 rows, each of exactly 5 whole numbers from 0 to 99, with the kind ≤ 3;
- `r` is 0–2;
- `pw` is 2 numbers from 0 to 9999;
- `pl` has ≤ 64 numbers from 0 to 2³¹−1;
- `pn` is ≤ 15 × `pl` length;
- `ps` has ≤ 8 rows of `[start, end ≥ start, g ≥ 1, saved 0/1]`;
- `pz` has ≤ 8 rows of `[start, end ≥ start]`;
- `du`, `kc`, `ha` and `hm` are not checked (JS clamps or drops them).
- Only the summary keys are stored: `t p ws t0 m v st a b du f g r pw pl pn ps pz kc ha hm`.

**A malformed body with a valid `m` and `v`** is still a tennis message:
- it is flagged `bad`, with the first key that failed (`why`);
- it is stored as it came, bounded: depth 6, 1,024 values, strings cut to 256 characters, at most 8 KB of JSON, and beyond that only `{t, m, v, cut}`;
- it is acknowledged to the watch, so the watch stops sending it.

**Never throws.** Any input, including NaN or Infinity, keys that are not strings, odd nesting, or a sorted map with keys of another type, gives null or a tennis message. The test feeds 6,000 random maps.

## 3. TennisStore

- **File.** `files/tennis/<mid>.json` holds `{mid, v, at, json, bad?}`.
  - `json` is the summary as JSON text.
  - `at` is when the phone received it (epoch ms).
  - The file is written to a temp file and renamed, so it is written whole or not at all.
- **Receive.** Each summary the watch sends is handled in this order:
  1. `v` ≤ the match's tombstone: acknowledged again with the tombstone's `v`. It is not stored, and there is no event.
  2. `v` ≤ the stored `v`: acknowledged again with the stored `v`. There is no event.
  3. A malformed `v` over a good stored one that JS has not taken yet: acknowledged with its own `v`, then **dropped**. A broken resend never replaces a good match. Once JS has acknowledged the good one, a malformed revision is stored for diagnostics.
  4. Otherwise it is written, and the event `'tennis'` `{mid, v}` fires.
  5. A write that fails gets **no acknowledgement**, so the watch sends it again.
- **`getTennisMatches()`** returns `{matches: [{mid, v, json, bad?, why?}]}`, the oldest match first, ordered by the start in its id.
  - `json` is always text.
  - `why` (new, diagnostics only) is the key that failed in a malformed body.
- **`ackTennisMatch({mid, v})`**:
  - deletes the file only when the stored `v` ≤ `v`;
  - sets the tombstone to `max(tombstone, v)`;
  - returns `{ok: true}`.
  - It returns `{ok: false}` when `mid` is not a match id, or `v` is not a whole number from 1 to 999.
- **Tombstones.** They are kept in SharedPreferences `spotter_tennis`, key `tombs`, as `[[mid, v], …]`, oldest first.
  - The newest 200 are kept. A re-ack makes a tombstone the newest again.
  - A value that cannot be read counts as no tombstones.
- **Caps and expiry.** They run when the store opens and after each write. Each summary dropped this way leaves its tombstone.
  - Malformed summaries: kept 7 days, and at most 10 (the oldest received go first).
  - Any summary: kept 60 days, and at most 50.
  - Files that cannot be read, and leftover `.tmp` files, are deleted.

## 4. GarminLink

- **A `tennis` message**, after the D38 `ws`/`t0` echo that every level-4 message gets:
  - `TennisStore.receive`;
  - when it is acknowledged, `tk` is set for the device that sent it (for every known device if the SDK named none);
  - the event fires when it is new;
  - then the usual answer: a **forced** state (`WorkoutSession.watchState`, which is the idle state when no workout runs).
- **`tk: [mid, v, hg, hn]`** goes on every state sent to that device for **10 minutes** after the last store or re-ack (`TENNIS_ACK_MS`).
  - `hg`/`hn` = `WatchMetrics.ackFor(mid)` at the moment of the send, or `-1, -1` when nothing is stored.
  - Each device holds one `tk`: the newest summary acknowledged on it.
  - `tk` is kept in memory only. After the phone's process restarts, the watch's next resend brings it back.
  - It is not stripped for a watch below level 4.
- **contentKey.** `tk` counts as content by `[mid, v]`; its `hg`/`hn` ride along like `hg`/`hn` do.
  - So an idle state equal to the last one delivered still goes out when `tk` is new.
  - The same `tk` again is no change.
- **`watchHeardAt`** (`showsWorkout`) is **not** refreshed by:
  - a tennis summary;
  - an `hr` or `rec` whose `sid` is `^tw\d+$`;
  - `rec` `st:"failed"` with `err:"busy"` (the recorder refusing a phone session during a match, §6.2);
  - any message with `tn: 1`.
  - Everything else refreshes it as before, and `bye` still clears it.
- **`WorkoutSession.onWatchRec`** is unchanged. A `tw…` rec never touches the session; a JUnit checks it.

**WatchMetrics**
- HR is keyed by `sid` as before, and a match id is a valid `sid`.
- `dropWatchMetrics({keepSids})` keeps every `tw…` id.
- A `tw…` id's files go 7 days after they were last written; a session's still go after 30 days. JS stops draining a match id after 3 days.

## 5. What the watch lane (T-W2b) must match

1. **Summary shape.** Send exactly the rules in §2, or the summary is stored as malformed and never reaches the log.
   - `ps` rows `[start, end, g, saved]` with end ≥ start and g ≥ 1.
   - `pz` rows `[a, b]` with b ≥ a.
   - `f` with its first six entries as in §2.
   - `g` rows of exactly 5.
   - The watch code in T-W2a (`TennisRun.summary`) fits these rules.
2. **Never send `st:"live"` in v1.** The phone ignores it and never acknowledges it.
3. **`tk` may repeat** for 10 minutes and may name a match that is no longer pending: both are no-ops.
   - Its `v` can be **higher** than the one the watch sent (the phone holds a newer revision, or a tombstone). Keep the rule "drop pending entries with `m == mid` and `v ≤ tk.v`".
4. **`hg`/`hn` in `tk` are -1, -1** when the phone holds no HR for the match. `Recorder.onAck(mid, hg, hn, now)` must ignore `hg < 1`.
5. **No HR ack during a match.** Every state carries `hg`/`hn` of the phone session's `sid`, never of the match. A match's stream gets an ack only through `tk`, in the 10 minutes after each summary. The tennis HR stream must not wait for an ack.
6. **One `tk` per device.** With several pending summaries in one round, the phone acknowledges the newest per device, so the others may need another round. The watch's 30 s round (or the 10 s phone-triggered one) covers this.
7. **Every summary gets a forced state in reply.** Session receives it as usual. The `onIdle` guard (§4.1) must hold, because the reply is the idle state when no phone workout runs.
   - When the phone cannot write the summary, the reply carries no `tk`. The watch's `PHONE_RESEND_MS` (10 s) then bounds the resend loop.
8. **Mark tennis on the screen with `tn: 1` (new, optional).**
   - The case: while `TennisRun.onTop()`, Session's ALIVE hello (or a press) for a phone workout still running underneath reaches the phone. It would mark the watch app as showing the workout, and the phone would then leave the rest-end alert to the watch, whose Session buzzes are muted during a match.
   - The fix: put `tn: 1` on those messages. The phone then keeps its own alert. Old phones ignore the key.
   - Without it, only the summary, the `tw` hr/rec and `rec failed err:"busy"` are excluded.
9. **Match id.** `"tw"` + `Time.now().value()` at the start: 10 digits until 2286. The phone accepts 9 to 11.

## 6. Deviations and additions (for the decision log)

1. **A malformed revision never replaces a good one** that JS has not taken. It is acknowledged and dropped. The design said "latest v".
2. **`tk.v` is the highest revision the phone holds or has finished** for the match: the incoming `v`, the stored one, or the tombstone.
3. **`why`** is added to each list entry of a malformed summary.
4. **`st:"live"` is not stored and not acknowledged.** The design only said the v1 phone ignores it.
5. **New marks that do not refresh `watchHeardAt`:** `tn: 1` and `rec failed err:"busy"`.
6. **Caps and expiry, with numbers.** These are the two known gaps from the T-J review:
   - malformed summaries: 7 days or 10;
   - all summaries: 60 days or 50;
   - a match's HR files: 7 days.
7. **`WorkoutWatch.parse` catches RuntimeException** and returns null. Before, a map that could not be read threw on the main thread.
8. **`v` range.** Native accepts 1–999. JS's `parseMatches` also takes 0, but native never lists 0.

## 7. Tests and results (11 December)

- **`./gradlew testDebugUnitTest assembleDebug`:** passes. 23 JUnit classes, 293 tests, 0 failures.
  - New: TennisStoreTest (14), WorkoutWatchTennisTest (10).
  - Grown: GarminLinkTest (34), WatchMetricsTest (14), WorkoutSessionTest (33).
- **A mutation check** of 5 rules: each was caught.
  - the `tw` keep in `drop`;
  - the ack's `v` guard;
  - `tk` `hg`/`hn` riding along in the content key;
  - `showsWorkout`;
  - the `pn` limit.
- **`npx tsc -b`:** clean.
- **Full vitest:** 2,520 tests, 1 failure. The failure was the source pin of the `watchHeardAt` rule, which was updated after the run. `src/native` passes again (6 files, 63 tests).
- **e2e `tennis-watch.spec.ts` on phone-390** (vite preview on port 5371): 3 passed. The 8 gallery cases skip without `TJ_SHOTS`.
