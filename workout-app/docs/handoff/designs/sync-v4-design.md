# Spotter watch and phone sync: final design (sync v4, D35)

Base: branch `claude/workout-tracking-app-ls1czg`. Line numbers were checked on `a99a4b8` and `911568a`. The watch, Java and focus files cited here are the same in both commits, and the designs under review cite `e3034ce`.

The owner's request, verbatim: "חשוב בשעון שיהיה ראקטיבי. ושלחיצה ישר תפעיל מה שאני רוצה שזה יפעיל וחשוב שיעבוד בסנכרון טוב עם הטלפון כי כרגע יש פער".

That is three requirements:
1. **Reactive.** The watch must feel immediate.
2. **Right action.** A press must do at once what the owner means.
3. **In sync.** The watch and the phone must agree, with no gap.

The press table, on its own, is in `press-table.md` next to this file.

---

## 0. The design on one page

- **D35: what the buttons mean.** START (and a tap, and LAP) now means "start the set" and then "done". These are the phone card's two taps (D33). The old one-press "log the set" moves to the menu as "Set N already done".
- **Every press is local first.**
  - The screen changes in the same frame as the press, with a haptic that differs for start, done and refused.
  - The watch predicts the phone's next state, including the next rest, from a preview the phone sends (`nn`).
  - Nothing waits for the phone except undo.
- **Protocol v4.** `p` stays 1; the watch says `av:4`.
  - The watch sends a cumulative, acknowledged command list `cs`. Each entry has a sequence `q`, and the phone acknowledges with `aq`. An entry stays in the list until it is acknowledged, so a press is never lost.
  - Each entry carries its press time `pt` in phone session ms. The phone back-dates the command to that time.
  - Phone states carry absolute anchors in session ms: `ps` for the phase start and `re` for the rest end. The watch converts them with a clock offset bounded from both sides (Cristian/NTP style), so the timers on the two screens agree within half a second.
- **Reconciliation.** The watch takes the phone's state as the base and replays its unacknowledged presses on top. Every replayed press is bound to a set and conditional on the phase, so replaying it is safe.
  - A state the watch has already seen past cannot flip the screen back.
  - The watch buzzes only when the phone really disagreed with a press it acknowledged.
- **Phone hygiene.**
  - The reply to the watch goes out first, at send time and with fresh times.
  - Failed sends are retried.
  - Every command is answered, including duplicates and unknown sets.
  - Watch levels and acks are kept per device.
- **One shared fixture checks all three implementations.** `liveView.json` gets a `watch` section. JS (vitest), Java (JUnit) and the Monkey C pure modules (Node through `mc-module.mjs`) all replay it.

---

## 1. Root causes, ranked by how much of the felt gap each explains

The shares are estimates from reading the code, not measurements. Device check C1 in §12 measures the result.

| # | Cause | Share | Evidence | Fixed by |
|---|---|---|---|---|
| 1 | **START means "log", not "start"** (see the note below) | ~30% | `garmin/source/ButtonMap.mc:62-72`; `tools/button-map.test.mjs:46` pins START in REST to A_LOG; docs/DECISIONS.md:38 (D33) | D35 (W1) |
| 2 | **Done waits for a full phone round trip, and the screen locks on "Logged"** (see the note below) | ~25% | `Session.mc:1072-1074`, `:1066-1068`, `:1147-1150`, `:33`; MainView.mc:153-154 | Local prediction (W1, completed by `nn` in W2b) |
| 3 | **The watch timers run behind the phone's** (see the note below) | ~20% | WorkoutWatch.java:49, :70, :76; GarminLink.java:48, :668-670, :685-692; Session.mc:677-686 | Restamp at send (N1); anchors plus clock offset (N2 and W2b) |
| 4 | **Stale states snap the screen back** (see the note below) | ~10% | `Session.mc:19`, `:450-461`, `:617-619`, `:1520-1529` | Expectation guard (W1); `aq` replay (W2b) |
| 5 | **No feedback in the same frame** (see the note below) | ~10% | `Session.mc:772-781`; Feedback.tap only at `Session.mc:996` and `:1559` | `redraw()` and haptics (W1) |
| 6 | **The phone's send path** amplifies #2-#4 (see the note below) | ~5% direct | WorkoutSession.java:1153-1158; GarminLink.java:157-174, :672-676, :596, :600-603 | N1, N2 |
| 7 | **The watch's link queue** amplifies #2 and loses presses (see the note below) | ~5% direct | Link.mc:63-65, :93-95, :53-62, :130-138; Recorder.mc:24-26, :353-375 | W1 and W2b |

**Note on #1 (START means "log").** In REST and GO, START returns A_LOG. One press logs the set and jumps to the rest after it. Only the very first set (READY with sd==0) starts.

The phone card is start → done (D33). So at the gym the owner presses START to begin a set, and the watch and the phone both land on the rest after the set he is about to lift. The press does not do what he means, and the two screens then disagree with what he is doing.

**Note on #2 (done waits for a round trip).**
- START in WORKING (A_FINISH) sends `finish` and calls hold() with no local change. The running set stays on screen until the phone's answer arrives. Each way takes 1-3 s over BLE through Garmin Connect Mobile, and 6-8 s when messages cross (CIQQA-4866).
- The one-press log shows S_LOGGED. START and LAP are then ignored for up to LOG_WAIT_MS of 8 s.

**Note on #3 (timers run behind).**
- The phone stamps whole seconds when it builds the state: `ts` is floored, `el` floored, `rl` rounded.
- That state can wait in GarminLink's single pending slot for up to 10 s and is sent as built: `outgoing()` copies `latest`.
- The watch counts from the moment it receives the state, with no correction for transit, and lateBy works only in the first 10 s after boot.
- So every watch rest reads 1-4 s longer than the phone's, and more after a stalled send.

**Note on #4 (snap-back).**
- The guard after a press is a 3 s window (HOLD_MS), shorter than a typical round trip.
- Any state with a higher `rv` passes it, and logSet's hold() clears the phase/set guard.
- `_loggedUntil` is cleared by any newer `rv`, even one the phone sent before it saw the log.
- A refresh from an alarm, a heartbeat or a JS snapshot in that gap flips WORKING → ✓ → WORKING → REST.

**Note on #5 (no feedback in the same frame).**
- The only `requestUpdate` is in onTick, so a press appears up to 250 ms later.
- START, LAP, UP and DOWN never vibrate.

**Note on #6 (the phone's send path).**
- The watch reply is the last step of refreshLocked, after the card and the media.
- It then waits for a `main.post`.
- The send listener ignores the status, so a failed state is never retried.
- A command whose set key is unknown returns without any reply.
- `isDuplicate` drops an identical resend.

**Note on #7 (the watch's link queue).**
- After each delivery the next message waits for the tick: `_wakeAt = now`, and `send()` pumps only when `_wakeAt == null`.
- A command is dropped after 3 tries, and an undo that timed out is never resent.
- MAX_QUEUE 6 evicts the oldest message.
- An HR batch every 5 s keeps the link busy, and its messages cross the phone's states.

**A new race found while judging the designs (neither design caught it).**
- Moving `GarminLink.onSessionChanged` inline on the main thread (both designs do this) while refreshes from the plugin thread still `post` lets an older posted state overwrite a newer inline one in `latest`.
- Fix (N1): each state carries its `rv`. GarminLink keeps `latestRv` and drops any incoming state with `rv < latestRv`. An equal `rv` is accepted, because watchState does not bump `rv`.

---

## 2. Verdict on designs A and B

| Race or concern | Design A (watch-optimistic) | Design B (lean fast path) | Final |
|---|---|---|---|
| Press during an in-flight message | Cumulative list survives | Separate messages; per-message `q` | A's cumulative `cs` |
| Two quick presses | Guards | Guards and debounce | The watch's own guards with a "nope" haptic. START_DEBOUNCE is deleted. |
| A message lost, then a later one arrives | Survives (cumulative) | **Breaks**: "q ≤ lastQ = duplicate" acknowledges past the lost one, so the lost press is never applied, and B has no resend for a silent loss | Cumulative list, plus resend while unacked |
| Phone states out of order | Uses `tp` | Uses `rv` | `tp` guard (v4); `rv` guard (legacy) |
| Link lost mid-set | Pending list capped at 8; **breaks** when JS is slow, because the DEFERRED ack holds back acks for all later commands | No resend; presses dropped | Cap 16 with reps coalescing. Acks are never held back by a deferred undo, because the watch blocks cycle presses during an undo instead. |
| Phone app backgrounded | Native applies | Native applies | Native applies. Only undo can wait for JS, with a 10 s cap on the watch. |
| Phone screen off or Doze | Resend | None | Resend with backoff, and the watch's ALIVE hello wakes the phone |
| Card and watch pressed together | Bound to the set | Bound to the set | Bound to the set and conditional on phase, both on the phone and in the watch's replay |
| The next rest's set number on the predicted REST | `nn` from a reimplemented nextOpen/restAfter | `rs/nk/nl/nn` without sn/sc/en, **so set numbers are wrong** | `nn` built by running the mirror's own `finishLogged` on a copy, then `WorkoutWatch.state`, then picking keys. Nothing is reimplemented. |
| Reps or undo for the logged set | `lk` cannot be mapped, because the logged set is not in `plan.steps` | Provisional undo from `_hist` (complex) | Entries carry the **displayed cursor** `sk`. The phone resolves "logged set of cursor sk" itself. Undo is not predicted. |
| "LAP = skip" | Changes auto pace needlessly | n/a | Auto map unchanged |
| Timer drift | Bounds from both sides | `ow` = min RTT/2 (one-sided) | Decaying bounds from both sides, slewed |
| Latency target | M8 at 250 ms, which cannot be met over GCM | n/a | The screen changes in the same frame; the phone applies a press in ≤ 1.5 s median |
| Watch CPU and memory | Moderate | Low | Low: 3 small pure modules, no arrays of samples, one optional extra one-shot timer |
| Backward compatibility | Yes | Yes | Yes, both ways (§5.1) |
| Does each press do what the owner means? | D35 | D35 | D35, with the one-press log kept in the menu |

---

## 3. Targets

| Id | Target | How it is checked |
|---|---|---|
| T1 | A press changes the screen in the same frame. `requestUpdate` is called in the key handler, so the change shows ≤ 50 ms after the button event. | Code review: `redraw()` in press(). Device check C1. |
| T2 | The haptic plays in the key handler, distinct for start, done, nope and override | Device check C2 |
| T3 | The phone applies a watch press: median ≤ 1.5 s, p95 ≤ 4 s, with the phone connected and awake | Device check C3 (phone log timestamps) |
| T4 | When the prediction was right, confirmation changes nothing visible: no flip, no buzz | Fixture invariant `display ⊆ phone_after`; device check C1 |
| T5 | The watch's rest countdown and set timer agree with the phone's within ±0.5 s once a state has been exchanged (±1 s on the first state) | Node clock tests; device check C4 |
| T6 | A press on the card or app shows on the watch: median ≤ 2 s, p95 ≤ 5 s, phone awake | Device check C5 |
| T7 | No lost press: every cycle press the watch accepts is applied exactly once, or rejected visibly, across link loss of any length, the phone app in the background, Doze, and a phone restart | Sim test S; device check C6 |
| T8 | No snap-back: the watch never again shows a (phase, set, sets-done) it has already moved past, unless the override haptic fires | Sim test invariant |
| T9 | Watch cost: ≤ 12 KB more code and data; no new repeating timer (one optional one-shot); ≤ 1 transmit per press | CI build size line; code review |
| T10 | Compatibility: the new watch with a 3.0.1 phone works (legacy mode, D35 kept); a 3.0.x watch with the new phone works exactly as today | Fixture case WC25; JUnit level tests |

---

## 4. Behaviour (D35)

The full per-screen, per-button table is in `press-table.md`. The rules:

1. **Manual pace, the `ot` map.**
   - START and a screen tap act on the cursor set: READY, GO or REST → **start set N**; WORKING → **done**.
   - LAP is the same as START, except in DONE, where it stays the "Undo: hold BACK" hint.
   - UP and DOWN are unchanged: the logged set's reps in REST, and the next set's reps in GO and READY.
   - The menu (long BACK) gains:
     - "Set N already done": a one-press log of the cursor set from READY, GO or REST. This is the old START behaviour.
     - "Cancel set N" in WORKING (v4 phone only).
     - "Undo set N", which already existed.
2. **Guards are measured on the watch's own screen, and never silent.**
   - **Done** is refused when the set on screen has run for less than **3 s**. This matches the phone's SET_GUARD_MS.
   - **Start** from REST or GO, and "already done" from the menu, are refused for **2 s** after the log shown on screen. This matches START_GUARD_MS and LOG_GUARD_MS.
   - Start from READY is never refused.
   - While an undo waits for the phone, cycle presses are refused, for at most 10 s.
   - A refused press gives the "nope" haptic and the screen does not change.
   - START_DEBOUNCE_MS (`Session.mc:21`) and its code (`:1044-1050`) are deleted.
3. **Feedback** comes before anything is sent.

   | Event | Vibration |
   |---|---|
   | start | 1 tick (60%, 60 ms) |
   | done | 2 ticks (60/60, pause 90, 60/60) |
   | nope | 3 weak ticks (25/30, pause 60, ×3) |
   | reps edit | the existing `tap()` (40/40) |
   | override | 1 × 350 ms at 70% |
   | undo resolved | `tap()` |
   | rest end | unchanged `restEnd()` |

   All of them respect `vibrateOn`. After a done, the "✓ Set N" banner uses the existing toast (`showToastFor`, `Session.mc:1536`). S_LOGGED is no longer used: `justLogged()` returns false.
4. **The START label on screen** (MenuModel.startLabel):
   - Start, before a set.
   - Done, during a set. It is dimmed for the first 3 s; `startHintDim()` tells the view.
   - Finish, in DONE.

   The first-run hint key becomes `otHint2`, so the owner sees the new map once.
5. **The auto-pace map is unchanged**: START pauses or resumes, DOWN skips, UP adds 10 s, LAP undoes, long BACK opens the menu. Only the transport changes in v4 (§5.2).
6. **Accidental taps.** The screen tap still equals START, as it does today. If the device check shows accidental touches during sets, a setting to turn touch off is a follow-up. It is not part of this build.

---

## 5. Protocol v4

### 5.1 Versioning and detection

- **`p` stays 1.**
  - `Proto.VERSION` (`Protocol.mc:6`) is unchanged, because 3.0.x phones answer a different `p` with WATCH_OLD/PHONE_OLD.
  - The watch app level `Proto.APP_LEVEL` (`Protocol.mc:9`) goes from 3 to **4**.
- **The phone keeps a level per device.** It replaces the single static `watchAppLevel` (GarminLink.java:107) with `Map<Long, Integer> levelOf`.
  - A `hello` sets the device's level to its `av`.
  - Any message carrying `ws` sets it to at least 4, so a lost hello does not matter.
- **The phone sends the v4 keys (§5.3) only to devices at level ≥ 4.** For a device below 4, GarminLink strips V4_KEYS from the outgoing map, so a 3.0.x watch receives exactly what it receives today.
- **The watch's mode follows the last state it received.**
  - The state has `cy` ≥ 1 → **v4 mode**.
  - The state has no `cy` → **legacy mode**, the 3.0.1 phone path (§6.8).
  - No state yet in this run → presses are recorded in the Sync list but **not sent** until the first state decides the format. The hello has already gone out, and a state normally arrives in 1-3 s. If the first state is legacy, the pending entries are turned into legacy `cmd` messages, oldest first.
- **Compatibility matrix:**

  | Watch | Phone | Result |
  |---|---|---|
  | 4 | v4 | Full design |
  | 4 | 3.0.1 | Legacy mode. D35 kept, guards and haptics kept, degraded rest prediction, expectation guard. |
  | 3.0.x | v4 | Exactly today's protocol, plus the N1 hygiene (fresh times, retries) |
  | v2 (no `ot`) | any | v2 map unchanged |

### 5.2 Watch → phone

All messages keep `t` and `p:1`. The new keys:

| Message | Keys |
|---|---|
| `hello` | `{t:"hello", p:1, av:4, ws, t0}` |
| `cmd` (v4) | `{t:"cmd", p:1, ws, t0, rv, sid, cs:[E, ...]}` |
| `hr`, `rec` | the existing keys, plus `ws` and `t0` |
| `bye` | unchanged |
| `cmd` (legacy, to a 3.0.1 phone) | as today: `Proto.cmd` / `Proto.cmdSk`. `start` now also carries `sk`, which 3.0.1 ignores. |

Message-level fields:
- `ws` (Number). The watch run id.
  - Chosen at app start as `(Time.now().value() % 1000000) * 1000 + (System.getTimer() % 1000 + 1000) % 1000`. This needs no Math.rand and stays below 2^31.
  - It is restored from Storage together with any pending entries (§6.3).
- `t0` (Number). The watch's `System.getTimer()` at **transmit**. Link sets it in `pump()` and `sendAux()` on every message that has a `t0` key, including retries.
- `rv`. The last phone `rv` the watch saw. Kept for logs and legacy.
- `sid` (String). The phone session id of the plan these presses were made on, taken from the states. A message is only built when every pending entry has the same `sid`, because the pending list is cleared when `sid` changes (§6.3).
- `cs`. At most **16** entries, oldest first. All entries not yet acknowledged.

Entry `E = [q, c, sk, v, pt, x, pl]`:

| Index | Field | Type | Meaning |
|---|---|---|---|
| 0 | `q` | Number ≥ 1 | Sequence within `ws`, increasing by 1 per entry |
| 1 | `c` | String | `start`, `log`, `reps`, `nreps`, `skip`, `undo`, `pause`, `resume`, `hold`, `ae`, `as`. These are the names WorkoutWatch.parse already knows, plus `finish`, which a v4 watch sends only for the auto-pace skip in a hold. Manual pace never sends `finish`. |
| 2 | `sk` | Number | The stepKey of the cursor set **shown on the watch** when it was pressed. `-1` means "the cursor" (degraded mode, §6.4). |
| 3 | `v` | Number | The value for `reps`, `nreps` or `hold`; otherwise 0 |
| 4 | `pt` | Number | Press time in phone session ms (`pl + offD`, §6.2); `-1` if the watch has no clock estimate |
| 5 | `x` | String | Undo kind: `"l"` = the logged set, `"s"` = the started set. For `hold`, the legacy `ph` value verbatim. Otherwise `""`. |
| 6 | `pl` | Number | Press time on the watch, from `System.getTimer()` |

### 5.3 Phone → watch

All legacy state keys stay. `ts`, `el`, `rl` and `wt` are now **restamped at send** (N1, `WorkoutWatch.stamp`), so every watch benefits.

New keys, sent only to devices at level ≥ 4:

| Key | When present | Meaning |
|---|---|---|
| `cy` | always (v4) | `1`: the phone speaks sync v4 |
| `aw` | once this device has sent a v4 message | The `ws` that `aq` and `ad` refer to |
| `aq` | with `aw` | Every entry from `aw` with `q ≤ aq` has been handled (applied or rejected), and the state reflects it, except a deferred undo |
| `ad` | while an undo is deferred | The `q` of an undo the phone accepted but which JS must still apply |
| `tp` | when there is a plan | Phone session ms at send (`now − plan.startedAt`), stamped in GarminLink |
| `tw`, `tr` | once a message from `aw` has been received in this plan | Echo: the last `t0` received from `aw`, and its receipt time in session ms |
| `ps` | when there is a cursor and the phase is not DONE | Phase start in session ms (`snap.phaseStartedAt − plan.startedAt`) |
| `re` | REST, when `restEndsAt != null` | Rest end in session ms |
| `pu` | auto pace while paused | Pause time in session ms |
| `nd` | manual READY, GO or REST, cursor set timed | The cursor set's seconds |
| `nn` | manual pace (no `au`), phase READY, REST or WORKING | The preview of the state after the cursor set is done (below) |

`nn` is a Dictionary, `{sk, ex, sn, sc, en, w, nr, nx, mm, rl, nd}`, or `{ph:"done"}` when logging the cursor set ends the plan.
- It is built by running the mirror's own logic on a copy: `WorkoutMirror.afterDone(plan, snap, now)` (§7.2).
- From the result, `WorkoutWatch.state(...)` builds a state, and `nn` takes these keys from it:
  - `rl`: the rest seconds after the cursor set, `restEndsAt − at` in the copy;
  - `nr` and `nx` of the next set;
  - `mm` when it would show;
  - `nd` when the next set is timed.
- The watch fills in the rest of the predicted REST from its own state: `gn` = the current `sn`, `r` = the current `r`, `sd + 1`. `pr` is not predicted; it arrives with the confirming state.
- An optional saving: resend `nn` only when the cursor `sk` or the plan revision changed for that device. Build it unconditionally first.

### 5.4 How the phone resolves entries (WorkoutSession.pressWatchBatch)

Done under **one LOCK** with **one** `refreshLocked`. Entries are taken in ascending `q`, skipping any with `q ≤ ack.lastQ`.

- If `msg.sid` is not the current plan's `sid`, every entry is **rejected** and still acknowledged.
- `id(sk)` = `setIdForStepKey(sk)`, which searches `plan.steps`, the remaining walk starting at the cursor.
- "cursor" is `snap.stepIndex`'s set.
- Every applied command is marked `wg:1`, which means the watch enforced the guards (§5.5).

| `c` | `x` | Valid when | Applied as |
|---|---|---|---|
| start | | `sk ≠ -1`, `id(sk)` = cursor, phase READY or REST | `C_START {id}` |
| start | | `sk = -1`, phase READY or REST | `C_START {id: cursor}` |
| log | | `sk ≠ -1`, `id(sk)` = cursor, phase READY, REST or WORKING | `C_LOG {id, r: v > 0 ? v : null}`. From READY or REST this is the existing one-step start+log. |
| log | | `sk = -1`, phase WORKING | `C_LOG {id: cursor}` |
| reps | | phase REST, `id(sk)` = cursor, `logged != null` | `C_REPS {id: logged.setId, v}` |
| nreps | | `id(sk)` = cursor | `C_NEXT {id, r: v}` (as today, `pressFor`) |
| skip | | phase REST, `id(sk)` = cursor | `C_END_REST {id}`. The id check is new, in both the mirror and JS. |
| undo | `l` | phase REST, `id(sk)` = cursor, `logged != null` | `C_UNDO {id: logged.setId}` |
| undo | `s` | phase WORKING, `id(sk)` = cursor | `C_UNDO {id, uk:"start"}`, which is new in both the mirror and JS |
| pause, resume, hold, ae, as | | as `WorkoutWatch.parse` today, bound by `sk` | as today (`hold` takes `ph` from `x`) |
| finish | | auto-pace skip in a hold (and legacy): phase WORKING, `id(sk)` = cursor | `C_FINISH {id}` (as today, now bound to `sk`) |
| anything | | `id(sk) == null` (unknown set) or the condition fails | **rejected**: nothing applied, still acknowledged |

After every entry, `ack.lastQ = q`.

An undo can be valid but leave the native state unchanged, because the native undo stack was cleared by the last JS snapshot (`WorkoutMirror.java:612`). In that case:
- the phone sets `ack.dq = q` and `ack.dseq = cmd.seq`;
- the state then carries `ad = q`;
- once a JS snapshot is accepted with `nativeSeq ≥ dseq`, `dq` is cleared and that device gets a forced push.

Every batch ends with a **forced** reply to that device, even when every entry was a duplicate or rejected.

### 5.5 Back-dating

For entry `i` received at epoch `R`, with message `t0` and `startedAt = plan.startedAt`:

```
age_i   = max(0, t0 - pl_i)                          // the watch's own measure, always valid
hi_i    = R - age_i                                  // the press cannot be later than this
lo_i    = R - age_i - 15000                          // allows up to 15 s of transit and queueing
raw_i   = pt_i >= 0 ? startedAt + pt_i : hi_i
over    = max(0, max_i(raw_i) - R)                   // one shift for the batch keeps the gaps between presses
a_i     = clamp(raw_i - over, max(lo_i, floor_i), hi_i)
floor_i = max(snap.phaseStartedAt, snap.lastLogAt ?: 0, ack.lastAt, startedAt)  // read after entry i-1 is applied
```

- `ack.lastAt = a_i` after each applied entry, so the times of watch commands never go backwards.
- `touchedAt` stays the receipt time R (`WorkoutSession.java:856-896`).
- **`wg:1`.** The watch already enforced 3 s / 2 s on its own screen. So for `wg` commands the mirror and JS skip SET_GUARD, START_GUARD, LOG_GUARD, the end guard and UNDO_GUARD. A clamp that squeezes two presses closer together can then never reject a press the owner saw accepted.
  - A legacy watch sends no `wg`, and its guards stay as today.
  - A `wg` command keeps its set binding and phase check. Those are not guards.

### 5.6 Acks and duplicates

- **WatchAck**, per device id, persisted in SharedPreferences `watchAck.<id>` with `apply()`.
  - Fields: `{ws, lastQ, dq, dseq, lastAt, echoT0, echoAt}`.
  - A different `ws` resets `lastQ`, `dq` and `dseq` to 0.
- Messages with `cs` **bypass** `isDuplicate` (GarminLink.java:596). The cumulative list repeats entries by design, and `lastQ` decides.
- Persisting the ack is defence in depth. Re-applying is safe anyway:
  - start is phase-checked;
  - log, undo and skip are bound to the set, and the cursor has moved on after the first application;
  - reps and nreps carry absolute values.

### 5.7 Examples

The watch, in REST before set b1 (stepKey 1), presses START, then done 34 s later:

```
{"t":"cmd","p":1,"ws":482113907,"t0":5034120,"rv":57,"sid":"s-9f2",
 "cs":[[12,"start",1,0,60000,"",4998120],[13,"log",1,0,94000,"",5032120]]}
```

The phone's forced reply, abridged:

```
{"t":"state","p":1,"ph":"rest","sk":2,"sn":2,"sc":4,"en":1,"gn":1,"r":8,"rl":120,...,
 "cy":1,"aw":482113907,"aq":13,"tp":95812,"tw":5034120,"tr":95790,
 "ps":94000,"re":214000,"nn":{"sk":3,"ex":"Bench","sn":3,"sc":4,"en":1,"w":"80 kg","nr":8,"nx":"...","rl":120}}
```

---

## 6. Watch design

### 6.1 Modules

Three new **pure** modules hold all the sync logic, so it can be tested in Node without a compiler. Session only glues them in.

| File | Module | Holds |
|---|---|---|
| `source/Clock.mc` | `Clock` | Offset bounds, slew, phone-now, ceil/floor helpers |
| `source/Sync.mc` | `Sync` | Pending entry list: add, coalesce, cap, ack, resend schedule |
| `source/Cycle.mc` | `Cycle` | Display record: guards, predictions, replay, override key |

The pure-module rules (enforced by `tools/mc-module.mjs`):
- No `and`/`or`/`has`/`instanceof`/`new`.
- No method calls other than `.add` and `.size()` (after this round's mc-module change), and `Module.fn()`.
- Numbers only: no strings are compared, and phases and commands are numeric codes. Integer division goes through `Clock.div(a, b) = (a - a % b) / b`.
- Dictionaries are built as `{}` plus `d["k"] = v` (no `=>` literals). A missing key reads as null; test with `== null` only.
- No `//` inside string literals.

### 6.2 Clock

State: `c = [hasL, L, lAt, hasU, U, uAt, hasD, offD, dAt]`, a 9-Number array.

- On a state with `tp`, received at watch time `t3`:
  - `sL = tp − t3`
  - `L = hasL ? max(L − drift(t3 − lAt), sL) : sL`
  - `lAt = t3`
- If `aw == ws` and `tw`/`tr` are present:
  - `sU = tr − tw`
  - `U = hasU ? min(U + drift(t3 − uAt), sU) : sU`
  - `uAt = t3`
- `drift(dt) = div(dt, 10000)`. That is 100 ppm, about 2× the worst crystal.
- If `hasL && hasU && L > U`, the phone clock jumped. Reset both to this message's samples, and drop U if this message has none.
- Estimate: `est = hasU ? div(L + U, 2) : L + 500`.
- Slew, on each tick and each state:
  - `gap = est − offD`.
  - If `!hasD || |gap| > 1500`, then `offD = est` (a jump).
  - Otherwise move toward est by at most `div(now − dAt, 10)`, i.e. 100 ms per second.
  - `dAt = now`.
- `phoneNow(now) = now + offD`. Watch timers wrap after 24.8 days; differences stay correct in 32-bit Monkey C. The tests never wrap.
- **Reset** everything on a `sid` change, because the session-ms origin changed.
- Display helpers:
  - `elapsedS(ps, pn) = max(0, div(pn − ps, 1000))`
  - `leftMs(re, pn) = re − pn`
  - `ceilS(ms) = ms <= 0 ? 0 : div(ms + 999, 1000)`
- Press time: `pt = pl + offD`. It uses the **same** offset the screen uses, so a guard measured on the screen means the same thing in the phone's frame.

### 6.3 Sync (the pending list)

State: `s = [ws, nextQ, undoQ, undoState, undoAt, lastTp, sentAt, backoff]`, plus `p`, an Array of entries `[q, c, sk, v, pt, x, pl]` with numeric `c` and `x` codes. Protocol.mc maps them to strings.

- **`add(...)`**
  - For `reps`, `nreps` and `hold`: first **remove** any pending entry with the same `c` and `sk`. The new value goes in with a **new** `q`, because reusing an old `q` would be ignored by a phone that already saw it.
  - The cap is 16. When it is full, `add` returns false and the press is refused: nope, plus the toast "phone not connected".
- **`ack(aq)`** keeps only the entries with `q > aq`. It runs only when `aw == ws`.
- **`clear()`** empties `p` and the undo state. Session calls it when the `sid` changes; Session compares the `sid` strings with `.equals`, because pure modules never compare strings. Presses made on the old plan are void.
- **Resend.**
  - While `p` is not empty and no state has advanced `aq` since `sentAt`, resend after 1 s, 2 s, 4 s, then every 5 s.
  - Each resend builds a fresh message from `p` at that moment.
  - A new press sends at once, with no wait.
- **Undo** states: 0 none → 1 sent → 2 deferred (`ad == undoQ`) → 0 resolved (`aq ≥ undoQ` and `ad != undoQ`). `undoAt` limits the blocking to 10 s.
- **Persistence.** `Session.appStopping()` (the existing exit path) stores `[ws, nextQ, sid, p]` under the Storage key `syncP` when `p` is not empty. On start, if `syncP` exists, the app restores it, keeps that `ws`, resends, and deletes the key once it is acknowledged. A crash loses `p`: the phone keeps what arrived, and the Recorder keeps its laps.

### 6.4 Cycle (the display record and predictions)

The display record `d` is a Dictionary. Its keys match the state's, with `ph` as a numeric code: `ph, sk, ex, sn, sc, en, ec, w, r, nr, nx, gn, sd, st, mm, ps, re, nd, k, d, pr, nn, pz, pu, rk`. `rk` is "rest known" (1 or 0). Copying goes through a module const list `KEYS`, because `.keys()` is a method call.

**Guards** (`Cycle.guard(d, a, pn, undoBusy)`):

| Code | When |
|---|---|
| G_BUSY | `undoBusy` and the action is start or done |
| G_EARLY | done when `pn − d.ps < 3000`; start, or "already done", from REST when `pn − d.ps < 2000` (`ps` of REST is the log time) |
| G_OK | otherwise |

**Predictions.** Each is applied only when its condition holds; otherwise `d` is returned unchanged.
- **start** (`sk`):
  - Condition: `d.ph ∈ {READY, REST}` and (`d.sk == sk` or `sk == -1`).
  - Result: `ph = WORKING`, `ps = pt`, `r = d.nr ?? d.r`, `d = d.nd` when timed.
  - Kept: `ex, sn, sc, en, w`. In REST these already describe the cursor set (WorkoutWatch.java:44).
  - Cleared: `re, nx, gn, pr, mm`.
- **log from WORKING** (done):
  - Condition: `d.ph == WORKING` and the `sk` matches.
  - With `n = d.nn`:
    - `n.ph == DONE` → `{ph: DONE, sd: d.sd + 1}`.
    - `n` present → REST, built as:
      - from `n`: `sk, ex, sn, sc, en, w, nr, nx, mm, nd`;
      - from `d`: `gn = d.sn`, `r = d.r`, `sd = d.sd + 1`;
      - timers: `ps = pt`, `re = pt + n.rl * 1000`;
      - flags: `rk = 1`, `nn = null`.
    - `n` absent → **degraded REST**: `{ph: REST, sk: -1, gn: d.sn, r: d.r, sd: d.sd + 1, ps: pt, rk: 0}`. The rest shows "--" and the next set shows as "next set".
- **log from READY or REST** (the menu's "already done"): `start` then `log` at the same `pt`, with the same result as above.
- **reps** (REST, `sk` matches) → `r = v`. **nreps** (`sk` matches) → `nr = v`. **skip** (REST, `sk` matches) → `re = pt` (GO at once).
- **undo** (`l` or `s`): **not predicted**. The display is unchanged and the toast "Undoing…" shows (Hebrew "מבטל…").
- **pause/resume** (auto): `pz` and `pu` locally.
- `apply(d, e)` applies one entry, chosen by its numeric `c`. `replay(base, p)` calls `apply` for each pending entry in order. Replaying an entry twice has the same effect as once: after the first, the condition fails.
- `key(d) = d.ph * 100000000 + (d.sk + 1) * 1000 + d.sd`, used only to compare (ph, sk, sd).

**Degraded chain.** After a degraded REST, the next start is sent with `sk = -1`, and the done after it is also sent with `sk = -1`. On the phone a `-1` start applies only in READY or REST, and a `-1` log only in WORKING (§5.4), so an unbound command can never log a set that was not started. Once the link returns, the first state brings real `sk` and `nn` values.

### 6.5 Session glue and the view contract

Session stays the only class MainView, Menus and the Gallery talk to. The public names the Gallery uses are kept: `press`, `undo`, `confirmEnd`, `confirmExit`, `openMenu`, `endRest`, `endWorkout`, `togglePause`, `startHint`, `justLogged`, `hintShown`, `linkLost`, `overtime`, `rlMs`, `elapsed`, `restShown`, `markDirty`.

New state lives in one clearly marked region, `// ---- Sync v4 ----`, placed **before** `// ---- Timer ----`. Never append at the end of the file: the gallery lane appends its `(:gallery)` functions there.

Private fields: `_v4`, `_sync`, `_pend`, `_clock`, `_disp`, `_expKind`, `_expSk`, `_expUntil`.

- **`press(button)`** (v4):
  1. Map the action with `ButtonMap.cmd`.
  2. Check `Cycle.guard`. On G_EARLY or G_BUSY: nope, `redraw()`, return true.
  3. Otherwise `Sync.add`, `_disp = Cycle.apply(_disp, entry)`, set the fields from `_disp` (`fromDisplay()`), play the haptic, call `redraw()`, then `_link.send(Proto.cmdV4(...))`.
  4. The Recorder lap boundary is called as today: `_rec.boundary(sk)` on start and on done.
- **`applyState(msg)`** (v4): the steps in §8.
  - `fromDisplay()` sets `phase, setNo, exName, reps, nextReps, loggedNo, setsDone, stepKey, memo, timed/secs, ...` from `_disp`.
  - The timers read the Clock: `elapsed() = Clock.elapsedS(ps, pn)` and `rlMs() = Clock.leftMs(re, pn)`. `restShown()` returns `-1` when `rk == 0`.
- **`redraw()`**: `_dirty = false; _lastKey = frameKey(now); if (viewVisible) { WatchUi.requestUpdate(); }`. It is called at the end of `press()` (both outcomes) and of `applyState()`.
- **New queries for the view** (W1 adds the first three, W2b the last):
  - `restKnown()`: false means MainView draws "--".
  - `startHintDim()`: true while the done guard runs.
  - `pendingUndo()`: true while "Undoing…" shows.
  - `syncLate(now)`: true when a cycle entry has gone unacknowledged for more than 5 s. MainView draws a small hollow dot next to the clock. "No phone" (`linkLost`, after 75 s of silence) is unchanged.
- **Menu items are checked again when selected.** `Session.menuAction(item)` re-checks the phase and `sk` against `_disp`. A stale item gives nope and the toast "not now".
- **One-shot timer** (optional, W1 step 8): `_soon` (Timer.Timer) is used for the menu open (MENU_DELAY_MS), the next second of the rest countdown when that is less than 250 ms away, and the moment the rest ends (the buzz). With the existing 250 ms tick that makes 2 timers.

### 6.6 Link

These changes must stay in `send`, `sendAux` and `tick`, plus private helpers, because GalleryLink overrides those three methods. No transmit may happen outside them.

1. **Pump immediately after an asynchronous completion.**
   - `_inTx = true` is set around each `Communications.transmit` in `pump()` and `sendAux()`.
   - In `finished()`, after a success, call `pump()` directly when `!_inTx`. Otherwise set `_wakeAt = now`, which is a synchronous callback (`Link.mc:15`).
   - `send()` pumps when `!_busy && !_inTx` and no retry delay is pending. A separate `_retryAt` holds the retry delay, so "now" no longer blocks.
2. **`t0` stamping** in `pump()` and `sendAux()` (§5.2).
3. **Hello coalescing.** A queued hello is replaced by a new hello. No hello is queued while a `cmd` is queued or in flight.
4. **Cycle commands are never dropped by retries.**
   - Legacy `start`, `log`, `finish` and `skip` retry with backoff 0.7, 1.4, 2.8, then 5 s, until delivered.
   - Queue eviction (`:53-62`) removes non-cycle messages (hello, reps, nreps) first. If the queue holds only cycle commands, the new press is refused: nope and "phone not connected".
   - The `undo` no-retry special case (`:93-95`) is removed. In v4 the phone's binding makes a second copy harmless; in legacy an undo is acceptable to retry, because the phone's UNDO_GUARD and the undo stack bound it.
5. **v4 `cmd` slot.** `send(msg)` with `msg["t"] == "cmd"` and a `cs` key replaces any queued (not in-flight) v4 cmd. Never more than one v4 cmd waits.
6. **Optional.** A v4 cmd may go out while an HR batch is in flight (`PARALLEL_CMD = false` by default). Turn it on only if device check C3 shows presses waiting behind batches.

### 6.7 Recorder

- **W1:** HR_QUIET_MS (`Recorder.mc:26`) goes from 2000 to **5000**. That covers a round trip after a press, so the batch does not cross the reply.
- **W2b:** `sendBatch` (`:353`) also returns early while `Session.syncBusy(now)` (a cycle entry is unacknowledged, capped at 10 s). Recorder gets the session reference it already has the link through, or a predicate passed at `initialize`.
- HR_EVERY_MS stays 5000. Raise it to 10000 only if device check C3 shows crossings.
- `hr` and `rec` messages gain `ws` and `t0`, built in `Proto.hr` / `Proto.rec`.

### 6.8 Legacy mode (new watch, 3.0.1 phone)

- D35 holds: `start` (its `sk` is ignored by 3.0.1), `log {sk}` from WORKING, and the menu's "already done" as `log {sk}`.
  - "Cancel set" is hidden.
  - Undo is the legacy plain `undo` and is not predicted.
- Done predicts the **degraded REST** (`rk = 0`, rest "--") instead of S_LOGGED. START keeps working, with no 8 s lock.
- **Expectation guard** (replaces `_loggedUntil` and the `_opt*` handling for cycle presses; `hold()` is kept for reps, nreps and hold):
  - After start: `_expKind = 1`, `_expSk = sk`, `_expUntil = now + 8000`.
  - After done: `_expKind = 2`.
  - In `applyState`, while `now < _expUntil`:
    - for a start, ignore states where `ph ∈ {READY, REST} && sk == _expSk`;
    - for a done, ignore states where `ph == WORKING && sk == _expSk`.
  - Ignored states still refresh `_lastMsgAt`.
  - The first state that passes clears the expectation.
  - After 8 s any state is accepted. If it contradicts the prediction: the override haptic and the toast "Phone: <phase>".
- Timers stay the legacy receipt-based count, now fresh because N1 restamps the state at send.

---

## 7. Changes per file

### 7.1 Watch (`garmin/source`, `garmin/tools`)

| File | Lane | Changes |
|---|---|---|
| ButtonMap.mc | W1 | `ot` map: START → A_START in READY, GO and REST; **A_DONE (new, 12)** in WORKING; A_CONFIRM_END in DONE. LAP the same except DONE → A_UNDO_HINT. Header comment table updated. v2 map and auto map untouched. |
| MenuModel.mc | W1 | Items **I_ALREADY_DONE** (manual READY, GO, REST) and **I_CANCEL_SET** (manual WORKING, only when a `v4` flag is passed in). `startLabel`: A_DONE → L_DONE. `items(...)` takes `v4` as a new last parameter. |
| Menus.mc | W1 | The new items call `_s.menuAction(id)`. Existing calls unchanged. |
| Feedback.mc | W1 | `start()`, `done()`, `nope()`, `override()` (profiles in §4). `tap()`, `buzz()` and `restEnd()` unchanged. |
| Session.mc | W1 | See the W1 notes below. |
| Session.mc | W2b | See the W2b notes below. |
| MainView.mc | W1 | ≤ 10 lines: draw "--" when `restShown() < 0`; dim the START hint when `startHintDim()`. No other change; the redesign lane owns this file afterwards. |
| MainView.mc | W2b | ≤ 5 lines: the `syncLate` dot in `topLine`. |
| Txt.mc and resources strings (en, he) | W1 | "Set %1 already done", "Cancel set %1", "Undoing…", "Undone", "Not undone", "Not now", "Phone: %1", "Phone not connected", "✓ Set %1", and the new hint text (`otHint2`). |
| Link.mc | W1 | §6.6 items 1, 3, 4 |
| Link.mc | W2b | §6.6 items 2, 5, 6 |
| Recorder.mc | W1 | HR_QUIET_MS 5000 |
| Recorder.mc | W2b | `syncBusy` gate; `ws`/`t0` through Proto |
| Protocol.mc | W2b | APP_LEVEL 4. `hello` takes `ws, t0`. `cmdV4(ws, rv, sid, p)` builds `cs`, mapping numeric `c`/`x` to strings. `hr` and `rec` take `ws`. Constant `T0_KEY = "t0"`. Code tables `C_*` and `X_*` are shared with Sync and Cycle (pure modules read `Proto.C_START`, etc.). |
| **Clock.mc** (new) | W2a | §6.2 |
| **Sync.mc** (new) | W2a | §6.3, without Storage. Persistence lives in Session. |
| **Cycle.mc** (new) | W2a | §6.4 |
| FormaApp.mc | W2b | Only if `appStopping` is not already reached on every exit path; otherwise nothing |
| tools/mc-module.mjs | W2a | Allow `.size()`: the method-call regex becomes `(?!add\b|size\b)`, and `.size()` is translated to `.length`. |
| tools/button-map.test.mjs | W1 | New expectations: START in REST and GO = A_START (line 46 changes), START in WORKING = A_DONE, LAP the same except DONE |
| tools/menu-model.test.mjs | W1 | New items, the v4 flag, labels |
| tools/clock.test.mjs, sync.test.mjs, cycle.test.mjs (new) | W2a | Unit cases (§10.1), plus a replay of the fixture's `watch` section once J1 lands |
| tools/check.mjs | W2a | Add the three new tests to the list at `:669`. Touch nothing else, so it does not collide with the gallery lane's allowlist and RECEIVERS edits. |
| tools/check-mutations.mjs | W2a | One mutation per new file, e.g. a misspelled `Clock.div` call, to prove that check.mjs covers them |

**Session.mc in W1:**
- Delete START_DEBOUNCE.
- `press()` with the guards (measured on the legacy timers), haptics and `redraw()`.
- New A_DONE path: `doneSet(now)`. It flushes reps and nreps, sends `cmdSk("log",…)`, calls `_rec.boundary`, predicts the degraded REST, shows the toast and sets the expectation.
- `startSet` sends `cmdSk("start", …, sk)`.
- The expectation guard replaces `_loggedUntil` and `_opt*` for cycle presses (§6.8). `justLogged()` returns false.
- `menuAction`, `restKnown`, `startHintDim`, `pendingUndo`; hint key `otHint2`; `redraw()`.
- Optional: the `_soon` timer.

**Session.mc in W2b:**
- The `// ---- Sync v4 ----` region:
  - `ws` and persistence;
  - `_clock`, `_pend`, `_disp`;
  - the v4 branches of `press()` and `applyState()`;
  - `fromDisplay()`;
  - the timers through Clock when `_v4`;
  - `syncLate`, `syncBusy`;
  - the resend in `onTick`;
  - the auto-pace transport through `cs` (AutoEdge resend off when `_v4`).

### 7.2 Phone Java (`android/app/src/main/java/app/forma/training`)

| File | Lane | Changes |
|---|---|---|
| GarminLink.java | N1 | See the N1 notes below |
| GarminLink.java | N2 | See the N2 notes below |
| WorkoutSession.java | N1 | `refreshLocked` (`:1123-1159`): call `h.watch(WorkoutWatch.state(...))` right after the rv bump and prefs, **before** the alarm, alert, timers, card and media. Nothing else. |
| WorkoutSession.java | N2 | `pressWatchBatch(app, deviceId, ws, t0, sid, entries, receivedAt)`: one LOCK, the resolution (§5.4), back-dating (§5.5), WatchAck, deferral bookkeeping, one `refreshLocked`, and a forced reply flag for that device. `accept()` path: when `snapshot.nativeSeq ≥ ack.dseq`, clear `dq` and force a push. |
| WorkoutWatch.java | N1 | `Anchors` (`startedAt, phaseStartedAt, restEndsAt, pausedAt, auto`) returned next to the map; `static void stamp(Map m, Anchors a, long now)` recomputes `ts, el, rl, wt` with the same rules as `state()` (`:49`, `:70-76`). Pure. |
| WorkoutWatch.java | N2 | See the N2 notes below |
| WorkoutMirror.java | N2 | See the N2 notes below |
| GarminLinkTest.java | N1/N2 | contentKey; monotonic `rv` guard (as a pure static `accept(latestRv, rv)`); per-device level; strip V4_KEYS |
| WorkoutWatchTest.java | N1/N2 | `stamp`; v4 keys; `nn` for: middle set, last set (`{ph:"done"}`), superset 0 s rest, timed next set, a plan with an edited remaining walk |
| **WorkoutWatchSyncTest.java** (new) | N2 | Replays the fixture's `watch` section (§10.2) |
| WorkoutMirrorTest.java | N2 | `afterDone` matches `finishLogged` on the real mirror; UNDO kind start; END_REST id; `wg` |

**GarminLink.java in N1:**
- `onSessionChanged` (`:157-174`):
  - Inline when `Looper.myLooper() == Looper.getMainLooper()`, else `main.post`.
  - Both paths go through `applyLatest(state, rv)`, which drops `rv < latestRv`.
- `sendTo` (`:662-682`):
  - Stamp at send (`WorkoutWatch.stamp`).
  - The listener checks `status`: on failure, retry up to 2 times after 500 ms, unless a newer state is pending, in which case send that.
  - SEND_TIMEOUT_MS 10000 → **6000**, enforced with `main.postDelayed` so a missing callback cannot block.
  - A `pendingForce` set survives the in-flight wait.
- **contentKey suppression.** A non-forced state equal to the last one delivered to that device is not sent. The comparison ignores `ts, el, rl, wt, rv, tp, tw, tr, hg, hn`.
- The heartbeat fires 30 s after the last **delivery** to the device, not every 30 s.
- `watchAppLevel` becomes per device.
- A `cmd` with an unknown `sk` (`:600-603`), and any `cmd` caught by `isDuplicate`, gets a **forced** reply.
- `hello` and `hr`/`rec` get a forced reply too. The ALIVE hello and the HR ack must go out even when the content is unchanged.

**GarminLink.java in N2:**
- `onWatchMessage`: `ws` and `t0` update the device's WatchAck echo (`echoT0`, `echoAt = receivedAt`) and its level.
- A `cmd` with `cs` skips `isDuplicate` and calls `WorkoutSession.pressWatchBatch(...)`.
- `outgoing(device)`:
  - level < 4: strip V4_KEYS;
  - level ≥ 4: add `aw, aq, ad, tw, tr` from WatchAck and `tp` at send.

**WorkoutWatch.java in N2:**
- `state()` adds `cy, ps, re, pu, nd, nn`.
- `V4_KEYS` constant.
- `Message` parse: `ws, t0, sid, cs` into a `List<Entry>`, with tolerant parsing: a malformed entry is rejected but still counted in `lastQ`.
- `nn` builder (§5.3): calls `WorkoutMirror.afterDone`, then `state()` on the copy, then picks the keys.

**WorkoutMirror.java in N2:**
- `static Snapshot afterDone(Plan, Snapshot, long at)`: a pure copy that starts the cursor if needed, then runs the **same code** as `finishLogged`. Refactor `finishLogged` into a static helper both paths call.
- `Cmd` gains `wg` (Boolean) and `uk` (String).
- C_UNDO with `uk:"start"` pops the top undo entry only if it is the start of that id. `start(at)` records the started set id in its undo entry.
- C_END_REST with an id applies only when the cursor is that id.
- `wg` skips the guards in `tapAllowed`, `logSet` (`endGuardMs`, LOG_GUARD) and the UNDO_GUARD.

### 7.3 JS (`src`)

| File | Lane | Changes |
|---|---|---|
| src/features/focus/machine.ts | J1 | See the notes below |
| src/native/workoutSession.ts | J1 | `NativeCommand` type: `wg`, `uk`, `endRest` id. `watchCommandToNative` (`:485`) learns `cs` entries. New test-only `resolveWatchBatch(plan, state, entries, ctx)` mirrors §5.4 and §5.5 exactly, like the existing Java parse mirror. |
| src/features/focus/sessionPlan.ts | J1 | `toWatchState` (`~:281-342`, test-only) adds `cy, ps, re, pu, nd, nn`. `nn` runs `focusReducer` on a copy (TAP if needed, then TAP or LOG to done) → `toSnapshot` → `toWatchState` → picks the keys. |
| src/features/focus/__fixtures__/liveViewCases.ts | J1 | `WATCH_CASES` (§10.2); new `PRESS_CASES` for `wg`, `uk:"start"`, `endRest` id. The two cases "watch: START logs a set in one press from REST/GO" (`:294-295`) are renamed "watch: 'already done' logs …", with the same presses. |
| src/features/focus/__fixtures__/liveView.json | J1 | Regenerated with `UPDATE_FIXTURES=1 npx vitest run src/features/focus/liveView.test.ts`. New top-level key `watch`. |
| src/features/focus/liveView.test.ts | J1 | The `watch` section matches the cases. Invariant: for each case without `override`, `display` equals `phone_after` on DISPLAY_KEYS, and `re`/`ps` are equal. |
| src/features/focus/machine.v3.test.ts | J1 | Unit tests for the three machine changes |
| **src/features/focus/watchCycle.sim.test.ts** (new) | S | §10.4. Do not reuse the name `watchSync`: that file is the HR drain. |

**machine.ts in J1:**
- `NativeCommand` gains `wg?: 1` and `uk?: 'start'`, and `endRest` carries `id`.
- `tapEvent` (`:901-909`), `log` (`:954-978`) and `undo` (`:994-1022`): skip the guards when `wg`.
- A start's history entry records `start: setId`. `tap()` pushes `{logged: [], start: set.setId}` at `:891`.
- `undo(setId, 'start')` pops the top entry only if `entry.start === setId && entry.logged.length === 0`.
- END_REST with a `setId` does nothing unless the cursor is that set.
- `nativeToEvent` (`:1180-1230`) maps the new fields.

The tennis and preview lanes do not touch these files.

### 7.4 Docs (lane D)

- `docs/DECISIONS.md`: **D35** (the D35 button map; the one-press log moves to the menu; guards on the watch; sync v4 in brief).
- `docs/V3-CONTRACTS.md`:
  - §11.4 (`:461`): the fixture's `watch` section.
  - §13 and §13.1 (`:598`, `:603`): watch messages and keys.
  - §13.4 (`:676`): v4 keys.
  - §14.3 and §14.5 (`:741`, `:778`): auto commands through `cs`.
  - New **§15 "Watch sync v4"**: §5 of this document, nearly verbatim.
- `docs/V3-WORKOUT-UX.md` §2.8: the button table (copy `press-table.md`).
- `docs/GARMIN.md`: protocol level 4, the pure modules, and the compile and CI notes from §11.

---

## 8. Reconciliation rules (watch, v4)

On every state `S` received at watch time `t3`:

1. **`sid` change.** If `S.sid` differs from the last `sid`, reset the Clock, call `Sync.clear` (clearing pending), and take `S` as is.
2. **Order.** If `S.tp < lastTp` (same `sid`), ignore `S` except for `_lastMsgAt` (§9 F3). Otherwise `lastTp = S.tp`.
3. **Clock.** `Clock.onState(...)` with `tp`, `t3`, and, if `S.aw == ws`, `tw`/`tr`. Then slew.
4. **Ack.** If `S.aw == ws`:
   - `acked = entries with q ≤ S.aq`, then `Sync.ack(S.aq)`;
   - if `S.ad == undoQ`, undoState = 2;
   - if `S.aq ≥ undoQ` and `S.ad != undoQ`, the undo is resolved.
5. **Base and replay.** `base = display(S)`, then `_disp = Cycle.replay(base, pending)`.
6. **Override check.** `before = key(previous display)`.
   - If `acked` contains a start, log or skip and `key(_disp) != before`: the override haptic plus the toast "Phone: <phase>".
   - A change with nothing acknowledged, made on the phone or card, is silent. The owner made it.
   - A resolved undo: `tap()` and "Undone" when `key` changed; otherwise nope and "Not undone".
7. **Undo cap.** If undoState ≥ 1 and more than 10 s have passed since `undoAt`, set undoState = 0 and show the toast "Undo waits for the phone app". The entry stays pending if it is unacknowledged. When it lands, the phone re-checks its binding (§9 F12).
8. **Apply.** `fromDisplay()`; the rest-end buzz logic as today, but from `re`; `redraw()` if anything visible changed.

Why this never snaps back:
- A state sent before the phone saw a press has `aq < q`, so the press is replayed on top and the prediction stays on screen.
- A state sent after has `aq ≥ q` and already contains the press.
- The `tp` order makes an older state unable to land after a newer one.

On the phone, the matching rules:
- one LOCK per batch;
- `q` order;
- set binding and phase checks;
- the times of watch commands never go backwards;
- the reply goes out first, it is forced, and it is stamped at send.

---

## 9. Failure modes

| # | Situation | What happens | Handling |
|---|---|---|---|
| F1 | A press while a message is in flight (watch) | The new cumulative cmd waits in the single cmd slot | It goes out the moment the in-flight message completes (async pump), never later than the tick |
| F2 | Two quick presses | The second is in a guard window | Nope, nothing sent. A bounce cannot log twice or start and stop at once. |
| F3 | Phone states arrive out of order | An older `tp` lands after a newer one | Ignored (`tp`); legacy uses `rv` plus the expectation guard |
| F4 | A cmd message is lost | No ack | Resend with backoff (1, 2, 4, 5 s…) carrying all unacked entries |
| F5 | A reply is lost | The watch resends | Duplicates skip by `lastQ`; the forced reply carries `aq` |
| F6 | A duplicate delivery | Same entries twice | `q ≤ lastQ` skipped; `isDuplicate` bypassed for `cs` |
| F7 | Link lost mid-set, any length | No states, no acks | Predictions go one full cycle ahead (`nn`), then degraded (`sk -1`). `cs` up to 16 with reps coalescing, about 7 sets. "No phone" after 75 s. On reconnect, everything is applied back-dated within the age bound. When `cs` is full, presses are refused with "Phone not connected". |
| F8 | Phone app in the background (JS asleep) | Native mirror handles it | Commands apply natively and the reply is sent. JS replays the queue on resume with the same `at` values. Only an undo whose set was logged before the last snapshot waits for JS (`ad`). The watch blocks for 10 s at most (F12). |
| F9 | Phone screen off, Doze | Deliveries delayed | The watch's resend and its ALIVE hello (answered by a forced reply) wake the receiver. Back-dating hides the delay in the timers. Device check C6. |
| F10 | Card or app pressed at the same time as the watch | Both reach the phone | Binding plus phase checks: a stale watch `log` for an already-logged set is rejected, and a second `start` on a set that is WORKING is a no-op. The watch then shows the phone's state. The override haptic fires only when an acked watch press is contradicted (fixture WC8, WC9). |
| F11 | Plan edited on the phone mid-set | `sk` unknown or moved | Rejected, acked and forced; the watch reconciles with the override haptic (WC18) |
| F12 | Undo cannot be applied natively and JS is asleep | `ad` stays set | The watch shows "Undoing…" and blocks cycle presses for ≤ 10 s, then unblocks with the toast "Undo waits for the phone app". When JS applies it later, a forced push shows the result. If the owner pressed on meanwhile, the later press is rejected by its binding, and the watch shows the phone's state with the override haptic. Rare, and visible. |
| F13 | Phone process killed and restarted | Mirror restored from its saved queue | WatchAck is persisted; re-application is safe in any case (§5.6) |
| F14 | Watch app exits with pending presses | Pending entries would be lost | Stored under `syncP` in `appStopping` and restored with the same `ws` |
| F15 | Watch app crash | Pending lost | The phone has what arrived; the Recorder keeps the laps. Accepted. |
| F16 | Phone wall clock jumps (NTP) | Session ms jumps | L > U resets the bounds; a jump over 1.5 s snaps rather than slews |
| F17 | Clock still unknown when pressed | `pt = -1` | The phone uses `hi_i = R − age` (§5.5) |
| F18 | Phone sends while the watch sends (CIQQA-4866) | Messages cross and slow down | contentKey suppression (v4 timers need no time-only states), HR quiet window 5 s, no HR batch while unacked, no hello while a cmd is pending |
| F19 | JS rejects what native applied (the implementations drift apart) | The JS snapshot rebuilds native | The watch is overridden. Prevented by the shared fixture (§10.2). |
| F20 | Two watches | Two devices | Per-device level, ack and echo; each has its own `ws` |
| F21 | A new workout while presses are pending | Old `sk` values could match the new plan | `sid` on the message: the phone rejects and acks; the watch clears pending on a `sid` change |
| F22 | A menu item becomes stale while the menu is open | It would act on the wrong set | `menuAction` re-checks; nope plus "Not now" |
| F23 | 3.0.1 phone | No `cy` | Legacy mode (§6.8) |
| F24 | 3.0.x watch, new phone | Level 3 | No v4 keys; legacy parse; N1 hygiene |

---

## 10. Test plan

### 10.1 Watch pure modules (Node, run by check.mjs)

- **clock.test.mjs:**
  - First L only (the estimate is L+500).
  - L and U give the midpoint.
  - Drift decay loosens the bounds over 100 s.
  - L > U resets the bounds.
  - Slew is capped at 100 ms per second.
  - A gap over 1.5 s jumps.
  - `ceilS`/`elapsedS` at 0, ±1 ms and exact seconds.
  - `div` with negative numbers.
- **sync.test.mjs:**
  - `q` increases.
  - The reps coalescing takes a new `q`.
  - Cap 16: `add` returns false.
  - `ack` with `aw` mismatch does nothing.
  - `clear()` empties pending and the undo state.
  - The resend schedule is 1/2/4/5 s.
  - Undo states 0→1→2→0 and the 10 s cap.
- **cycle.test.mjs:**
  - Every guard boundary: 2999/3000 ms for done, 1999/2000 ms for start.
  - Every prediction, including degraded and DONE.
  - Replaying a pending list twice gives the same result as once.
  - `key`.
  - A guard measured with `offD` equals the phone-frame gap of the `pt` values.
- All three replay the fixture's `watch` cases once J1 lands. They read `src/features/focus/__fixtures__/liveView.json` from `garmin/tools`, two levels up.

### 10.2 The shared fixture: new `watch` section of liveView.json

Schema, one case:

```
{ name, plan, events,                  // phone history, as in `presses`
  off,                                 // phone session ms minus watch ms, assumed converged
  presses: [{ b, at }],                // b: "start"|"lap"|"up"|"down"|"menu:done"|"menu:undo"|"menu:cancel"|"menu:endRest"; at: watch ms
  receivedAt,                          // epoch ms the phone gets the batch (default: last press + 1500)
  state,                               // full v4 state the phone sent before the presses (toWatchState)
  sent,                                // the exact cs entries
  blocked,                             // indexes of presses that nope
  display,                             // the watch's predicted record (DISPLAY_KEYS)
  phone_after,                         // full v4 state after pressWatchBatch(sent, receivedAt)
  override }                           // true when the watch must buzz (conflict cases)
```

Who checks what:
- **JS (vitest)** generates `state` and `phone_after` (the machine plus `resolveWatchBatch` plus `toWatchState`) and checks `display ⊆ phone_after` unless `override`.
- **Java (JUnit, WorkoutWatchSyncTest)** loads the plan and snapshot, runs the real `pressWatchBatch` on the mirror, and compares `WorkoutWatch.state` with `phone_after`, key for key, ignoring `tp/tw/tr/ts/wt`.
- **The watch (Node)** runs Cycle and Sync from `state` and `presses` with `off`, and compares `sent`, `blocked` and `display`.

Cases. Plan `strength`; events `W1` = warm-up `w1` logged at T0+30 s with a 120 s rest; cursor `b1`; session ms = epoch − T0.

| Id | Case | Key expectations |
|---|---|---|
| WC1 | REST: START at 60 000 starts b1 | sent `[1,"start",sk(b1),0,60000,"",…]`; display WORKING b1, ps 60000; phone_after WORKING b1, ps 60000, aq 1 |
| WC2 | WORKING since 60 000: START at 63 500 = done | sent `log`; display REST b2, gn = sn(b1), ps 63500, re 183500, sd+1; phone_after equal |
| WC3 | Done at 62 999 | blocked [0]; sent [] |
| WC4 | REST: START at 31 999, then 32 000 | blocked [0]; start at 32000 |
| WC5 | REST: START twice, 300 ms apart | second blocked |
| WC6 | start 60 000 and done 64 000 in one message, received at 72 000 | phone_after REST b2, ps 64000, re 184000, aq 2 (back-dated) |
| WC7 | Last set: done → DONE predicted; START again | `nn {ph:"done"}`; display DONE; 2nd press = confirm end, nothing sent |
| WC8 | Card started b1 at 60 000 and logged it at 64 000; the watch still shows WORKING b1 and presses done at 64 500 | sent `log sk(b1)`; phone rejects (cursor b2); phone_after = card's REST b2 (re 184000); display REST b2, re 184500; same key, no override (the 500 ms is slewed) |
| WC9 | Card start at 60 000; watch start at 60 200 on the same set | phone no-op; ps 60000; display ps 60200; no override |
| WC10 | Two states, tp 9000 then tp 8000 | the second is ignored |
| WC11 | A state with aq 0 arrives after the press | display stays predicted (replay) |
| WC12 | The same cmd message twice | applied once; two forced replies, both aq 1 |
| WC13 | Message with q 1 lost; the next carries q 1 and 2 | both applied in order (the case that breaks Design B) |
| WC14 | REST: UP | sent `[1,"reps",sk(b1),v+1,…]`; phone REPS on w1; display r = v+1 |
| WC15 | REST: menu "Set b1 already done" at 40 000 | sent `log sk(b1)`; phone one-step; display REST b2, ps 40000 |
| WC16 | REST: menu "Undo" with the native stack empty | phone_after has `ad:1` and is unchanged; a second step (JS snapshot with nativeSeq) gives the undone state without `ad` |
| WC17 | WORKING b1: menu "Cancel set" | sent `undo x:"s"`; phone_after REST b1 again with the original re 150000 |
| WC18 | Plan edited so `sk(b1)` is gone | rejected; aq 1; override true |
| WC19 | New `ws` with q 1 after an old ws reached q 9 | applied (lastQ reset) |
| WC20 | Degraded: `start sk -1` in REST; `log sk -1` in READY | start applied to the cursor; the READY log rejected |
| WC21 | Superset with 0 s rest: done, then START after 2 000 ms | display GO at once (`re = ps`); the start at +1 999 is blocked, at +2 000 sent |
| WC22 | Timed set: start from REST | display `d = nd` |
| WC23 | cmd with an old `sid` | all rejected and acked; nothing applied |
| WC24 | Back-dating: `pt` 3 s after receipt (offset error); `pt` before the phase start | shifted as a batch; clamped to `floor`; `wg` keeps the 3 s gap accepted |
| WC25 | Legacy phone (no `cy`): START in WORKING | sent legacy `cmdSk("log", sk)`; display degraded REST; a stale WORKING state with a higher rv is ignored until it changes or 8 s pass |

New `presses` (mirror and JS):
- a `wg` watch log 1 s after its start is accepted;
- UNDO `uk:"start"`;
- END_REST with the wrong id does nothing;
- END_REST with the right id ends the rest.

### 10.3 JUnit and vitest additions

- **JUnit:**
  - WorkoutWatchSyncTest (the fixture);
  - GarminLinkTest (contentKey, rv guard, level per device, V4 strip, forced replies);
  - WorkoutWatchTest (`stamp`, `nn` variants);
  - WorkoutMirrorTest (`afterDone` equals the real `finishLogged` on 5 plans; `wg`; `uk`; END_REST id).
- **vitest:**
  - liveView.test.ts (the fixture and its invariants);
  - machine.v3.test.ts (`wg`, `uk:'start'`, END_REST id, start history entry).

### 10.4 Sim test S: `src/features/focus/watchCycle.sim.test.ts` (vitest)

- The watch side is Clock, Sync and Cycle, loaded with `loadModule` from `garmin/tools/mc-module.mjs`, plus a thin Session stand-in in TS.
- The phone side is the JS machine plus `resolveWatchBatch` plus `toWatchState`.
- The channel, with a seeded random source:
  - drop 20%, duplicate 10%;
  - delay uniform 0.3-8 s, asymmetric up/down;
  - reorder by delay;
  - card or app presses injected at 10% of steps;
  - link-down windows of 0-15 min.
- 500 scripts of 6-30 presses each.
- Invariants:
  1. Every watch cycle press accepted by the watch is applied by the phone exactly once, or rejected only by a binding or phase conflict caused by an injected card press.
  2. The watch's sequence of `key(display)` never returns to a key it has moved past, unless an override was signalled.
  3. After the channel drains, the watch key equals the phone key, and the watch rest and set timers are within 500 ms of the phone's, with delays ≤ 2 s each way.
  4. No phone command time is later than its receipt or earlier than its `floor`.

### 10.5 Commands

```
node garmin/tools/check.mjs && node garmin/tools/check-mutations.mjs
npx vitest run src/features/focus
UPDATE_FIXTURES=1 npx vitest run src/features/focus/liveView.test.ts   # after changing cases
cd android && ./gradlew testDebugUnitTest
```

---

## 11. CI and compile notes (the watch compiles only in CI)

- `.github/workflows/garmin-watch.yml` always runs `check.mjs` and `check-mutations.mjs`. It builds the `.prg` only when the GARMIN_USERNAME/PASSWORD secrets exist, with SDK 9.2.0.
  - Push small commits and read the CI build log after **each** watch step. Do not batch three watch steps into one push.
- **APIs this design uses that are already allowlisted in check.mjs:**
  - `Communications.transmit`;
  - `Timer.Timer` start/stop;
  - `Attention.vibrate` and `VibeProfile`;
  - `WatchUi.requestUpdate`;
  - `System.getTimer`;
  - `Time.now`;
  - `Application.Storage` getValue/setValue/deleteValue (confirm `deleteValue` is in TOYBOX_MEMBERS; if not, set it to null instead).
- **No new Toybox API is needed.** Do not use `Math.rand`, `Array.slice` or `Dictionary.keys` in the new code.
  - If a builder truly needs a new member, add it to VERIFIED_API/TOYBOX_MEMBERS with a doc link and a mutation in check-mutations.mjs, in a separate small commit, because the gallery lane also edits that list.
- **No explicit types on local variables.** check.mjs rejects them (CI failed on e58fe8f for this). Parameters and returns may be typed.
- Pure modules: see the rules in §6.1. `tools/mc-module.mjs` throws on a violation, so check.mjs catches it before CI.
- **Values from the phone.** Every phone number stays below 2^31: session ms, and `clampInt` on the Java side. So the watch never mixes Long and Number in the sync paths. Read them through `Proto.num`.
- **Monkey C `==` on Strings.** Do not compare strings in pure modules. In Session and Protocol use `.equals()`, as the existing code does (`Session.mc:470`).
- **Memory.** Three modules of about 150, 120 and 70 lines, plus the display Dictionary (~25 keys) and up to 16 entries. Expect +8-12 KB. If the CI build prints the memory line, compare it before and after.

---

## 12. Device-only checks for the owner

These need a real watch and phone, about 20 minutes in one gym session.

| Id | Do | Expect |
|---|---|---|
| C1 | In a rest, press START; ≥ 3 s later press START again | The set screen appears at once with one tick. "Done" gives two ticks and the next rest at once, with the right next set and countdown. Nothing changes again when the phone catches up. |
| C2 | Press START twice fast, in a set and in a rest | Three weak ticks, nothing else |
| C3 | Watch the phone card after each watch press | The card follows within about 1-2 s |
| C4 | Hold the watch next to the phone for 10 s during a rest | The countdowns differ by at most half a second |
| C5 | Tap the card's start/done | The watch follows within about 2 s, without a buzz |
| C6 | Leave the phone in the locker (or turn Bluetooth off), do two sets on the watch, come back | No duplicates, no missing sets, sensible times on the phone. "No phone" while away. |
| C7 | Phone screen off, app in the background, for a whole rest; then press on the watch | Applied within a few seconds |
| C8 | Watch menu → Undo | "Undoing…", then the previous state on both screens |
| C9 | Press the card and the watch at the same moment | Both end the same; at most one long buzz on the watch |
| C10 | One-hour workout | Battery use about the same as before; the vibrations feel distinct and not annoying |
| C11 | First launch after the update | The new hint shows once |

---

## 13. Build plan and lanes

The lanes run in parallel **without editing the same files**. File ownership is exclusive inside each wave.

### Wave 1 (start together)

| Lane | Owns (exclusive) | Steps, in order |
|---|---|---|
| **W1: watch feel, no protocol change** | ButtonMap.mc, MenuModel.mc, Menus.mc, Feedback.mc, Session.mc, MainView.mc (≤ 10 lines), Txt.mc and resources strings, Link.mc, Recorder.mc, tools/button-map.test.mjs, tools/menu-model.test.mjs | See the W1 steps below |
| **W2a: watch pure modules** | **new** Clock.mc, Sync.mc, Cycle.mc; tools/mc-module.mjs; **new** tools/clock.test.mjs, sync.test.mjs, cycle.test.mjs; tools/check.mjs (test list only); tools/check-mutations.mjs | See the W2a steps below |
| **N1: phone hygiene** | GarminLink.java, WorkoutWatch.java, WorkoutSession.java (refreshLocked order only), GarminLinkTest.java, WorkoutWatchTest.java | See the N1 steps below |
| **J1: JS semantics and the fixture** | machine.ts, workoutSession.ts, sessionPlan.ts, liveViewCases.ts, liveView.json, liveView.test.ts, machine.v3.test.ts | See the J1 steps below |
| **D: docs** | docs/DECISIONS.md, docs/V3-CONTRACTS.md, docs/V3-WORKOUT-UX.md, docs/GARMIN.md | D35; §15 = §5 of this design; the press table; the CI notes |

**W1 steps:**
1. D35 in ButtonMap plus its test.
2. MenuModel and Menus items plus their test.
3. Feedback profiles.
4. Session: `redraw()`, guards, haptics, delete START_DEBOUNCE.
5. Session: `doneSet` with the degraded REST, the expectation guard, `justLogged` false, `otHint2`, `menuAction`, the view queries.
6. MainView: "--" and the dim hint.
7. Link: async pump, hello coalescing, never drop cycle commands.
8. Recorder: HR_QUIET 5 s.
9. Optional: the `_soon` timer.

Push after each of steps 4, 5 and 7, and read the CI build.

**W2a steps:**
1. mc-module `.size()`.
2. Clock plus its test.
3. Sync plus its test.
4. Cycle plus its test, built against the record keys in §6.4.
5. Wire the tests into check.mjs and add the mutations.
6. Once J1's `watch` section lands, add the fixture replay to the three tests.

**N1 steps:**
1. `stamp()` with Anchors.
2. The `refreshLocked` order.
3. Inline `onSessionChanged` with the rv guard.
4. sendTo: status retry, 6 s timeout, `pendingForce`.
5. contentKey suppression and heartbeat since delivery.
6. Level per device.
7. Forced replies (unknown sk, duplicates, hello, hr/rec).
8. Tests.

**J1 steps:**
1. `wg`, `uk:'start'`, END_REST id in the machine, with tests.
2. NativeCommand and `nativeToEvent`.
3. `toWatchState` v4 keys and `nn`.
4. `resolveWatchBatch`.
5. WATCH_CASES and the new PRESS_CASES.
6. Regenerate liveView.json.
7. Invariants in liveView.test.ts.

### Wave 2

| Lane | Starts after | Owns | Steps |
|---|---|---|---|
| **W2b: watch v4 integration** | W1 and W2a merged | Protocol.mc, Session.mc (new `// ---- Sync v4 ----` region plus the v4 branches), Link.mc (items 2, 5, 6), Recorder.mc (gate, `ws`/`t0`), MainView.mc (≤ 5 lines), FormaApp.mc if needed | See the W2b steps below |
| **N2: phone v4** | N1 merged. The fixture test waits for J1. | GarminLink.java, WorkoutWatch.java, WorkoutSession.java, WorkoutMirror.java, new WorkoutWatchSyncTest.java, WorkoutMirrorTest.java | See the N2 steps below |

**W2b steps:**
1. Protocol v4 builders and APP_LEVEL 4.
2. `ws`, the Clock, and the timers from anchors when `_v4`.
3. The v4 `press()` path through Sync and Cycle.
4. The v4 `applyState` (§8).
5. Link cmd slot, `t0`, resend.
6. Persistence (`syncP`).
7. The Recorder gate.
8. The `syncLate` dot.
9. Auto pace through `cs` (AutoEdge resend off in v4).

Push after steps 2, 3, 4 and 5.

**N2 steps:**
1. `afterDone` refactor plus its test.
2. `wg`, `uk`, END_REST id in the mirror.
3. WorkoutWatch v4 keys and `nn`.
4. Parse `cs`.
5. WatchAck and `pressWatchBatch` with back-dating.
6. Deferral (`ad`).
7. GarminLink `outgoing(device)` and V4 strip.
8. The fixture test.

### Wave 3

| Lane | Starts after | Owns |
|---|---|---|
| **S: sim test** | J1 and W2a. It can run in parallel with wave 2. | new `src/features/focus/watchCycle.sim.test.ts` |
| **R: release** | everything | Version bump, CI `.prg` and APK, the device checklist (§12) to the owner |

**Release order.** The phone (N1, N2, J1) and the watch (W1, W2b) can ship in either order, because each side works with the other's old version (§5.1). The full effect needs both.

Shipping **W1 + N1 first** is a useful quick win. It fixes:
- #1 entirely;
- most of #2 (no lock; the degraded REST shows at once);
- #4 (expectation guard);
- #5;
- part of #3 (fresh times);
- #7.

### Coordination with the other lanes

- **Gallery and screenshot lane (`watch-shots-310`, worktree `/home/user/wt-watch`).** It adds `source/Gallery.mc`, with GalleryLink overriding `send`/`sendAux`/`tick`. It appends `(:gallery)` functions at the **end** of Session.mc and Recorder.mc, and edits check.mjs (allowlist, RECEIVERS) and monkey.jungle.
  - W1 and W2b must not append at the end of Session.mc or Recorder.mc.
  - W1 and W2b keep every transmit inside `Link.send`/`sendAux`/`tick`.
  - W1 and W2b keep the Session public names listed in §6.5.
  - W2a touches only the test list in check.mjs (`:669`).
  - **Whichever lane merges second** updates the gallery step that says "START in GO logs the set". After D35, START in GO starts the set; a second START (after the 3 s guard, so the gallery must advance its clock) shows the done.
  - Gallery states have no `cy`, so the gallery runs the legacy path unless it adds `cy` to its fed states.
- **Later redesign and tennis lane (#100).**
  - MainView is theirs after W1 and W2b, whose edits are ≤ 15 lines. They consume the view contract: the existing public Session API plus `restKnown`, `startHintDim`, `pendingUndo`, `syncLate`.
  - The sync logic lives only in Clock, Sync, Cycle, Link and the Session "Sync v4" region. Screens never call them.
  - A tennis score mode should route presses before `ButtonMap.cmd` (its own module and map).
  - If tennis needs to sync with the phone, it adds new `c` codes to the same `cs` list. Cycle must not learn tennis.
- **The tennis-310 and preview-310 lanes** touch only JS and e2e files outside machine.ts, sessionPlan.ts, workoutSession.ts and the fixture. No conflict.

---

## 14. Decision for the owner

- **D35: START (and LAP, and a tap) = "start the set" then "done", like the card.** The one-press "log" moves to the watch menu as "Set N already done".
- This follows the owner's own words in D33 ("one tap to start the set, one to start the rest").
- It is the only change to what a press does. Build it as the default and confirm it in passing; the build does not wait for an answer.
- If the owner prefers the old one-press log on START, only ButtonMap, its test and the press table change. W1 step 1 is a one-commit revert. Everything else in this design is the same either way.
