# GARMIN → requests to other roles

From the Connect IQ watch app (`garmin/`, `docs/GARMIN.md`). Nothing here blocks the watch app.
Each item says what happens without it.

## 1. NATIVE: no mirrored rest-end alert while the watch app is in use (should do)

**What.** When the Forma watch app is running, the rest end reaches the wrist twice: the watch
app buzzes when its own count crosses zero, and Garmin Connect mirrors the phone's rest-end alert
(id 7302, `docs/NATIVE-V2.md` §4) as a smart notification. That second buzz comes with a popup
that covers the watch app until it is dismissed, at the moment the next set starts.

**Where.** `android/app/src/main/java/app/forma/training/WorkoutSession.java` (where the 7302
alert is posted) and `GarminLink.java` (which knows when the watch app last talked to the phone).

**Proposal.**
- `GarminLink` exposes `boolean watchAppActive()`: true when a `hello` or `cmd` from the watch app
  arrived in the last 90 s, or a `sendMessage` to a connected device succeeded in the last 90 s
  (the phone sends every 30 s, and the watch says hello on start and every 15 s while it hears
  nothing).
- When it is true, post the 7302 alert with `setLocalOnly(true)` (marks it "do not bridge to
  other devices") on the quiet channel (`forma_workout_rest_quiet`). The phone still shows it;
  the watch app is the alert on the wrist.

Whether Garmin Connect honours the local-only flag is not verified. If it does not, the fallback
is the one already in `docs/GARMIN.md`: turn Forma off in Garmin Connect's notification settings.

**Without it.** Two buzzes and a notification popup on the watch at each rest end, unless the
owner turns Forma notifications off in Garmin Connect.

## 2. FOCUS (Settings): the watch app is sideloaded, not in the Connect IQ store (nice to have)

**What.** In the `app-missing` state, Settings offers "Open the watch app in Connect IQ" /
"Install or update Forma on the watch" (`src/features/settings/watchStrings.ts`, `openWatchApp`,
`openWatchAppHelp`). The watch app is not published in the Connect IQ store; it is installed by
copying `forma.prg` to `GARMIN/APPS` (`docs/GARMIN.md`). `openStore(appId)` therefore opens a
store page that does not exist.

**Proposal.** Change the help text, keeping the button (Garmin Connect is still useful to check
the watch is paired):
- en `openWatchAppHelp`: "Not in the store: copy forma.prg from the build to GARMIN/APPS on the
  watch over USB (docs/GARMIN.md)."
- he `openWatchAppHelp`: "לא בחנות: העתקת forma.prg מהבנייה לתיקייה GARMIN/APPS בשעון דרך USB
  (docs/GARMIN.md)."

**Without it.** The button opens Garmin Connect on a missing store page; the guide still explains
the sideload.

## 3. FOCUS + NATIVE + INTEGRATOR (contract §7): say when a set is timed (should do)

**What.** The `state` message cannot tell a timed set (plank) from a reps set. A timed set is
logged with `reps: null` (`machine.ts` `logValues`), so in the rest after it the phone sends `r: 0`
(`toWatchState`: `snap.pendingReps ?? 0`; `WorkoutWatch.state` the same), and before / during a
timed set `r` is 0 and `w` is usually "": the watch has no target to show (the 30–60 s goal only
appears in the previous rest's `nx`). Plank is in both built-in templates.

**Watch side, done now (no protocol change).** In rest, `r <= 0` means "no reps to correct": the
reps row and its chevrons are hidden and UP / DOWN do nothing, so a press can no longer write
`reps` onto a timed set (SET_REPS → `updateSet {reps}`). A reps set really logged with 0 reps
loses its row too; it is corrected on the phone. The `nx` target "45s" (sent in both languages)
is shown as "45 sec" / "45 שניות", and a bare count "8" as "8 reps" / "8 חזרות".

**Proposal (additive, protocol stays `p: 1`).** Two optional fields that describe the same set
`r` describes (target in ready / working, the just-logged set in rest):

| key | type | meaning |
|---|---|---|
| `k` | `"time"`? | present only when that set is timed (`logType === 'duration'`) |
| `d` | number? | with `k`: its seconds: the target (`durationSec` of the cursor step) in ready / working, the held time of the logged set in rest |

- `src/native/workoutSession.ts` `WatchStateMessage`: `k?: 'time'`, `d?: number` (INTEGRATOR /
  NATIVE: interface).
- `src/features/focus/sessionPlan.ts` `toWatchState` (FOCUS): ready / working with
  `cur.durationSec != null` → `k: 'time', d: cur.durationSec`; rest when the logged set was timed →
  `k: 'time', d: <logged durationSec>` (the snapshot needs the logged set's kind and seconds, e.g.
  `SessionSnapshot.loggedDurationSec?: number | null`).
- `WorkoutWatch.state` (NATIVE) field for field the same, plus its JVM test.
- V2-CONTRACTS §7 table: the two rows above.

**The watch already reads `k` / `d` under exactly these names** (`garmin/source/Session.mc`,
`Protocol.mc` `K_TIME`): READY / WORKING then show "45 sec" (or "+10 kg × 45 sec") as the target,
and REST shows the held time ("47 sec", no chevrons) where the reps row would be. If other names
are chosen, tell GARMIN. Older watch apps ignore unknown keys, so nothing breaks either way.

**Without it.** Timed sets show no target on READY / WORKING, and the rest after one shows no
reps row (correct, but nothing in its place).

## 4. NATIVE + INTEGRATOR (contract §7): a per-press id in `cmd` (nice to have)

**What.** A `cmd` whose transmit times out on the watch may still be delivered later. The watch
no longer re-sends `undo` after a timeout (a second copy more than 1.5 s later would pass
`GarminLink`'s `DEDUPE_MS` window and undo a second set), so such an undo now ends with "Phone
not connected" instead of a retry.

**Proposal.** An optional `n` (number, per watch app run, +1 per press) in `cmd`. `GarminLink`
drops a `cmd` whose `n` equals the last applied one from that device, with no time window; the
watch can then retry every command, `undo` included. `WatchCommand` in `workoutSession.ts` and the
§7 table get `n?: number`. The watch side is a small change in `Proto.cmd` / `Link` once agreed.

**Without it.** A timed-out undo is not retried (the owner presses BACK again if the phone did
not show it).
