# v3 research: Garmin recording, live heart rate and calories (area b)

Area (b) of the v3 request: the Spotter watch app records the workout as a real Garmin activity
(saved on the watch, synced to Garmin Connect), sends live heart rate and calories to the phone, and
the phone stores them with the workout and shows them in focus mode and history. Also: how Spotter
can get activities that *other* Garmin apps recorded (Health Connect, Garmin's APIs, FIT files).

- Date: 9 December 2026. Research and specification only: no app code, data or tests were changed.
- Code studied (branch `claude/workout-tracking-app-ls1czg`): `garmin/source/*.mc`, `garmin/manifest.xml`,
  `garmin/monkey.jungle`, `android/.../GarminLink.java`, `WorkoutWatch.java`, `WorkoutSession.java`,
  `src/core/{types,db,energy}.ts`, `src/native/workoutSession.ts`, `docs/GARMIN.md`,
  `docs/NATIVE-V2.md` §7, `docs/V2-CONTRACTS.md` §1, §6, §7.
- Evidence labels used below:
  - **[verified]**: I checked it myself, in this repo or on a primary source (Garmin's own GitHub code
    and FIT SDK, developer.android.com, the npm registry).
  - **[mirror]**: Garmin's own file, read from a third-party copy on GitHub.
  - **[reported]**: search-result snippet, press article, Garmin forum post or third-party open-source
    notes; the primary page was not reachable from this session.
  - **[inferred]**: my own reasoning or design; needs a test on the device.
- **Access limits.** developer.garmin.com, forums.garmin.com, support.garmin.com and most news sites
  could not be fetched from this session (blocked by the session's network policy; the v2 build hit
  the same wall, `NATIVE-V2.md` §7). So every Connect IQ API detail that does not come from Garmin's
  GitHub repos is **[reported]**, and §9 lists what to re-check once developer.garmin.com is allowed.

---

## Recommendation (short)

1. **Record on the watch with `ActivityRecording`.** When the phone's state says a workout is running
   and the owner left "Save to Garmin Connect" on, the watch app creates a session
   `SPORT_TRAINING` / `SUB_SPORT_STRENGTH_TRAINING` and starts it. It adds **one lap per set** (at each
   set START, so a lap is one set plus the rest after it), a few **numeric** developer fields per lap
   (exercise no., set no., reps, load) and per session (sets, reps, volume). It **saves** when the
   phone finishes the workout and **discards** when the phone discards it. It never pauses the
   session (`stop()`): rests are laps, not pauses.
2. **Accept the ceiling.** A Connect IQ app cannot write the FIT `set` messages that Garmin Connect
   builds its set table and muscle map from [reported, three independent sources]. In Garmin Connect
   the workout is a Strength Training activity with duration, heart rate, calories, a lap table and
   (very likely) the firmware's training load. The set detail stays in Spotter.
3. **Stream heart rate and calories.** The watch reads HR at 1 Hz into a small ring buffer and sends
   an `hr` message every 5 s with the samples the phone has not confirmed, plus calories so far. The
   phone confirms through two additive keys in the `state` messages it already sends; the watch
   resends after a gap. Sample times are anchored on the phone clock. The new messages keep `p: 1`:
   **both v2 sides already ignore an unknown `t`** [verified in code], so every old/new combination
   falls back to v2 behaviour.
4. **Phone storage.** Native `GarminLink` appends what arrives to a per-session file (JS may be
   paused with the screen off). JS drains it into a new Dexie table `heartRate` (one compact series
   per recording segment) and a `metrics` summary on `Session`. Focus mode shows heart rate
   (zone-coloured) and calories, and the rest panel shows recovery. History shows an HR chart with set
   markers, average and maximum, time in zones and the watch's calories.
5. **Calories.** Store the watch value as Garmin reports it (activity calories are *total*, resting
   included [reported]) next to the existing MET estimate (which is *active*), always labelled. Never
   add or compare the two without converting.
6. **Activities recorded by other Garmin apps: Health Connect first.** Garmin Connect writes
   activities and heart rate to Health Connect (one way, Android 14+ [reported]). Spotter reads
   `ExerciseSessionRecord` + `HeartRateRecord` + calories / distance, filtered to Garmin Connect's
   package, when the app opens (no background permission needed). It skips anything that overlaps a
   Spotter workout the watch recorded. Use a small own Kotlin plugin, or `@capgo/capacitor-health` 8.x.
   Raise `minSdk` from 24 to 26.
7. **FIT import as the second path** (offline, full detail, including the sets of Garmin's own
   Strength activity): file picker → `@garmin/fitsdk` 21.223 `Decoder`, lazy-loaded. Garmin's Connect
   Developer Program (including the "Personal" tier reported since 21 Oct 2026) is **not** for v3: it
   needs a network back end, and the tier details could not be confirmed.
8. **Running and tennis: Garmin's own activities first, then import.** Re-implementing GPS, pace and
   auto-pause in a Connect IQ app is a lot of work for a worse result. Spotter's watch recording is for
   the sessions the phone drives (strength, stretching, jump-rope intervals, treadmill if wanted), with
   the sport mapping in §2.4.
9. **First, one device spike (§8)** on the owner's Epix Pro: which sport / sub-sport pairs are
   accepted, HR present in the FIT file, laps and fields shown in Garmin Connect, what each way out of
   the app does to the recording, battery drain and message rate.

---

## 1. What exists today (v2) [verified in repo]

**Watch app** (`garmin/`):
- `type="watch-app"`, `minApiLevel="3.2.0"`, products `epix2pro51mm` / `47mm` / `42mm`, one
  permission (`Communications`), English and Hebrew.
- The phone is the source of truth and the watch stores nothing. `Session.mc` holds the last `state`,
  counts it forward on a 250 ms timer (`TICK_MS`), and sends `hello` (on start, and at least every
  30 s during a workout), `cmd` and `bye`.
- `Link.mc` sends **one message at a time**, in order. It retries once, has an 8 s timeout per
  transmit and a queue of at most 6. A newer `reps` replaces one still waiting. `undo` is never resent
  after a timeout.
- **Unknown messages.** A phone message with an unknown `p` is ignored and shows "update the app". A
  `p: 1` message whose `t` is not `state` is ignored (it only refreshes `_lastMsgAt`). Unknown keys in
  `state` are ignored.
- No `ActivityRecording`, no `Sensor`, no FIT fields: nothing is saved on the watch today, so a Spotter
  workout is invisible to Garmin Connect, unless the owner runs a native activity instead, which he
  cannot do while Spotter is open.

**Phone** (`android/.../`):
- `GarminLink` uses the Connect IQ Mobile SDK 2.4.0 (WIRELESS, broadcast delivery). At most one
  message is in flight per device. It sends `state` on every change, on `hello`, and every 30 s.
- `WorkoutWatch.parse` returns `null` for any `t` other than `hello` / `bye` / `cmd`, and
  `onWatchMessage` returns **before** updating `watchHeardAt`. So a v2 phone drops new watch message
  types with no side effect.
- `WorkoutSession` persists plan, snapshot and command queue in SharedPreferences. A foreground
  service keeps the process (and the SDK) alive during a workout.
- JS bridge (`src/native/workoutSession.ts`): `start / update / stop / drainEvents /
  addListener('event')`. There is no channel yet for data coming *from* the watch other than commands.

**Data** (`src/core`):
- `Session { id, startedAt, endedAt, exercises, bodyweightKg, … }` and
  `WorkoutSet { completedAt, durationSec?, rpe?, … }`. A set has **no start time**.
- No heart rate and no measured calories. `energy.ts` estimates **active** kcal with the MET method
  (±25 %). Its comment says this "is what sports watches show". For Garmin activities that is not
  accurate (see §3.9).
- Dexie schema v2 (`sessions`, `sets`, `meta`, …). Versions are append-only.

---

## 2. Platform facts

### 2.1 The device and the SDK

| Fact | Value | Evidence |
|---|---|---|
| Device id | `epix2pro51mm`. It also covers D2 Mach 1 Pro and tactix 7 AMOLED, 454 × 454 AMOLED | [mirror] Garmin device file `compiler.json` |
| Connect IQ API level | **5.2.0** (`deviceGroup: "API level 5.2"`, firmware 2316 in the file) | [mirror] |
| Memory limit per app type | watch app **768 KB**, data field 256 KB, glance 64 KB, background 64 KB | [mirror] |
| Hebrew | `heb` is in the device's language list | [mirror] |
| SDK | The repo pins 9.2.0 (CI `GARMIN_SDK_VERSION`). 9.3.0 reported out in October 2026, with API level 6.0 for newer watches. SDK numbers no longer match API levels | [verified] pin / [reported] 9.3.0 |

A watch app has 768 KB. A ring buffer of two hours of 1 Hz heart rate as a `ByteArray` is 7.2 KB,
so memory is not a constraint.

### 2.2 Watch app vs data field

| | Watch app (Spotter today) | Data field inside a native activity |
|---|---|---|
| Own UI, buttons, menus | yes | one field on a data page |
| `ActivityRecording` (create, save) | yes | no: the native activity records |
| FIT developer fields | yes, in its own session | yes, added to the native activity |
| Talk to the phone app (`Communications.transmit`) | yes | not in the foreground [reported; background service only, ≥ 5 min interval] |
| Native strength features (rep counting, set messages, muscle map) | no | yes, the native Strength activity writes them |
| Memory (Epix Pro) | 768 KB | 256 KB [mirror] |

A data field inside Garmin's own Strength activity would give the native set table, but it loses the
live phone link that Spotter's watch app is built on. **Stay a watch app.**

### 2.3 `ActivityRecording`

- `ActivityRecording.createSession({:sport, :subSport, :name})` returns a `Session`. Its methods are
  `start`, `stop`, `save`, `discard`, `addLap`, `createField`, `isRecording` and
  `setTimerEventListener` (the complete list in SDK 9.2.0, per a third-party project that checked the
  SDK's symbol table). **There is no pause or resume**: `stop()` then `start()` is the pause. [reported]
- An invalid sport / sub-sport pair for the device **throws** on a real watch. Developers wrap
  `createSession` in try/catch and fall back to a generic sub-sport. [reported, Garmin forum bug report]
- The newer `SPORT_*` / `SUB_SPORT_*` constants live in `Toybox.Activity`. The ones in
  `ActivityRecording` are deprecated and incomplete; use `Activity has :SPORT_X` guards. [reported]
- Garmin's own sample app (`connectiq-apps/device-apps/namaste`) shows the pattern
  `Sensor.setEnabledSensors([Sensor.SENSOR_HEARTRATE])`, then `createSession`, then
  `createField(..., {:mesgType => MESG_TYPE_RECORD | MESG_TYPE_SESSION})`, `setData()` and `save()`.
  [verified]
- Open-source watch apps that record strength the same way: `SPORT_TRAINING` +
  `SUB_SPORT_STRENGTH_TRAINING`, `addLap()` per set, `save()` on finish, `discard()` on abandon.
  [verified that the code exists; not verified that it runs]
- **Lifecycle hazards** (Garmin bug reports, titles and snippets only) [reported]:
  - Epix / fēnix 7: the app **exits after a recording has been stopped (paused) for about a minute**
    (CIQQA-981). For Spotter: never `stop()` during rests.
  - Taking the watch off the wrist, or a passcode lock, ends a recording Connect IQ app (native
    activities keep running). Without cleanup the session can be left orphaned until a reboot.
    Saving in `AppBase.onStop()` is the reported workaround.
  - Epix 2: going to the watch face or the glances from an activity app exits the app and the session
    is saved.
  - Epix 2 "auto exit / auto sleep when not moving" (CIQQA-3355): title only, no details. **Must be
    tested**: a strength workout has long still periods.
  - Firmware applying **auto pause** to Connect IQ sessions (fēnix 8, Forerunner 570). This matters
    for runs, not for strength.
  - Watch resets during `stop()` / `save()` on some Venu 4 firmware. Not this device, but it shows that
    save paths need on-device testing.
- A third-party report says a **non-ASCII session name** of 36 characters made `createSession` fail
  with a runtime error that try/catch cannot catch (fēnix 6 Pro, simulator API 3.4.5). Hebrew workout
  names must not go into `:name` or into string fields. [reported]

### 2.4 Sport and sub-sport mapping

FIT values come from Garmin's FIT profile 21.223.0 (Garmin's `fit-javascript-sdk`, December 2026)
[verified]. Health Connect values come from the `ExerciseSessionRecord` reference [verified]. Whether
each Connect IQ constant exists on API 5.2 **and** is accepted by the Epix Pro firmware is untested.

| Spotter kind | FIT sport | FIT sub-sport | Fallback | Health Connect type (for import) | Notes |
|---|---|---|---|---|---|
| strength | `training` 10 | `strength_training` 20 | `training` / `generic` 0 | `STRENGTH_TRAINING` 70 (also `WEIGHTLIFTING` 81) | |
| stretching / mobility | `training` 10 | `flexibility_training` 19 | `yoga` 43; newer sport `mobility` 86 if present | `STRETCHING` 71, `YOGA` 83 | area (d) |
| outdoor run | `running` 1 | `generic` 0 / `street` 2 / `trail` 3 | | `RUNNING` 56 | needs GPS (`Positioning`), see §5 |
| treadmill | `running` 1 | `treadmill` 1 | `indoor_running` 45 | `RUNNING_TREADMILL` 57 | wrist distance is an estimate; let the owner correct it |
| tennis (singles / doubles) | `tennis` 8 | `generic` 0 or `match` 22 | | `TENNIS` 76 | neither FIT nor Health Connect knows singles vs doubles: a Spotter field |
| jump rope | `jump_rope` 84 | `generic` 0 | `training` 10 / `cardio_training` 26 | none (arrives as `OTHER_WORKOUT` 0 or HIIT 36) | constant may be missing on API 5.2 |
| other cardio | `training` 10 | `cardio_training` 26 | `generic` | `HIGH_INTENSITY_INTERVAL_TRAINING` 36 / `OTHER_WORKOUT` 0 | |

Fallback chain on the watch: (sport, sub) → (sport, generic) → (training, generic) → generic. Each
`createSession` call is wrapped in try/catch, and the result is reported to the phone (§3.5, `rec`).
If a constant is missing from the SDK the code uses the FIT number, cast to the enum type. That this
works is **[inferred]**: test it in the simulator.

### 2.5 Laps and FIT developer fields (`FitContributor`)

- `session.createField(name, id, DATA_TYPE_*, {:mesgType, :units, :count, :nativeNum})`, then
  `field.setData(v)`. A field can target **only** `MESG_TYPE_RECORD`, `MESG_TYPE_LAP` or
  `MESG_TYPE_SESSION`. [reported, SDK 9.2.0 symbol list] The Garmin sample uses RECORD and SESSION.
  [verified]
- FIT has a native `set` message (number 225: set type active / rest, duration, repetitions, weight,
  exercise category) [verified, FIT profile]. **Connect IQ has no way to write it** (no
  `MESG_TYPE_SET`, no `addSet()`) [reported: the5krunner, March 2026; Garmin forum thread "Has anyone
  been able to map strength exercises to Garmin Connect?"; the RepFlow project's notes]. One vendor
  (Rack) claims proper sets. The5krunner says Rack moves the set data to its own phone app instead.
- `resources/fit_contributions.xml` (`<fitContributions><fitField id=… dataLabel unitLabel
  displayInChart displayInActivitySummary displayInActivityLaps sortOrder precision chartTitle
  fillColor/>`) controls display in Garmin Connect. **Without it Garmin Connect shows none of the
  fields.** [verified: attributes in Garmin's own repo; reported: "shows none without it"]
- Field ids are permanent: Garmin Connect keys a field's history by its id. A `DATA_TYPE_STRING`
  field's `:count` is in **bytes**, so a name cut by characters can overflow (Hebrew is 2 bytes per
  letter in UTF-8). [reported]
- **Display caveat:** Connect IQ fields on **Strength and HIIT** activities were reported **not
  shown on the Garmin Connect website** (graph and stats), while the Android app showed them (Garmin
  forum bug reports, unresolved). [reported]

### 2.6 How a Spotter recording will look in Garmin Connect [reported / inferred]

- An activity of type Strength Training, named by `:name` ("Spotter"). Start time, duration, heart
  rate chart, average and maximum HR, HR zones and calories, all from the native FIT pipeline.
- Lap table: one row per set (time, average and maximum HR of set + rest), plus Spotter's lap fields
  in the Android / iOS app. Possibly not on the web (above).
- **No "Sets" tab and no muscle map** (they need `set` messages).
- Training load / Training Effect / intensity minutes / Body Battery: computed by the firmware from
  any recorded activity's heart rate. A shipping competitor's listing claims its Connect IQ recording
  counts toward training load and readiness, and one open-source author corrected a claim that it
  does not. Very likely yes, **unverified**: check it in the spike.
- After Garmin Connect syncs, the same activity is also written to Health Connect (§4.1). That is why
  the importer must recognise Spotter's own recordings.

### 2.7 Heart rate and sensors

- `Sensor.setEnabledSensors([Sensor.SENSOR_HEARTRATE])` turns the optical sensor on for the app
  (`Sensor` permission). `Sensor.getInfo().heartRate` and, while a session runs,
  `Activity.getActivityInfo().currentHeartRate` both give about 1 Hz. [verified in the Garmin sample /
  reported elsewhere]
- On newer devices a recording session reportedly connects the right sensors by itself, and HR lands
  in the FIT `record` messages without `setEnabledSensors`. Behaviour varies: one thread reports the
  D2 family not honouring `setEnabledSensors`, and the Epix Pro 51 mm shares its device file with the
  D2 Mach 1 Pro. **Call it anyway and check the FIT file in the spike.** [reported]
- Wrist HR during lifting is less reliable than during steady cardio (forum reports of Epix 2 HR
  stalling low, then jumping). A paired chest strap is the owner's option and needs nothing from
  Spotter if the session picks it up (to verify). [reported]

### 2.8 Calories and other live values

- `Activity.getActivityInfo()` returns `null` when no activity runs. Its fields can be `null` even
  when one runs, so read them defensively. [reported]
- Fields to use: `calories` (kcal so far), `currentHeartRate`, `averageHeartRate`,
  `maxHeartRate`, `elapsedTime` and `timerTime` (ms), and for runs `elapsedDistance` (m),
  `currentSpeed` and `averageSpeed` (m/s). [reported; standard `Activity.Info` members]
- Training Effect: sources disagree on whether `Activity.Info.trainingEffect` is available. Do not
  depend on it.
- **Garmin's activity calories are total calories (active + resting during the activity)**, while
  Garmin's daily "active calories" exclude resting burn. [reported, Garmin forum quoting Garmin's
  FAQ]

### 2.9 Watch permissions (manifest)

Today: `Communications`. To add: `Fit` (ActivityRecording), `FitContributor` (developer fields),
`Sensor` (HR), `UserProfile` (HR zones, optional), and `Positioning` only if the watch app ever
records outdoor runs. [reported: used by three open-source recording apps; the compiler rejects the
calls without them] A sideloaded app shows no permission prompt.

### 2.10 Battery [reported numbers, inferred estimate]

The Epix Pro (Gen 2) 51 mm is rated up to 31 days as a smartwatch (11 days always-on), and up to 82 h
GPS-only (58 h always-on). A GPS-free strength recording mostly costs what the display and the radio
cost. My estimate is well under 1 % per hour plus display, and an outdoor GPS run about 1.2 to 1.7 %
per hour. **Measure it in the spike** (60 min with and without HR streaming).

### 2.11 Phone ↔ watch messaging limits

- Garmin documents no byte limit. Messages are bounded by the memory left to the app, and a too-large
  message fails. [reported, forum]
- Concurrency: "about 3 transfers in flight" is the cited ceiling, and developers keep queues of 3 or
  fewer and space messages out. [reported] Spotter keeps **one** in flight on each side (v2 design),
  which is well inside that.
- Latency: no published figures. `NATIVE-V2.md` §7 describes "hundreds of ms per message" through
  Garmin Connect, with drops while the phone sleeps. That is a design note, not a measurement.
- **Budget for v3** [inferred]: one `hr` message every 5 s (about 60 to 100 bytes with 5 samples, at
  most about 600 bytes after a gap), plus the existing `hello` every 30 s and `state` on change. That
  is 12 to 14 messages per minute. Commands keep priority (§3.4).

---

## 3. Recommended architecture (watch recording + live metrics)

```
 phone (source of truth for the WORKOUT)              watch (source of truth for the RECORDING)
 ─────────────────────────────────────               ──────────────────────────────────────────
 focus reducer ─► WorkoutSession ─► GarminLink ──state{…, sid, rec, ak, hg, hn}──► Session.mc
                                       ▲                                              │ applyState
                                       │                                              ▼
                                       │◄── cmd / hello / bye (v1) ─────────────── Recorder.mc (new)
                                       │◄── hr {sid,g,o,h[],e,kc} every 5 s ───────  createSession, addLap,
                                       │◄── rec {st: started|saved|discarded|failed}  fields, save/discard
                                       ▼                                              │
                              WatchMetrics (new, native)                              ▼ FIT file → Garmin
                              per-session file + latest value                           Connect → Health
                                       │ drain / 'metrics' event                         Connect (§4)
                                       ▼
                              JS: Dexie heartRate + Session.metrics → focus mode, history
```

### 3.1 Roles

- The phone still owns the workout (sets, reps, loads, undo).
- The watch owns the **recording**: it creates, laps, saves or discards the FIT activity. The phone
  only says *whether* to record (`rec`), *what* (`ak`), and how the workout *ended* (`le`).
- The phone owns the **stored HR series**. The watch only keeps unconfirmed samples (ring buffer).

### 3.2 Recording lifecycle (watch)

| Event on the watch | Action |
|---|---|
| A `state` with `sid = S`, `rec: 1`, `ph` ∈ ready / working / rest / done, and no recording for S | `Sensor.setEnabledSensors([HR])`; `createSession(sport map of ak)` with the fallback chain; `start()`; create the fields; send `rec {st:'started', sp, ss, z}`. If every attempt throws: `rec {st:'failed', err}`, and keep streaming HR from `Sensor` only |
| Phase goes ready / rest → **working** (set start), recording, and not the first set | Write the closing lap's fields from the last rest state (`en`, `sn`, `r`, `wkg`), then `addLap()`. Use the watch's own optimistic START too, so the lap is on time |
| `idle` state with `ls = S`, `le: 'save'` | Write the session fields, `stop()`, `save()`; send `rec {st:'saved', dur, kc, ha, hm, laps}` |
| `idle` with `ls = S`, `le: 'discard'` | `stop()`, `discard()`; send `rec {st:'discarded'}` |
| `idle` with no `ls`, or a state with **another** `sid`, while recording S | Save (keep the data: the phone dropped a stale session or started a new one) |
| `AppBase.onStop()` while recording (edge swipe, glance, wrist-off, BACK path, Exit app) | Write fields, `stop()`, `save()` (partial activity), best-effort `rec {st:'saved', partial:1}`. Reopening during the same workout starts **segment g + 1** (a second activity in Garmin Connect; documented, not hidden) |
| Menu "Exit app" while recording | Confirm first: "The Garmin recording will be saved as it is" |
| `rec` turns 0 mid-workout | No change until the workout ends (the setting applies to the next workout) |
| Rests, phone "pause", overtime | **Never `stop()`** (CIQQA-981: app exit after about 1 min stopped) |

When the watch app was opened after the workout started, the recording starts late. That is fine:
the HR series simply starts later, and Spotter's own times stay authoritative. Lap boundaries come
from the phase changes the watch sees. A change that arrives late (link down) gives an approximate
lap; per-set heart rate in Spotter comes from the phone's set times instead (§3.8).

### 3.3 FIT content written by Spotter

- `:name` = `"Spotter"` (ASCII only; never the Hebrew workout title).
- **Lap fields** (`MESG_TYPE_LAP`, `displayInActivityLaps="true"`):

  | id | name | type | value |
  |---|---|---|---|
  | 1 | `exercise` | UINT8 | exercise number `en` (1-based) |
  | 2 | `set` | UINT8 | set number `sn` within the exercise |
  | 3 | `reps` | UINT16 | reps logged (the rest state's `r`, final after UP / DOWN edits) |
  | 4 | `load` | FLOAT32, `precision="1"`, unit kg | `wkg` (absent for bodyweight: write nothing) |
  | 5 | `seconds` | UINT16 | held time `d` for a timed set |

- **Session fields** (`MESG_TYPE_SESSION`, `displayInActivitySummary="true"`): 10 `sets` (UINT16),
  11 `reps` (UINT16), 12 `volume` (UINT32, kg).
- No string fields (Hebrew and byte limits, §2.3 / §2.5). No `:nativeNum` until the field number is
  confirmed on a real watch.
- No record-level fields: HR, calories and time are native.
- Ids are frozen once shipped (Garmin Connect keys history by id).

### 3.4 Live metrics stream

**Watch:**
- Every 4th tick of the existing 250 ms timer (1 Hz), read `currentHeartRate` (Activity info while
  recording, else `Sensor.getInfo().heartRate`). Put it in a `ByteArray` ring (7200 entries = 2 h; 0
  = no reading) indexed by seconds since segment start.
- Every 5 s, **only if the link is idle** (nothing in flight, no `cmd` waiting) and the last `state`
  carried `sid` (a v3 phone), send one `hr` message. It holds the samples from the unconfirmed
  pointer up to now, at most 120. `hr` messages never enter `Link`'s command queue, so a press is
  never stuck behind them, and old batches do not pile up: the next batch simply covers the gap.
- On `onComplete`, advance the sent pointer. On each `state` with `hg` = current segment, if `hn` is
  more than 10 behind the sent pointer, **rewind** to `hn` (the phone missed something, e.g. Spotter's
  process was dead).
- No messages while the link is lost; the samples wait in the ring.

**Phone:**
- **Time anchoring.** Each `hr` carries `e` (ms since segment start, at send). The candidate anchor
  is `a = receivedAtMs − e`, and per (sid, g) the phone keeps `anchor = min(anchor, a)`. The least
  delayed message wins, so the error is at most the shortest one-way latency plus 1 s of quantisation.
  This uses no absolute watch clock, in keeping with §7's rule.
- Sample *i* of a batch is at `anchor + (o + i) × 1000`. Merging is idempotent by offset, so resends
  are harmless.
- `hn` (next expected offset) goes out on the next `state` the phone sends anyway (changes or the 30 s
  heartbeat). A received `hr` never triggers a `state` by itself.
- An `hr` or `rec` message also proves that the watch app is open, so it updates `watchHeardAt` like
  `hello` does.

### 3.5 Protocol extensions (contract-ready; `p` stays 1)

**phone → watch `state`, additive keys** (the v2 watch ignores them) [inferred design]:

| key | type | meaning |
|---|---|---|
| `sid` | string | Spotter session id (first 12 characters of `Session.id`). Present in every non-idle state from a v3 phone; **its presence is how a v3 watch knows the phone speaks v3** |
| `rec` | number? | `1` = record this workout on the watch ("Save to Garmin Connect" on); absent / `0` = do not record (HR may still stream) |
| `ak` | string? | activity kind for §2.4: `strength` (when absent), `stretch`, `run`, `treadmill`, `tennis`, `jumprope`, `cardio` (the final list belongs to areas c and d) |
| `hg`, `hn` | number? | HR acknowledgement: segment `hg` of `sid` has samples stored up to offset `hn` (seconds) |
| `wkg` | number? | numeric load in kg of the set `r` describes (for the lap field); absent for bodyweight |
| `ls` | string? | idle state only: the `sid` of the workout that just ended (kept on idle states for 10 min) |
| `le` | string? | idle state only, with `ls`: `save` (finished) or `discard` |

`WorkoutWatch.state()` and JS `toWatchState()` must add the same keys (the field-for-field rule and
its tests).

**watch → phone, new types** (the v2 phone ignores them: `parse` → `null`, no `watchHeardAt`):

| message | keys |
|---|---|
| `{t:'hr', p:1, …}` every 5 s | `sid`, `g` (segment, 1-based), `o` (offset in seconds of the first sample), `h` (array of bpm, 0 = none), `e` (ms since segment start at send), `kc?` (calories so far), `dm?` (distance in m, runs) |
| `{t:'rec', p:1, …}` on change | `sid`, `g`, `st` ∈ `started` \| `saved` \| `discarded` \| `failed`, `sp?` / `ss?` (sport / sub-sport actually used), `z?` (HR zone bounds from `UserProfile`, 6 numbers), `partial?`, and with `saved`: `dur` (timer ms), `kc`, `ha`, `hm`, `laps` |

**Compatibility matrix:**

| Watch \ phone | v2 phone | v3 phone |
|---|---|---|
| **v2 watch** | v2 | The new keys are ignored; no `hr` / `rec` arrives, so no HR and no Garmin recording. Spotter shows "update the watch app to record" once |
| **v3 watch** | No `sid` in `state`, so no recording and no `hr` sent (the battery is spared); v2 behaviour | full v3 |

### 3.6 Phone native layer (Android) [inferred design]

- `WorkoutWatch.parse` gains `hr` and `rec` (carrying the raw map). `GarminLink.onWatchMessage`
  passes them to a new **`WatchMetrics`** class:
  - anchors per (sid, g);
  - appends one JSON line per batch to `files/watch/<sid>.jsonl` (`{g, o, h, kc, dm, e, recvAt}`;
    `rec` lines too);
  - keeps `latest {bpm, kcal, at}` and `hn` per (sid, g) for the ack keys;
  - emits a plugin event `'metrics'` while the bridge is alive.
- `WorkoutWatch.state` adds `sid / rec / ak / hg / hn / wkg`. `WorkoutSession.stop(ctx, outcome)`
  remembers `ls / le` for the idle states of the next 10 min.
- Plugin additions:
  - `getWatchMetrics(sid) → { lines, latest }`;
  - `ackWatchMetrics(sid, upToLine)` (truncates the file);
  - `addListener('metrics', cb)`;
  - `setGarminRecording(on)`.
  A file outlives process death, so nothing is lost while JS is paused. JS drains on resume, on every
  `'metrics'` event (throttled), and after `stop`, because the final `rec saved` comes **after** the
  phone finished the workout.
- Optional: the ongoing notification shows "♥ 128" (native, no JS needed).

### 3.7 Data model (Dexie v3 sketch) [inferred design]

```ts
// @/core/types: additive
export interface HeartRateSeries {
  sessionId: ID            // the Spotter session (any activity kind, also areas c and d)
  segment: number          // 1, or 2+ when the watch app was reopened mid-workout
  source: 'watch' | 'health-connect' | 'fit'
  t0: number               // epoch ms (phone clock) of sample 0
  stepSec: number          // 1 from the watch; Health Connect / FIT samples are resampled to it
  bpm: number[]            // one value per step, 0 = no reading
  updatedAt: number
}

export interface SessionMetrics {
  source: 'watch' | 'health-connect' | 'fit'
  kcalTotal?: number       // as Garmin reports activity calories (total, resting included)
  kcalActive?: number      // only when a source gives it (Health Connect ActiveCaloriesBurned)
  hrAvg?: number
  hrMax?: number
  zones?: number[]         // the watch's zone bounds (`z`), so history colours stay stable
  zoneSec?: number[]       // seconds in zones 1..5 (derived, cached)
  distanceM?: number       // runs, treadmill
  garmin?: {
    recorded: boolean
    saved: boolean | null  // null = still unknown
    segments: number
    sport?: number
    subSport?: number
  }
}
// Session gains `metrics?: SessionMetrics`; WorkoutSet gains `startedAt?: number`
// (focus mode and the native mirror know phaseStartedAt), so per-set HR can be computed.

// @/core/db: new version, append-only
this.version(3).stores({ heartRate: '[sessionId+segment], sessionId' })
```

- Size: 1 Hz × 60 min = 3,600 numbers, about 12 KB as JSON. A year of about 250 workouts is about
  3 MB. Include `heartRate` in backups (an old build ignores an unknown table, if `backup.ts` behaves
  as it does for `meta`; to check). Store at 1 Hz; charts downsample on the fly.
- Pure, testable helpers (`@/core/heartRate`): `mergeBatches`, `anchor`, `stats(series, range)`,
  `zoneTime`, `setHeartRate(series, set)` (peak and mean during the set, drop 60 s into the rest), and
  `resample(hcSamples, stepSec)`.
- A finished session's `metrics` may be filled in **after** it finished (the `rec saved` summary, a
  Health Connect backfill). History reads it reactively.

### 3.8 What the owner sees (phone)

- **Focus mode:**
  - A heart chip "♥ 128" in the top bar, coloured by the watch's zones. Dim "♥ –" when the last sample
    is over 15 s old. Hidden when the session has no watch data.
  - The rest panel shows recovery, "♥ 142 → 118" (peak of the set just done → now), with a small
    3-minute sparkline.
  - The done view shows average and maximum HR, calories ("Garmin"), and a line "Saved to Garmin
    Connect", "Recording failed" or "Not recorded".
  - Numbers stay LTR-isolated in Hebrew, as in v2.
- **History** (`SessionDetailPage`):
  - An HR card with a line chart, zone bands and set markers (at `startedAt` / `completedAt`), the
    average, the maximum and time in zones. Tapping a set shows its peak and its recovery.
  - The energy card puts the watch's calories first (with source) and the MET estimate second.
  - `SessionRow`: "♥ 131 · 420 kcal".
- **Settings → Watch and controls:**
  - "Save workouts to Garmin Connect" (default on: owner question 1);
  - "Heart rate from the watch" (on);
  - "Activities from Garmin (Health Connect)" with connect / status;
  - "Import FIT file".
- **On the watch** (small): a red recording dot. Heart rate on the rest screen (owner question 5).

### 3.9 Calories policy

- The watch value is `kcalTotal`, labelled "Garmin". The MET estimate stays as it is (active), labelled
  "estimate".
- Weekly or overall sums prefer the measured source for each session. Fix the comment in `energy.ts`:
  Garmin activity calories are total, not active.
- Converting total to active needs resting metabolism (age, sex, height), which Spotter does not store
  and does not need for v3. **Do not convert in v3.**

---

## 4. Activities recorded by other Garmin apps

### 4.1 Android Health Connect (recommended main path)

**What Garmin Connect writes** [reported: Garmin support FAQ through snippets, Android Police, Tom's
Guide, Garmin Rumors, Android Central; date-sensitive]:
- Official since about July 2025 (Garmin Connect 5.14.x). **One way only**: Garmin never reads from
  Health Connect.
- Turned on in Garmin Connect's settings, and needs **Android 14+**. Data is sent **after each watch
  → phone sync**.
- **Activity data**, after a workout: the exercise session, heart rate, calories, distance, speed,
  elevation gained, pedal cadence.
- **Wellness data**: steps, heart rate, sleep, weight, body fat, floors, calories.
- Not shared: Body Battery, HRV status, training load, running power and similar.
- On first enable, roughly the last two weeks are backfilled.
- Garmin types with no Health Connect equivalent arrive as a generic workout, without Garmin's title.
- **Unknown, test it:** the resolution of activity HR samples in Health Connect (per second, or
  coarser).

**Health Connect API facts** [verified, developer.android.com, December 2026]:
- Built into Android 14+ as a framework module. Android 9 to 13 need the Health Connect app. The Jetpack
  SDK supports API 26+.
- `androidx.health.connect:connect-client` stable **1.1.0** (8 Oct 2025; needs compileSdk 36 and AGP
  ≥ 8.9.1: the app has compileSdk 36 and AGP 8.13.0 [verified]). Alpha **1.2.0-alpha06** (26 Aug
  2026): alpha05 lowered the library's minSdk to 24, and alpha03 added richer exercise fields and
  session RPE.
- `ExerciseSessionRecord(startTime, endTime, exerciseType, title, notes, segments, laps,
  exerciseRoute, plannedExerciseSessionId, rateOfPerceivedExertion)`. The exercise types used here
  are in §2.4. There is **no jump-rope type**.
- Heart rate is a separate `HeartRateRecord` (series of samples). Read it for the session's time
  range.
- **Read limits:**
  - By default, data from 30 days before the first permission grant;
    `PERMISSION_READ_HEALTH_DATA_HISTORY` lifts this.
  - Reads work in the foreground. `READ_HEALTH_DATA_IN_BACKGROUND` (check
    `FEATURE_READ_HEALTH_DATA_IN_BACKGROUND`) is needed only for WorkManager imports while Spotter is
    closed.
  - `pageSize` defaults to 1000; page through `pageToken` (it may come back `""`).
  - There are rate limits; prefer `aggregate` for totals.
- **Manifest:** a `<uses-permission android:name="android.permission.health.READ_…"/>` for each type;
  an activity for `androidx.health.ACTION_SHOW_PERMISSIONS_RATIONALE` and an `activity-alias` for
  `VIEW_PERMISSION_USAGE` / `HEALTH_PERMISSIONS` (Android 14+); and
  `<queries><package android:name="com.google.android.apps.healthdata"/></queries>`. Check
  availability with `HealthConnectClient.getSdkStatus`.
- Play Console declarations apply to Play listings. Spotter is sideloaded, so only the manifest and
  the user's grant apply. **[inferred]: verify that the permission screen opens for a sideloaded
  build.**

**Permissions Spotter needs** (read only): `READ_EXERCISE`, `READ_HEART_RATE`,
`READ_TOTAL_CALORIES_BURNED`, `READ_ACTIVE_CALORIES_BURNED`, `READ_DISTANCE`, `READ_SPEED` (pace)
and, optionally, `READ_HEALTH_DATA_HISTORY`. Leave out the background read and the exercise route
(the route needs its own consent per session).

**Import flow** [inferred design]:
1. On app open and resume (throttled to once per 15 min), read the `ExerciseSessionRecord`s since the
   last import cursor with `dataOriginFilter = {DataOrigin("com.garmin.android.apps.connectmobile")}`.
   Use the changes API (`getChangesToken` / `getChanges`) later for incremental reads.
2. For each new record: read `HeartRateRecord` in its range (same origin), and
   `aggregate(TotalCaloriesBurned, ActiveCaloriesBurned, Distance)` for the range.
3. **Dedupe:**
   - skip a record that overlaps ≥ 50 % of a Spotter session with `metrics.garmin.recorded`;
   - by default skip `STRENGTH_TRAINING`. Garmin's own Strength sets are not in Health Connect, and
     FIT import gives them;
   - remember the imported `metadata.id` values.
4. Offer the rest in History as "From Garmin: Run · 42:10 · 7.1 km · ♥ 151", or import automatically
   (owner's choice). An imported record becomes a Spotter session of the matching kind (areas c and
   d), with `metrics.source = 'health-connect'`.
5. **Backfill:** a Spotter workout whose live stream had gaps can fill them from Health Connect HR
   after Garmin's sync (same time range, Garmin origin).

**Plugin choice** [verified versions, 9 Dec 2026]:

| Option | State | Fit |
|---|---|---|
| **Own Kotlin plugin** (`HealthConnectPlugin`, read only, about 300 lines) | needs the Kotlin Android plugin in `app/` (the app is Java-only today) and connect-client 1.1.0 | exact control: numeric `exerciseType`, origin filter on sessions, HR by range, change tokens, **only the permissions we declare**. **Recommended** |
| `@capgo/capacitor-health` **8.14.1** (30 Nov 2026; 9.0.0 needs Capacitor 9) | active; `queryWorkouts`, heart-rate samples, `requestHistoryAccess`; minSdk 26; connect-client 1.1.0 | good fallback. Its manifest **ships READ / WRITE declarations for many types**, and Health Connect lists every declared permission on the consent screen. The app is on Capacitor 8.3.7; Capacitor 9.0.0 came out 30 Nov 2026 |
| `capacitor-health` (mley) **8.4.0** (23 Sep 2026) | `queryWorkouts({includeHeartRate})` returns `sourceBundleId`; minSdk 26; connect-client 1.2.0-alpha01 | usable; filter by origin in JS |
| `@kiwi-health/capacitor-health-connect` 0.0.43, `capacitor-health-connect` 0.7.0 | peer dependency Capacitor 7 / 5 | no |

Either way **`minSdk` goes from 24 to 26** (Android 8.0), or connect-client 1.2.0-alpha05+ is used
(alpha). Owner question 4.

**Spotter writing to Health Connect:** not in v3. Spotter's recorded workouts already reach Health
Connect through Garmin Connect, so a second copy would duplicate them. Later, workouts recorded
without the watch could be written as `ExerciseSessionRecord` with segments (reps per set), off by
default.

### 4.2 Garmin Connect Developer Program (Health / Activity / Training APIs)

- A server-to-server programme: OAuth, then Garmin pushes or pings to the partner's back end.
  Historically approval-based and business-only. **Spotter has no back end and is local-first.**
- **Status, date-sensitive** [reported, several 2026 articles, conflicting]:
  - new applications **paused from about March 2026**;
  - **reopened 21 Oct 2026** with three tiers: **Personal** (self-serve key, own data, pull-only,
    some proprietary data reportedly stripped from files), **Starter** (free) and **Enterprise**
    (about $1,000 entry).
  - None of this was confirmed on Garmin's own pages.
- Verdict: **not for v3.** It would need internet access, credential storage on the phone and Garmin's
  terms, for data that Health Connect and FIT import already give. Re-assess the Personal tier once
  developer.garmin.com is reachable. If it really hands out the original FIT files, it would be the
  automatic way to get Garmin's native Strength sets.
- Unofficial libraries that log in to Garmin Connect as the user: **no** (against the terms, and
  break with every login change).

### 4.3 FIT file import (recommended second path)

- **Where FIT files come from:**
  - Garmin Connect web (activity → export original, a zip with `.fit`);
  - the watch over USB (`GARMIN/Activity/*.fit`; the owner already copies `.prg` files this way);
  - files shared from other apps. [reported / common knowledge]
- **Decoder:** `@garmin/fitsdk` **21.223.0** (1 Dec 2026, Garmin's FIT licence, ES modules, works in
  browsers, `Decoder` + `Encoder`). It is 1.5 MB unpacked: load it in a lazy chunk. [verified]
- **Mapping:**
  - `session` gives sport / sub-sport, start, timer time, total calories, average and maximum HR,
    distance;
  - `record` gives the HR / distance / speed series;
  - `lap`;
  - **`set` (225)** gives active / rest, duration, repetitions, weight and exercise category.
  So a native Garmin Strength activity imports **with its sets**, which Health Connect cannot give.
  [verified profile]
- Dedupe by start time (± 2 min) with existing sessions. The file picker can reuse the backup file
  plumbing (`BackupFilePlugin`).
- **Later option:** export a Spotter workout as FIT **with `set` messages** (`Encoder`) for manual
  upload to Garmin Connect, for a workout recorded without the watch. It duplicates a watch recording,
  so offer it only when `metrics.garmin.recorded` is false. [inferred]

### 4.4 Other routes considered

- **Bluetooth heart-rate broadcast.** The Epix Pro can broadcast wrist HR on Bluetooth, also
  automatically during activities, at a battery cost [reported, Garmin manuals]. The phone could read
  the standard BLE Heart Rate Service. It gives HR only (no calories), needs a second BLE link and
  Bluetooth permissions, and it is unknown whether it runs during a Connect IQ recording. Keep it as a
  fallback idea only.
- **Garmin Health SDK** (Garmin's licensed mobile SDK for real-time device data): commercial licence,
  not for a personal sideloaded app. [reported]

### 4.5 Comparison

| Route | Live | Strength sets | Runs / tennis from Garmin apps | Setup for the owner | Effort |
|---|---|---|---|---|---|
| Spotter watch recording + stream (§3) | **yes** (5 s) | in Spotter (not in Garmin Connect) | only if recorded in Spotter's app | none | medium (watch + native + JS) |
| Health Connect import | no (after sync) | no | **yes** | Android 14+, turn sharing on, one grant | small to medium |
| FIT import | no (manual) | **yes**, native Garmin sets | yes | export or copy a file | small |
| Developer Program (Personal) | no | maybe (FIT) | yes | API key, network | large, uncertain |
| BLE HR broadcast | yes (1 Hz) | no | no | toggle on the watch, Bluetooth permission | medium |

---

## 5. Hooks for areas (c) and (d)

- **Strength and stretching** (phone-driven): Spotter's watch app records them (`ak`, §2.4).
- **Jump rope intervals** (phone-driven): record with the jump-rope sport if the firmware accepts it,
  else `cardio_training`. Rep counts come from Spotter (the watch's native jump-rope counter is not
  available to Connect IQ [inferred]).
- **Outdoor runs and tennis:** recommend Garmin's native activities and Health Connect import. A
  Connect IQ run recorder needs GPS (`Positioning`, `enableLocationEvents`). It has no clean pause:
  `stop()` > 1 min exits the app on Epix / fēnix 7 (reported), and firmware auto-pause rules apply. It
  also misses Garmin's pace and running features. If the owner still wants "start a run from Spotter",
  the watch app can hand over with a native-activity intent only where Connect IQ offers one (not
  established), so manual is the safe answer.
- **Treadmill:** either route. Wrist distance indoors is an estimate. Let the owner type the
  treadmill's distance at the end, and keep both.
- **Manual logging** (area c) uses the same `SessionMetrics` (kcal, distance, HR average typed in).
  The `heartRate` table stays optional per session.

---

## 6. Risks

1. **Lost or split recordings.** Any exit path (edge swipe, glance, wrist-off, passcode) ends the
   app. The design saves on `onStop` and starts a new segment, so Garmin Connect can show two
   activities for one workout. Mitigation: test each exit path; consider a hint on the watch ("stay
   in Spotter during the workout").
2. **Epix "auto exit when not moving" (CIQQA-3355)** could end long strength sessions: test 15 min
   without input during a recording.
3. **Sport constants or pairs rejected** on API 5.2: the fallback chain and a `rec failed` report keep
   the workout itself unaffected.
4. **Garmin Connect web hides Connect IQ fields on strength activities** (reported): the fields are a
   bonus; Spotter is the place for set detail.
5. **Battery and radio** from 5 s streaming: measure; fall back to 10 s in rest phases if needed.
6. **Health Connect data from Garmin** depends on Garmin Connect versions, Android 14+, and
   unconfirmed HR resolution. Treat it as best-effort import.
7. **Duplicates** across watch stream, Health Connect and FIT: one dedupe rule (time overlap + source
   ids) in one place (`@/core/heartRate` / import module).
8. **Clock anchoring** assumes the phone clock does not jump mid-workout. On a jump, keep the first
   anchor (the minimum rule handles delays, not jumps). Rare; accept it.
9. **Hebrew in FIT:** strings are avoided entirely (§3.3).
10. **The watch app grows from a remote control into a recorder**: more state, more ways to fail.
    Keep the recorder in its own class (`Recorder.mc`), off the button path, with every call guarded.

---

## 7. Questions for the owner

1. Save **every** Spotter workout to Garmin Connect by default (it feeds Garmin's training load,
   intensity minutes and Body Battery), or ask each time / opt in?
2. Is your phone on **Android 14 or newer**, and may Spotter ask Garmin Connect to share with Health
   Connect (turned on in Garmin Connect's settings)?
3. Runs and tennis: OK to record them with Garmin's own activities and let Spotter import them, rather
   than recording them in Spotter's watch app?
4. OK to raise the minimum Android version of Spotter to 8.0 (needed by Health Connect)?
5. Heart rate on the **watch** screen too (Spotter's rest screen), or only on the phone?
6. Calories: show Garmin's number (total, resting included) as the headline when it exists, with
   Spotter's estimate second?
7. Keep heart-rate data in backups (about 3 MB a year)?
8. For whoever continues this work: allow `developer.garmin.com` (and `forums.garmin.com`) in the
   session's network settings, so the [reported] Garmin facts in §9 can be checked at the source.

---

## 8. Device spike before building (one session on the Epix Pro 51 mm)

1. A minimal watch app (current manifest + `Fit`, `FitContributor`, `Sensor`, `UserProfile`): create
   `training/strength_training`, then try `tennis`, `running/treadmill`, `jump_rope`,
   `training/flexibility_training`; log which pairs throw.
2. Record 20 min of sets with `addLap()` at each set start and the lap / session fields of §3.3. Save,
   sync, then check:
   - Garmin Connect Android and web: activity type, laps, fields, HR chart, calories, training load /
     intensity minutes;
   - Health Connect: the exercise type, the HR sample spacing and calories as Spotter would read them;
   - the FIT file itself (`@garmin/fitsdk` decode): HR in `record`, laps, developer fields.
3. Exit paths while recording: menu Exit, edge swipe, glance, watch face, wrist-off, 15 min idle.
   Note what is saved and whether the watch needs a reboot.
4. Streaming: `hr` every 5 s for 60 min with the phone screen off. Check delivery rate, latency (from
   `e` vs receive time) and battery delta against a run without streaming.
5. `stop()` for 70 s, then `start()` (is CIQQA-981 still there on this firmware?).

---

## 9. Date-sensitive facts and what could not be verified

| Fact | Status | As of | Re-check where |
|---|---|---|---|
| Epix Pro Gen 2 = API 5.2.0, watch app 768 KB | [mirror] of Garmin's device file | file in a 2026 repo; firmware may raise the API level | SDK Manager / developer.garmin.com device reference |
| Latest SDK 9.3.0, API 6.0 for newer watches | [reported] | Oct 2026 | developer.garmin.com/connect-iq/sdk |
| `ActivityRecording.Session` methods; no pause; no `set` messages; fields only on RECORD / LAP / SESSION | [reported] (third-party SDK 9.2.0 check, the5krunner, forum) | Mar 2026 | API docs `Toybox.ActivityRecording`, `Toybox.FitContributor` |
| Invalid sport throws; `Activity` vs deprecated `ActivityRecording` constants | [reported] forum | years old | API docs `Toybox.Activity` |
| Lifecycle bugs (stop > 1 min exit, wrist-off, glance, auto-exit, auto-pause) | [reported] bug-report titles | 2022–2026 | forums.garmin.com bug reports CIQQA-981, CIQQA-3355 |
| Non-ASCII session name crash | [reported] one project, simulator 3.4.5 | 2026 | spike |
| Required permissions (`Fit`, `FitContributor`, `Sensor`, `UserProfile`, `Positioning`) | [reported] from manifests | 2026 | compiler / API docs |
| Messaging limits (no size limit, about 3 in flight) | [reported] old forum threads | 2016–2019 | API docs `Toybox.Communications` |
| Activity calories are total | [reported] forum citing Garmin FAQ | 2024–2026 | support.garmin.com |
| Garmin → Health Connect: one way, Android 14+, data list, about 2 weeks backfill | [reported] support FAQ snippet, press | Jul 2025 – 2026 | support.garmin.com FAQ "Sharing Your Garmin Connect Data With Health Connect" |
| Developer Program paused (about Mar 2026), reopened 21 Oct 2026 with Personal / Starter / Enterprise | [reported], sources conflict | Oct–Nov 2026 | developer.garmin.com/gc-developer-program |
| Battery 31 d / 82 h GPS (51 mm) | [reported] reviews / retail | 2024 | Garmin product page |
| FIT profile 21.223.0 enums, `set` message 225; `@garmin/fitsdk` 21.223.0 with Encoder | [verified] | 1 Dec 2026 | — |
| Health Connect API (types, permissions, 30-day limit, background, rationale activity; 1.1.0 stable, 1.2.0-alpha06) | [verified] | pages read 9 Dec 2026 | — |
| Capacitor plugin versions and peer dependencies; Capacitor 9.0.0 out | [verified] npm | 9 Dec 2026 | — |
| Garmin sample (Namaste) recording pattern; `displayInActivityLaps` in Garmin's repo | [verified] | repo HEAD, Dec 2026 | — |

---

## Sources

**This repository** [verified]: `workout-app/garmin/source/{FormaApp,Session,Link,Protocol}.mc`,
`garmin/manifest.xml`, `garmin/monkey.jungle`,
`android/app/src/main/java/app/forma/training/{GarminLink,WorkoutWatch,WorkoutSession}.java`,
`android/variables.gradle`, `android/build.gradle`, `src/core/{types,db,energy}.ts`,
`src/native/workoutSession.ts`, `docs/GARMIN.md`, `docs/NATIVE-V2.md`, `docs/V2-CONTRACTS.md`.

**Garmin primary (GitHub)** [verified]:
- FIT profile 21.223.0 (sport, sub_sport, set message): https://github.com/garmin/fit-javascript-sdk/blob/main/src/profile.js
- FIT JavaScript SDK (Decoder, Encoder): https://github.com/garmin/fit-javascript-sdk and https://www.npmjs.com/package/@garmin/fitsdk
- Connect IQ sample "Namaste" (Sensor, ActivityRecording, FitContributor): https://github.com/garmin/connectiq-apps/blob/master/device-apps/namaste/source/NamasteModel.mc and https://github.com/garmin/connectiq-apps/blob/master/device-apps/namaste/resources/contributions/fitcontributions.xml
- `displayInActivityLaps` example: https://github.com/garmin/connectiq-apps/tree/master/datafields/GenericAntPlusHeartRateField

**Garmin device file (mirror)** [mirror]: https://github.com/mgallesio/granbike-face-builder/blob/HEAD/backend/devices/epix2pro51mm/compiler.json

**Connect IQ docs and forum (not reachable; via search)** [reported]:
- API: https://developer.garmin.com/connect-iq/api-docs/Toybox/ActivityRecording.html, https://developer.garmin.com/connect-iq/core-topics/sensors, https://developer.garmin.com/connect-iq/sdk/
- Strength session bug (sub-sport validation): https://forums.garmin.com/developer/connect-iq/f/discussion/756/ciqbug-cannot-create-a-session-for-strength-training
- Invalid sport throws: https://forums.garmin.com/developer/connect-iq/i/bug-reports/calling-activityrecording-createsession-with-invalid-sport-or-sub_sport-causes-exception
- Sports / sub-sports support: https://forums.garmin.com/developer/connect-iq/f/discussion/406402/support-for-sports-and-sub-sports
- App exits after a stopped session (CIQQA-981): https://forums.garmin.com/developer/connect-iq/i/bug-reports/epix-f7-bug-app-exits-when-activity-recording-session-is-stopped-for-1-minute
- Wrist-off orphan session: https://forums.garmin.com/developer/connect-iq/i/bug-reports/app-terminated-on-wrist-off-during-an-activityrecording-session-leaves-the-session-orphaned-activity-list-blocked-watch-needs-a-reboot
- Passcode lock ends recording apps: https://forums.garmin.com/developer/connect-iq/i/bug-reports/device-passcode-lock-terminates-watch-apps-with-an-active-activityrecording-session-native-activities-are-exempt
- Glance / watch face exits and saves: https://forums.garmin.com/developer/connect-iq/i/bug-reports/bug-if-user-goes-to-watch-face-glance-carousel-from-activity-app-the-app-exits-session-is-saved-etc
- Epix 2 auto exit (CIQQA-3355): https://forums.garmin.com/developer/connect-iq/i/bug-reports/auto-exit-auto-sleep-when-not-moving-epix2
- Firmware auto pause on Connect IQ sessions: https://forums.garmin.com/developer/connect-iq/i/bug-reports/firmware-applies-auto-pause-to-a-ciq-activityrecording-session-fenix-8-sw-22-41-forerunner-570-sw-17-33
- HR in FIT files / sensors: https://forums.garmin.com/developer/connect-iq/f/discussion/373699/missing-heart-rate-data-in-fit-files, https://forums.garmin.com/developer/connect-iq/f/discussion/171271/missing-ant-sensor-data---watch-app-activity-recording-on-ciq-1-4, https://forums.garmin.com/developer/connect-iq/f/discussion/323707/d2-family-don-t-seem-to-implement-sensor-setenabledsensors-sensor-sensor_heartrate
- Strength sets from Connect IQ: https://forums.garmin.com/developer/connect-iq/f/discussion/441539/has-anyone-been-able-to-map-strength-exercises-to-garmin-connect
- Connect IQ fields hidden on strength / HIIT (web): https://forums.garmin.com/developer/connect-iq/i/bug-reports/hiit-and-strength-activity-doesn-t-display-all-the-recorded-fit-data
- Messaging: https://forums.garmin.com/developer/connect-iq/f/discussion/2444/communications-transmit-queue-full, https://forums.garmin.com/developer/connect-iq/f/discussion/2524/ble-data-transmission, https://forums.garmin.com/developer/connect-iq/f/discussion/5135/comm-transmit---communications-transmit-queue-full-error-in-comm-callback
- Activity calories vs active calories: https://forums.garmin.com/apps-software/mobile-apps-web/f/garmin-connect-web/292268/activity-calories-total-active, https://forums.garmin.com/apps-software/mobile-apps-web/f/garmin-connect-mobile-ios/389293/calories-of-activities-versus-daily-calories
- SDK 9.3.0 report: https://garminrumors.com/connect-iq-sdk-9-3-microphone-speaker-lte/
- Broadcast heart rate (manuals): https://www8.garmin.com/manuals-apac/webhelp/epix/EN-SG/GUID-BB576E52-1B8F-4EAA-8C9C-3407EEF44B5A-4265.html, https://www.manualowl.com/m/Garmin/epix-Pro-Gen-2---Standard-Edition-%7C-47-mm/Manual/704203?page=85
- Battery: https://www.trustedreviews.com/reviews/garmin-epix-pro-gen-2, https://the5krunner.com/specs/garmin/epix-pro/

**Third-party analysis and open-source code** [reported]:
- the5krunner, "Garmin Connect+ Expansion: Bad News for Strength Apps" (24 Mar 2026): https://the5krunner.com/2026/03/24/garmin-connect-plus-strength-apps/
- RepFlow Connect IQ limitations notes (SDK 9.2.0): https://github.com/cyuss/repflow/blob/HEAD/docs/API_LIMITATIONS.md and https://github.com/cyuss/repflow/blob/HEAD/source/GarminRecorder.mc
- Other strength recorders: https://github.com/zweihochzehn/garmin-hevy-app/blob/HEAD/source/Recorder.mc, https://github.com/Sarvesh246/grindtracker/blob/HEAD/watch/source/Recorder.mc
- Rack showcase thread: https://forums.garmin.com/developer/connect-iq/f/showcase/435840/rack-strength-training-companion-for-garmin-ios-android-in-beta-fit-based

**Garmin ↔ Health Connect** [reported]:
- Garmin support FAQ: https://support.garmin.com/en-US/?faq=JToBEy0jfe6pIygark2Ui5
- https://www.androidpolice.com/garmin-data-sharing-google-health-connect-details/
- https://www.tomsguide.com/wellness/fitness-trackers/garmin-clarifies-what-data-its-sharing-with-google-health-connect-heres-the-full-list
- https://garminrumors.com/garmin-clarifies-what-data-its-sharing-with-google-health-connect-heres-the-full-list/
- https://www.androidcentral.com/wearables/garmin/heres-everything-garmin-will-and-wont-share-with-google-health-connect
- https://www.phonearena.com/news/garmin-smartwatch-google-health-connect-support_id171891
- Type mapping caveat: https://github.com/fiddur/aurboda/issues/1831
- Two-week backfill and Android 14 note: https://radianthealth.app/guides/garmin-health-connect, https://askvora.com/blog/does-garmin-sync-with-health-connect

**Health Connect (Android)** [verified]:
- Get started (manifest, rationale activity, availability): https://developer.android.com/health-and-fitness/guides/health-connect/develop/get-started
- Read data (background, history, paging): https://developer.android.com/health-and-fitness/guides/health-connect/develop/read-data
- `ExerciseSessionRecord`: https://developer.android.com/reference/kotlin/androidx/health/connect/client/records/ExerciseSessionRecord
- Releases (1.1.0, 1.2.0-alpha06): https://developer.android.com/jetpack/androidx/releases/health-connect
- Data types: https://developer.android.com/health-and-fitness/health-connect/data-types

**Capacitor plugins (npm / GitHub)** [verified]:
- https://www.npmjs.com/package/@capgo/capacitor-health, https://github.com/Cap-go/capacitor-health
- https://www.npmjs.com/package/capacitor-health, https://github.com/mley/capacitor-health
- https://www.npmjs.com/package/@kiwi-health/capacitor-health-connect, https://www.npmjs.com/package/capacitor-health-connect

**Garmin Connect Developer Program** [reported]:
- https://the5krunner.com/2026/09/14/garmin-developer-api-access-paused/
- https://www.hackster.io/news/garmin-reopens-its-connect-developer-program-for-fitness-wearable-data-with-new-business-tiers-8d657d04723b
- https://garminrumors.com/garmin-connect-developer-program-personal-starter-enterprise/
- https://openwearables.io/blog/garmin-connect-developer-program-reopened
- https://www.themomentum.ai/blog/garmin-connect-developer-program-reopens
- https://tryterra.co/blog/garmin-connect-developer-program-pause
