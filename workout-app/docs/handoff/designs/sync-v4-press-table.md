# Watch press table (D35, sync v4)

This is the companion to `design.md` (§4, §5.4, §6.4, §6.8). It covers the watch button map for epix 2 Pro (51, 47 and 42 mm). `sk` means the stepKey of the cursor set the watch is showing. "Phone time" means the watch's estimate of phone session ms (`pl + offD`).

**Buttons**

| Name | What it is |
|---|---|
| START | Top right, or a tap on the screen (`MainDelegate.onSelect`) |
| LAP | BACK pressed briefly (B_LAP) |
| UP | Middle left, acts on release |
| DOWN | Bottom left |
| MENU | Long BACK (B_LONG_BACK), long UP (`onMenu`) or a long touch (`onHold`). All of them go through `Session.openMenu`. |

**Haptics**

| Name | Pattern |
|---|---|
| start | 1 tick (60%, 60 ms) |
| done | 2 ticks (60/60, gap 90, 60/60) |
| nope | 3 weak ticks (25/30, gaps 60) |
| edit | `tap()` (40/40) |
| override | 350 ms at 70% |

Every haptic respects the watch's vibration setting. Every press redraws in the same frame. The haptic plays before anything is sent.

## 1. Manual pace (`ot` = 1, no `au`), phone with sync v4

| Screen (phase) | START or tap | LAP (BACK short) | UP | DOWN | MENU |
|---|---|---|---|---|---|
| **READY**: before the first set (S_GO in the one-tap map) | **Start set N**: sends `start {sk}`. WORKING at once, timer from 0. Haptic: start. No guard. | Same as START | Next reps +1: sends `nreps {sk, v}`. Haptic: edit. | Next reps −1 (`nreps`). Haptic: edit. | Menu, see §3 |
| **REST**, countdown running (S_REST_OT) | **Start set N early**: sends `start {sk}`. WORKING at once. Haptic: start. **Guard:** nope for the first 2 s after the log on screen. | Same as START | Logged set reps +1: sends `reps {sk, v}`. The phone applies it to the logged set of cursor `sk`. Haptic: edit. | Logged set reps −1 (`reps`). Haptic: edit. | Menu |
| **GO**: REST with countdown at 0, overtime (S_GO) | **Start set N**: sends `start {sk}`. WORKING at once. Haptic: start. **Guard:** 2 s after the log (only reachable with a rest under 2 s, such as a 0 s superset rest). | Same as START | Next reps +1 (`nreps`) | Next reps −1 (`nreps`) | Menu |
| **WORKING** (S_WORKING) | **Done**: sends `log {sk}`. At once, the REST of the next set from `nn` (next set name, number and target, countdown from the rest seconds), the banner "✓ Set N", sets done +1. Last set: DONE at once. Haptic: done. **Guard:** nope while the set on screen has run less than 3 s; the START label shows "Done" dimmed meanwhile. | Same as START | nothing | nothing | Menu |
| **DONE** (S_DONE) | "End and save the workout?" confirmation (A_CONFIRM_END). Nothing is sent until it is confirmed. | Hint "Undo: hold BACK" for 2 s | nothing | nothing | Menu |
| **IDLE**: no workout on the phone (S_IDLE) | Sends a hello, asking the phone again | Passed on: leaves the app | nothing | nothing | nothing |
| **HINT**: first run of D35, key `otHint2` (S_HINT) | Closes the hint, **and** the press acts as on the screen below | Same as START | Same as on the screen below | Same as on the screen below | Menu |
| **UPDATE**: protocol mismatch (S_UPDATE) | Sends a hello | Leaves the app | nothing | nothing | nothing |

**While an undo waits for the phone** ("Undoing…", at most 10 s), START and LAP give nope with the toast "Undoing…". UP and DOWN also give nope (there is no reps edit during an undo). MENU still opens.

**When the press list is full** (16 entries not yet acknowledged, phone gone for a long time), START, LAP and "already done" give nope with the toast "Phone not connected".

**Offline beyond one cycle** (no `nn` for the following rest), done shows a **degraded REST**:
- the countdown shows "--" and the next set shows as "next set";
- the following start and done are sent with `sk -1`.

The phone applies a `sk -1` start only in READY or REST, and a `sk -1` log only in WORKING.

## 2. What the screen shows right after each press (v4)

| From | Press | Screen at once | What the phone's confirmation changes |
|---|---|---|---|
| READY, REST or GO | START | WORKING, set N, elapsed 0:00, the GO target reps (`nr`), the timed set's seconds (`nd`) | Nothing when it agrees. The time base is slewed by at most 100 ms per second. |
| WORKING (≥ 3 s) | START | REST: next set (from `nn`), countdown `rl` from the press, "✓ Set N", the logged reps (the current `r`) | Nothing when it agrees. A PR badge (`pr`) can appear, because it is not predicted. |
| WORKING, last set | START | DONE | Nothing |
| REST | UP or DOWN | Logged reps ±1 | Nothing |
| READY or GO | UP or DOWN | Next reps ±1 | Nothing |
| Any | menu "Undo set N" or "Cancel set N" | Unchanged, toast "Undoing…" | The undone state, then `tap()` and "Undone"; or nope and "Not undone" |

The **override** haptic and the toast "Phone: <phase>" happen only when the phone acknowledged a watch start, done or skip but its state disagrees in phase, set or sets done. Examples: the card did something first, or the plan was edited.

## 3. Menu (MENU), manual pace

Items are listed in order. Each item is **re-checked when selected**; a stale item gives nope and the toast "Not now".

| Screen | Items |
|---|---|
| READY or GO | **Set N already done**: sends `log {sk}`, the one-step start+log. At once: the REST after it, haptic done. Guard: 2 s after the last log. Then End workout, Exit app (existing variants: exit, exit while recording, exit with the recording on). |
| REST | Undo set M: sends `undo {sk, x:"l"}`, where M is the logged set; not predicted. Then **Set N already done** (as above), End rest (sends `skip {sk}`; at once GO with the countdown at 0; haptic edit), End workout, Exit app. |
| WORKING | **Cancel set N**: sends `undo {sk, x:"s"}`; not predicted; shown only with a v4 phone. Then End workout, Exit app. |
| DONE | Undo set M (as in REST), End workout (confirm), Exit app |

## 4. Auto pace (`au`, stretch routines): map unchanged

| Screen (phase) | START | LAP | UP | DOWN | MENU |
|---|---|---|---|---|---|
| READY | Start the first hold (`start`) | Undo | nothing | Start (skip the countdown) | Menu |
| WORKING (hold) | Pause or resume (`pause`/`resume`) | Undo | +10 s (`hold {v, sk, ph}`) | Skip: end the hold (`finish`; `log` is not used in auto pace) | Menu |
| REST (countdown) | Pause or resume | Undo | +10 s | Skip: start the next hold | Menu |
| DONE | As in manual DONE | As in manual DONE | nothing | nothing | Menu |

With a v4 phone, `pause`, `resume`, `hold`, `ae`, `as` and the skip travel inside the `cs` list and are back-dated. AutoEdge's own resend is off. The buttons do not change.

## 5. With a 3.0.1 phone (no `cy` in its states): differences only

| Screen | Press | Difference from §1 |
|---|---|---|
| READY, REST or GO | START or LAP | Sends the legacy `start`; the phone ignores its `sk`. The prediction is the same. |
| WORKING | START or LAP | Sends the legacy `log {sk}`. The prediction is the **degraded REST** (countdown "--", "next set") until the phone's state arrives in about 1-3 s. There is no "Logged" lock any more; START works at once. |
| Any | Confirmation | The expectation guard: states that predate the press are ignored for up to 8 s. After 8 s the phone's state wins, with the override haptic. |
| WORKING | MENU | No "Cancel set" item |
| REST or DONE | MENU, Undo | The legacy plain `undo`; not predicted |
| All | Timers | Counted from receipt, but with times stamped at send by any phone with N1. A 3.0.1 phone stamps at build time, as today. |

## 6. v2 phone (no `ot`): unchanged

START starts, finishes or confirms the end. BACK (LAP) undoes. UP and DOWN correct the logged reps in REST. Guards and haptics as in §1 apply to START.

## 7. What changed from 3.0.1 (for the release note and DECISIONS D35)

| Button and screen | 3.0.1 | Now |
|---|---|---|
| START in REST or GO | Logs set N in one press and jumps to the next rest | Starts set N |
| START in WORKING | `finish`; the screen waited for the phone | Done (`log {sk}`); the next rest shows at once |
| LAP in REST or GO | Start | Start (unchanged) |
| LAP in WORKING | `finish`, waiting for the phone | Done at once (same as START) |
| One-press log | START | Menu: "Set N already done" |
| Bounce protection | START debounce 1 s, then an 8 s "Logged" lock | Guards on the screen's own times (3 s for done, 2 s for start) with a nope haptic, and no lock |
| Feedback | Redraw on the next 250 ms tick; no vibration on START, LAP, UP or DOWN | Redraw in the same frame; a distinct haptic per action |
