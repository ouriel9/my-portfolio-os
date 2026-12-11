# T-W2a: what the docs need (for the lead, at merge)

**V3-SPEC, "Tennis on the watch": the screens and the run (with T-D)**
- **Files.**
  - `TennisRun.mc` is the match as one module (TennisRun), plus the recording seam (`TennisRec`), the buzzes (`TennisFeedback`) and the gallery states (`TennisShots`, `GalleryTennisRec`).
  - `TennisView.mc` holds the screens and a `TennisDraw.idleNote` that MainView's idle can call.
  - `TennisDelegate.mc` holds the key wiring.
  - `TennisTxt.mc` holds the strings.
  - The strings live in their own files: `resources/strings/tennis.xml` and `resources-heb/strings/tennis.xml`, ids `Tn*`.
- **Hooks T-W2b adds (single calls).** Each is listed with where it goes:
  - `TennisRun.openSetup()`: idle START.
  - `TennisRun.restore()`: app start.
  - `TennisRun.tick()`: Session's 250 ms tick, if Session should drive it. TennisView runs its own 250 ms timer while it shows.
  - `TennisRun.onPhone(data)`: every phone message.
  - `TennisRun.appStopping()`: onStop, before the recorder saves.
  - `TennisRun.yieldToPhone()`: a phone workout starts.
  - `TennisRun.attach(link)`: the Link.
  - `TennisRun.useRec(r)`: the recording seam wired to Recorder.
  - `TennisRun.idleNote()`: MainView's idle, through `TennisDraw.idleNote(dc)`.
  - `TennisRun.dropSaved()`: the idle menu.
- **Nothing in the shipped app reaches tennis yet.** No code outside the gallery pushes TennisView.
- **Storage keys:**
  - `tnFmt` is the format list: [sets, ad, tiebreak, final, doubles, wrist].
  - `tnLive` is the open match. It is written on the tick, at most once a second.
  - `tnPend` holds up to 10 summaries the phone has not acknowledged.
  - `tnBoot` is the restore crash guard.
  - `tnBad` is a `tnLive` that failed its checks.
- **The visual language of the tennis screens** (design §2.3, critique round 1):
  - one bottom action line per screen at y 0.83, saying what START does, with the START key's bezel arc in the same colour;
  - on PLAY, the serve takes that line, and the bezel carries the four keys: UP green, DOWN white, BACK an undo arrow, START the menu sign;
  - REST and PAUSED are sky blue (#7DD3F8);
  - green means me, go or success;
  - amber is for warnings: the undo notice, vibration off, sync waiting;
  - red is for errors, delete and the rec dot.
- **Numbers never go through bidi.** A score of several sets is drawn as separate tokens, left to right in both languages. The time, heart rate and kcal are tokens in the language's order, with "kcal" as a word. Every icon is drawn, not a font glyph (play, check, heart, undo, menu).

**GARMIN.md, the screenshot gallery**
- The gallery has 24 tennis steps, "42-tn-setup" to "65-tn-idle-note".
- Each step reaches its screen by the real path: a log entered through the engine, then the presses through TennisMap.
- The steps need no phone message, except an idle state under the idle-note step.

**check.mjs**
- `WatchUi.KEY_ENTER` is on the verified API list (design §2.2).
- The TennisDelegate rule (`TennisRun.press` only in `onKeyPressed` and in the guarded fallback) is T-W2b's. In T-W2a, `onKey` calls `TennisRun.fallback`, and TennisMap does the guarding.

**GARMIN.md, Hebrew on the watch (found in the T-W2a shots)**
- `drawText` lays every line out as a left-to-right paragraph, even with Hebrew text and a right-aligned justification. Inside that paragraph the Unicode bidi rules still order the Hebrew words right to left.
- So a Hebrew string must not start with a digit. "2 מתוך 3" is drawn as "2 … 3 מתוך". A digit in the middle or at the end of a Hebrew string is fine.
- A Hebrew string must not end with "?" or "…", because the mark lands on the wrong side. The tennis strings drop it ("מי מגיש ראשון", "לסיים את המשחק").
- The simulator font has no maqaf (־). Use a space or a plain word instead.
- The rule is written as a comment at the top of `resources-heb/strings/tennis.xml`.

**The tries behind the shots**
- `tw2a-r1a`, run 48684557718
- `tw2a-r2`, run 48686948423
- `tw2a-r3`, run 48688677227
- `tw2a-r4`, run 48690452230 (the final shots)
- The patch leaves out `tools/*.test.mjs` and `tools/fixtures` to stay under the 60,000-character input limit. Those files do not take part in the watch build.
