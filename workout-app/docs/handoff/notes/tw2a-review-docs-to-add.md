# T-W2a review: what the docs need (for the lead, at merge)

These notes add to `tw2a-docs-to-add.md`. Where the two differ, these win.

**V3-SPEC, "Tennis on the watch": the run**
- **Leaving tennis waits for the key.** After an action that leaves tennis (TennisMap.leaveDue):
  - The pop to idle waits until no tennis key is held down, up to `LEAVE_HELD_MS` (10 s).
  - Before this, it waited at most `LEAVE_MAX_MS` (1.5 s). A BACK or START held longer then ended over idle: BACK closed the app and START opened setup again.
  - `LEAVE_MAX_MS` still caps the wait when only an `onKey` is missing. `LEAVE_MS` (300 ms) is still the minimum wait.
- **tnLive** is written within a second of a change, and every 60 s without one (`LIVE_KEEP_MS`). The 60 s write keeps the part's end fresh.
  - Before this, a flag was never cleared, so it was written every second for the whole match.
  - A pause still open is stored as a closed span up to the time of the write. A match closed while paused keeps that pause out of its moving time.
- **appStopping** writes tnLive and then flushes what was waiting for the next tick: tnPend, a tnLive delete and tnFmt.
- **The exit** also writes Storage before it pops, so a save or delete just before the exit is never lost.
- **A match saved from RESTORE** ("end and save") ends at its last tnLive time, not at the moment of the save.
  - Hours may pass between the two.
  - The phone matches Garmin records to the match by its span (design §5.6), so a later end would let it take in unrelated activities.
- **The crash guard (tnBoot):**
  - RESTORE's first frame clears it once, not on every frame.
  - A new match also clears it, with the "could not restore" idle line. Otherwise a new match after a skipped restore could never be restored.
- **tnLive with an early-end result (`ro`)** is valid only on the RESULT screen. Anywhere else it goes to tnBad.
- **The summaries (tnPend) go out in rounds:**
  - one summary every 1.5 s (`RESEND_GAP_MS`), because Link's queue holds 6 and, when full, drops the oldest waiting message (another summary, or a press of a phone workout);
  - a round every 30 s, or every 10 minutes after 20 rounds;
  - a phone message starts a round at once, but at most every 10 s (`PHONE_RESEND_MS`), because the phone sends states often during its own workout.
- **The recording seam:**
  - Until T-W2b wires `TennisRec` to Recorder, `start()` returns false and `finish()` returns 0.
  - Unwired, the match shows no rec dot and no "saved on the watch".
  - A match with no recorded part ends on SAVED with "Score saved" in place of "Saved on the watch".
- **Continue from RESTORE**, with the part list full (PARTS_MAX), no longer clears the previous part's "recorded" flag.

**The screens (T-W2a review of the shots)**
- **The key map** (a START tap on PLAY):
  - The score stays on the top line, dimmed (INK2), as design §2.3 asks. Before this, the hint replaced it for 3 s.
  - The touch hint moves to the bottom line.
  - The labels at 8 and 4 o'clock sit at different heights, so "undo" and "point to the opponent" no longer read as one phrase.
- **Advantage:** the trailing row's points are drawn in INK3 next to the other row's "AD".
- **The undo and menu glyphs** sit inside the changeover and rest ring, not on it.
- **Setup:** the DOWN label ("Opponent") sits lower on its arc.
- **String changes:**
  - TnWhoServes: "Who serves?". "Who serves first?" took the line down a font size.
  - TnScoreKept: "Score saved" / "הניקוד נשמר". The old text repeated the sync line below it.

**GARMIN.md, the screenshot gallery**
- There are 25 tennis steps. The new last step, "66-tn-saved-score", is SAVED for a match scored without a recording.

**The tries behind the review shots**
- `tw2a-rv1`, run 48694490904 (the final shots, in `shots-r2/{he,en}`), on commit be79ed9.
- The patch leaves out `tools/*.test.mjs` and `tools/fixtures`, as before.
