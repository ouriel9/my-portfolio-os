# Report: tennis-T-W2a-watch-screens-review

T-W2a adversarial review is finished. All fixes are committed on `tennis-tw` as be79ed9, signed, on top of 79e166e. Nothing is pushed.

**Final CI try:** `tw2a-rv1`, run 48694490904, shots=true. It compiled and succeeded with no new warnings: the 4 Gallery.mc warnings were already in r4. The gallery ran 67 steps per language.
**Final shots:** /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/shots-r2/{he,en}/ holds the 25 tennis PNGs per language, 42 to 66. The non-tennis shots and logs are in shots-r2/raw/.
**Checks:**
- `CI=1 npx vitest run --maxWorkers=2`: 163 files and 2386 tests pass.
- `node tools/check.mjs`: all checks pass.
- `node --test tools/tennis.test.mjs tools/tennis-map.test.mjs`: 2 pass, 0 fail.
- `tennis-map.test.mjs` on its own: 3289 cells and key rules checked.

**Re-check of r2 against r1.** I diffed every image by pixel. The changed screens:
- he/en 42, 47, 49, 50, 53, 54 and 61, plus the new 66.
- en 45 and he 58 differ only in the running clock.

I looked at each changed screen side by side with r1:
- No text reaches the rim.
- Bidi is still correct: "6-4 · 3-2 · 30-15" on the key map, "6-4 · 3-6 · 10-8" on the saved screens.
- Each screen has one bottom action line.

**Screen defects, all fixed and confirmed in r2:**
1. Key map: the 8 and 4 o'clock labels shared a baseline, so "ביטול" and "נקודה ליריב" (Undo and Their point) read as one phrase. They now sit at different heights (210° lower, 330° higher).
2. Key map: a START tap hid the score for 3 s; the design asks for a dimmed board. The top line is now the score tokens in INK2, and the "touch is off" hint moves to the bottom line in INK3.
3. Advantage: the other row's numberHot "40" was stronger than "AD". The trailing row's points are now INK3.
4. Changeover and set end: the menu and undo glyphs touched the sky-blue rest ring. The glyph radius is now `_cy-44` with a ring and `_cy-34` without.
5. English setup: "Who serves first?" dropped a font size. It is now "Who serves?".
6. Setup: the DOWN label ("יריב", Opponent) sat high on its arc. It is now lower.
7. Saved-failed: "The score still goes to the phone" repeated the sync line under it. It is now "Score saved" / "הניקוד נשמר".
8. A match with no recorded part said "Saved on the watch". It now says "✓ Score saved" (`TennisRun.noFit`). New gallery step 66-tn-saved-score.

**Code defects, all fixed:**
- **A (keys, serious).** `TennisMap.leaveDue` popped tennis 1.5 s after the press even while BACK or START was still held. The release then reached MainDelegate: BACK exited the app, START reopened setup. Now `LEAVE_HELD_MS` is 10 s and `anyHeld(ks)`: the pop waits for the key to come up. `LEAVE_MAX_MS` still covers a missing onKey. New tests cover every screen and key that leaves, in every event order, held or never released, and on both wrists.
- **B (storage).** `_liveDirty` was never cleared, so tnLive was written to flash every second for the whole match. It is now written within 1 s of a change, plus every 60 s (`LIVE_KEEP_MS`).
- **C (sync).** `resend()` sent every pending summary at once. Link's 6-slot queue then dropped summaries and queued workout presses, and every phone message set this off again. Summaries now go out in rounds, one every 1.5 s. A phone message starts a round at most every 10 s.
- **D (phone matching).** "End and save" from RESTORE used now as the match end, and `screen=RESULT` added the gap to the duration. The phone could then take in unrelated Garmin imports by span. The match now ends at its last tnLive time.
- **E.** After the crash guard skipped a restore, a new match kept tnBoot=2 and bootBad, so it could never be restored. `startMatch` now resets both.
- **F.** loadLive accepted `ro>=0` on the play and paused screens. It now accepts it only on RESULT.
- **G.** restoreDrawn armed the tnBoot delete on every frame. It now does so once.
- **H.** The exit pop could skip `store()`, and `appStopping` did not flush tnPend, a tnLive delete or tnFmt. Both now write.
- **I (seam).** The unwired TennisRec returned start=true and finish saved=1, which showed a rec dot and "saved on the watch" with no recording. It now returns false and 0.
- **J.** An open pause was lost from tnLive. It is now written as a span up to the time of the write.
- **K.** Continue with PARTS_MAX parts cleared the previous part's recorded flag. It no longer does.

**Rejected or not fixed (with reason):**
- Per-frame allocations in onUpdate are small strings and arrays from shared Ui helpers, freed at once by refcounting. Caching them would load TennisTxt at app start.
- The English undo toast wording is a nit.
- The menu bottom line repeats the highlighted item, as the design asks.
- The format columns follow the curve, as intended.
- The Hebrew tiebreak line drops "at 6-6"; acceptable.
- A 9th restore reuses g; rare.
- A tap's onSelect ends a START hold; rare.
- onMenu hides onKey, which delays the pop to 1.5 s; harmless.
- The result-open screen has no ▲▼ hint, per the design.
- The ▶ and ✓ sit on the left in Hebrew. That is the app-wide convention from design §2.3.

**Verified correct, no change:**
- Undo, rewind and checkpoint replay.
- Key-down handling: onKeyPressed acts; the release and behaviour handlers return false and onKey swallows.
- No shipped (non-gallery) code reaches TennisRun, TennisView or TennisDelegate. Only Gallery.mc lines 175 and 514 refer to them.

**Docs notes for the lead:** /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tw2a-review-docs-to-add.md. It supersedes `tw2a-docs-to-add.md` where the two differ: tnLive timing, resend rounds, LEAVE_HELD_MS, 25 gallery steps and the strings.

**Files changed in be79ed9** (all under /home/user/wt-tw/workout-app/garmin/):
- source/TennisMap.mc
- source/TennisRun.mc
- source/TennisView.mc
- source/Gallery.mc
- resources/strings/tennis.xml
- resources-heb/strings/tennis.xml
- tools/tennis-map.test.mjs

The untracked workout-app/node_modules symlink was not committed.
