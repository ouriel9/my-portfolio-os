# Report: watch-redesign-spec-review

I reviewed the watch spec as a product designer and as a Monkey C engineer, fixed 28 confirmed issues in spec.md, and appended them as §11 "Review changes". The repo is unchanged (git status is clean) and nothing was committed.

Text widths were measured with the simulator's stand-in font, the one the shots use. Widths at 416 and 390 px are scaled from 454. The spec's Hebrew strings pass the lint; the only failures are the old strings in the "Was" column, as expected.

Most serious: three of these would have broken the build or lied to the user.
- **START could never choose a menu row.** The spec had `onSelect` return true while a menu or confirm is open, which swallows KEY_ENTER. It now returns false, as TennisDelegate does. `WatchUi.KEY_ENTER` must also be added to `VERIFIED_API` in check.mjs; no source on main uses it yet.
- **The confirm on DONE did nothing against a double press.** START, START (the D38 rhythm) would save at once. START is now ignored for 500 ms after a confirm opens.
- **Two action lines lied about START.** "▶ ניסיון חוזר" on update-phone: on PHONE_OLD, START only redraws, so `Session.press` must send a hello there. And the first-run key map showed a note where the action line should be.

Changes:

**Geometry and foundations**
1. **Bezel glyphs (§2.1, §2.9).** ↶ and ▶| had no box size and their radius touched the ring at all three sizes (1 px gap at 454, overlap at 390).
   - They now have a box of D/20 and a separate radius for ring screens (188 / 171 / 158 px).
   - ≡, ↶ and ▶| are keep-out boxes. Rows stay centred, and any `placeX` nudge fails the box log.
2. **Status row (§2.1, §2.4, §2.10).** At 0.085 the sync-late ring came within 4.2 px of the ring at 390. Ring screens now use 0.095, which keeps at least 8 px.
3. **Text height (§2.3).** `Ui.inkH` is now measured from the real font height instead of a table scaled by D/454.
4. **Colour check (§2.5).** The check contradicted the design. It now runs at full resolution with 180 samples on the ring, with thresholds for each of GO, WORKING and REST.
5. **Load tokens (§2.7).**
   - A reps range is never sent; if one is added later it is written as ASCII "8-12".
   - תוספת / סיוע match the phone's `w`.
   - "+" and "-" in the number fonts are added to the device checks.
   - Chevron rule: for bodyweight the chevrons sit left of "חזרות", with a gap to the ≡.
6. **Widths (§2.13 and every §3 reference).** All recomputed as centred widths. Timed WORKING ring widths are measured; the old "lose 32 / 30 / 30" was short by up to 9 px.
7. **Action budget (§2.9).** "▶ התחלת הסט הבא" is 220 / 201 / 189 px against 197 / 175 / 157 and fit no size.
   - It becomes "▶ התחלת סט", the existing set string with the number left out (127 px at 390).
   - `StartNext` is removed, and the budget rule now uses measured numbers.
8. **Toasts and refusals (§2.11, §3.6.4, §3.7.4).**
   - The red "אין חיבור" top line now shows on every workout screen, not only REST.
   - One refusal table covers all cases: a time guard gives a nope and no toast; an undo still waiting keeps its toast; a full link queue shows "אין חיבור לטלפון".
   - The action line and arc are INK3 in all three cases.

**Screens**

9. **Connecting (§3.1).** The hedge about the hello path is removed; the path exists.
10. **Update phone (§3.3).** Covered above. Without the builder change, this screen gets no action line.
11. **Timed WORKING (§3.6.2).** Past the target, the ring stays full green and the clock keeps counting.
12. **New §3.6.5: set number unknown.**
    - The top line has no set token, and the action is "✓ סט בוצע".
    - The menu row is "ביטול סט".
13. **Sync-late mark (§3.9).** It also shows on the menu, the confirm and the key map while they cover a workout.
14. **DONE (§3.10).**
    - The check sat 1 px from the undo toast. It is now 0.10 D at y 0.265, at least 6 px clear.
    - On a v2 phone, LAP undoes: ↶ is shown and there is no toast.
15. **Stretch (§3.11).**
    - The top line uses "סט 1/2", never a bare "1/2"; an unsided one-set stretch shows "תרגיל 3/5".
    - Stretch GO: only the START arc is green, ↶ at BACK with no arc, ▶| at DOWN, UP does nothing in READY.
16. **v2 (§3.12).** New rows for REST before another exercise and for DONE (LAP undoes).

**Menus**

17. **Layout (§4.1).**
    - Every row is SMALL, as in tennis. Before, the rows jumped as the highlight moved.
    - One size per menu: if a label doesn't fit in SMALL, the whole menu is TINY. Only the stretch undo row needs this (359 px against 342 at 454).
    - The pill height leaves at least 5 px to the next row.
    - The bottom line follows tennis: "▶" plus the label, "✓ סיום ושמירה" in green, destructive rows red with no icon.
    - Exit during a workout: the bottom line used to hold the note "האימון ממשיך בטלפון". The note moves to the context line and the bottom line now says "יציאה".
18. **Items (§4.2, §4.3).**
    - DONE's first row is "חזרה"; "חזרה לאימון" read like "resume".
    - GO and the stretch countdown have no "סיום מנוחה". D38 §2.8.3 lists none there, but `MenuModel` today adds it for every REST.
    - The stretch undo row is "ביטול החזקה אחרונה", not the bare "ביטול".
19. **Menu keys (§4.4).**
    - No wrap. With wrap, one stray UP after an accidental hold landed on the red last row, and one START undid a set.
    - The release of the press that opened the menu does nothing.
    - Taps, touch holds and swipes do nothing while the menu is open.

**Confirm and key map**

20. **Confirm (§5).** The 500 ms guard (above). The spec now states where it differs from the tennis confirm: the "?" token and the cancel verb.
21. **Key map (§6).**
    - The first-run map keeps the screen's action line and START arc, and its note moves to the top line.
    - The map opened from the menu says "חזרה" on the bottom line.
    - "Every press acts at once" is 275 px and fits no row; it becomes "Presses act at once" (220 px).
    - The BACK verb, its note and the DOWN verb shared one band and the two verbs overlapped by 32 px in Hebrew. They now sit at 0.61 / 0.675 / 0.745, at least 5 px apart.

**Strings and builder notes**

22. **Strings (§7).** `KeysNote` changes in English; `UndoLastHold` is new; `StartNext` is removed.
23. **Delegate and session (§8.2).**
    - The `onSelect` and KEY_ENTER fix (above).
    - Taps, holds and swipes do nothing while modal.
    - BACK is handled while modal even in idle.
    - `Recorder.kcal()` becomes public.
    - The PHONE_OLD hello, the confirm guard and the menu clamp.
24. **MenuModel (§8.4).**
    - `items()` learns whether the rest count is over and whether it is auto pace.
    - Two labels for the "back" row, a new stretch undo id, and a clamped step.
    - New tests for each.
25. **Lint (§8.5).** Runs twice, with the number filled in and with it left out (as `fillSetNo` does). It also fails on a doubled space.
26. **Box log (§8.6).** A nudge fails it, the colour check runs at full resolution, and the key map is no longer exempt from "one action line".
27. **Open points (§9).** #7 is updated. New #9 to #12 need an owner decision:
    - the timed hero "45 שניות" on the watch against "0:45" on the phone;
    - the REST action in grey rather than green, on purpose;
    - aligning the tennis confirm with this one;
    - the stretch menu in TINY, against a shorter but ambiguous undo label.
28. **Checklist (§10).** Updated to match every item above.

Checked and left as they are: the weight × reps order, "סט 3/4" bidi, the action words against `ButtonMap.cmd`, the safe first menu row, fonts, arcs and per-frame allocation.

Files are in /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/watch-redesign:
- spec.md
- review/ (centred.py, glyph.py, menuw.py, kmw.py, lint.py)
