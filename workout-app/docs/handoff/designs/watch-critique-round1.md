# Watch screens: critique of round 1 (CI run 48655386643)

Source: scratchpad/watch-shots/round1/{he,en}/*.png (454 px, epix2pro51mm), labelled sheets sheet-he.png / sheet-en.png,
full-size details detail-1.png / detail-2.png. Hebrew is the owner's language; judge Hebrew first.
Hebrew glyphs in the simulator are a stand-in font (CI only); the native menus/confirms are drawn by the
simulator's English system (left-aligned, "Cancel/Confirm") and will be Hebrew on the watch — not our bug.

What already works: big timer digits, the red recording dot at 12, the ≡ sign at the UP button, the START arc
at 2 o'clock, the stretch hold ring (green / yellow switch / grey paused), long names fitted on two lines on GO
and WORKING (21, 22), the link-lost line in red (23), clean update screens (05, 06).

## P0 — wrong or misleading (fix first)

1. **START does different things for the same step, and it disagrees with the phone.** The START label says
   "התחלה" on the first GO (13) but "בוצע" on later GOs (18, 21, 29) and "בוצע" during REST (15–17, 20) —
   i.e. START during rest logs the next set in one tap, while the phone (3.0.1, D33) runs start set → set done
   → rest. The watch must follow the same cycle as the phone and the card, with the same words:
   REST/GO: "▶ התחלת סט N" → WORKING: "✓ סט N בוצע" → REST. The final press table comes from the sync design
   (scratchpad/sync/press-table.md); the screens must show exactly that action.
2. **Weight × reps is ambiguous and inconsistent.** The same set reads "8×80" on GO (13, 18) and in the REST
   next line, but "80×8" on WORKING (14) — the bidi algorithm reverses "80×8" inside Hebrew text. The v2
   screens show "80 8 × ק״ג" (07–09), garbled. Never rely on bidi for numbers: build the string so it renders
   the same in both languages (isolate the numeric run with LRI/PDI or LRM, or draw weight and reps as two
   separate draws), always with a unit: "80 ק״ג × 8" / "80 kg × 8", or two tokens "8 חזרות" and "80 ק״ג".
   Add a pure, JS-tested formatter in garmin/tools for this.
3. **The START label collides with content.** It sits on the title's baseline at 1–2 o'clock, so it reads as
   part of the title ("לחיצת חזה במוט סיום סט", 14) or glues to the timer ("1:22בוצע", 15), and its keep-out
   box squeezes the name onto two lines on one GO (13) but not another (18). Move the action label out of the
   content: one consistent primary-action line at the bottom centre (the most legible spot on a round face),
   coloured by action, e.g. "▶ התחלת סט 2" in green; the arc at 2 o'clock only marks which button. Keep content
   centred on the vertical axis on every screen.

## P1 — hierarchy, colour, density

4. **Yellow means everything.** Rest ring, START arc and label, overtime, last 10 s, "נרשם", update titles and
   "סיום ושמירה" are all the same yellow, so nothing stands out. Align with the phone's language:
   REST = sky blue (#7DD3F8, the phone's --color-rest), GO/WORKING/success = green, amber only for warnings
   (last 10 s, overtime, "update needed"), red for errors (link lost) and the rec dot, grey for secondary text.
   "נרשם" (19) is a success → green.
5. **REST is a wall of five small lines** (timer, HR, "סט 1 · נרשמו 8 ⇕", "הבא: …", exercise name at the very
   bottom in the smallest type). Order by what matters at rest: countdown (huge) → what's next (exercise +
   load, larger) → HR. The "logged 8 ⇕" line is secondary: show it small, or only for the first seconds after
   a log. The bottom of the circle is the narrowest place — don't put the most important or longest line there.
6. **Transitions to a new exercise are the weakest screen (20).** The next exercise's name is truncated at the
   bottom ("…חתירה ביד אחת עם משקולת") under a memo crammed on the rim. When the next set is a different
   exercise, promote it: "הבא" + the full name on up to two lines in a larger size, then load and the memo,
   and drop the same-exercise "logged" line to make room.
7. **GO (13, 18, 21, 29)**: "עכשיו" is a small green word; the name, set and load compete at similar sizes and
   the ⇕ glued to the numbers is unexplained. Make the GO screen read in one glance: set counter small on top,
   exercise name, then the load big, and the rep target with clear ▲▼ marks aligned to the UP/DOWN buttons on
   the left edge (that's what the arrows mean).
8. **The button hint (12) is a legend of mixed Latin/Hebrew equations** ("החזקת BACK = ביטול"), hard to read
   right-to-left, and it advertises two buttons for nearly the same thing (START = set done, LAP = end set /
   start). Replace with a visual map: a short Hebrew verb next to each physical button around the bezel
   (START at 2 o'clock, BACK at 4, UP at 9, DOWN at 8), shown once and on demand from the menu.
9. **Done (32, 33)**: good structure, but "START = סיום ושמירה" duplicates the "סיום" START label. Use the
   bottom action line ("✓ שמירה") and fill the space with what the watch recorded: average HR and kcal.

## P2 — polish

10. Connecting (01–03): add a quiet sign of life (animated dots or a slow ring) so it doesn't look frozen; the
    wordmark accent should use the new accent colour, not yellow.
11. Rest menu (25): "ביטול סט אחרון" is the first item — risky as the default selection. Put the safe, common
    action first ("סיום מנוחה"), destructive ones last.
12. Link lost (23): say what happens to presses ("נשמר בשעון · יסונכרן") once the sync design queues them,
    and show a small pending-sync mark while a press is unconfirmed.
13. Stretch (36–40) is the most finished set; only align its colours with the new system (switch-sides = sky
    blue like rest, amber only in the last seconds).
14. Same spacing rhythm everywhere: one top line (counter/state), one title, one hero (digits), one or two
    supporting lines, the action line. Nothing touches the rim; check the 42 mm (epix2pro42mm, 416 px?) too.

## New screens to design in the same language
- Tennis score mode (sets/games big, points "15–30" huge, server mark, HR small, elapsed; UP/DOWN/START/BACK
  mapping drawn on the bezel per item 8; undo always one press away; the action line shows what START does).
- Any pending-sync / reconnect state the sync design introduces.

## Acceptance for round 2
Re-shoot all steps (dispatch watch-shots.yml) and check: P0 items gone in both languages; one action line per
screen matching the press table; colour roles as in item 4; no text within ~8 px of the rim; long names never
truncated on GO/WORKING and on the transition REST; the same set reads the same on every screen.
