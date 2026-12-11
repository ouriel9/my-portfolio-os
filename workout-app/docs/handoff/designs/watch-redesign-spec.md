# Spotter watch: redesign spec for every non-tennis screen

Working document, 2026-12-11. Author: the watch designer, for the builder of `workout-app/garmin`.
Status: design complete, adversarially reviewed (§11). Nothing in the repo has changed. Metrics for 416 px and 390 px are estimates
(0.916x and 0.859x of the 454 px measurements) until the first 47 mm and 42 mm shots exist (§10.0).

Inputs: the critique `scratchpad/watch-shots/critique-round1.md`, the shots in `scratchpad/watch-shots/round-sync1/`
(nearly the same as `round-w2b`), the tennis design `scratchpad/tennis-watch/design.md` §2.1 to §2.6 and
`TennisView.mc` (branch `tennis-tw`), `docs/V3-WORKOUT-UX.md` §2.8 (D38), `docs/GARMIN.md`, `docs/V3-CONTRACTS.md`
§13 to §15, `scratchpad/sync/design.md`, the phone's `Load.tsx`, `Hero.tsx` and `Num.tsx`, and the watch sources
(`Ui.mc`, `MainView.mc`, `Session.mc`, `MenuModel.mc`, `ButtonMap.mc`, `Menus.mc`, `MainDelegate.mc`, `Txt.mc`,
`Recorder.mc`, `Link.mc`, `Sync.mc`, `Gallery.mc`, the string files).

How to read the numbers:

- D is the screen diameter: 454 (epix2pro51mm), 416 (47 mm), 390 (42 mm). cx = cy = D/2.
- A position is a fraction of D. y is from the top and x from the left. A y is the centre of a text line
  (`TEXT_JUSTIFY_VCENTER`).
- A width is the most text, in px, that a row may take at 454 / 416 / 390. It already keeps 12 px from the
  rim (the requirement is 8) and leaves out the menu sign's keep-out box. A row on a ring screen also keeps
  6 px from the ring's inner edge.
- he and en are the two builds. "Start side" means right in Hebrew and left in English. "End side" means
  left in Hebrew and right in English.

---

## 1. Critique of the current watch app, and where each fix lives

| # | What is wrong today (round-sync1 shots) | Sev | Fix | Spec |
|---|---|---|---|---|
| 1 | The START label (`Ui.startLabel` beside the key) means different things on the same step and collides with content: "בוצע" sticks to the name, "התחלה" sits beside the digits. | P0 | One bottom action line on every screen, naming what START does now, with a START arc in the same colour. Nothing else is written beside START. | §2.9 |
| 2 | Weight and reps are ambiguous: "8×80" vs "80×8", "10×22.5"; the v2 screens show "80 8 × ק״ג". | P0 | One canonical load, drawn as tokens. Hebrew reads "80 ק״ג × 8" with the weight on the right, as the phone does. | §2.7 |
| 3 | Yellow is used for everything (labels, NOW, chevrons, PR, bars). | P1 | Colour roles: green = go/done, sky = rest/paused, amber = warning only, red = error/destructive. | §2.2 |
| 4 | REST is a wall of six lines at similar weight. | P1 | REST has one hero (the countdown) and a three-line support block: logged, next caption, next load. | §3.7 |
| 5 | The transition to the next exercise truncates the name, and the "…" lands on the wrong side. | P1 | Its own layout with the name on two lines. The ellipsis is a drawn token on the end side. | §2.8, §3.8 |
| 6 | GO breaks the name early to make room for the START label. The load is not the hero. | P1 | GO hero = the load in number fonts. "עכשיו" in green in the top line. | §3.5 |
| 7 | The key hint mixes Latin key names with Hebrew, so it reads backwards. | P1 | A drawn key map: verbs beside each key, no key names in text. | §6 |
| 8 | DONE: "START = …" and the garbled "BACK ביטול: החזקת". No HR, no kcal. | P1 | DONE tiles: sets, time, average HR, kcal. Action "✓ סיום ושמירה". The undo hint becomes a toast. | §3.10 |
| 9 | The confirms are the system Cancel/Confirm, in English in the Hebrew build; "?לצאת" has the mark on the wrong side. | P1 | A custom confirm screen like the tennis confirm. The "?" is a token. | §5 |
| 10 | Menu2 rows are left-aligned and the bottom item is cut at the rim. Exit sits near the top. | P1 | A custom drawn menu: centred rows, a safe first item, destructive last and red. | §4 |
| 11 | Connecting is static, with a yellow bar. | P2 | Animated dots; after 10 s a hint and "▶ ניסיון חוזר". | §3.1 |
| 12 | A link lost and a press waiting for the phone look the same as a normal state. | P2 | A red "אין חיבור" top line, the amber sync-late ring, the "נשמר בשעון" toast. | §2.10, §2.11 |
| 13 | The degraded REST after a done shows "--" as text. | P2 | Drawn bars and an ellipsis token, and a top toast "✓ סט 3 בוצע". | §3.7.6 |
| 14 | The undo toast's dots land on the wrong side. | P2 | Dots are a drawn token on the end side. | §2.11 |
| 15 | Stretch is mostly good. Its colours do not follow the roles. | P2 | Hold green, switch and prepare sky, paused grey. | §3.11 |
| 16 | No spacing rhythm; gaps differ by screen. | P2 | Fixed zones and gaps. | §2.4 |
| 17 | 47 mm and 42 mm were never checked. | P2 | Widths for all three sizes, ladders chosen by measurement, shots on all three. | §2.13, §10 |

---

## 2. Foundations

### 2.1 Geometry

| Constant | Rule | 454 | 416 | 390 |
|---|---|---|---|---|
| cx = cy | D/2 | 227 | 208 | 195 |
| Text radius, no ring | cy − 12 | 215 | 196 | 183 |
| Ring pen | D/42 (integer) | 10 | 9 | 9 |
| Ring centre radius | cy − 12 − pen/2 | 210 | 192 | 179 |
| Text radius, ring | cy − 12 − pen − 6 | 199 | 181 | 168 |
| Key arc pen | max(4, D/70) | 6 | 5 | 5 |
| Key arc radius | cy − pen/2 − 2 | 222 | 204 | 191 |
| Key arc span | key angle ± 8° | | | |
| ≡ width | max(18, D/20) | 22 | 20 | 19 |
| ≡ line step | max(8, D/50) | 9 | 8 | 8 |
| ≡ inset, no ring | D/28 | 16 | 14 | 13 |
| ≡ inset, ring | D/40 + 12 + pen | 33 | 31 | 30 |
| ≡ box y | cy ± (step + 2) | 216..238 | 198..218 | 185..205 |
| Verb radius (key map, confirm) | cy − 64·D/454 | 163 | 149 | 140 |
| Bezel glyph box g (↶ at BACK, ▶\| at DOWN) | D/20 | 22 | 20 | 19 |
| Bezel glyph centre radius, no ring | cy − 34·D/454 | 193 | 177 | 166 |
| Bezel glyph centre radius, ring | cy − 12 − pen − 6 − g/2 | 188 | 171 | 158 |
| Status row y, no ring / ring | 0.085 D / 0.095 D | 39 / 43 | 35 / 40 | 33 / 37 |
| Token gap | D/50 | 9 | 8 | 7 |
| Icon gap in a line | D/45 | 10 | 9 | 8 |
| PAD (glyph box padding) | 6 | 6 | 6 | 6 |

Key angles, counter-clockwise from 3 o'clock, on the left wrist: START 30°, BACK 330°, UP 180°, DOWN 210°,
LIGHT 150° (system key, never drawn). Use one `Ui.keyAngle(key)`; if a wrist setting arrives later it maps
keys the way `TennisMap.logical` does.

Every element is placed with `Ui.room` / `Ui.span` / `Ui.placeX`, which already remove the rim and the
keep-out boxes. The widths in this spec are design targets; the runtime measures.

Keep-out boxes (`Ui.setKeepOut`): the ≡ at UP on every screen that draws it, and the bezel glyphs ↶ (BACK) and
▶| (DOWN) on the screens that draw them (v2 and auto pace, §2.9). Every text row is centred on cx. A row that
crosses a keep-out box gets the centred width, 2 × min(circle half-width, distance from cx to the box − PAD),
so the content stays on the vertical axis; `Ui.placeX` nudging a row sideways is a fallback that the box log
(§8.6) reports as a failure.

### 2.2 Colour tokens (shared with tennis)

| Token | Value | Role | Used for |
|---|---|---|---|
| `BG` | 0x000000 | background | every screen |
| `INK` | 0xF0EEEA | primary text | names, heroes, countdown digits, selected menu row |
| `INK2` | 0xB4B0AC | secondary text | top-line info, units, memo, REST action line, ≡ |
| `INK3` | 0x8A8480 | tertiary, guarded | captions, late time, ×, a guarded (dimmed) action, Cancel verb |
| `DIM` | 0x45403C | not choosable | unlit connecting dots, a grey paused ring. Promote from TennisView to `Ui.DIM`. |
| `TRACK` | 0x2E2A27 | ring track, pill | ring track, menu pill, degraded ring |
| `GO` | 0x4CC779 | go, done, success | "עכשיו", WORKING clock, timed-set ring, stretch hold ring, checks, the go/done/finish/resume action lines and arcs, PR token "שיא", "✓ בוטל" |
| `SKY` | 0x7DD3F8 | rest, paused | REST ring and "מנוחה", stretch switch and prepare rings, "מושהה". New `Ui.SKY`; `TennisRun.SKY` becomes an alias. |
| `WARN` | = `Ui.ACCENT` 0xF6D236 | warning only | last 10 s of a rest, v2 overtime, "נדרש עדכון", the undo, override and not-now toasts, the sync-late ring, the last 5 s of a stretch switch |
| `DANGER` | 0xF45249 | error, destructive | "אין חיבור", the rec dot, destructive menu rows |

Rules:

- Amber never marks normal content. Today's ACCENT uses for labels, chevrons, NOW, PR and bars all go.
- The heart icon takes its line's colour (as in tennis).
- The START arc is always the colour of the action line.
- Text colour comes from a role, never from a literal, so the builder can grep for stray `ACCENT`.

### 2.3 Type scale

System fonts only: `FONT_XTINY`, `FONT_TINY`, `FONT_SMALL`, `FONT_MEDIUM`, `FONT_LARGE`, `FONT_NUMBER_MILD`,
`FONT_NUMBER_MEDIUM`, `FONT_NUMBER_HOT`, `FONT_NUMBER_THAI_HOT`. No vector fonts, no `getVectorFont`, no
custom font resources.

Four roles. A screen uses at most four distinct fonts.

| Role | First choice | Ladder (step down while it does not fit) | Used by |
|---|---|---|---|
| Hero | a number font | THAI_HOT → HOT → NUMBER_MEDIUM → NUMBER_MILD → SMALL | countdown, set clock, load |
| Title | MEDIUM | MEDIUM → SMALL (two lines) → TINY (two lines) | names, DONE and confirm titles |
| Body | SMALL | SMALL → TINY | next load, target, menu row, idle message |
| Caption | TINY | TINY → XTINY | top line, action line, logged row, captions, notes |

The ladder is chosen by measuring (`dc.getTextWidthInPixels` against the row's room), never by device id.
So the 47 mm and 42 mm fallbacks happen on their own. §2.13 lists the expected outcome for the hardest strings.

Measured at 454 (simulator, stand-in Hebrew font); 416 and 390 are estimated:

| Font | Line height 454 / 416 / 390 | Ink height used for gaps (454) | Hebrew px per char (454, spaces included) |
|---|---|---|---|
| XTINY | 33 / 30 / 28 | 20 | 10.5 |
| TINY | 45 / 41 / 39 | 26 | 13.5 |
| SMALL | 51 / 47 / 44 | 30 | 15.5 |
| MEDIUM | 59 / 54 / 51 | 36 | 19.5 |
| LARGE | 65 / 60 / 56 | 40 | 22 |
| NUMBER_MILD | digits 48 / 44 / 41 | 48 | — |
| NUMBER_MEDIUM | digits 59 / 54 / 51 | 59 | — |
| NUMBER_HOT | digits 80 / 73 / 69 | 80 | — |
| NUMBER_THAI_HOT | digits 91 / 83 / 78 | 91 | — |

Latin (RobotoCondensed) runs at about 0.55 to 0.6 of the Hebrew width per character. Number fonts carry
digits, ":", ".", "+", "-" and "/" only; never pass letters to them.

`Ui.inkH(font)` returns the ink height measured on the running device: `dc.getFontHeight(font) × k`, with k
taken from the 454 measurement above (XTINY 0.61, TINY 0.58, SMALL 0.59, MEDIUM 0.61, LARGE 0.62; number fonts
0.72, the ratio `Ui.band` already uses). It is never a table scaled by D/454, so the 47 mm and 42 mm gaps follow
the real fonts. It is used for gaps and for the box log (§8.6), never for placement.

### 2.4 Spacing rhythm

Zones, as y fractions of D:

| Zone | y | What sits there |
|---|---|---|
| Status | 0.085 (0.095 on a ring screen) | rec dot, sync-late ring, nothing else |
| Top line | 0.165 (0.175 on a ring screen) | one context line, TINY |
| Title | 0.31 one line; 0.254 + 0.366 for two lines | exercise name |
| Hero | 0.42 to 0.65 | the one big thing |
| Support | 0.66 to 0.78 | one or two short lines |
| Action | 0.83 | the one action line, TINY |

Gaps:

- At least 6 px between the ink boxes of two elements at 454 (5 at 416, 4 at 390). Line boxes may overlap
  by up to 6 px because each line box carries about 20% leading.
- At least 12 px from the rim (the acceptance limit is 8), and 6 px from a ring's inner edge.
- Tokens in a row are D/50 apart. A number and its own unit are 0.3 × inkH(unit) apart. The "×" has
  0.25 × inkH(hero) on each side.
- Two-line titles: line B is 0.112 D below line A (0.254 → 0.366).

### 2.5 Hierarchy: GO vs WORKING vs REST from 1 m in 0.3 s

Each of the three states has one cue that the others never have. Shape before colour, colour before text.

| State | First read (shape + colour) | Second read | Never present |
|---|---|---|---|
| REST | a full sky ring around the screen, draining clockwise; big white countdown in the upper half | amber digits in the last 10 s | green big element |
| GO | no ring; green action line at the bottom, green START (2 o'clock) and BACK (4 o'clock) arcs; white load hero "80 ק״ג × 8" mid-screen; green "עכשיו" at the top | the set number | a ring, a clock |
| WORKING | no ring; a big green clock in the middle (THAI_HOT) | the target in INK2 below | a ring (except a timed set: green progress ring, never sky) |
| DONE | a big green check at the top | tiles | ring |
| Stretch hold / switch / paused | green ring / sky ring / grey ring | countdown | — |

Machine check (§8.6), at full resolution (a 32 × 32 downscale blurs a 10 px ring into the background):
sample 180 points on the ring's centre circle (radius from §2.1; the key arcs sit outside it and are not
sampled) and classify each pixel by its nearest colour token (ΔE < 12); measure the centre disc r < 0.35·R.

- REST, the transition, the degraded REST, v2 REST and overtime: at least 90% of ring samples are SKY or TRACK
  (a draining ring is mostly TRACK late in the rest, and the degraded and overtime rests are TRACK only); at
  least one SKY sample unless the shot is degraded or overtime; centre-disc green under 3% (a PR token).
- GO: at most 5% of ring samples are SKY, TRACK or GO (no ring); green pixels present in the action band
  y ∈ [0.80, 0.86]; centre-disc green under 1% (the hero is white). Green elsewhere ("עכשיו" at 0.165, the START
  arc at 2 o'clock) is expected and not counted against GO.
- WORKING: no ring (reps) or at least 90% of ring samples GO or TRACK (timed, never SKY); centre-disc green at
  least 8%.

### 2.6 Bidi and tokens

The simulator (and, until proven otherwise, the device) lays each `drawText` out as a left-to-right
paragraph. Hebrew is therefore drawn as tokens placed by x, never as one mixed string.

Rules for a Hebrew string that is drawn with one `drawText`:

1. It does not start with a digit or a sign ("3 סטים" shows as "סטים 3").
2. It does not end with a neutral: "?", "…", ":", ".", "!", ")" or a space ("?לצאת").
3. It contains no maqaf (U+05BE); the font lacks it. Use a space.
4. It contains no Latin words. The app name in Hebrew text is "ספוטר". Key names (START, BACK) never
   appear in text: keys are shown by drawn arcs and verbs beside them.
5. Digits are safe in the middle or at the end after Hebrew: "סט 3/4", "סט 3 בוצע", "עברו 0:42",
   "עוד 10 שניות". A middle "·" or ":" between Hebrew words is safe: "הבא · סט 3/4", "החזקה: תפריט".
6. Format strings (`#`) are checked after substituting a sample number.

A token is one `drawText` call. Allowed tokens:

- a pure number run (digits with ".", ":", "/", a leading "+" or "-"), drawn left to right in any build;
- a text that starts and ends with a letter (Hebrew or Latin), with digits only as rule 5 allows;
- a drawn icon (§2.12), including the ellipsis and the question mark of a confirm title.

`Ui.flow(dc, y, row, font, rtl, maxW)` lays a cached row of tokens out in reading order (right to left in
Hebrew), centres it in the row's room and draws each token with `TEXT_JUSTIFY_LEFT | VCENTER`. It is the
tennis `flow` moved into `Ui`, extended with a colour and a font class per token.

User text (exercise names, memos) is one token, but it is split once, when it arrives, into a leading number
run, a middle and a trailing neutral run; each part is its own token so a name like "3 נקודות" or a memo
ending in "." still reads right. The split is part of `LoadTok` (§8.3).

### 2.7 Load tokens: weight × reps

Canonical order, the same everywhere the load appears (GO hero, WORKING target, REST next load, transition
detail, v2 READY) and the same as the phone's `Load.tsx` and `Hero.tsx`:

    reading order: [prefix word] [weight number] [unit words] × [reps number] [reps unit, only with no weight]

| Case | he, reading order (drawn right to left) | en | Tokens, reading order |
|---|---|---|---|
| Barbell | 80 ק״ג × 8 | 80 kg × 8 | `80` `ק״ג` `×` `8` |
| Per hand | 22.5 ק״ג לכל יד × 10 | 22.5 kg/hand × 10 | `22.5` `ק״ג לכל יד` `×` `10` |
| Added | תוספת 5 ק״ג × 8 | +5 kg × 8 | he: `תוספת` `5` `ק״ג` `×` `8`; en: `+5` `kg` `×` `8` |
| Assisted | סיוע 10 ק״ג × 8 | -10 kg × 8 | he: `סיוע` `10` `ק״ג` `×` `8`; en: `-10` `kg` `×` `8` |
| Bodyweight | 8 חזרות | 8 reps | `8` `חזרות` |
| Timed | 45 שניות | 45 sec | `45` `שניות` |
| Weighted and timed | 10 ק״ג × 45 שניות | 10 kg × 45 sec | `10` `ק״ג` `×` `45` `שניות` |
| Reps range | not sent | not sent | The protocol has no range (`r` is a number, V3-CONTRACTS §13.1). If one is ever added it is one number token with an ASCII hyphen-minus, "8-12": the number fonts lack "–" (tennis lesson, design.md §2.3) |

The Hebrew prefix words "תוספת" and "סיוע" are what the phone sends in `w` (`sessionPlan.weightLabel`, rule B3 of
V3-WORKOUT-UX §4.19: no signed number in Hebrew), so the watch matches the phone's watch payload; English keeps
the sign.

In Hebrew the weight is on the right, the reps on the left, and each unit sits to the left of its number.
The English U+2212 minus is mapped to ASCII "-" (the number fonts lack U+2212). The simulator's number font
is a full stand-in, so it cannot show a missing "+" or "-" on the device: device check §10.18. Gershayim U+05F4 in
"ק״ג" is kept; if the device font lacks it, `LoadTok` maps it to ASCII `"` (acceptance item §10.0).

Drawing:

- Number tokens use the hero or body font of the row. Unit and prefix tokens use the unit font (GO: TINY
  INK2; elsewhere the row's own font and colour). A unit's bottom aligns with its number's bottom:
  `yUnit = y + inkH(num)/2 − inkH(unit)/2`.
- "×" is two crossed lines, never a glyph: size 0.32 × inkH(num), pen max(2, D/150), INK3, centred on y.
- Editable reps get a chevron pair (▲ above ▼, drawn with `Ui.chevron`) as the last token of the row, on the
  row's end side: left in Hebrew (towards UP and DOWN), right in English. With a weight the reps number is the
  last number, so the pair sits right beside it ("▲▼8 × ק״ג 80" as drawn). Bodyweight "8 חזרות" has the
  number first in reading order, so the pair sits left of "חזרות", never between 8 and its unit. Size
  a = inkH(num)/6, b = inkH(num)/10, gap 0.15 × inkH(num) from the token before it. INK2, INK while an edit is
  under way (3 s after the last UP/DOWN). The pair keeps at least D/25 from the ≡ box; a row that would come
  closer steps down its ladder.
- Width per row: §2.13. Ladders per row: §3.

### 2.8 Long names

Exercise names on GO, WORKING, the transition and stretch are never cut. The ladder:

1. One line, MEDIUM, at the title y.
2. Two lines, SMALL, at title y ∓ 0.056 D. The break is chosen by `Ui.breakAt`: among word breaks where
   line A fits its width and line B fits its width, take the one with the smallest max(fill A, fill B).
   Line A is the upper, narrower line.
3. Two lines, TINY, same rule.
4. Only if 3 fails: line B is cut by `Ui.fit` (which now returns the cut text and a flag, and no longer appends
   "…"), and the caller draws the ellipsis token on the end side of line B. This is logged as a failure by
   the box log.

The gallery name "חתירה ביד אחת עם משקולת יד על ספסל משופע" (41 chars) and "Single-arm dumbbell row on an
incline bench" must reach step 2 at 454 and 416 and at worst step 3 at 390, never step 4. Expected widths:
SMALL ≈ 635 px total at 454 against 324 + 384 room; TINY ≈ 476 px at 390 against 272 + 325.

Other text that may be cut (memo, the stretch "after" line, the menu context line) uses step 4 directly
after its own font ladder.

### 2.9 The bottom action line, key arcs, bezel marks and the menu sign

- Exactly one action line per screen, at y 0.83, TINY → XTINY, centred, never cut. It names what START does
  now. Icon first in reading order (right of the text in Hebrew), icon width 0.4 × font height, gap D/45.
- The START arc (key angle ± 8°) is drawn in the action line's colour. A guarded action (§3.6.4) draws both in
  INK3.
- In v3 manual pace LAP (BACK) does the same as START, so the BACK arc takes the action colour too.
- v2 and auto pace: BACK undoes. An undo glyph ↶ in INK3 sits inside the bezel at BACK, box g = D/20, centre
  radius cy − 34·D/454 (193 / 177 / 166) without a ring. On a ring screen that radius would touch the ring
  (1 px gap at 454, overlap at 390), so there it is cy − 12 − pen − 6 − g/2 (188 / 171 / 158).
- Stretch (auto pace): a skip glyph ▶| in INK3 at DOWN, same box and radii.
- Both glyphs are keep-out boxes (§2.1). They sit at y ≈ 0.71, so on the screens that draw them the rows at
  0.66 to 0.76 get the centred widths of §2.13 (GO detail, WORKING target, stretch after line, v2 next load).
- The menu sign ≡ (three lines, `Ui.menuSign`) sits at UP, INK2, on every screen except the menu, the confirm
  and the key map. Inset 16/14/13 px without a ring, 33/31/30 with a ring. On DONE it flashes WARN for 2 s
  after LAP (§3.10).
- Action strings must fit XTINY on the 390 px ring screens (157 px, icon included). Measured with the stand-in
  font (`review/menuw.py`): about 11 Hebrew or 14 Latin characters after the icon. "התחלת סט 13" is 156 px and
  "Start next set" 153 px; the earlier rule (14 Hebrew, 26 Latin) let "התחלת הסט הבא" (189 px) through.

### 2.10 Status row: rec dot and sync-late ring

- Recording: a filled DANGER dot, radius D/64 + 1, at (cx, 0.085 D); at (cx, 0.095 D) on a ring screen. At
  0.085 the sync ring came within 4.2 px (390) and 6.0 px (416) of the ring's inner edge; at 0.095 both marks
  keep at least 8 px from the ring and at least 11 px from the ring top line at 0.175.
- Sync-late: a hollow WARN ring, radius D/64 + 1, pen 2, at (cx + D/24, status y) while recording, at cx when
  not. Shown when a press is not yet acknowledged after 5 s:
  - v4 sync: `Sync.age(p, now) > 5000` for the oldest cycle entry (`syncLate(now)`);
  - legacy link: the oldest queued command is older than 5 s (Link already retries for up to 30 s).
- Neither is mirrored by language; they are symbols.

### 2.11 Toasts

A toast replaces the top line for its time and then the top line comes back. It never moves other content.

Link lost, on every workout screen (GO, WORKING, REST, the transition, DONE, stretch, v2), not only REST: the
top line becomes "אין חיבור" / "No phone" in DANGER while `linkLost`, as `MainView.topLine` does today; a toast
still wins for its time. On GO the green "עכשיו" goes with it; the green action line and arcs still mark GO.

A refused press, by cause (one rule for §3.5 to §3.12):

| Cause | Haptic | Toast | Action line and START arc |
|---|---|---|---|
| Done guard (WORKING < 3 s) or start guard (2 s after a log) | nope | none | INK3 while the guard holds |
| Undo waiting for the phone | nope | the undo toast stays ("מבטל" + dots) | INK3 |
| Link holds only presses (`!_link.hasRoom()`) | nope | "אין חיבור לטלפון" / "Phone not connected" (`NoPhone`, as today) | INK3 |

| Toast | he | en | Colour | Time |
|---|---|---|---|---|
| Undo waiting | מבטל + animated dots token | Undoing + dots | WARN | until the answer, max 10 s (`UNDO_WAIT_MS`) |
| Undo done | ✓ בוטל | ✓ Undone | GO | 1.5 s |
| Undo refused | לא בוטל | Not undone | WARN | 1.5 s |
| Refused now | לא עכשיו | Not now | WARN | 1.5 s |
| Phone says | בטלפון: מנוחה (PhoneFmt with the phase word) | Phone: rest | WARN | 1.5 s |
| Set done, degraded | ✓ סט 3 בוצע | ✓ Set 3 done | GO | 2 s (`DONE_TOAST_MS`) |
| No link (short) | אין חיבור | No phone | DANGER | 1.5 s, or steady while the link is lost |
| Kept offline | נשמר בשעון | Kept on the watch | WARN | 1.5 s, v4 press accepted while the link is lost |
| Undo hint (DONE) | ביטול סט: בתפריט | Undo a set: in the menu | WARN | 2 s |
| Reps edit (transition) | חזרות 9 | Reps 9 | INK | 1.5 s after the last UP/DOWN |

The dots token: three filled circles, radius max(2, inkH(TINY)/9), step 3r, on the end side of the text,
bottom-aligned to the text ink. Animated: 1, 2, 3 dots lit (INK colour of the toast), 500 ms per step.

### 2.12 Drawn icons (no bitmaps)

| Icon | Drawing | Where |
|---|---|---|
| play ▶ | `playIcon` (vertical lines), w = 0.4 × font h | action lines |
| check ✓ | `checkIcon`, pen w/5 (≥ 3) | action lines, DONE (w = 0.12 D), toasts |
| pause Ⅱ | two filled rectangles, each w/3 wide, gap w/3 | stretch action line |
| skip ▶\| | playIcon + one bar | stretch, at DOWN |
| undo ↶ | `undoGlyph` | v2 and auto pace, at BACK |
| chevrons ▲▼ | `Ui.chevron` (two lines each) | editable reps, key map |
| × | two lines | load rows |
| heart | `Ui.heart` in the line colour | HR tokens |
| ≡ | `Ui.menuSign` | at UP |
| ellipsis | three dots | cut text, waiting states |
| question mark | the "?" character as its own token in the title font | confirm titles |
| rec dot, sync ring | filled / hollow circle | status row |
| connecting dots | three circles, radius max(3, D/90), step 4r | connecting |
| ring | `drawRing` (tennis): track, then the arc clockwise from 12 o'clock | REST, timed WORKING, stretch |
| "- -" | two bars, each 0.5 × inkH(HOT) wide and pen max(4, D/60) thick, gap 0.3 × inkH | unknown countdown |

Glyphs never mirror with the language.

### 2.13 Maximum text widths (px), by row

Computed with `tools/room2.py` (scratchpad): rim 12 px, ring 6 px, the ≡ keep-out removed. Review fix: rows that
cross the ≡ band are centred on cx (§2.1), so their width is the centred one, recomputed with
`review/centred.py`; the old asymmetric figures would have pushed those rows 10 to 20 px off the axis.

| Row | y | Font | 454 | 416 | 390 |
|---|---|---|---|---|---|
| Top line, no ring | 0.165 | TINY | 247 | 223 | 205 |
| Top line, ring | 0.175 | TINY | 204 | 182 | 163 |
| Title, one line | 0.31 | MEDIUM | 355 | 322 | 299 |
| Title, two lines, A | 0.254 | SMALL | 324 | 294 | 272 |
| Title, two lines, B | 0.366 | SMALL | 384 | 349 | 325 |
| GO hero | 0.53 | NMED | 366 | 336 | 314 |
| GO detail | 0.69 | TINY | 362 | 329 | 305 (v2 READY and stretch GO, beside ↶ / ▶\|: 300 / 274 / 256) |
| WORKING clock | 0.54 | THAI | 366 | 336 | 314 |
| WORKING target | 0.725 | SMALL | 339 | 307 | 285 (v2, beside ↶: 300 / 274 / 256) |
| REST countdown | 0.335 | HOT | 312 | 282 | 259 |
| REST logged | 0.475 | TINY | 332 | 302 | 280 |
| REST next caption | 0.575 | TINY | 371 | 336 | 311 |
| REST next load | 0.67 | SMALL | 333 | 301 | 277 (v2, beside ↶: 291 / 264 / 243) |
| Transition countdown | 0.30 | NMED | 305 | 275 | 252 |
| Transition caption | 0.42 | TINY | 370 | 335 | 310 |
| Transition name, one line | 0.56 | MEDIUM | 332 | 302 | 280 |
| Transition name, A | 0.504 | SMALL | 332 | 302 | 280 |
| Transition name, B | 0.616 | SMALL | 356 | 323 | 298 |
| Transition detail | 0.725 | TINY | 302 | 273 | 251 (v2, beside ↶: 291 / 264 / 243) |
| Stretch name, one line | 0.53 | MEDIUM | 332 | 302 | 280 |
| Stretch name, A | 0.474 | SMALL | 332 | 302 | 280 |
| Stretch name, B | 0.586 | SMALL | 366 | 332 | 307 |
| Stretch after line | 0.69 | TINY | 291 | 264 | 243 (between ▶\| and ↶) |
| Action, no ring | 0.83 | TINY | 252 | 228 | 210 |
| Action, ring | 0.83 | TINY | 197 | 175 | 157 |
| DONE title | 0.38 | MEDIUM | 387 | 351 | 327 |
| DONE tile numbers | 0.49 / 0.655 | SMALL | 150 per tile | 137 | 128 |
| DONE tile captions | 0.57 / 0.735 | TINY | 150 per tile | 137 | 128 |
| Menu row | 0.27 | SMALL | 335 | 304 | 282 |
| Menu row | 0.45 | SMALL | 387 | 353 | 329 |
| Menu row | 0.72 | SMALL | 342 | 310 | 288 |
| Confirm title, A | 0.364 | MEDIUM | 381 | 346 | 321 |
| Confirm title, B | 0.476 | MEDIUM | 388 | 355 | 331 |
| Confirm sub | 0.585 | TINY | 402 | 365 | 340 |
| Idle wordmark | 0.33 | LARGE | 363 | 329 | 306 |
| Idle message (also connecting status, update message) | 0.555 | SMALL | 366 | 336 | 314 |
| Idle hint | 0.705 | TINY | 354 | 321 | 299 |
| Key map, START / BACK verbs | 0.30 / 0.61 | TINY | 227 | 208 | 195 |
| Key map, UP / DOWN verbs | 0.50 / 0.745 | TINY | 209 | 191 | 179 |
| Key map top line (first-run note) | 0.165 | XTINY | 247 | 223 | 205 |

Timed WORKING draws a ring, measured (the old "lose 32 / 30 / 30 px" was short by up to 9 px): title one line
317 / 286 / 263, title A 282 / 254 / 233, title B 349 / 316 / 292, clock 332 / 302 / 280, target 299 / 269 / 247.
The 41-char name therefore reaches TINY two lines at 390 on a timed set (allowed, §2.8 step 3).

Expected ladder outcomes for the hardest content (estimates; the shots decide):

| Content | 454 | 416 | 390 |
|---|---|---|---|
| 41-char name, GO/WORKING | SMALL, two lines | SMALL, two lines | SMALL or TINY, two lines |
| GO hero "22.5 ק״ג לכל יד × 10" (≈ 321 px at NMED + TINY) | NMED + TINY (321 of 366) | NMED + TINY | NMED + TINY (≈ 276 of 314) |
| Action "▶ התחלת סט" on the degraded REST (ring) | TINY (188 of 197) | XTINY (135 of 175) | XTINY (127 of 157) |
| Stretch top "ימין · סט 1/2 · ♥ 96" (ring) | XTINY | XTINY | XTINY, else the HR group drops |
| Menu row "יציאה מהאפליקציה" (329 px in SMALL at 454) | SMALL | SMALL | SMALL |
| Menu row "ביטול החזקה אחרונה", 6th of 6 at 0.72 (359 px in SMALL) | TINY, whole menu | TINY, whole menu | TINY, whole menu |
| Confirm "לסיים ולשמור את האימון ?" | MEDIUM, two lines | MEDIUM, two lines | MEDIUM, two lines |
| DONE caption "דופק ממוצע" | TINY | TINY | TINY (≈ 116 of 128) |

### 2.14 Allocation and redraw

- Nothing new is allocated per frame beyond today's clock strings. Token rows (text, kind, colour, font class)
  are built by Session when the state, the language or a value changes, into fixed arrays sized for the
  longest row (8 tokens), and only read by the view.
- `Ui.at` writes into one preallocated two-element array instead of returning a new one.
- Widths are measured per frame with `getTextWidthInPixels`, which does not allocate.
- Redraw: once a second as today. Connecting and the undo toast animate at 500 ms only while shown. The
  bpm marks the frame dirty in WORKING and DONE as well as REST (today only REST: `_shownBpm`).
- DONE's average HR and kcal are read once a second on the tick, not in `onUpdate`.

---

## 3. Screens

Each screen lists: purpose; elements (y, x, font ladder, colour, width at 454/416/390, content he / en);
the action line; the ≡; keys; notes. Keys follow D38 (V3-WORKOUT-UX §2.8) unless a screen says otherwise.

### 3.1 Connecting, connecting hint, no phone

Purpose: show the watch is alive and looking for the phone.

| Element | y | x | Font | Colour | Width | he / en |
|---|---|---|---|---|---|---|
| Wordmark | 0.33 | 0.50 | LARGE | INK | 363 / 329 / 306 | Spotter / Spotter (a Latin-only token, drawn alone) |
| Brand bar | 0.405 | 0.50, width 0.12 D | bar, height max(3, D/150) | GO | — | — |
| Status | 0.54 | 0.50 | SMALL → TINY | INK2 | 366 / 336 / 314 | מתחבר לטלפון / Connecting to the phone |
| Dots | 0.63 | 0.50 | 3 circles, r max(3, D/90), step 4r | lit INK2, others DIM | — | 500 ms per step |
| Hint (after 10 s, `waitedLong`) | 0.705 | 0.50 | TINY → XTINY | INK3 | 354 / 321 / 299 | צריך לפתוח את ספוטר בטלפון / Open Spotter on the phone |

- Action line: none for the first 10 s. After 10 s: "▶ ניסיון חוזר" / "▶ Try again", INK2, START arc INK2.
  START re-sends the hello: the path exists, `Session.press` sends `hello(now)` for START whenever
  `!isActive()` and `proto == Proto.OK`, which holds while connecting. (Before 10 s START also sends it; the
  line is left out only to keep the first seconds calm.)
- No phone (link failed): the status line becomes "אין חיבור לטלפון" / "Phone not connected" in DANGER, the
  dots stop, the hint and the action line show at once.
- ≡: INK2 at UP. The idle menu works here (§4).
- Fonts on screen: LARGE, SMALL, TINY (3).

### 3.2 Idle

Purpose: connected, no workout; say where to start one.

| Element | y | Font | Colour | Width | he / en |
|---|---|---|---|---|---|
| Wordmark + bar | 0.33 / 0.405 | LARGE | INK / GO | 363 / 329 / 306 | Spotter |
| Message | 0.555, two lines at 0.50 / 0.61 if needed | SMALL → TINY | INK2 | 366 / 336 / 314 | אפשר להתחיל אימון בטלפון / Start a workout on the phone |

- Action line: none until tennis T-W2b lands; then the tennis hook "▶ טניס" / "▶ Tennis", GO, owned by the
  tennis spec.
- ≡: INK2 at UP. Keys: hold UP or hold BACK opens the idle menu. A short BACK exits the app as today (system
  behaviour); with the menu open, BACK closes the menu and never exits (§4.4).

### 3.3 Update watch, update phone

Purpose: the protocol versions do not match; say which side to update.

| Element | y | Font | Colour | Width | he / en |
|---|---|---|---|---|---|
| Title | 0.36 | MEDIUM | WARN | 380 at 454 | נדרש עדכון / Update needed |
| Message | 0.474 / 0.586 (two lines) or 0.53 | SMALL → TINY | INK2 | 366 / 336 / 314 (centred, ≡ band) | צריך לעדכן את האפליקציה בשעון / Update the watch app; צריך לעדכן את האפליקציה בטלפון / Update the app on the phone |

- Action line: update phone: "▶ ניסיון חוזר" / "▶ Try again", INK2 (START re-sends the hello). Today this
  would lie: `Session.press` sends the hello only when `proto == Proto.OK`, so on PHONE_OLD START only redraws.
  Builder change: when `proto == Proto.PHONE_OLD`, START sends `hello(now)` too (harmless: an old phone answers
  with its old `p` again; an updated one clears the mismatch, Session line 476). If that change is not made,
  the update phone screen has no action line. Update watch: none (nothing on the watch can fix it; START
  only redraws).
- ≡: INK2 at UP (Exit is in the menu).

### 3.4 Key map (replaces the D38 hint screen)

Defined in §6.

### 3.5 GO ("now")

Purpose: the set is due now; show what to lift and how to start.

| Element | y | x | Font ladder | Colour | Width | Content |
|---|---|---|---|---|---|---|
| Status | 0.085 | | | | | rec dot, sync ring |
| Top line | 0.165 | 0.50 | TINY → XTINY | "עכשיו" GO; "·" and set INK2 | 247 / 223 / 205 | tokens `עכשיו` `·` `סט 3/4` / `Now` `·` `Set 3/4` |
| Name | 0.31, or 0.254 + 0.366 | 0.50 | §2.8 | INK | 355 / 322 / 299 (one line) | exercise name |
| Hero | 0.53 | 0.50 | NMED + TINY units → MILD + TINY → MILD + XTINY → all SMALL | numbers INK, units INK2, × INK3, chevrons INK2 | 366 / 336 / 314 | load tokens §2.7 |
| Detail | 0.69 | 0.50 | TINY → XTINY → cut | memo INK2, else late INK3 | 362 / 329 / 305 | memo "מתלה 2, פינים בגובה 5", else `עברו 0:42` / `+0:42` |
| Action | 0.83 | 0.50 | TINY → XTINY | GO | 252 / 228 / 210 | ▶ התחלת סט 3 / ▶ Start set 3 |

- Arcs: START and BACK, GO. ≡: INK2 at UP (inset 16 / 14 / 13).
- Keys: START or LAP start the set. UP / DOWN change the reps (`goReps`) when `goEditable`; then the chevrons
  show beside the reps number. Hold UP or BACK: menu.
- Fonts: TINY, MEDIUM (or SMALL), NMED (3).

Variants:

| Variant | Difference |
|---|---|
| First set (of the workout or of an exercise) | Same layout; the memo shows if there is one. No late time. |
| Late (`ot` past the planned start) | Detail line shows `עברו 0:42` / `+0:42` in INK3 when there is no memo. The memo wins when both exist. |
| Long name | Two-line ladder §2.8; the hero, detail and action do not move. |
| Bodyweight | Hero `8` `חזרות` / `8` `reps`; chevrons on the outer side of 8. |
| Timed | Hero `45` `שניות` / `45` `sec`; no chevrons (seconds are not edited on the watch). |
| Qualifier | "לכל יד", "תוספת", "סיוע" are part of the unit or prefix token, never dropped. |
| Start-from-GO guard | See §3.6.4 (WORKING's first 3 s). On GO itself, a START within 2 s after a log is refused: the action line and arcs are INK3 for those 2 s. |

### 3.6 WORKING

Purpose: a set is under way; show the set clock and how to mark it done.

| Element | y | x | Font ladder | Colour | Width | Content |
|---|---|---|---|---|---|---|
| Top line | 0.165 | 0.50 | TINY → XTINY → drop HR | INK2 | 247 / 223 / 205 | `סט 3/4` `·` heart `142` / `Set 3/4` `·` heart `142`; no HR → `סט 3/4` only |
| Name | 0.31 or 0.254 + 0.366 | 0.50 | §2.8 | INK | §2.13 | exercise name |
| Clock | 0.54 | 0.50 | THAI_HOT; HOT when the name takes two lines; → NMED | GO | 366 / 336 / 314 (timed: 332 / 302 / 280) | `1:23` (elapsed, as today) |
| Target | 0.725 | 0.50 | SMALL → TINY | INK2 (× INK3) | 339 / 307 / 285 | load tokens §2.7, all in SMALL |
| Action | 0.83 | 0.50 | TINY → XTINY | GO | 252 / 228 / 210 | ✓ סט 3 בוצע / ✓ Set 3 done |

- Arcs: START and BACK, GO. ≡: INK2 at UP.
- Keys: START or LAP mark the set done. Hold UP or BACK: menu (it offers Cancel set N, §4).
- Fonts: TINY, MEDIUM, THAI_HOT, SMALL (4). With a two-line name: TINY, SMALL, HOT (3).

#### 3.6.1 Reps set

As above.

#### 3.6.2 Timed set

- A GO progress ring (`drawRing`, track TRACK, arc GO filling clockwise from 12 o'clock toward the target).
- Target line: "יעד 45 שניות" / "Target 45 sec" (TargetSecsFmt), SMALL INK2.
- The ring narrows the rows to the measured ring widths of §2.13 (title 317 / 286 / 263, clock 332 / 302 / 280,
  target 299 / 269 / 247); the top line and the action line use 204 / 182 / 163 and 197 / 175 / 157. ≡ inset
  33 / 31 / 30. Status row at 0.095.
- Past the target the ring stays full GO and the clock keeps counting up in GO: no colour change, no buzz
  (the phone owns any alert), and the action stays "✓ סט 3 בוצע".

#### 3.6.3 With HR

- The top line gains `·` heart `142`. The heart is INK2 (the line colour). With no fresh bpm
  (`Recorder.liveBpm` older than `FRESH_MS` 5 s) the HR group is left out, never shown as "--".
- The bpm change marks the frame dirty in WORKING (§2.14).

#### 3.6.4 Start-from-GO guard (WORKING, first 3 s)

- `Session.startDim(now)` is true during the done guard (WORKING younger than `SET_GUARD_MS` 3 s), during the
  start guard (REST or GO within `START_GUARD_MS` 2 s of a log), while an undo is pending, and when
  `!_link.hasRoom()`.
- While true: the action line and both arcs draw in INK3; the text is unchanged ("✓ סט 3 בוצע"). A press gives
  the nope and changes nothing. The toast follows the cause, as in the table of §2.11: none for the two time
  guards, the undo toast while an undo waits, "אין חיבור לטלפון" when the link is full (as `refuse(txt.noPhone)`
  does today).
- It turns GO with no animation when the guard ends.

#### 3.6.5 Set number unknown (a start on the degraded REST)

D38: "Set 0 never shows". A set started on the degraded REST of §3.7.6 has `setNo == 0` until the phone's state
names it.

- Top line: the set token is left out: heart `142` alone, or empty (as `drawWorking` does today with
  `setNo > 0 ? … : ""`).
- Action: "✓ סט בוצע" / "✓ Set done": `SetDoneFmt` through `fillSetNo(fmt, 0)`, which drops the "#" and one
  space. The menu row is "ביטול סט" / "Cancel set" the same way.
- The bidi lint (§8.5) checks every `#` string twice: with "3" and with the "#" removed as `fillSetNo` does.

### 3.7 REST (same exercise next)

Purpose: rest is running; show the time left, what was logged and what comes next.

| Element | y | x | Font ladder | Colour | Width | Content |
|---|---|---|---|---|---|---|
| Ring | — | — | pen D/42 | track TRACK, arc SKY draining clockwise | — | `restFrac` |
| Top line | 0.175 | 0.50 | TINY → XTINY → drop HR | "מנוחה" SKY; "·", heart, bpm INK2 | 204 / 182 / 163 | `מנוחה` `·` heart `128` / `Rest` `·` heart `128` |
| Countdown | 0.335 | 0.50 | HOT → NMED | INK; WARN at ≤ 10 s | 312 / 282 / 259 | `1:30`; unknown → "- -" bars INK3 |
| Logged | 0.475 | 0.50 | TINY → XTINY | INK3; INK while editing | 332 / 302 / 280 | `סט 2` `·` `חזרות` `8` + chevrons / `Set 2` `·` `Reps` `8` + chevrons |
| Next caption | 0.575 | 0.50 | TINY → XTINY | INK3 | 371 / 336 / 311 | `הבא` `·` `סט 3/4` / `Next` `·` `Set 3/4` |
| Next load | 0.67 | 0.50 | SMALL → TINY | INK (× INK3) | 333 / 301 / 277 | load tokens §2.7, all SMALL |
| Action | 0.83 | 0.50 | TINY → XTINY | INK2 | 197 / 175 / 157 | ▶ התחלת סט 3 / ▶ Start set 3 |

- Arcs: START and BACK, INK2 (INK3 while `startDim`). GO is never used on REST: the rest ending turns the
  screen into GO, which is the green cue.
- ≡: INK2 at UP, inset 33 / 31 / 30.
- Keys: START or LAP start the next set at once (refused for 2 s after the log). UP / DOWN edit the logged
  reps (`repsEditable`); the chevrons sit left of the number in Hebrew, right in English. Hold UP or BACK: menu.
- Fonts: TINY, HOT, SMALL (3).

#### 3.7.1 Normal

As above. The logged row reads "סט 2 · חזרות 8": label before value, so the editable number is on the outer
side next to its chevrons and the UP / DOWN keys.

#### 3.7.2 PR

The logged row starts with a GO token `שיא` / `PR`, then `·`: `שיא` `·` `סט 2` `·` `חזרות` `8`. If the row
does not fit at XTINY, `סט 2 ·` drops first. Nothing else changes.

#### 3.7.3 Last 10 s

Countdown digits WARN for the last 10 s (`restShown` ≤ 10). The ring stays SKY. No vibration change.

#### 3.7.4 Link lost

- Top line: "אין חיבור" / "No phone" in DANGER replaces "מנוחה · ♥ 128" while `linkLost`.
- The countdown keeps running locally from the last known end; the ring stays SKY.
- A v4 press is still accepted: the toast "נשמר בשעון" / "Kept on the watch" (WARN, 1.5 s) and the sync-late
  ring (§2.10) after 5 s. A legacy press is queued: only the sync-late ring.
- When `!_link.hasRoom()`, the action line and arcs are INK3 and a press gives the nope and the toast
  "אין חיבור לטלפון" (`NoPhone`, the refusal of §2.11; the short "אין חיבור" stays the top line's state word).

#### 3.7.5 Undo toast

After "ביטול סט אחרון" in the menu: the top line shows "מבטל" + dots in WARN until the phone answers (max 10 s),
then "✓ בוטל" (GO) or "לא בוטל" (WARN) for 1.5 s. While the undo is pending the action line and arcs are INK3.

#### 3.7.6 Degraded REST after a done ("Set N done / -- / Next set")

Shown when the watch marked a set done and the phone's state has not arrived (v4 local, or the v2
`S_LOGGED` screen).

| Element | y | Colour | Content |
|---|---|---|---|
| Ring | — | TRACK only (no arc) | rest length not known |
| Top line | 0.175 | GO toast for 2 s, then SKY "מנוחה" | `✓ סט 3 בוצע` / `✓ Set 3 done`, then `מנוחה` / `Rest` |
| Countdown | 0.335 | INK3 | "- -" bars |
| Logged | 0.475 | INK3 | `סט 3` `·` `חזרות` `8` + chevrons (the watch knows what it logged) |
| Next caption | 0.575 | INK3 | `הסט הבא` / `Next set` |
| Next load | 0.67 | INK3 | the ellipsis token, centred |
| Action | 0.83 | INK2, INK3 during the 2 s guard | ▶ התחלת סט / ▶ Start set: `StartSetFmt` through `fillSetNo(fmt, 0)`, as §3.6.5 (the next set's number is not known yet). The earlier "▶ התחלת הסט הבא" measured 220 / 201 / 189 px in XTINY against 197 / 175 / 157 and fit no size |

When the phone's REST arrives the screen becomes the normal REST with no other transition.

### 3.8 REST with a transition to the next exercise

Purpose: rest before a new exercise; the new name is what matters.

| Element | y | Font ladder | Colour | Width | Content |
|---|---|---|---|---|---|
| Ring, top line | as §3.7 | | | | |
| Countdown | 0.30 | NMED → MILD | INK; WARN at ≤ 10 s | 305 / 275 / 252 | `1:30` |
| Caption | 0.42 | TINY → XTINY | INK3 | 370 / 335 / 310 | `הבא` `·` `תרגיל 3/6` / `Next` `·` `Exercise 3/6` |
| Name | 0.56 one line; 0.504 + 0.616 two lines | MEDIUM → SMALL ×2 → TINY ×2 | INK | 332 / 302 / 280; 332 + 356 | next exercise name, never cut |
| Detail | 0.725 | TINY → XTINY → cut | memo INK2, else load INK2 | 302 / 273 / 251 | memo, else load tokens in TINY |
| Action | 0.83 | TINY → XTINY | INK2 | 197 / 175 / 157 | ▶ התחלת סט 1 / ▶ Start set 1 |

- No logged row (no room). A reps edit (UP / DOWN) shows as the INK toast "חזרות 9" / "Reps 9" in the top line
  for 1.5 s after the last press.
- Arcs, ≡, keys: as §3.7. Fonts: TINY, NMED, MEDIUM or SMALL (3).

### 3.9 Sync-late mark

Defined in §2.10. It appears on every workout screen (GO, WORKING, REST, the transition, DONE, stretch, v2),
and on the menu, the confirm and the key map while they cover one of them (the link state does not stop
mattering because a menu is open). It appears on none of the others.

### 3.10 DONE

Purpose: the workout is over; show the result and how to save it.

| Element | y | x | Font | Colour | Width | Content |
|---|---|---|---|---|---|---|
| Top line | 0.165 | 0.50 | TINY | toast colour | 247 / 223 / 205 | toasts only, else empty |
| Check | 0.265 | 0.50 | `checkIcon`, w = 0.10 D (its ink is 0.8 w tall plus the pen) | GO | — | — |
| Title | 0.38 | 0.50 | MEDIUM → SMALL | INK | 387 / 351 / 327 | האימון הושלם / Workout complete |
| Tile row A, numbers | 0.49 | 0.32 and 0.68 | SMALL | INK | 150 / 137 / 128 each | `18/18`, `52:06` |
| Tile row A, captions | 0.57 | 0.32 and 0.68 | TINY → XTINY | INK3 | 150 / 137 / 128 | סטים / Sets (stretch: החזקות / Holds); זמן / Time |
| Tile row B, numbers | 0.655 | 0.32 and 0.68 | SMALL | INK; the heart INK2 | 150 / 137 / 128 | heart `128`; `412` |
| Tile row B, captions | 0.735 | 0.32 and 0.68 | TINY → XTINY | INK3 | 150 / 137 / 128 | דופק ממוצע / Avg HR; קק״ל / kcal |
| Action | 0.83 | 0.50 | TINY | GO | 252 / 228 / 210 | ✓ סיום ושמירה / ✓ Finish and save |

- Tile order is reading order: in Hebrew sets is on the right (x 0.68) and time on the left (x 0.32); average HR
  on the right, kcal on the left. English mirrors.
- A tile with no value is left out. With one tile left in row B it is centred at x 0.50. With no row B the
  layout stays (no re-centring of row A).
- Average HR: `ActivityInfo.averageHeartRate` while recording, else a running sum of the ring's bpm samples kept
  in Session. kcal: `Recorder.kcal()` (`ActivityInfo.calories`) while recording; not recording → left out.
  Both are read once a second on the tick.
- Keys: START opens the End confirm (§5.1) as D38 says. LAP shows the toast "ביטול סט: בתפריט" / "Undo a set: in
  the menu" (WARN, 2 s) and the ≡ draws in WARN for those 2 s. Hold UP or BACK: the DONE menu.
- Arcs: START GO; nothing at BACK. ≡: INK2 at UP.
- Fonts: TINY, MEDIUM, SMALL (3).
- Check size and place: with w = 0.12 D at 0.255 the check's ink (89..143 at 454) came within 1 px of a toast in
  the top line (ink bottom 88). At w = 0.10 D and 0.265 it keeps at least 6 px from the toast and from the
  title at all three sizes (454: 98..143 against 88 and 154; 390: 84..123 against 76 and 133).
- v2 phone (no `ot`): LAP undoes on DONE (`ButtonMap.v2`), so there is no LAP toast and no amber ≡; BACK shows
  ↶ INK3 instead (§3.12).

### 3.11 Stretch (auto pace)

Purpose: a timed hold runs by itself; show the time, the side and what comes after.

| Element | y | Font ladder | Colour | Width | Content |
|---|---|---|---|---|---|
| Ring | — | pen D/42 | track TRACK; arc by state (below) | — | hold fraction |
| Top line | 0.175 | TINY → XTINY → drop HR | state word by state; rest INK2 | 204 / 182 / 163 | `ימין` `·` `סט 1/2` `·` heart `96` / `Right` `·` `Set 1/2` `·` heart `96`; never a bare `1/2` (it read as "1 of 2 sides" or nothing); the set token only when `setCount > 1`; an unsided one-set stretch shows `תרגיל 3/5` / `Exercise 3/5` (as today); the HR group drops first, then the set token |
| Countdown | 0.335 | HOT → NMED | INK (state rules below) | 312 / 282 / 259 | `0:30` |
| Name | 0.53 one line; 0.474 + 0.586 two lines | MEDIUM → SMALL ×2 → TINY ×2 | INK | 332 / 302 / 280; 332 + 366 | stretch name, never cut |
| After | 0.69 | TINY → XTINY → cut | INK2 | 291 / 264 / 243 (between ▶\| and ↶) | `החלפת צד` `·` `שמאל`, or `הבא` `·` name, or `החזקה אחרונה` |
| Action | 0.83 | TINY → XTINY | by state | 197 / 175 / 157 | by state |

| State | Ring arc | Top line first token | Countdown | Action | START arc |
|---|---|---|---|---|---|
| Hold | GO | side (ימין / שמאל) INK2 | INK | Ⅱ השהיה / Ⅱ Pause, INK2 | INK2 |
| Switch sides | SKY | `החלפת צד` / `Switch sides` SKY | INK, WARN in the last 5 s | Ⅱ השהיה, INK2 | INK2 |
| Prepare (also before the next stretch) | SKY | `הכנה` / `Get ready` SKY | INK, WARN in the last 5 s | Ⅱ השהיה, INK2 | INK2 |
| Paused | INK3 arc (grey) on TRACK | `מושהה` / `Paused` SKY | INK3 | ▶ המשך / ▶ Resume, GO | GO |

- Switch sides: the after line reads `שמאל` `·` `30` `שניות` (the next side and its hold).
- Next: during the last hold the after line reads `הבא` `·` next name (cut allowed), or `החזקה אחרונה` /
  `Last hold` at the end of the routine. The prepare state then shows the next stretch's name.
- Bezel: ↶ INK3 at BACK (undo), ▶| INK3 at DOWN (skip). ≡ INK2 at UP, inset 33 / 31 / 30.
- Keys (auto pace): START pause / resume, DOWN skip, UP +10 s, BACK undo, hold UP or BACK menu.
- Fonts: TINY, HOT, MEDIUM or SMALL (3).

Stretch GO (READY before the first hold): the GO layout of §3.5 with the hero `30` `שניות` / `30` `sec`, no
chevrons, the top line `עכשיו` `·` `סט 1/2` (the set token only when `setCount > 1`), and the action "▶ התחלה" /
"▶ Start" in GO. It does not take §3.5's arcs: in auto pace LAP undoes (`ButtonMap.auto`), so only the START arc
is green, BACK shows ↶ INK3 and no BACK arc, DOWN shows ▶| INK3 (DOWN also starts the hold in READY), and UP does
nothing here (the +10 s needs a running count). The ↶ and ▶| keep-out boxes narrow the detail row (§2.13).

### 3.12 v2 screens (legacy phones)

v2 phones send no GO and no one-touch state. The screens reuse the v3 layouts with these differences. BACK is
undo (↶ INK3 at BACK), not start/done, so the BACK arc is not drawn.

| Screen | Layout | Top line | Action (he / en) | Notes |
|---|---|---|---|---|
| READY | GO §3.5 | `תרגיל 1/6` `·` `סט 1/4` INK2 (no "עכשיו") | ▶ התחלת סט 1 / ▶ Start set 1, GO | no chevrons; hero = load tokens (fixes "80 8 × ק״ג") |
| WORKING | §3.6 | `סט 1/4` `·` heart bpm | ✓ סיום סט / ✓ End set, GO | |
| REST | §3.7 | `מנוחה` `·` heart bpm | ▶ התחלת סט 2 / ▶ Start set 2, INK2 | UP / DOWN edit the logged reps (chevrons) |
| REST, timed set | §3.7 | same | same | logged row without chevrons: `סט 1` `·` `45` `שניות` |
| REST, overtime | §3.7 | `חריגה` / `Overtime` WARN | same | digits WARN counting up `+0:12`; ring: TRACK only |
| LOGGED | §3.7.6 | toast `✓ סט 1 בוצע` | ▶ התחלת סט | |
| REST before another exercise | §3.8 | `מנוחה` `·` heart bpm | ▶ התחלת סט 1, INK2 | the transition layout, with ↶ at BACK |
| DONE | §3.10 | toasts only | ✓ סיום ושמירה, GO | LAP undoes (v2 map): ↶ INK3 at BACK, no "ביטול סט: בתפריט" toast, no amber ≡ |

The ↶ keep-out box narrows the rows at 0.66 to 0.76 on every v2 screen (§2.13: READY detail, WORKING target,
REST next load, transition detail).

---

## 4. Menus (custom, drawn by MainView; replaces Menu2)

### 4.1 Layout

| Element | y | Font | Colour | Width | Content |
|---|---|---|---|---|---|
| Context line | 0.165 | TINY → XTINY → cut | by state (below) | 247 / 223 / 205 | below |
| Rows | 0.495 + (i − (n−1)/2) × 0.09, n ≤ 6 | SMALL for every row (tennis S5; a size change on the highlight made the rows jump as it moved) | selected INK on a TRACK pill; others INK2; destructive DANGER (selected too) | at 0.27: 335 / 304 / 282; at 0.45: 387 / 353 / 329; at 0.72: 342 / 310 / 288 | labels |
| Bottom line | 0.83 | TINY → XTINY → XTINY without the icon; never cut | the row's role colour: INK2 for safe and normal rows, GO for "סיום ושמירה", DANGER for destructive rows | 252 / 228 / 210 | what START does now, as tennis S5: "▶" + the highlighted label; "✓ סיום ושמירה"; destructive rows without an icon; Exit: "יציאה" / "Exit" |

- The pill: a filled rounded rectangle, height inkH(SMALL) + 2·round(D/90) (40 / 36 / 34), width text + 2·D/30,
  clipped to the row's room + 12, radius height/2 (tennis `pill`). With every row in SMALL at a pitch of 0.09 D,
  this keeps 6 / 5 / 5 px between the pill and the next row's ink; inkH + 12 left only 3 px at 390.
- Exit during a workout: its consequence, "האימון ממשיך בטלפון" / "The workout goes on on the phone", replaces
  the context line (INK3, TINY → XTINY) while that row is highlighted, so the bottom line can still name what
  START does ("יציאה"). Before, the bottom line held the note and START's effect was not shown.
- With six rows the rows sit at 0.27, 0.36, 0.45, 0.54, 0.63 and 0.72.
- One size per menu: if any label is wider than its row's room in SMALL, every row of that menu is TINY and the
  pill uses inkH(TINY). Measured with the simulator's stand-in font (`review/menuw.py`): only "ביטול החזקה אחרונה",
  the last of the six stretch rows, needs it (359 px against 342 at 454; 308 against 288 at 390; in TINY 300 and
  258, which fit). Every other label fits in SMALL on its row at all three sizes.
- The bottom line's last step (no icon) is needed only by "▶ Set 13 already done" (258 px in XTINY at 454).
- START arc in the bottom line's colour. No ≡, no other arcs.

Context line per state:

| State | he | en |
|---|---|---|
| REST | `מנוחה` SKY `·` `1:12` INK2 | `Rest` `·` `1:12` |
| GO / READY | `עכשיו` GO `·` `סט 3/4` INK2 | `Now` `·` `Set 3/4` |
| WORKING | `סט 3/4` INK2 `·` `1:23` GO | `Set 3/4` `·` `1:23` |
| DONE | `האימון הושלם` INK3 | `Workout complete` |
| Idle, connecting, update | `Spotter` INK3 (Latin-only token) | `Spotter` |
| Stretch | side `·` `0:24` INK2 | side `·` `0:24` |

The status row (rec dot, sync-late ring) stays on the menu, the confirm and the key map when they cover a
workout screen.

### 4.2 Order rule

1. The first row is always safe: "חזרה לאימון" / "Back to workout" (idle and DONE: "חזרה" / "Back"; on DONE the
   workout is over, and "back to workout" read like "resume"). It is selected when the menu opens. Choosing it
   closes the menu.
2. Then the state's safe actions: End rest, Set N already done, Pause / Resume, Finish and save.
3. "מקשים" / "Keys" (opens §6).
4. "סיום אימון" / "End workout" (INK; opens the confirm).
5. "יציאה מהאפליקציה" / "Exit app" (INK; confirm only while recording). Never first.
6. Destructive, last and DANGER: "ביטול סט אחרון" / "Undo last set", "ביטול סט 3" / "Cancel set 3".
7. Cap: 6 rows. When over, "מקשים" drops first.

### 4.3 Items per state

| State | Rows in order |
|---|---|
| Idle / connecting / update | חזרה · מקשים · יציאה מהאפליקציה (+ the tennis "delete saved match" hook, DANGER, last, owned by tennis) |
| GO / READY | חזרה לאימון · סט 3 כבר בוצע · מקשים · סיום אימון · יציאה מהאפליקציה · ביטול סט אחרון (when a set is logged). No "סיום מנוחה" on GO (D38 §2.8.3 lists none for READY or GO; the count is already over) |
| REST (count running) | חזרה לאימון · סיום מנוחה · סט 3 כבר בוצע · סיום אימון · יציאה מהאפליקציה · ביטול סט אחרון (מקשים dropped by the cap) |
| WORKING | חזרה לאימון · מקשים · סיום אימון · יציאה מהאפליקציה · ביטול סט 3 ("ביטול סט" when the set number is unknown, §3.6.5) |
| DONE | חזרה · מקשים · סיום ושמירה · יציאה מהאפליקציה · ביטול סט אחרון |
| Stretch | חזרה לאימון · השהיה (or המשך) · מקשים · סיום אימון · יציאה מהאפליקציה · ביטול החזקה אחרונה (when a hold was logged). No "סיום מנוחה" in a stretch countdown: DOWN skips it |

English: Back to workout · Set 3 already done · Keys · End workout · Exit app · Undo last set · End rest ·
Cancel set 3 · Pause · Resume · Finish and save · Back · Undo last hold.

Today's `MenuModel.items` adds `I_END_REST` for every REST phase, so GO (a REST whose count reached 0) and the
stretch countdown both get it; §8.4 changes that. The bare "ביטול" was too vague for a red row whose bottom line
repeats it; "ביטול החזקה אחרונה" says what goes.

### 4.4 Keys in the menu

| Key | Action |
|---|---|
| UP (short, on release, through the existing UP tracking) | previous row; on the first row it stops (edit tick, no wrap) |
| DOWN (on press) | next row; on the last row it stops (no wrap) |
| START (`onKey` KEY_ENTER) | choose the row |
| BACK, short or held | close the menu; never exits the app, never starts a set (the release is swallowed: `BACK_SWALLOW_MS`) |
| Hold UP (`onMenu`) | nothing (returns true) |
| Screen tap, touch and hold, swipe | ignored: `onSelect` returns false so a tap ends in `onTap`, which returns true; `onHold`, `onSwipe` and `onRelease` return true |
| No key for 10 s | the menu closes, no action |

- No wrap, on purpose: with wrapping, one stray UP after an accidental hold moved the highlight from the safe
  first row straight to the red destructive last row, and one START then undid a set. Without wrapping a
  destructive row needs n − 1 deliberate DOWN presses.
- The press that opened the menu never moves it: the UP release after a hold is swallowed by the existing
  `_upMenu` flag (`upAct`), and a held BACK opens the menu on its own release (`escReleased` → `B_LONG_BACK`),
  so no release is left over. The Node test covers both.

- The list is frozen while the menu is open. On choose, `menuAction` re-checks the item against the current
  state; if it is no longer valid, the toast "לא עכשיו" / "Not now" shows and nothing else happens.
- The workout screen keeps running underneath (clock, countdown, phone state); the menu only covers it.

---

## 5. Confirm screen (replaces WatchUi.Confirmation)

Same shape as the tennis confirm (S6), plus two things tennis S6 lacks: the "?" token and the cancel verb at
BACK (every screen shows its actions). §9 asks the tennis lane to add both.

| Element | y | x | Font | Colour | Width | Content |
|---|---|---|---|---|---|---|
| Context line | 0.165 | 0.50 | TINY | INK3 | 247 / 223 / 205 | the menu's context line |
| Title | one line at 0.42; two lines at 0.364 + 0.476 | 0.50 | MEDIUM → MEDIUM ×2 → SMALL ×2 | INK | 381 + 388 / 346 + 355 / 321 + 331 | title + the "?" token on the end side of the last line |
| Sub | 0.585 | 0.50 | TINY → XTINY | INK2 | 402 / 365 / 340 | consequence, optional |
| Cancel verb | verb box at BACK (330°, r = cy − 64·D/454, about y 0.68), right-aligned | | TINY | INK3 | 120 / 110 / 103 | ביטול / Cancel |
| Action | 0.83 | 0.50 | TINY | by item | 252 / 228 / 210 | by item |

- START arc in the action colour; BACK arc INK3. No ≡.
- Keys: START (KEY_ENTER) confirms. BACK returns to the menu with the same row selected. UP and DOWN give the
  nope. A tap is ignored. No key for 10 s: back to the menu (and the menu's own 10 s then closes it).
- Double-press guard: START is swallowed (no confirm, no nope) for 500 ms after the confirm opens (`confirmAt`).
  On DONE, START opens the End confirm, and a habitual double press (START, START, the D38 start/done rhythm)
  would otherwise save at once and make the confirm pointless. The same guard covers a confirm opened from a
  menu row. The action line stays in its colour during the guard (the guard is too short to show).

### 5.1 End workout (from the menu, or START on DONE)

| | he | en |
|---|---|---|
| Title | לסיים ולשמור את האימון + "?" | End and save the workout + "?" |
| Sub (recording) | גם ההקלטה בשעון תישמר | The watch recording is saved too |
| Sub (not recording) | none | none |
| Action | ✓ סיום ושמירה, GO | ✓ Finish and save, GO |

From DONE, BACK returns to DONE (not to a menu).

### 5.2 Exit app (only while recording; otherwise Exit acts at once)

| | he | en |
|---|---|---|
| Title | לצאת מהאפליקציה + "?" | Exit the app + "?" |
| Sub | ההקלטה עד עכשיו נשמרת | The recording so far is saved |
| Action | יציאה, INK, no icon | Exit, INK, no icon |

---

## 6. Key map (replaces the D38 hint and the four Hint* strings)

Purpose: show what each key does, beside the key, in the reader's language.

- First run: shown once per install (storage key `otHint3`; `otHint2` is ignored) when the first v3 workout screen
  appears, for 6 s (`HINT_MS`). It is not modal: any press closes it and also acts (presses act at once). So it
  keeps the underlying screen's action line and START arc (for example "▶ התחלת סט 1" in GO): the bottom line
  always names what START does now. The note goes to the top line: "כל לחיצה פועלת מיד" / "Presses act at once",
  XTINY INK2 (228 / 196 px against 247 / 205).
- From the menu ("מקשים"): modal, like the menu. Any key closes it without acting. 10 s timeout. Top line
  "מקשים" / "Keys" INK2; bottom line "חזרה" / "Back", INK2, no icon, START arc INK2: START now only closes it.

Layout (manual pace, Hebrew; English uses the same anchors):

| Key | Arc | Anchor | Align | Verb, TINY | Note, XTINY INK3 |
|---|---|---|---|---|---|
| START (30°) | the action line's colour | x 0.80, y 0.30 | right edge at the anchor | התחלה · בוצע / Start · Done, GO | גם נגיעה במסך / Or tap the screen, at y 0.36 |
| BACK (330°) | GO | x 0.81, y 0.61 | right edge | התחלה · בוצע / Start · Done, GO | החזקה: תפריט / Hold: menu, at y 0.675 |
| UP (180°) | INK | x 0.14, y 0.50 | left edge | ▲ then חזרות / ▲ then Reps, INK | החזקה: תפריט / Hold: menu, at y 0.435 |
| DOWN (210°) | INK | x 0.19, y 0.745 | left edge | ▼ then חזרות / ▼ then Reps, INK | — |

- Top line 0.165, TINY → XTINY: first run "כל לחיצה פועלת מיד" / "Presses act at once" INK2; from the menu
  "מקשים" / "Keys" INK2. Bottom line 0.83: first run, the underlying screen's action line; from the menu "חזרה".
- Widths: START and BACK verbs ≤ 227 / 208 / 195, UP and DOWN ≤ 209 / 191 / 179. TINY → XTINY, never cut.
- Why BACK moved up and DOWN down: at 0.66 / 0.72 / 0.68 the BACK verb (201 px, 167..368 at 454), its note and
  the DOWN verb (113 px, 86..199) shared one band, and the two verbs overlapped by 32 px in Hebrew. Now the three
  bands are apart: ink 264–290, 297–317, 325–351 at 454 and 227–249, 255–272, 279–302 at 390 (gaps ≥ 5 px), so
  no width can make them touch. DOWN sits level with its key; BACK sits 0.13 D above its key, still on its side.
- The boxes go through `Ui.verbBox` / `drawVerb` (moved from TennisView, §8.1) with these anchors; the box log
  checks them like any other row.
- The glyph nearest the key comes first visually (▲ at the left edge for UP in both languages).
- No ≡ on this screen (the UP note says it).

Other maps:

| Mode | START | BACK | UP | DOWN |
|---|---|---|---|---|
| Auto pace (stretch) | השהיה · המשך / Pause · Resume, INK | ↶ ביטול / ↶ Undo, INK | עוד 10 שניות / +10 sec, INK | ▶\| דילוג / ▶\| Skip, INK |
| v2 | התחלה · סיום סט / Start · End set, GO | ↶ ביטול / ↶ Undo, INK | ▲ חזרות, note במנוחה / In rest | ▼ חזרות |
| Idle | top line "מקשים באימון" / "Keys in a workout"; the manual map; bottom line "חזרה" (always modal) | | | |

`KeyMap.mc` (pure module) returns, per mode and key, a verb code, a note code and a glyph code; the view maps
codes to strings through `Txt`.

---

## 7. Strings

Every Hebrew string passes §2.6 (checked by the lint in §8.5). `#` is replaced by a number at run time.

### 7.1 Changed

| Id | he (new) | en (new) | Was |
|---|---|---|---|
| Connecting | מתחבר לטלפון | Connecting to the phone | התחברות לטלפון |
| NoPhoneHint | צריך לפתוח את ספוטר בטלפון | Open Spotter on the phone | צריך לפתוח את האפליקציה בטלפון |
| FinishSave | סיום ושמירה | Finish and save | START = סיום ושמירה |
| ConfirmEnd | לסיים ולשמור את האימון | End and save the workout | with "?" |
| ConfirmExit | לצאת מהאפליקציה | Exit the app | לצאת? ההקלטה עד עכשיו נשמרת |
| UndoHint | ביטול סט: בתפריט | Undo a set: in the menu | ביטול: החזקת BACK |
| Undoing | מבטל | Undoing | ביטול... |
| Paused | מושהה | Paused | בהשהיה |
| SwitchSide | החלפת צד | Switch sides | Switch (en) |
| Now | עכשיו | Now | NOW (en) |
| StartEndSet → EndSet | סיום סט | End set | id renamed |

### 7.2 New

| Id | he | en |
|---|---|---|
| NoLink | אין חיבור | No phone |
| TryAgain | ניסיון חוזר | Try again |
| Holds | החזקות | Holds |
| AvgHr | דופק ממוצע | Avg HR |
| Kcal | קק״ל | kcal |
| BackToWorkout | חזרה לאימון | Back to workout |
| Back | חזרה | Back |
| Keys | מקשים | Keys |
| KeysIdle | מקשים באימון | Keys in a workout |
| FinishSaveItem | סיום ושמירה (menu row; may share FinishSave) | Finish and save |
| ConfirmEndRec | גם ההקלטה בשעון תישמר | The watch recording is saved too |
| ConfirmExitSub | ההקלטה עד עכשיו נשמרת | The recording so far is saved |
| ExitAct | יציאה | Exit |
| Cancel | ביטול | Cancel |
| StartSetFmt | התחלת סט # | Start set # |
| StartPlain | התחלה | Start |
| TargetSecsFmt | יעד # שניות | Target # sec |
| Kept | נשמר בשעון | Kept on the watch |
| Prepare | הכנה | Get ready |
| KeyStartDone | התחלה · בוצע | Start · Done |
| KeyTap | גם נגיעה במסך | Or tap the screen |
| KeyHoldMenu | החזקה: תפריט | Hold: menu |
| KeyReps | חזרות | Reps |
| KeyPauseResume | השהיה · המשך | Pause · Resume |
| KeyMore10 | עוד 10 שניות | +10 sec |
| KeySkip | דילוג | Skip |
| KeyStartEnd | התחלה · סיום סט | Start · End set |
| KeyInRest | במנוחה | In rest |
| KeysNote | כל לחיצה פועלת מיד | Presses act at once (the longer "Every press acts at once" is 275 px in XTINY and fits no row) |
| UndoLastHold | ביטול החזקה אחרונה | Undo last hold (the stretch menu's undo row and its bottom line) |
| RepsLabel | חזרות | Reps (the logged row label; en capitalised) |

### 7.3 Kept as they are

AppName, Rtl, Idle, NoPhone, UpdateTitle, UpdateWatch, UpdatePhone, Exercise, Set, Rest, Overtime, RepsUnit,
SecsUnit, Next, Done, Sets, Time, EndRest, EndWorkout, ExitApp, Undo, LateFmt, Pr, UndoLast, Pause, Resume,
GoesOn, Left, Right, LastHold, AlreadyDoneFmt, CancelSetFmt, NotNow, Undone, NotUndone, PhoneFmt, SetDoneFmt,
NextSet, and all Fit* strings (FIT field names are English in both builds by design and are exempt from the lint).

### 7.4 Removed

HintStart, HintLap, HintBack, HintUp, MenuTitle, Logged, LoggedFmt, StartStart, StartDone, StartFinish.

---

## 8. Implementation notes for the builder

### 8.1 Ui.mc

- Add `SKY`, `WARN` (= ACCENT), `DIM`.
- Move from TennisView into Ui, as shared helpers: `flow` (with per-token colour and font class), `iconLine`
  and `action`, `keyArc`, `keyAngle`, `at` (into a preallocated point), `verbBox` / `drawVerb`, `pill`,
  `playIcon`, `checkIcon`, `pauseIcon`, `skipIcon`, `undoGlyph`, `menuGlyph`, `recDot`, `drawRing`, the dots
  and ellipsis tokens, the "- -" bars, `times` (the drawn ×). TennisView then calls Ui.
- `Ui.fit` returns the cut text and a flag; it no longer appends "…".
- Remove `startLabelBox`, `startLabel`, `startCueInner`, `startCue` once no screen uses them.
- `Ui.inkH(font)` (§2.3). `Ui.box(kind, font, x0, y0, x1, y1)` for the box log (§8.6).

### 8.2 Session.mc, MainView.mc, MainDelegate.mc, Menus.mc

- Session builds token rows on change into fixed arrays: top, title (with the break), hero, detail, logged,
  next caption, next load, action (icon, text, role), arcs. MainView only reads and draws.
- New Session state: `menuOpen`, `menuIds[6]`, `menuN`, `menuSel`, `menuAt`; `confirmKind`, `confirmFrom`,
  `confirmAt`; `keysOpen`, `keysModal`, `keysAt`; `startDim(now)`; `avgHrSum`, `avgHrN`; `undoHintUntil`.
- MainView modes `S_MENU`, `S_CONFIRM`, `S_KEYS` drawn over the current workout state; `S_HINT` goes.
- `confirmEnd` / `confirmExit` set `confirmKind` instead of pushing `WatchUi.Confirmation`. `openMenu` sets
  `menuOpen` instead of pushing `Menu2`. `Menus.mc` (MenuDelegate, EndConfirmDelegate, ExitConfirmDelegate)
  is removed.
- MainDelegate routes keys while modal the way TennisDelegate does: `onSelect` returns false, so the button's
  KEY_ENTER goes on to `onKey`, which chooses or confirms and returns true, and a tap goes on to `onTap`, which
  returns true without acting (a tap cannot choose or confirm). Returning true from `onSelect` (the earlier text)
  would swallow KEY_ENTER, and START could never choose a row. `onHold`, `onSwipe`, `onRelease`, `onMenu`,
  `onPreviousPage` and `onNextPage` return true while modal; UP and DOWN move through the UP tracking and
  `onKey`. BACK (`onBack` and KEY_ESC) is taken while modal even when the session is not active, so in idle with
  the menu open BACK closes the menu and the app does not exit. Outside a modal, `onSelect` keeps
  `press(B_START)` and returns true (a tap is START).
- `tools/check.mjs`: add `WatchUi.KEY_ENTER` to `VERIFIED_API` (no source on main uses it yet, so the check fails
  on the first `onKey` that does).
- `Recorder.kcal()` becomes public (it is private today) so DONE can show the kcal tile without a second
  ActivityInfo read path.
- `Session.press` sends a hello for START while `proto == PHONE_OLD`, not only while `proto == OK` (§3.3):
  today START there only redraws, so "▶ ניסיון חוזר" would lie.
- The confirm keeps `confirmAt`; `onKey` ignores KEY_ENTER until `confirmAt + 500` (§5).
- The menu does not wrap: `menuSel` is clamped to 0..menuN − 1, and a press at an end gives the edge tick.
- The bpm marks the frame dirty in WORKING and DONE too. The 500 ms timer runs only on connecting and during
  the undo toast.

### 8.3 New pure modules

- `LoadTok.mc`: `parse(w, reps, timed, secs, rtl)` → a token row (kinds NUM, TXT, TIMES, CHEV). It scans
  `w.toCharArray()` once (no `substring`, no `length()`, so the existing `mc-class.mjs` shims suffice), maps
  U+2212 to "-", attaches a "+" / "-" to the English number, keeps the Hebrew prefix word as its own token. Also
  `split(user)` for names and memos (§2.6). Tested in Node through `translateModule`.
- `KeyMap.mc`: verb, note and glyph codes per mode and key (§6). Plain module, tested through `loadModule`.

### 8.4 MenuModel.mc

- Add `I_BACK`, `I_KEYS`, `I_FINISH`; `role(id)` → `R_SAFE`, `R_NORMAL`, `R_DANGER`; the order of §4.2; the cap
  of 6 with `I_KEYS` dropped first.
- `I_BACK` has two labels: "חזרה לאימון" during a workout, "חזרה" in idle, connecting, update and DONE
  (`label(id, phase)`).
- `items()` takes `countdownOver` and `au`: `I_END_REST` only in REST while the count is still running and not in
  auto pace. Today it is added for every REST phase, so GO (a REST whose count reached 0) and the stretch
  countdown both offer "סיום מנוחה", against D38 §2.8.3.
- In auto pace, the undo row is `I_UNDO_HOLD` ("ביטול החזקה אחרונה", `UndoLastHold`), not the bare "ביטול".
- `step(sel, n, dir)` clamps (no wrap); Session uses it.
- Tests (menu-model.test.mjs): for every state the first id is `I_BACK`; `I_EXIT` is never first; every
  `R_DANGER` id comes after every other; at most 6 ids; `menuAction` re-checks; no `I_END_REST` on GO
  (`countdownOver`) or in auto pace; `I_END_REST` present in REST with the count running; `step` stops at 0 and
  n − 1; DONE labels `I_BACK` "חזרה".

### 8.5 tools/check.mjs: the bidi lint

On `resources-heb/strings/strings.xml`, twice: with `#` replaced by "3", and with `#` removed the way
`fillSetNo(fmt, 0)` does for an unknown set number (§3.6.5: the "#" and the space after it, else the space before
it). Fail on a leading digit or sign, a trailing "?", "…", ":", ".", "!", ")" or space, a doubled space, a maqaf
(U+05BE), or a Latin letter. Exempt: AppName and Fit*.

### 8.6 Box log and shot checks

- Two annotated copies of `Ui.box`: `(:gallery)` prints `BOX <step> <kind> <font> <x0> <y0> <x1> <y1>` (ink
  boxes); `(:nogallery)` is empty. `monkey.jungle` excludes `gallery`; the shot jungles exclude `nogallery`.
- `tools/shot-boxes.mjs` reads the log per step and device and fails on: a box under 8 px from the rim (warn
  under 12); a box under 6 px from a ring's inner edge; two boxes closer than 4 px; more than 4 fonts; not
  exactly one `action` box (except connecting before 10 s, update watch, idle before tennis);
  any `cut` on a name row.
- `Ui.placeX` logs `NUDGE <step> <kind> <dx>` when it moves a row off a keep-out box (≡, ↶, ▶|); `shot-boxes`
  fails on any nudge (§2.1: rows are centred, and a nudge means a width in §2.13 is wrong).
- `tools/shot-roles` (beside `watch-shots.sh`) runs the §2.5 colour check on the PNGs at full resolution
  (180 samples on the ring's centre circle, the centre region, the green band at y 0.80–0.86), not on a
  downscaled copy.
- Shots: `tools/watch-shots.sh <out> <device> he=<prg> en=<prg>` for epix2pro51mm, epix2pro47mm and
  epix2pro42mm.

### 8.7 Gallery steps to add

Key map (manual, auto, v2), each custom menu (idle, GO, REST, WORKING, DONE, stretch), both confirms, DONE with
HR and kcal, DONE after LAP (toast + amber ≡), REST link lost with the sync-late ring, REST with the undo toast
(waiting, done, refused), WORKING with HR, WORKING inside the guard, timed WORKING, the degraded REST, the
transition with the 41-char name, stretch prepare and paused, connecting after 10 s, no phone.

### 8.8 Docs (builder, with the code change)

`docs/GARMIN.md` (screens and buttons), `docs/V3-WORKOUT-UX.md` §2.8 watch screens table: the action line,
the custom menu and confirm, the key map, the DONE tiles.

---

## 9. Open points (owner decisions, none blocks the build)

1. The last 10 s of a rest: amber on the watch (per the critique; amber = warning) vs sky on the phone.
2. PR: green "שיא" on the watch vs red on the phone (`--color-pr`). The watch keeps red for errors only.
3. The heart takes its line's colour (tennis rule), not red.
4. No vector fonts: sizes are the system ladder only. If the owner wants bigger load digits on 42 mm, that is a
   later change.
5. The 416 and 390 metrics are estimates until the first shots on those devices.
6. Replacing Menu2 and the system Confirmation is the largest risk: input routing, taps and the BACK release
   must be checked on a real watch.
7. The safe first row "חזרה לאימון" costs one extra DOWN press to reach an action, and the menu no longer
   wraps, so the red last row is n − 1 presses away. Kept on purpose: a hold that opens the menu by accident
   cannot then do anything harmful with one START, or with one stray UP and one START.
8. DONE: START opens a confirm before saving (D38). The owner may prefer an immediate save, since saving is not
   destructive.
9. Timed hero: "45 שניות" on the watch's GO vs "0:45" on the phone. On purpose: on the watch a clock face means a
   running set (WORKING), so GO shows the target as a duration. The owner may want the phone to match.
10. REST action line INK2, where the critique's example had it green. On purpose: green stays the signal of GO
    and WORKING, which is what makes the 0.3 s read in §2.5 work; the sky ring carries REST.
11. Tennis confirm (S6): it has no "?" token and no cancel verb at BACK; §5 has both. Ask the tennis lane to add
    them, so the two confirms match (or the owner picks one shape for both).
12. Menu size: one size per menu (§4.1) means the stretch menu is TINY while the others are SMALL. The other
    option is a shorter Hebrew undo label ("ביטול החזקה"), which reads like "cancel the hold now running".

---

## 10. Acceptance checklist (screen by screen)

Run on all three devices, both languages, from the gallery shots plus `shot-boxes` and `shot-roles`, then the
device checks in §10.18.

### 10.0 Global

- [ ] No text box within 8 px of the rim on any shot (target 12); none within 6 px of a ring.
- [ ] Status row at 0.085 on screens without a ring and 0.095 on ring screens; the sync-late ring clears the
      ring by ≥ 8 px at 390.
- [ ] No `NUDGE` in the box log: every row is centred and fits its §2.13 width.
- [ ] Bezel glyphs (≡, ↶, ▶|) clear the ring on ring screens and no row crosses them.
- [ ] Each screen uses at most 4 fonts and only system fonts; no bitmaps; no vector fonts.
- [ ] Exactly one action line per screen (exceptions in §8.6); the START arc matches its colour.
- [ ] No "START", "BACK", "LAP" or "UP" in any visible text, in either language.
- [ ] Amber appears only on the uses listed for WARN in §2.2.
- [ ] The bidi lint passes; no Hebrew line shows a punctuation mark or digit on the wrong side.
- [ ] The same set reads the same on GO, WORKING, REST, the transition and the phone: "80 ק״ג × 8" with the
      weight on the right; "80 kg × 8" in English.
- [ ] "ק״ג" renders (gershayim present in the device font, or mapped to `"`).
- [ ] The link-lost red "אין חיבור" top line appears on every workout screen, not only REST.
- [ ] The ≡ shows at UP on every screen except the menu, the confirm and the key map.
- [ ] No new per-frame allocation (token rows are cached; `Ui.at` uses a preallocated point).

### 10.1 Connecting / hint / no phone

- [ ] The dots animate; the screen never looks frozen.
- [ ] After 10 s the hint and "▶ ניסיון חוזר" appear; START re-sends the hello (`Session.press` → `hello`).
- [ ] No phone shows "אין חיבור לטלפון" in red.
- [ ] No yellow anywhere.

### 10.2 Idle

- [ ] Wordmark, green bar, message on at most two lines; no action line before tennis.
- [ ] BACK with the idle menu open closes the menu and does not exit.

### 10.3 Update watch / update phone

- [ ] Title amber, message INK2 on at most two lines, uncut at 390.
- [ ] Update phone has "▶ ניסיון חוזר" and START sends a hello on PHONE_OLD; update watch has no action line.

### 10.4 Key map

- [ ] Each verb sits beside its key; arcs at all four keys; BACK green (manual), START in the action line's colour.
- [ ] The BACK verb, the BACK note and the DOWN verb sit in three separate bands (0.61 / 0.675 / 0.745); the box
      log shows no two boxes under 4 px apart.
- [ ] First run: the top line is "כל לחיצה פועלת מיד", the bottom line is the underlying screen's action line;
      a press closes it and acts. From the menu: top line "מקשים", bottom line "חזרה"; a press closes it only.
- [ ] Shown once per install (`otHint3`); 6 s first run, 10 s from the menu.
- [ ] No Latin in the Hebrew build; nothing cut at 390.

### 10.5 GO

- [ ] Recognised as GO in the colour check: no ring, green action line and arcs, green "עכשיו".
- [ ] Hero is the load in a number font, weight right, reps left (Hebrew); × is drawn.
- [ ] Chevrons show beside the reps on the outer side only when reps are editable.
- [ ] The 41-char name is on two lines and uncut at all three sizes; the hero does not move.
- [ ] Bodyweight "8 חזרות", timed "45 שניות" (no chevrons), qualifiers present.
- [ ] Memo wins over the late time; late shows "עברו 0:42" in INK3.
- [ ] START and LAP both start the set; within 2 s of a log the action is INK3 and a press gives the nope.

### 10.6 WORKING

- [ ] Green clock is the biggest element (THAI_HOT; HOT with a two-line name).
- [ ] "✓ סט 3 בוצע" in green; INK3 for the first 3 s, and a press then gives the nope.
- [ ] HR shows "· ♥ 142" in the top line only when fresh; the frame refreshes on a bpm change.
- [ ] Timed: green progress ring, "יעד 45 שניות", nothing cut inside the ring.
- [ ] Hold UP or BACK opens the WORKING menu with "ביטול סט 3" last and red.
- [ ] Set number unknown (§3.6.5): no set token in the top line, "✓ סט בוצע", menu row "ביטול סט"; no "#"
      and no "0" anywhere.
- [ ] Timed past the target: the ring stays full green and the clock keeps counting.

### 10.7 REST

- [ ] Recognised as REST: sky ring, white countdown, INK2 action line.
- [ ] Logged row "סט 2 · חזרות 8" with chevrons left of 8 (Hebrew); INK while editing.
- [ ] Next caption and next load show; next load uses the canonical tokens.
- [ ] PR adds a green "שיא" token first; nothing else changes.
- [ ] Last 10 s: digits amber, ring still sky.
- [ ] Link lost: red "אין חיבור" top line; the countdown keeps running; "נשמר בשעון" on a v4 press; the
      sync-late ring after 5 s.
- [ ] Undo toast: "מבטל" with dots on the end side, then "✓ בוטל" or "לא בוטל"; action INK3 while pending.
- [ ] Degraded REST: green "✓ סט 3 בוצע" toast, track-only ring, drawn "- -", "הסט הבא", ellipsis token,
      "▶ התחלת סט"; no "--" text anywhere.

### 10.8 Transition

- [ ] The next name is uncut on at most two lines at all three sizes; no "…" anywhere on the screen unless the
      memo is cut (then on the end side).
- [ ] Caption "הבא · תרגיל 3/6"; detail = memo, else the load.
- [ ] A reps edit shows "חזרות 9" in the top line.

### 10.9 Sync-late mark

- [ ] Hollow amber ring at the status row after 5 s without an acknowledgement, on workout screens only; gone
      once acknowledged.

### 10.10 DONE

- [ ] Green check, title, tiles: sets, time, average HR, kcal; "החזקות" for stretch; empty tiles left out.
- [ ] Hebrew tile order: sets right, time left; HR right, kcal left.
- [ ] "✓ סיום ושמירה" in green; START opens the End confirm.
- [ ] LAP shows "ביטול סט: בתפריט" in amber and the ≡ turns amber for 2 s; the check (0.265) keeps ≥ 6 px from
      the toast.
- [ ] v2 phone: LAP undoes, ↶ at BACK, no toast.
- [ ] No "START =", no "BACK" text.

### 10.11 Menus

- [ ] Centred rows, all one size (SMALL; the six-row stretch menu TINY); the selected row on a pill ≥ 5 px from
      the next row's ink; no row cut at the rim at 390 with six rows.
- [ ] First row "חזרה לאימון" (idle and DONE "חזרה"); Exit never first; destructive rows last and red.
- [ ] Rows per state match §4.3; at most 6; "מקשים" dropped first; no "סיום מנוחה" on GO or in a stretch.
- [ ] UP moves on release, DOWN on press, both stop at the ends (no wrap); START chooses; BACK closes without
      side effects; the release of the hold that opened it does nothing; taps do nothing; it closes after 10 s.
- [ ] Choosing an item that went stale shows "לא עכשיו".
- [ ] The bottom line says what START does: "▶" + the label in INK2, "✓ סיום ושמירה" in green, destructive rows
      red with no icon. On Exit during a workout the bottom line is "יציאה" and the context line shows
      "האימון ממשיך בטלפון".

### 10.12 Confirms

- [ ] Hebrew text with the "?" on the left of the last line; no English "Cancel/Confirm" in the Hebrew build.
- [ ] "ביטול" beside BACK in INK3; the action line names the result.
- [ ] START confirms; BACK returns to the menu (or DONE); UP / DOWN nope; a tap does nothing; 10 s timeout.
- [ ] A second START within 500 ms of the confirm opening does nothing (DONE: START, START does not save).
- [ ] End shows "גם ההקלטה בשעון תישמר" only while recording; Exit asks only while recording.

### 10.13 Stretch

- [ ] Hold: green ring; switch sides and prepare: sky ring with the state word in sky; paused: grey ring, INK3
      digits, "מושהה" in sky, "▶ המשך" in green.
- [ ] Switch sides and prepare digits amber in the last 5 s.
- [ ] The name is uncut; the after line reads "החלפת צד · שמאל", "הבא · …" or "החזקה אחרונה".
- [ ] ↶ at BACK and ▶| at DOWN in INK3; the ≡ at UP; none of them touches the ring or a row.
- [ ] The top line says "ימין · סט 1/2" (never a bare "1/2"); an unsided one-set stretch says "תרגיל 3/5".
- [ ] Stretch GO: GO layout, top line "עכשיו · סט 1/2", hero "30 שניות", "▶ התחלה"; the START arc is the only
      green arc; ↶ at BACK with no BACK arc; UP does nothing in READY.
- [ ] Menu undo row "ביטול החזקה אחרונה", red, last.

### 10.14 v2 screens

- [ ] READY hero uses the canonical tokens (no "80 8 × ק״ג"); "▶ התחלת סט 1".
- [ ] WORKING "✓ סיום סט"; REST chevrons edit the logged reps; ↶ at BACK, no BACK arc.
- [ ] Overtime: "חריגה" and the digits in amber, counting up.
- [ ] REST before another exercise uses the §3.8 layout with ↶; DONE: LAP undoes, ↶ shown, no toast.

### 10.15 Long names everywhere

- [ ] The 41-char Hebrew and 43-char English gallery names are never cut on GO, WORKING, the transition or
      stretch, on any device.

### 10.16 Hierarchy

- [ ] `shot-roles` classifies every GO, WORKING and REST shot correctly on all three devices.
- [ ] A person shown GO, WORKING and REST for 0.3 s at 1 m names each correctly (device check).

### 10.17 Strings

- [ ] Every id in §7.1 and §7.2 exists in both files; every id in §7.4 is gone and unused.

### 10.18 Device checks for the owner

- [ ] Hebrew tokens and "ק״ג" render on the watch as in the simulator.
- [ ] "+" and "-" render in the number fonts used for the load (the simulator's stand-in font has every glyph;
      the device number fonts may not).
- [ ] The custom menu and confirm take keys only; a tap cannot confirm; START chooses a row (KEY_ENTER reaches
      `onKey` because `onSelect` returns false while modal).
- [ ] BACK release after a held BACK does not start a set or exit.
- [ ] Legible at 1 m in daylight, on 51 mm; and on the 47 mm and 42 mm if available.

---

## 11. Review changes

An adversarial pass, as a product designer and as a Monkey C engineer, against the shots, the critique, D38
(V3-WORKOUT-UX §2.8), `ButtonMap.mc`, `MenuModel.mc`, `MainDelegate.mc`, `Session.mc`, `MainView.mc`, `Ui.mc`,
`Recorder.mc`, the tennis design and `TennisView.mc`. Widths come from the scripts in
`scratchpad/watch-redesign/review/` (`centred.py`, `glyph.py`, `menuw.py`, `kmw.py`, `lint.py`). Text widths use
the simulator's stand-in font (the shots draw with it); 416 and 390 are scaled. Each item below was confirmed,
then fixed in place.

Geometry and foundations

1. Bezel glyphs (§2.1, §2.9). ↶ and ▶| had no box size, and on ring screens their radius touched the ring (gap
   1 px at 454, 0.2 at 416, −1.3 at 390). Now box g = D/20 (22 / 20 / 19); radius cy − 34·D/454 without a ring,
   cy − 12 − pen − 6 − g/2 with one (188 / 171 / 158). ≡, ↶ and ▶| are keep-out boxes. Rows stay centred, and a
   `placeX` nudge fails the box log.
2. Status row (§2.1, §2.4, §2.10). At 0.085 the sync-late ring came within 4.2 px of the progress ring at 390
   and 6.0 at 416. Ring screens now put it at 0.095, which keeps ≥ 8 px to the ring and ≥ 11 px to the top line.
3. `Ui.inkH` (§2.3) is measured as getFontHeight × k (0.58 to 0.72). A table scaled by D/454 assumed the font
   sizes scale linearly, and they do not.
4. The colour check (§2.5) contradicted the design: it called a green START arc "a ring", and it sampled a
   downscaled image. It now runs at full resolution: 180 samples on the ring's centre circle, a centre region,
   and the green band at 0.80–0.86, with thresholds for each of GO, WORKING and REST. The GO wording now has
   START at 2 o'clock and BACK at 4.
5. Load tokens (§2.7):
   - Range: `r` is a number and is never sent as a range. If a range is ever added, it is written as ASCII
     "8-12" (an en dash breaks the bidi lint).
   - תוספת / סיוע are named as the phone's `w` (rule B3).
   - The device check now covers "+" and "-" in number fonts.
   - Chevron rule: for bodyweight the chevrons sit left of "חזרות"; the pair is the last token on the end side
     and keeps ≥ D/25 from the ≡.
6. Widths (§2.13 and every §3 reference), recomputed as centred widths with the keep-outs:
   - GO hero and WORKING clock 366 / 336 / 314.
   - REST logged, transition name and stretch name 332 / 302 / 280.
   - Rows beside the glyphs 291–300 at 454.
   - Timed WORKING ring rows measured: the old "lose 32 / 30 / 30" was short by up to 9 px.
7. Action budget (§2.9). "About 14 Hebrew characters" let "▶ התחלת הסט הבא" through, but it measures
   220 / 201 / 189 px in XTINY against 197 / 175 / 157 and fits no size. The degraded REST and the v2 LOGGED
   screen now say "▶ התחלת סט" (`StartSetFmt` through `fillSetNo(fmt, 0)`; 127 px at 390). `StartNext` is
   removed, and the rule now states measured numbers.
8. Toasts and refusals (§2.11, §3.6.4, §3.7.4):
   - The red "אין חיבור" top line now shows on every workout screen, not only REST.
   - One refusal table covers all refusals: a time guard gives a nope and no toast; an undo still waiting keeps
     its toast; `!hasRoom` shows "אין חיבור לטלפון" (`NoPhone`).
   - In all three cases the action line and the arc are INK3.

Screens

9. Connecting (§3.1). The "if the hello path exists" hedge is removed: `Session.press` already sends a hello
   while not active and `proto == OK`.
10. Update phone (§3.3). Its "▶ ניסיון חוזר" lied: on PHONE_OLD, START only redraws. The builder now sends a
    hello on PHONE_OLD (§8.2); without that change, this screen gets no action line.
11. Timed WORKING (§3.6.2). Past the target, the ring stays full green and the clock keeps counting. The
    status row is at 0.095.
12. New §3.6.5: set number unknown, for a start on the degraded REST (D38 "Set 0 never shows"):
    - the top line has no set token;
    - the action is "✓ סט בוצע";
    - the menu row is "ביטול סט";
    - the lint checks each `#` string both ways (§8.5).
13. Sync-late mark (§3.9). It also shows on the menu, the confirm and the key map while they cover a workout
    screen.
14. DONE (§3.10). The check sat 1 px from the undo toast. It is now w = 0.10 D at 0.265, ≥ 6 px from the toast.
    On a v2 phone, LAP undoes: ↶ is shown and there is no toast.
15. Stretch (§3.11):
    - The top line uses "סט 1/2", never a bare "1/2", which read as a date or a fraction. An unsided one-set
      stretch shows "תרגיל 3/5".
    - Stretch GO: the top line is "עכשיו · סט 1/2" and the START arc is the only green arc. ↶ sits at BACK with
      no BACK arc, and ▶| at DOWN. UP does nothing in READY, as in `ButtonMap.auto`.
16. v2 (§3.12). New rows for "REST before another exercise" (§3.8 layout with ↶) and DONE (LAP undoes). ↶ is a
    keep-out box.

Menus

17. Layout (§4.1):
    - Every row is SMALL, as tennis S5. Under the old "selected SMALL, others TINY", the rows jumped as the
      highlight moved.
    - One size per menu: a label that does not fit its row in SMALL makes the whole menu TINY. Only the stretch
      undo row needs it (359 px against 342 at 454; 308 against 288 at 390).
    - The pill height is inkH(SMALL) + 2·round(D/90), which keeps ≥ 5 px to the next row.
    - The bottom line follows tennis: "▶" plus the label in INK2, "✓ סיום ושמירה" in green, destructive rows red
      with no icon. Its fallback is XTINY without the icon, and it is never cut.
    - Exit during a workout: the bottom line used to show the note "האימון ממשיך בטלפון" and so did not say what
      START does. The note now replaces the context line, and the bottom line says "יציאה".
18. Items (§4.2, §4.3):
    - DONE's first row is "חזרה"; "חזרה לאימון" read like "resume".
    - GO and the stretch countdown have no "סיום מנוחה". D38 §2.8.3 lists none there, but `MenuModel.items`
      adds `I_END_REST` for every REST phase.
    - The stretch undo row is "ביטול החזקה אחרונה", not the bare "ביטול".
    - WORKING with an unknown set number shows "ביטול סט".
19. Menu keys (§4.4):
    - No wrap. With wrap, one stray UP after an accidental hold went from the safe first row to the red last
      row, and one START then undid a set.
    - The release of the press that opened the menu does nothing (`_upMenu`; BACK opens on release).
    - A tap, a touch hold, a swipe and `onMenu` do nothing while the menu is open.

Confirm and key map

20. Confirm (§5):
    - START is swallowed for 500 ms after the confirm opens. Without that, START, START on DONE (the D38
      rhythm) saved at once and the confirm did nothing.
    - The two additions to the tennis S6 shape are stated: the "?" token and the cancel verb. §9 #11 asks the
      tennis lane to align.
21. Key map (§6):
    - The first-run map lets a press act, yet its bottom line was a note. It now keeps the underlying screen's
      action line and START arc, and the note moves to the top line.
    - The modal map says "חזרה".
    - "Every press acts at once" is 275 px in XTINY and fits no row; it becomes "Presses act at once"
      (220 px).
    - BACK verb, BACK note and DOWN verb shared one band at 0.66 / 0.72 / 0.68, and the verbs overlapped by
      32 px in Hebrew at 454. They now sit at 0.61 / 0.675 / 0.745, in separate bands (gaps ≥ 5 px at 390).
    - All verbs go through `Ui.verbBox`.

Strings and builder notes

22. Strings (§7): `KeysNote` changes in English; `UndoLastHold` is new; `StartNext` is removed.
23. Session.mc, MainView.mc, MainDelegate.mc (§8.2):
    - While modal, `onSelect` returns false, as TennisDelegate does. The old "returns true" would have
      swallowed KEY_ENTER, and START could never choose a row.
    - `onHold`, `onSwipe`, `onRelease`, `onMenu` and the page behaviours return true while modal.
    - BACK is taken while modal even in idle.
    - Add `WatchUi.KEY_ENTER` to `VERIFIED_API`; no source on main uses it yet.
    - `Recorder.kcal()` becomes public.
    - `Session.press` sends a hello on PHONE_OLD.
    - The confirm gets its guard and the menu index is clamped.
24. MenuModel (§8.4):
    - `items()` takes `countdownOver` and `au`.
    - `I_BACK` gets two labels, and `I_UNDO_HOLD` is new.
    - `step()` clamps.
    - New tests: no End rest on GO or in auto pace, the clamp, and DONE's "חזרה".
25. Lint (§8.5). It runs twice, once with "3" and once with "#" removed the way `fillSetNo` does, and it now
    fails on a doubled space.
26. Box log (§8.6):
    - `NUDGE` lines fail the check.
    - `shot-roles` runs at full resolution.
    - The key map is no longer exempt from "exactly one action line".
27. Open points (§9). #7 is updated for the menu without wrap. New: #9, the timed hero "45 שניות" against the
    phone's "0:45"; #10, the REST action in INK2 (on purpose); #11, aligning the tennis confirm; #12, the
    stretch menu in TINY against a shorter label.
28. Checklist (§10) updated to match every item above, including:
    - the status row at 0.095;
    - no `NUDGE`;
    - link lost on every workout screen;
    - the unknown set;
    - the DONE check gap;
    - the menu: one size, no wrap, no End rest on GO, its bottom line;
    - the confirm guard;
    - the key map bands;
    - the stretch "סט 1/2";
    - v2 DONE;
    - "+" and "-" in the number fonts;
    - KEY_ENTER routing.

Checked and left as they are: the weight × reps order (weight on the right in Hebrew, matching the phone); "סט 3/4" (a digit
mid-line after Hebrew is safe, UAX#9 W4 / W7 / N1); the D38 action words in every manual state against
`ButtonMap.cmd`; the first menu row (always safe); fonts (system ladder only); arcs (`drawArc` with anti-alias,
pen D/42); per-frame allocation (token rows cached, preallocated points).
