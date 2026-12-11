# Report: tennis-T-W2a-watch-screens-build

T-W2a (tennis watch screens) is done. Four shot rounds were used, the last one is tw2a-r4, and every tennis screen is clean in Hebrew and English with one weak spot: on SETUP, the English question now draws one font size smaller (details under 42 below).

Branch `tennis-tw` in /home/user/wt-tw has two signed commits on top of T-W1's f4625ec, both with the required trailers:
- **20a9b5b** "Watch tennis (T-W2a): screens, keys, run and gallery states"
- **79e166e** "Watch tennis (T-W2a): tidy the setup, format, menu and key-map screens". This is exactly the code that was photographed in tw2a-r4.

Nothing is pushed, tagged or merged. The only untracked item is a `workout-app/node_modules` symlink, which is not committed.

**Checks**
- `node tools/check.mjs` passes (Hebrew 159/159).
- `node --test tools/tennis.test.mjs tools/tennis-map.test.mjs`: 2 pass, 0 fail.
- Full suite `CI=1 npx vitest run --maxWorkers=2`: 163 files, 2386 tests, all passed.
- The app and gallery compiled in CI on every try.

## New files
All in /home/user/wt-tw/workout-app/garmin/.
- `source/TennisRun.mc`:
  - `module TennisRun`: the match, keys, storage and the hooks for T-W2b.
  - `TennisRec`: a no-op recording seam.
  - `TennisFeedback`: the haptics.
  - `TennisShots` and `GalleryTennisRec`: gallery-only.
- `source/TennisView.mc`:
  - `TennisView`: all the screens.
  - `TennisDraw.idleNote`.
  - `GalleryTennisIdle`: gallery-only.
- `source/TennisDelegate.mc`:
  - A key press acts on key-down, through `onKeyPressed` → `TennisRun.press`. It redraws in the same frame (`WatchUi.requestUpdate`) and gives its own haptic.
  - Release events (`onKeyReleased`, `onSelect`, `onBack`, `onNextPage`, `onPreviousPage`) are matched in TennisMap and swallowed.
  - `onKey` is the guarded fallback.
  - Touch, swipe, hold and `onMenu` are consumed.
- `source/TennisTxt.mc`.
- `resources/strings/tennis.xml` and `resources-heb/strings/tennis.xml`: 96 `Tn*` ids each. CI accepts separate strings files (check.mjs and the monkeyc compile both pass), so nothing was appended to the existing strings files.

The shipped app is unchanged. Nothing outside the gallery calls `TennisRun.show`, `openSetup` or `restore`, or creates `TennisView` or `TennisDelegate`. The only path to them is `TennisShots`, which is `(:gallery)`.

## Edits to existing files (all minimal and contiguous)
1. `source/Gallery.mc`, two hunks:
   - In the `_steps` array, after `"41-menu-stretch"`: one comment line and the 24 steps `"42-tn-setup"` … `"65-tn-idle-note"` (new lines ~174–199).
   - At the end of the `enter()` chain (new lines ~509–514): `} else if (name.find("-tn-") != null) { endRecording(); idle(); send(); _top = new TennisShots(_s).enter(name); }`
2. `tools/check.mjs`, one line (line 96): added `'WatchUi.KEY_ENTER'` to `VERIFIED_API`. It does not touch the lines T-W1's check-list patch changes (33 and 669).

No jungle files were changed. The watch-shots step list is the `_steps` array in Gallery.mc, so it needed no other edit.

## CI tries (watch-shots.yml, all succeeded)
| Tag | Run | Notes |
|---|---|---|
| tw2a-r1a | 48684557718 | first shots |
| tw2a-r2 | 48686948423 | |
| tw2a-r3 | 48688677227 | |
| tw2a-r4 | 48690452230 | final shots |

Each patch is about 49,000 characters. It leaves out `tools/*.test.mjs` and `tools/fixtures`, which are not part of the watch build; the full diff is about 70,000 characters, over the 60,000 limit.

## Shots
Under /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/shots-r1/:
- Final round (r4), 24 PNGs per language: `he/` and `en/`
- Contact sheets: `sheet-he.png` and `sheet-en.png`
- Earlier rounds with their sheets: `round1/`, `round2/`, `round3/`
- The whole decoded r4 gallery (136 PNGs): `raw/`

## Screen by screen (r4)
- **42 setup.** Clean in both languages, and there is now a clear gap between the format lines and "Me" / "אני".
  - Moving the question up to y .265 made the English "Who serves first?" drop one font size, so it is now the same size as "Me" and "Opponent". It still reads as the title, but the hierarchy is weaker than in Hebrew. With the shot rounds used up, I left it; a fix would be a shorter string or removing the "Tennis" top line.
  - The English format lines are in the smallest font because line 2 is long; the Hebrew lines are one size larger.
- **43 format.** Clean. All six rows use one font, and the highlighted row sits on a pill. Labels and values follow the edge of the circle, so the columns are curved on purpose rather than straight.
- **44 fail.** Clean. Red title, and a green action: "Score anyway" / "ניקוד בלי הקלטה".
- **45–48 (play, deuce, advantage, tiebreak).** Clean and very readable: a large point column, my row in green, the serve dot, and the key arcs and glyphs. The top line shows the time and heart rate in each language's order. "AD" stays in Latin letters in Hebrew too.
- **49 changeover and 50 set end.** Clean. The ring is sky blue, and the serve line sits inside the ring in a smaller font.
- **51 match point and 52 undo** (the undo line is amber). Clean.
- **53 key map and 54 right wrist.** Clean. Each verb sits next to its key, nothing overlaps, and the right-wrist map is correctly swapped.
- **55 menu.** Legible and aligned, but the densest screen: a score line, six rows and the action line. The action line repeats the highlighted item, because it names what START does.
- **56 confirm delete and 57 paused** (sky blue). Clean.
- **58 result won.** Clean. The match-tiebreak column is outlined, and the stats line is about 40 px clear of the rim.
- **59 result open.** Clean, matches the design (the "Result" label, and the arcs at UP and DOWN).
- **60–63 saved variants.** Clean. 61 uses a smaller sub line. 63 has two amber lines. In English "Sending to the phone…" keeps its ellipsis.
- **64 restore.** Clean.
- **65 idle note.** Clean: an amber line at y .2 above the logo.

## Notes for the lead
- **Key map hides the scoreboard.** The design says the scoreboard is dimmed under the key map; I hide it instead, because the dimmed board overlapped the verbs in round 1.
- **Hebrew bidi rule.** The simulator lays out every `drawText` line left to right. So no Hebrew string starts with a digit, ends with "?" or "…", or uses a maqaf. These strings were reworded:
  - TnWhoServes "מי מגיש ראשון"
  - TnBestOf3 "שלוש מערכות"
  - TnTbAt "שובר שוויון"
  - TnCfEnd "לסיים את המשחק"
  - TnCfDelete "למחוק את המשחק"
  - TnSending "נשלח לטלפון"
  - TnSavedMatch "משחק שלא הסתיים"

  Multi-set scores are drawn as separate tokens.
- **English wording.** TnNoRec is "Score anyway", and TnSavedMatch is "Unfinished match".
- **Left to T-W2b.** The check.mjs rule for TennisDelegate, and wiring the hooks into Session, MainView and the menus.
- **Docs.** Everything the docs need is in /tmp/claude-0/-home-user-my-portfolio-os/c12dfa7c-58f6-5983-9dd6-d61ed88f9a5b/scratchpad/tennis-watch/tw2a-docs-to-add.md: files, hooks, storage keys, visual language, gallery steps, the KEY_ENTER note, the Hebrew bidi rule and the try ids.
