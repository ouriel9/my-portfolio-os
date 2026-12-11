# T-W1: what the docs need (for the lead, at merge)

**V3-SPEC, new §7.x "Tennis on the watch": the engine**
- **The match state.** `garmin/source/Tennis.mc` holds the match state as 31 Numbers.
  - The layout is in the design's §3.2, with one change: index 15 is `S_N`, the number of log entries applied. It was reserved, and the set checkpoint index `S_CK` is set from it.
- **Log codes:** 0 is a point to me, 1 a point to the opponent, 2 a server switch.
  - The summary's `pl` packs them in base 4, 15 codes per Number, with the first code in the lowest digits.
  - `pn` is the count.
- **Set rows (`g`):** `[games me, games opp, tiebreak me, tiebreak opp, kind]`.
  - kind 0: a set won in games.
  - kind 1: won 7-6 in a tiebreak to 7.
  - kind 2: a match tiebreak to 10 (games 1-0 or 0-1).
  - kind 3: the unfinished current set. A match tiebreak in progress is `[0, 0, its points, 3]`.
- **Score text:**
  - owner first, ASCII hyphens, one space between sets;
  - kind 1 adds the loser's tiebreak points: "7-6(5)", "6-7(4)";
  - kind 2 shows the tiebreak points: "10-8";
  - kind 3 shows the set as it stood: "3-2", or "5-3" for a match tiebreak.
  - The golden cases are in `garmin/tools/fixtures/tennis-golden.json`, shared by the watch tests and the phone's formatter tests.
- **Rules worth one line each in the spec:**
  - After a 7-6 tiebreak set, the player who served first in the tiebreak receives first in the next set.
  - A match tiebreak is served first by the next server in turn.
  - Ends change after the odd games of each set (90 s rest, none after a set's first game), and at a set end when that set's game total is odd.
  - Every set end that does not end the match has a 120 s set break.
  - No changeover or set break after the deciding set.

**garmin README / GARMIN.md, the tennis key map (owner guide, with T-D)**
- **Left wrist:** UP point to me, DOWN point to the opponent, BACK undo, START short the key map for 3 s, START held 0.6 s the menu.
- **Right wrist (the format row "watch wrist"):** START me, BACK opponent, DOWN undo, UP short key map / held menu.
- **Wrist-bend guard:** START and BACK pressed together, in either order within 0.15 s, change nothing: the undo is put back, no key map shows, and a long bend never opens the menu.
- **Tests:**
  - `node garmin/tools/tennis.test.mjs` runs the engine and the 2,000-match fuzz;
  - `node garmin/tools/tennis-map.test.mjs` runs the key map;
  - both run inside `check.mjs` once the list edit in tw1-integration-notes.md is in.
