# Tennis score keeping on the watch: design

Status: design only. Nothing in `/home/user/my-portfolio-os/workout-app` was changed.
Base: the repo at its current commit, the sync v4 design (`scratchpad/sync/design.md`, `press-table.md`), the watch critique (`scratchpad/watch-shots/critique-round1.md`) and the platform research for this task.

The owner asked for two things:
- "בטניס תעשה שמהשעון יהיה אפשר גם לקבוע ניקוד בנוסף" (keep the score from the watch, as well).
- "חשוב בשעון שיהיה ראקטיבי. ושלחיצה ישר תפעיל מה שאני רוצה שזה יפעיל" (the watch must react at once, and one press must do what I mean).

---

## 0. Summary and decisions for the owner

**The one platform fact that shapes everything**
- A Connect IQ data field inside Garmin's own Tennis activity gets no button input on a watch.
- A Connect IQ app and a native activity cannot both record.
- A glance-launched app next to a native activity times out after 1–2 minutes.
- **So to keep score with buttons, Spotter's watch app must record the match itself.** It records as a Garmin Tennis activity named "Spotter Tennis", with heart rate, calories and one lap per set. Garmin Connect gets it like any other activity.

**How it works, in one paragraph**
- On the watch: open Spotter → START (bottom line "▶ טניס") → the "who serves first?" screen → UP if I serve, DOWN if the opponent serves. The match starts with that one press.
- During play:
  - UP = point to me.
  - DOWN = point to the opponent.
  - BACK = undo the last point.
  - START held 0.6 s = match menu. A short START only shows the key map for 3 s; the keys keep their meaning, so it never changes the score.
- UP and DOWN score on every play screen. The menu is the only screen that changes what they do, and it opens only on a deliberate 0.6 s hold, which a brief wrist bend does not reach. (After review: a short-press menu turned a phantom START into a lost point, §9.)
- Every press buzzes in its own pattern and redraws the screen in the same frame. Touch is ignored.
- At match point the result screen appears by itself; START saves.
- The watch sends one small summary to the phone. It resends until the phone acknowledges it, even across watch restarts.
- The phone shows the tennis entry: "6–4 3–6 10–8 · ניצחון", sets, points won, duration, calories, and the effort from heart rate (live from the watch and/or the later Garmin import).

**Decisions the owner is asked to approve**

| # | Decision | Why |
|---|---|---|
| D-T1 | Spotter's watch app records tennis itself when the owner keeps score on the watch. This reverses D24 for tennis only. Garmin's own Tennis plus import (3.1.0) stays the route for play without score. | The platform fact above. |
| D-T2 | The tennis key map: UP me, DOWN opponent, BACK undo (all on key-down, no hold); START held 0.6 s opens the match menu, and a short START shows the key map. Touch is ignored. A format row "השעון על יד: שמאל / ימין" mirrors the map for a right-wrist watch. **Hold UP does not open the menu in tennis.** This is the one exception to owner directive 2. | UP scores on key-down, so a hold would score a point first. On the wrist the watch is worn on, a wrist bend presses the two buttons that face the hand (START and BACK on the left wrist), so those two buttons never score. The menu waits for a hold because a menu that opened on a short press would take the next scoring press. |
| D-T3 | Tennis syncs through its own acknowledged summary message (`t:"tennis"`, acknowledged with `tk`), not through the sync v4 `cs` list. | `cs` is capped at 16 entries, tied to the phone plan's `sid`, and refuses presses when full. Tennis must score with the phone far away. |
| D-T4 | First-time defaults: best of 3, advantage, tiebreak at 6–6, deciding set = match tiebreak to 10. Who serves first is asked every match. | The most common club format. |
| D-T5 | No live score on the phone in v1. The phone gets the match when it ends. | Fewer messages during play. The watch alone is the scoreboard. |

The rows get real numbers at merge (D35–D37 exist; the sync lane takes the next one).

---

## 1. Product

### 1.1 Starting a match

**From the watch (the main route)**
- Idle screen ("התחילו אימון בטלפון"): the bottom action line becomes "▶ טניס" in green. START opens the tennis setup.
  - Today START in idle only re-sends the hello. The watch still sends a hello on app start, every 15 s until the phone first answers, and when the phone reconnects. START also sends one when none is in flight, so nothing is lost.
  - On the UPDATE screen (protocol mismatch), START keeps sending the hello. Tennis can still be started from the idle menu there, because a match needs no phone.
- Idle menu (hold UP, owner directive 2): "טניס" first, then "יציאה".

**From the phone (optional helper)**
- The Activities start sheet for Tennis gets a third option next to the existing ones:
  - "בשעון עם ניקוד · ספוטר" / "On the watch with score · Spotter".
- It calls the existing `openWatchApp` (the watch asks "open Spotter?") and shows a short sheet:
  - "בשעון: START ← טניס, ואז UP אם אתם מגישים או DOWN אם היריב מגיש."
  - "On the watch: START → Tennis, then UP if you serve or DOWN if your opponent serves."
- The phone does not drive the match. A phone-chosen format is left for later.

### 1.2 Setup
- The setup screen asks one question: "מי מגיש ראשון?" (who serves first?).
- It shows the remembered format in two short lines.
- **UP = "אני"** starts the match at once with me serving. **DOWN = "יריב"** starts it at once with the opponent serving. One press.
- START = "שינוי פורמט": an in-view list. UP/DOWN move, START changes the highlighted value, BACK returns to setup and stores the format.

| Row | Values | Default |
|---|---|---|
| מערכות (sets) | 1 / 3 | 3 |
| ניקוד (scoring) | יתרון (ad) / נקודה מכרעת (no-ad) | ad |
| שובר שוויון ב־6–6 (tiebreak at 6–6) | כן / לא | yes |
| מערכה מכרעת (deciding set; only when sets = 3) | מערכה מלאה / שובר שוויון עד 10 | match tiebreak to 10 |
| סוג (type) | יחידים / זוגות (singles / doubles) | singles |
| השעון על יד (watch wrist) | שמאל / ימין (left / right) | left |

- The wrist row mirrors the key map: the two buttons that face the elbow score, and the two that face the hand get undo and the menu. On the left wrist that is UP me, DOWN opponent, BACK undo, hold START menu. On the right wrist (the watch's normal orientation) it is START me, BACK opponent, DOWN undo, hold UP menu. In both maps the upper scoring button scores the upper row.

- The format is stored on the watch (Storage `tnFmt`). Who serves first is not stored: it is the setup question.
- If the watch's vibration is off (`System.getDeviceSettings().vibrateOn` false), the setup screen's top line says "הרטט כבוי בשעון" in amber. Without vibration the owner cannot score without looking.

### 1.3 Play, pause, end, save, discard

| What | How | Notes |
|---|---|---|
| Point to me | UP | On key-down. |
| Point to opponent | DOWN | On key-down. |
| Undo | BACK | On key-down. One press undoes the last log entry (a point or a server swap), at any depth, down to the first point. |
| Key map | START, short | Shows the verbs next to the buttons for 3 s, over the scoreboard. UP, DOWN and BACK keep working while it shows. |
| Menu | START, held 0.6 s | Opens while START is still held, with a tap. Items: "חזרה למשחק", "החלפת מגיש", "השהיה", "מקשים", "סיום משחק", "מחיקת המשחק". |
| Pause | Menu → "השהיה" | Locks scoring. START resumes. The recording keeps running: a stopped CIQ session exits the app after about a minute (CIQQA-981). Pause spans are stored, and the phone's duration excludes them. |
| End early | Menu → "סיום משחק" → START to confirm | Goes to the result screen as "לא הסתיים". UP/DOWN can set won or lost. |
| Match won by the score | Automatic | The result screen appears in the same frame as the deciding point. |
| Save | START on the result screen | Also automatic after 5 minutes on the result screen with no press. |
| Back to play from the result | BACK | If the engine ended the match: undo the deciding point. If the menu ended it: resume as it was. |
| Discard | Menu → "מחיקת המשחק" → START to confirm | The FIT is discarded and nothing goes to the phone. |

### 1.4 After the match, on the phone
- The tennis entry appears in Activities as soon as the phone app is open while the watch app runs (see §5.1 for when that happens):
  - Row: "1:37 · 6–4 3–6 10–8 · ניצחון · 812 קק״ל · מאמץ 7".
  - Detail: result, score, one row per set (tiebreak points shown), points won ("78 מתוך 143"), format, duration (pauses excluded), calories, heart-rate chart and effort, source "שעון".
- Heart rate comes from two places, and the phone merges them (§5.6):
  - Live: the watch's 1 Hz stream while the phone is nearby with Spotter running.
  - Later: the Garmin import (Health Connect or a FIT file), which fills the gaps.
- Effort from heart rate (D35) works without change once either source is present.
- Garmin Connect shows a Tennis activity "Spotter Tennis" with time, HR, calories and one lap per set. It does not show the score: developer fields of a sideloaded app are hidden there (§4.4).

---

## 2. Watch UX

### 2.1 Principles
1. **One map for the whole match.** UP is always me, DOWN is always the opponent and BACK is always undo, on PLAY and on every overlay of PLAY (toasts, the changeover, the key map, the first-3-s labels). The menu is the one screen where UP and DOWN move a highlight, and only a 0.6 s hold of START opens it. (Mirrored for the right wrist, §1.2.)
2. **Key-down acts.** Scoring and undo fire on `onKeyPressed`, not on release, so the response does not wait for the finger.
3. **Nothing changes silently.** Every state change has its own buzz. A press that is refused gets the short "nope" buzz. Silence means "look at the watch".
4. **Touch is ignored on all tennis screens.** Sweat, a towel or a sleeve cannot score.
5. **No long presses for scoring or undo.** Only the menu is behind a hold, because the menu changes what UP and DOWN do and a phantom press must not reach it.
6. **The screen follows the press in the same frame.** The key handler runs the engine (O(1) per point), starts the buzz and calls `requestUpdate()`. Storage, FIT laps and messages wait for the next tick.
7. **One press, one action.** Each physical press acts once, whatever mix of `onKeyPressed`, `onKeyReleased`, behaviours and `onKey` the firmware delivers for it (the pairing rule in the delegate wiring below). Leaving tennis for the idle screen waits until that press's release events are done, so they never reach MainDelegate.

### 2.2 The button map and why it suits the court

epix Pro 51 mm (454 px): START at about 2 o'clock, BACK at about 4, UP at 9, DOWN at about 8. LIGHT (10 o'clock) is not available to apps.

| Key | Play | Why |
|---|---|---|
| UP (left, 9 o'clock) | Point to me | The upper button scores the upper row (my row). |
| DOWN (left, 8 o'clock) | Point to opponent | The lower button scores the lower row. |
| BACK (right, 4 o'clock) | Undo | Undo is always one press away, the job score apps usually give BACK. |
| START (right, 2 o'clock) | Short: key map for 3 s. Held 0.6 s: match menu | Neither changes the score, and the menu needs a deliberate hold. |

**Why this minimises wrong presses**
- **The scoring keys sit on the elbow side.** On a left-wrist watch, START and BACK face the back of the hand. Bending the wrist (serve toss, two-handed backhand, leaning on the racket) presses those two. UP and DOWN are on the elbow side, which the wrist does not reach. A phantom press therefore can undo a point or show the key map, but cannot add a point. For a right-wrist watch, the wrist row of the format list mirrors the map (§1.2).
- **A phantom START cannot take a scoring press.** A short START only shows the key map, and UP and DOWN keep scoring under it. The first design opened the menu on a short START, so a wrist bend mid-rally made the next UP move a highlight instead of scoring.
- **Wrist-bend guard.** A bend often presses START and BACK together. If START goes down while BACK is down, or less than 150 ms after a BACK key-down that undid a point, that undo is reverted. The log still holds the entry, so this is a redo of one entry. The press gets "nope", and no toast stays. TennisRun handles it; a Node test covers it.
- **A phantom undo is felt and recoverable.** It has its own strong long buzz with no tick in front (§2.5) and an amber top line, "בוטלה נקודה · לי" (undid my point). Pressing the same scoring key once restores it.
- **No looking needed.** Upper button = me, lower button = them, a fixed mapping that the fingers learn. One tick means "point to me", two ticks "point to them", and a longer tail means game, set or match.
- **Gloves and sweat.** Physical buttons work through both; touch is ignored.
- **Display asleep.** On some AMOLED settings the first press may only wake the screen. The missing buzz tells the owner to press again. This is device check C4 (§7.5); the fix is the watch's "always on during activity" setting.
- **Auto-lock.** The watch's own "Auto Lock during activity" must not lock buttons (device check C13). "Lock touch only" is fine.

**Keys on the other tennis screens** (pure table `TennisMap.mc`, tested in Node)

The table uses the left-wrist map. TennisMap takes the wrist flag and swaps the physical keys: START↔UP and BACK↔DOWN on the right wrist. The tests run every row in both maps.

| Screen | UP | DOWN | START | BACK |
|---|---|---|---|---|
| SETUP | Start, I serve | Start, opponent serves | Format list | Back to idle (deferred pop) |
| FORMAT | Previous row | Next row | Change value | Store, back to setup |
| PLAY (and its overlays) | Point me | Point opponent | Short: key map 3 s. Held 0.6 s: menu | Undo (nope if nothing to undo) |
| MENU | Previous item | Next item | Choose | Close → PLAY |
| CONFIRM (end or delete) | nope | nope | Confirm | Cancel → MENU |
| PAUSED | nope | nope | Resume | nope |
| RESULT | Previous result (unfinished only, else nope) | Next result | Save | Back into play (§1.3) |
| SAVED | Idle (deferred pop) | Idle | Idle | Idle |
| RESTORE | Previous item | Next item | Choose | Later: idle, match kept (deferred pop) |
| FAIL | nope | nope | Score without recording | Back to setup |

- No row has an empty cell: every press either acts or buzzes "nope". A test checks this.
- KEYS is no longer a screen. The menu item "מקשים" shows the PLAY key-map overlay for 5 s.
- MENU closes by itself after 10 s without a press, and CONFIRM cancels to PLAY after 10 s.
- "Held 0.6 s" is detected on Session's 250 ms tick, so the menu opens 0.6–0.85 s after START goes down, while START is still held, with a tap. Any release event for START (`onKeyReleased`, `onSelect`, `onKey`) before that time ends the hold and shows the key map instead. On the left wrist the hold applies to START only; on the right wrist it moves to UP.

**Delegate wiring (`TennisDelegate.mc`, a `BehaviorDelegate`)**

The firmware may deliver a press as `onKeyPressed`, then on release `onKeyReleased`, a behaviour, and `onKey` when the behaviour returns false. The order around the release differs by firmware (see MainDelegate's comments). A behaviour that returns true hides the low-level event that would follow it. The rules:
- **Acting path.** `onKeyPressed(KEY_UP | KEY_DOWN | KEY_ESC | KEY_ENTER)` → `_down[key] = true`, `_seenPress[key] = true` (app-wide), then `TennisRun.press(key)`. Returns true.
- **Release events of the same press.** `onKeyReleased` returns false, so the behaviour and `onKey` still follow. It ends a START hold.
  - `onSelect`, `onBack`, `onNextPage` and `onPreviousPage` return false. They pass on to `onKey` for a button, or to `onTap`/`onSwipe` for touch.
  - `onMenu` returns true and does nothing: hold UP has already scored on key-down.
- **`onKey(key)` (pairing).** If `_down[key]` is set, clear it and return true: this is the release of a press that already acted. Otherwise it acts as the fallback for firmware that never sends `onKeyPressed`, but only when `_seenPress[key]` is false and at least 400 ms have passed since TennisView became the top view. Otherwise it returns true without acting: a leftover release of the press that opened tennis.
- **Touch.** `onTap`, `onSwipe`, `onHold` and `onRelease` return true and do nothing. A tap's `onSelect` returns false and ends in `onTap`; an edge swipe's `onBack` ends in `onSwipe`. Nothing pops the view.
- **BACK never pops the view by itself.** `onKey(KEY_ESC)` always returns true. Only TennisRun leaves tennis.
- **Deferred exit.** Leaving tennis for idle (BACK on SETUP; any key on SAVED; "later" on RESTORE) does not pop in the key handler. It sets `_leaveAt = now + 300`, and the tick pops when `now ≥ _leaveAt` and no tennis key is down, or 1.5 s after the press at the latest. The release events of that press therefore all reach TennisDelegate.
  - Without this, MainDelegate would get them. In idle, its `escKey()` returns false, which exits the app; its `onSelect` would reopen tennis setup.
  - The buzz and the screen change happen at once; only the pop waits.
- **Entering tennis** from MainDelegate's `onSelect` (idle START) pushes TennisView. Any leftover release events of that START reach TennisDelegate with `_down` unset and are swallowed by the 400 ms rule.
- New allowlist entry: `WatchUi.KEY_ENTER`.
- There is no CIQ API to turn touch off. Ignoring every touch callback is the only tool. Device check C9: a towel over the screen scores nothing.
- **check.mjs rule (new, T-W2b):** in `TennisDelegate.mc`, `TennisRun.press` is called only in `onKeyPressed` and in the guarded fallback in `onKey`.

### 2.3 Visual language (from the critique)

| Role | Colour | Used for |
|---|---|---|
| Me / go / success | green `Ui.GO` 0x4CC779 | My score row, the UP arc, "ניצחון", "✓ שמירה", "▶" actions |
| Opponent / text | ink 0xF0EEEA | Opponent row, the DOWN arc, "הפסד" (never red) |
| Rest | sky blue #7DD3F8 | Changeover ring and "החלפת צדדים", PAUSED |
| Warning | amber `Ui.ACCENT` 0xF6D236 | Undo toast, vibration off, sync waiting too long |
| Error | red `Ui.DANGER` 0xF45249 | Recording failed, delete confirm, the rec dot |
| Secondary | `INK2` / `INK3` | Format lines, time, HR, completed sets |

- One bottom action line per screen, centred at y 0.83, coloured by its action. On PLAY the bottom line carries the serve instead ("מגיש: אני · ימין"), because START's job never changes there; START's menu glyph on the bezel ("hold") covers the action rule.
- Nothing within 8 px of the rim. Text widths come from `Ui.room(y)` and `Ui.fit`, as MainView does.
- Hebrew first, English the same layout.
- **Numbers never go through bidi.** Every number is its own `drawText` (or a token in `Ui.span`). Score dashes on the watch are ASCII "-" or a drawn line, never "–" (the font may lack it; the CI screenshot checks it).
  - A single "6-4" survives an RTL line, because a hyphen-minus between two digits joins them into one number run (UAX #9, W4).
  - A string of several sets such as "6-4 3-2 30-15" does not survive: in a Hebrew line the spaces take the RTL direction, and it shows as "30-15 3-2 6-4". So every multi-set score (the menu's top line, PAUSED, RESTORE, the RESULT rows) is drawn as separate set tokens, placed left to right by x. It is never one string.
  - The he screenshot review reads the golden "6-4 3-6 10-8" in that order on every screen that shows it.
- The scoreboard reads left to right in both languages, as on any court scoreboard.

### 2.4 Screens (454 px round; y and x as fractions of the size)

**S1. Idle (MainView, redesign lane)**
- Unchanged except the bottom action line "▶ טניס" (green) at y 0.83, and the START cue.
- Hook size: about 3 lines in MainView, done by the redesign lane or with its agreement.

**S2. Setup ("מי מגיש ראשון?")**
```
             טניס                     top line y 0.165, INK2 (amber "הרטט כבוי בשעון" if vibration off)
        מי מגיש ראשון?                y 0.30, FONT_MEDIUM, INK
     3 מערכות · יתרון                 y 0.43, FONT_SMALL, INK2 (number drawn apart)
  שובר ב־6-6 · מכרעת עד 10            y 0.52, FONT_SMALL, INK2
 אני ◀ (green arc at UP)              label x≈0.12, y 0.50 (UP, 9 o'clock)
 יריב ◀ (white arc at DOWN)           label x≈0.16, y 0.70 (DOWN, 8 o'clock)
          ▶ שינוי פורמט               y 0.83, INK2
```
- For doubles the labels read "אנחנו" / "הם".
- The two labels at UP and DOWN are the main action of this screen, drawn next to their buttons.

**S3. Format list**
- Six rows (the wrist row added) at y 0.27–0.72 (step 0.09), FONT_SMALL, label and value as separate draws.
- The highlighted row sits on a TRACK pill.
- Bottom line: "▶ שינוי" (INK2). BACK stores the format.

**S4. Play (the scoreboard)**
```
                 ●                     rec dot y 0.085 (red; hollow when not recording)
          1:12:40 · ♥ 142              top line y 0.165, FONT_TINY, INK3 (status takes it, see below)
  ●   6  3   4    40                   my row, centre y 0.38, green
  ─────────────────────                divider y 0.50, INK3, x 0.20–0.80
      4  6   2    15                   opponent row, centre y 0.62, ink
         מגיש: אני · ימין              serve line y 0.83, FONT_TINY, INK2
```
- Columns, left to right:
  - Completed sets at x 0.20 and 0.29: numberMild (48 px), INK3. The set winner's number is INK2.
  - Current games at x 0.44: numberMedium (59 px).
  - Points at x 0.68: numberHot (81 px). Values "0", "15", "30", "40". Advantage shows "AD" in FONT_LARGE on the leading row, with "40" on the other row. In a tiebreak the points are plain numbers.
- During a match tiebreak the games column is hidden and the tiebreak points use the points column.
- **Serve dot** (radius 9) on the server's row, on the side of the court half they serve from: x 0.10 for the left (ad) court, x 0.90 for the right (deuce) court. The serve line repeats it in words:
  - "מגיש: אני · ימין" / "Serving: me · right".
  - At a no-ad deciding point the side is the receiver's choice: "מגיש: יריב · בחירת המקבל".
  - Doubles: "מגישים: אנחנו".
- **Bezel marks** (they follow the wrist map):
  - a green arc at UP;
  - a white arc at DOWN;
  - an undo glyph ↶ (INK2) at BACK;
  - a menu glyph (`Ui.menuSign`) at START.
  - For the first 3 s of a match, after a short START and from the menu's "מקשים", the four verbs are drawn next to them: "נקודה לי", "נקודה ליריב", "ביטול", and "החזקה: תפריט" (hold: menu). The keys work normally while they show.
- **Top line, highest priority first:**

| Status | Text (he / en) | Colour | How long |
|---|---|---|---|
| Undo toast | "בוטלה נקודה · לי" / "Undid · my point" (also "· ליריב", "· החלפת מגיש") | amber | 3 s |
| Set end | "מערכה 1 שלך · 6-4" / "Set 1 yours · 6-4" (or "של היריב") | green / ink | 4 s |
| Changeover | "החלפת צדדים" / "Change ends" | sky blue | Until the next point or the end of the rest |
| Match point | "נקודת משחק" / "Match point" | green if mine, ink if theirs | While true |
| Set point | "נקודת מערכה" / "Set point" | green / ink | While true |
| No-ad deciding point | "נקודה מכרעת" / "Deciding point" | ink | While true |
| Advantage | "יתרון לי" / "יתרון ליריב" | green / ink | While true |
| Deuce | "שוויון" / "Deuce" | ink | While true |
| Tiebreak | "שובר שוויון · עד 7" / "שובר שוויון מכריע · עד 10" | INK2 | While true |
| Default | elapsed moving time · ♥ HR | INK3 | — |

- **Changeover ring:** a sky-blue arc 6 px inside the rim counts down 90 s, or 120 s at a set break. It is passive, with no buzz.
  - Rules: no rest after the first game of a set; no rest at tiebreak end changes. In those cases the text shows without the ring.
  - The next point press clears it.

**S5. Menu (in-view list, not Menu2)**
- Six rows at y 0.27–0.72 (step 0.09), FONT_SMALL:
  1. חזרה למשחק (back to match)
  2. החלפת מגיש (switch server)
  3. השהיה (pause)
  4. מקשים (keys)
  5. סיום משחק (end match)
  6. מחיקת המשחק (delete match)
- Top line: the score in INK3 as set tokens (for example 6-4 · 3-2 · 30-15, drawn left to right, §2.3).
- Bottom line: the highlighted verb, coloured by role. "מחיקת המשחק" is red; the others are INK2.
- Opens on a 0.6 s hold of START, with a tap buzz. The release of that hold is swallowed. Closes after 10 s without a press.
- It is drawn by TennisView, not `WatchUi.Menu2`, for three reasons:
  - it opens while START is held, with no release leaking into it (Session needs `MENU_DELAY_MS` for Menu2);
  - it can close itself;
  - it follows the new visual language.

**S6. Confirm**
- End: "לסיים את המשחק?" (INK), bottom "✓ סיום" (green).
- Delete: "למחוק את המשחק?" (red) and "ההקלטה לא תישמר" (INK2), bottom "מחיקה" (red).
- START confirms. BACK goes back to the menu.

**S7. Paused**
- Big "מושהה" (sky blue, y 0.40), "ההקלטה ממשיכה" (INK2, y 0.52), the score in INK3 at y 0.64, bottom "▶ המשך" (green).
- Scoring keys buzz "nope".

**S8. Key map (an overlay of PLAY, not a screen)**
- It shows after a short START (3 s) and from the menu's "מקשים" (5 s). The verbs are drawn next to each button, as in the first 3 s of play.
- Centre text, over a dimmed scoreboard: "המגע כבוי במשחק" (touch is off during the match).
- UP, DOWN and BACK act as on PLAY, and a scoring press closes the overlay.

**S9. Result**
```
             ניצחון                    y 0.22, FONT_LARGE, green (הפסד: ink; לא הסתיים: INK2)
         6    3    10                  my games per set, y 0.38, numberMild
         4    6    8                   opponent games per set, y 0.50, numberMild
                                       a 7-6 set shows the loser's tiebreak points small (FONT_XTINY) beside the 6
                                       the match-tiebreak column has a thin outline
     1:37:12 · ♥ 141/178 · 812         y 0.65, FONT_TINY, INK2, tokens drawn apart, "kcal" as a word
            ✓ שמירה                    y 0.83, green
```
- Unfinished only: UP/DOWN cycle "לא הסתיים → ניצחון → הפסד", with the arcs at UP and DOWN and the label "תוצאה".

**S10. Saved**
- "✓ נשמר בשעון" (green, y 0.40) when every part's `save()` returned true.
- When a save failed (`rec failed err:save`): "ההקלטה לא נשמרה" (red, y 0.40) with "הניקוד נשמר ויישלח לטלפון" (INK2, y 0.47). The summary carries `fs:0` for that part, and the phone then shows no "waiting for the Garmin import" hint for it.
- Sync line (y 0.55):
  - "נשלח לטלפון…" (INK2);
  - then "✓ בטלפון" (green);
  - or, after 20 s without an acknowledgement, "יסונכרן כשהטלפון יתחבר" with "פתחו את ספוטר בטלפון" below (amber).
- Bottom "סיום" (INK2). Any key, or 60 s, → idle.
- While the saved screen or idle is up, pending summaries keep being sent.

**S11. Restore (after the app was closed mid-match)**
- Top line "טניס"; "המשחק נשמר בשעון" (y 0.30); the score as tokens (y 0.42).
- List (y 0.58 / 0.67 / 0.76):
  1. "המשך" (continue; default)
  2. "סיום ושמירה" (end and save)
  3. "מחיקה" (delete)
- Bottom line = the highlighted verb ("▶ המשך" green / "✓ סיום ושמירה" green / "מחיקה" red).
- "המשך" starts a new recording part (§4.3). After 12 hours the default item becomes "סיום ושמירה".

**S12. Fail (the recording could not start)**
- "לא ניתן להקליט" (red), "אפשר לנקד בלי הקלטה" (INK2), bottom "▶ ניקוד בלי הקלטה" (green).
- START plays the match without a FIT. The summary still goes to the phone.

### 2.5 Haptics (Attention.vibrate, all skipped when `vibrateOn` is false)

| Event | Pattern (duty %, ms) | Felt as |
|---|---|---|
| Point to me | (70, 60) | one tick |
| Point to opponent | (70, 60), (0, 90), (70, 60) | two ticks |
| Game | the point pattern, then (0, 150), (100, 250) | ticks + one long |
| Set | the point pattern, then (0, 150), (100, 250), (0, 120), (100, 250) | ticks + two long |
| Match | the point pattern, then (0, 150), (100, 600) | ticks + very long |
| Undo | (100, 400) | one strong long buzz with no tick in front: unlike any point, and strong enough to feel mid-rally (it is the phantom-press alarm) |
| Switch server | (70, 60) ×3 with 60 ms gaps | three ticks |
| Refused ("nope") | Feedback's nope: (25, 30) ×3, 60 ms gaps | weak triple |
| Match start | (100, 300) | one firm buzz |
| Menu open (at the hold), key map, pause, resume, format change | Feedback tap (40, 40) | light |
| Changeover | none | — |

- A new pattern replaces one still playing (Attention.vibrate cancels the previous one), so quick presses never queue buzzes.

- Patterns live in `TennisFeedback` functions inside `TennisRun.mc`, so W1's `Feedback.mc` is not touched. They reuse `Feedback.nope()` once W1 has merged.
- Device check C6: told apart while moving.

### 2.6 Reactivity budget
- **Key-down → screen:**
  - `TennisRun.press` runs `Tennis.apply` (O(1)) and caches the derived texts: the status, at most two simulated points on a copied state.
  - It starts the vibration and calls `WatchUi.requestUpdate()`.
  - `onUpdate` only draws cached values. No Storage, FIT, string building from resources or Link work in the handler.
- **Undo:** replay from the last set checkpoint, at most one set (about 150 log entries), well under the 240,000 watchdog count.
- **Next tick (Session's 250 ms timer, forwarded):**
  - write `tnLive`, at most once a second;
  - add a pending lap;
  - send messages through Link.
- **Targets:** point ≤ 20 ms handler time; undo ≤ 60 ms; measured with `System.getTimer()` in a debug build (simulator), then confirmed on the device (check C5b).

---

## 3. Scoring engine: `garmin/source/Tennis.mc` (pure module)

### 3.1 Constraints
- Must load in Node through `garmin/tools/mc-module.mjs`:
  - no `and`/`or`/`has`/`instanceof`/`new`;
  - no method calls except `.add` and calls into its own or other loaded modules;
  - no explicit local types;
  - no integer `/` (JavaScript would not truncate). `%` on non-negative numbers is fine.
- Arrays are literals grown with `.add`. Strings are built with `"" + n`.
- No Toybox use at all.

### 3.2 Data

**Format `fmt` (array)**

| Index | Name | Values |
|---|---|---|
| `F_SETS = 0` | sets | 1 or 3 |
| `F_AD = 1` | ad | 1 ad, 0 no-ad |
| `F_TB = 2` | tiebreak at 6–6 | 1 / 0 |
| `F_MTB = 3` | deciding set is a match tiebreak to 10 | 1 / 0; only used when sets = 3 |
| `F_FIRST = 4` | first server | 0 me, 1 opponent |
| `F_DBL = 5` | doubles | 1 / 0 |

The wrist flag is not part of `fmt`: it changes only the key map, so it lives in `tnFmt` and TennisMap, never in the engine, the summary or the FIT.

**State `st`** (one fixed array of `LEN = 31` Numbers; `ME = 0`, `OPP = 1`)

| Index | Meaning |
|---|---|
| `S_SM 0`, `S_SO 1` | Sets won |
| `S_GM 2`, `S_GO 3` | Games in the current set |
| `S_PM 4`, `S_PO 5` | Points in the current game or tiebreak |
| `S_TB 6` | 0 none, 1 tiebreak to 7, 2 match tiebreak to 10 |
| `S_TBF 7` | Who served the first point of the current tiebreak |
| `S_SRV 8` | Who serves the current game (during a tiebreak it equals `S_TBF`) |
| `S_SET 9` | Current set index, from 0 |
| `S_DONE 10` | 1 when the match is over |
| `S_WIN 11` | -1, 0 me, 1 opponent |
| `S_TPM 12`, `S_TPO 13` | Total points won |
| `S_CK 14` | Log length at the start of the current set (checkpoint index) |
| `S_RSV 15` | Reserved |
| `H0 16` … `30` | History, 3 sets × 5: `[gm, go, tbm, tbo, kind]`; kind 0 normal, 1 set won in a 7-point tiebreak, 2 match tiebreak |

**Log codes:** `L_ME 0`, `L_OPP 1`, `L_SWAP 2` (switch server).

**Events** (bit flags returned by `apply`):

| Flag | Value | Flag | Value |
|---|---|---|---|
| `E_POINT` | 1 | `E_ENDS` (change ends) | 32 |
| `E_GAME` | 2 | `E_SWAP` | 64 |
| `E_SET` | 4 | `E_REFUSED` | 128 |
| `E_MATCH` | 8 | `E_MTB` | 256 |
| `E_TB` (a tiebreak began) | 16 | `E_REST` (changeover with a rest) | 512 |
| | | `E_SETBREAK` | 1024 |

### 3.3 Rules (exact)

**Point to `w`** (`o` = the other). If `S_DONE` is set → return `E_REFUSED`; nothing changes. Otherwise add 1 to `P[w]` and `TP[w]`.

**Regular game (`S_TB == 0`)**
- Ad: the game is won when `P[w] ≥ 4` and `P[w] − P[o] ≥ 2`.
- No-ad: the game is won when `P[w] ≥ 4`. At 3–3 the next point decides.
- Display: when both have at least 3 points:
  - equal → "40"/"40", status deuce (ad) or deciding point (no-ad);
  - one ahead → "AD" for the leader, "40" for the other.
  - Otherwise the labels are 0/15/30/40 by index. Points may grow past 4 in long deuce games; only the difference matters.
- Game won:
  - `G[w]++`; points reset;
  - the server flips (`S_SRV = 1 − S_SRV`);
  - then the set check.

**Set check (regular set)**
- `G[w] ≥ 6` and `G[w] − G[o] ≥ 2` → set won (6–4, 7–5).
- Else if the format has tiebreaks and `G[w] == 6` and `G[o] == 6` → start the tiebreak:
  - `S_TB = 1`;
  - `S_TBF = S_SRV` (the player whose turn it is to serve);
  - return `E_TB`.
- Without tiebreaks the set goes on until someone leads by 2.

**Tiebreak (`S_TB` = 1 to 7, 2 to 10)**
- Won when `P[w] ≥ target` and `P[w] − P[o] ≥ 2`.
- Server of point index `k = P[0] + P[1]` (before the point): `((k + 1) % 4 < 2) ? S_TBF : 1 − S_TBF`. This gives A, B, B, A, A, B, B, …
- Side of point `k`: right (deuce court) when `k` is even, otherwise left.
- After a point, if `(P[0] + P[1]) % 6 == 0` and the tiebreak goes on → `E_ENDS` (no rest).
- 7-point tiebreak won:
  - `G[w]++` (7–6);
  - history `[7 or 6, …, tbm, tbo, 1]`;
  - `S_SRV = 1 − S_TBF`: the player who served first in the tiebreak receives first in the next set. This is assigned, not flipped, and it happens before "set won", so a match tiebreak that follows reads the right server;
  - then set won.
- The tiebreak's own `E_ENDS` after every 6 points is not raised on its last point: that point ends the set, and the set rule below decides (13 games: change ends, with the set break).
- Match tiebreak won:
  - `S[w]++`;
  - history `[1, 0, tbm, tbo, 2]` (or `[0, 1, …]`);
  - match over.

**Set won**
- `S[w]++`; history appended; games and points reset; `S_SET++`; `S_CK` = log length after this point. Return `E_SET`.
- **Match over** when `S[w] == 1` (best of 1) or `S[w] == 2` (best of 3): `S_DONE = 1`, `S_WIN = w`, return `E_MATCH`.
- **Match tiebreak start:** sets 1–1, sets = 3 and `F_MTB = 1` → `S_TB = 2` at once. `S_TBF = S_SRV` (the next server in the alternation). Return `E_MTB`.
- **Ends:** at a set end the players change ends when that set's game total is odd (a 7–6 set counts 13). Every set end not ending the match also has a set break (`E_SETBREAK`, 120 s).

**Change of ends after a game inside a set**
- When the set's game total becomes odd → `E_ENDS`, plus `E_REST` unless the total is 1. There is no rest after the first game of a set.
- This rule runs only when the game did not end the set. A set-ending game gets the set rule above only, so `E_REST` and `E_SETBREAK` never come together. `rest(events)` gives 3 (set break) before 2.
- After 6–3 the players change ends at the set break and again after game 1 of the next set (ITF rule 10: odd games are counted per set). The tests hold both.

**Switch server (`L_SWAP`)**
- `S_SRV = 1 − S_SRV`. During a tiebreak `S_TBF` flips as well, so the computed sequence stays consistent. Returns `E_SWAP`.
- It is a log entry, so undo and replay keep it.

**Side outside tiebreaks**
- Right (deuce court) when `P[0] + P[1]` is even.
- At a no-ad deciding point (3–3) the side is the receiver's choice (`side()` returns 2).

**Doubles**
- The engine tracks the team serving. Which partner serves is not tracked in v1.

### 3.4 API

| Function | Returns / does |
|---|---|
| `init(fmt)` | A fresh `st` (31 zeros, `S_WIN = −1`, `S_SRV = fmt[F_FIRST]`) |
| `apply(fmt, st, code)` | Mutates `st`; returns events |
| `copy(st)` | A copy of `st` |
| `replay(fmt, st, log, from, n)` | Applies `log[from..n)` to `st`; returns `st` (the caller passes a copy of a checkpoint or `init`) |
| `server(st)` | 0 / 1 for the next point |
| `side(st)` | 0 right, 1 left, 2 receiver's choice |
| `pointText(fmt, st, who)` | "0", "15", "30", "40", "AD", or a number |
| `status(fmt, st)` | `ST_NONE`, `ST_DEUCE`, `ST_ADV_ME`, `ST_ADV_OPP`, `ST_DECIDING`, `ST_TB7`, `ST_TB10` |
| `pressure(fmt, st, who)` | 0 none, 1 game point, 2 set point, 3 match point: `apply` on a copy, then read the events |
| `rest(events)` | 0 none, 1 change ends without rest, 2 rest 90 s, 3 set break 120 s |
| `result(st)` | 0 unfinished, 1 won, 2 lost |
| `sets(st)` | The history rows, plus the current set as kind 3 when it has games and the match is not over |
| `pack(log, n)` / `unpack(packed, n)` | Base 4, 15 codes per Number (4^15 − 1 < 2^31). Packed with a running multiplier. Unpacking uses only exact divisions, `(p − p % m) / m`, which give the same result in Monkey C and in JavaScript (the W2a `Clock.div` trick). |

### 3.5 Undo and checkpoints (in `TennisRun`, not pure)
- `TennisRun` keeps:
  - `_log` (array of codes);
  - `_n` (logical length);
  - `_cks` (a list of `[logIndex, copy(st)]` taken at each set start, at most 3).
- **Undo:**
  - `_n−1`;
  - drop checkpoints whose index is greater than `_n`;
  - `st = Tennis.replay(fmt, copy(lastCheckpoint), _log, ckIndex, _n)`.
- **A new entry after an undo** overwrites `_log[_n]` (the redo branch is lost). The same key gives the point back.
- **Redo of one entry** (only for the wrist-bend guard, §2.2): `_n + 1` and the same replay. The entry is still at `_log[_n]`.
- **What the screen shows after an undo** is derived again from the replay: `replay` returns the events of the last entry it applied.
  - If those events hold `E_ENDS`, "החלפת צדדים" shows again, without the ring.
  - The set-end toast, the match-point line and the other statuses are recomputed from the state.
  - A changeover ring that was running is cleared.
- **Undo across a boundary:**
  - Undoing the first point of a game restores the previous game's last point, with the server flipped back.
  - Undoing the set-winning point drops the next set's checkpoint and replays the previous set. The lap for a set is added only at the first point of the next set (§4.3), so a plain undo of the set point never leaves a wrong lap.
  - A lap already in the FIT cannot be removed. Undoing back past the first point of the next set as well therefore leaves that lap in place, and `_lappedSet` keeps it from being added twice. Lap 1 then ends early in Garmin's laps table.
    - The summary is right regardless.
    - The FIT's per-set fields may be off for that set, which matters only when the score is recovered from FIT alone (§5.6).
  - Undoing the deciding point of the match clears `S_DONE` and returns from RESULT to PLAY.
- **A test checks** that a checkpoint replay always equals a full replay from `init`.

### 3.6 Test plan (`garmin/tools/tennis.test.mjs`, `tennis-map.test.mjs`)
All cases go through `loadModule('source/Tennis.mc', 'Tennis')`.

**Games**
1. Love game: 4 × ME → games 1–0, points 0–0, server flipped, events `E_POINT|E_GAME|E_ENDS`, no `E_REST` (game 1).
2. Labels: 0, 15, 30, 40; 3–3 ad → "40"/"40", `ST_DEUCE`; ME → "AD"/"40", `ST_ADV_ME`; OPP → deuce; ME, ME → game.
3. No-ad: 3–3 → `ST_DECIDING`, side 2; OPP → game to the opponent.

**Sets**
4. Set 6–4 → `E_SET`; history `[6,4,0,0,0]`; game total 10 even → no `E_ENDS` at the set end; `E_SETBREAK`.
5. 6–3 → `E_ENDS|E_SETBREAK` and never `E_REST`. Then game 1 of set 2 → `E_ENDS` without `E_REST`. 6–5 is not a set; 7–5 is.
6. Change ends after games 1, 3, 5 …; `E_REST` after 3, 5, 7, not after 1.

**Tiebreaks**
7. Tiebreak at 6–6:
   - `E_TB`; `S_TBF` = the scheduled server;
   - servers for k = 0..8: A B B A A B B A A;
   - sides R L R L …;
   - `E_ENDS` after 6 and 12 points;
   - 7–5 → set 7–6, history `[7,6,7,5,1]`, events `E_SET|E_ENDS|E_SETBREAK` (13 games), no `E_REST`;
   - next set's first server = `1 − TBF`;
   - set 2 won 7–6 in a tiebreak, sets 1–1 with MTB → the match tiebreak's first server is `1 − TBF` of set 2's tiebreak.
8. Tiebreak 8–6, 12–10: no early win at 7–6.
9. Tiebreaks off: 6–6 goes on; 7–6 is not a set; 8–6 is.
10. Match tiebreak:
    - sets 1–1 with MTB → `E_MTB`, `S_TB = 2`, `S_TBF` = the next server;
    - 9–8 is not a win; 10–8 → match over, `S_WIN`, history `[1,0,10,8,2]`;
    - 10–9 goes on; 12–10 wins.

**Match length**
11. Best of 1: one set ends the match.
12. Best of 3 without MTB: 2–0 ends; 1–1 → set 3 is a normal set (with a tiebreak at 6–6 when on).
13. Points after the match → `E_REFUSED`, state unchanged.

**Server swap and undo**
14. Swap mid-game flips the server; undo of the swap restores it; a swap inside a tiebreak keeps the A B B A pattern from the new first server.
15. Undo across a game, a set and the match end (`S_DONE` back to 0) equals a fresh replay. Undo of the first point after a changeover gives back events with `E_ENDS` (the text shows again, without the ring).
15b. No-ad doubles at 3–3: `side()` gives 2; the deciding point ends the game for either side. Ad at 5–5 points (long deuce): "40"/"40", `ST_DEUCE`, side right.
16. Fuzz (seeded, 2,000 matches of random codes with about 10% undos), for every step:
    - checkpoint replay == full replay;
    - `TP` sums == the number of point codes;
    - games ≤ 7 with tiebreaks on;
    - sets ≤ 2;
    - `S_DONE` implies a winner.

**Pressure**
17. 40–0 on my serve → game point; 5–4 40–30 → set point; deciding set 5–4 40–30 → match point; tiebreak 6–5 → set point; MTB 9–8 → match point; the opponent's equivalents.

**Packing and labels**
18. `pack`/`unpack` round trip for n = 0, 1, 14, 15, 16, 400.
19. `pointText` in a tiebreak gives plain numbers; `sets()` adds the current set as kind 3.

**Cross-language golden**
20. A fixed log → `sets()` → the JS `formatScore` from `src/core/tennisScore.ts` → "6-4 3-6 10-8". The same fixture file is used by the vitest suite.

**`TennisMap`** (every case runs in both wrist maps)
21. Every (screen, key, short or held) triple maps to an action that is not `A_NONE`.
22. PLAY, left wrist: UP → `A_POINT_ME`, DOWN → `A_POINT_OPP`, BACK → `A_UNDO`, START short → `A_KEYMAP`, START held → `A_MENU`. Right wrist: START → me, BACK → opponent, DOWN → undo, UP short → key map, UP held → menu.
23. The two hand-side keys never map to a scoring action on any screen; CONFIRM/PAUSED scoring keys → `A_NOPE`. Only the menu key has a held action, and only on PLAY.
23b. The key-state rules live in TennisMap as pure functions on a small state array plus the time, because TennisRun cannot load in Node: `keyDown`, `keyRelease`, `keyFallback`, `holdDue`, `bendRevert`, `leaveDue`. TennisRun and TennisDelegate only call them. The tests cover the wrist-bend guard (BACK undo, then START within 150 ms → the undo is reverted, nope); the key pairing (`onKeyPressed` + `onKey` of one press → one action; `onKey` alone after 400 ms → one action when `_seenPress` is false; a leftover `onKey` right after entry → none); the deferred exit (the pop waits for the release events).

**Mutation testing**
- Add `Tennis.mc` and `TennisMap.mc` to `check-mutations.mjs` (a W2a-owned file: a small separate commit after W2a merges). The same threshold as the existing modules.

---

## 4. Recording

### 4.1 Where
- Only `Recorder.mc` touches `ActivityRecording` (a `check.mjs` rule).
- Tennis adds a region `// ---- Tennis ----` placed directly after `onLogged` (never at the end of the file; the gallery lane appends there).
- It also adds three guards:
  - **Owner flag `_tennis`.**
    - `onIdle` returns at once while `_tennis` is set. Today the phone answers every hello with an idle state, and `onIdle` would close the match.
    - `onState` with a phone `sid` while `_tennis` is set sends `rec` `failed` with `err:"busy"` for that sid once. It does not start a recording, switch the HR segment or change sensors, then returns.
  - **`appStopping()`** is unchanged: it saves (`closeRecording(true, true)`), and the match stays in Storage for the restore flow.
- **The HR segment counter.** Tennis keeps its own Storage keys, `tnHrMid`/`tnHrG`, for the part number. It never writes the strength keys `hrSid`/`hrG`, so a phone session reopened later still continues at its own `g + 1`. Today `beginSegment` would overwrite them with the match id, and that session would restart at `g = 1` over its old segment.
- **`tennisEnd()`** turns `_hrOn` off and closes the recording, but keeps `_ring`, so samples not yet sent still go out, as `onIdle` does today. The ring holds 2 h. In a longer match with no phone nearby the oldest samples are lost, and the import fills them (§5.6).
- **Fields.** `tryCreate` gains a `tennis` flag, and `createFields` makes either the 8 strength fields or the 11 tennis fields, never both. Garmin allows about 16 developer fields at once on these devices; 19 would fail with a system error.
- **Sport guard.** It uses `Activity has :SPORT_TENNIS` before `Activity.SPORT_TENNIS`, as the code already does for `SUB_SPORT_YOGA`.

### 4.2 Session

| Item | Value |
|---|---|
| `createSession` | `{:name => MATCH_NAME, :sport => Activity.SPORT_TENNIS, :subSport => Activity.SUB_SPORT_GENERIC}`, with `const MATCH_NAME = "Spotter Tennis"`. A separate const, so the `const NAME = "Spotter"` check still matches. ASCII only. |
| Fallback chain | (SPORT_TENNIS, GENERIC) → (GENERIC, GENERIC), through the existing `tryCreate` |
| Sub-sport | `SUB_SPORT_MATCH` (22) only if device check C1 shows Garmin's own Tennis FIT uses 22. Then it is added to the allowlist. |
| Allowlist additions | `Activity.SPORT_TENNIS` (API 3.2.0 = this app's `minApiLevel`), and `WatchUi.KEY_ENTER` for the delegate |
| GPS | None |
| HR | The sensor on; the existing HR ring and stream run with `sid = mid` and segment `g` (`beginSegment`) |
| Never paused | `stop()` is called only in `close()` (the single `.stop(` rule). Pause in tennis is a scoring lock only. |

### 4.3 Match id, parts and laps
- `mid = "tw" + start epoch seconds` (12 characters, matches `validSid` and the Activity id length). It is also the phone Activity id and the HR owner id.
- **Parts:** each recording of the same match is a part.
  - Part 1 is segment `g = 1`.
  - After a restore, "המשך" starts part 2 (`g = 2`), a second Garmin activity, by the same `beginSegment` rule as the strength workouts.
  - Parts are listed in the summary (`ps`).
- **Laps:** one lap per set.
  - The lap is added at the first point of the next set: lap 1 = set 1 plus the break after it.
  - Each set index laps once; a `_lappedSet` mark guards a replay after an undo.
  - The last lap is written by `close()`.
  - Laps are added on the next tick, not in the key handler.

### 4.4 FIT developer fields (numbers only, no strings)
- String fields crash the app when too long, and only SESSION/LAP allow them, so there are none.
- New frozen ids, added to `fit_contributions.xml` (labels `FitTn*` from string resources) and to `FROZEN_FIT_FIELDS` in `check.mjs`.
- They are created only in tennis mode, so a session has at most 11 developer fields and the strength fields are not created.

| Mesg | Id | Name | Type | Value |
|---|---|---|---|---|
| Lap | 20 | games_me | UINT8 | Games in this set |
| Lap | 21 | games_opp | UINT8 | |
| Lap | 22 | tb_me | UINT8 | Tiebreak points (0 if none) |
| Lap | 23 | tb_opp | UINT8 | |
| Session | 30 | sets_me | UINT8 | |
| Session | 31 | sets_opp | UINT8 | |
| Session | 32 | result | UINT8 | 0 unfinished, 1 won, 2 lost |
| Session | 33 | points_me | UINT16 | |
| Session | 34 | points_opp | UINT16 | |
| Session | 35 | match_id | UINT32 | Start epoch seconds (`mid` without "tw") |
| Session | 36 | format | UINT32 | sets + 10·ad + 100·tb + 1000·mtb + 10000·dbl + 100000·first |

**What Garmin Connect shows**
- A Tennis activity (if `SPORT_TENNIS` is accepted, device check C2). Developers report that Connect titles a CIQ tennis recording "Tennis" whatever `:name` says, so the name "Spotter Tennis" may not show. Nothing depends on the title: the phone recognises the record by time overlap and by `match_id`.
- Time, HR graph, calories, and a laps table with one lap per set (time, avg/max HR).
- Not the score: developer fields of a sideloaded app are hidden. A store or beta upload would need a different app UUID.
- The FIT file still carries the fields, and Spotter's FIT import reads them (§5.6).

### 4.5 Saving without the phone
- The FIT is saved on the watch whether or not the phone is near; Garmin Connect syncs it later by itself.
- The summary for Spotter waits in `tnPend` (§5.2).
- Live HR waits in the HR ring (7,200 samples, about 2 hours at 1 Hz) while the app runs. What the ring loses, the Garmin import fills (§5.6).

---

## 5. Phone sync

### 5.1 When messages can flow
- The phone has no ConnectIQ manifest receiver: watch messages arrive only while the Spotter process runs and `GarminLink` has started. It starts through `setEnabled(true)` at plugin load when Garmin is enabled, `onSessionChanged`, and status calls.
- A watch app cannot send from the background either.
- So a summary arrives when the Spotter phone app is open (or its workout service runs) **and** the Spotter watch app is open.
- The watch side handles this by resending:
  - at app start;
  - on every phone message;
  - every 30 s while anything is pending, backing off to 10 minutes after 20 tries; the backoff resets on any phone message.
- The phone side helps when an import finds a "Spotter Tennis" record without a summary (§5.6): the entry shows "פתחו את ספוטר בשעון כדי להוסיף את הניקוד" / "Open Spotter on the watch to add the score".

### 5.2 Messages (D-T3)

**Watch → phone: the match summary, sent once at the end (and again per revision)**
```
{ t:"tennis", p:1, ws, t0,             // ws/t0 as on every message once sync v4 (W2b) is in; Link fills t0
  m:"tw1765432100", v:1, st:"end",     // match id, revision (a continued match sends v+1), kind
  a:1765432100, b:1765437900,          // start and end, epoch seconds
  du:5800,                             // moving seconds: parts minus pauses
  f:[3,1,1,1,0,0],                     // sets, ad, tb, mtb, first, dbl
  g:[[6,4,0,0,0],[3,6,0,0,0],[1,0,10,8,2]],  // per set [me, opp, tbMe, tbOpp, kind]; kind 3 = unfinished set
  r:1,                                 // 0 unfinished, 1 won, 2 lost (after the owner's override)
  pw:[78,65],                          // points won
  pl:[...], pn:143,                    // packed log (base 4, 15 per Number) and its length
  ps:[[1765432100,1765437900,1,1]],    // parts: start, end, segment g, FIT saved (1) or not (0)
  pz:[[a,b],...],                      // pause spans (epoch seconds)
  kc:812, ha:141, hm:178 }             // kcal (Garmin's, resting included), HR avg and max over all parts
```
- About 250–400 bytes. Phone → watch messages are capped at 16 KB; watch → phone has no documented cap.
- `st:"live"` is reserved for a later live score; the v1 phone ignores it.

**Phone → watch acknowledgement:** the next state to that device carries `tk:[mid, v, hg, hn]`.
- `hg`/`hn` = `WatchMetrics.ackFor(mid)`, or `-1, -1` when nothing is stored.
- The phone sends a **forced** state at once after storing a summary. N1's contentKey suppression would otherwise drop an idle state equal to the last one delivered, and the `tk` with it.
- The phone keeps `tk` per device for 10 minutes and puts it on every state it sends to that device in that time. A lost forced send is then repaired by the next hello reply or heartbeat. `tk` is part of the contentKey, and the watch treats a repeated `tk` as a no-op.
- The watch:
  - drops pending entries with `m == mid` and `v ≤` the acknowledged `v`;
  - calls `Recorder.onAck(mid, hg, hn, now)`, so the HR stream rewinds if the phone missed lines.
- Old watches ignore `tk`. Old phones drop `t:"tennis"` in `WorkoutWatch.parse`, never acknowledge, and the watch keeps the match pending with backoff.

**Why not `cs` (the sync v4 list)**
- `cs` is capped at 16 entries and refuses presses when full: a match has hundreds of points with the phone often away.
- Every `cs` entry is rejected when its `sid` is not the current plan's: tennis has no plan.
- The watch is the authority for the match; there is nothing for the phone to resolve point by point.
- So `Cycle.mc` and `Sync.mc` never learn tennis, as the sync design asks.

### 5.3 Watch persistence (Storage)

| Key | Content | Written |
|---|---|---|
| `tnFmt` | `[sets, ad, tb, mtb, dbl, wrist]` | When the format list closes |
| `tnLive` | `{m, v, f, a, pl, pn, ps, pz, g, ro, sc}` (`ro` result override, `sc` screen: play / paused / result) | On the next tick after any change, at most once a second; also in `onStop` |
| `tnPend` | Up to 10 summary dictionaries, oldest dropped first | At save; cleared by `tk` |

- On start, `TennisRun.restore()` reads `tnLive`. If it holds an unsaved match it pushes the RESTORE screen; otherwise it reads `tnPend` and starts resending.
- **Restore is validated before use.** Every field's type and length is checked (the `fmt` values, `pn ≤ 15 × pl.size() ≤ 960`, ≤ 8 parts and pauses, a replay that ends with `S_DONE` consistent with `sc`). A value that fails goes to `tnBad`, and the app starts at idle.
- **Crash-loop guard.** `tnBoot` is incremented before the restore and cleared after the first frame of RESTORE is drawn. If it is already 2 on start, the restore is skipped and idle shows the amber line "משחק שמור לא נטען". Its menu then offers "מחיקת המשחק השמור". A Monkey C system error cannot be caught, so a bad `tnLive` must not be able to stop the app from opening.
- **What a crash loses.** `onStop` does not run after a crash. At most the last second of presses is lost, because `tnLive` is written on the next tick. Whether Garmin keeps the FIT of a recording whose app crashed is not documented, and part 1 may be lost (device check C15). The score is not lost.
- Wrist-off or passcode lock kills the app on FR265/FR970-class firmware, and the same may happen on the epix:
  - `onStop` saves the FIT part;
  - `tnLive` keeps the match;
  - the restore flow continues it (device check C8).

### 5.4 Java (lane T-N)

**`WorkoutWatch.parse`** learns `t:"tennis"`. It validates:
- `m` matches `^tw\d{9,11}$`;
- `v` is 1–999;
- `0 < b − a ≤ 12 h`;
- `g` is ≤ 3 rows of 5 small integers;
- `r` is in 0..2;
- `pl` has ≤ 64 entries;
- `ps` and `pz` have ≤ 8 entries.

A malformed body with a valid `m` and `v` is still stored raw (flagged `bad`) and acknowledged, so the watch stops resending. JS shows it only in diagnostics.

**New `TennisStore.java`**
- Writes `files/tennis/<mid>.json` with the latest `v`; a lower `v` is ignored.
- Tombstones (mid → v, the newest 200) in SharedPreferences `spotter_tennis`.
- A resend with `v ≤` tombstone is acknowledged again and not delivered again.

**`GarminLink.onWatchMessage`**
- A `tennis` branch: store, then send that device a forced state (`WorkoutSession.watchState`, or the idle state) with `tk`. Keep `tk` for that device for 10 minutes (§5.2).
- `WorkoutSession.onWatchRec` needs no change. It already acts only on the current plan's `sid` or `K_LS` (WorkoutSession.java:994-995), and the tennis `rec` still goes to `WatchMetrics` as today.
- `watchHeardAt` is not refreshed by a `tennis` message, or by an `hr`/`rec` whose `sid` starts with `tw`. Today any watch message marks the watch app as showing the phone workout, and the phone then leaves the rest-end alert to the watch. During a match the watch shows tennis and mutes Session's buzzes (§6.2), so the phone must alert itself.

**Plugin (`WorkoutSessionPlugin`)**
- `getTennisMatches()` → `{matches:[{mid, v, json}]}`.
- `ackTennisMatch({mid, v})` deletes the file and writes the tombstone.
- Event `'tennis'` `{mid, v}`.

**JUnit**
- parse valid, malformed, old-phone shapes;
- store keeps the latest;
- tombstone re-acknowledges;
- `tk` on the next state with `hg`/`hn`;
- a 201st tombstone drops the oldest;
- a tennis `rec` does not touch the current session.

### 5.5 Phone storage and schema (lane T-J)

**`Activity.tennis` gains optional keys** (`backupShape.activityOk` already accepts extra keys; add a light shape check so a malformed backup cannot crash the UI):
```ts
tennis?: {
  result?: 'won' | 'lost' | 'unfinished' | null
  score?: string | null                                    // "6-4 7-6(5) 10-8", owner first, ASCII hyphens
  sets?: Array<[number, number, number, number, 0 | 1 | 2 | 3]>
  format?: { sets: 1 | 3; ad: boolean; tb: boolean; mtb: boolean; first: 'me' | 'opp'; doubles: boolean }
  points?: [number, number]
  watch?: {
    mid: string; v: number
    from: 'summary' | 'fit'                                // where the score came from; a summary always wins over FIT fields
    parts: Array<[number, number, number, 0 | 1]>          // start, end (epoch s), segment g, FIT saved
    pauses?: Array<[number, number]>; log?: number[]; n?: number
  }
}
```
- `backupShape.activityOk` gets a light check of these keys: arrays of finite numbers, a `mid` string. A malformed `tennis.watch` is dropped by `cleanV3Data` (counted as a repair) instead of failing the restore.

**The activity created from a summary**

| Field | Value |
|---|---|
| `id` | `mid` |
| `type` | `'tennis'` |
| `variant` | `'singles'` / `'doubles'` |
| `mode` | `'match'` |
| `startedAt` / `endedAt` | From `a` / `b` |
| `durationSec` | `du` |
| `source` | `'watch'` ("שעון" / "Watch") |
| `metrics` | `{source: 'watch', kcalTotal: kc, hrAvg: ha, hrMax: hm, garmin: {recorded: true, saved: true, segments: parts, sport: 8, subSport: 0, parts}}`. Kcal is made active on read (X4), as for strength sessions. |
| `importKeys` | `['watch:' + mid]` |

**New `src/core/tennisScore.ts` (pure)**
- `formatScore(sets)`: "6-4", "7-6(5)" (the loser's tiebreak points), match tiebreak "10-8"; owner first; an unfinished set is included as it stood.
- `formatScoreDisplay`: en dashes, for a `<bdi dir="ltr">`.
- `parseSummary(json)`.

**Backup.** Activities and heartRate rows are already in the backup. The Java pending files are transient and not backed up. The cases:
- **A backup taken after the match synced**, restored later: the activity and its HR come back. `drop(keepSids)` keeps activity ids and `tw…` ids (§5.6).
- **A backup from before the match:** the match goes with everything else newer than the file. The Java file was already deleted and tombstoned, so the summary does not come back. A later FIT import brings the score back (§5.6); a Health Connect re-read brings it back without the score.
- **A restore onto a new phone while the watch still holds the summary:** upsert step 2 finds the same `mid` with the same `v`, changes nothing and acknowledges.
- **A restored file whose dismissals (`import.hc`, a device value) differ:** this is today's behaviour for every import and is not changed.

### 5.6 Upsert, HR drain and dedupe with imports

**New `src/features/activities/tennisWatchSync.ts`**
- Runs on app start, on resume, and on the `'tennis'` event.
- For each match from `getTennisMatches()`, in this order:
  1. A dismissal for `watch:mid` (the owner deleted it) → acknowledge and drop.
  2. `db.activities.get(mid)`. If the incoming `v` is greater, replace the watch-owned fields: score, result, sets, points, format, watch, times, duration, `metrics.garmin`. Owner-owned fields stay: notes, effort, intensity, variant, mode, label.
  3. An activity whose `importKeys` contains `watch:mid` → same as 2.
  4. Imported tennis or generic activities (`externalKey` `hc:`/`fit:`), each with ≥ 50% of **its own** span inside the match:
     - merge the watch fields into the one with the most overlap and add `watch:mid` to its `importKeys`. Its id stays.
     - **Absorb the others.** A match continued after a restore is two Garmin activities, so Health Connect makes two records. Each other one is absorbed when it holds no owner fields (effort, notes, label): its keys join the target's `importKeys`, its HR merges into segment 0 (below), and the row is deleted. One that holds owner fields stays, and gets the soft-merge offer.
  5. A finished manual/phone tennis activity overlapping ≥ 80% → create the new one, and show the existing soft-merge offer (rule 4). A **live** phone-timer tennis activity that overlaps → create the new one; when the live one ends, rule 4 offers the merge.
  6. Otherwise → create with `id = mid`.
- Step 2 also applies when the incoming `v` is equal but the stored score came from FIT fields (`watch.from == 'fit'`): the summary always replaces FIT-derived fields.
- Then `ackTennisMatch(mid, v)`, then drain HR for `mid`.

**HR drain (`watchSync.ts`, `WatchMetricsSync.tsx`)**
- `drainWatchMetrics(sid)` resolves the owner:
  - a session id (as today);
  - else an activity with `id == sid` or `importKeys` containing `watch:` + sid → owner `'activity'`, segment `g`;
  - else if `sid` matches `^tw\d+$` → **leave the lines and do not acknowledge** (the summary may come later). Drop them after 3 days;
  - else acknowledge and drop (as today).
- `recentWatchSessions` becomes `recentWatchOwners`: it also lists watch tennis activities of the last 3 days.
- `DataSection.tsx` restore: `drop(keepSids)` keeps session ids, activity ids, and any `tw…` id.
- The `rec` line for `mid` fills `metrics.garmin.parts` as for sessions.

**Dedupe with Health Connect / FIT imports (`importDedupe.ts`)**

The rules now run in this order: 1 (with the redirect below), 2w, the dismissed-span check, 2, 3, live, 4.

- **Rule 1 redirect.** Today a known Health Connect key whose record changed in Garmin Connect (a later `lastModifiedTime`, more HR, kcal) returns `merge`. `mergeImported` then overwrites `startedAt`, `endedAt`, `durationSec`, `metrics` and `source` with the record's.
  - For an activity with `tennis.watch`, that would replace the watch's moving time (pauses excluded) and `metrics.garmin` with Health Connect's numbers on a routine re-read.
  - So for such an activity, a refreshing known key returns `backfill-activity` (2w) instead, and a non-refreshing one returns `skip` as today.
- **New rule 2w:**
  - **When:** an import record that is tennis-family (or Garmin's unmapped generic type, since the CIQ → HC 76 mapping is unverified) has ≥ 50% of **the record's own** span inside an activity with `tennis.watch`. A record for one part of a two-part match lies fully inside the match.
  - **Action `backfill-activity`:**
    - add the record's key to `importKeys`;
    - **merge** its HR into segment 0 by time, keeping stored readings where the record has none. Today `putImportedHeartRate` replaces segment 0, so the second part's record would erase the first part's HR;
    - fill `metrics.kcalActive`/`kcalTotal` only where missing.
  - It never touches score, result, sets, effort, notes, variant, mode, times, duration or `source`.
  - It runs before rule 3: an activity merged with Health Connect (upsert step 4) has an `hc:` key, so rule 3 would otherwise take a later FIT of the same match and overwrite its duration and metrics.
- **FIT with Spotter developer fields and sport 8:**
  - `match_id` (field 35) gives `mid = "tw" + match_id`.
  - An activity with that id or the key `watch:mid` exists → rule 2w. When its score came from FIT (`watch.from == 'fit'`) and this file is a later part (its end is later), the FIT score fields and `endedAt` are taken from this file.
  - None exists, and `watch:mid` is not dismissed → **create the activity from the FIT** instead of `own-orphan`. Score from laps 20–23, result 32, points 33/34, format 36; `source 'watch'`, `watch.from 'fit'`.
  - So the score survives even if the summary never reached the phone.
- **Health Connect without a summary:** added as new (tennis is in the auto list), with the hint from §5.1. The hint has a button "פתיחה בשעון" / "Open on watch" that calls the existing `openWatchApp`, because the summary can only leave the watch while Spotter is open there. When the summary arrives later, upsert step 4 merges it, with no duplicate.
- **Deleting a watch tennis activity.** There is no span dismissal in the code today: dismissals are keys only (`deleteActivity` dismisses `hc:` keys). So:
  - `deleteActivity` also adds `watch:<mid>` and a span key `wspan:<startSec>-<endSec>` to the import cursor's `dismissed` list. `dismissedKey` keeps keys that contain ":" unchanged.
  - The upsert's step 1 drops a late summary whose `watch:mid` is dismissed.
  - The **dismissed-span check** (after 2w) skips a tennis-family or generic record with ≥ 50% of its span inside a `wspan:` span. It comes after 2w, so an undo of the delete (the row is back) still backfills.
  - The FIT path checks `watch:mid`.

**Which source wins**

| Data | Winner | Filler |
|---|---|---|
| Score, sets, result, points, format | Watch summary (or the Spotter FIT fields) | Never the import |
| Heart rate | Watch segments ≥ 1, where present | Import segment 0 fills the gaps (`combinedHeartRate`, unchanged). Segment 0 is a time-merge of every import record of the match. |
| Kcal | Watch (`kc`, Garmin's own number) | Import only when missing |
| Duration | Watch `du` (pauses excluded) | — |
| Effort | Computed from the combined HR (D35) | — |

### 5.7 Phone UI (he / en)

**List row (`ActivityRow.tsx`)**
- Meta: duration · score · result · kcal · effort.
- "1:37 · 6–4 3–6 10–8 · ניצחון · 812 קק״ל · מאמץ 7" / "1:37 · 6–4 3–6 10–8 · Won · 812 kcal · Effort 7".
- The score is in `<bdi dir="ltr">`. Without it, a Hebrew row shows "6–4" as "4–6": the en dash is a neutral between two numbers, and in an RTL paragraph those count as RTL. The set order would flip too.
  - Every place that shows a score uses one `ScoreText` component: row, detail, per-set rows, toasts, share text.
  - The he e2e test checks the visual order: the x of each set token increases left to right.

**Detail (`ActivityDetailPage.tsx`)**
- The result row and score row exist already.
- Per-set rows only when `formatScore(sets) === score`, that is, when the owner has not retyped the score:
  - "מערכה 1 · 6–4" / "Set 1 · 6–4";
  - "שובר שוויון מכריע · 10–8" / "Match tiebreak · 10–8";
  - "מערכה 2 · 7–6 (5)".
- "נקודות שזכיתי · 78 מתוך 143 (55%)" / "Points won · 78 of 143 (55%)".
- Format line:
  - "2 מתוך 3 · יתרון · שובר שוויון ב־6–6 · מכרעת עד 10";
  - "Best of 3 · Ad · Tiebreak at 6–6 · Match tiebreak to 10".
- Source "שעון" / "Watch", HR card and effort as today.
- For more than one part: "הוקלט בשני חלקים" / "Recorded in 2 parts".

**Start sheet (`ActivitySheet.tsx`)**
- The new option from §1.1 next to "רק בשעון · ייבוא אוטומטי".

**HR setup check (V3-SPEC §18.5)**
- Learns the route "Spotter tennis on the watch": HR arrives live or with the import.

**Strings** go in `src/features/activities/strings.ts`. Every new string is in he and en.

---

## 6. Compatibility

### 6.1 Files and ownership

**New files, owned by the tennis lanes only**

| File | Contents |
|---|---|
| `garmin/source/Tennis.mc` | Pure engine (§3) |
| `garmin/source/TennisMap.mc` | Pure press table for both wrist maps, and the pure key-state rules: pairing, hold, wrist-bend revert, deferred exit (§2.2) |
| `garmin/source/TennisRun.mc` | Screen state, log and checkpoints, Storage (validated restore, crash guard), pending/resend, haptic patterns, the `TennisRec` seam to Recorder, Link |
| `garmin/source/TennisView.mc` | `WatchUi.View`: all tennis screens, cached texts |
| `garmin/source/TennisDelegate.mc` | Key routing (§2.2) |
| `garmin/source/TennisTxt.mc` | Tennis strings, loaded lazily on first use (not in `Txt` init) |
| `garmin/resources/strings/tennis.xml`, `garmin/resources-heb/strings/tennis.xml` | Strings and the `FitTn*` labels |
| `garmin/tools/tennis.test.mjs`, `tennis-map.test.mjs` | Node tests |
| `TennisStore.java` (+ test) | §5.4 |
| `src/core/tennisScore.ts` (+ test) | §5.5 |
| `src/features/activities/tennisWatchSync.ts` (+ test) | §5.6 |
| `src/native/tennisWatch.ts` | `registerPlugin('WorkoutSession')` wrapper with `getTennisMatches`, `ackTennisMatch`, the `'tennis'` listener. It lives in its own file so J1's `src/native/workoutSession.ts` is not touched. |

**Small hooks in files other lanes own** (each a separate commit after that lane merges)

| File | Owner lane | Hook |
|---|---|---|
| `Session.mc` | W1 / W2b | A region `// ---- Tennis hooks ----` after `// ---- Sync v4 ----`, before `// ---- Timer ----` (never at the end):<br>• `link()` / `recorder()` / `ws()` getters;<br>• forward `onMessage` (for `tk`) and `onTick`;<br>• idle START → `TennisRun.openSetup()` (and a hello), except on UPDATE;<br>• `stop()` → `TennisRun.appStopping()` before `_rec.appStopping()`;<br>• no `pushView`/`switchToView` (menu, confirmations) while `TennisRun.onTop()`;<br>• **no Session haptic while `TennisRun.onTop()`**: rest end, auto-pace edges and cues, override. A phone workout left running would otherwise buzz in the middle of a match;<br>• a state with an active phone workout while tennis is on SETUP or FORMAT → `TennisRun.yieldToPhone()` (deferred pop): no match has started, and the owner's phone action wins. From PLAY on, tennis keeps the screen.<br>About 35 lines. |
| `Recorder.mc` | W1 / W2b | §4.1: region after `onLogged` and three guards; the `tennis` flag in `tryCreate`/`createFields`; own `tnHrMid`/`tnHrG` keys. About 100 lines. |
| `MenuModel.mc`, `Menus.mc` | W1 | Idle items `[I_TENNIS, I_EXIT]`; `I_TENNIS` → `openSetup`. Test in `menu-model.test.mjs`. |
| `MainView.mc` | redesign (after W1 / W2b) | Idle action line "▶ טניס". About 3 lines. |
| `FormaApp.mc` | — | None: `onStop` already calls `Session.stop()`. |
| `fit_contributions.xml` | — | 11 new fields (§4.4) |
| `check.mjs` | W2a (test list) | Tennis tests in the list; `FROZEN_FIT_FIELDS` += 20–23 lap, 30–36 session; `VERIFIED_API` += `Activity.SPORT_TENNIS`, `WatchUi.KEY_ENTER`. `UINT8`/`16`/`32`, `Time.now`, `drawArc`, `pushView`/`popView`, `getActivityInfo` and `vibrateOn` are already listed. |
| `check-mutations.mjs` | W2a | Add `Tennis.mc`, `TennisMap.mc` |
| `WorkoutWatch.java`, `GarminLink.java` | N1 / N2 | §5.4 branches; the forced `tk` state and its 10-minute repeat; `watchHeardAt` not refreshed by `tw` traffic |
| `WorkoutSessionPlugin.java` | — | Two methods and an event |
| `importDedupe.ts`, `features/imports/apply.ts` (segment-0 merge, `backfill-activity`), `core/activities.ts` (`deleteActivity` dismissals), `importCursor.ts`, `backupShape.ts`, `watchSync.ts`, `WatchMetricsSync.tsx`, `DataSection.tsx`, `types.ts`, `ActivityRow.tsx`, `ActivityDetailPage.tsx`, `ActivitySheet.tsx`, `strings.ts` | — (outside the J1 list) | §5.5–5.7 |

**What tennis leaves alone**
- `ButtonMap`, `Cycle`, `Sync`, `Clock`, `Protocol`, `Link` internals.
- `machine.ts`, `sessionPlan.ts`, the J1 `workoutSession.ts` and its fixtures.
- Tennis input never reaches `ButtonMap.cmd`: TennisView is pushed on top of MainView and has its own delegate.

### 6.2 Interaction with a phone workout
- On SETUP or FORMAT no match has started. A phone workout state that arrives there closes tennis (deferred pop) and the watch shows the workout.
- While a match is open (PLAY through RESULT), a phone workout state:
  - updates Session's model underneath;
  - does not take the screen, and none of Session's buzzes play;
  - gets `rec failed err:"busy"` from the Recorder guard;
  - does not stop the phone from alerting at rest end itself, because `tw` traffic does not count as "the watch app shows the workout" (§5.4).
- The phone already shows "not recording on the watch" for `rec failed`.
- After the match is saved, the watch shows the phone workout if one is running.

### 6.3 Memory (epix Pro watch app limit: 786,432 bytes)

| Item | Estimate |
|---|---|
| Code: Tennis, TennisMap, TennisRun, TennisView, TennisDelegate, TennisTxt | ≈ 60–90 KB. About 2,000 lines, judged from MainView (584 lines) and Session (1,687). In CIQ, code is loaded into app memory. The first estimate of 30 KB was low. |
| State + 3 checkpoints (31 Numbers each) | < 1 KB |
| Log, 600 entries | ≈ 5 KB |
| Cached texts, lazily loaded strings | ≈ 2 KB |
| `tnPend` (up to 10 × 400 B, read only while sending) | ≤ 4 KB |
| HR ring (existing, shared) | 7.2 KB |

- Acceptance:
  - The simulator's peak memory during a scripted 400-point match is at most the current workout peak + 120 KB, and at most 60% of the device limit in total.
  - The memory view is read once at the end of T-W2a (screens) and again at the end of T-W2b (recording).
  - If code size bites, TennisView's rarely used screens (FORMAT, RESTORE, FAIL) are the first to move into a `(:tennisRare)` class loaded on demand.

### 6.4 CI-only compile notes
- No explicit local types (`var x as …` is refused by `check.mjs`).
- Only `VERIFIED_API` / `TOYBOX_MEMBERS` APIs.
- Recorder string literals ASCII.
- One `.stop(` in `Recorder.mc`, followed by save and discard in the same function.
- Frozen FIT ids match `F_` constants and `fit_contributions.xml` exactly. `check.mjs` collects every `const F_<name> = <n>;` in `Recorder.mc`, so the tennis ids are declared there as `F_TN_*` and added to `FROZEN_FIT_FIELDS`. The engine's own `F_SETS`… constants live in `Tennis.mc` and are not scanned.
- `fit_contributions.xml` stays the one `<fitContributions>` file. Lap fields 20–23 have `displayInActivityLaps="true"` only; session fields 30–36 have `displayInActivitySummary="true"` only. Labels are `@Strings.FitTn*` and ASCII.
- The `Menu2` rule does not apply: tennis has no `Menu2`.
- No `MainDelegate` change: the UP tracking rule stays satisfied.
- Compile for all three epix Pro products in CI. The local machine has no SDK.

### 6.5 Versions in the field
- **New phone, old watch:** nothing changes.
- **New watch, old phone:**
  - the match records and saves;
  - the summary stays pending with backoff;
  - an HC import adds a tennis entry without the score;
  - a FIT import skips it (`own-orphan`).
  - After the phone updates, the summary merges into the HC entry, or the FIT import creates the scored entry.
- Shipping order: phone first, then the watch build. Either order is safe.

---

## 7. Build plan

### 7.1 Lanes and order
```
now:            T-D (docs, owner decisions)   T-W1 (engine + TennisMap, Node tests)   T-J (phone JS, fake native)
after T-W1:     T-W2a (new watch files only: TennisRun, TennisView, TennisDelegate, TennisTxt, strings, gallery
                states; recording through a no-op seam)   — runs in parallel with W1/W2b
after N1/N2:    T-N (Java)
after W1+W2b+redesign MainView baseline:   T-W2b (Recorder region + fields, Session/MenuModel/Menus/MainView hooks,
                check.mjs lists and rules, the seam wired to Recorder)
last:           T-INT (simulator + fixtures end to end), owner device checks
```
- Why T-W2 is split: the first plan made all watch work wait for W1, W2b and the redesign baseline, which is the longest chain. The new tennis files touch no file another lane owns.
- **The seam.** T-W2a calls recording only through `TennisRec`, a class in TennisRun.mc with `start(mid, g)`, `lap(set, gm, go, tbm, tbo)`, `finish(save, totals)`, `bpm()`.
  - In T-W2a it does nothing, and `bpm()` returns 0.
  - In T-W2b it forwards to the Recorder region.
  - `ActivityRecording` stays in Recorder.mc only, as check.mjs requires.
- The screens can then go through the watch-shots CI with the redesign lane early, as gallery states.
- T-W2a pushes TennisView only from gallery states, so the shipped app is unchanged until T-W2b.

### 7.2 T-D: docs
- DECISIONS rows D-T1 … D-T5 (numbers assigned at merge).
- V3-SPEC:
  - §7.1: "the watch records phone sessions, and tennis matches started on the watch";
  - new §7.x "Tennis on the watch": the message, the FIT fields, dedupe rule 2w;
  - §18.5: the setup check route.
- The garmin README key map for tennis.

**Acceptance:** the owner has answered D-T1 and D-T2 before T-W2b merges.

### 7.3 T-W1: engine (new files only; the check.mjs list edit after W2a)

**Scope:** `Tennis.mc`, `TennisMap.mc`, `tennis.test.mjs`, `tennis-map.test.mjs`, the shared golden fixture `garmin/tools/fixtures/tennis-golden.json`.

**Acceptance**
- All §3.6 cases pass.
- The fuzz runs 2,000 matches in under 10 s in Node.
- The modules load through `mc-module.mjs` unchanged.
- The mutation check passes at the existing threshold.

### 7.4 T-W2a and T-W2b: watch app

**Scope, T-W2a (new files only)**
- `TennisRun` (with the `TennisRec` seam), `TennisView`, `TennisDelegate`, `TennisTxt`, strings (he / en);
- gallery states `(:gallery)` inside the tennis files for the watch-shots CI:
  - setup and format;
  - play: plain, deuce, advantage, tiebreak, changeover, match point, undo toast, key map, the right-wrist map;
  - menu, confirm delete, paused;
  - result (won, unfinished);
  - saved (sending, on phone, waiting, save failed);
  - restore, fail, the crash-guard idle line.

**Scope, T-W2b (hooks, after W1, W2b and the redesign baseline)**
- the Recorder tennis region and guards; FIT fields;
- the Session, MenuModel/Menus and MainView hooks;
- `check.mjs` lists and the TennisDelegate rule.

**Acceptance**
- CI compiles all products; `check.mjs` is clean.
- **Screenshots** in he and en at 454 px, reviewed:
  - no text within 8 px of the rim;
  - numbers in the right order;
  - one bottom line per screen;
  - colours by role.
- **A debug-build simulator run** of the golden log:
  - the result screen matches the golden score;
  - the FIT saves with sport 8 and laps per set;
  - the summary dictionary equals the fixture the phone tests use.
- **Handler timing in the simulator:** point ≤ 20 ms, undo ≤ 60 ms.
- **Restart test in the simulator** (kill the app mid-match):
  - RESTORE appears;
  - "המשך" starts part 2 with `g = 2`;
  - the final summary lists both parts.
- **Phone-absent test:** a summary stays in `tnPend` across restarts and goes out when a state arrives; `tk` clears it.
- **Touch:** simulator taps and swipes on PLAY change nothing.
- **Exit leak:** BACK on SETUP, and START and BACK on SAVED, reach idle and stay there. The app does not exit and setup does not reopen.
- **Corrupt restore:** a `tnLive` with a wrong type and one with `pn` beyond `pl` both start at idle. A forced crash in restore twice leads to the crash-guard line on the third start.

### 7.5 T-N: Java (after N1/N2)

**Scope:** §5.4.

**Acceptance:** JUnit as listed; `gradle test` and `assembleDebug` pass; no change to existing parse results (the existing tests stay green).

### 7.6 T-J: phone JS

**Scope:** §5.5–5.7, plus tests.

**Acceptance**
- **vitest:**
  - `tennisScore` (golden "6-4 3-6 10-8", "7-6(5)", unfinished sets);
  - the upsert order (six cases, plus two Health Connect parts absorbed into one entry and a live phone timer);
  - the rule 1 redirect: a known `hc:` key with a later `lastModifiedTime` on a watch tennis activity keeps its `durationSec`, `source` and `metrics.garmin`;
  - segment 0 merge: two part records keep both parts' HR;
  - dismissal by span: deleting a watch match, then a Health Connect record of it → skipped; undoing the delete → backfilled;
  - FIT parts: part 1 FIT alone → unfinished score; then part 2 FIT → final score; then the summary → `from 'summary'`;
  - revision update keeps owner fields;
  - dismissal;
  - dedupe 2w (HC tennis, HC generic, FIT with fields + activity, FIT with fields alone → created with score, unrelated overlap untouched);
  - drain resolution (session, activity by id, by importKey, unknown `tw` kept, older than 3 days dropped);
  - backup restore keeps `tw` metrics;
  - `useHrEfforts` gives an effort for a watch tennis activity from fixture HR.
- **e2e** with a fake native `'tennis'` event:
  - the row shows "6–4 3–6 10–8 · ניצחון" (he) and "· Won" (en);
  - the detail shows sets and points;
  - a following HC import does not duplicate.
- **Screenshots** at 360 / 412 px, he / en, dark / light, reviewed.

### 7.7 Device checks for the owner (epix Pro)

| # | Check | Pass |
|---|---|---|
| C1 | Record 2 minutes of Garmin's own Tennis and look at its FIT (the import diagnostics show "fit 8/x") | Note the sub-sport. Use 22 only if Garmin uses it. |
| C2 | A Spotter match: Connect shows type Tennis, name "Spotter Tennis", laps per set | As described in §4.4 |
| C3 | Health Connect after sync: exercise type 76 or another type, and the Spotter result | One entry with the score, no duplicate |
| C4 | First press with the display dark, with AOD on and off | The press scores (buzz). If it only wakes the screen, set "always on during activity". |
| C5 | On court: serve toss, two-handed backhand, leaning on the racket | No phantom points, and no menu ever opens. Count phantom undos and key-map flashes, and note whether START and BACK go down together (the wrist-bend guard). |
| C5b | Rapid presses (5 in 2 s) | Five points, five buzzes, screen in step |
| C6 | Haptics while moving | Me / opponent / game / set / undo told apart without looking |
| C7 | Battery over a 90-minute match | Note the % (compare with Garmin's Tennis) |
| C8 | Take the watch off, or the passcode lock mid-match, then reopen Spotter | RESTORE appears; continuing works; both parts reach the phone |
| C9 | A towel on the screen during play | Nothing scores |
| C10 | Phone left in the bag (Spotter closed) during the match; open Spotter afterwards with the watch app open | Within 30 s "✓ בטלפון"; the entry appears with the score |
| C11 | Changeover cues against the real ends | Matches the court |
| C12 | HR effort on the phone after saving, and after the Garmin import | Effort shown; the HR chart has no gap |
| C13 | Watch setting "Auto Lock during activity" | Off, or touch only |
| C14 | Each key, short and held 2 s, on PLAY; BACK on SETUP; START and BACK on SAVED | One action per press (one buzz). A held UP scores once. START held opens the menu once; a short START shows the key map. Leaving to idle never exits the app or reopens setup. |
| C15 | A debug build only: a hidden FORMAT item throws an uncaught error mid-match, so `onStop` does not run | Note whether Garmin keeps part 1's FIT. RESTORE appears on reopen either way. |

---

## 8. Risks and open points
- **Unverified on the device:**
  - `SPORT_TENNIS` acceptance and how Connect shows it (C2);
  - the Health Connect type of a CIQ tennis recording (C3);
  - the first press with the display dark (C4).
  - The design has fallbacks for each: generic sport, rule 2w accepting the generic type, the haptic cue.
- **Wrist-bend presses of BACK cause phantom undos.** Mitigated by:
  - the wrist-bend guard (START and BACK together);
  - the strong undo buzz, the toast, and one-press recovery.
  - If C5 still shows them often, the fallback is undo only after a 0.4 s hold of BACK, a one-constant change in `TennisMap`. (150 ms, the first value, would not filter a stroke's follow-through.) It is not the default, because the owner asked for an immediate response.
- **The summary needs both apps open.** Mitigated by resending, the phone hint with its "open on watch" button, and FIT-field recovery. Users who import only through Health Connect get the score only from the summary.
- **The hold-UP exception to directive 2** needs the owner's yes (D-T2). On the right-wrist map, hold UP is the menu again.
- **Starting mid-match** (the owner forgot to start the watch) has no "set the score" screen in v1. The owner enters the points quickly, at about 4 presses per game. A "start from a score" item on SETUP is the obvious v2 addition.
- **A long match without the phone.** Beyond 2 h the live HR ring drops its oldest samples, and the Garmin import fills the gap.
- **Phantom START on RESULT saves.** That is harmless: the deciding point already stands, and BACK before START is the undo.
- **Short sets (first to 4), best of 5, and which partner serves in doubles** are out of v1. The format array and the engine leave room: `F_SETS` and history size are the only limits.
- **The live score on the phone** (`st:"live"`) and a phone-sent default format are later work.

---

## 9. Changes after review (adversarial pass, 10 December 2026)

The engine's tennis rules held up: deuce and advantage, no-ad (the receiver chooses the side), tiebreak serve A B B A and ends every 6 points, the match tiebreak, and sets at 7–5 and 7–6. The changes below are what broke, or nearly broke. Each was checked against the code at the current commit.

**Presses (the owner's "one press does what I mean")**
1. **Menu on a short START → menu on a 0.6 s hold.** A wrist bend presses START. The old menu then took the next UP as "move highlight", so a real point was lost in silence. A short START now only shows the key map, and UP and DOWN keep scoring under it (D-T2 updated, §2.1, §2.2, S5, S8).
2. **Wrist-bend guard.** When START and BACK go down together, the undo of that bend is reverted (§2.2). The undo buzz is now strong (100%), with no tick in front, so it is felt mid-rally (§2.5).
3. **Wrist row in the format list.** It mirrors the map for a right-wrist watch, so the scoring keys always face the elbow (§1.2, D-T2).
4. **Delegate wiring rewritten.**
   - Behaviours returning true hid `onKey`, so the old 600 ms `onKey` fallback could never run.
   - The firmware-only fallback could also have fired on the leftover release of the START that opened tennis, opening the format list.
   - Now: key pairing (`_down`/`_seenPress`), a 400 ms entry window, and `onKeyReleased`/behaviours that return false (§2.2).
5. **Deferred exit.** Popping TennisView on key-down sent that press's release events to MainDelegate. In idle, BACK there exits the app (`escKey()` returns false) and START reopens setup. The pop now waits for the release (§2.2, C14).

**Sync, storage and the phone**
6. **`tk` is sent forced and repeated** for 10 minutes on that device's states. N1's contentKey suppression would have dropped an idle state with a new `tk` (§5.2).
7. **`watchHeardAt`** is not refreshed by `tw` traffic. Session's buzzes are muted during a match. If tennis is still on SETUP or FORMAT, a phone workout takes the screen (§5.4, §6.2).
8. **Recorder.**
   - The part counter uses its own keys `tnHrMid`/`tnHrG`. `beginSegment` would have overwritten `hrSid`/`hrG` and restarted a strength session at `g = 1`.
   - `createFields` makes either the strength or the tennis fields: 19 together is over the developer-field limit of about 16.
   - The sport constant is guarded with `has`, and the save failure is reported (`ps[i][3]`, S10).
9. **Restore hardening.** `tnLive` is validated and a crash-loop guard (`tnBoot`) is added. A crash without `onStop` may lose part 1's FIT, never the score (§5.3, C15).
10. **No change to `onWatchRec`.** It already filters by the plan's `sid` (§5.4).

**Duplicates and imports**
11. **Rule 1 redirect.** A re-read Health Connect key returned `merge`, and `mergeImported` would have overwritten a watch match's duration, `source` and `metrics.garmin`. It now goes to 2w (§5.6).
12. **2w runs before rule 3**, and measures overlap on the record's own span. Otherwise an HC-merged match would be overwritten by a later FIT, and a two-part match would miss its parts.
13. **Two parts after a restore.**
    - Segment 0 is merged by time instead of replaced, so the second part's record no longer erases the first part's HR.
    - Upsert step 4 absorbs the second Health Connect record instead of leaving a duplicate entry.
    - A later FIT part updates a FIT-derived score, and a summary always wins over FIT fields (`watch.from`).
14. **Dismissal by span is new.** The code has key dismissals only, so `wspan:` and `watch:` keys are added to the import cursor on delete. The check runs after 2w, so undoing the delete still works (§5.6).
15. **"Open on watch" button** on the no-score hint, because the summary leaves the watch only while Spotter is open there.

**Hebrew rendering**
16. **Multi-set scores on the watch are drawn as tokens.** A single "6-4" is bidi-safe (W4), but "6-4 3-2" in a Hebrew line shows the sets in reverse order. The menu's top line was such a string (§2.3).
17. **Every phone score goes through one `ScoreText` with `<bdi dir="ltr">`.** The he e2e test checks the order of the set tokens (§5.7).

**Rules, tests and plan**
18. **Rules made explicit.**
    - A set-ending game never gets `E_REST`.
    - After 6–3, ends change at the set break and again after game 1 of the next set.
    - After a tiebreak set, `S_SRV = 1 − S_TBF` is assigned before the match-tiebreak start reads it.
    - After an undo, the changeover is derived again.
    - Unpacking uses exact division.
    - New tests 5, 7, 15, 15b and 21–23b cover these.
19. **Memory estimate raised** to 60–90 KB of code; the acceptance is now +120 KB and ≤ 60% of the limit (§6.3).
20. **Lane T-W2 split.** T-W2a (new files behind a no-op `TennisRec` seam, gallery states) runs in parallel with W1/W2b. Only T-W2b's hooks wait for W1, W2b and the redesign baseline (§7.1).
21. **Device checks C14 and C15 added; C5 widened.**
22. **Recorded, not built:** starting a match from a score, and HR past 2 h with no phone (§8).
