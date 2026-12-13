import Toybox.Lang;

// The tennis keys as pure functions, so every cell and every key rule is tested in Node:
// tools/tennis-map.test.mjs runs this file (tools/mc-module.mjs strips its types).
// TennisDelegate and TennisRun only call these; they hold no key rule of their own.
//
// The press table, left wrist (UP and DOWN face the elbow and score; START and BACK face the
// hand, where a wrist bend presses them, so they never score):
//   screen    UP                  DOWN               START                       BACK
//   SETUP     start, I serve      start, opp serves  format list                 idle (deferred)
//   FORMAT    previous row        next row           change the value            store, to setup
//   PLAY      point me            point opponent     short: key map 3 s;         undo (nope when
//                                                    held 0.6 s: the menu        nothing to undo)
//   MENU      previous item       next item          choose                      close, to play
//   CONFIRM   nope                nope               confirm                     cancel, to menu
//   PAUSED    nope                nope               resume                      nope
//   RESULT    previous result     next result        save                        back into play
//             (both only when the match was ended early, else nope)
//   SAVED     idle (deferred)     idle               idle                        idle
//   RESTORE   previous item       next item          choose                      later: idle
//   FAIL      nope                nope               score without recording     back to setup
// The right wrist mirrors it: START <-> UP and BACK <-> DOWN, so START scores for me, BACK for
// the opponent, DOWN undoes and a held UP opens the menu.
//
// The key rules (TennisDelegate gets a press as onKeyPressed, then around the release
// onKeyReleased, a behaviour and onKey, in an order that differs by firmware):
//   keyDown      onKeyPressed: the press acts at once. On PLAY the menu key waits for its hold.
//   keyRelease   onKeyReleased, and a behaviour (onSelect, onBack, the page behaviours): a
//                release. A pending hold ends: before HOLD_MS the key map, from it the menu.
//   keyFallback  onKey: the release of a press that already acted (the pairing), or the whole
//                press on a firmware that never sends onKeyPressed (only when no onKeyPressed
//                was ever seen for that key, and not within ENTRY_MS of entering tennis, so the
//                leftover release of the START that opened tennis does nothing).
//   holdDue      Session's 250 ms tick: the menu once the hold reached HOLD_MS. Each key has
//                its own pending hold, so with UNDO_HOLD_MS above 0 a hold of BACK and one of
//                START never cancel each other.
//   bendRevert   the wrist-bend guard: START down while BACK is down, or within BEND_MS of
//                BACK's key-down, is a bend. It reverts the undo BACK made (A_BEND), or is
//                nope when BACK made none; either way BACK's own hold ends and START gets no
//                hold, so a long bend never opens the menu. START down first and BACK within
//                BEND_MS is a bend too: BACK does not undo, and START shows no key map.
//   leaveDue     the deferred exit: the pop to idle waits until the press's release events
//                are done (LEAVE_MS at least), so none reaches MainDelegate. A missing onKey
//                waits LEAVE_MAX_MS at most; a key still held down waits for its release
//                (LEAVE_HELD_MS at most): released over idle, BACK would close the app and
//                START would open tennis again.
//
// Plain Monkey C only, like ButtonMap: no `and` / `or` keywords, no Toybox, no method calls
// but Array.add, no explicit local types.
module TennisMap {
    // Screens.
    const SC_SETUP = 0;
    const SC_FORMAT = 1;
    const SC_PLAY = 2;       // and its overlays: toasts, the changeover, the key map
    const SC_MENU = 3;
    const SC_CONFIRM = 4;    // end or delete
    const SC_PAUSED = 5;
    const SC_RESULT = 6;
    const SC_SAVED = 7;
    const SC_RESTORE = 8;
    const SC_FAIL = 9;
    const SCREENS = 10;

    // The physical keys (TennisDelegate maps KEY_UP, KEY_DOWN, KEY_ENTER and KEY_ESC to these).
    const K_UP = 0;
    const K_DOWN = 1;
    const K_START = 2;
    const K_BACK = 3;
    const KEYS = 4;

    // The wrist the watch is worn on (the last value of tnFmt).
    const W_LEFT = 0;
    const W_RIGHT = 1;

    // Flags for the cells that depend on the match.
    const FL_UNDO = 1;       // PLAY: there is a log entry to undo
    const FL_OPEN = 2;       // RESULT: the match was ended early, so its result can be set

    // What a press does.
    const A_NONE = 0;        // nothing (a release of a press that already acted)
    const A_NOPE = 1;        // refused: the "nope" buzz
    const A_WAIT = 2;        // the menu key went down on PLAY: nothing until its hold or release
    const A_BEND = 3;        // a wrist bend: redo the undo it made, and buzz nope
    const A_POINT_ME = 4;
    const A_POINT_OPP = 5;
    const A_UNDO = 6;
    const A_KEYMAP = 7;      // the key map over the scoreboard for 3 s
    const A_MENU = 8;
    const A_SERVE_ME = 9;    // SETUP: start the match, I serve
    const A_SERVE_OPP = 10;  // SETUP: start the match, the opponent serves
    const A_FORMAT = 11;     // SETUP: the format list
    const A_LEAVE = 12;      // to idle, with the deferred pop
    const A_PREV = 13;       // the previous row, item or result
    const A_NEXT = 14;
    const A_CHANGE = 15;     // FORMAT: change the highlighted value
    const A_STORE = 16;      // FORMAT: store the format, back to setup
    const A_CHOOSE = 17;     // MENU, RESTORE: the highlighted item
    const A_CLOSE = 18;      // MENU: back to play
    const A_CONFIRM = 19;
    const A_CANCEL = 20;     // CONFIRM: back to the menu
    const A_RESUME = 21;
    const A_SAVE = 22;
    const A_REOPEN = 23;     // RESULT: back into play
    const A_NO_REC = 24;     // FAIL: score without recording
    const A_TO_SETUP = 25;   // FAIL: back to setup

    // Times (ms, System.getTimer(), compared by difference so its wrap does not matter).
    const HOLD_MS = 600;       // the menu key's hold
    const UNDO_HOLD_MS = 0;    // above 0: undo only after a hold of this long (design §8: 400 if
                               // wrist bends still undo points; a short BACK is then nope).
                               // tennis-map.test.mjs runs the key rules at 0 and at 400.
    const BEND_MS = 150;
    const ENTRY_MS = 400;
    const LEAVE_MS = 300;
    const LEAVE_MAX_MS = 1500;   // ... when only an onKey is missing (a firmware that hides it)
    const LEAVE_HELD_MS = 10000; // ... while a tennis key is still held down

    // The key state `ks` (one array, kept by TennisRun for the app's life).
    const KS_PAIR = 0;       // + key: 1 from onKeyPressed until that press's onKey
    const KS_DOWN = 4;       // + key: 1 from onKeyPressed until a release event
    const KS_SEEN = 8;       // + key: an onKeyPressed was seen for this key (app-wide)
    const KS_HOLD = 12;      // + key: 1 while that key's hold is pending (a key whose holdMs is
                             // above 0: the menu key on PLAY, and BACK there when UNDO_HOLD_MS is)
    const KS_HOLD_AT = 16;   // + key: when that key went down
    const KS_ENTER = 20;     // when TennisView became the top view
    const KS_UNDO = 21;      // 1 while the last undo can be reverted by the wrist-bend guard
    const KS_UNDO_AT = 22;   // when that undo was made
    const KS_BACK = 23;      // 1 while the last key that went down was BACK on PLAY
    const KS_BACK_AT = 24;   // when it went down
    const KS_LEAVE = 25;     // 1 while the deferred exit waits
    const KS_LEAVE_AT = 26;  // when it was asked for
    const KS_LEN = 27;

    // The logical key (the left-wrist column of the table) of a physical key. The mapping is
    // its own inverse, so it also gives the physical key of a logical one.
    function logical(key as Number, wrist as Number) as Number {
        return wrist == W_RIGHT ? (key + 2) % 4 : key;
    }

    // The cell of the table: what `key` does on `screen`, as a short press or held. Only the
    // menu key on PLAY has a held action of its own; any other key acts on key-down, so its
    // held press is its short press. Never A_NONE.
    function act(screen as Number, key as Number, held as Boolean, wrist as Number,
            flags as Number) as Number {
        var k = logical(key, wrist);
        var up = k == K_UP;
        var start = k == K_START;
        var back = k == K_BACK;
        if (screen == SC_SETUP) {
            return start ? A_FORMAT : (back ? A_LEAVE : (up ? A_SERVE_ME : A_SERVE_OPP));
        }
        if (screen == SC_FORMAT) {
            return start ? A_CHANGE : (back ? A_STORE : (up ? A_PREV : A_NEXT));
        }
        if (screen == SC_PLAY) {
            if (start) {
                return held ? A_MENU : A_KEYMAP;
            }
            if (back) {
                if ((flags & FL_UNDO) == 0) {
                    return A_NOPE;
                }
                return (UNDO_HOLD_MS > 0 && !held) ? A_NOPE : A_UNDO;
            }
            return up ? A_POINT_ME : A_POINT_OPP;
        }
        if (screen == SC_MENU) {
            return start ? A_CHOOSE : (back ? A_CLOSE : (up ? A_PREV : A_NEXT));
        }
        if (screen == SC_CONFIRM) {
            return start ? A_CONFIRM : (back ? A_CANCEL : A_NOPE);
        }
        if (screen == SC_PAUSED) {
            return start ? A_RESUME : A_NOPE;
        }
        if (screen == SC_RESULT) {
            if (start) {
                return A_SAVE;
            }
            if (back) {
                return A_REOPEN;
            }
            if ((flags & FL_OPEN) == 0) {
                return A_NOPE;
            }
            return up ? A_PREV : A_NEXT;
        }
        if (screen == SC_SAVED) {
            return A_LEAVE;
        }
        if (screen == SC_RESTORE) {
            return start ? A_CHOOSE : (back ? A_LEAVE : (up ? A_PREV : A_NEXT));
        }
        if (screen == SC_FAIL) {
            return start ? A_NO_REC : (back ? A_TO_SETUP : A_NOPE);
        }
        return A_NOPE;
    }

    // How long `key` must be held on `screen` before it acts; 0: it acts on key-down.
    function holdMs(screen as Number, key as Number, wrist as Number) as Number {
        if (screen != SC_PLAY) {
            return 0;
        }
        var k = logical(key, wrist);
        if (k == K_START) {
            return HOLD_MS;
        }
        return k == K_BACK ? UNDO_HOLD_MS : 0;
    }

    // A fresh key state, for the app's start.
    function fresh() as Array<Number> {
        var ks = [] as Array<Number>;
        for (var i = 0; i < KS_LEN; i++) {
            ks.add(0);
        }
        return ks;
    }

    // TennisView became the top view: no press of tennis's own is in flight. Presses seen
    // before stay seen.
    function enter(ks as Array<Number>, now as Number) as Void {
        for (var i = 0; i < KEYS; i++) {
            ks[KS_PAIR + i] = 0;
            ks[KS_DOWN + i] = 0;
            ks[KS_HOLD + i] = 0;
        }
        ks[KS_ENTER] = now;
        ks[KS_UNDO] = 0;
        ks[KS_BACK] = 0;
        ks[KS_LEAVE] = 0;
    }

    // onKeyPressed: what the press does now.
    function keyDown(ks as Array<Number>, key as Number, now as Number, screen as Number,
            wrist as Number, flags as Number) as Number {
        if (key < 0 || key >= KEYS) {
            return A_NONE; // not a tennis key: it must not touch another key's slots
        }
        ks[KS_PAIR + key] = 1;
        ks[KS_DOWN + key] = 1;
        ks[KS_SEEN + key] = 1;
        if (ks[KS_LEAVE] != 0) {
            return A_NONE; // tennis is closing: its screen no longer takes presses
        }
        var bend = screen == SC_PLAY && bendRevert(ks, key, now, wrist);
        var undone = ks[KS_UNDO];
        ks[KS_UNDO] = 0;
        ks[KS_BACK] = 0;
        var b = logical(K_BACK, wrist);
        if (bend) {
            // BACK, then the menu key: a wrist bend. BACK's own hold ends, and the menu key
            // gets none, so neither its release (the key map) nor a long bend (the menu) acts.
            ks[KS_HOLD + b] = 0;
            return undone != 0 ? A_BEND : A_NOPE;
        }
        if (screen == SC_PLAY && key == b) {
            var s = logical(K_START, wrist);
            if (ks[KS_HOLD + s] != 0 && now - ks[KS_HOLD_AT + s] < BEND_MS) {
                ks[KS_HOLD + s] = 0; // the menu key, then BACK: a wrist bend. No undo, no key map.
                return A_NOPE;
            }
            ks[KS_BACK] = 1;
            ks[KS_BACK_AT] = now;
        }
        if (holdMs(screen, key, wrist) > 0) {
            ks[KS_HOLD + key] = 1;
            ks[KS_HOLD_AT + key] = now;
            return A_WAIT;
        }
        return acted(ks, act(screen, key, false, wrist, flags), now);
    }

    // onKeyReleased, onSelect, onBack, onNextPage, onPreviousPage: a release of `key`.
    function keyRelease(ks as Array<Number>, key as Number, now as Number, screen as Number,
            wrist as Number, flags as Number) as Number {
        if (key < 0 || key >= KEYS) {
            return A_NONE;
        }
        ks[KS_DOWN + key] = 0;
        if (ks[KS_HOLD + key] == 0) {
            return A_NONE;
        }
        ks[KS_HOLD + key] = 0;
        var ms = holdMs(screen, key, wrist);
        if (ms == 0) {
            return A_NONE; // the screen changed under the hold
        }
        return acted(ks, act(screen, key, now - ks[KS_HOLD_AT + key] >= ms, wrist, flags), now);
    }

    // onKey: the last release event of a press that acted, or a whole press on a firmware
    // without onKeyPressed.
    function keyFallback(ks as Array<Number>, key as Number, now as Number, screen as Number,
            wrist as Number, flags as Number) as Number {
        if (key < 0 || key >= KEYS) {
            return A_NONE;
        }
        if (ks[KS_PAIR + key] != 0) {
            ks[KS_PAIR + key] = 0;
            return keyRelease(ks, key, now, screen, wrist, flags);
        }
        if (ks[KS_SEEN + key] != 0 || now - ks[KS_ENTER] < ENTRY_MS || ks[KS_LEAVE] != 0) {
            return A_NONE;
        }
        ks[KS_UNDO] = 0;
        ks[KS_BACK] = 0;
        return acted(ks, act(screen, key, false, wrist, flags), now);
    }

    // Session's tick: the held action of a key whose pending hold is long enough (one per
    // tick; another one due waits for the next tick).
    function holdDue(ks as Array<Number>, now as Number, screen as Number, wrist as Number,
            flags as Number) as Number {
        for (var key = 0; key < KEYS; key++) {
            if (ks[KS_HOLD + key] != 0) {
                var ms = holdMs(screen, key, wrist);
                if (ms == 0) {
                    ks[KS_HOLD + key] = 0; // the screen changed under the hold
                } else if (now - ks[KS_HOLD_AT + key] >= ms) {
                    ks[KS_HOLD + key] = 0;
                    return acted(ks, act(screen, key, true, wrist, flags), now);
                }
            }
        }
        return A_NONE;
    }

    // The wrist-bend guard: `key` going down now on PLAY is the menu key of a bend that began
    // with BACK, the last key that went down: BACK is still down, or it went down (or undid,
    // after a hold) less than BEND_MS ago. keyDown then reverts BACK's undo if it made one
    // (A_BEND), else says nope; BACK's own hold ends, and the menu key gets no hold.
    function bendRevert(ks as Array<Number>, key as Number, now as Number, wrist as Number) as Boolean {
        if (ks[KS_BACK] == 0 || logical(key, wrist) != K_START) {
            return false;
        }
        if (ks[KS_DOWN + logical(K_BACK, wrist)] != 0 || now - ks[KS_BACK_AT] < BEND_MS) {
            return true;
        }
        return ks[KS_UNDO] != 0 && now - ks[KS_UNDO_AT] < BEND_MS;
    }

    // Asks for the deferred exit (an A_LEAVE press asks by itself; also SAVED's timeout, and a
    // phone workout taking the screen from SETUP or FORMAT).
    function leave(ks as Array<Number>, now as Number) as Void {
        ks[KS_LEAVE] = 1;
        ks[KS_LEAVE_AT] = now;
    }

    // Session's tick: true once, when TennisView may pop: LEAVE_MS after the press with no
    // tennis key down and no onKey still to come; LEAVE_MAX_MS after it when only an onKey is
    // missing; LEAVE_HELD_MS after it in any case. A key held down keeps tennis up until its
    // release, so a long BACK or START never ends over idle.
    function leaveDue(ks as Array<Number>, now as Number) as Boolean {
        if (ks[KS_LEAVE] == 0) {
            return false;
        }
        var since = now - ks[KS_LEAVE_AT];
        if (since >= LEAVE_HELD_MS || (since >= LEAVE_MAX_MS && !anyHeld(ks))
                || (since >= LEAVE_MS && !anyDown(ks))) {
            ks[KS_LEAVE] = 0;
            return true;
        }
        return false;
    }

    function anyDown(ks as Array<Number>) as Boolean {
        for (var i = 0; i < KEYS; i++) {
            if (ks[KS_PAIR + i] != 0 || ks[KS_DOWN + i] != 0) {
                return true;
            }
        }
        return false;
    }

    // A tennis key went down and none of its release events came yet.
    function anyHeld(ks as Array<Number>) as Boolean {
        for (var i = 0; i < KEYS; i++) {
            if (ks[KS_DOWN + i] != 0) {
                return true;
            }
        }
        return false;
    }

    // Book-keeping for an action that is carried out: an undo can be reverted by a bend, and
    // a leave starts the deferred exit.
    function acted(ks as Array<Number>, a as Number, now as Number) as Number {
        if (a == A_UNDO) {
            ks[KS_UNDO] = 1;
            ks[KS_UNDO_AT] = now;
        } else if (a == A_LEAVE) {
            leave(ks, now);
        }
        return a;
    }
}
