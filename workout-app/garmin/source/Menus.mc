import Toybox.Lang;
import Toybox.System;
import Toybox.WatchUi;

// The drawn menu, confirm and key map (watch redesign spec §4 to §6): one modal layer over the
// workout screen, drawn by MainView and driven by MainDelegate. The workout screen keeps
// running underneath (clock, countdown, the phone's state); the modal only covers it.
//
//   MENU     rows from MenuModel.rows, frozen while open; UP / DOWN move without wrapping,
//            START chooses, BACK closes. A row that went stale says "Not now".
//   CONFIRM  End workout (also START on DONE), Exit app while recording and, outside a workout,
//            Delete the saved match (a stored tennis match the app could not load): START confirms,
//            after a 500 ms guard (START, START on DONE must not save at once); BACK goes back
//            to the menu it came from (or closes).
//   KEYS     the key map from the menu: any key closes it.
// Each closes itself after 10 s without a key.
//
// Everything acts through Session's public functions. "Set N already done" and "Cancel set N"
// go through Session.menuAction, as from the system menu: it checks them against the phase and
// set the menu opened on (Session.menuOpened records them) and sends a v4 phone the right undo.
module Modal {
    const NONE = 0;
    const MENU = 1;
    const CONFIRM = 2;
    const KEYS = 3;

    const CF_END = 1;
    const CF_EXIT = 2;
    const CF_DROP = 3;   // Delete the saved match (TennisRun.dropSaved)

    const TIMEOUT_MS = 10000;
    const CONFIRM_GUARD_MS = 500;
    const REOPEN_MS = 1000;   // the same hold, seen twice (the release and the menu behaviour)

    var mode as Number = NONE;
    var ids as Array<Number> = [] as Array<Number>;
    var sel as Number = 0;
    var kind as Number = 0;          // CF_*
    var fromMenu as Boolean = false; // the confirm came from the menu: BACK goes back there
    var keyAt as Number = 0;         // the last key: the timeout counts from here
    var openedAt as Number = -100000;
    var confirmAt as Number = 0;
    // What the menu is about, kept from when it opened: a row about another phase or set
    // must not act.
    var ph as Number = -1;
    var sk as Number or Null = null;
    var setNo as Number = 0;

    function isOpen() as Boolean {
        return mode != NONE;
    }

    function openMenu(_s as Session, now as Number) as Void {
        if (mode != NONE || now - openedAt < REOPEN_MS) {
            return;
        }
        ids = rowsNow(_s, now);
        sel = 0;
        ph = _s.phase;
        sk = _s.stepKey;
        setNo = _s.setNo;
        _s.menuOpened();
        mode = MENU;
        openedAt = now;
        keyAt = now;
        Feedback.tap();
        WatchUi.requestUpdate();
    }

    // The rows the state offers now.
    function rowsNow(_s as Session, now as Number) as Array<Number> {
        return MenuModel.rows(_s.isActive(), _s.phase, _s.setsDone > 0, _s.autoPace, _s.paused,
            _s.recording(), _s.oneTap, _s.stepKey != null && _s.goReps() != null, _s.overtime(now),
            TennisRun.savedBad());
    }

    function openConfirm(k as Number, menu as Boolean, now as Number) as Void {
        mode = CONFIRM;
        kind = k;
        fromMenu = menu;
        confirmAt = now;
        keyAt = now;
        if (!menu) {
            openedAt = now;
        }
        WatchUi.requestUpdate();
    }

    function close() as Void {
        mode = NONE;
        WatchUi.requestUpdate();
    }

    // The 10 s without a key: the confirm goes back to its menu, anything else closes.
    function tick(now as Number) as Void {
        if (mode == NONE || now - keyAt < TIMEOUT_MS) {
            return;
        }
        if (mode == CONFIRM && fromMenu) {
            mode = MENU;
            keyAt = now;
            WatchUi.requestUpdate();
        } else {
            close();
        }
    }

    // UP (-1) and DOWN (+1).
    function move(dir as Number, now as Number) as Void {
        keyAt = now;
        if (mode == KEYS) {
            close();
        } else if (mode == CONFIRM) {
            Feedback.nope();
        } else if (mode == MENU) {
            var next = MenuModel.step(sel, ids.size(), dir);
            if (next == sel) {
                Feedback.tap(); // the end of the list: no wrap
            }
            sel = next;
            WatchUi.requestUpdate();
        }
    }

    // BACK, short or held: never exits, never starts a set.
    function back(now as Number) as Void {
        keyAt = now;
        if (mode == CONFIRM && fromMenu) {
            mode = MENU;
            WatchUi.requestUpdate();
        } else {
            close();
        }
    }

    // START (KEY_ENTER): choose the row, confirm, or close the key map.
    function enter(_s as Session, now as Number) as Void {
        keyAt = now;
        if (mode == KEYS) {
            close();
        } else if (mode == CONFIRM) {
            if (now - confirmAt < CONFIRM_GUARD_MS) {
                return; // the second press of START, START: swallowed, no nope
            }
            var k = kind;
            close();
            if (k == CF_END) {
                _s.endWorkout();
            } else if (k == CF_DROP) {
                TennisRun.dropSaved();
            } else {
                _s.leave();
            }
        } else if (mode == MENU && sel < ids.size()) {
            choose(_s, ids[sel], now);
        }
    }

    function choose(_s as Session, id as Number, now as Number) as Void {
        if (id == MenuModel.I_BACK) {
            close();
            return;
        }
        if (id == MenuModel.I_KEYS) {
            mode = KEYS;
            WatchUi.requestUpdate();
            return;
        }
        if (!stillValid(_s, id, now)) {
            close();
            _s.menuAction(0); // "Not now": the nope and the toast
            return;
        }
        if (id == MenuModel.I_TENNIS) {
            close();
            TennisRun.openSetup(); // a match needs no phone
        } else if (id == MenuModel.I_DROP_SAVED) {
            openConfirm(CF_DROP, true, now);
        } else if (id == MenuModel.I_END || id == MenuModel.I_FINISH) {
            openConfirm(CF_END, true, now);
        } else if (id == MenuModel.I_EXIT_REC) {
            openConfirm(CF_EXIT, true, now);
        } else if (id == MenuModel.I_EXIT || id == MenuModel.I_EXIT_ON) {
            close();
            _s.leave(); // tells the phone first, then exits
        } else if (id == MenuModel.I_UNDO || id == MenuModel.I_UNDO_HOLD) {
            close();
            _s.undo();
        } else if (id == MenuModel.I_ALREADY_DONE || id == MenuModel.I_CANCEL_SET) {
            close();
            _s.menuAction(id); // a v4 phone's Cancel set is undo "s", not Undo last set's "l"
        } else if (id == MenuModel.I_END_REST) {
            close();
            _s.endRest();
        } else if (id == MenuModel.I_PAUSE || id == MenuModel.I_RESUME) {
            close();
            _s.togglePause();
        } else {
            close();
        }
    }

    // A row is chosen only while the state still offers it, and a row about a set only while
    // that set is still the one on screen.
    function stillValid(_s as Session, id as Number, now as Number) as Boolean {
        var cur = rowsNow(_s, now);
        var found = false;
        for (var i = 0; i < cur.size(); i++) {
            if (cur[i] == id) {
                found = true;
            }
        }
        if (!found) {
            return false;
        }
        if (id == MenuModel.I_ALREADY_DONE || id == MenuModel.I_CANCEL_SET || id == MenuModel.I_END_REST) {
            var k = _s.stepKey;
            return _s.phase == ph && k == sk;
        }
        return true;
    }
}

// The system menu and confirmations: Session's own fallbacks (Session.openMenu, confirmEnd and
// confirmExit still push them). The app opens the drawn ones instead (Modal, MainDelegate).
class MenuDelegate extends WatchUi.Menu2InputDelegate {
    private var _s as Session;

    function initialize(s as Session) {
        Menu2InputDelegate.initialize();
        _s = s;
    }

    function onSelect(item as WatchUi.MenuItem) as Void {
        var raw = item.getId();
        if (!(raw instanceof Number)) {
            return;
        }
        var id = raw as Number;
        if (id == MenuModel.I_TENNIS) {
            WatchUi.popView(WatchUi.SLIDE_IMMEDIATE);
            TennisRun.openSetup();
        } else if (id == MenuModel.I_UNDO) {
            WatchUi.popView(WatchUi.SLIDE_DOWN);
            _s.undo();
        } else if (id == MenuModel.I_ALREADY_DONE || id == MenuModel.I_CANCEL_SET) {
            WatchUi.popView(WatchUi.SLIDE_DOWN);
            _s.menuAction(id);
        } else if (id == MenuModel.I_END_REST) {
            WatchUi.popView(WatchUi.SLIDE_DOWN);
            _s.endRest();
        } else if (id == MenuModel.I_PAUSE || id == MenuModel.I_RESUME) {
            WatchUi.popView(WatchUi.SLIDE_DOWN);
            _s.togglePause();
        } else if (id == MenuModel.I_END) {
            WatchUi.popView(WatchUi.SLIDE_IMMEDIATE);
            Modal.openConfirm(Modal.CF_END, false, System.getTimer());
        } else if (id == MenuModel.I_EXIT_REC) {
            WatchUi.popView(WatchUi.SLIDE_IMMEDIATE);
            Modal.openConfirm(Modal.CF_EXIT, false, System.getTimer());
        } else if (id == MenuModel.I_EXIT || id == MenuModel.I_EXIT_ON) {
            _s.leave(); // tells the phone first, then exits
        }
    }

    function onBack() as Void {
        WatchUi.popView(WatchUi.SLIDE_DOWN);
    }
}

class EndConfirmDelegate extends WatchUi.ConfirmationDelegate {
    private var _s as Session;

    function initialize(s as Session) {
        ConfirmationDelegate.initialize();
        _s = s;
    }

    function onResponse(response as WatchUi.Confirm) as Boolean {
        if (response == WatchUi.CONFIRM_YES) {
            _s.endWorkout();
        }
        return true;
    }
}

class ExitConfirmDelegate extends WatchUi.ConfirmationDelegate {
    private var _s as Session;

    function initialize(s as Session) {
        ConfirmationDelegate.initialize();
        _s = s;
    }

    function onResponse(response as WatchUi.Confirm) as Boolean {
        if (response == WatchUi.CONFIRM_YES) {
            _s.leave();
        }
        return true;
    }
}
