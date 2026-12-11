import Toybox.Lang;
import Toybox.System;
import Toybox.WatchUi;

// The menu (hold UP, hold BACK, or touch and hold); its items are MenuModel.items, in
// that order: Undo last set / Set N already done / Cancel set N / End rest / Pause or Resume /
// End workout (asks first) / Exit app (asks first while the watch records). The two set items
// go through Session.menuAction, which checks them again: the menu may have stayed open while
// the phone moved on.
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
        if (id == MenuModel.I_UNDO) {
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
            _s.confirmEnd();
        } else if (id == MenuModel.I_EXIT_REC) {
            WatchUi.popView(WatchUi.SLIDE_IMMEDIATE);
            _s.confirmExit();
        } else if (id == MenuModel.I_EXIT || id == MenuModel.I_EXIT_ON) {
            _s.leave(); // tells the phone first, then exits
        }
    }

    function onBack() as Void {
        WatchUi.popView(WatchUi.SLIDE_DOWN);
    }
}

// "End and save the workout?" -> `cmd end` on yes. The confirmation closes itself.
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

// "Exit? The recording so far is saved" -> leave on yes (the recording is saved first).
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
