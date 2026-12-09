import Toybox.Lang;
import Toybox.System;
import Toybox.WatchUi;

// The workout menu (long-press BACK, hold UP, or touch and hold):
// End rest (in rest) / End workout (asks first) / Exit app.
class MenuDelegate extends WatchUi.Menu2InputDelegate {
    private var _s as Session;

    function initialize(s as Session) {
        Menu2InputDelegate.initialize();
        _s = s;
    }

    function onSelect(item as WatchUi.MenuItem) as Void {
        var id = item.getId();
        if (id == :endRest) {
            WatchUi.popView(WatchUi.SLIDE_DOWN);
            _s.endRest();
        } else if (id == :endWorkout) {
            WatchUi.popView(WatchUi.SLIDE_IMMEDIATE);
            _s.confirmEnd();
        } else if (id == :exitApp) {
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
