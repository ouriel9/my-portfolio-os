import Toybox.Lang;
import Toybox.WatchUi;

// Buttons (Epix Pro: START, BACK on the right; LIGHT, UP, DOWN on the left). What each
// press does is ButtonMap.cmd (V3-WORKOUT-UX §2.8), by phase and by phone:
//   START / tap      a v3 phone, manual pace (D38): start the set, and in a set mark it
//                    done ("Set N already done" in the menu logs it in one press); a v2
//                    phone: start or finish the set
//   BACK (LAP)       a v3 phone: as START (in DONE: the undo hint); a v2 phone: undo
//   UP / DOWN        reps +1 / -1 of the set just logged, or (v3, GO) of the next one
//   BACK held        the menu (MenuModel; its first item undoes the last set);
//                    outside a workout BACK leaves the app
//   hold UP          the menu, in every state (the watch's own menu gesture). UP is
//                    tracked by press and release, as BACK is, so a hold never also
//                    changes reps (owner directive 2)
//   touch and hold   the menu
//
// The touch screen makes behaviours too (epix2pro51mm simulator.json): a swipe
// down is the previous page, a swipe up or left the next page, a swipe right that
// starts at the left edge is back, a tap is select. A behaviour handler that
// returns true hides the low-level event; one that returns false passes it on
// (onKey for a button, onSwipe for a swipe). So the page behaviours always pass,
// the buttons act in onKey and swipes end in onSwipe, which ignores them during a
// workout: a sleeve or a towel cannot change reps or undo a set.
class MainDelegate extends WatchUi.BehaviorDelegate {
    private var _s as Session;

    function initialize(s as Session) {
        BehaviorDelegate.initialize();
        _s = s;
    }

    // START, or a tap on the screen.
    function onSelect() as Boolean {
        _s.press(ButtonMap.B_START);
        return true;
    }

    function onHold(click as WatchUi.ClickEvent) as Boolean {
        _s.openMenu();
        return true;
    }

    function onMenu() as Boolean {
        _s.openMenu();
        return true;
    }

    function onPreviousPage() as Boolean {
        return false;
    }

    function onNextPage() as Boolean {
        return false;
    }

    function onBack() as Boolean {
        return _s.backBehavior();
    }

    // The physical buttons, after their behaviour passed.
    function onKey(evt as WatchUi.KeyEvent) as Boolean {
        var key = evt.getKey();
        if (key == WatchUi.KEY_UP) {
            return _s.upKey();
        }
        if (key == WatchUi.KEY_DOWN) {
            return _s.press(ButtonMap.B_DOWN);
        }
        if (key == WatchUi.KEY_ESC) {
            return _s.escKey();
        }
        return false;
    }

    // During a workout swipes do nothing.
    function onSwipe(swipe as WatchUi.SwipeEvent) as Boolean {
        return _s.isActive();
    }

    function onKeyPressed(evt as WatchUi.KeyEvent) as Boolean {
        var key = evt.getKey();
        if (key == WatchUi.KEY_ESC) {
            return _s.escPressed();
        }
        if (key == WatchUi.KEY_UP) {
            return _s.upPressed();
        }
        return false;
    }

    function onKeyReleased(evt as WatchUi.KeyEvent) as Boolean {
        var key = evt.getKey();
        if (key == WatchUi.KEY_ESC) {
            return _s.escReleased();
        }
        if (key == WatchUi.KEY_UP) {
            return _s.upReleased();
        }
        return false;
    }
}
