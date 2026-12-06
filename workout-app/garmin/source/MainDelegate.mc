import Toybox.Lang;
import Toybox.WatchUi;

// Buttons (Epix Pro: START, BACK on the right; LIGHT, UP, DOWN on the left).
//   START / tap      start or finish the set (by phase)
//   UP / DOWN        reps +1 / -1 during rest
//   BACK             undo; held: the workout menu; outside a workout: leave the app
//   hold UP          the workout menu (the watch's own menu gesture)
//   touch and hold   the workout menu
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
        _s.pressStart();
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
            return _s.repsDelta(1);
        }
        if (key == WatchUi.KEY_DOWN) {
            return _s.repsDelta(-1);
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
        if (evt.getKey() == WatchUi.KEY_ESC) {
            return _s.escPressed();
        }
        return false;
    }

    function onKeyReleased(evt as WatchUi.KeyEvent) as Boolean {
        if (evt.getKey() == WatchUi.KEY_ESC) {
            return _s.escReleased();
        }
        return false;
    }
}
