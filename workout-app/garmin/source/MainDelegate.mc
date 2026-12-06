import Toybox.Lang;
import Toybox.WatchUi;

// Buttons (Epix Pro: START, BACK on the right; LIGHT, UP, DOWN on the left).
//   START / tap      start or finish the set (by phase)
//   UP / DOWN        reps +1 / -1 during rest
//   BACK             undo; held: the workout menu; outside a workout: leave the app
//   hold UP          the workout menu (the watch's own menu gesture)
//   touch and hold   the workout menu
class MainDelegate extends WatchUi.BehaviorDelegate {
    private var _s as Session;

    function initialize(s as Session) {
        BehaviorDelegate.initialize();
        _s = s;
    }

    function onSelect() as Boolean {
        _s.pressStart(false);
        return true;
    }

    function onTap(evt as WatchUi.ClickEvent) as Boolean {
        _s.pressStart(true);
        return true;
    }

    function onHold(evt as WatchUi.ClickEvent) as Boolean {
        _s.openMenu();
        return true;
    }

    function onMenu() as Boolean {
        _s.openMenu();
        return true;
    }

    function onPreviousPage() as Boolean {
        return _s.repsDelta(1);
    }

    function onNextPage() as Boolean {
        return _s.repsDelta(-1);
    }

    // During a workout swipes do nothing, so a sleeve cannot change reps or undo.
    function onSwipe(evt as WatchUi.SwipeEvent) as Boolean {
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

    function onBack() as Boolean {
        return _s.backBehavior();
    }
}
