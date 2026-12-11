import Toybox.Lang;
import Toybox.WatchUi;

// The tennis keys (design §2.2). A press acts on key-down (onKeyPressed). Its release events,
// onKeyReleased, a behaviour and onKey, in whatever order the firmware sends them, go to
// TennisRun, where TennisMap pairs them with the press that acted (or, on a firmware that
// never sends onKeyPressed, lets onKey act once). Touch does nothing, and BACK never pops
// the view by itself: only TennisRun leaves tennis, after the release.
class TennisDelegate extends WatchUi.BehaviorDelegate {
    function initialize() {
        BehaviorDelegate.initialize();
    }

    // A key as TennisMap names it (K_*), or -1 for a key tennis does not use.
    private function keyOf(evt as WatchUi.KeyEvent) as Number {
        var k = evt.getKey();
        if (k == WatchUi.KEY_UP) {
            return TennisMap.K_UP;
        }
        if (k == WatchUi.KEY_DOWN) {
            return TennisMap.K_DOWN;
        }
        if (k == WatchUi.KEY_ENTER) {
            return TennisMap.K_START;
        }
        if (k == WatchUi.KEY_ESC) {
            return TennisMap.K_BACK;
        }
        return -1;
    }

    // Key-down: the press acts now (score, buzz, redraw in the same frame).
    function onKeyPressed(evt as WatchUi.KeyEvent) as Boolean {
        var k = keyOf(evt);
        if (k >= 0) {
            TennisRun.press(k);
        }
        return true;
    }

    // The release: false, so the behaviour and onKey still follow and are paired too.
    function onKeyReleased(evt as WatchUi.KeyEvent) as Boolean {
        var k = keyOf(evt);
        if (k >= 0) {
            TennisRun.release(k);
        }
        return false;
    }

    // The end of a press: the pairing, or the whole press on a firmware without onKeyPressed.
    // Always true, so BACK never closes the view here.
    function onKey(evt as WatchUi.KeyEvent) as Boolean {
        var k = keyOf(evt);
        if (k >= 0) {
            TennisRun.fallback(k);
        }
        return true;
    }

    // The behaviours of a key's release: they end a hold and pass on (to onKey for a key,
    // to onTap / onSwipe for touch).
    function onSelect() as Boolean {
        TennisRun.release(TennisMap.K_START);
        return false;
    }

    function onBack() as Boolean {
        TennisRun.release(TennisMap.K_BACK);
        return false;
    }

    function onNextPage() as Boolean {
        TennisRun.release(TennisMap.K_DOWN);
        return false;
    }

    function onPreviousPage() as Boolean {
        TennisRun.release(TennisMap.K_UP);
        return false;
    }

    // A held UP has already scored on key-down.
    function onMenu() as Boolean {
        return true;
    }

    // Touch is off during tennis (a towel over the screen scores nothing).
    function onTap(click as WatchUi.ClickEvent) as Boolean {
        return true;
    }

    function onSwipe(swipe as WatchUi.SwipeEvent) as Boolean {
        return true;
    }

    function onHold(click as WatchUi.ClickEvent) as Boolean {
        return true;
    }

    function onRelease(click as WatchUi.ClickEvent) as Boolean {
        return true;
    }
}
