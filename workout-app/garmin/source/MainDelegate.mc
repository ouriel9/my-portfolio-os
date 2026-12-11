import Toybox.Lang;
import Toybox.System;
import Toybox.WatchUi;

// The buttons of the workout screen (V3-WORKOUT-UX §2.8, D38) and of the drawn menu, confirm
// and key map on top of it (watch redesign spec §4.4, §5, §6; Menus.mc: Modal).
//
// Outside a modal every press goes to Session as before: START (and a tap) is START, a short
// BACK is LAP, UP and DOWN are reps, and the menu opens on hold UP, hold BACK or touch and
// hold. The menu is the drawn one: this delegate times the UP and BACK holds itself and opens
// it on the release (a hold Session never sees released, so Session's own system menu never
// opens), and START on DONE opens the drawn End confirm.
//
// While a modal is open: onSelect returns false, so the button's KEY_ENTER goes on to onKey,
// which chooses or confirms, and a tap goes on to onTap, which ignores it. UP moves up on its
// release (or its onKey, whichever comes first), DOWN moves down on onKey (the page
// behaviours return false so that it arrives), BACK closes (also outside a workout, so it
// never exits the app there), and nothing else acts.
//
// A press whose release this delegate kept from Session (the hold that opened the menu) leaves
// Session holding it as down for up to 4 s (Session forgets it then); until then the trailing
// behaviour and onKey of that key are swallowed, and only a fresh press reaches Session.
class MainDelegate extends WatchUi.BehaviorDelegate {
    private var _s as Session;

    const HOLD_MS = 680;     // a hold opens the menu (Session's own is 700: this one comes first)
    const SWALLOW_MS = 600;  // the behaviour and onKey that follow a release this delegate used
    const STALE_MS = 4300;   // Session forgets a press it saw go down after 4 s (and a tick)

    private var _upAt as Number or Null = null;     // UP went down
    private var _upToS as Boolean = false;          // ... and Session saw it go down
    private var _upTaken as Boolean = false;        // ... and its hold opened the menu
    private var _upDoneAt as Number = -100000;      // a release this delegate used
    private var _upStaleUntil as Number or Null = null;
    private var _escAt as Number or Null = null;
    private var _escToS as Boolean = false;
    private var _escDoneAt as Number = -100000;
    private var _escStaleUntil as Number or Null = null;

    function initialize(s as Session) {
        BehaviorDelegate.initialize();
        _s = s;
    }

    // START, and a tap on the screen.
    function onSelect() as Boolean {
        if (Modal.isOpen()) {
            return false; // KEY_ENTER goes on to onKey; a tap to onTap
        }
        var now = System.getTimer();
        if (!_s.isActive()) {
            if (_s.proto == Proto.PHONE_OLD) {
                _s.hello(now); // "Try again" on the update phone screen: an updated phone answers
            }
            _s.press(ButtonMap.B_START);
            return true;
        }
        if (!_s.pendingUndo(now) && ButtonMap.cmd(ButtonMap.B_START, _s.phase, _s.overtime(now), _s.oneTap,
                _s.autoPace) == ButtonMap.A_CONFIRM_END) {
            Modal.openConfirm(Modal.CF_END, false, now); // DONE: "End and save the workout?"
            return true;
        }
        _s.press(ButtonMap.B_START);
        return true;
    }

    function onTap(click as WatchUi.ClickEvent) as Boolean {
        return Modal.isOpen();
    }

    function onRelease(click as WatchUi.ClickEvent) as Boolean {
        return Modal.isOpen();
    }

    function onHold(click as WatchUi.ClickEvent) as Boolean {
        if (!Modal.isOpen()) {
            Modal.openMenu(_s, System.getTimer());
        }
        return true;
    }

    // Hold UP: the firmware's menu behaviour, while UP is still down. Its release is then
    // swallowed (it must not move the menu or change reps).
    function onMenu() as Boolean {
        if (Modal.isOpen()) {
            return true;
        }
        if (_upAt != null) {
            _upTaken = true;
        }
        Modal.openMenu(_s, System.getTimer());
        return true;
    }

    function onPreviousPage() as Boolean {
        return false;
    }

    function onNextPage() as Boolean {
        return false;
    }

    function onBack() as Boolean {
        var now = System.getTimer();
        if (Modal.isOpen()) {
            if (now - _escDoneAt >= SWALLOW_MS) {
                _escDoneAt = now;
                Modal.back(now);
            }
            return true;
        }
        if (now - _escDoneAt < SWALLOW_MS) {
            return true; // the behaviour after a release that opened or closed the menu
        }
        if (!_escToS && staleEsc(now)) {
            return _s.isActive();
        }
        var used = _s.backBehavior();
        if (_escToS) {
            // Session took this press as LAP now (the behaviour came before the release): the
            // release must not open the menu.
            _escToS = false;
            _escAt = null;
        }
        return used;
    }

    function onKey(evt as WatchUi.KeyEvent) as Boolean {
        var key = evt.getKey();
        var now = System.getTimer();
        if (Modal.isOpen()) {
            if (key == WatchUi.KEY_ENTER) {
                Modal.enter(_s, now);
            } else if (key == WatchUi.KEY_DOWN) {
                Modal.move(1, now);
            } else if (key == WatchUi.KEY_UP) {
                if (now - _upDoneAt >= SWALLOW_MS) {
                    _upDoneAt = now;
                    Modal.move(-1, now);
                }
            } else if (key == WatchUi.KEY_ESC) {
                if (now - _escDoneAt >= SWALLOW_MS) {
                    _escDoneAt = now;
                    Modal.back(now);
                }
            }
            return true;
        }
        if (key == WatchUi.KEY_UP) {
            if (now - _upDoneAt < SWALLOW_MS || staleUp(now)) {
                return true;
            }
            return _s.upKey();
        }
        if (key == WatchUi.KEY_DOWN) {
            return _s.press(ButtonMap.B_DOWN);
        }
        if (key == WatchUi.KEY_ESC) {
            if (now - _escDoneAt < SWALLOW_MS) {
                return true;
            }
            if (!_escToS && staleEsc(now)) {
                return _s.isActive();
            }
            return _s.escKey();
        }
        return false;
    }

    function onSwipe(swipe as WatchUi.SwipeEvent) as Boolean {
        return Modal.isOpen() || _s.isActive();
    }

    function onKeyPressed(evt as WatchUi.KeyEvent) as Boolean {
        var key = evt.getKey();
        var now = System.getTimer();
        if (key == WatchUi.KEY_ESC) {
            _escAt = now;
            _escToS = false;
            if (Modal.isOpen()) {
                return true;
            }
            _escToS = _s.escPressed();
            if (_escToS) {
                _escStaleUntil = null; // Session has this press now, not an old one
            }
            return _escToS;
        }
        if (key == WatchUi.KEY_UP) {
            _upAt = now;
            _upTaken = false;
            _upToS = false;
            if (Modal.isOpen()) {
                return true;
            }
            _upToS = true;
            _upStaleUntil = null;
            return _s.upPressed();
        }
        return false;
    }

    function onKeyReleased(evt as WatchUi.KeyEvent) as Boolean {
        var key = evt.getKey();
        var now = System.getTimer();
        if (key == WatchUi.KEY_ESC) {
            var down = _escAt;
            var toS = _escToS;
            _escAt = null;
            _escToS = false;
            if (Modal.isOpen()) {
                if (down != null) {
                    _escDoneAt = now;
                    Modal.back(now);
                }
                return true;
            }
            if (now - _escDoneAt < SWALLOW_MS) {
                return true;
            }
            if (down != null && now - down >= HOLD_MS && (toS || !_s.isActive())) {
                // Held: the drawn menu. Session never hears this release, so its own menu
                // (LONG_BACK) never opens; the press it holds goes stale.
                if (toS) {
                    _escStaleUntil = down + STALE_MS;
                }
                _escDoneAt = now;
                Modal.openMenu(_s, now);
                return true;
            }
            if (!toS) {
                return _s.isActive(); // Session never saw this press go down
            }
            return _s.escReleased();
        }
        if (key == WatchUi.KEY_UP) {
            var down = _upAt;
            var toS = _upToS;
            _upAt = null;
            _upToS = false;
            if (_upTaken) {
                _upTaken = false; // the hold that opened the menu
                if (toS) {
                    _upStaleUntil = (down != null ? down : now) + STALE_MS;
                }
                _upDoneAt = now;
                return true;
            }
            if (Modal.isOpen()) {
                if (down != null) {
                    _upDoneAt = now;
                    Modal.move(-1, now);
                }
                return true;
            }
            if (down != null && toS && now - down >= HOLD_MS) {
                _upStaleUntil = down + STALE_MS;
                _upDoneAt = now;
                Modal.openMenu(_s, now);
                return true;
            }
            if (!toS) {
                return true;
            }
            return _s.upReleased();
        }
        return false;
    }

    private function staleUp(now as Number) as Boolean {
        var until = _upStaleUntil;
        return until != null && now - until < 0;
    }

    private function staleEsc(now as Number) as Boolean {
        var until = _escStaleUntil;
        return until != null && now - until < 0;
    }
}
