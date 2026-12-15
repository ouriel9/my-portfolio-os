import Toybox.Lang;
import Toybox.System;
import Toybox.WatchUi;

// The buttons of the workout screen (V3-WORKOUT-UX §2.8, D38) and of the drawn menu, confirm
// and key map on top of it (watch redesign spec §4.4, §5, §6; Menus.mc: Modal).
//
// Touch never acts (D53): a tap, a touch and hold and a release on the screen change nothing on
// any screen, menus and confirms included, and send nothing; swipes do nothing during a workout.
// onSelect, the behaviour of both a tap and START, never acts either: it returns false, so a tap
// goes on to onTap (ignored) and START's KEY_ENTER goes on to onKey.
//
// START acts on key-down (D54): during a workout onKeyPressed(KEY_ENTER) starts the set, marks it
// done or opens the End confirm in the same frame, before the key is let go; the onSelect and
// onKey that follow its release are swallowed. On the idle and update screens START still acts on
// its onKey (after the release): opening tennis on key-down would hand the release to the tennis
// view, which would take it for a press of its own. A firmware that sends no key-down gets the
// whole press on onKey. A START that goes down while a modal is open chooses or confirms on its
// onKey, as before (the confirm's 0.5 s guard still applies).
//
// Outside a modal every other press goes to Session as before: a short BACK is LAP (on its
// release, since holding BACK opens the menu), UP and DOWN are reps, and the menu opens on hold
// UP or hold BACK. The menu is the drawn one: this delegate times the UP and BACK holds itself
// and opens it on the release (a hold Session never sees released, so Session's own system menu
// never opens).
//
// While a modal is open: UP moves up on its release or its onKey, whichever comes first (once
// per press), DOWN moves down on onKey (the page behaviours return false so that it arrives),
// BACK closes on its release, behaviour or onKey, whichever comes first (also outside a workout,
// so it never exits the app there), and nothing else acts; holding UP in the menu does nothing.
//
// A hold opens the drawn menu also when its behaviour or onKey comes before its release (then
// Session never hears that press end, as with a release).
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
    // A press seen going down while a modal was open, not yet acted on: the first of its
    // release, behaviour and onKey acts, the others do nothing.
    private var _upPend as Boolean = false;
    private var _escPend as Boolean = false;
    // START (KEY_ENTER): the press seen going down, and whether its key-down was taken here
    // (it acted on a workout screen, or it is kept for the open modal: _enterPend).
    private var _enterAt as Number or Null = null;
    private var _enterUpAt as Number = -100000;
    private var _enterTaken as Boolean = false;
    private var _enterPend as Boolean = false;

    function initialize(s as Session) {
        BehaviorDelegate.initialize();
        _s = s;
    }

    // The behaviour of START and of a tap: never acts (D53, D54). False, so a tap goes on to
    // onTap and START's KEY_ENTER to onKey, where its key-down pairing decides.
    function onSelect() as Boolean {
        return false;
    }

    // What START does now: on key-down during a workout, else on its onKey. DONE: the End confirm.
    private function startPress(now as Number) as Void {
        if (!_s.isActive()) {
            if (_s.proto == Proto.PHONE_OLD) {
                _s.hello(now); // "Try again" on the update phone screen: an updated phone answers
            }
            _s.press(ButtonMap.B_START);
            return;
        }
        if (!_s.pendingUndo(now) && ButtonMap.cmd(ButtonMap.B_START, _s.phase, _s.overtime(now), _s.oneTap,
                _s.autoPace) == ButtonMap.A_CONFIRM_END) {
            Modal.openConfirm(Modal.CF_END, false, now); // DONE: "End and save the workout?"
            return;
        }
        _s.press(ButtonMap.B_START);
    }

    // Touch does nothing anywhere (D53): no set starts or ends, no buzz, no redraw, no menu.
    function onTap(click as WatchUi.ClickEvent) as Boolean {
        return true;
    }

    function onRelease(click as WatchUi.ClickEvent) as Boolean {
        return true;
    }

    function onHold(click as WatchUi.ClickEvent) as Boolean {
        return true;
    }

    // Hold UP: the firmware's menu behaviour, while UP is still down. Its release is then
    // swallowed (it must not move the menu or change reps).
    function onMenu() as Boolean {
        if (Modal.isOpen()) {
            _upPend = false; // hold UP in the menu: its release does not move it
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
            modalBack(now);
            return true;
        }
        if (now - _escDoneAt < SWALLOW_MS) {
            return true; // the behaviour after a release that opened or closed the menu
        }
        if (!_escToS && staleEsc(now)) {
            return _s.isActive();
        }
        if (heldEsc(now)) {
            return true;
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
        if (key == WatchUi.KEY_ENTER) {
            return enterKey(now);
        }
        if (Modal.isOpen()) {
            if (key == WatchUi.KEY_DOWN) {
                Modal.move(1, now);
            } else if (key == WatchUi.KEY_UP) {
                if (_upPend || (_upAt == null && now - _upDoneAt >= SWALLOW_MS)) {
                    _upPend = false;
                    _upDoneAt = now;
                    Modal.move(-1, now);
                }
            } else if (key == WatchUi.KEY_ESC) {
                modalBack(now);
            }
            return true;
        }
        if (key == WatchUi.KEY_UP) {
            if (now - _upDoneAt < SWALLOW_MS || staleUp(now)) {
                return true;
            }
            if (heldUp(now)) {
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
            if (heldEsc(now)) {
                return true;
            }
            var used = _s.escKey();
            if (_escToS) {
                // Session took this press now (onKey came before the release): the release
                // must not open the menu, as in onBack.
                _escToS = false;
                _escAt = null;
            }
            return used;
        }
        return false;
    }

    function onSwipe(swipe as WatchUi.SwipeEvent) as Boolean {
        return Modal.isOpen() || _s.isActive();
    }

    function onKeyPressed(evt as WatchUi.KeyEvent) as Boolean {
        var key = evt.getKey();
        var now = System.getTimer();
        if (key == WatchUi.KEY_ENTER) {
            _enterAt = now;
            _enterPend = false;
            _enterTaken = true;
            if (Modal.isOpen()) {
                _enterPend = true; // the modal chooses or confirms on this press's onKey
                return true;
            }
            if (!_s.isActive()) {
                _enterTaken = false; // idle and update: START acts on its onKey, as before
                return false;
            }
            startPress(now); // the set starts or is done now, with its buzz, in this frame
            return true;
        }
        if (key == WatchUi.KEY_ESC) {
            _escAt = now;
            _escToS = false;
            _escPend = false;
            if (Modal.isOpen()) {
                _escPend = true;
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
            _upPend = false;
            if (Modal.isOpen()) {
                _upPend = true;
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
        if (key == WatchUi.KEY_ENTER) {
            _enterAt = null;
            _enterUpAt = now;
            return false; // its behaviour and onKey still come, and are paired in enterKey
        }
        if (key == WatchUi.KEY_ESC) {
            var down = _escAt;
            var toS = _escToS;
            _escAt = null;
            _escToS = false;
            if (Modal.isOpen()) {
                if (down != null) {
                    if (_escPend) {
                        Modal.back(now);
                    }
                    _escPend = false;
                    _escDoneAt = now;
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
                    if (_upPend) {
                        Modal.move(-1, now);
                    }
                    _upPend = false;
                    _upDoneAt = now;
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

    // KEY_ENTER as a whole press (onKey, after its release). A press that acted on key-down is
    // used up (its release must not act again); one that went down while a modal was open
    // chooses or confirms now (nothing when the modal closed meanwhile); a press whose key-down
    // this delegate did not take (idle, update, a firmware without key-down) acts now.
    private function enterKey(now as Number) as Boolean {
        var taken = _enterTaken && (_enterAt != null || now - _enterUpAt < SWALLOW_MS);
        var pend = _enterPend;
        _enterTaken = false;
        _enterPend = false;
        if (taken) {
            if (pend && Modal.isOpen()) {
                Modal.enter(_s, now);
            }
            return true;
        }
        if (Modal.isOpen()) {
            Modal.enter(_s, now);
            return true;
        }
        startPress(now);
        return true;
    }

    // BACK in a modal (its release, behaviour or onKey, whichever comes first): one step back. A
    // behaviour with no press seen going down (the edge swipe) acts unless a release just did.
    private function modalBack(now as Number) as Void {
        if (_escPend || (_escAt == null && now - _escDoneAt >= SWALLOW_MS)) {
            _escPend = false;
            _escDoneAt = now;
            Modal.back(now);
        }
    }

    // BACK held, its behaviour or onKey ahead of its release: the drawn menu now, as its release
    // would open it. Session never hears this press end (its own menu stays shut).
    private function heldEsc(now as Number) as Boolean {
        var down = _escAt;
        if (!_escToS || down == null) {
            return false;
        }
        if (now - down < HOLD_MS) {
            return false;
        }
        _escStaleUntil = down + STALE_MS;
        _escAt = null;
        _escToS = false;
        _escDoneAt = now;
        Modal.openMenu(_s, now);
        return true;
    }

    // The same for UP when its onKey comes ahead of its release without a menu behaviour.
    private function heldUp(now as Number) as Boolean {
        var down = _upAt;
        if (!_upToS || down == null) {
            return false;
        }
        if (now - down < HOLD_MS) {
            return false;
        }
        _upStaleUntil = down + STALE_MS;
        _upAt = null;
        _upToS = false;
        _upDoneAt = now;
        Modal.openMenu(_s, now);
        return true;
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
