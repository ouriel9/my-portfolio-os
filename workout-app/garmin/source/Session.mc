import Toybox.Communications;
import Toybox.Lang;
import Toybox.System;
import Toybox.Time;
import Toybox.Timer;
import Toybox.WatchUi;

// The workout as the phone last described it, counted forward locally between
// messages, plus everything the buttons do. One timer drives it all.
class Session {
    const TICK_MS = 250;
    const HELLO_RETRY_MS = 15000;  // ask again while nothing has come back
    const ALIVE_MS = 30000;        // during a workout, hello at least this often: the phone then
                                   // knows the app is open and leaves the rest-end buzz to it
    const STALE_MS = 75000;        // the phone resends every 30 s during a workout
    const WAIT_MS = 10000;         // then the idle screen adds "open the app on the phone"
    const HOLD_MS = 3000;          // ignore older states this long after a press
    const REPS_DEBOUNCE_MS = 450;  // UP / DOWN presses are sent as one absolute value
    const START_DEBOUNCE_MS = 1000;
    const UNDO_DEBOUNCE_MS = 500;
    const UNDO_SAME_RV_MS = 2000;  // the phone drops an `undo` with the same rv within 1.5 s of the
                                   // last one as a copy (GarminLink DEDUPE_MS); 0.5 s more for delivery
    const LONG_PRESS_MS = 700;     // BACK held this long opens the menu
    const MENU_DELAY_MS = 150;     // after the release, so its own BACK cannot close the menu
    const BACK_SWALLOW_MS = 600;
    const ESC_STALE_MS = 4000;
    const TOAST_MS = 1500;
    const BOOT_MS = 10000;         // messages this soon after start may be old ones from the mailbox
    const AGE_SLACK_S = 10;        // a state older than this (phone clock vs watch clock) waited there
    const BYE_MS = 1000;           // Exit app waits at most this long for `bye` to go out

    var txt as Txt;
    var viewVisible as Boolean = false;

    // Last `state` from the phone (protocol v1 field in brackets).
    var hasState as Boolean = false;
    var proto as Number = Proto.OK;
    var phase as Number = Proto.PH_IDLE; // [ph]
    var exName as String = "";            // [ex]
    var setNo as Number = 0;              // [sn]
    var setCount as Number = 0;           // [sc]
    var exNo as Number = 0;               // [en]
    var exCount as Number = 0;            // [ec]
    var load as String = "";              // [w]
    var reps as Number = 0;               // [r]
    var timed as Boolean = false;         // [k] == "time": the set `r` is about is timed
    var secs as Number = 0;               // [d] its seconds: target (ready / working) or held (rest)
    var nextText as String = "";          // [nx]
    var setsDone as Number = 0;           // [sd]
    var setsTotal as Number = 0;          // [st]
    var rev as Number = 0;                // [rv]
    var target as String = "";            // "80 kg × 8", "8 reps" for ready / working
    private var _el0 as Number = 0;       // [el] when received
    private var _rl0 as Number or Null = null; // [rl] when received
    private var _wt0 as Number = 0;       // [wt] when received
    private var _recvAt as Number = 0;    // System.getTimer() when received
    private var _lastTs as Number = 0;    // [ts]
    private var _restTotal as Number = 1;

    var toast as String or Null = null;
    private var _toastUntil as Number or Null = null;

    private var _link as Link;
    private var _timer as Timer.Timer;
    private var _startedAt as Number = 0;
    private var _anyMsg as Boolean = false;
    private var _lastMsgAt as Number = 0;
    private var _lastHelloAt as Number = 0;
    private var _connected as Boolean = true;

    // Rest end: a rest is keyed by when it ends on the phone clock (ts + rl), so a
    // rest extended on the phone (+30 s) buzzes again at its new end.
    private var _restKey as Number or Null = null;
    private var _alertedKey as Number or Null = null;
    private var _prevRlMs as Number or Null = null;

    // Optimistic changes: states older than our last command are ignored for a while.
    private var _holdRv as Number = 0;
    private var _holdUntil as Number or Null = null;
    // START shows WORKING at once. Until the hold ends, a state still showing the
    // phase and set it was pressed on is one the phone sent before it saw the press,
    // whatever its rv (the phone bumps rv on every refresh): it is skipped.
    private var _optPh as Number = -1;
    private var _optSn as Number = -1;
    private var _optEn as Number = -1;
    // The reps row of this rest: shown when the logged set has reps (a timed set,
    // logged with none, arrives as 0) and kept for the rest once shown or edited.
    private var _repsRow as Boolean = false;
    // A reps edit: waiting for its debounce, then sent and waiting for a state that shows it.
    private var _repsSendAt as Number or Null = null;
    private var _sentReps as Number or Null = null;
    private var _sentRepsUntil as Number = 0;

    // Input.
    private var _lastStartAt as Number = 0;
    private var _lastUndoAt as Number = 0;
    private var _lastUndoRv as Number = -1; // the rv the last sent `undo` carried
    private var _escDownAt as Number or Null = null;
    private var _escLong as Boolean = false;
    private var _escUpAt as Number or Null = null;
    private var _menuAt as Number or Null = null;

    private var _dirty as Boolean = true;
    private var _lastKey as Number = -1;

    // Leaving: `bye` sent once; Exit app exits at _exitAt (sooner when it is out).
    private var _byeSent as Boolean = false;
    private var _exitAt as Number or Null = null;

    function initialize() {
        txt = new Txt();
        _link = new Link();
        _timer = new Timer.Timer();
        var now = System.getTimer();
        _startedAt = now;
        _lastStartAt = now - 10000;
        _lastUndoAt = now - 10000;
        _lastHelloAt = now - HELLO_RETRY_MS;
    }

    function start() as Void {
        _connected = System.getDeviceSettings().phoneConnected;
        Communications.registerForPhoneAppMessages(method(:onPhone));
        _timer.start(method(:onTick), TICK_MS, true);
        hello(System.getTimer());
    }

    function stop() as Void {
        _timer.stop();
        Communications.registerForPhoneAppMessages(null);
    }

    // ---- What the screens read ------------------------------------------------

    function isActive() as Boolean {
        return hasState && proto == Proto.OK && phase != Proto.PH_IDLE;
    }

    function phoneConnected() as Boolean {
        return _connected;
    }

    // True when the phone cannot be reached or has gone quiet mid-workout.
    function linkLost(now as Number) as Boolean {
        if (!_connected || _link.failed) {
            return true;
        }
        return isActive() && now - _lastMsgAt > STALE_MS;
    }

    // Nothing from the phone yet, for a while (or a send failed).
    function waitedLong(now as Number) as Boolean {
        return !_anyMsg && (now - _startedAt > WAIT_MS || _link.failed);
    }

    // Seconds into the current phase (set timer in WORKING).
    function elapsed(now as Number) as Number {
        return _el0 + (now - _recvAt) / 1000;
    }

    function workoutSecs(now as Number) as Number {
        return _wt0 + (now - _recvAt) / 1000;
    }

    // Rest left in ms (negative = overtime), or null outside rest.
    function rlMs(now as Number) as Number or Null {
        var rl = _rl0;
        if (rl != null) {
            return rl * 1000 - (now - _recvAt);
        }
        return null;
    }

    // Seconds shown by the rest clock: counting down (rounded up), then overtime.
    function restShown(now as Number) as Number {
        var ms = rlMs(now);
        if (ms != null) {
            return ms > 0 ? (ms + 999) / 1000 : (-ms) / 1000;
        }
        return 0;
    }

    function overtime(now as Number) as Boolean {
        var ms = rlMs(now);
        return ms != null && ms <= 0;
    }

    // Share of the rest still left, 0..1 (the ring).
    function restFrac(now as Number) as Float {
        var ms = rlMs(now);
        if (ms != null && ms > 0) {
            var f = ms.toFloat() / (_restTotal * 1000).toFloat();
            return f > 1.0 ? 1.0 : f;
        }
        return 0.0;
    }

    // `nx` = "<name> · <target>": the two halves (the name may hold " · " itself).
    function nextName() as String {
        var at = lastSep(nextText);
        if (at >= 0) {
            var s = nextText.substring(0, at);
            if (s != null) {
                return s;
            }
        }
        return nextText;
    }

    // The upcoming set's target, with the watch's units (see withUnits).
    function nextTarget() as String {
        var at = lastSep(nextText);
        if (at >= 0) {
            var s = nextText.substring(at + Proto.NX_SEP.length(), nextText.length());
            if (s != null) {
                return withUnits(s);
            }
        }
        return "";
    }

    // REST: the logged set has reps to correct with UP / DOWN (not a timed set).
    function repsEditable() as Boolean {
        return !timed && (_repsRow || _repsSendAt != null || _sentReps != null);
    }

    function markDirty() as Void {
        _dirty = true;
    }

    // ---- Phone messages -------------------------------------------------------

    function onPhone(msg as Communications.PhoneAppMessage) as Void {
        var data = msg.data;
        if (data instanceof Lang.Dictionary) {
            onMessage(data);
        }
    }

    private function onMessage(data as Dictionary) as Void {
        var now = System.getTimer();
        _anyMsg = true;
        _link.failed = false;
        var p = Proto.num(data["p"], 0);
        if (p != Proto.VERSION) {
            // Unknown protocol: ignore the message, ask for an update.
            _lastMsgAt = now;
            proto = p > Proto.VERSION ? Proto.WATCH_OLD : Proto.PHONE_OLD;
            _dirty = true;
            return;
        }
        if (proto != Proto.OK) {
            proto = Proto.OK;
            _dirty = true;
        }
        if (Proto.str(data["t"], "").equals("state")) {
            applyState(data, now);
        } else {
            _lastMsgAt = now;
        }
    }

    private function applyState(d as Dictionary, now as Number) as Void {
        var ts = Proto.num(d["ts"], 0);
        // Older than what is shown (a replayed mailbox message): skip it, unless
        // the phone clock clearly jumped back (not while the mailbox may still be
        // emptying).
        if (hasState && ts < _lastTs && (_lastTs - ts <= 3600 || now - _startedAt <= BOOT_MS)) {
            return;
        }
        // The phone was last heard when it sent this: a state that waited in the
        // mailbox counts that much older (stale after STALE_MS from its sending).
        var late = lateBy(ts, now);
        var ageMs = late * 1000;
        _lastMsgAt = now - (ageMs > STALE_MS ? STALE_MS + 1 : ageMs);

        var rv = Proto.num(d["rv"], 0);
        var ph = Proto.phase(Proto.str(d["ph"], "idle"));
        var sn = Proto.num(d["sn"], 0);
        var en = Proto.num(d["en"], 0);
        var hold = _holdUntil;
        if (hold != null) {
            if (now - hold < 0) {
                if (rv <= _holdRv) {
                    return; // sent before the phone saw our last press
                }
                if (ph == _optPh && sn == _optSn && en == _optEn) {
                    return; // still the phase START was pressed on: sent before the phone saw it
                }
            }
            _holdUntil = null;
        }
        clearOptimistic();

        var wasRest = hasState && phase == Proto.PH_REST;
        var predicted = rlMs(now);
        // The rest on screen goes on (an extension or a refresh): same logged set.
        var sameRest = wasRest && ph == Proto.PH_REST && sn == setNo && en == exNo;
        var r = repsFrom(Proto.num(d["r"], 0), ph, sn, en, sameRest, now);
        var isTimed = Proto.str(d["k"], "").equals(Proto.K_TIME);

        phase = ph;
        exName = Proto.str(d["ex"], "");
        setNo = sn;
        setCount = Proto.num(d["sc"], 0);
        exNo = en;
        exCount = Proto.num(d["ec"], 0);
        load = Proto.str(d["w"], "");
        reps = r;
        timed = isTimed;
        secs = Proto.num(d["d"], 0);
        if (ph == Proto.PH_REST) {
            if (!sameRest) {
                _repsRow = false;
            }
            if (r > 0 && !isTimed) {
                _repsRow = true;
            }
        }
        nextText = Proto.str(d["nx"], "");
        setsDone = Proto.num(d["sd"], 0);
        setsTotal = Proto.num(d["st"], 0);
        // Counted forward from the time it was sent when it waited in the mailbox.
        var el = Proto.num(d["el"], 0);
        var rl = Proto.numOrNull(d["rl"]);
        _el0 = el + late;
        _rl0 = null;
        if (rl != null) {
            _rl0 = rl - late;
        }
        _wt0 = Proto.num(d["wt"], 0) + late;
        rev = rv;
        _recvAt = now;
        _lastTs = ts;
        hasState = true;
        target = targetOf(load, reps, timed, secs);

        if (phase == Proto.PH_REST && rl != null) {
            var total = el + rl;
            _restTotal = total > 0 ? total : 1;
            // Keyed on the phone clock, so it does not depend on `late`.
            var key = ts + rl;
            var oldKey = _restKey;
            var same = false;
            if (wasRest && oldKey != null) {
                same = Ui.absN(key - oldKey) <= 2;
            }
            if (!same) {
                // A new (or moved) rest end: watch for zero from the next tick on.
                _restKey = key;
                _prevRlMs = null;
                if (rl - late > 2) {
                    // Still ahead, so it has not buzzed: it does at zero, even when this
                    // end was passed over before (START, then undo brings the rest back).
                    _alertedKey = null;
                }
            } else if (predicted != null && Ui.absN((rl - late) * 1000 - predicted) <= 3000) {
                // Same rest, consistent with our own count: keep counting, so a zero
                // crossed between two messages still buzzes.
                _prevRlMs = predicted;
            } else {
                // Our count was off (an old message replayed at start): no buzz for the jump.
                _prevRlMs = null;
            }
        } else {
            _prevRlMs = null;
        }
        _dirty = true;
    }

    // The reps to show from a new state. An edit the phone has not shown back yet
    // wins over it: the phone bumps rv on every refresh, so a newer state can still
    // carry the old value.
    private function repsFrom(r as Number, ph as Number, sn as Number, en as Number,
            sameRest as Boolean, now as Number) as Number {
        if (_repsSendAt != null) {
            if (sameRest) {
                return reps; // still being edited; sent when the debounce ends
            }
            if (ph == Proto.PH_WORKING && sn == setNo && en == exNo) {
                // The phone already started the next set: the value would land on it.
                _repsSendAt = null;
            } else {
                flushReps(); // the logged set is still the phone's to correct
            }
        }
        var sent = _sentReps;
        if (sent != null) {
            if (sameRest && r != sent && now - _sentRepsUntil < 0) {
                return reps; // the phone has not caught up with it yet
            }
            _sentReps = null;
        }
        return r;
    }

    // Seconds a state spent waiting in the mailbox before the app started, or 0.
    // Only the first messages after start can be old; later ones arrive as sent,
    // so a watch clock that is a little off cannot shift them.
    private function lateBy(ts as Number, now as Number) as Number {
        if (ts <= 0 || now - _startedAt > BOOT_MS) {
            return 0;
        }
        var age = Time.now().value() - ts;
        if (age <= AGE_SLACK_S) {
            return 0;
        }
        return age < 86400 ? age : 86400;
    }

    // ---- Timer ----------------------------------------------------------------

    function onTick() as Void {
        var now = System.getTimer();
        var exitAt = _exitAt;
        if (exitAt != null) {
            if (now - exitAt >= 0) {
                System.exit();
            }
            return; // no hello after `bye`: it would mark the app open again
        }
        _link.tick(now);

        var connected = System.getDeviceSettings().phoneConnected;
        if (connected != _connected) {
            _connected = connected;
            _dirty = true;
            if (connected) {
                hello(now);
            }
        }
        var helloAge = now - _lastHelloAt;
        if (connected && ((helloAge >= HELLO_RETRY_MS
                && (!_anyMsg || (isActive() && now - _lastMsgAt > STALE_MS)))
                || (isActive() && helloAge >= ALIVE_MS))) {
            hello(now);
        }

        var hold = _holdUntil;
        if (hold != null && now - hold >= 0) {
            // The phone never confirmed the last press: ask for the real state.
            _holdUntil = null;
            clearOptimistic();
            hello(now);
        }
        var due = _repsSendAt;
        if (due != null && now - due >= 0) {
            flushReps();
        }

        trackEsc(now);
        var menuAt = _menuAt;
        if (menuAt != null && now - menuAt >= 0) {
            _menuAt = null;
            openMenu();
        }

        checkRestEnd(now);

        var until = _toastUntil;
        if (until != null && now - until >= 0) {
            _toastUntil = null;
            toast = null;
            _dirty = true;
        }

        var key = frameKey(now);
        if (_dirty || key != _lastKey) {
            _dirty = false;
            _lastKey = key;
            if (viewVisible) {
                WatchUi.requestUpdate();
            }
        }
    }

    // Buzz once when the local rest count crosses zero.
    private function checkRestEnd(now as Number) as Void {
        if (!isActive() || phase != Proto.PH_REST) {
            _prevRlMs = null;
            return;
        }
        var cur = rlMs(now);
        var prev = _prevRlMs;
        if (cur != null && prev != null && prev > 0 && cur <= 0 && !restAlerted()) {
            _alertedKey = _restKey;
            Feedback.restEnd();
            _dirty = true;
        }
        _prevRlMs = cur;
    }

    private function restAlerted() as Boolean {
        var a = _alertedKey;
        var k = _restKey;
        if (a != null && k != null) {
            return Ui.absN(a - k) <= 2;
        }
        return false;
    }

    // Changes whenever the screen would look different (clock seconds, link state).
    private function frameKey(now as Number) as Number {
        var k = 0;
        if (isActive()) {
            if (phase == Proto.PH_REST) {
                k = restShown(now) * 2 + (overtime(now) ? 1 : 0);
            } else if (phase == Proto.PH_DONE) {
                k = workoutSecs(now);
            } else if (phase == Proto.PH_WORKING) {
                k = elapsed(now);
            }
        } else if (waitedLong(now)) {
            k = 1;
        }
        return linkLost(now) ? -2 - k : k;
    }

    // ---- Presses --------------------------------------------------------------

    // START (or a tap): start / finish the set by phase.
    function pressStart() as Void {
        var now = System.getTimer();
        if (now - _lastStartAt < START_DEBOUNCE_MS) {
            return;
        }
        _lastStartAt = now;
        if (proto != Proto.OK) {
            return;
        }
        if (!isActive()) {
            hello(now);
            _dirty = true;
            return;
        }
        if (phase == Proto.PH_READY || phase == Proto.PH_REST) {
            sendCmd("start", null);
            if (phase == Proto.PH_REST) {
                var left = rlMs(now);
                if (left != null && left <= 1000) {
                    // Practically over: a REST message still on its way must not buzz now.
                    _alertedKey = _restKey;
                }
                target = nextTarget();
            }
            hold(now);
            _optPh = phase;
            _optSn = setNo;
            _optEn = exNo;
            // Show the set as started right away; the phone confirms.
            _wt0 = workoutSecs(now);
            phase = Proto.PH_WORKING;
            _el0 = 0;
            _rl0 = null;
            _recvAt = now;
            _prevRlMs = null;
        } else if (phase == Proto.PH_WORKING) {
            sendCmd("finish", null);
            hold(now);
        } else if (phase == Proto.PH_DONE) {
            confirmEnd();
        }
        _dirty = true;
    }

    // UP / DOWN during rest: reps of the set just logged, sent as an absolute value.
    function repsDelta(delta as Number) as Boolean {
        if (!isActive()) {
            return false;
        }
        if (phase != Proto.PH_REST || !repsEditable()) {
            return true; // nothing to edit: the press is used up, not passed on
        }
        var v = reps + delta;
        if (v < 0) {
            v = 0;
        } else if (v > 999) {
            v = 999;
        }
        reps = v;
        _repsRow = true;
        var now = System.getTimer();
        _repsSendAt = now + REPS_DEBOUNCE_MS;
        _holdRv = rev;
        _holdUntil = now + REPS_DEBOUNCE_MS + HOLD_MS;
        _dirty = true;
        return true;
    }

    // BACK: undo the last action on the phone.
    function undo() as Void {
        if (!isActive()) {
            return;
        }
        var now = System.getTimer();
        if (now - _lastUndoAt < UNDO_DEBOUNCE_MS) {
            return;
        }
        // The first undo's state is not on screen yet (same rv): the phone would take this one
        // for a copy of the first and drop it, so it is not sent and shows no "Undo" either.
        // Once that state is shown (a new rv) the next BACK goes through.
        if (rev == _lastUndoRv && now - _lastUndoAt < UNDO_SAME_RV_MS) {
            return;
        }
        _lastUndoAt = now;
        _lastUndoRv = rev;
        sendCmd("undo", null);
        hold(now);
        showToast(txt.undoLabel, now);
    }

    function endRest() as Void {
        if (!isActive() || phase != Proto.PH_REST) {
            return;
        }
        sendCmd("skip", null);
        _alertedKey = _restKey;
        hold(System.getTimer());
    }

    function confirmEnd() as Void {
        WatchUi.pushView(new WatchUi.Confirmation(txt.confirmEnd), new EndConfirmDelegate(self),
            WatchUi.SLIDE_IMMEDIATE);
    }

    function endWorkout() as Void {
        if (!isActive()) {
            return;
        }
        sendCmd("end", null);
        hold(System.getTimer());
    }

    function openMenu() as Void {
        var menu = new WatchUi.Menu2({ :title => txt.menuTitle });
        if (isActive() && phase == Proto.PH_REST) {
            menu.addItem(new WatchUi.MenuItem(txt.endRest, null, :endRest, null));
        }
        if (isActive()) {
            menu.addItem(new WatchUi.MenuItem(txt.endWorkout, null, :endWorkout, null));
        }
        menu.addItem(new WatchUi.MenuItem(txt.exitApp, null, :exitApp, null));
        WatchUi.pushView(menu, new MenuDelegate(self), WatchUi.SLIDE_UP);
    }

    // BACK is tracked by press and release so a long press can open the menu.
    // Outside a workout BACK is left alone and leaves the app.
    function escPressed() as Boolean {
        if (!isActive()) {
            return false;
        }
        _escDownAt = System.getTimer();
        _escLong = false;
        return true;
    }

    function escReleased() as Boolean {
        var down = _escDownAt;
        if (down != null) {
            var now = System.getTimer();
            _escDownAt = null;
            _escUpAt = now;
            if (now - down >= LONG_PRESS_MS) {
                _menuAt = now + MENU_DELAY_MS;
            } else {
                undo();
            }
            return true;
        }
        // Already handled by the BACK behaviour; keep the release from acting too.
        return isActive();
    }

    // The back behaviour comes from the BACK button and from a swipe right that
    // starts at the left edge. Only a press seen going down acts (once, whether the
    // behaviour comes before the release or after it). Anything else is passed on
    // (false) to onSwipe or onKey, which ignore it during a workout, so a sleeve
    // cannot undo a set.
    function backBehavior() as Boolean {
        if (!isActive()) {
            return false;
        }
        if (_escDownAt != null) {
            return escReleased();
        }
        var up = _escUpAt;
        if (up != null && System.getTimer() - up < BACK_SWALLOW_MS) {
            return true;
        }
        return false;
    }

    // KEY_ESC as a whole press (onKey), after an unhandled back behaviour. Some
    // firmware sends it for the edge swipe too, so it also acts only on a press
    // seen going down, and is swallowed otherwise during a workout.
    function escKey() as Boolean {
        if (!isActive()) {
            return false;
        }
        if (_escDownAt != null) {
            return escReleased();
        }
        return true;
    }

    // Exit app: `bye` first, so the phone posts the rest-end alert itself at once
    // (it stays silent while the watch app counts as open, up to 75 s after a hello).
    function leave() as Void {
        if (_exitAt != null) {
            return;
        }
        _exitAt = System.getTimer() + BYE_MS;
        sendBye();
    }

    // ByeListener: `bye` is out (or failed). Exits on the next tick.
    function byeDone() as Void {
        if (_exitAt != null) {
            _exitAt = System.getTimer();
        }
    }

    function sendBye() as Void {
        if (_byeSent) {
            return;
        }
        _byeSent = true;
        try {
            Communications.transmit(Proto.bye(), null, new ByeListener(self));
        } catch (e) {
            byeDone();
        }
    }

    // ---- Internals ------------------------------------------------------------

    function hello(now as Number) as Void {
        _lastHelloAt = now;
        _link.send(Proto.hello());
    }

    private function sendCmd(c as String, v as Number or Null) as Void {
        flushReps();
        _link.send(Proto.cmd(c, v, rev));
    }

    private function flushReps() as Void {
        if (_repsSendAt == null) {
            return;
        }
        _repsSendAt = null;
        _link.send(Proto.cmd("reps", reps, rev));
        var now = System.getTimer();
        _holdRv = rev;
        _holdUntil = now + HOLD_MS;
        _sentReps = reps;
        _sentRepsUntil = now + HOLD_MS;
    }

    private function hold(now as Number) as Void {
        _holdRv = rev;
        _holdUntil = now + HOLD_MS;
        clearOptimistic();
    }

    private function clearOptimistic() as Void {
        _optPh = -1;
        _optSn = -1;
        _optEn = -1;
    }

    private function showToast(text as String, now as Number) as Void {
        toast = text;
        _toastUntil = now + TOAST_MS;
        _dirty = true;
    }

    private function trackEsc(now as Number) as Void {
        var down = _escDownAt;
        if (down != null) {
            var held = now - down;
            if (held > ESC_STALE_MS) {
                _escDownAt = null; // the release never came
            } else if (!_escLong && held >= LONG_PRESS_MS) {
                _escLong = true;
                Feedback.tap(); // release now for the menu
            }
        }
    }

    // "80 kg × 8"; without a load "8 reps" (a lone number reads like anything);
    // a timed set "45 sec" or "+10 kg × 45 sec"; just the load when nothing else is known.
    private function targetOf(w as String, r as Number, isTimed as Boolean, d as Number) as String {
        var what = "";
        if (isTimed) {
            if (d > 0) {
                what = d.toString() + " " + txt.secsUnit;
            }
        } else if (r > 0) {
            what = r.toString();
            if (w.length() == 0) {
                what = what + " " + txt.repsUnit;
            }
        }
        if (what.length() == 0) {
            return w;
        }
        if (w.length() == 0) {
            return what;
        }
        return w + " × " + what;
    }

    // The phone writes an `nx` target as "80 kg × 8", "8" or "45s" (both languages).
    // A bare count gets its unit ("8 reps"); seconds get the watch's word ("45 sec",
    // "+10 kg × 45 sec").
    private function withUnits(t as String) as String {
        var chars = t.toCharArray();
        var n = chars.size();
        var from = n;
        while (from > 0 && isDigit(chars[from - 1])) {
            from -= 1;
        }
        if (n > 0 && from == 0) {
            return t + " " + txt.repsUnit;
        }
        if (n < 2 || chars[n - 1] != 's') {
            return t;
        }
        // The digits right before the "s", at the start or after a space.
        from = n - 1;
        while (from > 0 && isDigit(chars[from - 1])) {
            from -= 1;
        }
        if (from == n - 1 || (from > 0 && chars[from - 1] != ' ')) {
            return t;
        }
        var head = t.substring(0, n - 1);
        if (head == null) {
            return t;
        }
        return head + " " + txt.secsUnit;
    }

    private function isDigit(c as Char) as Boolean {
        var n = c.toNumber();
        return n >= 48 && n <= 57; // '0'..'9'
    }

    // Index of the last " · " in s, or -1.
    private function lastSep(s as String) as Number {
        var sepLen = Proto.NX_SEP.length();
        var at = -1;
        var from = 0;
        while (from < s.length()) {
            var found = -1;
            var tail = s.substring(from, s.length());
            if (tail != null) {
                var i = tail.find(Proto.NX_SEP);
                if (i != null) {
                    found = from + i;
                }
            }
            if (found < 0) {
                break;
            }
            at = found;
            from = found + sepLen;
        }
        return at;
    }
}
