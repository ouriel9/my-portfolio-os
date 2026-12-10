import Toybox.Application;
import Toybox.Communications;
import Toybox.Lang;
import Toybox.System;
import Toybox.Time;
import Toybox.Timer;
import Toybox.WatchUi;

// The workout as the phone last described it, counted forward locally between
// messages, plus everything the buttons do (mapped by ButtonMap). One timer drives it
// all, the recorder's heart-rate sampling included.
class Session {
    const TICK_MS = 250;
    const HELLO_RETRY_MS = 15000;  // ask again while nothing has come back
    const ALIVE_MS = 30000;        // during a workout, hello at least this often: the phone then
                                   // knows the app is open and leaves the rest-end buzz to it
    const STALE_MS = 75000;        // the phone resends every 30 s during a workout
    const WAIT_MS = 10000;         // then the idle screen adds "open the app on the phone"
    const HOLD_MS = 3000;          // ignore older states this long after a press
    const REPS_DEBOUNCE_MS = 450;  // UP / DOWN presses are sent as one absolute value
    // Press guards (D38), measured on the watch's own screen, never silent (a refused press
    // buzzes "nope"): the phone's SET_GUARD_MS and START_GUARD_MS / LOG_GUARD_MS.
    const SET_GUARD_MS = 3000;     // done: the set on screen has run at least this long
    const START_GUARD_MS = 2000;   // start, or "Set N already done", from a rest: this long after
                                   // the log the rest on screen began with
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
    const LOG_WAIT_MS = 8000;      // after START logs: "Logged" until a newer state, else ask again
    const HINT_MS = 6000;          // the first-run hint of the one-tap map
    const UNDO_HINT_MS = 2000;     // LAP in DONE: "Undo: hold BACK"
    const FRESH_STATE_S = 60;      // a state older than this (from the mailbox) starts no recording
    const MENU_GUARD_MS = 1000;    // the menu opens once per hold, whichever event comes first
    const EDGE_WAIT_MS = 1500;     // auto pace: after a local 0, a state that moved on may come first
    const HOLD_STEP_S = 10;        // auto pace: UP adds this much to the hold or the countdown
    const HOLD_MAX_S = 3600;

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
    // v3 (V3-WORKOUT-UX §2.8). Absent from a v2 phone: the v2 map and screens stay.
    var oneTap as Boolean = false;        // [ot] the one-tap button map
    var memo as String = "";              // [mm] the station memo
    var isPr as Boolean = false;          // [pr] the set just logged is a record
    var nextReps as Number or Null = null; // [nr] rest: the reps of the GO target
    var loggedNo as Number = 0;           // [gn] rest: the number of the set just logged
    var stepKey as Number or Null = null; // [sk] the set the screen is about
    var autoPace as Boolean = false;      // [au] auto pace (phase 4): the auto button map
    var paused as Boolean = false;        // [pz] auto pace is paused
    // Stretch auto pace (V3-CONTRACTS §14.3): the side of the hold, the next one, the switch.
    var side as String = "";              // [lr] "l" | "r" | ""
    var nextSide as String = "";          // [nlr] the next hold's side (in a hold)
    var switching as Boolean = false;     // [sw] the next hold is the same item, other side
    var nextHold as Number = 0;           // [nd] a countdown: the next hold's seconds
    var cues as Array<Number> or Null = null; // [cu] PNF cue offsets inside the hold (s)
    private var _el0 as Number = 0;       // [el] when received
    private var _rl0 as Number or Null = null; // [rl] when received
    private var _wt0 as Number = 0;       // [wt] when received
    private var _recvAt as Number = 0;    // System.getTimer() when received
    private var _cntAt as Number = 0;     // the hold / rest counts run from here (moves on resume)
    private var _pauseAt as Number or Null = null; // auto pace: the counts froze here (pz)
    private var _edgeKey as Number = -1;  // auto pace: the hold or countdown (sk, phase) that hit 0
    private var _edgeAt as Number = 0;
    private var _edgeSent as Number = -1; // ... whose ae / as went out
    private var _edgeSends as Number = 0; // ... how many times (AutoEdge.MAX_SENDS at most)
    private var _edgeSentAt as Number = 0; // ... the last time
    private var _stateAt as Number = 0;   // System.getTimer() when the last state was applied
    private var _cueKey as Number = -1;
    private var _cueNext as Number = 0;   // the next cue of this hold to buzz
    private var _wasAuto as Boolean = false;
    private var _nextRest as Number or Null = null; // [nrs] the countdown after this hold
    private var _rolled as Boolean = false; // showing a countdown the phone has not sent yet
    private var _prevPh as Number = -1;   // the phase before the state being applied
    private var _ownPress as Boolean = false; // that state answers one of the watch's presses
    private var _doneBuzzed as Boolean = false; // the last hold's 0 gave the session-done buzz
    private var _lastTs as Number = 0;    // [ts]
    private var _restTotal as Number = 1;

    var toast as String or Null = null;
    private var _toastUntil as Number or Null = null;

    private var _link as Link;
    private var _rec as Recorder;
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

    // START logged a set: "Logged" shows, and START / LAP wait, until a state newer than
    // _loggedRv arrives or LOG_WAIT_MS pass.
    private var _loggedUntil as Number or Null = null;
    private var _loggedRv as Number = 0;
    // An nreps edit of the GO target (V3-WORKOUT-UX §2.8), like the reps edit above.
    private var _nrLocal as Number or Null = null;
    private var _nrSk as Number = -1;
    private var _nrSendAt as Number or Null = null;
    private var _nrUntil as Number = 0;
    private var _loggedEx as Number = 0;     // [en] of the set just logged (the cursor's before the rest)
    private var _hintSeen as Boolean = false;
    private var _hintUntil as Number or Null = null;
    private var _shownBpm as Number = 0;

    // Input.
    private var _lastUndoAt as Number = 0;
    private var _lastUndoRv as Number = -1; // the rv the last sent `undo` carried
    private var _escDownAt as Number or Null = null;
    private var _escLong as Boolean = false;
    private var _escUpAt as Number or Null = null;
    private var _menuAt as Number or Null = null;
    // UP is tracked by press and release, as BACK is (owner directive 2): holding UP opens
    // the menu and never also changes reps.
    private var _upDownAt as Number or Null = null;
    private var _upUpAt as Number or Null = null;
    private var _upPending as Boolean = false;       // this UP press has not acted yet
    private var _upMenu as Boolean = false;          // the menu opened during this UP press
    private var _menuShownAt as Number or Null = null;
    private var _menuPh as Number = -1;           // the phase and set the open menu is about
    private var _menuSk as Number or Null = null;

    private var _dirty as Boolean = true;
    private var _lastKey as Number = -1;

    // Leaving: `bye` sent once; Exit app exits at _exitAt (sooner when it is out).
    private var _byeSent as Boolean = false;
    private var _exitAt as Number or Null = null;

    function initialize() {
        txt = new Txt();
        _link = new Link();
        _rec = new Recorder(_link);
        _timer = new Timer.Timer();
        var now = System.getTimer();
        _startedAt = now;
        _lastUndoAt = now - 10000;
        _lastHelloAt = now - HELLO_RETRY_MS;
        try {
            _hintSeen = Application.Storage.getValue("otHint") == true;
        } catch (e) {
        }
    }

    function start() as Void {
        _connected = System.getDeviceSettings().phoneConnected;
        Communications.registerForPhoneAppMessages(method(:onPhone));
        _timer.start(method(:onTick), TICK_MS, true);
        hello(System.getTimer());
    }

    // The app is closing: the recording so far is saved first (V3-SPEC §7.1).
    function stop() as Void {
        _rec.appStopping();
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
        return _el0 + (countNow(now) - _cntAt) / 1000;
    }

    // The clock the counts read: frozen while auto pace is paused.
    private function countNow(now as Number) as Number {
        var p = _pauseAt;
        return p != null ? p : now;
    }

    // Milliseconds into the hold (auto pace).
    function elapsedMs(now as Number) as Number {
        return _el0 * 1000 + (countNow(now) - _cntAt);
    }

    function workoutSecs(now as Number) as Number {
        return _wt0 + (now - _recvAt) / 1000;
    }

    // Rest left in ms (negative = overtime), or null outside rest.
    function rlMs(now as Number) as Number or Null {
        var rl = _rl0;
        if (rl != null) {
            return rl * 1000 - (countNow(now) - _cntAt);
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

    // The change shows in this frame, not at the next tick (a press, a state from the phone).
    private function redraw(now as Number) as Void {
        _dirty = false;
        _lastKey = frameKey(now);
        if (viewVisible) {
            WatchUi.requestUpdate();
        }
    }

    // ---- v3 screens (V3-WORKOUT-UX §2.8, V3-SPEC §5.6) -------------------------

    // The watch is recording the workout: the red dot.
    function recording() as Boolean {
        return _rec.isRecording();
    }

    // The latest heart rate, 0 when there is none (the rest screen).
    function heartRate(now as Number) as Number {
        return _rec.liveBpm(now);
    }

    // START logged a set and the phone has not shown it yet: "Logged".
    function justLogged() as Boolean {
        return _loggedUntil != null;
    }

    // The first-run hint of the one-tap map.
    function hintShown() as Boolean {
        return _hintUntil != null;
    }

    // The reps of the GO target, what START logs: an edit not shown back yet, else READY's
    // [r] or a rest's [nr]. Null for a timed set.
    function goReps() as Number or Null {
        var v = _nrLocal;
        if (v != null) {
            return v;
        }
        if (phase == Proto.PH_READY) {
            return timed ? null : reps;
        }
        return nextReps;
    }

    // UP / DOWN change the GO target (the chevrons on GO).
    function goEditable() as Boolean {
        return oneTap && stepKey != null && goReps() != null;
    }

    // GO's target, "80×8"; a timed set "45 sec".
    function goText() as String {
        var g = goReps();
        if (g != null) {
            return compactOf(g);
        }
        return phase == Proto.PH_READY ? target : nextTarget();
    }

    // WORKING's target, "80×8".
    function workText() as String {
        return timed ? target : compactOf(reps);
    }

    // REST: the set just logged, "Set 2 · 8 logged" ("Set 2 · 45 sec" for a timed set).
    function loggedLine() as String {
        var what = "";
        if (timed) {
            if (secs > 0) {
                what = secs.toString() + " " + txt.secsUnit;
            }
        } else if (repsEditable()) {
            what = Ui.fill(txt.loggedFmt, reps.toString());
        }
        if (loggedNo <= 0) {
            return what;
        }
        var head = txt.setLabel + " " + loggedNo.toString();
        return what.length() > 0 ? head + " · " + what : head;
    }

    // REST: "Next: Set 3/4 · 80×8".
    function nextLine() as String {
        var line = txt.nextLabel + ": " + txt.setLabel + " " + setNo.toString() + "/" + setCount.toString();
        var what = goText();
        return what.length() > 0 ? line + " · " + what : line;
    }

    // The compact load (V3-WORKOUT-UX §2.8), "80×8": the number that starts [w], × the reps.
    // Without one (bodyweight, a band) the long form: "8 reps", "Band × 8".
    function compactOf(r as Number) as String {
        var n = leadNumber(load);
        if (n.length() == 0) {
            return targetOf(load, r, false, 0);
        }
        return r > 0 ? n + "×" + r.toString() : load;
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
        _ownPress = hold != null;
        clearOptimistic();

        var wasRest = hasState && phase == Proto.PH_REST;
        var predicted = rlMs(now);
        // The rest on screen goes on (an extension or a refresh): same logged set.
        var sameRest = wasRest && ph == Proto.PH_REST && sn == setNo && en == exNo;
        var r = repsFrom(Proto.num(d["r"], 0), ph, sn, en, sameRest, now);
        var isTimed = Proto.str(d["k"], "").equals(Proto.K_TIME);
        var prevEn = exNo;
        var prevSk = stepKey;
        var hadState = hasState;

        _prevPh = hadState ? phase : -1;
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
        _stateAt = now;
        _cntAt = now;
        _lastTs = ts;
        hasState = true;
        target = targetOf(load, reps, timed, secs);
        applyV3(d, prevEn, prevSk, hadState, late, now);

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
        redraw(now);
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

    // The v3 keys of a state (V3-WORKOUT-UX §2.8, V3-SPEC §5.2), after the v2 ones.
    private function applyV3(d as Dictionary, prevEn as Number, prevSk as Number or Null,
            hadState as Boolean, late as Number, now as Number) as Void {
        var sk = Proto.numOrNull(d["sk"]);
        var nr = Proto.numOrNull(d["nr"]);
        keepNreps(sk, nr, now);
        oneTap = Proto.num(d["ot"], 0) == 1;
        var wasAuto = _wasAuto;
        var wasSwitch = switching;
        autoPace = Proto.num(d["au"], 0) == 1;
        paused = Proto.num(d["pz"], 0) == 1;
        _pauseAt = null;
        if (autoPace && paused) {
            // el / rl came frozen at the pause: no time in transit to add
            _pauseAt = now;
            _el0 -= late;
            var r0 = _rl0;
            if (r0 != null) {
                _rl0 = r0 + late;
            }
        }
        side = Proto.str(d["lr"], "");
        nextSide = Proto.str(d["nlr"], "");
        switching = Proto.num(d["sw"], 0) == 1;
        nextHold = Proto.num(d["nd"], 0);
        _nextRest = Proto.numOrNull(d["nrs"]);
        cues = Proto.nums(d["cu"], 8);
        _rolled = false;
        if (phase == Proto.PH_DONE && wasAuto) {
            if (!_doneBuzzed) {
                Feedback.buzz(3, Feedback.LONG_MS); // the guided session is done (V3-SPEC §9.5)
            }
        } else if (wasAuto && autoPace && !_ownPress && prevSk != null) {
            autoBoundary(prevSk * 8 + _prevPh, sk, wasSwitch);
        }
        _wasAuto = autoPace;
        if (phase != Proto.PH_DONE && (sk == null || sk * 8 + phase != _edgeKey)) {
            _doneBuzzed = false;
        }
        memo = Proto.str(d["mm"], "");
        isPr = Proto.num(d["pr"], 0) == 1;
        nextReps = nr;
        loggedNo = Proto.num(d["gn"], 0);
        stepKey = sk;
        if (_loggedUntil != null && rev > _loggedRv) {
            _loggedUntil = null; // the phone shows what START did
        }
        if (oneTap && !_hintSeen) {
            _hintSeen = true;
            _hintUntil = now + HINT_MS;
            try {
                Application.Storage.setValue("otHint", true);
            } catch (e) {
            }
        }
        // A rest is about the set the cursor was on before it moved (a refresh keeps it).
        if (phase == Proto.PH_REST) {
            if (!hadState || prevSk == null) {
                _loggedEx = exNo;
            } else if (sk == null || sk != prevSk) {
                _loggedEx = prevEn;
            }
        }

        // Garmin phase 2b: the recording and the heart-rate stream.
        var sid = Proto.str(d["sid"], "");
        if (phase == Proto.PH_IDLE) {
            _rec.onIdle(sid, Proto.str(d["ls"], ""), Proto.str(d["le"], ""));
        } else if (late < FRESH_STATE_S) {
            // A state that waited in the mailbox (the app opened long after) starts nothing.
            _rec.onState(sid, Proto.num(d["rec"], 0) == 1, Proto.num(d["hs"], 1) != 0,
                Proto.str(d["ak"], "strength"), phase, sk, now);
            if (phase == Proto.PH_REST && loggedNo > 0) {
                _rec.onLogged(_loggedEx, loggedNo, reps, Proto.floatOrNull(d["wkg"]), timed ? secs : 0);
            }
        }
        var hg = Proto.numOrNull(d["hg"]);
        var hn = Proto.numOrNull(d["hn"]);
        if (hg != null && hn != null) {
            _rec.onAck(sid, hg, hn, now);
        }
    }

    // An nreps edit outlives states until one shows it (or HOLD_MS after it went out), unless
    // the GO target moved to another set: then it is dropped, never sent to the wrong one.
    private function keepNreps(sk as Number or Null, nr as Number or Null, now as Number) as Void {
        var v = _nrLocal;
        if (v != null) {
            if (sk == null || sk != _nrSk || (phase != Proto.PH_READY && phase != Proto.PH_REST)) {
                _nrLocal = null;
                _nrSendAt = null;
            } else if (_nrSendAt == null) {
                var shown = phase == Proto.PH_READY ? reps : nr;
                if ((shown != null && shown == v) || now - _nrUntil >= 0) {
                    _nrLocal = null;
                }
            }
        }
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
        var nrDue = _nrSendAt;
        if (nrDue != null && now - nrDue >= 0) {
            flushNreps();
        }
        var logged = _loggedUntil;
        if (logged != null && now - logged >= 0) {
            // START's log was never shown back: ask for the real state.
            _loggedUntil = null;
            _dirty = true;
            hello(now);
        }
        var hint = _hintUntil;
        if (hint != null && now - hint >= 0) {
            _hintUntil = null;
            _dirty = true;
        }

        _rec.tick(now);
        if (isActive() && phase == Proto.PH_REST) {
            if (overtime(now)) {
                _rec.boundary(stepKey); // the rest reached 0: the GO moment opens the next lap
            }
            var bpm = _rec.liveBpm(now);
            if (bpm != _shownBpm) {
                _shownBpm = bpm;
                _dirty = true;
            }
        }

        trackEsc(now);
        trackUp(now);
        var menuAt = _menuAt;
        if (menuAt != null && now - menuAt >= 0) {
            _menuAt = null;
            openMenu();
        }

        checkAuto(now);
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
        if (!isActive() || phase != Proto.PH_REST || autoPace) {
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

    // ---- Auto pace (V3-SPEC §9.6, V3-CONTRACTS §14.5) -------------------------
    // The watch counts the hold and the countdown down from the last state. At 0 it vibrates
    // (§9.5), waits EDGE_WAIT_MS for a state that moved on, then sends `ae` / `as` with the
    // step key, once per (sk, phase), and again (AutoEdge) while the phone's states still show it. The phone applies it only while its cursor is still
    // there, so whichever side advances first wins.

    // Milliseconds left in the hold or the countdown; null outside them.
    function autoLeftMs(now as Number) as Number or Null {
        if (phase == Proto.PH_WORKING) {
            return secs * 1000 - elapsedMs(now);
        }
        if (phase == Proto.PH_REST) {
            return rlMs(now);
        }
        return null;
    }

    // Whole seconds left (rounded up, never below 0).
    function autoLeft(now as Number) as Number {
        var ms = autoLeftMs(now);
        if (ms == null || ms <= 0) {
            return 0;
        }
        return (ms + 999) / 1000;
    }

    // Share still left, 0..1 (the ring).
    function autoFrac(now as Number) as Float {
        var ms = autoLeftMs(now);
        var total = phase == Proto.PH_WORKING ? secs : _restTotal;
        if (ms == null || ms <= 0 || total <= 0) {
            return 0.0;
        }
        var f = ms.toFloat() / (total * 1000).toFloat();
        return f > 1.0 ? 1.0 : f;
    }

    private function checkAuto(now as Number) as Void {
        var sk = stepKey;
        if (!isActive() || !autoPace || paused || sk == null) {
            return;
        }
        var left = autoLeftMs(now);
        if (left == null) {
            return;
        }
        var key = sk * 8 + phase;
        if (phase == Proto.PH_WORKING) {
            checkCues(key, now);
        }
        if (left > 0) {
            if (left > EDGE_WAIT_MS && _edgeKey == key) {
                // +10 s after the 0, or a resume: this hold or countdown reaches 0 again later
                _edgeKey = -1;
                _edgeSent = -1;
                _doneBuzzed = false;
            }
            return;
        }
        if (_edgeKey != key) {
            _edgeKey = key;
            _edgeAt = now;
            edgeBuzz();
            _dirty = true;
            return;
        }
        if (!_rolled && now - _edgeAt >= EDGE_WAIT_MS && _holdUntil == null
                && AutoEdge.due(key, _edgeSent, _edgeSends, _edgeSentAt, _stateAt, now)) {
            // the first send, or again: a state after it still shows this hold or countdown
            _edgeSends = _edgeSent == key ? _edgeSends + 1 : 1;
            _edgeSent = key;
            _edgeSentAt = now;
            _link.send(Proto.cmdSk(phase == Proto.PH_WORKING ? "ae" : "as", null, rev, sk));
            hold(now);
            rollOver(now);
        }
    }

    // §9.5: a hold ends → 2 short (the last one: the session is done, 3 long); a countdown ends
    // into the same item's next side → 1 short (the hold starts), into a new item → 1 long.
    private function edgeBuzz() as Void {
        if (phase == Proto.PH_WORKING && nextText.length() == 0 && _nextRest == null) {
            Feedback.buzz(3, Feedback.LONG_MS);
            _doneBuzzed = true;
        } else if (phase == Proto.PH_WORKING) {
            Feedback.buzz(2, Feedback.SHORT_MS);
        } else if (switching) {
            Feedback.buzz(1, Feedback.SHORT_MS);
        } else {
            Feedback.buzz(1, Feedback.LONG_MS);
        }
    }

    // The phone crossed a boundary before the watch's own count did (it ran a little ahead, or
    // a press on the phone): the same vibration as at a local 0, once.
    private function autoBoundary(prevKey as Number, sk as Number or Null, wasSwitch as Boolean) as Void {
        if (sk == null || _edgeKey == prevKey || sk * 8 + phase == prevKey) {
            return;
        }
        if (_prevPh == Proto.PH_WORKING && phase == Proto.PH_REST) {
            Feedback.buzz(2, Feedback.SHORT_MS);
        } else if (phase == Proto.PH_WORKING && _prevPh == Proto.PH_REST) {
            Feedback.buzz(1, wasSwitch ? Feedback.SHORT_MS : Feedback.LONG_MS);
        }
    }

    // After `ae` / `as`: the next boundary shows at once (V3-CONTRACTS §14.3); the phone's state
    // confirms it. A hold rolls into the countdown `nrs` names (none after the last hold, or
    // with no countdown: the phone's state comes first). That countdown's step key is not known
    // until the phone sends it, so it sends no `as` of its own.
    private function rollOver(now as Number) as Void {
        if (phase == Proto.PH_WORKING) {
            var nr = _nextRest;
            if (nr == null || nr <= 0) {
                return;
            }
            _optPh = phase;
            _optSn = setNo;
            _optEn = exNo;
            phase = Proto.PH_REST;
            _el0 = 0;
            _rl0 = nr;
            _restTotal = nr;
            nextHold = secs;
            side = nextSide;
            nextSide = "";
            exName = nextName();
            _rolled = true;
        } else {
            if (nextHold <= 0) {
                return;
            }
            _optPh = phase;
            _optSn = setNo;
            _optEn = exNo;
            phase = Proto.PH_WORKING;
            _el0 = 0;
            _rl0 = null;
            secs = nextHold;
            nextText = "";
            _nextRest = null;
        }
        _cntAt = now;
        _pauseAt = null;
        _dirty = true;
    }

    // A PNF cue inside the hold (push → relax): 1 short, once each. Cues already behind the
    // count when the hold is first seen are skipped, never buzzed late.
    private function checkCues(key as Number, now as Number) as Void {
        var cs = cues;
        if (cs == null) {
            return;
        }
        var e = elapsedMs(now);
        if (_cueKey != key) {
            _cueKey = key;
            _cueNext = 0;
            while (_cueNext < cs.size() && cs[_cueNext] * 1000 <= e) {
                _cueNext += 1;
            }
            return;
        }
        if (_cueNext < cs.size() && e >= cs[_cueNext] * 1000) {
            _cueNext += 1;
            Feedback.buzz(1, Feedback.SHORT_MS);
        }
    }

    // UP: 10 s more for the hold or the countdown, sent as the new total (absolute, X16) with the
    // phase it is for (ph), and shown at once. Quick presses send 40 then 50 (Link keeps the newest one still queued);
    // the phone's dedupe drops only a repeat of the same total.
    private function addHold(now as Number) as Void {
        var sk = stepKey;
        if (sk == null) {
            return;
        }
        var total = phase == Proto.PH_WORKING ? secs : _restTotal;
        var v = total + HOLD_STEP_S;
        if (v > HOLD_MAX_S) {
            v = HOLD_MAX_S;
        }
        if (v == total) {
            return;
        }
        if (phase == Proto.PH_WORKING) {
            secs = v;
        } else {
            var rl = _rl0;
            if (rl != null) {
                _rl0 = rl + (v - total);
            }
            _restTotal = v;
        }
        _link.send(Proto.holdCmd(v, rev, sk, phase == Proto.PH_WORKING));
        hold(now);
        Feedback.tap();
    }

    // "Right" / "Left" / "" (the side of [lr] or [nlr]).
    function sideWord(code as String) as String {
        if (code.equals("l")) {
            return txt.left;
        }
        if (code.equals("r")) {
            return txt.right;
        }
        return "";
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
            if (autoPace && (phase == Proto.PH_REST || phase == Proto.PH_WORKING)) {
                k = autoLeft(now);
            } else if (phase == Proto.PH_REST) {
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

    // A button (MainDelegate), mapped by ButtonMap.cmd (V3-WORKOUT-UX §2.8, D38). True when the
    // press is used up; false passes it on (outside a workout BACK leaves the app). The screen
    // shows what it did in this frame (redraw), its haptic plays before anything is sent, and a
    // refused press buzzes "nope" and changes nothing (guards in startSet, logSet, finishSet).
    function press(button as Number) as Boolean {
        var now = System.getTimer();
        if (!isActive()) {
            if (button == ButtonMap.B_START) {
                if (proto == Proto.OK) {
                    hello(now);
                }
                redraw(now);
                return true;
            }
            return false;
        }
        _rec.pressed(now);
        if (_hintUntil != null) {
            _hintUntil = null; // the press still acts
        }
        var a = ButtonMap.cmd(button, phase, overtime(now), oneTap, autoPace);
        var used = true;
        if (_loggedUntil != null && a != ButtonMap.A_MENU) {
            refuse(null, now); // START logged: wait for the phone to show it
        } else if (a == ButtonMap.A_START) {
            startSet(now);
        } else if (a == ButtonMap.A_DONE) {
            logSet(now); // D38: the running set is done (log {sk})
        } else if (a == ButtonMap.A_FINISH) {
            finishSet(now);
        } else if (a == ButtonMap.A_UNDO) {
            undo();
        } else if (a == ButtonMap.A_REPS) {
            used = repsDelta(button == ButtonMap.B_UP ? 1 : -1);
        } else if (a == ButtonMap.A_NREPS) {
            nrepsDelta(button == ButtonMap.B_UP ? 1 : -1, now);
        } else if (a == ButtonMap.A_CONFIRM_END) {
            confirmEnd();
        } else if (a == ButtonMap.A_MENU) {
            _menuAt = now + MENU_DELAY_MS;
        } else if (a == ButtonMap.A_UNDO_HINT) {
            showToastFor(txt.undoHint, UNDO_HINT_MS, now);
        } else if (a == ButtonMap.A_PAUSE) {
            togglePause();
        } else if (a == ButtonMap.A_HOLD) {
            addHold(now);
        }
        redraw(now);
        return used;
    }

    // A refused press: three weak ticks, the reason when there is one, nothing else changes.
    private function refuse(why as String or Null, now as Number) as Void {
        Feedback.nope();
        if (why != null) {
            showToast(why, now);
        }
    }

    // A v2 phone's START in a set, or auto pace's skip of a hold (DOWN): `finish`.
    private function finishSet(now as Number) as Void {
        if (!autoPace && elapsedMs(now) < SET_GUARD_MS) {
            refuse(null, now); // the set on screen began less than 3 s ago: a bounce of its start
            return;
        }
        Feedback.done();
        sendCmd("finish", null);
        hold(now);
    }

    // The set starts: WORKING at once, the phone confirms. A start opens the set's lap now
    // (V3-WORKOUT-UX §2.7 case 3).
    private function startSet(now as Number) as Void {
        if (!autoPace && phase == Proto.PH_REST && elapsedMs(now) < START_GUARD_MS) {
            refuse(null, now); // the rest on screen began less than 2 s ago: a bounce of the done
            return;
        }
        Feedback.start();
        flushReps();
        flushNreps();
        var sk = stepKey;
        // `sk` names the set the screen shows (a phone before sync v4 starts its cursor anyway).
        _link.send(sk != null ? Proto.cmdSk("start", null, rev, sk) : Proto.cmd("start", null, rev));
        _rec.boundary(sk);
        if (phase == Proto.PH_REST) {
            var left = rlMs(now);
            if (left != null && left <= 1000) {
                // Practically over: a REST message still on its way must not buzz now.
                _alertedKey = _restKey;
            }
            target = nextTarget();
            var g = goReps();
            timed = g == null;
            if (g != null) {
                reps = g;
            }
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
        _cntAt = now;
        _pauseAt = null;
        if (autoPace && _optPh == Proto.PH_REST && nextHold > 0) {
            secs = nextHold; // the countdown's next hold, until the phone's state shows it
        }
        _prevRlMs = null;
    }

    // START in the one-tap map: the set `sk` names is done (V3-WORKOUT-UX §2.8). "Logged"
    // shows until the phone's state does; START and LAP wait meanwhile.
    private function logSet(now as Number) as Void {
        var sk = stepKey;
        if (sk == null) {
            return;
        }
        var early = phase == Proto.PH_WORKING ? SET_GUARD_MS : (phase == Proto.PH_REST ? START_GUARD_MS : 0);
        if (elapsedMs(now) < early) {
            refuse(null, now); // a bounce: the set, or the rest after the last log, just began
            return;
        }
        Feedback.done();
        if (phase == Proto.PH_REST) {
            _alertedKey = _restKey; // this rest is over: no buzz for it from here on
        }
        flushReps();
        flushNreps();
        _link.send(Proto.cmdSk("log", null, rev, sk));
        _rec.boundary(sk); // the watch's own START in a rest (§2.7 case 2); in GO the lap is open
        hold(now);
        _loggedRv = rev;
        _loggedUntil = now + LOG_WAIT_MS;
    }

    // UP / DOWN on GO: the reps of the GO target, sent as an absolute value with its `sk`.
    private function nrepsDelta(delta as Number, now as Number) as Void {
        var sk = stepKey;
        var cur = goReps();
        if (sk == null || cur == null) {
            return;
        }
        var v = cur + delta;
        if (v < 0) {
            v = 0;
        } else if (v > 999) {
            v = 999;
        }
        _nrLocal = v;
        _nrSk = sk;
        Feedback.tap();
        _nrSendAt = now + REPS_DEBOUNCE_MS;
        _holdRv = rev;
        _holdUntil = now + REPS_DEBOUNCE_MS + HOLD_MS;
    }

    // UP / DOWN during rest: reps of the set just logged, sent as an absolute value.
    private function repsDelta(delta as Number) as Boolean {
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
        Feedback.tap();
        var now = System.getTimer();
        _repsSendAt = now + REPS_DEBOUNCE_MS;
        _holdRv = rev;
        _holdUntil = now + REPS_DEBOUNCE_MS + HOLD_MS;
        _dirty = true;
        return true;
    }

    // Undo the last action on the phone: BACK on a v2 phone, the menu's first item on v3.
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

    // Exit app while the watch records (V3-SPEC §5.6): the recording so far is saved.
    function confirmExit() as Void {
        WatchUi.pushView(new WatchUi.Confirmation(txt.confirmExit), new ExitConfirmDelegate(self),
            WatchUi.SLIDE_IMMEDIATE);
    }

    function endWorkout() as Void {
        if (!isActive()) {
            return;
        }
        sendCmd("end", null);
        hold(System.getTimer());
    }

    // Auto pace: START, or the menu's Pause / Resume (V3-SPEC §5.4). Shown at once; the
    // phone confirms with `pz`.
    function togglePause() as Void {
        if (!isActive() || !autoPace) {
            return;
        }
        var now = System.getTimer();
        sendCmd(paused ? "resume" : "pause", null);
        var p = _pauseAt;
        if (paused && p != null) {
            _cntAt += now - p; // the counts go on from where they froze
            _pauseAt = null;
        } else if (!paused) {
            _pauseAt = now;
        }
        paused = !paused;
        Feedback.tap();
        hold(now);
        redraw(now);
    }

    // The menu (MenuModel): hold UP, hold BACK, or touch and hold, in every state. Outside a
    // workout it holds Exit app alone.
    function openMenu() as Void {
        var now = System.getTimer();
        var shown = _menuShownAt;
        if (shown != null && now - shown < MENU_GUARD_MS) {
            return; // the same hold, seen twice (the release and the menu behaviour)
        }
        _menuShownAt = now;
        if (_upDownAt != null) {
            _upMenu = true; // its release must not change reps
        }
        // What the set items are about: menuAction checks it again when one is chosen.
        _menuPh = phase;
        _menuSk = stepKey;
        var menu = new WatchUi.Menu2({ :title => txt.menuTitle });
        var ids = MenuModel.items(isActive(), phase, setsDone > 0, autoPace, paused, recording(),
            oneTap, stepKey != null && goReps() != null);
        for (var i = 0; i < ids.size(); i++) {
            menu.addItem(menuItem(ids[i]));
        }
        WatchUi.pushView(menu, new MenuDelegate(self), WatchUi.SLIDE_UP);
    }

    private function menuItem(id as Number) as WatchUi.MenuItem {
        var label = txt.exitApp;
        var sub = null;
        if (id == MenuModel.I_UNDO) {
            label = txt.undoLast;
        } else if (id == MenuModel.I_ALREADY_DONE) {
            label = Ui.fill(txt.alreadyDoneFmt, setNo.toString());
        } else if (id == MenuModel.I_CANCEL_SET) {
            label = Ui.fill(txt.cancelSetFmt, setNo.toString());
        } else if (id == MenuModel.I_END_REST) {
            label = txt.endRest;
        } else if (id == MenuModel.I_PAUSE) {
            label = txt.pause;
        } else if (id == MenuModel.I_RESUME) {
            label = txt.resume;
        } else if (id == MenuModel.I_END) {
            label = txt.endWorkout;
        } else if (id == MenuModel.I_EXIT_ON || id == MenuModel.I_EXIT_REC) {
            sub = txt.goesOn;
        }
        return new WatchUi.MenuItem(label, sub, id, null);
    }

    // The menu's set items (D38), checked again now: the menu may have stayed open while the
    // phone moved on, and an item about another set or phase must not act ("Not now").
    function menuAction(id as Number) as Void {
        var now = System.getTimer();
        var sk = stepKey;
        var same = isActive() && phase == _menuPh && sk == _menuSk;
        if (id == MenuModel.I_ALREADY_DONE && same && sk != null
                && (phase == Proto.PH_READY || phase == Proto.PH_REST)) {
            logSet(now);
        } else if (id == MenuModel.I_CANCEL_SET && same && phase == Proto.PH_WORKING) {
            undo(); // in a set the newest change on the phone is its start
        } else {
            refuse(txt.notNow, now);
        }
        redraw(now);
    }

    // What START does now, for its hint beside the START button: "" outside a workout,
    // while "Logged" waits for the phone, and under the first-run hint (which names START).
    function startHint(now as Number) as String {
        if (!isActive() || justLogged() || hintShown()) {
            return "";
        }
        var l = MenuModel.startLabel(phase, overtime(now), oneTap, autoPace, paused);
        if (l == MenuModel.L_START) {
            return txt.startStart;
        }
        if (l == MenuModel.L_DONE) {
            return txt.startDone;
        }
        if (l == MenuModel.L_END_SET) {
            return txt.startEndSet;
        }
        if (l == MenuModel.L_FINISH) {
            return txt.startFinish;
        }
        if (l == MenuModel.L_PAUSE) {
            return txt.pause;
        }
        if (l == MenuModel.L_RESUME) {
            return txt.resume;
        }
        return "";
    }

    // UP pressed down: remembered, and passed on, so that holding it still makes the
    // watch's menu behaviour (onMenu).
    function upPressed() as Boolean {
        _upDownAt = System.getTimer();
        _upPending = true;
        _upMenu = false;
        return false;
    }

    // UP released (Garmin sends onKey around the release too; the first of the two acts).
    function upReleased() as Boolean {
        var down = _upDownAt;
        if (down == null) {
            return false;
        }
        var now = System.getTimer();
        _upDownAt = null;
        _upUpAt = now;
        return upAct(now - down);
    }

    // KEY_UP as a whole press (onKey). With the press seen going down, it acts unless the
    // release already did; a firmware that sends no press events gets the plain press,
    // unless that press just opened the menu.
    function upKey() as Boolean {
        var now = System.getTimer();
        var down = _upDownAt;
        if (down != null) {
            return upAct(now - down);
        }
        var up = _upUpAt;
        if (up != null && now - up < BACK_SWALLOW_MS) {
            return true;
        }
        var shown = _menuShownAt;
        if (shown != null && now - shown < MENU_GUARD_MS) {
            return true;
        }
        return press(ButtonMap.B_UP);
    }

    // One UP press acts once: a short press is UP (reps); a hold is the menu, opened here
    // when the firmware made no menu behaviour for it, and never also reps.
    private function upAct(held as Number) as Boolean {
        if (!_upPending) {
            return true;
        }
        _upPending = false;
        if (_upMenu) {
            return true;
        }
        if (held >= LONG_PRESS_MS) {
            openMenu();
            return true;
        }
        press(ButtonMap.B_UP);
        return true;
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
            // Held: the menu. Short: LAP, which undoes on a v2 phone and starts or ends a set
            // in the one-tap map (ButtonMap).
            press(now - down >= LONG_PRESS_MS ? ButtonMap.B_LONG_BACK : ButtonMap.B_LAP);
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
        _rec.appStopping(); // the recording so far is saved, before the phone hears `bye`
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
        flushNreps();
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

    private function flushNreps() as Void {
        var v = _nrLocal;
        if (_nrSendAt == null || v == null) {
            return;
        }
        _nrSendAt = null;
        _link.send(Proto.cmdSk("nreps", v, rev, _nrSk));
        var now = System.getTimer();
        _holdRv = rev;
        _holdUntil = now + HOLD_MS;
        _nrUntil = now + HOLD_MS;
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
        showToastFor(text, TOAST_MS, now);
    }

    private function showToastFor(text as String, ms as Number, now as Number) as Void {
        toast = text;
        _toastUntil = now + ms;
        _dirty = true;
    }

    // An UP press whose release never came (the menu took it) is forgotten.
    private function trackUp(now as Number) as Void {
        var down = _upDownAt;
        if (down != null && now - down > ESC_STALE_MS) {
            _upDownAt = null;
            _upPending = false;
        }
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

    // The number that starts a load ("80" of "80 kg", "+10" of "+10 kg", "12.5"), or "".
    private function leadNumber(w as String) as String {
        var chars = w.toCharArray();
        var n = chars.size();
        var i = 0;
        if (n > 0 && (chars[0] == '+' || chars[0] == '-')) {
            i = 1;
        }
        var from = i;
        while (i < n && (isDigit(chars[i]) || chars[i] == '.' || chars[i] == ',')) {
            i += 1;
        }
        if (i == from || (i < n && chars[i] != ' ')) {
            return "";
        }
        var head = w.substring(0, i);
        return head != null ? head : "";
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

    // ---- The screenshot gallery (source/Gallery.mc) -------------------------------
    // In the gallery build only (shots.jungle): monkey.jungle excludes :gallery.

    // The link to use instead of the phone's, before start().
    (:gallery)
    function galleryUse(link as Link) as Void {
        _link = link;
        _rec = new Recorder(link);
    }

    // A message, as if the phone had sent it.
    (:gallery)
    function galleryFeed(d as Dictionary) as Void {
        onMessage(d);
    }

    // The heart rate the screens show (the simulator has no sensor).
    (:gallery)
    function galleryBpm(bpm as Number) as Void {
        _rec.galleryBpm(bpm, System.getTimer());
        _dirty = true;
    }
}
