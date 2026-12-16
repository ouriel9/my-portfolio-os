import Toybox.Application;
import Toybox.Communications;
import Toybox.Lang;
import Toybox.System;
import Toybox.Time;
import Toybox.Timer;
import Toybox.UserProfile;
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
    const EXPECT_MS = 8000;        // after a start or a done: states that predate it are ignored this long
    const UNDO_WAIT_MS = 10000;    // an undo waits for the phone's answer at most this long
    const DONE_TOAST_MS = 2000;    // "Set N done"
    const HINT_MS = 6000;          // the first-run hint of the one-tap map
    const UNDO_HINT_MS = 2000;     // LAP in DONE: "Undo: hold BACK"
    const FRESH_STATE_S = 60;      // a state older than this (from the mailbox) starts no recording
    const KEEP_S = 10800;          // a workout state kept at exit comes back at start this long (§11)
    const MENU_GUARD_MS = 1000;    // the menu opens once per hold, whichever event comes first
    const EDGE_WAIT_MS = 1500;     // auto pace: after a local 0, a state that moved on may come first
    const HOLD_STEP_S = 10;        // auto pace: UP adds this much to the hold or the countdown
    const HOLD_MAX_S = 3600;
    const EXP_START = 1;
    const EXP_DONE = 2;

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
    // 3.2.0 (requests §9, §15; D56, D57).
    var restMode as Number = 0;           // [rd] the rest display: REST_UP counts up, REST_TOTAL adds "/ 2:00"
    var prevLoad as String = "";          // the previous set of this exercise (the field): its load
    var prevReps as Number = 0;           // ... and its reps; 0: none
    private var _prevEx as Number = -1;   // ... of exercise [en]
    private var _workLoad as String = ""; // the load of the set last seen running
    private var _workEx as Number = -1;
    // Requests §11 (D58): the last workout state shown, kept at exit, and shown again at start
    // until the phone answers.
    private var _lastD as Dictionary or Null = null;
    private var _shownKept as Boolean = false;
    private var _keptTp as Number = -1;

    var toast as String or Null = null;
    private var _toastUntil as Number or Null = null;

    private var _link as Link;
    private var _rec as Recorder;
    private var _reps as RepSensor;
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

    // A done shows the next rest at once (D38). Until the phone's state comes, only what the watch
    // knows: no countdown ("--"), "Next set" (the degraded rest of design §6.8).
    private var _restKnown as Boolean = true;
    // The expectation guard (design §6.8): after a start or a done, a state that still shows the
    // set before it was sent before the phone saw the press, and is skipped for EXPECT_MS. After
    // that the phone's state wins, with the override buzz when it contradicts the press.
    private var _expKind as Number = 0;      // 0 none, EXP_START, EXP_DONE
    private var _expSk as Number = -1;       // the set pressed on (-1: not known)
    private var _expSn as Number = 0;        // ... its [sn] and [en] (a phone without `sk`)
    private var _expEn as Number = 0;
    private var _expUntil as Number = 0;
    private var _expAsked as Boolean = false; // the hello after EXPECT_MS went out
    // An undo waits for the phone: "Undoing...", cycle presses refused (UNDO_WAIT_MS at most).
    private var _undoUntil as Number or Null = null;
    private var _undoAt as Number = 0;
    private var _undoKey as Number = 0;      // cycleKey() when it was sent
    private var _undoOnGuess as Boolean = false; // sent on the rest guessed after a done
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
    // A match the app was closed in comes back on the first tick (after the first frame).
    private var _tnBoot as Boolean = true;
    private var _tnMin as Number = -1; // the minute the tennis screen last showed

    function initialize() {
        txt = new Txt(Words.atStart());
        _link = new Link();
        _rec = new Recorder(_link);
        _reps = new RepSensor();
        _timer = new Timer.Timer();
        var now = System.getTimer();
        syncInit(now);
        _startedAt = now;
        _lastUndoAt = now - 10000;
        _lastHelloAt = now - HELLO_RETRY_MS;
        try {
            _hintSeen = Application.Storage.getValue("otHint2") == true; // D38: the new map, once
        } catch (e) {
        }
        Ui.loadFields();
    }

    function start() as Void {
        _connected = System.getDeviceSettings().phoneConnected;
        Communications.registerForPhoneAppMessages(method(:onPhone));
        _timer.start(method(:onTick), TICK_MS, true);
        TennisRun.attach(_link);
        TennisRun.useRec(new TennisRec(_rec));
        showKept(System.getTimer());
        hello(System.getTimer());
    }

    // Requests §11 (D58): the workout state shown when the app last closed, shown again now, as
    // a state from the mailbox is (counted forward by its age), so reopening the app lands on the
    // same set or rest even before the phone answers, or without it. It starts no recording when
    // older than FRESH_STATE_S. The phone's first state then replaces it without a buzz.
    private function showKept(now as Number) as Void {
        var v = null;
        try {
            v = Application.Storage.getValue("lastSt");
            Application.Storage.deleteValue("lastSt");
        } catch (e) {
        }
        if (!(v instanceof Lang.Dictionary)) {
            return;
        }
        var d = v as Dictionary;
        var ts = Proto.num(d["ts"], 0);
        var age = Time.now().value() - ts;
        if (ts <= 0 || age < 0 || age > KEEP_S || Proto.str(d["sid"], "").equals("")) {
            return;
        }
        var tp = Proto.numOrNull(d["tp"]);
        if (tp != null) {
            // Sync v4 counts from the phone's session ms: the phone's clock went on meanwhile.
            d.put("tp", tp + age * 1000);
            _keptTp = _sync[Sync.S_LAST_TP];
        }
        applyState(d, now);
        // The guessed `tp` only places the screen's count (the offset it shows); it is no bound
        // on the true offset, so the bounds start empty again and no press time goes out as
        // exact until the phone's own state (sync v4 sim invariant I6).
        _clock[Clock.HAS_L] = 0;
        _clock[Clock.HAS_U] = 0;
        if (!isActive()) {
            return;
        }
        _shownKept = true;
        _lastMsgAt = now; // "Phone not connected" only after the usual silence from now
        if (tp != null) {
            _sync[Sync.S_LAST_TP] = _keptTp; // a phone state sent before the guess still passes
        }
    }

    // On leaving mid-workout: the state on screen, for showKept at the next start.
    private function keepLast() as Void {
        try {
            var d = _lastD;
            if (d != null && isActive()) {
                Application.Storage.setValue("lastSt", d);
            } else {
                Application.Storage.deleteValue("lastSt");
            }
        } catch (e) {
        }
    }

    // The app is closing: the recording so far is saved first (V3-SPEC §7.1); a match's part
    // first of all (it owns the recorder while it records).
    function stop() as Void {
        TennisRun.appStopping();
        _rec.appStopping();
        _reps.end();
        syncSave();
        syncSaveTp();
        keepLast();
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
        if (_v4) {
            var ps = _disp["ps"];
            return ps != null ? Clock.elapsedS(ps as Number, phoneMs(now)) : 0;
        }
        return _el0 + (countNow(now) - _cntAt) / 1000;
    }

    // The clock the counts read: frozen while auto pace is paused.
    private function countNow(now as Number) as Number {
        var p = _pauseAt;
        return p != null ? p : now;
    }

    // Milliseconds into the hold (auto pace).
    function elapsedMs(now as Number) as Number {
        if (_v4) {
            var ps = _disp["ps"];
            return ps != null ? phoneMs(now) - ps : 0;
        }
        return _el0 * 1000 + (countNow(now) - _cntAt);
    }

    function workoutSecs(now as Number) as Number {
        return _wt0 + (now - _recvAt) / 1000;
    }

    // Rest left in ms (negative = overtime), or null outside rest.
    function rlMs(now as Number) as Number or Null {
        if (_v4) {
            var re = _disp["re"];
            return re != null ? Clock.leftMs(re as Number, phoneMs(now)) : null;
        }
        var rl = _rl0;
        if (rl != null) {
            return rl * 1000 - (countNow(now) - _cntAt);
        }
        return null;
    }

    // Seconds shown by the rest clock: counting down (rounded up), then overtime; -1 while the
    // rest is not known yet (a done the phone has not answered: MainView draws "--").
    function restShown(now as Number) as Number {
        if (!_restKnown) {
            return -1;
        }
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
        notePrev();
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

    // The heart-rate zone of `bpm` by the watch's own zones (1-5; 0 below zone 1 or unknown).
    function hrZone(bpm as Number) as Number {
        try {
            var z = UserProfile.getHeartRateZones(UserProfile.HR_ZONE_SPORT_GENERIC);
            if (z == null || z.size() < 6 || bpm < z[0]) {
                return 0;
            }
            for (var i = 1; i < 6; i++) {
                if (bpm <= z[i]) {
                    return i;
                }
            }
            return 5;
        } catch (e) {
        }
        return 0;
    }

    // The rest's whole length in seconds (the total of "1:22 / 2:00").
    function restTotal() as Number {
        return _restTotal;
    }

    // The previous set of this exercise (the field, D56): the load of the set seen running and
    // the reps logged in the rest after it (an edit there too). Not for timed sets or auto pace.
    private function notePrev() as Void {
        if (!isActive() || autoPace) {
            prevReps = 0;
            return;
        }
        if (phase == Proto.PH_WORKING) {
            _workLoad = load;
            _workEx = exNo;
        } else if (phase == Proto.PH_REST && _restKnown && loggedNo > 0 && !timed && reps > 0 && _workEx == _loggedEx) {
            prevLoad = _workLoad;
            prevReps = reps;
            _prevEx = _loggedEx;
        }
        if (_prevEx != exNo) {
            prevReps = 0;
        }
    }

    // The "Logged" screen of 3.0.1: gone with D38 (a done shows the next rest at once). Kept for
    // MainView and the gallery.
    function justLogged() as Boolean {
        return false;
    }

    // False while the rest on screen is the watch's own guess after a done: no countdown yet.
    function restKnown() as Boolean {
        return _restKnown;
    }

    // The START hint reads "Done" dimmed while done would be refused (the set began < 3 s ago).
    function startHintDim(now as Number) as Boolean {
        return isActive() && !autoPace && phase == Proto.PH_WORKING && elapsedMs(now) < SET_GUARD_MS;
    }

    // An undo waits for the phone's answer: "Undoing...", and cycle presses buzz "nope".
    function pendingUndo(now as Number) as Boolean {
        if (_v4) {
            return Sync.undoBusy(_sync, now);
        }
        var u = _undoUntil;
        return u != null && now - u < 0;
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

    // REST: "Next: Set 3/4 · 80×8"; "Next set" while the rest is not known yet.
    function nextLine() as String {
        if (!_restKnown) {
            return txt.nextSet;
        }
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
        _link.heard(); // a retry waiting for the phone goes now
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
        TennisRun.onPhone(data); // tk, and the pending summaries go out again
        if (Proto.str(data["t"], "").equals("state")) {
            if (_shownKept) {
                // The screen shows the state kept at the last exit: what changed meanwhile is
                // news to the screen, not a press to buzz for (phoneMarked), and the clock was
                // only guessed from the watch's date.
                _shownKept = false;
                _lastMsgAt = now - STALE_MS - 1;
                _clock = Clock.make();
            }
            applyState(data, now);
            if (isActive()) {
                TennisRun.yieldToPhone(); // a phone workout: tennis gives up the screen before a match
            }
        } else {
            _lastMsgAt = now;
        }
    }

    private function applyState(d as Dictionary, now as Number) as Void {
        if (Proto.num(d["cy"], 0) >= 1) {
            applyV4(d, now);
            return;
        }
        if (_v4 || _restored) {
            // A state sent before the last one shown (ts, the phone's seconds, restamped at send)
            // crossed it on the way: the phone that sent it did not know this run's level yet. It
            // neither changes the mode nor shows.
            var ts0 = Proto.num(d["ts"], 0);
            if (hasState && ts0 <= _lastTs && _lastTs - ts0 <= 3600) {
                return;
            }
            // No `cy`. A v4 phone that restarted has forgotten this watch's level and strips the v4
            // keys until a message names this run (ws): presses still pending stay, and their list
            // goes again now (it carries ws), for up to LEGACY_WAIT_MS. Past that it is a phone
            // without sync v4 (design §6.8): the presses are dropped, and a hello asks once more.
            var at = _noCyAt;
            if (at == null) {
                _noCyAt = now;
                at = now;
            }
            if (_pend.size() > 0 && now - at < LEGACY_WAIT_MS) {
                _lastMsgAt = now;
                sendV4(now, false);
                return;
            }
            _v4 = false;
            _restored = false;
            _pend = Sync.clear(_sync);
            syncSave();
            hello(now);
            if (_endQ > 0) {
                _endQ = 0; // the phone lost those presses; End workout still goes
                sendCmd("end", null);
            }
        }
        var ts = Proto.num(d["ts"], 0);
        // Older than what is shown (a replayed mailbox message): skip it, unless
        // the phone clock clearly jumped back (not while the mailbox may still be
        // emptying).
        if (hasState && ts < _lastTs && (_lastTs - ts <= 3600 || now - _startedAt <= BOOT_MS)) {
            return;
        }
        // The phone was last heard when it sent this: a state that waited in the
        // mailbox counts that much older (stale after STALE_MS from its sending).
        var live = hasState && now - _lastMsgAt <= STALE_MS;
        var late = lateBy(ts, now);
        var ageMs = late * 1000;
        _lastMsgAt = now - (ageMs > STALE_MS ? STALE_MS + 1 : ageMs);

        var rv = Proto.num(d["rv"], 0);
        var ph = Proto.phase(Proto.str(d["ph"], "idle"));
        var sn = Proto.num(d["sn"], 0);
        var en = Proto.num(d["en"], 0);
        // Still the set before the watch's last start or done: sent before the phone saw it.
        var old = predates(ph, Proto.numOrNull(d["sk"]), sn, en);
        if (old && now - _expUntil < 0) {
            return;
        }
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
        // The first state that passes ends the expectation; one that still shows the set before
        // the press (after EXPECT_MS) means the phone did not take it: it wins, with the override.
        var overridden = old;
        _expKind = 0;

        var wasRest = hasState && phase == Proto.PH_REST;
        var guessed = wasRest && !_restKnown;
        var predicted = rlMs(now);
        // The rest on screen goes on (an extension or a refresh): same logged set. After the
        // watch's own done, the rest the phone sends is about the set it predicted (gn).
        var sameRest = wasRest && ph == Proto.PH_REST
            && (guessed ? Proto.num(d["gn"], 0) == loggedNo : (sn == setNo && en == exNo));
        var r = repsFrom(Proto.num(d["r"], 0), ph, sn, en, sameRest, now);
        var isTimed = Proto.str(d["k"], "").equals(Proto.K_TIME);
        var prevEn = exNo;
        var prevSk = stepKey;
        var hadState = hasState;
        var prevSd = setsDone;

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
        _restKnown = true;
        target = targetOf(load, reps, timed, secs);
        applyV3(d, prevEn, prevSk, hadState, guessed, late, now);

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
        if (overridden) {
            Feedback.override();
            showToastFor(Ui.fill(txt.phoneFmt, phaseWord()), DONE_TOAST_MS, now);
        }
        phoneMarked(_prevPh, prevSd, _ownPress || overridden || _undoUntil != null, live && late == 0);
        undoAnswer(guessed && (sameRest || ph == Proto.PH_DONE), now);
        redraw(now);
    }

    // The phone started or finished the set on screen by itself (its card, its app; requests §8,
    // D54): the same buzz as the watch's own press, one short or two short. Not for a state that
    // answers or overrides a press of the watch's or an undo (`own`), comes after a silence or
    // waited in the mailbox (`live` false), not for an undo on the phone (the count of sets done
    // fell, or a set ended without one more done), and not in auto pace (its edges buzz).
    private function phoneMarked(prevPh as Number, prevSd as Number, own as Boolean, live as Boolean) as Void {
        if (own || !live || autoPace || prevPh < 0 || prevPh == phase) {
            return;
        }
        if (phase == Proto.PH_WORKING && (prevPh == Proto.PH_READY || prevPh == Proto.PH_REST) && setsDone == prevSd) {
            Feedback.start();
        } else if (prevPh == Proto.PH_WORKING && (phase == Proto.PH_REST || phase == Proto.PH_DONE) && setsDone > prevSd) {
            Feedback.done();
        }
    }

    // A state after an undo: the screen changed, so the phone undid it ("Undone"); still the
    // same once the phone had time to answer: it did not ("Not undone"). An undo made on the
    // rest guessed after a done waits past the state that confirms that done (`confirmsGuess`,
    // sent before the phone saw the undo): the answer is the state after it.
    private function undoAnswer(confirmsGuess as Boolean, now as Number) as Void {
        if (_undoUntil == null) {
            return;
        }
        if (_undoOnGuess && confirmsGuess) {
            _undoOnGuess = false;
            _undoKey = cycleKey();
            return;
        }
        if (cycleKey() != _undoKey) {
            _undoUntil = null;
            Feedback.tap();
            showToast(txt.undone, now);
        } else if (now - _undoAt >= HOLD_MS) {
            _undoUntil = null;
            Feedback.nope();
            showToast(txt.notUndone, now);
        }
    }

    // What an undo changes: the phase, the set and the count of sets done.
    private function cycleKey() as Number {
        var sk = stepKey;
        return ((sk != null ? sk + 1 : 0) * 8 + phase) * 1000 + setsDone;
    }

    // "Rest", "Set 3", "NOW", "Workout complete": what the phone shows, for "Phone: ...".
    private function phaseWord() as String {
        if (phase == Proto.PH_WORKING) {
            return setNo > 0 ? txt.setLabel + " " + setNo.toString() : txt.setLabel;
        }
        if (phase == Proto.PH_REST) {
            return txt.restLabel;
        }
        if (phase == Proto.PH_DONE) {
            return txt.doneTitle;
        }
        return txt.nowLabel;
    }

    // The expectation of the last start or done (design §6.8): after a start the set was still
    // in READY or REST; after a done it still was the set just done (in a set, or before it when
    // the menu's "already done" logged it). The set is matched by `sk`, else by [sn] and [en];
    // when neither is known (a start or done on the watch's guess), by phase alone.
    private function predates(ph as Number, sk as Number or Null, sn as Number, en as Number) as Boolean {
        if (_expKind == 0) {
            return false;
        }
        var known = _expSk >= 0 || _expSn > 0;
        if (_expSk >= 0 && sk != null) {
            if (sk != _expSk) {
                return false;
            }
        } else if (_expSn > 0 && (sn != _expSn || en != _expEn)) {
            return false;
        }
        if (_expKind == EXP_START) {
            return ph == Proto.PH_READY || ph == Proto.PH_REST;
        }
        if (!known) {
            return ph == Proto.PH_WORKING;
        }
        return ph == Proto.PH_READY || ph == Proto.PH_REST || ph == Proto.PH_WORKING;
    }

    private function expect(kind as Number, sk as Number or Null, now as Number) as Void {
        _expKind = kind;
        _expSk = sk != null ? sk : -1;
        _expSn = setNo;
        _expEn = exNo;
        _expUntil = now + EXPECT_MS;
        _expAsked = false;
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
            hadState as Boolean, guessed as Boolean, late as Number, now as Number) as Void {
        var sk = Proto.numOrNull(d["sk"]);
        var nr = Proto.numOrNull(d["nr"]);
        keepNreps(sk, nr, now);
        oneTap = Proto.num(d["ot"], 0) == 1;
        var wasAuto = _wasAuto;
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
            autoBoundary(prevSk * 8 + _prevPh, sk);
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
        // 3.2.0: the rest display and the owner's fields (requests §9, §15; D56, D57). A state
        // without `wf` (an older phone, an idle state) keeps the fields last sent.
        restMode = Proto.num(d["rd"], 0);
        var wf = d["wf"];
        if (wf instanceof Lang.Array) {
            var f = Proto.nums(wf, 9);
            Ui.setFields(f != null ? f : [] as Array<Number>);
        }
        // The phone app's language (`lg`): the watch's own words follow it (Words). A state without
        // it (idle, an older phone) keeps the language shown.
        var lg = d["lg"];
        if (lg instanceof Lang.String) {
            useLang(lg);
        }
        _lastD = phase != Proto.PH_IDLE ? d : null;
        if (oneTap && !_hintSeen) {
            _hintSeen = true;
            _hintUntil = now + HINT_MS;
            try {
                Application.Storage.setValue("otHint2", true);
            } catch (e) {
            }
        }
        // A rest is about the set the cursor was on before it moved (a refresh keeps it).
        // After the watch's own done (guessed) doneSet already set it; with sync v4, fromDisplay.
        if (phase == Proto.PH_REST && !guessed && !_v4) {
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
            // Sync v4: only a phone REST about the logged set on screen (its `wkg` is that set's);
            // one sent before the phone saw the watch's last set would mix two sets.
            if (phase == Proto.PH_REST && loggedNo > 0 && (!_v4 || (Proto.str(d["ph"], "").equals("rest")
                    && loggedNo == Proto.num(_disp["gn"], 0) && Proto.num(d["sk"], -1) == skShown()))) {
                _rec.onLogged(_loggedEx, loggedNo, reps, Proto.floatOrNull(d["wkg"]), timed ? secs : 0);
            }
        }
        var hg = Proto.numOrNull(d["hg"]);
        var hn = Proto.numOrNull(d["hn"]);
        if (hg != null && hn != null) {
            _rec.onAck(sid, hg, hn, now);
        }
    }

    // A state's `lg`: in another language, the words are built again (the target line is made of them).
    private function useLang(lg as String) as Void {
        var c = Words.use(lg);
        if (!c.equals(txt.lang)) {
            txt = new Txt(c);
            target = targetOf(load, reps, timed, secs);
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

    // ---- Sync v4 --------------------------------------------------------------
    // With a phone whose states carry `cy` (V3-CONTRACTS §15, D38; design §6, §8): every press
    // the watch accepts becomes an entry of the pending list (Sync), shown at once (Cycle's
    // prediction on the display record `_disp`) and sent with every entry not acknowledged yet
    // (Protocol.cmdV4), again and again until a state acknowledges it (`aw` == this run's ws,
    // `aq`). A state is the phone's truth with the pending presses replayed on top, so the screen
    // never snaps back; the override buzz and "Phone: ..." come only when the phone acknowledged a
    // start, done or "End rest" and still shows the cycle elsewhere. The timers read the phone's
    // anchors (`ps`, `re`, `pu`, phone session ms) through the Clock. A state without `cy` (a
    // 3.0.1 phone) keeps the legacy path above (expectation guard, degraded rest).

    const SYNC_LATE_MS = 5000;   // a press the phone has not acknowledged this long: the hollow dot
    const LEGACY_WAIT_MS = 10000; // states without `cy` this long, presses pending: a phone before v4
    const FB_NONE = 0;           // the haptic of an accepted press
    const FB_START = 1;
    const FB_DONE = 2;
    const FB_TAP = 3;
    const NN_REC = ["sk", "ex", "sn", "sc", "en", "w", "nr", "nx", "mm", "nd", "rl", "ph", "mv"] as Array<String>;

    private var _v4 as Boolean = false;      // the last state had `cy`
    private var _ws as Number = 0;           // this run of the app (restored with pending presses)
    private var _sync as Array<Number> = [0] as Array<Number>; // Sync's state
    private var _pend as Array<Array> = [] as Array<Array>;    // the presses not acknowledged yet
    private var _clock as Array<Number> = [0] as Array<Number>; // the phone's session clock (Clock)
    private var _disp as Dictionary = {};    // the display record (Cycle)
    private var _sid as String = "";         // the plan of the last state (and of the presses)
    private var _restored as Boolean = false; // presses from the last run, waiting for a state
    private var _late as Boolean = false;    // syncLate() as last drawn
    private var _noCyAt as Number or Null = null; // the first state without `cy` since the last v4 one
    private var _endQ as Number = 0;         // End workout waits for the presses up to this q (0: none)
    private var _runQ as Number = 1;         // the first q of this run (restored presses are older)

    // At start: this run's ws, or the last run's with the presses it could not send (syncP).
    private function syncInit(now as Number) as Void {
        _clock = Clock.make();
        _ws = Sync.wsOf(Time.now().value(), now);
        var q = 1;
        var tp = -1;
        try {
            var sp = Application.Storage.getValue("syncP");
            if (sp instanceof Lang.Array && sp.size() == 4) {
                _ws = sp[0] as Number;
                q = sp[1] as Number;
                _sid = sp[2] as String;
                _pend = sp[3] as Array<Array>;
                _restored = true;
            }
            var st = Application.Storage.getValue("syncT");
            if (st instanceof Lang.Array && st.size() == 2) {
                if (!_restored) {
                    _sid = st[0] as String;
                }
                if (_sid.equals(st[0])) {
                    tp = st[1] as Number;
                }
            }
        } catch (e) {
        }
        _sync = Sync.make(_ws, q);
        _sync[Sync.S_LAST_TP] = tp;
        _runQ = q;
        Sync.restored(_sync, _pend, now);
        _link.ws = _ws;
    }

    // On leaving: the presses the phone has not acknowledged are kept for the next run (design
    // §6.3); a crash loses them (the phone keeps what arrived, the recording its laps).
    private function syncSave() as Void {
        try {
            if ((_v4 || _restored) && _pend.size() > 0) {
                Application.Storage.setValue("syncP", [_ws, _sync[Sync.S_NEXT_Q], _sid, _pend]);
            } else {
                Application.Storage.deleteValue("syncP");
            }
        } catch (e) {
        }
    }

    // On leaving: the plan and `tp` of the last state shown, so that the next run skips a state
    // older than it (one that waited in the mailbox or crossed it on the way: §9 F3 across runs).
    private function syncSaveTp() as Void {
        try {
            var tp = _sync[Sync.S_LAST_TP];
            if (_v4 && tp >= 0 && !_sid.equals("")) {
                Application.Storage.setValue("syncT", [_sid, tp]);
            } else {
                Application.Storage.deleteValue("syncT");
            }
        } catch (e) {
        }
    }

    // A press has waited more than 5 s for the phone: MainView's hollow dot by the clock.
    function syncLate(now as Number) as Boolean {
        return _v4 && Sync.age(_pend, now) > SYNC_LATE_MS;
    }

    // A press waits for the phone's answer (10 s at most): no heart-rate batch in its way.
    private function syncBusy(now as Number) as Boolean {
        var a = Sync.age(_pend, now);
        return a >= 0 && a <= Sync.UNDO_CAP_MS;
    }

    // The phone's session ms now, as the screen counts it; frozen at the pause.
    private function phoneMs(now as Number) as Number {
        var pu = _disp["pu"];
        if (_disp["pz"] == 1 && pu != null) {
            return pu as Number;
        }
        return Clock.phoneNow(_clock, now);
    }

    // The set the screen is about, -1 when it is not known (a degraded rest, design §6.4).
    private function skShown() as Number {
        return Proto.num(_disp["sk"], -1);
    }

    // Every tick: the clock's slew, the resend, the undo's 10 s, the late dot, the batch gate.
    private function syncTick(now as Number) as Void {
        _link.cmdWaits = _v4 && syncBusy(now); // also ends with the v4 path
        if (!_v4) {
            return;
        }
        Clock.slew(_clock, now);
        if (Sync.due(_sync, _pend, now)) {
            sendV4(now, false);
        }
        if (Sync.undoExpired(_sync, now)) {
            showToast(txt.undoWaits, now); // the entry stays pending; the phone's state shows it
        }
        var late = syncLate(now);
        if (late != _late) {
            _late = late;
            _dirty = true;
        }
    }

    // Every pending press, in one message (sent at once after a press, else when Sync says so).
    private function sendV4(now as Number, press as Boolean) as Void {
        if (_pend.size() == 0) {
            return;
        }
        Sync.stamp(_pend, _clock, _runQ);
        tx(Proto.cmdV4(_ws, rev, _sid, _pend, Clock.tight(_clock)));
        Sync.sent(_sync, now, press);
    }

    // A press as an entry (design §6.5): refused with nope while an undo waits for the phone, too
    // soon after the last press on the screen (Cycle.guard) or with 16 presses pending; otherwise
    // shown at once, felt (`fb`), then sent. False when refused.
    private function entry(c as Number, sk as Number, v as Number, x as Number, fb as Number,
            now as Number) as Boolean {
        // Without a set (sk -1, the degraded REST) the phone takes only a start, a done, or the
        // undo in DONE (V3-CONTRACTS §15.4): anything else would be dropped there.
        if (sk < 0 && c != Sync.C_START && c != Sync.C_LOG && (c != Sync.C_UNDO || phase != Proto.PH_DONE)) {
            refuse(txt.notNow, now);
            return false;
        }
        // An unknown clock (no state with `tp` yet) has no time to guard with.
        var pn = Clock.known(_clock) ? Clock.phoneNow(_clock, now) : 0x7FFFFFFF;
        var g = Cycle.guard(_disp, c, pn, Sync.undoBusy(_sync, now));
        if (g == Cycle.G_BUSY) {
            undoWaits(now);
            return false;
        }
        if (g != Cycle.G_OK) {
            refuse(null, now); // a bounce: the set, or the rest after the last log, just began
            return false;
        }
        var p = Sync.add(_sync, _pend, c, sk, v, Clock.pressTime(_clock, now), x, now);
        if (p == null) {
            refuse(txt.noPhone, now); // 16 presses wait for the phone
            return false;
        }
        _pend = p;
        var wasRest = phase == Proto.PH_REST;
        var gn = loggedNo;
        _disp = Cycle.apply(_disp, p[p.size() - 1]);
        fromDisplay(wasRest, gn, now);
        if (fb == FB_START) {
            Feedback.start();
        } else if (fb == FB_DONE) {
            Feedback.done();
        } else if (fb == FB_TAP) {
            Feedback.tap();
        }
        redraw(now);
        sendV4(now, true);
        return true;
    }

    // START in READY, GO or REST (and auto pace's skip of a countdown): the set on screen starts.
    private function startV4(now as Number) as Void {
        var sk = skShown();
        if (entry(Sync.C_START, sk, 0, Sync.X_NONE, FB_START, now)) {
            _rec.boundary(sk >= 0 ? sk : null);
        }
    }

    // START in a set, or "Set N already done": the REST `nn` previews, DONE, or the degraded REST.
    // A counted set logs its count (D71).
    private function doneV4(now as Number) as Void {
        var no = setNo;
        var sk = skShown();
        var counted = phase == Proto.PH_WORKING ? repSuggest() : 0;
        if (entry(Sync.C_LOG, sk, counted, Sync.X_NONE, FB_DONE, now)) {
            _rec.boundary(sk >= 0 ? sk : null);
            repTick(now); // the set ended: the sensor off now, not at the next tick
            if (phase != Proto.PH_WORKING) {
                showToastFor(fillSetNo(txt.setDoneFmt, no), DONE_TOAST_MS, now); // "✓ Set N"
            }
        }
    }

    // "Undo set N" (`x` "l": the set just logged; DONE names the cursor, -1) and "Cancel set N"
    // (`x` "s": the set running). Not predicted: "Undoing..." until the phone answers.
    private function undoV4(x as Number, now as Number) as Void {
        var ph = phase;
        var ok = x == Sync.X_STARTED ? ph == Proto.PH_WORKING
            : ph == Proto.PH_DONE || (ph == Proto.PH_REST && loggedNo > 0);
        if (!ok) {
            refuse(txt.notNow, now);
        } else if (entry(Sync.C_UNDO, ph == Proto.PH_DONE ? -1 : skShown(), 0, x, FB_NONE, now)) {
            showToastFor(txt.undoing, Sync.UNDO_CAP_MS, now);
        }
    }

    // The display record of a state (design §8 step 5): its keys as Cycle reads them, phases and
    // `k` as codes, numbers as Numbers, `nn` likewise.
    private function record(s as Dictionary, keys as Array<String>) as Dictionary {
        var o = {};
        for (var i = 0; i < keys.size(); i++) {
            var k = keys[i];
            var v = s[k];
            if (v instanceof Lang.String) {
                if (k.equals("ph")) {
                    o[k] = Proto.phase(v);
                } else if (k.equals("k")) {
                    o[k] = v.equals(Proto.K_TIME) ? 1 : 0;
                } else if (k.equals("ex") || k.equals("w") || k.equals("nx") || k.equals("mm")) {
                    o[k] = v;
                } // else malformed: a String where a Number belongs would throw in arithmetic
            } else if (v instanceof Lang.Dictionary) {
                if (k.equals("nn")) {
                    o[k] = record(v, NN_REC);
                }
            } else {
                var n = Proto.numOrNull(v);
                if (n != null) {
                    o[k] = n;
                }
            }
        }
        return o;
    }

    // A state from a sync v4 phone (design §8).
    private function applyV4(d as Dictionary, now as Number) as Void {
        _noCyAt = null;
        var ts = Proto.num(d["ts"], 0);
        var sid = Proto.str(d["sid"], "");
        // 0. Another plan sent before the last state shown: it crossed that one on the way. Its
        // `tp` counts from another origin, so step 2 cannot tell; the phone's `ts` can (as legacy).
        if (hasState && !sid.equals(_sid) && ts < _lastTs && (_lastTs - ts <= 3600 || now - _startedAt <= BOOT_MS)) {
            return;
        }
        var live = hasState && now - _lastMsgAt <= STALE_MS;
        var late = lateBy(ts, now);
        var ageMs = late * 1000;
        _lastMsgAt = now - (ageMs > STALE_MS ? STALE_MS + 1 : ageMs);
        // 1. Another plan: the clock's origin moved, and presses made on the old one are void.
        if (!sid.equals(_sid)) {
            _sid = sid;
            _clock = Clock.make();
            _pend = Sync.clear(_sync);
            _endQ = 0; // End workout was for that plan
        }
        // 2. Older than the last state: it crossed a newer one on the way (§9 F3).
        var tp = Proto.numOrNull(d["tp"]);
        if (tp != null && !Sync.fresh(_sync, tp)) {
            return;
        }
        _v4 = true;
        // 3. The clock: `tp` bounds it from below, the echo of our own `t0` from above.
        var aw = Proto.num(d["aw"], 0);
        var aq = Proto.num(d["aq"], 0);
        if (tp != null) {
            var echo = aw == _ws && d["tw"] != null && d["tr"] != null;
            Clock.onState(_clock, tp, now, echo, Proto.num(d["tw"], 0), Proto.num(d["tr"], 0));
            Clock.slew(_clock, now);
            Sync.stamp(_pend, _clock, _runQ);
        }
        // 4. What the phone handled.
        var acked = Sync.ackedCycle(_sync, _pend, aw, aq);
        var resolved = Sync.undoAck(_sync, aw, aq, Proto.num(d["ad"], -1));
        var n = _pend.size();
        _pend = Sync.ack(_sync, _pend, aw, aq, now);
        if (_endQ > 0 && (_pend.size() == 0 || _pend[0][Sync.E_Q] > _endQ)) {
            _endQ = 0;
            sendCmd("end", null); // the phone has every press made before End workout
        }
        if (_restored && _pend.size() == 0) {
            _restored = false;
            syncSave();
        }
        // 5. The phone's state with the presses it has not seen on top.
        var before = _disp;
        var base = record(d, Cycle.KEYS);
        base["rk"] = 1;
        _disp = Cycle.replay(base, _pend);

        var prevEn = exNo;
        var prevSk = stepKey;
        var hadState = hasState;
        var wasRest = hadState && phase == Proto.PH_REST;
        var gn = loggedNo;
        var prevSd = setsDone;
        _prevPh = hadState ? phase : -1;
        hasState = true;
        rev = Proto.num(d["rv"], 0);
        _lastTs = ts;
        _stateAt = now;
        _wt0 = Proto.num(d["wt"], 0) + late;
        _recvAt = now;
        _ownPress = _pend.size() < n;
        fromDisplay(wasRest, gn, now);
        applyV3(d, prevEn, prevSk, hadState, false, late, now);
        displayFields(); // applyV3 read the state's own: the screen shows the record
        // 6. The answer to an undo, or the phone overriding an acknowledged press.
        if (resolved) {
            if (Cycle.moved(before, _disp)) {
                Feedback.tap();
                showToast(txt.undone, now);
            } else {
                Feedback.nope();
                showToast(txt.notUndone, now);
            }
        } else if (acked && hadState && Cycle.moved(before, _disp)) {
            // (a run that starts with presses restored showed nothing they could override)
            Feedback.override();
            showToastFor(Ui.fill(txt.phoneFmt, phaseWord()), DONE_TOAST_MS, now);
        }
        phoneMarked(_prevPh, prevSd, _ownPress || resolved || Sync.undoBusy(_sync, now), live && late == 0);
        redraw(now);
    }

    // The fields the screens read, from the display record; the rest end keys the buzz at 0.
    private function fromDisplay(wasRest as Boolean, gn as Number, now as Number) as Void {
        var d = _disp;
        var prevEn = exNo;
        var prevSd = setsDone;
        phase = Proto.num(d["ph"], Proto.PH_IDLE);
        exName = Proto.str(d["ex"], "");
        setNo = Proto.num(d["sn"], 0);
        setCount = Proto.num(d["sc"], 0);
        exNo = Proto.num(d["en"], 0);
        exCount = Proto.num(d["ec"], 0);
        load = Proto.str(d["w"], "");
        reps = Proto.num(d["r"], 0);
        timed = d["k"] == 1;
        secs = Proto.num(d["d"], 0);
        nextText = Proto.str(d["nx"], "");
        setsDone = Proto.num(d["sd"], 0);
        setsTotal = Proto.num(d["st"], 0);
        _restKnown = d["rk"] != 0;
        target = targetOf(load, reps, timed, secs);
        displayFields();
        var rest = phase == Proto.PH_REST;
        if (!rest || loggedNo != gn) {
            _repsRow = false; // another rest: its logged set decides
        }
        if (rest && (!wasRest || loggedNo != gn || setsDone > prevSd)) {
            // A set just logged (the watch's done or the phone's): the one on screen before, for
            // the recorder's laps (before any state, the cursor's exercise). From one REST to the
            // next, one-set exercises keep gn: the count of sets done tells.
            _loggedEx = prevEn > 0 ? prevEn : exNo;
        }
        if (rest && reps > 0 && !timed) {
            _repsRow = true;
        }
        var re = d["re"];
        if (!rest || re == null) {
            _prevRlMs = null;
            return;
        }
        var ps = d["ps"];
        if (ps != null && re - ps > 0) {
            _restTotal = (re - ps + 999) / 1000;
        }
        var key = re / 1000;
        var old = _restKey;
        var moved = !wasRest || old == null;
        if (old != null && !moved) {
            moved = Ui.absN(key - old) > 2;
        }
        if (moved) {
            // A new (or moved) rest end: the buzz at 0 is its own, unless it is already behind.
            _restKey = key;
            _prevRlMs = null;
            var left = rlMs(now);
            if (left != null && left > 2000) {
                _alertedKey = null;
            }
        }
    }

    private function displayFields() as Void {
        var d = _disp;
        memo = Proto.str(d["mm"], "");
        isPr = d["pr"] == 1;
        nextReps = Proto.numOrNull(d["nr"]);
        loggedNo = Proto.num(d["gn"], 0);
        var sk = skShown();
        stepKey = sk >= 0 ? sk : null;
        paused = d["pz"] == 1;
        nextHold = Proto.num(d["nd"], 0);
    }

    // ---- Timer ----------------------------------------------------------------

    function onTick() as Void {
        var now = System.getTimer();
        var exitAt = _exitAt;
        if (exitAt != null) {
            if (now - exitAt >= 0) {
                syncSave(); // with a press made while `bye` went out
                syncSaveTp();
                System.exit();
            }
            return; // no hello after `bye`: it would mark the app open again
        }
        _link.tick(now);
        syncTick(now);
        tennisTick();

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
        if (_expKind != 0 && !_expAsked && now - _expUntil >= 0) {
            // The phone has not shown the last start or done: ask for its state, which then wins.
            _expAsked = true;
            hello(now);
        }
        var undoBy = _undoUntil;
        if (undoBy != null && now - undoBy >= 0) {
            // No answer to the undo: the presses are free again, the phone's next state shows it.
            _undoUntil = null;
            _dirty = true;
            hello(now);
        }
        var hint = _hintUntil;
        if (hint != null && now - hint >= 0) {
            _hintUntil = null;
            _dirty = true;
        }

        _rec.tick(now);
        repTick(now);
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
        if (_v4) {
            if (now - _edgeAt >= EDGE_WAIT_MS && _edgeSent != key) {
                // Once: the entry stays pending until the phone acknowledges it (Sync's resend).
                _edgeSent = key;
                entry(phase == Proto.PH_WORKING ? Sync.C_AE : Sync.C_AS, sk, 0, Sync.X_NONE, FB_NONE, now);
            }
        } else if (!_rolled && now - _edgeAt >= EDGE_WAIT_MS && _holdUntil == null
                && AutoEdge.due(key, _edgeSent, _edgeSends, _edgeSentAt, _stateAt, now)) {
            // the first send, or again: a state after it still shows this hold or countdown
            _edgeSends = _edgeSent == key ? _edgeSends + 1 : 1;
            _edgeSent = key;
            _edgeSentAt = now;
            tx(Proto.cmdSk(phase == Proto.PH_WORKING ? "ae" : "as", null, rev, sk));
            hold(now);
            rollOver(now);
        }
    }

    // The set patterns of D54 (V3-SPEC §9.5 as changed there): a hold ends → done, 2 short (the
    // last one: the session is done, 3 long); a countdown ends and the next hold starts → start,
    // 1 short, the same for the item's other side and for a new item.
    private function edgeBuzz() as Void {
        if (phase == Proto.PH_WORKING && nextText.length() == 0 && _nextRest == null) {
            Feedback.buzz(3, Feedback.LONG_MS);
            _doneBuzzed = true;
        } else if (phase == Proto.PH_WORKING) {
            Feedback.done();
        } else {
            Feedback.start();
        }
    }

    // The phone crossed a boundary before the watch's own count did (it ran a little ahead, or
    // a press on the phone): the same vibration as at a local 0, once.
    private function autoBoundary(prevKey as Number, sk as Number or Null) as Void {
        if (sk == null || _edgeKey == prevKey || sk * 8 + phase == prevKey) {
            return;
        }
        if (_prevPh == Proto.PH_WORKING && phase == Proto.PH_REST) {
            Feedback.done();
        } else if (phase == Proto.PH_WORKING && _prevPh == Proto.PH_REST) {
            Feedback.start();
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
        if (_v4) {
            entry(Sync.C_HOLD, sk, v, phase == Proto.PH_WORKING ? Sync.X_HOLD : Sync.X_COUNT, FB_TAP, now);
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
        tx(Proto.holdCmd(v, rev, sk, phase == Proto.PH_WORKING));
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
    // refused press buzzes "nope" and changes nothing (guards in startSet, doneSet, finishSet;
    // while an undo waits for the phone, everything but the menu).
    function press(button as Number) as Boolean {
        var now = System.getTimer();
        if (!isActive()) {
            if (button == ButtonMap.B_START) {
                if (proto != Proto.OK) {
                    // UPDATE: START asks the phone again (MainDelegate's hello), as its line
                    // says; tennis is in the idle menu there (the tennis design §1.1).
                    redraw(now);
                    return true;
                }
                hello(now);
                TennisRun.openSetup(); // "▶ Tennis": a match needs no phone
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
        if (pendingUndo(now) && a != ButtonMap.A_MENU && a != ButtonMap.A_NONE) {
            undoWaits(now); // what the undo leaves is not on screen yet
        } else if (a == ButtonMap.A_START) {
            startSet(now);
        } else if (a == ButtonMap.A_DONE) {
            doneSet(now); // D38: the running set is done (log {sk})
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

    // A press while an undo waits for the phone: refused, "Undoing..." for as long as it waits.
    private function undoWaits(now as Number) as Void {
        Feedback.nope();
        var u = _v4 ? _sync[Sync.S_UNDO_AT] + Sync.UNDO_CAP_MS : _undoUntil;
        if (u != null) {
            showToastFor(txt.undoing, u - now, now);
        }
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
        if (_v4) {
            entry(Sync.C_FINISH, skShown(), 0, Sync.X_NONE, FB_DONE, now); // auto pace: skip the hold
            return;
        }
        if (!_link.hasRoom()) {
            refuse(txt.noPhone, now); // the presses waiting for the phone fill the queue
            return;
        }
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
        if (_v4) {
            startV4(now);
            return;
        }
        if (!_link.hasRoom()) {
            refuse(txt.noPhone, now); // the presses waiting for the phone fill the queue
            return;
        }
        if (!autoPace && phase == Proto.PH_REST && elapsedMs(now) < START_GUARD_MS) {
            refuse(null, now); // the rest on screen began less than 2 s ago: a bounce of the done
            return;
        }
        Feedback.start();
        flushReps();
        flushNreps();
        var sk = stepKey;
        // `sk` names the set the screen shows, -1 when it does not know it (a phone before sync v4
        // starts its cursor anyway).
        tx(Proto.cmdSk("start", null, rev, sk != null ? sk : -1));
        _rec.boundary(sk);
        var g = goReps();
        if (phase == Proto.PH_REST) {
            var left = rlMs(now);
            if (left != null && left <= 1000) {
                // Practically over: a REST message still on its way must not buzz now.
                _alertedKey = _restKey;
            }
            if (!_restKnown) {
                // A start on the watch's guess after a done: the set's name and target come
                // with the phone's state.
                target = "";
                load = "";
                reps = 0;
                timed = false;
            } else {
                target = nextTarget();
                timed = g == null;
                if (g != null) {
                    reps = g;
                }
            }
        } else if (phase == Proto.PH_READY && g != null && g != reps) {
            reps = g; // an nreps edit the phone has not shown back yet
            target = targetOf(load, reps, timed, secs);
        }
        if (autoPace) {
            hold(now);
            _optPh = phase;
            _optSn = setNo;
            _optEn = exNo;
        } else {
            expect(EXP_START, sk, now);
        }
        _restKnown = true;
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

    // START or LAP in a set (D38), or the menu's "Set N already done" in READY, GO or REST: the
    // set `sk` names is done (log {sk}; `finish` for a set started on the watch's guess, whose
    // `sk` is not known). The rest after it shows at once, as far as the watch knows it: the set
    // just done and its reps, no countdown ("--") and "Next set" until the phone's state fills
    // them in (the degraded rest, design §6.8). Nothing waits: START starts the next set.
    private function doneSet(now as Number) as Void {
        if (_v4) {
            doneV4(now);
            return;
        }
        var sk = stepKey;
        var working = phase == Proto.PH_WORKING;
        if (sk == null && !working) {
            refuse(txt.notNow, now);
            return;
        }
        if (!_link.hasRoom()) {
            refuse(txt.noPhone, now); // the presses waiting for the phone fill the queue
            return;
        }
        var early = working ? SET_GUARD_MS : (phase == Proto.PH_REST ? START_GUARD_MS : 0);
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
        tx(sk != null ? Proto.cmdSk("log", null, rev, sk) : Proto.cmd("finish", null, rev));
        _rec.boundary(sk); // the watch's own log in a rest (§2.7 case 2); in GO the lap is open
        expect(EXP_DONE, sk, now);

        // The set just done: in a set its reps (a timed set: the time held); from the menu the
        // GO target's.
        var no = setNo;
        if (working) {
            if (timed) {
                secs = elapsed(now);
            }
        } else {
            var g = goReps();
            reps = g != null ? g : 0;
            timed = false;
            secs = 0;
        }
        _loggedEx = exNo;
        loggedNo = no;
        setsDone += 1;
        _repsRow = !timed && reps > 0;
        _sentReps = null;
        // The rest after it, all the watch knows of it.
        phase = Proto.PH_REST;
        _restKnown = false;
        stepKey = null;
        exName = "";
        setNo = 0;
        setCount = 0;
        target = "";
        nextText = "";
        memo = "";
        isPr = false;
        nextReps = null;
        _nrLocal = null;
        _nrSendAt = null;
        _wt0 = workoutSecs(now);
        _el0 = 0;
        _rl0 = null;
        _restTotal = 1;
        _recvAt = now;
        _cntAt = now;
        _pauseAt = null;
        _prevRlMs = null;
        showToastFor(fillSetNo(txt.setDoneFmt, no), DONE_TOAST_MS, now);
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
        if (_v4) {
            entry(Sync.C_NREPS, sk, v, Sync.X_NONE, FB_TAP, now);
            return;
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
        if (_v4) {
            entry(Sync.C_REPS, skShown(), v, Sync.X_NONE, FB_TAP, System.getTimer());
            return true;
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

    // Undo the last action on the phone: BACK on a v2 phone, LAP on auto pace, the menu's "Undo
    // last set" and "Cancel set N". Not predicted: "Undoing..." shows, and cycle presses buzz
    // "nope", until the phone's state answers (undoAnswer) or UNDO_WAIT_MS pass.
    function undo() as Void {
        if (!isActive()) {
            return;
        }
        var now = System.getTimer();
        if (_v4) {
            // Auto pace's LAP in a hold undoes its start, like "Cancel set".
            undoV4(autoPace && phase == Proto.PH_WORKING ? Sync.X_STARTED : Sync.X_LOGGED, now);
            return;
        }
        // A second undo while the first waits, or the first undo's state is not on screen yet
        // (same rv): the phone would take this one for a copy of the first and drop it. Once that
        // state is shown (a new rv) the next one goes through.
        if (pendingUndo(now)) {
            undoWaits(now);
            return;
        }
        if (now - _lastUndoAt < UNDO_DEBOUNCE_MS || (rev == _lastUndoRv && now - _lastUndoAt < UNDO_SAME_RV_MS)) {
            refuse(null, now);
            return;
        }
        if (!_link.hasRoom()) {
            refuse(txt.noPhone, now); // the presses waiting for the phone fill the queue
            return;
        }
        _lastUndoAt = now;
        _lastUndoRv = rev;
        _rec.pressed(now); // the menu's undo too
        sendCmd("undo", null);
        hold(now);
        _expKind = 0; // the screen now waits for the phone, whatever it shows
        _undoAt = now;
        _undoUntil = now + UNDO_WAIT_MS;
        _undoKey = cycleKey();
        _undoOnGuess = phase == Proto.PH_REST && !_restKnown;
        showToastFor(txt.undoing, UNDO_WAIT_MS, now);
        redraw(now);
    }

    function endRest() as Void {
        if (!isActive() || phase != Proto.PH_REST) {
            return;
        }
        var now = System.getTimer();
        if (_v4) {
            if (overtime(now)) {
                refuse(txt.notNow, now); // the countdown is already over
            } else {
                entry(Sync.C_SKIP, skShown(), 0, Sync.X_NONE, FB_TAP, now);
            }
            return;
        }
        if (!_link.hasRoom()) {
            refuse(txt.noPhone, now); // the presses waiting for the phone fill the queue
            return;
        }
        Feedback.tap();
        sendCmd("skip", null);
        _alertedKey = _restKey;
        hold(now);
    }

    function confirmEnd() as Void {
        if (TennisRun.onTop()) {
            return; // tennis has the screen
        }
        WatchUi.pushView(new WatchUi.Confirmation(txt.confirmEnd), new EndConfirmDelegate(self),
            WatchUi.SLIDE_IMMEDIATE);
    }

    // Exit app while the watch records (V3-SPEC §5.6): the recording so far is saved.
    function confirmExit() as Void {
        if (TennisRun.onTop()) {
            return;
        }
        WatchUi.pushView(new WatchUi.Confirmation(txt.confirmExit), new ExitConfirmDelegate(self),
            WatchUi.SLIDE_IMMEDIATE);
    }

    function endWorkout() as Void {
        if (!isActive()) {
            return;
        }
        var now = System.getTimer();
        if (_v4 && _pend.size() > 0) {
            // `end` would overtake them and the phone would refuse them on an ended plan: it goes
            // once a state acknowledges the last of them (applyV4).
            _endQ = _sync[Sync.S_NEXT_Q] - 1;
            sendV4(now, true);
            return;
        }
        if (!_link.hasRoom()) {
            refuse(txt.noPhone, now); // the presses waiting for the phone fill the queue
            return;
        }
        sendCmd("end", null);
        hold(now);
    }

    // Auto pace: START, or the menu's Pause / Resume (V3-SPEC §5.4). Shown at once; the
    // phone confirms with `pz`.
    function togglePause() as Void {
        if (!isActive() || !autoPace) {
            return;
        }
        var now = System.getTimer();
        if (_v4) {
            entry(paused ? Sync.C_RESUME : Sync.C_PAUSE, skShown(), 0, Sync.X_NONE, FB_TAP, now);
            return;
        }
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
        if (TennisRun.onTop()) {
            return;
        }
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

    // The drawn menu (Menus.mc: Modal) opened: what its set rows are about, recorded as openMenu
    // records it, so menuAction checks "Set N already done" and "Cancel set N" the same way.
    function menuOpened() as Void {
        _menuPh = phase;
        _menuSk = stepKey;
    }

    // `fmt` with its "#" replaced by the set number. A set the watch only guessed (0: a start
    // on the rest guessed after a done) has no number: the "#" goes with one space next to it,
    // "Cancel set" and "Set done", never "set 0".
    private function fillSetNo(fmt as String, n as Number) as String {
        if (n > 0) {
            return Ui.fill(fmt, n.toString());
        }
        var at = fmt.find("#");
        if (at == null) {
            return fmt;
        }
        var head = fmt.substring(0, at);
        var tail = fmt.substring(at + 1, fmt.length());
        var a = head != null ? head : "";
        var b = tail != null ? tail : "";
        var first = b.length() > 0 ? b.substring(0, 1) : null;
        var last = a.length() > 0 ? a.substring(a.length() - 1, a.length()) : null;
        if (first != null && first.equals(" ")) {
            var restB = b.substring(1, b.length());
            b = restB != null ? restB : "";
        } else if (last != null && last.equals(" ")) {
            var restA = a.substring(0, a.length() - 1);
            a = restA != null ? restA : "";
        }
        return a + b;
    }

    private function menuItem(id as Number) as WatchUi.MenuItem {
        var label = txt.exitApp;
        var sub = null;
        if (id == MenuModel.I_TENNIS) {
            label = txt.tennis;
        } else if (id == MenuModel.I_UNDO) {
            label = txt.undoLast;
        } else if (id == MenuModel.I_ALREADY_DONE) {
            label = fillSetNo(txt.alreadyDoneFmt, setNo);
        } else if (id == MenuModel.I_CANCEL_SET) {
            label = fillSetNo(txt.cancelSetFmt, setNo);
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
        _rec.pressed(now); // no heart-rate batch in the way of what it sends
        var sk = stepKey;
        var same = isActive() && phase == _menuPh && sk == _menuSk;
        if (pendingUndo(now) && (id == MenuModel.I_ALREADY_DONE || id == MenuModel.I_CANCEL_SET)) {
            undoWaits(now);
        } else if (id == MenuModel.I_ALREADY_DONE && same && sk != null
                && (phase == Proto.PH_READY || phase == Proto.PH_REST)) {
            doneSet(now);
        } else if (id == MenuModel.I_CANCEL_SET && same && phase == Proto.PH_WORKING) {
            if (_v4) {
                undoV4(Sync.X_STARTED, now);
            } else {
                undo(); // in a set the newest change on the phone is its start
            }
        } else {
            refuse(txt.notNow, now);
        }
        redraw(now);
    }

    // What START does now, for its hint beside the START button: "" outside a workout and under
    // the first-run hint (which names START). MainView dims it while startHintDim().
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
        TennisRun.appStopping();
        _rec.appStopping(); // the recording so far is saved, before the phone hears `bye`
        syncSave();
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
        tx(Proto.hello(_ws));
    }

    // ---- Tennis hooks -----------------------------------------------------------
    // TennisRun keeps the match; Session hands it the link, the recorder, the tick and the
    // phone's messages, and stays off the screen while tennis is on top.

    // Every message Session sends: marked tn:1 while tennis is on the screen, so the phone does
    // not count it as the watch showing its workout (GarminLink.showsWorkout).
    private function tx(m as Dictionary) as Void {
        if (TennisRun.onTop()) {
            m.put("tn", 1);
        }
        _link.send(m);
    }

    private function tennisTick() as Void {
        if (_tnBoot) {
            _tnBoot = false;
            TennisRun.restore();
        }
        TennisRun.tick();
        // The time of day on the tennis screens (D55): a new minute is a new frame.
        var m = Ui.fieldOn(Ui.F_TIME) ? Ui.minuteNow() : -1;
        if (m != _tnMin) {
            _tnMin = m;
            if (TennisRun.onTop()) {
                TennisRun.redraw();
            }
        }
    }

    private function sendCmd(c as String, v as Number or Null) as Void {
        flushReps();
        flushNreps();
        tx(Proto.cmd(c, v, rev));
    }

    private function flushReps() as Void {
        if (_repsSendAt == null) {
            return;
        }
        _repsSendAt = null;
        tx(Proto.cmd("reps", reps, rev));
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
        tx(Proto.cmdSk("nreps", v, rev, _nrSk));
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

    // ---- Rep counting (requests §7, D71) -------------------------------------------
    // With the setting on, the phone sends a lifting set's movement class (`mv`, RepCount's
    // codes). While such a set runs (WORKING, not timed, from its start), RepSensor feeds the
    // wrist's accelerometer to RepCount and the set screen shows the count; "done" logs it
    // (repSuggest), and UP / DOWN in the rest after it fix it as any logged reps. A sync v4
    // phone only: the count rides as the log entry's value.

    const REP_LATE_MS = 3000;  // counting began this late into the set: only a part, not used
    private var _repSk as Number = -1;     // the set being counted (-1: none)
    private var _repOk as Boolean = false; // ... from its start, with the sensor on
    private var _repShown as Number = 0;
    private var _repForce as Number = -1;  // the gallery's count (-1: none)

    // Every tick: the sensor on for a set to count, off otherwise; a new count redraws.
    private function repTick(now as Number) as Void {
        var mv = _v4 ? Proto.num(_disp["mv"], 0) : 0;
        var sk = mv > 0 && isActive() && phase == Proto.PH_WORKING && !timed && !autoPace ? skShown() : -1;
        if (sk != _repSk) {
            _reps.end();
            _repSk = sk;
            _repOk = sk >= 0 && elapsedMs(now) <= REP_LATE_MS && _reps.begin(mv);
            if (sk >= 0 && !_repOk) {
                _reps.end(); // too late into the set to count it whole: no count at all
            }
        }
        var n = repLive();
        if (n != _repShown) {
            _repShown = n;
            _dirty = true;
        }
    }

    // The reps counted so far in the set on screen (0: none yet, or the set is not counted).
    function repLive() as Number {
        if (_repForce >= 0) {
            return _repForce;
        }
        return _repOk && _repSk == skShown() && phase == Proto.PH_WORKING ? _reps.count.live : 0;
    }

    // The reps a "done" logs: the count of the whole set when it is at least 1, at least a third
    // of the target and at most three times it; else 0, and the target is logged as before.
    private function repSuggest() as Number {
        if (!_repOk || _repSk != skShown()) {
            return 0;
        }
        var n = _reps.count.result();
        if (n < 1 || n * 3 < reps || (reps > 0 && n > reps * 3)) {
            return 0;
        }
        return n;
    }

    // ---- The screenshot gallery (source/Gallery.mc) -------------------------------
    // In the gallery build only (shots.jungle): monkey.jungle excludes :gallery.

    // The link to use instead of the phone's, before start().
    (:gallery)
    function galleryUse(link as Link) as Void {
        _link = link;
        link.ws = _ws;
        _rec = new Recorder(link);
        _tnBoot = false; // the tennis steps set up their own match (TennisShots)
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

    // The rep count the set screen shows (-1: the counter's own).
    (:gallery)
    function galleryReps(n as Number) as Void {
        _repForce = n;
        _dirty = true;
    }
}
