import Toybox.Activity;
import Toybox.ActivityRecording;
import Toybox.Application;
import Toybox.Communications;
import Toybox.FitContributor;
import Toybox.Lang;
import Toybox.Sensor;
import Toybox.System;
import Toybox.UserProfile;

// Garmin phase 2b on the watch (V3-SPEC §7.1-7.3, V3-WORKOUT-UX §2.7): the FIT recording of
// the workout and the heart-rate stream to the phone. It sits off the button path: every
// Toybox call is guarded, and nothing here can keep a press from reaching the phone.
//
// The recording never stops between sets: about a minute stopped closes the app on Epix /
// fenix 7 (bug CIQQA-981, V3-SPEC §7.1), so stop() is called in one place only, close(), and is
// followed at once by save() or discard(). tools/check.mjs holds that.
//
// No text from the workout goes into FIT: the strings here are ASCII constants (a non-ASCII
// name was reported to crash in a way try / catch cannot catch, V3-SPEC §5.6).
class Recorder {
    const NAME = "Spotter";        // the FIT session name
    const RING = 7200;             // 2 h of samples, one a second (7.2 KB)
    const SAMPLE_EVERY = 4;        // ticks of 250 ms: about 1 Hz
    const HR_EVERY_MS = 5000;
    const HR_QUIET_MS = 5000;      // no batch this soon after a press (V3-SPEC §5.1): the press and
                                   // the phone's reply cross the link first (sync design §6.7)
    const HR_MAX = 120;            // samples a batch
    const REWIND_SLACK = 10;       // seconds the phone's ack may lag behind before a resend
    const REWIND_AGAIN_MS = 60000; // the same ack rewinds once a minute at most
    const HEAL_EVERY_MS = 5000;
    const FRESH_MS = 5000;         // the rest screen shows a reading this recent

    // FIT developer fields (V3-SPEC §7.2). The ids are frozen once shipped: they match
    // resources/fit_contributions and Spotter's own FIT import (src/core/fit) reads them by number.
    const F_EXERCISE = 1;
    const F_SET = 2;
    const F_REPS = 3;
    const F_LOAD = 4;
    const F_SECONDS = 5;
    const F_SETS = 10;
    const F_TOTAL_REPS = 11;
    const F_VOLUME = 12;
    // Tennis (the tennis design §4.4): made only for a match, never with the eight above (about
    // 16 developer fields fit at once). Laps: games and tiebreak points of the set; the session:
    // sets, result (0 unfinished, 1 won, 2 lost), points, the match id (its start epoch seconds)
    // and the format (sets + 10 ad + 100 tb + 1000 mtb + 10000 dbl + 100000 first).
    const F_TN_GAMES_ME = 20;
    const F_TN_GAMES_OPP = 21;
    const F_TN_TB_ME = 22;
    const F_TN_TB_OPP = 23;
    const F_TN_SETS_ME = 30;
    const F_TN_SETS_OPP = 31;
    const F_TN_RESULT = 32;
    const F_TN_POINTS_ME = 33;
    const F_TN_POINTS_OPP = 34;
    const F_TN_MATCH_ID = 35;
    const F_TN_FORMAT = 36;
    const MATCH_NAME = "Spotter Tennis"; // the FIT session name of a match (ASCII)

    private var _link as Link;

    // The session the phone runs (the last `sid`) and its heart-rate segment: one per app run,
    // so reopening the app mid-workout starts segment g + 1 (kept in Storage).
    private var _sid as String = "";
    private var _g as Number = 0;
    private var _segStart as Number = 0;  // System.getTimer() when the segment began
    private var _hrOn as Boolean = false; // the last state had `sid` and no `hs: 0`
    private var _ring as ByteArray or Null = null;
    private var _hi as Number = -1;       // the newest second written
    private var _sentTo as Number = 0;    // the seconds before this one were delivered
    private var _flightTo as Number = -1; // the end of the batch in flight, or -1
    private var _nextSendAt as Number = 0;
    private var _pressAt as Number = 0;
    private var _ticks as Number = 0;
    private var _bpm as Number = 0;
    private var _bpmAt as Number = 0;
    private var _rewindHn as Number = -1;
    private var _rewindAt as Number = 0;
    private var _sensorOn as Boolean = false;

    // The recording.
    private var _session as ActivityRecording.Session or Null = null;
    private var _recSid as String = "";
    private var _doneSid as String = ""; // recorded (or failed) in this run: not started again
    private var _sp as Number = 0;
    private var _ss as Number = 0;
    private var _healAt as Number = 0;
    private var _laps as Number = 0;
    private var _lapped as Dictionary<Number, Boolean> = {} as Dictionary<Number, Boolean>;
    // A flexibility recording (ak: stretch) laps once per item, not per hold (V3-SPEC §9.6):
    // its laps are keyed on the item (sk / 100), and a lap's seconds sum the item's holds.
    private var _perItem as Boolean = false;
    private var _itemSecs as Dictionary<Number, Number> = {} as Dictionary<Number, Number>;
    private var _stepSk as Number or Null = null; // [sk] of the last state
    private var _fExercise as FitContributor.Field or Null = null;
    private var _fSet as FitContributor.Field or Null = null;
    private var _fReps as FitContributor.Field or Null = null;
    private var _fLoad as FitContributor.Field or Null = null;
    private var _fSeconds as FitContributor.Field or Null = null;
    private var _fSets as FitContributor.Field or Null = null;
    private var _fTotalReps as FitContributor.Field or Null = null;
    private var _fVolume as FitContributor.Field or Null = null;
    // A match on the watch (TennisRun through TennisRec) owns the recorder.
    private var _tennis as Boolean = false;
    private var _busySid as String = "";  // the phone session told "busy" during this match
    private var _fTnGamesMe as FitContributor.Field or Null = null;
    private var _fTnGamesOpp as FitContributor.Field or Null = null;
    private var _fTnTbMe as FitContributor.Field or Null = null;
    private var _fTnTbOpp as FitContributor.Field or Null = null;
    private var _fTnSetsMe as FitContributor.Field or Null = null;
    private var _fTnSetsOpp as FitContributor.Field or Null = null;
    private var _fTnResult as FitContributor.Field or Null = null;
    private var _fTnPointsMe as FitContributor.Field or Null = null;
    private var _fTnPointsOpp as FitContributor.Field or Null = null;
    private var _fTnMatchId as FitContributor.Field or Null = null;
    private var _fTnFormat as FitContributor.Field or Null = null;

    // A lap's fields come from the set logged last when it closes (V3-WORKOUT-UX §2.7).
    private var _lapFresh as Boolean = false;
    private var _lapEx as Number = 0;
    private var _lapSet as Number = 0;
    private var _lapReps as Number = 0;
    private var _lapKg as Float = 0.0;
    private var _lapSecs as Number = 0;
    // The session fields: reps and kg of every set logged in this recording (exercise x 1000 + set).
    private var _repsBy as Dictionary<Number, Number> = {} as Dictionary<Number, Number>;
    private var _kgBy as Dictionary<Number, Float> = {} as Dictionary<Number, Float>;

    function initialize(link as Link) {
        _link = link;
        _pressAt = System.getTimer() - HR_QUIET_MS;
    }

    // ---- What Session tells it ------------------------------------------------

    // A non-idle state from the phone: its sid, rec, hs and ak (V3-SPEC §5.2), and the phase
    // and step it shows.
    function onState(sid as String, rec as Boolean, hs as Boolean, kind as String, ph as Number,
            sk as Number or Null, now as Number) as Void {
        if (sid.length() == 0) {
            return; // a v2 phone: nothing is recorded or streamed (V3-SPEC §5.5)
        }
        if (_tennis) {
            // A match records: the phone session is told once, and nothing of it starts here.
            if (!sid.equals(_busySid)) {
                _busySid = sid;
                var busy = Proto.rec(sid, 0, "failed", _link.ws);
                busy.put("err", "busy");
                _link.send(busy);
            }
            return;
        }
        if (!sid.equals(_sid)) {
            closeRecording(true, false); // another session: what was recorded is kept
            beginSegment(sid, now);
        }
        _hrOn = hs;
        if (!hs) {
            _ring = null; // streaming off: no ring kept
        } else if (_ring == null) {
            _ring = new [RING]b;
            var sec = secOf(now);
            _hi = sec - 1;
            if (_sentTo < sec) {
                _sentTo = sec;
            }
        }
        if (rec && _session == null && !sid.equals(_doneSid) && ph != Proto.PH_DONE) {
            startRecording(sid, kind, ph, sk);
        } else if (!rec && _session != null) {
            closeRecording(true, false); // turned off on the phone: what was recorded is kept
        }
        sensors(hs || _session != null);
        onStep(ph, sk);
    }

    // An idle state. With `sid` the phone only lent its screen to the rest timer: the workout
    // goes on. Without, the workout is over: `ls` names the session that ended and `le` says
    // how (`save` or `discard`). Anything else while recording is saved: the data is kept.
    function onIdle(sid as String, ls as String, le as String) as Void {
        if (_tennis || sid.length() > 0) {
            return;
        }
        _hrOn = false; // no new samples; what was collected still goes out
        var discard = _session != null && ls.equals(_recSid) && le.equals("discard");
        closeRecording(!discard, false);
        sensors(false);
    }

    // `hg` / `hn` on a state: segment hg of sid is stored up to offset hn (V3-SPEC §5.2). The
    // stream goes back to hn when it is well behind what was sent, at most once a minute
    // for the same hn, and only for samples the ring still holds.
    function onAck(sid as String, hg as Number, hn as Number, now as Number) as Void {
        if (hg < 1 || !sid.equals(_sid) || hg != _g || _flightTo >= 0) {
            return;
        }
        if (hn + REWIND_SLACK >= _sentTo || hn < oldest()) {
            return;
        }
        if (hn == _rewindHn && now - _rewindAt < REWIND_AGAIN_MS) {
            return;
        }
        _rewindHn = hn;
        _rewindAt = now;
        _sentTo = hn;
    }

    // A rest state: the set just logged, for the lap fields and the session totals.
    function onLogged(ex as Number, setNo as Number, reps as Number, kg as Float or Null,
            secs as Number) as Void {
        var load = 0.0; // bodyweight: 0, not the last set's load
        if (kg != null && kg > 0.0) {
            load = kg;
        }
        var lapSecs = secs;
        if (_perItem) {
            if (!_lapFresh || ex != _lapEx) {
                _itemSecs = {} as Dictionary<Number, Number>; // the item's first hold
            }
            _itemSecs.put(setNo, secs); // a rest repeats its state: counted once per hold
            lapSecs = 0;
            var ks = _itemSecs.keys();
            for (var i = 0; i < ks.size(); i += 1) {
                var v = _itemSecs[ks[i]];
                if (v != null) {
                    lapSecs += v;
                }
            }
        }
        _lapEx = ex;
        _lapSet = setNo;
        _lapReps = reps;
        _lapKg = load;
        _lapSecs = lapSecs;
        _lapFresh = true;
        if (_session != null && !_tennis) {
            var key = ex * 1000 + setNo;
            _repsBy.put(key, reps);
            _kgBy.put(key, load);
        }
    }

    // ---- Tennis ----
    // A match started on the watch (the tennis design §4): TennisRun drives it through TennisRec.
    // While `_tennis` is set the match owns the recorder: an idle state from the phone closes
    // nothing, a phone session's state is refused once per sid (`rec failed`, err "busy") and
    // starts no recording, segment or sensor change, and no lap of a phone set reaches the match.
    // The heart rate streams with sid = the match id and g = the part, counted in its own
    // Storage keys (tnHrMid / tnHrG), so a phone session's hrSid / hrG stay as they were.

    // Part `g` of match `mid` ("tw" + start epoch seconds): the stream, and a FIT recording of
    // sport Tennis (generic when the watch refuses it). True when the recording started; false
    // leaves the stream on (TennisRun offers scoring without the recording).
    function tennisStart(mid as String, g as Number, now as Number) as Boolean {
        closeRecording(true, false); // a phone workout recording, if any: what was recorded is kept
        _tennis = true;
        _busySid = "";
        _sid = mid;
        _g = g;
        try {
            Application.Storage.setValue("tnHrMid", mid);
            Application.Storage.setValue("tnHrG", g);
        } catch (e) {
        }
        _segStart = now;
        _ring = new [RING]b;
        _hi = -1;
        _sentTo = 0;
        _flightTo = -1;
        _rewindHn = -1;
        _nextSendAt = now;
        _hrOn = true;
        sensors(true);
        _doneSid = mid;
        _recSid = mid;
        _perItem = false;
        _itemSecs = {} as Dictionary<Number, Number>;
        var ok = false;
        if (Activity has :SPORT_TENNIS) {
            ok = tryCreate(Activity.SPORT_TENNIS, Activity.SUB_SPORT_GENERIC, 8, 0, true);
        }
        if (!ok) {
            ok = tryCreate(Activity.SPORT_GENERIC, Activity.SUB_SPORT_GENERIC, 0, 0, true);
        }
        if (!ok) {
            var failedMsg = Proto.rec(mid, g, "failed", _link.ws);
            failedMsg.put("err", "create");
            _link.send(failedMsg);
            return false;
        }
        _lapped = {} as Dictionary<Number, Boolean>;
        _laps = 1;
        _lapFresh = false;
        _repsBy = {} as Dictionary<Number, Number>;
        _kgBy = {} as Dictionary<Number, Float>;
        setField(_fTnMatchId, matchSecs(mid));
        var m = Proto.rec(mid, g, "started", _link.ws);
        m.put("sp", _sp);
        m.put("ss", _ss);
        var z = zones();
        if (z != null) {
            m.put("z", z);
        }
        _link.send(m);
        return true;
    }

    // Set `set` (from 0) is over: its lap closes with its games and tiebreak points.
    function tennisLap(set as Number, gm as Number, go as Number, tbm as Number, tbo as Number) as Void {
        var s = _session;
        if (!_tennis || s == null || _lapped.hasKey(set)) {
            return;
        }
        _lapped.put(set, true);
        setField(_fTnGamesMe, clamp(gm, 255));
        setField(_fTnGamesOpp, clamp(go, 255));
        setField(_fTnTbMe, clamp(tbm, 255));
        setField(_fTnTbOpp, clamp(tbo, 255));
        try {
            if (s.addLap()) {
                _laps += 1;
            }
        } catch (e) {
        }
        // The lap that opens belongs to the next set: zeros until it closes.
        setField(_fTnGamesMe, 0);
        setField(_fTnGamesOpp, 0);
        setField(_fTnTbMe, 0);
        setField(_fTnTbOpp, 0);
    }

    // The part ends: saved or discarded (`partial`: the app is closing, the phone hears it
    // directly). `totals` = [sets me, sets opp, result, points me, points opp, format] for the
    // session fields; the last lap gets the set in play (`last`: [games me, games opp, tb me,
    // tb opp], or null). Returns [FIT saved 1 / 0, kcal, HR average, HR max] (0: unknown).
    // The stream stops taking samples; what was collected still goes out.
    function tennisEnd(save as Boolean, totals as Array<Number>, last as Array<Number> or Null,
            partial as Boolean) as Array<Number> {
        var out = [0, 0, 0, 0] as Array<Number>;
        if (!_tennis) {
            return out;
        }
        _tennis = false;
        _hrOn = false;
        var s = _session;
        if (s != null) {
            if (last != null && last.size() >= 4) {
                setField(_fTnGamesMe, clamp(last[0], 255));
                setField(_fTnGamesOpp, clamp(last[1], 255));
                setField(_fTnTbMe, clamp(last[2], 255));
                setField(_fTnTbOpp, clamp(last[3], 255));
            }
            if (totals.size() >= 6) {
                setField(_fTnSetsMe, clamp(totals[0], 255));
                setField(_fTnSetsOpp, clamp(totals[1], 255));
                setField(_fTnResult, clamp(totals[2], 2));
                setField(_fTnPointsMe, clamp(totals[3], 65535));
                setField(_fTnPointsOpp, clamp(totals[4], 65535));
                setField(_fTnFormat, clamp(totals[5], 999999));
            }
            _session = null;
            var res = close(s, save, partial);
            out = res;
        }
        sensors(false);
        return out;
    }

    // A match is on the watch (the recorder belongs to it).
    function inTennis() as Boolean {
        return _tennis;
    }

    // The start epoch seconds of a match id ("tw" + digits), or 0.
    private function matchSecs(mid as String) as Number {
        var digits = mid.substring(2, mid.length());
        if (digits == null) {
            return 0;
        }
        var n = digits.toNumber();
        return n != null && n > 0 ? n : 0;
    }

    // A lap boundary (V3-WORKOUT-UX §2.7) for the set `sk` names: the lap so far closes with the
    // set logged last and a new one opens. At most one lap per step key (per item in a
    // flexibility recording); undo removes none.
    function boundary(sk as Number or Null) as Void {
        var s = _session;
        if (!_tennis && s != null && sk != null && !_lapped.hasKey(lapKey(sk))) {
            _lapped.put(lapKey(sk), true);
            writeLap();
            try {
                if (s.addLap()) {
                    _laps += 1;
                }
            } catch (e) {
            }
        }
    }

    private function lapKey(sk as Number) as Number {
        return _perItem ? sk / 100 : sk;
    }

    // A button press: no heart-rate batch for HR_QUIET_MS, so the next press finds the link free.
    function pressed(now as Number) as Void {
        _pressAt = now;
    }

    // The app is closing while the workout may go on (Exit app, an edge swipe, the watch face):
    // the recording so far is saved, and the phone hears it on a best-effort basis.
    function appStopping() as Void {
        closeRecording(true, true);
        sensors(false);
    }

    function isRecording() as Boolean {
        return _session != null;
    }

    // The latest heart rate, or 0 when there is no recent reading.
    function liveBpm(now as Number) as Number {
        return _bpm > 0 && now - _bpmAt <= FRESH_MS ? _bpm : 0;
    }

    // Every tick of Session's timer (250 ms).
    function tick(now as Number) as Void {
        _ticks += 1;
        if (_ticks % SAMPLE_EVERY == 0) {
            if (_hrOn || _session != null) {
                sample(now);
            }
            heal(now);
        }
        sendBatch(now);
    }

    // Link: the batch in flight was delivered or not. Delivered samples are not sent again
    // unless an ack says the phone lost them.
    function onHrSent(ok as Boolean) as Void {
        if (ok && _flightTo > _sentTo) {
            _sentTo = _flightTo;
        }
        _flightTo = -1;
    }

    // ---- Heart rate -----------------------------------------------------------

    private function beginSegment(sid as String, now as Number) as Void {
        _sid = sid;
        _g = 1;
        try {
            var last = Application.Storage.getValue("hrSid");
            var g = Application.Storage.getValue("hrG");
            if (last instanceof Lang.String && last.equals(sid) && g instanceof Lang.Number) {
                _g = g + 1;
            }
            Application.Storage.setValue("hrSid", sid);
            Application.Storage.setValue("hrG", _g);
        } catch (e) {
        }
        _segStart = now;
        _ring = null;
        _hi = -1;
        _sentTo = 0;
        _flightTo = -1; // a late callback of the old segment's batch is ignored
        _rewindHn = -1;
        _nextSendAt = now;
    }

    private function secOf(now as Number) as Number {
        return (now - _segStart) / 1000;
    }

    // The oldest second the ring still holds.
    private function oldest() as Number {
        var o = _hi - RING + 1;
        return o > 0 ? o : 0;
    }

    // Indexed by time, not by tick count (timer callbacks jitter and drift, V3-SPEC §7.3): a
    // second no tick reached stays 0, a second two ticks reached keeps the later reading.
    private function sample(now as Number) as Void {
        var bpm = readBpm();
        if (bpm > 0) {
            _bpm = bpm;
            _bpmAt = now;
        }
        var ring = _ring;
        var sec = secOf(now);
        if (_hrOn && ring != null && sec >= 0) {
            var from = _hi + 1;
            if (from < sec - RING + 1) {
                from = sec - RING + 1;
            }
            for (var i = from; i < sec; i++) {
                ring[i % RING] = 0;
            }
            ring[sec % RING] = bpm;
            if (sec > _hi) {
                _hi = sec;
            }
        }
    }

    // From the recording while there is one, else from the sensor.
    private function readBpm() as Number {
        var v = null;
        try {
            if (_session != null) {
                var ai = Activity.getActivityInfo();
                if (ai != null) {
                    v = ai.currentHeartRate;
                }
            }
            if (v == null) {
                var si = Sensor.getInfo();
                if (si != null) {
                    v = si.heartRate;
                }
            }
        } catch (e) {
            v = null;
        }
        if (v == null || v < 0) {
            return 0;
        }
        return v > 255 ? 255 : v;
    }

    // Every HR_EVERY_MS, when the link is idle, no button was pressed for HR_QUIET_MS and no
    // sync v4 press waits for the phone's answer (Link.cmdWaits, 10 s at most): the completed
    // seconds not delivered yet, HR_MAX at most. The newest second may still get a reading, so it
    // waits for the next batch.
    private function sendBatch(now as Number) as Void {
        var ring = _ring;
        if (ring == null || _sid.length() == 0 || _flightTo >= 0 || _link.cmdWaits
                || now - _nextSendAt < 0 || now - _pressAt < HR_QUIET_MS) {
            return;
        }
        var from = _sentTo;
        if (from < oldest()) {
            from = oldest(); // older samples are gone: the phone sees a gap
        }
        var to = _hi;
        if (to - from > HR_MAX) {
            to = from + HR_MAX;
        }
        if (to > from && ring != null) {
            var h = [] as Array<Number>;
            for (var i = from; i < to; i++) {
                h.add(ring[i % RING]);
            }
            var msg = Proto.hr(_sid, _g, from, h, now - _segStart, kcal(), _link.ws);
            _flightTo = to;
            if (_link.sendAux(msg, self)) {
                _nextSendAt = now + HR_EVERY_MS;
            } else {
                _flightTo = -1; // the link is busy: the next tick tries again
            }
        }
    }

    private function kcal() as Number or Null {
        if (_session == null) {
            return null;
        }
        try {
            var ai = Activity.getActivityInfo();
            if (ai != null) {
                return ai.calories;
            }
        } catch (e) {
        }
        return null;
    }

    private function sensors(on as Boolean) as Void {
        if (on == _sensorOn) {
            return;
        }
        _sensorOn = on;
        try {
            if (on) {
                Sensor.setEnabledSensors([Sensor.SENSOR_HEARTRATE] as Array<Sensor.SensorType>);
            } else {
                Sensor.setEnabledSensors([] as Array<Sensor.SensorType>);
            }
        } catch (e) {
        }
    }

    // ---- The recording --------------------------------------------------------

    // The sport for `ak` with its fallback chain (V3-SPEC §7.1): (sport, sub) -> (training,
    // generic) -> generic, each try guarded. Every try failing sends `rec failed`; the heart
    // rate still streams from the sensor.
    private function startRecording(sid as String, kind as String, ph as Number, sk as Number or Null) as Void {
        _doneSid = sid; // one start per session in this run
        _recSid = sid;
        _perItem = kind.equals("stretch");
        _itemSecs = {} as Dictionary<Number, Number>;
        var ok = false;
        if (kind.equals("stretch")) {
            ok = tryCreate(Activity.SPORT_TRAINING, Activity.SUB_SPORT_FLEXIBILITY_TRAINING, 10, 19, false);
            if (!ok && (Activity has :SUB_SPORT_YOGA)) {
                ok = tryCreate(Activity.SPORT_TRAINING, Activity.SUB_SPORT_YOGA, 10, 43, false);
            }
        } else {
            ok = tryCreate(Activity.SPORT_TRAINING, Activity.SUB_SPORT_STRENGTH_TRAINING, 10, 20, false);
        }
        if (!ok) {
            ok = tryCreate(Activity.SPORT_TRAINING, Activity.SUB_SPORT_GENERIC, 10, 0, false);
        }
        if (!ok) {
            ok = tryCreate(Activity.SPORT_GENERIC, Activity.SUB_SPORT_GENERIC, 0, 0, false);
        }
        if (!ok) {
            var failedMsg = Proto.rec(sid, _g, "failed", _link.ws);
            failedMsg.put("err", "create");
            _link.send(failedMsg);
            return;
        }
        // The first lap belongs to the set on screen; in a rest, to the set just logged (its
        // step key is not known, so the next boundary closes it).
        _lapped = {} as Dictionary<Number, Boolean>;
        if (sk != null && ph != Proto.PH_REST) {
            _lapped.put(lapKey(sk), true);
        }
        _laps = 1;
        _lapFresh = false;
        _repsBy = {} as Dictionary<Number, Number>;
        _kgBy = {} as Dictionary<Number, Float>;
        var m = Proto.rec(sid, _g, "started", _link.ws);
        m.put("sp", _sp);
        m.put("ss", _ss);
        var z = zones();
        if (z != null) {
            m.put("z", z);
        }
        _link.send(m);
    }

    // One try of the chain. Fields are made before start(), as Garmin's sample does. A session
    // that does not start is discarded, so the next createSession makes a new one instead of
    // handing this one back.
    private function tryCreate(sport as Activity.Sport, sub as Activity.SubSport, sp as Number,
            ss as Number, tennis as Boolean) as Boolean {
        var made = null;
        try {
            made = ActivityRecording.createSession({ :name => tennis ? MATCH_NAME : NAME, :sport => sport, :subSport => sub });
        } catch (e) {
            made = null;
        }
        if (made != null) {
            createFields(made, tennis);
            var started = false;
            try {
                started = made.start();
            } catch (e) {
                started = false;
            }
            if (started) {
                _session = made;
                _sp = sp;
                _ss = ss;
                return true;
            }
            try {
                made.discard();
            } catch (e) {
            }
            clearFields();
        }
        return false;
    }

    // The strength fields, or the tennis ones (never both: about 16 fit at once).
    private function createFields(s as ActivityRecording.Session, tennis as Boolean) as Void {
        var lap = FitContributor.MESG_TYPE_LAP;
        var whole = FitContributor.MESG_TYPE_SESSION;
        if (tennis) {
            var u8 = FitContributor.DATA_TYPE_UINT8;
            _fTnGamesMe = field(s, "games_me", F_TN_GAMES_ME, u8, lap, null);
            _fTnGamesOpp = field(s, "games_opp", F_TN_GAMES_OPP, u8, lap, null);
            _fTnTbMe = field(s, "tb_me", F_TN_TB_ME, u8, lap, null);
            _fTnTbOpp = field(s, "tb_opp", F_TN_TB_OPP, u8, lap, null);
            _fTnSetsMe = field(s, "sets_me", F_TN_SETS_ME, u8, whole, null);
            _fTnSetsOpp = field(s, "sets_opp", F_TN_SETS_OPP, u8, whole, null);
            _fTnResult = field(s, "result", F_TN_RESULT, u8, whole, null);
            _fTnPointsMe = field(s, "points_me", F_TN_POINTS_ME, FitContributor.DATA_TYPE_UINT16, whole, null);
            _fTnPointsOpp = field(s, "points_opp", F_TN_POINTS_OPP, FitContributor.DATA_TYPE_UINT16, whole, null);
            _fTnMatchId = field(s, "match_id", F_TN_MATCH_ID, FitContributor.DATA_TYPE_UINT32, whole, null);
            _fTnFormat = field(s, "format", F_TN_FORMAT, FitContributor.DATA_TYPE_UINT32, whole, null);
            return;
        }
        _fExercise = field(s, "exercise", F_EXERCISE, FitContributor.DATA_TYPE_UINT8, lap, null);
        _fSet = field(s, "set", F_SET, FitContributor.DATA_TYPE_UINT8, lap, null);
        _fReps = field(s, "reps", F_REPS, FitContributor.DATA_TYPE_UINT16, lap, null);
        _fLoad = field(s, "load", F_LOAD, FitContributor.DATA_TYPE_FLOAT, lap, "kg");
        _fSeconds = field(s, "seconds", F_SECONDS, FitContributor.DATA_TYPE_UINT16, lap, "s");
        _fSets = field(s, "sets", F_SETS, FitContributor.DATA_TYPE_UINT16, whole, null);
        _fTotalReps = field(s, "total_reps", F_TOTAL_REPS, FitContributor.DATA_TYPE_UINT16, whole, null);
        _fVolume = field(s, "volume", F_VOLUME, FitContributor.DATA_TYPE_UINT32, whole, "kg");
    }

    private function field(s as ActivityRecording.Session, name as String, id as Number,
            type as FitContributor.DataType, mesg as Number, units as String or Null) as FitContributor.Field or Null {
        try {
            if (units != null) {
                return s.createField(name, id, type, { :mesgType => mesg, :units => units });
            }
            return s.createField(name, id, type, { :mesgType => mesg });
        } catch (e) {
            return null; // the recording goes on without this field
        }
    }

    private function clearFields() as Void {
        _fExercise = null;
        _fSet = null;
        _fReps = null;
        _fLoad = null;
        _fSeconds = null;
        _fSets = null;
        _fTotalReps = null;
        _fVolume = null;
        _fTnGamesMe = null;
        _fTnGamesOpp = null;
        _fTnTbMe = null;
        _fTnTbOpp = null;
        _fTnSetsMe = null;
        _fTnSetsOpp = null;
        _fTnResult = null;
        _fTnPointsMe = null;
        _fTnPointsOpp = null;
        _fTnMatchId = null;
        _fTnFormat = null;
    }

    private function setField(f as FitContributor.Field or Null, v as Number or Float) as Void {
        if (f != null) {
            try {
                f.setData(v);
            } catch (e) {
            }
        }
    }

    // The closing lap's fields. A lap with no set logged in it (a skip) gets zeros, not the
    // previous lap's values.
    private function writeLap() as Void {
        var fresh = _lapFresh;
        setField(_fExercise, fresh ? clamp(_lapEx, 255) : 0);
        setField(_fSet, fresh ? clamp(_lapSet, 255) : 0);
        setField(_fReps, fresh ? clamp(_lapReps, 65535) : 0);
        setField(_fSeconds, fresh ? clamp(_lapSecs, 65535) : 0);
        setField(_fLoad, fresh ? _lapKg : 0.0);
        _lapFresh = false;
    }

    private function writeTotals() as Void {
        var reps = 0;
        var volume = 0.0;
        var keys = _repsBy.keys();
        for (var i = 0; i < keys.size(); i++) {
            var r = _repsBy[keys[i]];
            var kg = _kgBy[keys[i]];
            if (r != null) {
                reps += r;
                if (kg != null) {
                    volume += r * kg;
                }
            }
        }
        setField(_fSets, clamp(keys.size(), 65535));
        setField(_fTotalReps, clamp(reps, 65535));
        setField(_fVolume, (volume + 0.5).toNumber());
    }

    private function clamp(v as Number, max as Number) as Number {
        return v < 0 ? 0 : (v > max ? max : v);
    }

    // Ends the recording, if there is one: saved or discarded, then the phone is told. `partial`:
    // the app is closing while the workout goes on; the message is transmitted directly, since
    // the app may be gone before the link's next tick.
    private function closeRecording(save as Boolean, partial as Boolean) as Void {
        var s = _session;
        if (s != null) {
            _session = null;
            close(s, save, partial);
        }
    }

    // The only stop() of the recording, followed at once by save() or discard() (CIQQA-981).
    // Returns [saved 1 / 0, kcal, HR average, HR max] (0: unknown), for a tennis part's summary.
    private function close(s as ActivityRecording.Session, save as Boolean, partial as Boolean) as Array<Number> {
        writeLap();
        writeTotals();
        try {
            s.stop();
        } catch (e) {
        }
        var dur = null;
        var kc = null;
        var ha = null;
        var hm = null;
        try {
            var ai = Activity.getActivityInfo();
            if (ai != null) {
                dur = ai.timerTime;
                kc = ai.calories;
                ha = ai.averageHeartRate;
                hm = ai.maxHeartRate;
            }
        } catch (e) {
        }
        var ok = false;
        try {
            ok = save ? s.save() : s.discard();
        } catch (e) {
            ok = false;
        }
        clearFields();
        var m = Proto.rec(_recSid, _g, ok ? (save ? "saved" : "discarded") : "failed", _link.ws);
        if (!ok) {
            m.put("err", save ? "save" : "discard");
        }
        if (partial) {
            m.put("partial", true);
        }
        if (ok && save) {
            if (dur != null) {
                m.put("dur", dur);
            }
            if (kc != null) {
                m.put("kc", kc);
            }
            if (ha != null) {
                m.put("ha", ha);
            }
            if (hm != null) {
                m.put("hm", hm);
            }
            m.put("laps", _laps);
        }
        if (partial) {
            try {
                Communications.transmit(m, null, new LinkListener(_link, -1));
            } catch (e) {
            }
        } else {
            _link.send(m);
        }
        return [ok && save ? 1 : 0, whole(kc), whole(ha), whole(hm)] as Array<Number>;
    }

    // A reading of Activity.Info as a whole number, 0 when there is none.
    private function whole(v as Number or Float or Null) as Number {
        if (v == null) {
            return 0;
        }
        var n = v.toNumber();
        return n > 0 ? n : 0;
    }

    // The pause-bug guard (V3-SPEC §7.7 item 5): a recording found stopped outside
    // close() is started again rather than left stopped, which closes the app.
    private function heal(now as Number) as Void {
        var s = _session;
        if (s != null && now - _healAt >= HEAL_EVERY_MS) {
            _healAt = now;
            try {
                if (!s.isRecording()) {
                    s.start(); // heal
                }
            } catch (e) {
            }
        }
    }

    // The watch's heart-rate zones, six bounds (V3-SPEC §5.3), or null.
    private function zones() as Array<Number> or Null {
        try {
            var z = UserProfile.getHeartRateZones(UserProfile.HR_ZONE_SPORT_GENERIC);
            if (z != null && z.size() == 6) {
                return z;
            }
        } catch (e) {
        }
        return null;
    }

    // The lap rule's state boundaries (V3-WORKOUT-UX §2.7): a set started or shown ready on
    // its step (cases 3 and 4), or a rest that moved on to another step while counting: the
    // set it moved from was logged early (case 2). The countdown reaching 0 (case 1) and the
    // watch's own presses come from Session.
    private function onStep(ph as Number, sk as Number or Null) as Void {
        var prev = _stepSk;
        _stepSk = sk;
        if (_session == null || sk == null) {
            return;
        }
        if (ph == Proto.PH_READY || ph == Proto.PH_WORKING) {
            boundary(sk);
        } else if (ph == Proto.PH_REST && prev != null && prev != sk) {
            boundary(prev);
        }
    }

    // The screenshot gallery (source/Gallery.mc; not in the normal build): a reading, as if the
    // sensor had given it now.
    (:gallery)
    function galleryBpm(bpm as Number, now as Number) as Void {
        _bpm = bpm;
        _bpmAt = now;
    }
}
