import Toybox.Activity;
import Toybox.Graphics;
import Toybox.Lang;
import Toybox.System;
import Toybox.Timer;
import Toybox.WatchUi;

// The one screen of the app (watch redesign spec §3): what it draws depends on the phase and,
// from a v3 phone (`ot`), on the one-tap map's GO. Over it the drawn menu, confirm and key map
// (Menus.mc: Modal). Positions are fractions of the screen height, every row is centred on the
// screen's vertical axis and fitted to the circle at its height (Ui), so the 47 mm and 42 mm
// sizes step down their own font ladders.
//
// Every screen shows what can be done from it (owner directive 2): the menu sign beside UP and
// one action line at the bottom that names what START does now, with the START key's arc in
// its colour. GO, WORKING and REST read apart in a glance by shape and colour: GO has no ring
// and a green action, WORKING a big green clock, REST a sky ring that drains (spec §2.5).
//
// Hebrew is drawn as tokens placed by x (Ui.flow): a number, a unit, the "×", a heart or the
// waiting dots are draws of their own, first on the right.
class MainView extends WatchUi.View {
    private var _s as Session;
    private var _row as Row;
    private var _timer as Timer.Timer;

    // Font ladders, largest first.
    private var _fCap as Array<Graphics.FontDefinition> =
        [Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fX as Array<Graphics.FontDefinition> =
        [Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fTiny as Array<Graphics.FontDefinition> =
        [Graphics.FONT_TINY] as Array<Graphics.FontDefinition>;
    // A verb beside its key on the key map; the connecting status with its dots.
    private var _fVerb as Array<Graphics.FontDefinition> =
        [Graphics.FONT_SMALL, Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fBody as Array<Graphics.FontDefinition> =
        [Graphics.FONT_SMALL, Graphics.FONT_TINY] as Array<Graphics.FontDefinition>;
    private var _fMed as Array<Graphics.FontDefinition> =
        [Graphics.FONT_MEDIUM] as Array<Graphics.FontDefinition>;
    private var _fMedSmall as Array<Graphics.FontDefinition> =
        [Graphics.FONT_MEDIUM, Graphics.FONT_SMALL] as Array<Graphics.FontDefinition>;
    private var _fTwo as Array<Graphics.FontDefinition> =
        [Graphics.FONT_SMALL, Graphics.FONT_TINY] as Array<Graphics.FontDefinition>;
    // An exercise name on two lines: SMALL, TINY, then XTINY before line B is ever cut (spec
    // §2.8 never cuts a name; the longest catalogue names need XTINY where the Hebrew font is
    // wide, and on the transition, where the menu sign narrows line A).
    private var _fName2 as Array<Graphics.FontDefinition> =
        [Graphics.FONT_SMALL, Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fLarge as Array<Graphics.FontDefinition> =
        [Graphics.FONT_LARGE, Graphics.FONT_MEDIUM] as Array<Graphics.FontDefinition>;
    private var _fClock as Array<Graphics.FontDefinition> =
        [Graphics.FONT_NUMBER_THAI_HOT, Graphics.FONT_NUMBER_HOT, Graphics.FONT_NUMBER_MEDIUM]
        as Array<Graphics.FontDefinition>;
    private var _fClock2 as Array<Graphics.FontDefinition> =
        [Graphics.FONT_NUMBER_HOT, Graphics.FONT_NUMBER_MEDIUM] as Array<Graphics.FontDefinition>;
    private var _fCount as Array<Graphics.FontDefinition> =
        [Graphics.FONT_NUMBER_HOT, Graphics.FONT_NUMBER_MEDIUM] as Array<Graphics.FontDefinition>;
    private var _fCountT as Array<Graphics.FontDefinition> =
        [Graphics.FONT_NUMBER_MEDIUM, Graphics.FONT_NUMBER_MILD] as Array<Graphics.FontDefinition>;
    // The GO hero: numbers NMED with TINY units, then MILD, then MILD with XTINY, then all SMALL.
    private var _hN as Array<Graphics.FontDefinition> =
        [Graphics.FONT_NUMBER_MEDIUM, Graphics.FONT_NUMBER_MILD, Graphics.FONT_NUMBER_MILD, Graphics.FONT_SMALL]
        as Array<Graphics.FontDefinition>;
    private var _hU as Array<Graphics.FontDefinition> =
        [Graphics.FONT_TINY, Graphics.FONT_TINY, Graphics.FONT_XTINY, Graphics.FONT_SMALL]
        as Array<Graphics.FontDefinition>;

    // What onUpdate draws.
    const S_IDLE = 0;      // connecting, no phone, idle
    const S_UPDATE = 1;
    const S_GO = 2;        // the one-tap GO, a v2 phone's READY, a stretch before its first hold
    const S_WORKING = 3;
    const S_REST = 4;
    const S_TRANS = 5;     // a rest before the next exercise
    const S_DEGRADED = 6;  // the rest the watch guessed after a done, before the phone's state
    const S_DONE = 7;
    const S_AUTO = 8;      // a stretch hold or the countdown before one

    const EDIT_MS = 3000;  // UP / DOWN show the edited number in INK this long
    const TOP_MAX = 3;     // groups on a top line, the screen's own word included (D56)
    const KCAL_MS = 5000;  // the calories field reads the recording this often
    const REPS_TOAST_MS = 1500;
    const START_GUARD_MS = 2000; // as Session's: a start this soon after a log is refused

    // Per-frame geometry and state.
    private var _h as Number = 454;
    private var _cx as Number = 227;
    private var _cy as Number = 227;
    private var _r as Number = 215;     // text radius (smaller inside a ring)
    private var _rtl as Boolean = false;
    private var _now as Number = 0;
    // This frame's action line.
    private var _aIcon as Number = 0;
    private var _aText as String = "";
    private var _aCol as Number = 0;
    private var _aBack as Boolean = false; // LAP (BACK) does what START does: its arc too

    // Reps edits, as the view sees them (the number changes while the set stays).
    private var _seenReps as Number = -1;
    private var _seenKey as Number = -2;
    private var _editAt as Number = -100000;
    // DONE's tiles, read on the tick (not in onUpdate).
    private var _avgHr as Number = 0;
    private var _kcal as Number = 0;
    private var _infoAt as Number = -100000;
    private var _bpm as Number = 0;
    // The status row's time of day and the top line's fields (D55, D56), read on the tick.
    private var _minute as Number = -1;
    private var _wsShown as Number = -1;
    private var _kcalNow as Number = 0;
    private var _kcalAt as Number = -100000;

    function initialize(s as Session) {
        View.initialize();
        _s = s;
        _row = new Row();
        _timer = new Timer.Timer();
    }

    function onShow() as Void {
        _s.viewVisible = true;
        _s.markDirty();
        _timer.start(method(:onTimer), 500, true);
    }

    function onHide() as Void {
        _s.viewVisible = false;
        _timer.stop();
    }

    // Twice a second: the modal's timeout, and a redraw while something animates or waits
    // (the connecting dots, the undo toast, an edit's highlight, the first-run key map, the
    // heart rate in WORKING and DONE). DONE's average heart rate and kcal are read here.
    function onTimer() as Void {
        var now = System.getTimer();
        var s = _s;
        Modal.tick(now);
        var redraw = Modal.isOpen() || s.pendingUndo(now) || s.hintShown() || now - _editAt < EDIT_MS + 600;
        if (!s.isActive() && s.proto == Proto.OK && !s.hasState && !s.linkLost(now)) {
            redraw = true; // the connecting dots
        }
        if (s.isActive() && (s.phase == Proto.PH_WORKING || s.phase == Proto.PH_DONE)) {
            var bpm = s.heartRate(now);
            if (bpm != _bpm) {
                _bpm = bpm;
                redraw = true;
            }
        }
        if (s.isActive() && s.phase == Proto.PH_DONE && now - _infoAt >= 1000) {
            _infoAt = now;
            readInfo();
            redraw = true;
        }
        // The time of day changes once a minute (D55); the workout's time and calories, when
        // shown, as they change (D56).
        var m = Ui.fieldOn(Ui.F_TIME) ? Ui.minuteNow() : -1;
        if (m != _minute) {
            _minute = m;
            redraw = true;
        }
        if (s.isActive() && Ui.fieldOn(Ui.F_ELAPSED)) {
            var ws = s.workoutSecs(now);
            if (ws != _wsShown) {
                _wsShown = ws;
                redraw = true;
            }
        }
        if (s.isActive() && Ui.fieldOn(Ui.F_KCAL) && now - _kcalAt >= KCAL_MS) {
            _kcalAt = now;
            var kc = readKcal();
            if (kc != _kcalNow) {
                _kcalNow = kc;
                redraw = true;
            }
        }
        if (redraw && s.viewVisible) {
            WatchUi.requestUpdate();
        }
    }

    // The calories so far, while the watch records (the field, D56); 0 when unknown.
    private function readKcal() as Number {
        if (Shots.kcal > 0) {
            return Shots.kcal;
        }
        if (!_s.recording()) {
            return 0;
        }
        var info = Activity.getActivityInfo();
        var kc = info != null ? info.calories : null;
        return kc != null ? kc : 0;
    }

    // The recording's average heart rate and calories (none while the watch does not record).
    private function readInfo() as Void {
        _avgHr = Shots.avgHr;
        _kcal = Shots.kcal;
        if (_avgHr > 0 || !_s.recording()) {
            return;
        }
        var info = Activity.getActivityInfo();
        if (info == null) {
            return;
        }
        var hr = info.averageHeartRate;
        var kc = info.calories;
        _avgHr = hr != null ? hr : 0;
        _kcal = kc != null ? kc : 0;
    }

    function onUpdate(dc as Graphics.Dc) as Void {
        _h = dc.getHeight();
        _cx = dc.getWidth() / 2;
        _cy = _h / 2;
        dc.setColor(Ui.BG, Ui.BG);
        dc.clear();
        if (dc has :setAntiAlias) {
            dc.setAntiAlias(true);
        }
        var now = System.getTimer();
        _now = now;
        var s = _s;
        _rtl = s.txt.rtl;
        Ui.animStep = (now / 500) % 3;
        var screen = screenOf(now);
        var workout = screen != S_IDLE && screen != S_UPDATE;
        var mode = Modal.mode;
        var firstRun = mode == Modal.NONE && workout && s.hintShown();
        var cover = mode != Modal.NONE || firstRun;
        var ring = !cover && (screen == S_REST || screen == S_TRANS || screen == S_DEGRADED || screen == S_AUTO
            || (screen == S_WORKING && s.timed && !s.autoPace));
        var pen = _h / 42;
        _r = ring ? _cy - 12 - pen - 6 : _cy - 12;
        noteEdit(screen, now);

        // The bezel marks first, as boxes no text row may cover.
        var sign = Ui.menuSignBox(dc, ring ? _h / 40 + 12 + pen : _h / 28);
        var undoMark = !cover && workout && !s.oneTap || (!cover && workout && s.autoPace);
        var skipMark = !cover && s.autoPace && (screen == S_AUTO || screen == S_GO);
        var boxes = [] as Array<Array<Number> >;
        if (!cover) {
            boxes.add(sign);
        }
        if (undoMark) {
            boxes.add(Ui.glyphBox(dc, Ui.K_BACK, ring));
        }
        if (skipMark) {
            boxes.add(Ui.glyphBox(dc, Ui.K_DOWN, ring));
        }
        Ui.setKeepOut(boxes);

        actionFor(screen, now);
        if (mode == Modal.MENU) {
            drawMenu(dc, screen, now);
        } else if (mode == Modal.CONFIRM) {
            drawConfirm(dc, screen, now);
        } else if (mode == Modal.KEYS) {
            drawKeys(dc, screen, true);
        } else if (firstRun) {
            drawKeys(dc, screen, false);
        } else {
            if (screen == S_IDLE) {
                drawIdle(dc, now);
            } else if (screen == S_UPDATE) {
                drawUpdate(dc);
            } else if (screen == S_GO) {
                drawGo(dc, now);
            } else if (screen == S_WORKING) {
                drawWorking(dc, now);
            } else if (screen == S_REST || screen == S_DEGRADED) {
                drawRest(dc, now, screen == S_DEGRADED);
            } else if (screen == S_TRANS) {
                drawTrans(dc, now);
            } else if (screen == S_AUTO) {
                drawAuto(dc, now);
            } else {
                drawDone(dc, now);
            }
            var toast = s.toast;
            var signColor = Ui.INK2;
            if (screen == S_DONE && toast != null && toast.equals(s.txt.undoHint)) {
                signColor = Ui.WARN; // LAP on DONE: "Undo a set: in the menu"
            }
            Ui.menuSign(dc, sign, signColor);
            if (undoMark) {
                Ui.undoGlyph(dc, Ui.K_BACK, ring, Ui.INK3);
            }
            if (skipMark) {
                Ui.skipGlyph(dc, Ui.K_DOWN, ring, Ui.INK3);
            }
            if (_aText.length() > 0) {
                Ui.action(dc, _aIcon, _aText, _aCol, _r, _rtl);
                if (_aBack) {
                    Ui.keyArc(dc, Ui.K_BACK, _aCol);
                }
            }
        }

        var late = s.syncLate(now); // a press the phone has not acknowledged for 5 s
        Ui.status(dc, y(ring ? 0.095 : 0.085), s.recording(), late && workout);
        Ui.setKeepOut([] as Array<Array<Number> >);
    }

    // Which screen this frame shows.
    private function screenOf(now as Number) as Number {
        var s = _s;
        if (s.proto != Proto.OK) {
            return S_UPDATE;
        }
        if (!s.isActive()) {
            return S_IDLE;
        }
        var ph = s.phase;
        if (ph == Proto.PH_DONE) {
            return S_DONE;
        }
        if (s.autoPace) {
            return ph == Proto.PH_READY ? S_GO : S_AUTO;
        }
        if (ph == Proto.PH_WORKING) {
            return S_WORKING;
        }
        if (ph == Proto.PH_READY) {
            return S_GO;
        }
        if (!s.restKnown()) {
            return S_DEGRADED;
        }
        if (s.oneTap && s.overtime(now)) {
            return S_GO; // the count reached 0: GO, locally
        }
        if (s.setNo == 1 && s.exCount > 1) {
            return S_TRANS;
        }
        return S_REST;
    }

    private function y(f as Float) as Number {
        return (_h * f).toNumber();
    }

    private function fraction(n as Number, total as Number) as String {
        return n.toString() + "/" + total.toString();
    }

    // "סט 3/4" / "Set 3/4"; "" while the set number is not known.
    private function setTok() as String {
        var s = _s;
        if (s.setNo <= 0) {
            return "";
        }
        return s.setCount > 0 ? s.txt.setLabel + " " + fraction(s.setNo, s.setCount) : s.txt.setLabel + " " + s.setNo.toString();
    }

    // An UP / DOWN edit: the number changed while the set on screen stayed the same.
    private function noteEdit(screen as Number, now as Number) as Void {
        var s = _s;
        var v = -1;
        if (screen == S_GO) {
            var g = s.goReps();
            v = g != null ? g : -1;
        } else if (screen == S_REST || screen == S_TRANS || screen == S_DEGRADED) {
            v = s.repsEditable() ? s.reps : -1;
        }
        var sk = s.stepKey;
        var key = (sk != null ? sk : -1) * 8 + screen;
        if (key == _seenKey && v != _seenReps && v >= 0 && _seenReps >= 0) {
            _editAt = now;
        }
        _seenKey = key;
        _seenReps = v;
    }

    private function editing() as Boolean {
        return _now - _editAt < EDIT_MS;
    }

    // ---- The action line: what START does now -------------------------------------------

    // START would be refused now (a guard, an undo waiting): the action and its arcs in INK3.
    private function startDim(now as Number) as Boolean {
        var s = _s;
        return s.startHintDim(now) || s.pendingUndo(now)
            || (!s.autoPace && s.phase == Proto.PH_REST && s.elapsedMs(now) < START_GUARD_MS);
    }

    private function actionFor(screen as Number, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        _aIcon = Ui.IC_PLAY;
        _aText = "";
        _aCol = Ui.INK2;
        _aBack = false;
        var manual = s.oneTap && !s.autoPace;
        var dim = startDim(now);
        if (screen == S_IDLE) {
            // START opens tennis (a match needs no phone) and asks the phone again.
            _aText = t.tennis;
            _aCol = Ui.GO;
        } else if (screen == S_UPDATE) {
            if (s.proto == Proto.PHONE_OLD) {
                _aText = t.tryAgain;
            }
        } else if (screen == S_GO) {
            _aText = s.autoPace ? t.startStart : Ui.fillSetNo(t.startSetFmt, s.setNo);
            _aCol = dim ? Ui.INK3 : Ui.GO;
            _aBack = manual;
        } else if (screen == S_WORKING) {
            _aIcon = Ui.IC_CHECK;
            _aText = manual ? Ui.fillSetNo(t.setDoneFmt, s.setNo) : t.startEndSet;
            _aCol = dim ? Ui.INK3 : Ui.GO;
            _aBack = manual;
        } else if (screen == S_REST || screen == S_TRANS || screen == S_DEGRADED) {
            _aText = Ui.fillSetNo(t.startSetFmt, screen == S_DEGRADED ? 0 : s.setNo);
            _aCol = dim ? Ui.INK3 : Ui.INK2;
            _aBack = manual;
        } else if (screen == S_AUTO) {
            if (s.paused) {
                _aText = t.resume;
                _aCol = Ui.GO;
            } else {
                _aIcon = Ui.IC_PAUSE;
                _aText = t.pause;
            }
        } else {
            _aIcon = Ui.IC_CHECK;
            _aText = t.finishSave;
            _aCol = Ui.GO;
        }
    }

    // ---- The top line: a toast or the lost link win over the screen's own line -----------

    // True when a toast or the lost link took the top line.
    private function topBusy(dc as Graphics.Dc, now as Number, yt as Number, viewToast as String) as Boolean {
        var s = _s;
        var t = s.txt;
        var toast = s.toast;
        var row = _row.reset();
        if (toast != null) {
            if (toast.equals(t.undoing)) {
                row.put(t.undoingWord, Ui.T_TXT, Ui.WARN).put("~", Ui.T_DOTS, Ui.WARN);
            } else if (toast.equals(t.undone) || isSetDone(toast)) {
                row.put("", Ui.T_CHECK, Ui.GO).put(toast, Ui.T_TXT, Ui.GO);
            } else {
                row.put(toast, Ui.T_TXT, toast.equals(t.noPhone) ? Ui.DANGER : Ui.WARN);
            }
        } else if (viewToast.length() > 0) {
            row.put(viewToast, Ui.T_TXT, Ui.INK);
        } else if (s.linkLost(now)) {
            row.put(t.noLink, Ui.T_TXT, Ui.DANGER);
        } else {
            return false;
        }
        Ui.flow(dc, yt, row, _fCap, _fCap, _fCap, _r, _rtl);
        return true;
    }

    // "Set 3 done" (and "Set done"): the toast of a done the phone has not answered yet.
    private function isSetDone(toast as String) as Boolean {
        var fmt = _s.txt.setDoneFmt;
        var at = fmt.find("#");
        if (at == null) {
            return toast.equals(fmt);
        }
        // The words before and after the number, without the spaces next to it.
        var a = at > 1 ? fmt.substring(0, at - 1) : "";
        var b = at + 2 < fmt.length() ? fmt.substring(at + 2, fmt.length()) : "";
        if (a == null || b == null) {
            return false;
        }
        var n = toast.length();
        if (n < a.length() + b.length()) {
            return false;
        }
        var ta = toast.substring(0, a.length());
        var tb = toast.substring(n - b.length(), n);
        if (ta == null || tb == null) {
            return false;
        }
        return ta.equals(a) && tb.equals(b);
    }

    // The owner's fields on this screen's top line (requests §15, D56), after the screen's own
    // word already in _row, in the owner's order: those that apply here and have a value, at
    // most TOP_MAX groups in all, so the line never crowds. A group that does not fit even in
    // XTINY goes, the last first; the big number below never moves for them.
    private function topFields(dc as Graphics.Dc, yt as Number, screen as Number, now as Number) as Void {
        var row = _row;
        var groups = row.n > 0 ? 1 : 0;
        var starts = [0, 0, 0] as Array<Number>;
        var ns = 0;
        var list = Ui.fields;
        for (var i = 0; i < list.size() && groups < TOP_MAX; i++) {
            var from = row.n;
            if (addField(list[i], screen, now)) {
                starts[ns] = from;
                ns += 1;
                groups += 1;
            }
        }
        var xt = Graphics.FONT_XTINY;
        while (ns > 0 && !Ui.rowFits(dc, yt, row, xt, xt, xt, _r)) {
            ns -= 1;
            row.cutAt(starts[ns]);
        }
        Ui.flow(dc, yt, row, _fCap, _fCap, _fCap, _r, _rtl);
    }

    // One field's group on _row ("·" first when the row has tokens): true when it applies to
    // this screen and has a value. The set is the set on screen (REST names the next set in
    // its caption, D57); the heart rate is for a set, a rest and a hold, not GO; the exercise
    // is named by the transition's caption; the previous set is for GO and the set. The time
    // and the sync dot are the status row's, the zone goes beside the heart rate.
    private function addField(f as Number, screen as Number, now as Number) as Boolean {
        var s = _s;
        var t = s.txt;
        var row = _row;
        var col = Ui.INK2;
        var hold = s.phase == Proto.PH_WORKING;
        if (f == Ui.F_SET) {
            var set = setTok();
            var on = screen == S_WORKING || (screen == S_GO && (!s.autoPace || s.setCount > 1))
                || (screen == S_AUTO && hold && s.setCount > 1);
            if (!on || set.length() == 0) {
                return false;
            }
            sep(row);
            row.put(set, Ui.T_TXT, col);
        } else if (f == Ui.F_HR) {
            var bpm = s.heartRate(now);
            if (screen == S_GO || bpm <= 0) {
                return false;
            }
            sep(row);
            row.put("", Ui.T_HEART, col).put(bpm.toString(), Ui.T_NUM, col);
            var z = Ui.fieldOn(Ui.F_ZONE) ? s.hrZone(bpm) : 0;
            if (z > 0) {
                row.put("Z" + z.toString(), Ui.T_UNIT, Ui.INK3);
            }
        } else if (f == Ui.F_EX) {
            if (screen == S_TRANS || s.exCount <= 1 || s.exNo <= 0) {
                return false;
            }
            sep(row);
            row.put(t.exerciseLabel + " " + fraction(s.exNo, s.exCount), Ui.T_TXT, col);
        } else if (f == Ui.F_ELAPSED) {
            sep(row);
            row.put("", Ui.T_WATCH, col).put(Ui.clock(s.workoutSecs(now)), Ui.T_NUM, col);
        } else if (f == Ui.F_KCAL) {
            var kc = _kcalNow > 0 ? _kcalNow : readKcal();
            if (kc <= 0) {
                return false;
            }
            sep(row);
            row.put(kc.toString(), Ui.T_NUM, col).put(t.kcal, Ui.T_UNIT, col);
        } else if (f == Ui.F_PREV) {
            if ((screen != S_GO && screen != S_WORKING) || s.prevReps <= 0) {
                return false;
            }
            sep(row);
            row.put(t.prevLabel, Ui.T_TXT, col);
            if (s.prevLoad.length() > 0) {
                addLoad(row, s.prevLoad, col, col);
                row.put("", Ui.T_TIMES, Ui.INK3).put(s.prevReps.toString(), Ui.T_NUM, col);
            } else {
                row.put(s.prevReps.toString(), Ui.T_NUM, col).put(t.repsUnit, Ui.T_UNIT, col);
            }
        } else {
            return false;
        }
        return true;
    }

    private function sep(row as Row) as Void {
        if (row.n > 0) {
            row.put("·", Ui.T_TXT, Ui.INK2);
        }
    }

    // ---- Load tokens (spec §2.7): [prefix] weight [unit] × reps [unit] ---------------------

    private function isDigit(c as Char) as Boolean {
        var n = c.toNumber();
        return n >= 48 && n <= 57;
    }

    // A load or a target as the phone writes it ("80 ק״ג", "22.5 kg/hand", "תוספת 5 ק״ג",
    // "+5 kg", "80 kg × 8", "45 sec"): each number run a number token, the words between them
    // unit tokens, " × " the drawn ×.
    private function addTarget(row as Row, text as String, numCol as Number, unitCol as Number) as Void {
        var at = text.find(" × ");
        if (at == null) {
            addLoad(row, text, numCol, unitCol);
            return;
        }
        var a = text.substring(0, at);
        var b = text.substring(at + 3, text.length());
        addLoad(row, a != null ? a : "", numCol, unitCol);
        row.put("", Ui.T_TIMES, Ui.INK3);
        addLoad(row, b != null ? b : "", numCol, unitCol);
    }

    private function addLoad(row as Row, text as String, numCol as Number, unitCol as Number) as Void {
        var chars = text.toCharArray();
        var n = chars.size();
        var i = 0;
        var start = 0;
        while (i < n) {
            var c = chars[i].toNumber();
            var sign = (c == 43 || c == 45 || c == 8722) && i + 1 < n && isDigit(chars[i + 1])
                && (i == 0 || chars[i - 1] == ' ');
            if (isDigit(chars[i]) || sign) {
                addWords(row, text, chars, start, i, unitCol);
                var j = i + 1;
                while (j < n && (isDigit(chars[j]) || ((chars[j] == '.' || chars[j] == ',') && j + 1 < n && isDigit(chars[j + 1])))) {
                    j += 1;
                }
                var num = text.substring(sign ? i + 1 : i, j);
                var lead = "";
                if (sign) {
                    lead = c == 43 ? "+" : "-"; // U+2212 is "-" in the number fonts
                }
                row.put(lead + (num != null ? num : ""), Ui.T_NUM, numCol);
                i = j;
                start = j;
            } else {
                i += 1;
            }
        }
        addWords(row, text, chars, start, n, unitCol);
    }

    private function addWords(row as Row, text as String, chars as Array<Char>, from as Number, to as Number,
            color as Number) as Void {
        var a = from;
        var b = to;
        while (a < b && chars[a] == ' ') {
            a += 1;
        }
        while (b > a && chars[b - 1] == ' ') {
            b -= 1;
        }
        if (b > a) {
            var w = text.substring(a, b);
            if (w != null) {
                row.put(w, Ui.T_UNIT, color);
            }
        }
    }

    // weight × reps (reps and their unit without a weight).
    private function addReps(row as Row, reps as Number, numCol as Number, unitCol as Number) as Void {
        addRepsText(row, reps.toString(), numCol, unitCol, numCol);
    }

    // ... with the reps as text in their own colour: "8", or a counted set's "5/8" (D71).
    private function addRepsText(row as Row, reps as String, numCol as Number, unitCol as Number,
            repsCol as Number) as Void {
        var s = _s;
        if (s.load.length() > 0) {
            addLoad(row, s.load, numCol, unitCol);
            row.put("", Ui.T_TIMES, Ui.INK3);
            row.put(reps, Ui.T_NUM, repsCol);
        } else {
            row.put(reps, Ui.T_NUM, repsCol).put(s.txt.repsUnit, Ui.T_UNIT, unitCol);
        }
    }

    // The set START starts next: the GO hero, the REST next load, the transition detail.
    private function addNext(row as Row, numCol as Number, unitCol as Number) as Void {
        var s = _s;
        var g = s.goReps();
        if (g != null) {
            addReps(row, g, numCol, unitCol);
        } else {
            addTarget(row, s.phase == Proto.PH_READY ? s.target : s.nextTarget(), numCol, unitCol);
        }
    }

    // ---- IDLE: connecting, no phone, no workout --------------------------------------------

    private function drawIdle(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        wordmark(dc);
        // The status at 0.52 (while connecting, with the waiting dots on its end side) and the
        // hint: TINY on one line at 0.685, else on two at 0.635 / 0.735, a line apart, with a
        // clear gap above the action line; XTINY only when TINY does not fit on two lines.
        if (s.linkLost(now)) {
            Ui.textRow(dc, y(0.52), _r, t.noPhone, _fBody, Ui.DANGER, _rtl, false);
            Ui.lines(dc, y(0.685), y(0.635), y(0.735), _r, t.noPhoneHint, _fTiny, _fCap, Ui.INK3, _rtl);
        } else if (!s.hasState) {
            var row = _row.reset();
            row.put(t.connecting, Ui.T_TXT, Ui.INK2).put("~", Ui.T_DOTS, Ui.INK2);
            Ui.flow(dc, y(0.52), row, _fVerb, _fVerb, _fVerb, _r, _rtl);
            if (s.waitedLong(now)) {
                Ui.lines(dc, y(0.685), y(0.635), y(0.735), _r, t.noPhoneHint, _fTiny, _fCap, Ui.INK3, _rtl);
            }
        } else {
            Ui.lines(dc, y(0.555), y(0.50), y(0.61), _r, t.idle, _fBody, _fBody, Ui.INK2, _rtl);
        }
        TennisDraw.idleNote(dc); // a stored match the app could not load (amber, above the name)
    }

    private function wordmark(dc as Graphics.Dc) as Void {
        Ui.textRow(dc, y(0.33), _r, _s.txt.appName, _fLarge, Ui.INK, false, false);
        dc.setColor(Ui.GO, Graphics.COLOR_TRANSPARENT);
        var bw = _h * 12 / 100;
        var bh = Ui.maxN(3, _h / 150);
        dc.fillRoundedRectangle(_cx - bw / 2, y(0.405), bw, bh, 1);
    }

    // ---- The phone speaks another protocol version ----------------------------------------

    private function drawUpdate(dc as Graphics.Dc) as Void {
        var s = _s;
        Ui.textRow(dc, y(0.36), _r, s.txt.updateTitle, _fMedSmall, Ui.WARN, _rtl, false);
        var msg = s.proto == Proto.WATCH_OLD ? s.txt.updateWatch : s.txt.updatePhone;
        Ui.lines(dc, y(0.53), y(0.474), y(0.586), _r, msg, _fBody, _fBody, Ui.INK2, _rtl);
    }

    // ---- GO: the set is due now (also a v2 READY and a stretch before its first hold) ------

    private function drawGo(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var yt = y(0.165);
        if (!topBusy(dc, now, yt, "")) {
            var tr = _row.reset();
            var set = setTok();
            if (!s.oneTap && !s.autoPace) {
                // A v2 phone: no "now"; the exercise and the set.
                if (s.exCount > 0) {
                    tr.put(t.exerciseLabel + " " + fraction(s.exNo, s.exCount), Ui.T_TXT, Ui.INK2);
                }
                if (set.length() > 0) {
                    if (tr.n > 0) {
                        tr.put("·", Ui.T_TXT, Ui.INK2);
                    }
                    tr.put(set, Ui.T_TXT, Ui.INK2);
                }
                Ui.flow(dc, yt, tr, _fCap, _fCap, _fCap, _r, _rtl);
            } else {
                tr.put(t.nowLabel, Ui.T_TXT, Ui.GO);
                topFields(dc, yt, S_GO, now);
            }
        }
        Ui.lines(dc, y(0.31), y(0.254), y(0.366), _r, s.exName, _fMed, _fName2, Ui.INK, _rtl);
        var nameFont = Ui.linesFont;

        var row = _row.reset();
        if (s.autoPace) {
            row.put(s.secs.toString(), Ui.T_NUM, Ui.INK).put(t.secsUnit, Ui.T_UNIT, Ui.INK2);
        } else {
            addNext(row, Ui.INK, Ui.INK2);
            if (s.goEditable()) {
                row.put("", Ui.T_CHEV, editing() ? Ui.INK : Ui.INK2);
            }
        }
        Ui.flow(dc, y(0.53), row, _hN, _hU, _hU, _r, _rtl);

        var detail = s.memo;
        var color = Ui.INK2;
        if (detail.length() == 0 && s.phase == Proto.PH_REST) {
            var late = s.restShown(now);
            if (late > 0) {
                detail = Ui.fill(t.lateFmt, Ui.clock(late));
                color = Ui.INK3;
            }
        }
        Ui.textRow(dc, y(0.69), _r, detail, capFor(nameFont), color, _rtl, true);
    }

    // ---- WORKING: the set is running --------------------------------------------------------

    private function drawWorking(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var timed = s.timed;
        if (timed && s.secs > 0) {
            var f = s.elapsedMs(now).toFloat() / (s.secs * 1000).toFloat();
            Ui.ring(dc, f > 1.0 ? 1.0 : f, Ui.GO);
        } else if (timed) {
            Ui.ring(dc, 0.0, Ui.GO);
        }
        var yt = y(timed ? 0.175 : 0.165);
        if (!topBusy(dc, now, yt, "")) {
            _row.reset();
            topFields(dc, yt, S_WORKING, now);
        }
        var lines = Ui.lines(dc, y(0.31), y(0.254), y(0.366), _r, s.exName, _fMed, _fName2, Ui.INK, _rtl);
        Ui.textRow(dc, y(0.54), _r, Ui.clock(s.elapsed(now)), lines > 1 ? _fClock2 : _fClock, Ui.GO, false, false);

        var row = _row.reset();
        if (timed) {
            if (s.load.length() > 0) {
                addLoad(row, s.load, Ui.INK2, Ui.INK2);
                row.put("", Ui.T_TIMES, Ui.INK3);
                row.put(s.secs.toString(), Ui.T_NUM, Ui.INK2).put(t.secsUnit, Ui.T_UNIT, Ui.INK2);
            } else if (s.secs > 0) {
                row.put(Ui.fill(t.targetSecsFmt, s.secs.toString()), Ui.T_TXT, Ui.INK2);
            }
        } else {
            // A counted set (D71): the reps so far over the target, "80 kg × 5/8", once one counts;
            // the live number in the ink of a value, the rest of the row stays grey.
            var counted = s.repLive();
            if (counted > 0) {
                addRepsText(row, s.reps > 0 ? counted.toString() + "/" + s.reps.toString() : counted.toString(),
                    Ui.INK2, Ui.INK2, Ui.INK);
            } else if (s.reps > 0) {
                addReps(row, s.reps, Ui.INK2, Ui.INK2);
            } else {
                addLoad(row, s.load, Ui.INK2, Ui.INK2);
            }
        }
        Ui.flow(dc, y(0.725), row, _fBody, _fBody, _fBody, _r, _rtl);
    }

    // ---- REST: the count, the set just logged, the next set ---------------------------------

    private function drawRest(dc as Graphics.Dc, now as Number, degraded as Boolean) as Void {
        var s = _s;
        var t = s.txt;
        var over = !degraded && s.overtime(now); // a v2 phone's overtime (v3 shows GO)
        Ui.ring(dc, degraded || over ? 0.0 : s.restFrac(now), Ui.SKY);
        var yt = y(0.175);
        if (!topBusy(dc, now, yt, "")) {
            var tr = _row.reset();
            if (over) {
                tr.put(t.overtime, Ui.T_TXT, Ui.WARN);
            } else {
                tr.put(t.restLabel, Ui.T_TXT, Ui.SKY);
            }
            topFields(dc, yt, degraded ? S_DEGRADED : S_REST, now);
        }

        // The count: amber for the last 10 s; "- -" until the phone sends it. The owner's rest
        // display (D57) may count up and add the total; the colour stays on the time left.
        var left = s.restShown(now);
        if (degraded || left < 0) {
            Ui.bars(dc, y(0.335), Ui.inkH(dc, Graphics.FONT_NUMBER_HOT), Ui.INK3);
        } else {
            var color = over || left <= 10 ? Ui.WARN : Ui.INK;
            restCount(dc, y(0.335), left, over, _fCount, color);
        }

        loggedRow(dc, y(0.475), degraded);

        var row = _row.reset();
        if (degraded) {
            row.put(t.nextSet, Ui.T_TXT, Ui.INK3);
        } else {
            row.put(t.nextLabel, Ui.T_TXT, Ui.INK3);
            var set = setTok();
            if (set.length() > 0) {
                row.put("·", Ui.T_TXT, Ui.INK3).put(set, Ui.T_TXT, Ui.INK3);
            }
        }
        Ui.flow(dc, y(0.575), row, _fCap, _fCap, _fCap, _r, _rtl);

        row = _row.reset();
        if (degraded) {
            row.put("", Ui.T_DOTS, Ui.INK3);
        } else {
            addNext(row, Ui.INK, Ui.INK);
        }
        Ui.flow(dc, y(0.67), row, _fBody, _fBody, _fBody, _r, _rtl);
    }

    // "סט 2 · חזרות 8" with the chevrons on the end side ("PR ·" first); a timed set "סט 1 · 45 שניות".
    private function loggedRow(dc as Graphics.Dc, yy as Number, degraded as Boolean) as Void {
        var s = _s;
        var t = s.txt;
        var edit = editing();
        var col = edit ? Ui.INK : Ui.INK3;
        var row = _row.reset();
        if (s.isPr && !degraded) {
            row.put(t.prLabel, Ui.T_TXT, Ui.GO).put("·", Ui.T_TXT, Ui.INK3);
        }
        var setFrom = row.n;
        if (s.loggedNo > 0) {
            row.put(t.setLabel + " " + s.loggedNo.toString(), Ui.T_TXT, Ui.INK3).put("·", Ui.T_TXT, Ui.INK3);
        }
        var setTo = row.n;
        if (s.timed) {
            if (s.secs > 0) {
                row.put(s.secs.toString(), Ui.T_NUM, Ui.INK3).put(t.secsUnit, Ui.T_UNIT, Ui.INK3);
            }
        } else if (s.repsEditable()) {
            row.put(t.repsLabel, Ui.T_TXT, col).put(s.reps.toString(), Ui.T_NUM, col);
            row.put("", Ui.T_CHEV, edit ? Ui.INK : Ui.INK2);
        }
        if (row.n == setTo && setTo > setFrom) {
            row.cutAt(setTo - 1); // no value: no trailing "·"
        }
        var xt = Graphics.FONT_XTINY;
        if (setFrom > 0 && setTo > setFrom && row.n > setTo && !Ui.rowFits(dc, yy, row, xt, xt, xt, _r)) {
            // A PR row that does not fit: "סט 2 ·" goes first.
            for (var i = setTo; i < row.n; i++) {
                row.txt[i - 2] = row.txt[i];
                row.kind[i - 2] = row.kind[i];
                row.col[i - 2] = row.col[i];
            }
            row.cutAt(row.n - 2);
        }
        Ui.flow(dc, yy, row, _fCap, _fCap, _fCap, _r, _rtl);
    }

    // ---- A rest before the next exercise: its name is what matters -------------------------

    private function drawTrans(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        Ui.ring(dc, s.restFrac(now), Ui.SKY);
        var yt = y(0.175);
        var repsToast = "";
        if (editing() && _now - _editAt < REPS_TOAST_MS && s.repsEditable()) {
            repsToast = t.repsLabel + " " + s.reps.toString();
        }
        if (!topBusy(dc, now, yt, repsToast)) {
            var tr = _row.reset();
            tr.put(t.restLabel, Ui.T_TXT, Ui.SKY);
            topFields(dc, yt, S_TRANS, now);
        }
        var left = s.restShown(now);
        var over = s.overtime(now);
        var color = over || left <= 10 ? Ui.WARN : Ui.INK;
        restCount(dc, y(0.30), left < 0 ? 0 : left, over, _fCountT, color);

        // The name is what matters here: the caption and the detail are never larger than it.
        Ui.lines(dc, y(0.56), y(0.504), y(0.616), _r, s.exName, _fMed, _fName2, Ui.INK, _rtl);
        var cap = capFor(Ui.linesFont);

        var row = _row.reset();
        row.put(t.nextLabel, Ui.T_TXT, Ui.INK3);
        if (s.exCount > 0) {
            row.put("·", Ui.T_TXT, Ui.INK3).put(t.exerciseLabel + " " + fraction(s.exNo, s.exCount), Ui.T_TXT, Ui.INK3);
        }
        Ui.flow(dc, y(0.42), row, cap, cap, cap, _r, _rtl);

        if (s.memo.length() > 0) {
            Ui.textRow(dc, y(0.725), _r, s.memo, cap, Ui.INK2, _rtl, true);
        } else {
            row = _row.reset();
            addNext(row, Ui.INK2, Ui.INK2);
            Ui.flow(dc, y(0.725), row, cap, cap, cap, _r, _rtl);
        }
    }

    // The rest's count (requests §9, D57): the time left as today, or the time since the rest
    // began when the owner counts up; with "/ 2:00" after it when the owner shows the total.
    // Past the end both read "+0:26", without the total.
    private function restCount(dc as Graphics.Dc, yy as Number, left as Number, over as Boolean,
            fonts as Array<Graphics.FontDefinition>, color as Number) as Void {
        var s = _s;
        var total = s.restTotal();
        var shown = left;
        if (!over && (s.restMode & Proto.RD_UP) != 0) {
            shown = total - left;
            if (shown < 0) {
                shown = 0;
            }
        }
        var tail = "";
        if (!over && (s.restMode & Proto.RD_TOTAL) != 0 && total > 1) {
            tail = Ui.clock(total);
        }
        Ui.countRow(dc, yy, _r, (over ? "+" : "") + Ui.clock(shown), tail, fonts, Graphics.FONT_SMALL, color, Ui.INK3);
    }

    // The caption ladder under a name drawn in `nameFont`: XTINY alone when the name is XTINY.
    private function capFor(nameFont as Graphics.FontDefinition) as Array<Graphics.FontDefinition> {
        return nameFont == Graphics.FONT_XTINY ? _fX : _fCap;
    }

    // ---- DONE: the result, and how to save it ----------------------------------------------

    private function drawDone(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        topBusy(dc, now, y(0.165), "");
        var w = _h / 10;
        Ui.checkIcon(dc, _cx - w / 2, y(0.265), w, Ui.GO);
        Ui.textRow(dc, y(0.38), _r, t.doneTitle, _fMedSmall, Ui.INK, _rtl, false);

        // Tiles in reading order: sets on the right in Hebrew, then time; average HR, then kcal.
        var first = _rtl ? 0.68 : 0.32;
        var second = _rtl ? 0.32 : 0.68;
        var sets = s.setsTotal > 0 ? fraction(s.setsDone, s.setsTotal) : s.setsDone.toString();
        tile(dc, first, 0.49, sets, s.autoPace ? t.holdsLabel : t.setsLabel, false);
        tile(dc, second, 0.49, Ui.clock(s.workoutSecs(now)), t.timeLabel, false);
        var hr = _avgHr;
        var kc = _kcal;
        if (hr > 0 && kc > 0) {
            tile(dc, first, 0.66, hr.toString(), t.avgHr, true);
            tile(dc, second, 0.66, kc.toString(), t.kcal, false);
        } else if (hr > 0) {
            tile(dc, 0.5, 0.66, hr.toString(), t.avgHr, true);
        } else if (kc > 0) {
            tile(dc, 0.5, 0.66, kc.toString(), t.kcal, false);
        }
    }

    // A number (SMALL, INK; a heart before an average HR) over its caption (XTINY, INK3: smaller
    // than the number, so the four lines of two tile rows read as two rows, not one stack).
    private function tile(dc as Graphics.Dc, xf as Float, yf as Float, value as String, caption as String,
            heart as Boolean) as Void {
        var x = (_h * xf).toNumber();
        var yv = y(yf);
        var f = Graphics.FONT_SMALL;
        var vw = dc.getTextWidthInPixels(value, f);
        var hw = heart ? dc.getFontHeight(Graphics.FONT_TINY) * 2 / 5 : 0;
        var gp = heart ? _h / 60 : 0;
        var x0 = x - (hw + gp + vw) / 2;
        var xv = x0;
        var xh = x0 + vw + gp;
        if (!_rtl) {
            xh = x0;
            xv = x0 + hw + gp;
        }
        if (heart) {
            Ui.heart(dc, xh + hw / 2, yv, hw / 2, Ui.INK2);
        }
        dc.setColor(Ui.INK, Graphics.COLOR_TRANSPARENT);
        dc.drawText(xv, yv, f, value, Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER);
        var yc = y(yf + 0.075);
        var cf = Graphics.FONT_XTINY;
        dc.setColor(Ui.INK3, Graphics.COLOR_TRANSPARENT);
        dc.drawText(x, yc, cf, caption, Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER);
    }

    // ---- Stretch on auto pace: a hold, or the countdown before one -------------------------

    private function drawAuto(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var hold = s.phase == Proto.PH_WORKING;
        var left = s.autoLeft(now);
        var ringColor = hold ? Ui.GO : Ui.SKY;
        if (s.paused) {
            ringColor = Ui.INK3;
        }
        Ui.ring(dc, s.autoFrac(now), ringColor);

        var yt = y(0.175);
        if (!topBusy(dc, now, yt, "")) {
            var tr = _row.reset();
            if (s.paused) {
                tr.put(t.paused, Ui.T_TXT, Ui.SKY);
            } else if (!hold) {
                tr.put(s.switching ? t.switchSide : t.prepare, Ui.T_TXT, Ui.SKY);
            } else {
                var side = s.sideWord(s.side);
                if (side.length() > 0) {
                    tr.put(side, Ui.T_TXT, Ui.INK2);
                }
            }
            topFields(dc, yt, S_AUTO, now);
            if (tr.n == 0 && s.exCount > 0) {
                // Nothing else to say: which item of the session this is.
                tr.put(t.exerciseLabel + " " + fraction(s.exNo, s.exCount), Ui.T_TXT, Ui.INK2);
                Ui.flow(dc, yt, tr, _fCap, _fCap, _fCap, _r, _rtl);
            }
        }

        var color = Ui.INK;
        if (s.paused) {
            color = Ui.INK3;
        } else if (!hold && left <= 5) {
            color = Ui.WARN;
        }
        // 0.325: a two-line name (0.474 / 0.586) keeps a clear gap below the digits.
        Ui.textRow(dc, y(0.325), _r, Ui.clock(left), _fCount, color, false, false);
        Ui.lines(dc, y(0.53), y(0.474), y(0.586), _r, s.exName, _fMed, _fName2, Ui.INK, _rtl);

        var row = _row.reset();
        if (hold) {
            if (s.nextText.length() == 0) {
                row.put(t.lastHold, Ui.T_TXT, Ui.INK2);
            } else if (s.switching) {
                row.put(t.switchSide, Ui.T_TXT, Ui.INK2);
                var ns = s.sideWord(s.nextSide);
                if (ns.length() > 0) {
                    row.put("·", Ui.T_TXT, Ui.INK2).put(ns, Ui.T_TXT, Ui.INK2);
                }
            } else {
                // "Next · <name>": the name may be cut, with the dots on its end side.
                var head = t.nextLabel + " · ";
                Ui.textRow(dc, y(0.69), _r, head + s.nextName(), _fCap, Ui.INK2, _rtl, true);
                return;
            }
        } else {
            var side = s.sideWord(s.side);
            if (side.length() > 0) {
                row.put(side, Ui.T_TXT, Ui.INK2);
            }
            if (s.nextHold > 0) {
                if (row.n > 0) {
                    row.put("·", Ui.T_TXT, Ui.INK2);
                }
                row.put(s.nextHold.toString(), Ui.T_NUM, Ui.INK2).put(t.secsUnit, Ui.T_UNIT, Ui.INK2);
            }
        }
        Ui.flow(dc, y(0.69), row, _fCap, _fCap, _fCap, _r, _rtl);
    }

    // ---- The drawn menu (spec §4) -----------------------------------------------------------

    private function label(id as Number) as String {
        var s = _s;
        var t = s.txt;
        if (id == MenuModel.I_BACK) {
            return s.isActive() && s.phase != Proto.PH_DONE ? t.backToWorkout : t.back;
        }
        if (id == MenuModel.I_KEYS) {
            return t.keys;
        }
        if (id == MenuModel.I_UNDO) {
            return t.undoLast;
        }
        if (id == MenuModel.I_UNDO_HOLD) {
            return t.undoLastHold;
        }
        if (id == MenuModel.I_ALREADY_DONE) {
            return Ui.fillSetNo(t.alreadyDoneFmt, Modal.setNo);
        }
        if (id == MenuModel.I_CANCEL_SET) {
            return Ui.fillSetNo(t.cancelSetFmt, Modal.setNo);
        }
        if (id == MenuModel.I_END_REST) {
            return t.endRest;
        }
        if (id == MenuModel.I_PAUSE) {
            return t.pause;
        }
        if (id == MenuModel.I_RESUME) {
            return t.resume;
        }
        if (id == MenuModel.I_END) {
            return t.endWorkout;
        }
        if (id == MenuModel.I_FINISH) {
            return t.finishSave;
        }
        if (id == MenuModel.I_TENNIS) {
            return t.tennis;
        }
        if (id == MenuModel.I_DROP_SAVED) {
            return t.dropSaved;
        }
        return t.exitApp;
    }

    // The line above the menu and the confirm: where the workout is (mono: all INK3).
    private function context(dc as Graphics.Dc, screen as Number, now as Number, mono as Boolean) as Void {
        var s = _s;
        var t = s.txt;
        var row = _row.reset();
        var c2 = mono ? Ui.INK3 : Ui.INK2;
        if (screen == S_IDLE || screen == S_UPDATE) {
            row.put(t.appName, Ui.T_TXT, Ui.INK3);
        } else if (screen == S_DONE) {
            row.put(t.doneTitle, Ui.T_TXT, Ui.INK3);
        } else if (screen == S_AUTO) {
            var side = s.sideWord(s.side);
            if (side.length() > 0) {
                row.put(side, Ui.T_TXT, c2).put("·", Ui.T_TXT, c2);
            }
            row.put(Ui.clock(s.autoLeft(now)), Ui.T_NUM, c2);
        } else if (screen == S_WORKING) {
            var set = setTok();
            if (set.length() > 0) {
                row.put(set, Ui.T_TXT, c2).put("·", Ui.T_TXT, c2);
            }
            row.put(Ui.clock(s.elapsed(now)), Ui.T_NUM, mono ? Ui.INK3 : Ui.GO);
        } else if (screen == S_GO) {
            row.put(t.nowLabel, Ui.T_TXT, mono ? Ui.INK3 : Ui.GO);
            var set = setTok();
            if (set.length() > 0) {
                row.put("·", Ui.T_TXT, c2).put(set, Ui.T_TXT, c2);
            }
        } else {
            row.put(t.restLabel, Ui.T_TXT, mono ? Ui.INK3 : Ui.SKY);
            var left = s.restShown(now);
            if (left >= 0) {
                row.put("·", Ui.T_TXT, c2).put(Ui.clock(left), Ui.T_NUM, c2);
            }
        }
        Ui.flow(dc, y(0.165), row, _fCap, _fCap, _fCap, _r, _rtl);
    }

    // Slot k of the menu's window of m rows (at most MenuModel.VISIBLE): centred at 0.495,
    // 0.12 D apart, so the pill keeps a clear gap to the rows beside it on every size.
    private function menuY(k as Number, m as Number) as Number {
        return (_h * (0.495 + (k.toFloat() - (m - 1).toFloat() / 2.0) * 0.12)).toNumber();
    }

    private function drawMenu(dc as Graphics.Dc, screen as Number, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var ids = Modal.ids;
        var n = ids.size();
        var sel = Modal.sel < n ? Modal.sel : 0;
        var selId = n > 0 ? ids[sel] : MenuModel.I_BACK;
        if (s.isActive() && (selId == MenuModel.I_EXIT_ON || selId == MenuModel.I_EXIT_REC)) {
            Ui.textRow(dc, y(0.165), _r, t.exitNote, _fCap, Ui.INK3, _rtl, true); // what Exit leaves running
        } else {
            context(dc, screen, now, false);
        }

        // A window of at most four rows that follows the highlight (MenuModel.first).
        var m = n < MenuModel.VISIBLE ? n : MenuModel.VISIBLE;
        var top = MenuModel.first(sel, n);
        // One size for every row: SMALL, or TINY when any label does not fit in SMALL on a
        // slot the window can show it in.
        var f = Graphics.FONT_SMALL;
        for (var i = 0; i < n && f == Graphics.FONT_SMALL; i++) {
            var w = dc.getTextWidthInPixels(label(ids[i]), f);
            for (var j = 0; j < n; j++) {
                var k = i - MenuModel.first(j, n);
                if (k >= 0 && k < m && w > Ui.cw(dc, f, menuY(k, m), _r)) {
                    f = Graphics.FONT_TINY;
                    break;
                }
            }
        }
        var pad = _h / 50;
        var pillH = Ui.inkH(dc, f) + 2 * pad;
        var just = Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER;
        for (var k = 0; k < m; k++) {
            var i = top + k;
            var yi = menuY(k, m);
            var text = label(ids[i]);
            var danger = MenuModel.role(ids[i]) == MenuModel.R_DANGER;
            if (i == sel) {
                var w = dc.getTextWidthInPixels(text, f) + 2 * _h / 30;
                var maxW = Ui.cw(dc, f, yi, _r) + 12;
                Ui.pill(dc, yi, w < maxW ? w : maxW, pillH);
            }
            dc.setColor(danger ? Ui.DANGER : (i == sel ? Ui.INK : Ui.INK2), Graphics.COLOR_TRANSPARENT);
            dc.drawText(_cx, yi, f, text, just);
        }
        // More rows than the window shows: the scroll mark by UP and DOWN.
        if (m < n) {
            Ui.scrollArc(dc, top, m, n);
        }

        // The bottom line: what START does now.
        var role = MenuModel.role(selId);
        if (role == MenuModel.R_DANGER) {
            Ui.action(dc, Ui.IC_NONE, label(selId), Ui.DANGER, _r, _rtl);
        } else if (role == MenuModel.R_GO) {
            Ui.action(dc, Ui.IC_CHECK, label(selId), Ui.GO, _r, _rtl);
        } else if (selId == MenuModel.I_TENNIS) {
            Ui.action(dc, Ui.IC_PLAY, label(selId), Ui.GO, _r, _rtl);
        } else if (selId == MenuModel.I_EXIT || selId == MenuModel.I_EXIT_ON || selId == MenuModel.I_EXIT_REC) {
            Ui.action(dc, Ui.IC_NONE, t.exitAct, Ui.INK2, _r, _rtl);
        } else {
            Ui.action(dc, Ui.IC_PLAY, label(selId), Ui.INK2, _r, _rtl);
        }
    }

    // ---- The drawn confirm (spec §5) -------------------------------------------------------

    private function drawConfirm(dc as Graphics.Dc, screen as Number, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        context(dc, screen, now, true);
        var end = Modal.kind == Modal.CF_END;
        var drop = Modal.kind == Modal.CF_DROP;
        var title = end ? t.confirmEnd : (drop ? t.cfDropSaved : t.confirmExit);
        confirmTitle(dc, title);
        var sub = end ? (s.recording() ? t.confirmEndRec : "") : (drop ? "" : t.confirmExitSub);
        Ui.textRow(dc, y(0.585), _r, sub, _fCap, Ui.INK2, _rtl, false);

        // "Cancel" beside BACK, right-aligned on the verb radius.
        var p = Ui.at(dc, Ui.K_BACK, _cy - 64 * _h / 454);
        dc.setColor(Ui.INK3, Graphics.COLOR_TRANSPARENT);
        dc.drawText(p[0], p[1], Graphics.FONT_TINY, t.cancel, Graphics.TEXT_JUSTIFY_RIGHT | Graphics.TEXT_JUSTIFY_VCENTER);
        Ui.keyArc(dc, Ui.K_BACK, Ui.INK3);

        if (end) {
            Ui.action(dc, Ui.IC_CHECK, t.finishSave, Ui.GO, _r, _rtl);
        } else if (drop) {
            Ui.action(dc, Ui.IC_NONE, t.deleteAct, Ui.DANGER, _r, _rtl);
        } else {
            Ui.action(dc, Ui.IC_NONE, t.exitAct, Ui.INK, _r, _rtl);
        }
    }

    // The title with its "?" as a token on the end side: one line at 0.42 in MEDIUM, else two
    // lines (0.364, 0.476) in MEDIUM, then SMALL.
    private function confirmTitle(dc as Graphics.Dc, title as String) as Void {
        var row = _row;
        var fm = Graphics.FONT_MEDIUM;
        var y1 = y(0.42);
        row.reset().put(title, Ui.T_TXT, Ui.INK).put("?", Ui.T_MARK, Ui.INK);
        if (Ui.rowFits(dc, y1, row, fm, fm, fm, _r)) {
            Ui.flow(dc, y1, row, _fMed, _fMed, _fMed, _r, _rtl);
            return;
        }
        var yA = y(0.364);
        var yB = y(0.476);
        var fonts = [Graphics.FONT_MEDIUM, Graphics.FONT_SMALL] as Array<Graphics.FontDefinition>;
        for (var i = 0; i < fonts.size(); i++) {
            var f = fonts[i];
            var qw = dc.getTextWidthInPixels("?", f) + Ui.maxN(2, _h / 150);
            var cut = Ui.breakAt(dc, title, f, Ui.cw(dc, f, yA, _r), Ui.cw(dc, f, yB, _r) - qw, i == fonts.size() - 1);
            if (cut > 0) {
                var a = title.substring(0, cut);
                var b = title.substring(cut + 1, title.length());
                if (a != null && b != null) {
                    dc.setColor(Ui.INK, Graphics.COLOR_TRANSPARENT);
                    dc.drawText(_cx, yA, f, a, Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER);
                    row.reset().put(b, Ui.T_TXT, Ui.INK).put("?", Ui.T_MARK, Ui.INK);
                    var one = [f] as Array<Graphics.FontDefinition>;
                    Ui.flow(dc, yB, row, one, one, one, _r, _rtl);
                    return;
                }
            }
        }
        Ui.flow(dc, y1, row, _fTwo, _fTwo, _fTwo, _r, _rtl);
    }

    // ---- The key map (spec §6) ---------------------------------------------------------------

    // modal: opened from the menu (any key closes it, START's line is "Back"); else the first-run
    // map over a workout screen (a press closes it and acts, so START's line is the screen's).
    // Each key has a short label beside it: a verb (SMALL, then TINY, then XTINY), right-aligned
    // at the rim by START and BACK, left-aligned at the rim by UP and DOWN; UP has a note over
    // it ("hold: menu", the menu sign's key; holding BACK does the same, said once). Each label takes its own band: START 0.265 / 0.345, UP 0.415 /
    // 0.505, BACK 0.64, DOWN 0.73 (beside its key), so no two touch on any size.
    private function drawKeys(dc as Graphics.Dc, screen as Number, modal as Boolean) as Void {
        var s = _s;
        var t = s.txt;
        var top = t.keysNote;
        if (modal) {
            top = screen == S_IDLE || screen == S_UPDATE ? t.keysIdle : t.keys;
        }
        Ui.textRow(dc, y(0.165), _r, top, _fCap, Ui.INK2, _rtl, false);

        var auto = s.isActive() && s.autoPace;
        var v2 = s.isActive() && !s.oneTap && !s.autoPace;
        var startVerb = t.keyStartDone;
        var startCol = Ui.GO;
        if (auto) {
            startVerb = t.keyPauseResume;
            startCol = Ui.INK;
        } else if (v2) {
            startVerb = t.keyStartEnd;
        }
        var maxW = _h * 62 / 100;
        var vf = Graphics.FONT_SMALL;
        var nf = Graphics.FONT_TINY;
        // START: its verb (a tap does nothing, D53, so there is no "or tap" under it).
        var yv = y(0.265);
        var yn = y(0.345);
        var ax = rimX(dc, yv, vf, yn, nf, true);
        keyLabel(dc, ax, yv, true, 0, startVerb, startCol, maxW, _fVerb);
        // UP: "hold: menu" (a v2 phone: "in rest") over its verb.
        yv = y(0.505);
        yn = y(0.415);
        ax = rimX(dc, yv, vf, yn, nf, false);
        keyLabel(dc, ax, yn, false, 0, v2 ? t.keyInRest : t.keyHoldMenu, Ui.INK3, maxW, _fCap);
        if (auto) {
            keyLabel(dc, ax, yv, false, 0, t.keyMore10, Ui.INK, maxW, _fVerb);
        } else {
            keyLabel(dc, ax, yv, false, 1, t.keyReps, Ui.INK, maxW, _fVerb);
        }
        // BACK: the same as START in manual pace; undo on a v2 phone and in auto pace.
        yv = y(0.64);
        ax = rimX(dc, yv, vf, yv, vf, true);
        if (auto || v2) {
            keyLabel(dc, ax, yv, true, 3, t.undoLabel, Ui.INK, maxW, _fVerb);
            Ui.keyArc(dc, Ui.K_BACK, Ui.INK);
        } else {
            keyLabel(dc, ax, yv, true, 0, t.keyStartDone, Ui.GO, maxW, _fVerb);
            Ui.keyArc(dc, Ui.K_BACK, Ui.GO);
        }
        // DOWN.
        yv = y(0.73);
        ax = rimX(dc, yv, vf, yv, vf, false);
        if (auto) {
            keyLabel(dc, ax, yv, false, 4, t.keySkip, Ui.INK, maxW, _fVerb);
        } else {
            keyLabel(dc, ax, yv, false, 2, t.keyReps, Ui.INK, maxW, _fVerb);
        }
        Ui.keyArc(dc, Ui.K_UP, Ui.INK);
        Ui.keyArc(dc, Ui.K_DOWN, Ui.INK);

        if (modal) {
            Ui.action(dc, Ui.IC_NONE, t.back, Ui.INK2, _r, _rtl);
        } else if (_aText.length() > 0) {
            Ui.action(dc, _aIcon, _aText, _aCol, _r, _rtl);
        }
    }

    // The x a block of two rows (at ya in fa, at yb in fb) is aligned to: the inner of the two
    // rim edges, on the right (right) or the left side.
    private function rimX(dc as Graphics.Dc, ya as Number, fa as Graphics.FontDefinition, yb as Number,
            fb as Graphics.FontDefinition, right as Boolean) as Number {
        var a = Ui.span(dc, fa, ya, _r);
        var b = Ui.span(dc, fb, yb, _r);
        if (right) {
            return a[1] < b[1] ? a[1] : b[1];
        }
        return a[0] > b[0] ? a[0] : b[0];
    }

    // A label beside its key: anchored at ax by its right edge (right) or its left edge, with a
    // glyph on the key's side (1 ▲, 2 ▼, 3 ↶, 4 ▶|), in the first of `fonts` that keeps it
    // within maxW; never cut.
    private function keyLabel(dc as Graphics.Dc, ax as Number, yv as Number, right as Boolean, glyph as Number,
            text as String, color as Number, maxW as Number, fonts as Array<Graphics.FontDefinition>) as Void {
        var gw = glyph > 0 ? Ui.glyphG(dc) : 0;
        var gp = glyph > 0 ? _h / 60 : 0;
        var f = fonts[fonts.size() - 1];
        for (var i = 0; i < fonts.size(); i++) {
            if (gw + gp + dc.getTextWidthInPixels(text, fonts[i]) <= maxW) {
                f = fonts[i];
                break;
            }
        }
        var tw = dc.getTextWidthInPixels(text, f);
        var total = gw + gp + tw;
        var x0 = right ? ax - total : ax;
        var xt = right ? x0 : x0 + gw + gp;
        var xg = right ? x0 + tw + gp + gw / 2 : x0 + gw / 2;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.drawText(xt, yv, f, text, Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER);
        if (glyph == 1 || glyph == 2) {
            dc.setPenWidth(Ui.maxN(3, _h / 100));
            Ui.chevron(dc, xg, yv, gw / 2, gw / 3, glyph == 1);
            dc.setPenWidth(1);
        } else if (glyph == 3) {
            Ui.undoAt(dc, xg, yv, color);
        } else if (glyph == 4) {
            Ui.skipAt(dc, xg, yv, color);
        }
    }
}

// Stand-ins the screenshot gallery sets for what the simulator cannot give (Gallery.mc): DONE's
// average heart rate and kcal. Zero in the app.
module Shots {
    var avgHr as Number = 0;
    var kcal as Number = 0;
}
