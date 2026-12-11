import Toybox.Graphics;
import Toybox.Lang;
import Toybox.System;
import Toybox.WatchUi;

// The one screen of the app; what it draws depends on the phase and, from a v3 phone
// (`ot`), on the one-tap map's GO (V3-WORKOUT-UX §2.8). Positions are fractions of the
// screen height, so the 47 mm and 42 mm sizes work as well.
//
// Every screen shows what can be done from it (V3-WORKOUT-UX, owner directive 2): the
// menu sign beside UP (9 o'clock) and, during a workout, the START hint (an accent arc at
// 2 o'clock with what START does now). Text rows keep clear of both (Ui.setKeepOut).
class MainView extends WatchUi.View {
    private var _s as Session;

    // Font ladders, largest first: a line takes the first one that fits.
    private var _fTop as Array<Graphics.FontDefinition> =
        [Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fName as Array<Graphics.FontDefinition> =
        [Graphics.FONT_MEDIUM, Graphics.FONT_SMALL, Graphics.FONT_TINY] as Array<Graphics.FontDefinition>;
    // WORKING: the name on one line (MEDIUM or SMALL), else on two smaller lines,
    // which leave the set clock below and the top line above room to breathe.
    private var _fNameOne as Array<Graphics.FontDefinition> =
        [Graphics.FONT_MEDIUM, Graphics.FONT_SMALL] as Array<Graphics.FontDefinition>;
    private var _fNameTwo as Array<Graphics.FontDefinition> =
        [Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fSmall as Array<Graphics.FontDefinition> =
        [Graphics.FONT_SMALL, Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fTiny as Array<Graphics.FontDefinition> =
        [Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fXtiny as Array<Graphics.FontDefinition> =
        [Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    // READY's target: down to XTINY before a long load ("12.5 ק״ג לכל יד × 8") is cut.
    private var _fTarget as Array<Graphics.FontDefinition> =
        [Graphics.FONT_LARGE, Graphics.FONT_MEDIUM, Graphics.FONT_SMALL, Graphics.FONT_TINY,
            Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fTitle as Array<Graphics.FontDefinition> =
        [Graphics.FONT_LARGE, Graphics.FONT_MEDIUM] as Array<Graphics.FontDefinition>;
    private var _fSetClock as Array<Graphics.FontDefinition> =
        [Graphics.FONT_NUMBER_THAI_HOT, Graphics.FONT_NUMBER_HOT, Graphics.FONT_NUMBER_MEDIUM]
        as Array<Graphics.FontDefinition>;
    private var _fRestClock as Array<Graphics.FontDefinition> =
        [Graphics.FONT_NUMBER_HOT, Graphics.FONT_NUMBER_MEDIUM, Graphics.FONT_NUMBER_MILD]
        as Array<Graphics.FontDefinition>;

    // What onUpdate draws.
    const S_UPDATE = 0;
    const S_HINT = 1;
    const S_IDLE = 2;
    const S_LOGGED = 3;
    const S_REST = 4;     // v2
    const S_GO = 5;
    const S_REST_OT = 6;
    const S_WORKING = 7;
    const S_READY = 8;    // v2
    const S_DONE = 9;
    const S_AUTO = 10;    // stretch auto pace: a hold or the countdown before one

    // Per-frame geometry.
    private var _h as Number = 454;
    private var _cx as Number = 227;
    private var _cy as Number = 227;

    function initialize(s as Session) {
        View.initialize();
        _s = s;
    }

    function onShow() as Void {
        _s.viewVisible = true;
        _s.markDirty();
    }

    function onHide() as Void {
        _s.viewVisible = false;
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
        var s = _s;
        var screen = screenOf(now);
        var ring = screen == S_REST || screen == S_REST_OT || screen == S_AUTO;

        // The menu sign and the START hint first as boxes, so no text row covers them.
        var ringPen = _h / 42;
        var sign = Ui.menuSignBox(dc, ring ? _h / 40 + 12 + ringPen : _h / 28);
        var label = screen == S_HINT ? "" : s.startHint(now);
        var inner = (ring ? _cy - 12 - ringPen : Ui.startCueInner(dc)) - _h / 40;
        var boxes = [sign] as Array<Array<Number> >;
        var lbox = Ui.startLabelBox(dc, label, inner);
        if (label.length() > 0) {
            boxes.add(lbox);
        }
        Ui.setKeepOut(boxes);

        if (screen == S_UPDATE) {
            drawUpdate(dc);
        } else if (screen == S_HINT) {
            drawHint(dc);
        } else if (screen == S_IDLE) {
            drawIdle(dc, now);
        } else if (screen == S_LOGGED) {
            drawLogged(dc);
        } else if (screen == S_REST) {
            drawRest(dc, now);
        } else if (screen == S_GO) {
            drawGo(dc, now);
        } else if (screen == S_REST_OT) {
            drawRestOt(dc, now);
        } else if (screen == S_WORKING) {
            drawWorking(dc, now);
        } else if (screen == S_READY) {
            drawReady(dc, now);
        } else if (screen == S_AUTO) {
            drawAuto(dc, now);
        } else {
            drawDone(dc, now);
        }

        Ui.menuSign(dc, sign, Ui.INK2);
        var cue = s.startHintDim(now) ? Ui.INK3 : Ui.ACCENT; // D38: "Done" waits out the 3 s guard
        if (screen == S_HINT || label.length() > 0) {
            Ui.startCue(dc, cue);
        }
        if (label.length() > 0) {
            Ui.startLabel(dc, label, lbox, cue);
        }
        if (s.recording()) {
            drawRecDot(dc);
        }
        if (s.syncLate(now)) { // a press the phone has not acknowledged for 5 s: a hollow dot
            dc.setColor(Ui.INK2, Graphics.COLOR_TRANSPARENT);
            dc.setPenWidth(2);
            dc.drawCircle(_cx + _h / 20, y(0.085), _h / 64 + 1);
        }
        Ui.setKeepOut([] as Array<Array<Number> >);
    }

    // Which screen this frame shows.
    private function screenOf(now as Number) as Number {
        var s = _s;
        if (s.proto != Proto.OK) {
            return S_UPDATE;
        }
        if (s.hintShown()) {
            return S_HINT;
        }
        if (!s.isActive()) {
            return S_IDLE;
        }
        if (s.justLogged()) {
            return S_LOGGED;
        }
        if (s.autoPace && (s.phase == Proto.PH_WORKING || s.phase == Proto.PH_REST)) {
            return S_AUTO;
        }
        if (s.phase == Proto.PH_REST) {
            if (!s.oneTap) {
                return S_REST;
            }
            return s.overtime(now) ? S_GO : S_REST_OT; // the count reached 0: GO, locally
        }
        if (s.phase == Proto.PH_WORKING) {
            return S_WORKING;
        }
        if (s.phase == Proto.PH_READY) {
            return s.oneTap ? S_GO : S_READY;
        }
        return S_DONE;
    }

    private function y(f as Float) as Number {
        return (_h * f).toNumber();
    }

    // Text radius: the circle minus a margin (and minus the ring in rest).
    private function textR(ring as Boolean) as Number {
        return ring ? _cy - 28 * _h / 454 : _cy - 12;
    }

    // The top line: a short notice or "phone not connected" take its place.
    private function topLine(dc as Graphics.Dc, now as Number, r as Number, text as String, color as Number) as Void {
        var s = _s;
        var toast = s.toast;
        if (toast != null) {
            Ui.line(dc, _cx, y(0.165), r, toast, _fTop, Ui.ACCENT);
        } else if (s.linkLost(now)) {
            Ui.line(dc, _cx, y(0.165), r, s.txt.noPhone, _fTop, Ui.DANGER);
        } else {
            Ui.line(dc, _cx, y(0.165), r, text, _fTop, color);
        }
    }

    private function fraction(n as Number, total as Number) as String {
        return n.toString() + "/" + total.toString();
    }

    // ---- IDLE: nothing running on the phone (or not reachable) ---------------

    private function drawIdle(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var r = textR(false);
        Ui.line(dc, _cx, y(0.33), r, t.appName, _fTitle, Ui.INK);
        dc.setColor(Ui.ACCENT, Graphics.COLOR_TRANSPARENT);
        dc.fillRoundedRectangle(_cx - _h / 18, y(0.405), _h / 9, _h / 90 + 2, 2);

        var msg = t.idle;
        var hint = "";
        if (!s.phoneConnected()) {
            msg = t.noPhone;
        } else if (!s.hasState) {
            msg = t.connecting;
            if (s.waitedLong(now)) {
                hint = t.noPhoneHint;
            }
        }
        Ui.twoLines(dc, y(0.54), r, msg, _fSmall, Ui.INK2);
        Ui.twoLines(dc, y(0.755), r, hint, _fTiny, Ui.INK3);
    }

    // ---- The phone speaks another protocol version ---------------------------

    private function drawUpdate(dc as Graphics.Dc) as Void {
        var s = _s;
        var r = textR(false);
        Ui.line(dc, _cx, y(0.36), r, s.txt.updateTitle, _fName, Ui.ACCENT);
        var msg = s.proto == Proto.WATCH_OLD ? s.txt.updateWatch : s.txt.updatePhone;
        Ui.twoLines(dc, y(0.54), r, msg, _fSmall, Ui.INK2);
    }

    // ---- READY: the exercise intro, before the first press -------------------

    private function drawReady(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var r = textR(false);
        topLine(dc, now, r, t.exerciseLabel + " " + fraction(s.exNo, s.exCount), Ui.INK3);
        Ui.twoLines(dc, y(0.355), r, s.exName, _fName, Ui.INK);
        Ui.line(dc, _cx, y(0.555), r, t.setLabel + " " + fraction(s.setNo, s.setCount), _fSmall, Ui.INK2);
        Ui.line(dc, _cx, y(0.695), r, s.target, _fTarget, Ui.INK);
    }

    // ---- WORKING: the set is running -----------------------------------------

    private function drawWorking(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var r = textR(false);
        topLine(dc, now, r, s.setNo > 0 ? t.setLabel + " " + fraction(s.setNo, s.setCount) : "", Ui.INK2);
        // The whole name, never cut: one line when SMALL fits (a taller font has
        // less room, so MEDIUM cannot fit when SMALL does not), else two lines.
        var yn = y(0.31);
        var fs = Graphics.FONT_SMALL;
        if (dc.getTextWidthInPixels(s.exName, fs) <= Ui.roomFor(dc, fs, _cx, yn, r)) {
            Ui.line(dc, _cx, yn, r, s.exName, _fNameOne, Ui.INK);
        } else {
            Ui.twoLines(dc, yn, r, s.exName, _fNameTwo, Ui.INK);
        }
        Ui.line(dc, _cx, y(0.53), r, Ui.clock(s.elapsed(now)), _fSetClock, Ui.INK);
        Ui.line(dc, _cx, y(0.775), r, s.oneTap ? s.workText() : s.target, _fSmall, Ui.INK2);
    }

    // ---- GO (one-tap map): the next set is due, START logs it ----------------
    // A rest whose count reached 0, or READY: "NOW", the exercise, "Set 3/4 · 80×8" (UP / DOWN
    // change its reps), how long ago the rest ended, the station memo.

    private function drawGo(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var r = textR(false);
        topLine(dc, now, r, t.nowLabel, Ui.GO);
        Ui.twoLines(dc, y(0.33), r, s.exName, _fName, Ui.INK);
        var line = t.setLabel + " " + fraction(s.setNo, s.setCount);
        var what = s.goText();
        if (what.length() > 0) {
            line = line + " · " + what;
        }
        editLine(dc, y(0.52), r, line, _fTarget, s.goEditable());
        var late = s.phase == Proto.PH_REST ? s.restShown(now) : 0;
        if (late > 0) {
            Ui.line(dc, _cx, y(0.655), r, Ui.fill(t.lateFmt, Ui.clock(late)), _fTiny, Ui.INK3);
        }
        Ui.line(dc, _cx, y(0.755), r, s.memo, _fTiny, Ui.INK2);
    }

    // ---- REST (one-tap map): the count, the set just logged, the next set ----

    private function drawRestOt(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        drawRing(dc, s.restFrac(now));
        var r = textR(true);
        topLine(dc, now, r, t.restLabel, Ui.INK3);
        // The last 10 s turn yellow; no buzz (one per rest, at 0). "--" until the phone sends it.
        var left = s.restShown(now);
        Ui.line(dc, _cx, y(0.33), r, left < 0 ? "--" : Ui.clock(left), _fRestClock, left >= 0 && left <= 10 ? Ui.ACCENT : Ui.INK);
        drawBadges(dc, y(0.475), s.isPr, s.heartRate(now));
        editLine(dc, y(0.57), r, s.loggedLine(), _fTiny, s.repsEditable());
        Ui.line(dc, _cx, y(0.665), r, s.nextLine(), _fTiny, Ui.INK);
        Ui.line(dc, _cx, y(0.75), r, s.nextName(), _fXtiny, Ui.INK2);
        Ui.line(dc, _cx, y(0.83), r, s.memo, _fXtiny, Ui.INK3);
    }

    // "PR" and the heart rate side by side under the count. In Hebrew the record reads
    // first, so it sits on the right.
    private function drawBadges(dc as Graphics.Dc, yy as Number, pr as Boolean, bpm as Number) as Void {
        var t = _s.txt;
        var f = Graphics.FONT_TINY;
        var hw = _h / 34; // the heart's half-width
        var bpmText = bpm.toString();
        var prW = pr ? dc.getTextWidthInPixels(t.prLabel, f) : 0;
        var hrW = bpm > 0 ? 2 * hw + _h / 60 + dc.getTextWidthInPixels(bpmText, f) : 0;
        var gap = pr && bpm > 0 ? _h / 16 : 0;
        var total = prW + gap + hrW;
        if (total == 0) {
            return;
        }
        var x0 = _cx - total / 2;
        var xPr = x0;
        var xHr = x0 + prW + gap;
        if (t.rtl) {
            xHr = x0;
            xPr = x0 + hrW + gap;
        }
        var jl = Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER;
        if (pr) {
            dc.setColor(Ui.ACCENT, Graphics.COLOR_TRANSPARENT);
            dc.drawText(xPr, yy, f, t.prLabel, jl);
        }
        if (bpm > 0) {
            Ui.heart(dc, xHr + hw, yy, hw, Ui.DANGER);
            dc.setColor(Ui.INK2, Graphics.COLOR_TRANSPARENT);
            dc.drawText(xHr + 2 * hw + _h / 60, yy, f, bpmText, jl);
        }
    }

    // A line UP / DOWN can change: chevrons on its left, the side of those buttons.
    private function editLine(dc as Graphics.Dc, yy as Number, r as Number, text as String,
            fonts as Array<Graphics.FontDefinition>, chevrons as Boolean) as Void {
        if (!chevrons || text.length() == 0) {
            Ui.line(dc, _cx, yy, r, text, fonts, Ui.INK);
            return;
        }
        var chev = _h / 22;
        var lead = chev + _h / 40;
        var font = fonts[fonts.size() - 1];
        var maxW = 0;
        for (var i = 0; i < fonts.size(); i++) {
            font = fonts[i];
            maxW = Ui.roomFor(dc, font, _cx, yy, r) - lead;
            if (dc.getTextWidthInPixels(text, font) <= maxW) {
                break;
            }
        }
        var shown = Ui.fit(dc, text, font, maxW);
        var w = dc.getTextWidthInPixels(shown, font);
        var x0 = Ui.placeX(dc, Ui.span(dc, font, yy, r), lead + w) - (lead + w) / 2;
        var pen = _h / 110;
        dc.setPenWidth(pen < 3 ? 3 : pen);
        dc.setColor(Ui.INK2, Graphics.COLOR_TRANSPARENT);
        var dy = _h / 36;
        Ui.chevron(dc, x0 + chev / 2, yy - dy, chev / 2, chev / 4, true);
        Ui.chevron(dc, x0 + chev / 2, yy + dy, chev / 2, chev / 4, false);
        dc.setPenWidth(1);
        dc.setColor(Ui.INK, Graphics.COLOR_TRANSPARENT);
        dc.drawText(x0 + lead + w / 2, yy, font, shown,
            Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER);
    }

    // START logged the set; shown until the phone's state does.
    private function drawLogged(dc as Graphics.Dc) as Void {
        drawCheck(dc, y(0.38));
        Ui.line(dc, _cx, y(0.56), textR(false), _s.txt.loggedLabel, _fTitle, Ui.ACCENT);
    }

    // The one-tap map's first-run hint: shown once, about 6 s; a press acts and dismisses it.
    // Four lines: START, LAP, hold BACK, hold UP (owner directive 2).
    private function drawHint(dc as Graphics.Dc) as Void {
        var t = _s.txt;
        var r = textR(false);
        Ui.line(dc, _cx, y(0.29), r, t.hintStart, _fSmall, Ui.INK);
        Ui.line(dc, _cx, y(0.43), r, t.hintLap, _fSmall, Ui.INK);
        Ui.line(dc, _cx, y(0.57), r, t.hintBack, _fSmall, Ui.INK2);
        Ui.line(dc, _cx, y(0.71), r, t.hintUp, _fSmall, Ui.INK2);
    }

    // The watch records the workout (V3-SPEC §5.6): a red dot at the top.
    private function drawRecDot(dc as Graphics.Dc) as Void {
        dc.setColor(Ui.DANGER, Graphics.COLOR_TRANSPARENT);
        dc.fillCircle(_cx, y(0.085), _h / 64 + 1);
    }

    // ---- REST: ring countdown, reps of the set just done, the next set -------
    // A timed set has no reps to correct: its held time is shown instead (when the
    // phone sends it), without the UP / DOWN chevrons.

    private function drawRest(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var over = s.overtime(now);
        drawRing(dc, s.restFrac(now));
        var r = textR(true);

        topLine(dc, now, r, over ? t.overtime : t.restLabel, over ? Ui.ACCENT : Ui.INK3);
        Ui.line(dc, _cx, y(0.35), r, Ui.clock(s.restShown(now)), _fRestClock, over ? Ui.ACCENT : Ui.INK);
        if (s.repsEditable()) {
            drawValue(dc, y(0.56), s.reps.toString(), t.repsUnit, true);
        } else if (s.timed && s.secs > 0) {
            drawValue(dc, y(0.56), s.secs.toString(), t.secsUnit, false);
        }

        // The next set: its load and reps matter most, so they get the wider line.
        Ui.line(dc, _cx, y(0.695), r, t.nextLabel + " · " + t.setLabel + " " + fraction(s.setNo, s.setCount),
            _fXtiny, Ui.INK3);
        Ui.line(dc, _cx, y(0.77), r, s.nextTarget(), _fTiny, Ui.INK);
        Ui.line(dc, _cx, y(0.845), r, s.nextName(), _fTiny, Ui.INK2);
    }

    // ---- Stretch auto pace (V3-SPEC §9.6): the watch counts down on its own ----
    // A hold: "Right · 1/2" (or "Paused"), the big count, the heart rate, the item, then what
    // comes next ("Switch · Left", "Next: <item>", "Last hold"). The countdown before a hold:
    // "Switch" or "Next", the big count, the item and "Left · 30 sec". The ring drains with
    // the count: green in a hold, yellow in a countdown, grey while paused.

    private function drawAuto(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var hold = s.phase == Proto.PH_WORKING;
        var left = s.autoLeft(now);
        var ringColor = hold ? Ui.GO : Ui.ACCENT;
        if (s.paused) {
            ringColor = Ui.INK3;
        }
        drawRingIn(dc, s.autoFrac(now), ringColor);
        var r = textR(true);

        var top = "";
        var topColor = Ui.INK2;
        if (s.paused) {
            top = t.paused;
            topColor = Ui.ACCENT;
        } else if (hold) {
            top = s.sideWord(s.side);
            if (s.setCount > 1) {
                var n = fraction(s.setNo, s.setCount);
                top = top.length() > 0 ? top + " · " + n : n;
            }
            if (top.length() == 0) {
                top = t.exerciseLabel + " " + fraction(s.exNo, s.exCount);
            }
        } else {
            top = s.switching ? t.switchSide : t.nextLabel;
            topColor = Ui.INK3;
        }
        topLine(dc, now, r, top, topColor);

        var clockColor = Ui.INK;
        if (s.paused) {
            clockColor = Ui.INK3;
        } else if (!hold && left <= 5) {
            clockColor = Ui.ACCENT;
        }
        Ui.line(dc, _cx, y(0.33), r, Ui.clock(left), _fRestClock, clockColor);
        drawBadges(dc, y(0.475), false, s.heartRate(now));
        Ui.twoLines(dc, y(0.6), r, s.exName, _fSmall, Ui.INK);

        var after = "";
        if (hold) {
            if (s.nextText.length() == 0) {
                after = t.lastHold;
            } else if (s.switching) {
                var ns = s.sideWord(s.nextSide);
                after = ns.length() > 0 ? t.switchSide + " · " + ns : t.switchSide;
            } else {
                after = t.nextLabel + ": " + s.nextName();
            }
        } else {
            after = s.sideWord(s.side);
            if (s.nextHold > 0) {
                var len = s.nextHold.toString() + " " + t.secsUnit;
                after = after.length() > 0 ? after + " · " + len : len;
            }
        }
        Ui.line(dc, _cx, y(0.76), r, after, _fTiny, Ui.INK2);
    }

    // The ring drains clockwise from 12 o'clock as the rest runs out.
    private function drawRing(dc as Graphics.Dc, frac as Float) as Void {
        drawRingIn(dc, frac, Ui.ACCENT);
    }

    private function drawRingIn(dc as Graphics.Dc, frac as Float, color as Number) as Void {
        var pen = _h / 42;
        var rr = _cy - 12 - pen / 2;
        dc.setPenWidth(pen);
        dc.setColor(Ui.TRACK, Graphics.COLOR_TRANSPARENT);
        dc.drawCircle(_cx, _cy, rr);
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        if (frac >= 0.999) {
            dc.drawCircle(_cx, _cy, rr);
        } else {
            var sweep = (frac * 360.0).toNumber();
            if (sweep >= 1) {
                var end = 90 - sweep;
                if (end < 0) {
                    end += 360;
                }
                dc.drawArc(_cx, _cy, rr, Graphics.ARC_CLOCKWISE, 90, end);
            }
        }
        dc.setPenWidth(1);
    }

    // "^v 8 reps" (or "47 sec" without chevrons): the chevrons sit on the left,
    // the side of the UP / DOWN buttons. The number and the word are two draws
    // (two fonts), so the firmware cannot order them: in Hebrew the number goes to
    // the right of the word ("^v חזרות 8", read right to left as "8 חזרות").
    private function drawValue(dc as Graphics.Dc, yr as Number, num as String, unit as String,
            chevrons as Boolean) as Void {
        var s = _s;
        var nf = Graphics.FONT_NUMBER_MILD;
        var uf = Graphics.FONT_TINY;
        var nw = dc.getTextWidthInPixels(num, nf);
        var uw = dc.getTextWidthInPixels(unit, uf);
        var gap = _h / 32;
        var chev = chevrons ? _h / 22 : 0;
        var lead = chevrons ? chev + gap : 0;
        var x0 = _cx - (lead + nw + gap + uw) / 2;

        if (chevrons) {
            var pen = _h / 110;
            dc.setPenWidth(pen < 3 ? 3 : pen);
            dc.setColor(Ui.INK2, Graphics.COLOR_TRANSPARENT);
            var cxv = x0 + chev / 2;
            var dy = _h / 26;
            Ui.chevron(dc, cxv, yr - dy, chev / 2, chev / 4, true);
            Ui.chevron(dc, cxv, yr + dy, chev / 2, chev / 4, false);
            dc.setPenWidth(1);
        }

        var xn = x0 + lead;
        var xu = xn + nw + gap;
        if (s.txt.rtl) {
            xu = x0 + lead;
            xn = xu + uw + gap;
        }
        var jl = Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER;
        dc.setColor(Ui.INK, Graphics.COLOR_TRANSPARENT);
        dc.drawText(xn, yr, nf, num, jl);
        dc.setColor(Ui.INK3, Graphics.COLOR_TRANSPARENT);
        dc.drawText(xu, yr, uf, unit, jl);
    }

    // ---- DONE: every set logged; START finishes and saves ---------------------

    private function drawDone(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var r = textR(false);
        var toast = s.toast;
        if (toast != null || s.linkLost(now)) {
            topLine(dc, now, r, "", Ui.INK3);
        }
        drawCheck(dc, y(0.275));
        Ui.line(dc, _cx, y(0.43), r, t.doneTitle, _fName, Ui.INK);
        Ui.line(dc, _cx, y(0.555), r, t.setsLabel + " " + fraction(s.setsDone, s.setsTotal), _fSmall, Ui.INK2);
        Ui.line(dc, _cx, y(0.655), r, t.timeLabel + " " + Ui.clock(s.workoutSecs(now)), _fSmall, Ui.INK2);
        // "START = finish and save": the START hint's "Finish" in words (owner directive 2).
        Ui.line(dc, _cx, y(0.79), r, t.finishSave, _fTiny, Ui.ACCENT);
    }

    private function drawCheck(dc as Graphics.Dc, yc as Number) as Void {
        var u = _h / 100;
        var pen = _h / 55;
        dc.setPenWidth(pen);
        dc.setColor(Ui.ACCENT, Graphics.COLOR_TRANSPARENT);
        dc.drawLine(_cx - 7 * u, yc, _cx - 2 * u, yc + 5 * u);
        dc.drawLine(_cx - 2 * u, yc + 5 * u, _cx + 8 * u, yc - 5 * u);
        dc.setPenWidth(1);
    }
}
