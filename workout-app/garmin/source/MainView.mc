import Toybox.Graphics;
import Toybox.Lang;
import Toybox.System;
import Toybox.WatchUi;

// The one screen of the app; what it draws depends on the phase. Positions are
// fractions of the screen height, so the 47 mm and 42 mm sizes work as well.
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
        if (s.proto != Proto.OK) {
            drawUpdate(dc);
        } else if (!s.isActive()) {
            drawIdle(dc, now);
        } else if (s.phase == Proto.PH_REST) {
            drawRest(dc, now);
        } else if (s.phase == Proto.PH_WORKING) {
            drawWorking(dc, now);
        } else if (s.phase == Proto.PH_READY) {
            drawReady(dc, now);
        } else {
            drawDone(dc, now);
        }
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
        Ui.startCue(dc, Ui.ACCENT);
    }

    // ---- WORKING: the set is running -----------------------------------------

    private function drawWorking(dc as Graphics.Dc, now as Number) as Void {
        var s = _s;
        var t = s.txt;
        var r = textR(false);
        topLine(dc, now, r, t.setLabel + " " + fraction(s.setNo, s.setCount), Ui.INK2);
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
        Ui.line(dc, _cx, y(0.775), r, s.target, _fSmall, Ui.INK2);
        Ui.startCue(dc, Ui.ACCENT);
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
        if (over) {
            Ui.startCue(dc, Ui.ACCENT);
        }
    }

    // The ring drains clockwise from 12 o'clock as the rest runs out.
    private function drawRing(dc as Graphics.Dc, frac as Float) as Void {
        var pen = _h / 42;
        var rr = _cy - 12 - pen / 2;
        dc.setPenWidth(pen);
        dc.setColor(Ui.TRACK, Graphics.COLOR_TRANSPARENT);
        dc.drawCircle(_cx, _cy, rr);
        dc.setColor(Ui.ACCENT, Graphics.COLOR_TRANSPARENT);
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
        Ui.line(dc, _cx, y(0.79), r, t.finishSave, _fTiny, Ui.ACCENT);
        Ui.startCue(dc, Ui.ACCENT);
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
