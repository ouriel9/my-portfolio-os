import Toybox.Application;
import Toybox.Graphics;
import Toybox.Lang;
import Toybox.Math;
import Toybox.System;

// Colours and drawing helpers for a round AMOLED screen, shared by every screen of the app
// (MainView: the workout screens, the menu, the confirm, the key map). Every text line is
// fitted to the width of the circle at its own height, so nothing is cut by the edge, and
// centred on the screen's vertical axis.
//
// Colour roles: green for go and done, sky blue for rest and pause, amber for warnings only,
// red for errors and destructive actions, three greys for text by importance.
//
// Hebrew is drawn as tokens placed by x (Row, flow): the simulator, and maybe the watch, lays
// each drawText out left to right, so a number, a unit, the "×", a heart or an ellipsis is a
// draw of its own, put where the reader expects it (the first token on the right in Hebrew).
module Ui {
    const BG = 0x000000;
    const INK = 0xF0EEEA;     // primary text: names, heroes, countdown digits
    const INK2 = 0xB4B0AC;    // secondary text: top lines, units, memo, the REST action
    const INK3 = 0x8A8480;    // tertiary: captions, the late time, the ×, a guarded action
    const ACCENT = 0xF6D236;
    const WARN = 0xF6D236;    // amber, warnings only (= ACCENT)
    const TRACK = 0x2E2A27;   // a ring's track, the menu's highlight
    const DANGER = 0xF45249;  // errors, destructive rows, the rec dot
    const GO = 0x4CC779;      // go, done, success (V3-WORKOUT-UX §2.8)
    const SKY = 0x7DD3F8;     // rest and pause
    const DIM = 0x45403C;     // not choosable: unlit dots

    // Kept clear on both sides of every text line.
    const PAD = 6;

    // The keys on the bezel, in degrees counter-clockwise from 3 o'clock (left wrist).
    const K_START = 30;
    const K_BACK = 330;
    const K_UP = 180;
    const K_DOWN = 210;

    // What a Row token is.
    const T_TXT = 0;   // text, in the row's text font
    const T_NUM = 1;   // a number run, in the row's number font
    const T_UNIT = 2;  // a unit or prefix word, in the unit font, on the numbers' baseline
    const T_TIMES = 3; // the "×", drawn
    const T_CHEV = 4;  // the UP / DOWN chevrons of an editable number
    const T_HEART = 5;
    const T_DOTS = 6;  // three dots: a cut, or a wait (text "~": animated)
    const T_CHECK = 7;
    const T_MARK = 8;  // a sign set close to its word, in the text font: the "?" of a confirm
    const T_WATCH = 9; // a stopwatch: the workout's time field (D56)

    // Icons of a line.
    const IC_NONE = 0;
    const IC_PLAY = 1;
    const IC_CHECK = 2;
    const IC_PAUSE = 3;

    // Boxes no text may cover, each [left, top, right, bottom]: the menu sign beside UP and the
    // undo and skip glyphs at BACK and DOWN. The view sets them before it draws a frame; a row
    // they cross keeps the width it has on its other side too, so it stays centred.
    var _keepOut as Array<Array<Number> > = [] as Array<Array<Number> >;
    // Ui.at writes here (no array per call).
    var pt as Array<Number> = [0, 0] as Array<Number>;
    // The waiting dots' step (0, 1, 2), set by the view once a frame.
    var animStep as Number = 0;
    // The screenshot gallery shows the sync-late mark with this; the app never sets it.
    var forceLate as Boolean = false;
    // The screenshot gallery's 12-hour clock; the app follows the watch's setting.
    var forceH12 as Boolean = false;

    // The fields the owner shows (requests §10, §15; D55, D56), from the phone's `wf`, in the
    // owner's order (the first wins a top line's room). The time of day and the sync dot sit in
    // the status row; the zone goes beside the heart rate; the others on a screen's top line.
    const F_TIME = 1;     // the time of day
    const F_HR = 2;       // heart rate
    const F_ZONE = 3;     // its zone, beside it
    const F_SET = 4;      // set n/N
    const F_EX = 5;       // exercise n/N
    const F_ELAPSED = 6;  // time since the workout began
    const F_KCAL = 7;     // calories so far
    const F_PREV = 8;     // the previous set of this exercise: load × reps
    const F_SYNC = 9;     // the hollow dot of a press the phone has not acknowledged
    // Today's look (and the default): the time, then the set, the heart rate and the sync dot.
    var fields as Array<Number> = [F_TIME, F_SET, F_HR, F_SYNC] as Array<Number>;
    // The font the last `lines` drew in: a line that supports a name is never larger than it.
    var linesFont as Graphics.FontDefinition = Graphics.FONT_MEDIUM;

    function setKeepOut(boxes as Array<Array<Number> >) as Void {
        _keepOut = boxes;
    }

    function absN(n as Number) as Number {
        return n < 0 ? -n : n;
    }

    function maxN(a as Number, b as Number) as Number {
        return a > b ? a : b;
    }

    function isNumberFont(f as Graphics.FontDefinition) as Boolean {
        return f == Graphics.FONT_NUMBER_MILD || f == Graphics.FONT_NUMBER_MEDIUM
            || f == Graphics.FONT_NUMBER_HOT || f == Graphics.FONT_NUMBER_THAI_HOT;
    }

    // Height the glyphs of a font really cover, with a margin: what a row keeps clear of the
    // rim. The number fonts have more padding in their line box (digits only).
    function band(dc as Graphics.Dc, f as Graphics.FontDefinition) as Number {
        var fh = dc.getFontHeight(f);
        return isNumberFont(f) ? fh * 72 / 100 : fh * 86 / 100;
    }

    // The ink height of a font on this device: its line height times the share its glyphs
    // cover (measured at 454 px). For gaps between elements, never for placement.
    function inkH(dc as Graphics.Dc, f as Graphics.FontDefinition) as Number {
        var fh = dc.getFontHeight(f);
        if (isNumberFont(f)) {
            return fh * 72 / 100;
        }
        if (f == Graphics.FONT_TINY) {
            return fh * 58 / 100;
        }
        if (f == Graphics.FONT_SMALL) {
            return fh * 59 / 100;
        }
        if (f == Graphics.FONT_LARGE) {
            return fh * 62 / 100;
        }
        return fh * 61 / 100;
    }

    // Width of a circle of radius r (centred at cy) across the band top..bottom,
    // measured at the band edge farther from the centre.
    function room(cy as Number, r as Number, top as Number, bottom as Number) as Number {
        var dy = absN(top - cy);
        var d2 = absN(bottom - cy);
        if (d2 > dy) {
            dy = d2;
        }
        if (dy >= r) {
            return 0;
        }
        var w = (2.0 * Math.sqrt((r * r - dy * dy).toFloat())).toNumber() - 2 * PAD;
        return w > 0 ? w : 0;
    }

    // The free stretch [lo, hi] of a band top..bottom: the circle of radius r, PAD in from
    // both ends, and a clear gap (D/32, at least PAD) from every keep-out box the band
    // crosses: at PAD alone a row next to the menu sign read as one word with it.
    function spanOf(dc as Graphics.Dc, top as Number, bottom as Number, r as Number) as Array<Number> {
        var cx = dc.getWidth() / 2;
        var w = room(dc.getHeight() / 2, r, top, bottom);
        var lo = cx - w / 2;
        var hi = cx + w / 2;
        var kp = maxN(PAD, dc.getHeight() / 32);
        for (var i = 0; i < _keepOut.size(); i++) {
            var b = _keepOut[i];
            if (b[1] < bottom && b[3] > top) {
                if (b[0] + b[2] < 2 * cx) {
                    if (b[2] + kp > lo) {
                        lo = b[2] + kp;
                    }
                } else if (b[0] - kp < hi) {
                    hi = b[0] - kp;
                }
            }
        }
        return [lo, hi > lo ? hi : lo] as Array<Number>;
    }

    // The free stretch of a text row in font f at y.
    function span(dc as Graphics.Dc, f as Graphics.FontDefinition, y as Number, r as Number) as Array<Number> {
        var half = band(dc, f) / 2;
        return spanOf(dc, y - half, y + half, r);
    }

    // The width a row centred on the screen's axis may take: twice the free room on its
    // narrower side, so a keep-out box on one side narrows both and the row stays centred.
    function cwOf(dc as Graphics.Dc, y as Number, half as Number, r as Number) as Number {
        var sp = spanOf(dc, y - half, y + half, r);
        var cx = dc.getWidth() / 2;
        var a = cx - sp[0];
        var b = sp[1] - cx;
        var m = a < b ? a : b;
        return m > 0 ? 2 * m : 0;
    }

    function cw(dc as Graphics.Dc, f as Graphics.FontDefinition, y as Number, r as Number) as Number {
        return cwOf(dc, y, band(dc, f) / 2, r);
    }

    // Where a line w pixels wide is centred in the stretch sp: the screen's centre, moved
    // just enough to keep it off a keep-out box (the tennis screens).
    function placeX(dc as Graphics.Dc, sp as Array<Number>, w as Number) as Number {
        var x = dc.getWidth() / 2;
        if (x + w / 2 > sp[1]) {
            x = sp[1] - w / 2;
        }
        if (x - w / 2 < sp[0]) {
            x = sp[0] + w / 2;
        }
        return x;
    }

    // Room for a line of font f centred at (x, y); x off-centre loses width on both sides.
    function roomFor(dc as Graphics.Dc, f as Graphics.FontDefinition, x as Number, y as Number, r as Number) as Number {
        var sp = span(dc, f, y, r);
        return sp[1] - sp[0] - 2 * absN(x - dc.getWidth() / 2);
    }

    // `text`, shortened with an ellipsis until it is at most maxW pixels wide (the tennis
    // screens; the workout screens draw the ellipsis as a token instead: drawCut).
    function fit(dc as Graphics.Dc, text as String, f as Graphics.FontDefinition, maxW as Number) as String {
        if (dc.getTextWidthInPixels(text, f) <= maxW) {
            return text;
        }
        var chars = text.toCharArray();
        var n = chars.size();
        while (n > 1) {
            n -= 1;
            var head = text.substring(0, n);
            // No ellipsis straight after a space ("Romanian deadlift …").
            if (head != null && chars[n - 1] != ' ') {
                var t = head + "…";
                if (dc.getTextWidthInPixels(t, f) <= maxW) {
                    return t;
                }
            }
        }
        return "…";
    }

    // The longest start of `text` at most maxW wide that does not end in a space; no ellipsis
    // (the caller draws it as a token on the end side).
    function cutText(dc as Graphics.Dc, text as String, f as Graphics.FontDefinition, maxW as Number) as String {
        if (dc.getTextWidthInPixels(text, f) <= maxW) {
            return text;
        }
        var chars = text.toCharArray();
        var n = chars.size();
        while (n > 1) {
            n -= 1;
            if (chars[n - 1] != ' ') {
                var head = text.substring(0, n);
                if (head != null && dc.getTextWidthInPixels(head, f) <= maxW) {
                    return head;
                }
            }
        }
        return "";
    }

    // Draws `text` centred at (x, y) in the largest of `fonts` that fits the
    // circle; in the smallest one, shortened, when none does.
    function line(dc as Graphics.Dc, x as Number, y as Number, r as Number, text as String,
            fonts as Array<Graphics.FontDefinition>, color as Number) as Void {
        if (text.length() == 0) {
            return;
        }
        var font = fonts[fonts.size() - 1];
        var maxW = 0;
        for (var i = 0; i < fonts.size(); i++) {
            font = fonts[i];
            maxW = roomFor(dc, font, x, y, r);
            if (dc.getTextWidthInPixels(text, font) <= maxW) {
                break;
            }
        }
        var shown = fit(dc, text, font, maxW);
        var at = x;
        if (x == dc.getWidth() / 2) {
            at = placeX(dc, span(dc, font, y, r), dc.getTextWidthInPixels(shown, font));
        }
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.drawText(at, y, font, shown, Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER);
    }

    // `text` centred on the axis at y in the first of `fonts` whose centred width it fits.
    // When none fits and `cut` is set, the smallest font, cut, with the ellipsis as a token on
    // the end side (left in Hebrew); without `cut`, the smallest font as it is.
    function textRow(dc as Graphics.Dc, y as Number, r as Number, text as String,
            fonts as Array<Graphics.FontDefinition>, color as Number, rtl as Boolean,
            cut as Boolean) as Void {
        if (text.length() == 0) {
            return;
        }
        var n = fonts.size();
        var font = fonts[n - 1];
        for (var i = 0; i < n; i++) {
            font = fonts[i];
            if (dc.getTextWidthInPixels(text, font) <= cw(dc, font, y, r) || (i == n - 1 && !cut)) {
                dc.setColor(color, Graphics.COLOR_TRANSPARENT);
                dc.drawText(dc.getWidth() / 2, y, font, text, Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER);
                return;
            }
        }
        drawCut(dc, dc.getWidth() / 2, y, cw(dc, font, y, r), text, font, color, rtl);
    }

    // `text` cut to fit maxW with the ellipsis token on its end side, centred at (x, y).
    function drawCut(dc as Graphics.Dc, x as Number, y as Number, maxW as Number, text as String,
            f as Graphics.FontDefinition, color as Number, rtl as Boolean) as Void {
        var dr = dotR(dc, f);
        var dw = 8 * dr;
        var gp = dc.getHeight() / 90;
        var head = cutText(dc, text, f, maxW - dw - gp);
        var tw = dc.getTextWidthInPixels(head, f);
        var total = tw + gp + dw;
        var x0 = x - total / 2;
        var xt = rtl ? x0 + dw + gp : x0;
        var xd = rtl ? x0 : x0 + tw + gp;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.drawText(xt, y, f, head, Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER);
        dots(dc, xd, y + inkH(dc, f) / 2 - dr, dr, 3, color, color);
    }

    // `text` centred on y1: on one line when it fits, else on two lines one font
    // height apart (as the firmware spaces lines), broken at a space. Each font,
    // largest first, gets both tries before the next one. In the smallest font the second
    // line is shortened if it has to be.
    function twoLines(dc as Graphics.Dc, y1 as Number, r as Number,
            text as String, fonts as Array<Graphics.FontDefinition>, color as Number) as Void {
        if (text.length() == 0) {
            return;
        }
        var x = dc.getWidth() / 2;
        var just = Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER;
        var n = fonts.size();
        for (var i = 0; i < n; i++) {
            var f = fonts[i];
            var tw = dc.getTextWidthInPixels(text, f);
            if (tw <= roomFor(dc, f, x, y1, r)) {
                dc.setColor(color, Graphics.COLOR_TRANSPARENT);
                dc.drawText(placeX(dc, span(dc, f, y1, r), tw), y1, f, text, just);
                return;
            }
            var pitch = dc.getFontHeight(f);
            var yA = y1 - pitch / 2;
            var yB = yA + pitch;
            var w2 = roomFor(dc, f, x, yB, r);
            var cut = breakAt(dc, text, f, roomFor(dc, f, x, yA, r), w2, i == n - 1);
            if (cut > 0) {
                var a = text.substring(0, cut);
                var b = text.substring(cut + 1, text.length());
                if (a != null && b != null) {
                    var bShown = fit(dc, b, f, w2);
                    dc.setColor(color, Graphics.COLOR_TRANSPARENT);
                    dc.drawText(placeX(dc, span(dc, f, yA, r), dc.getTextWidthInPixels(a, f)), yA, f, a, just);
                    dc.drawText(placeX(dc, span(dc, f, yB, r), dc.getTextWidthInPixels(bShown, f)), yB, f, bShown, just);
                    return;
                }
            }
        }
        // One long word: a single shortened line.
        line(dc, x, y1, r, text, [fonts[n - 1]] as Array<Graphics.FontDefinition>, color);
    }

    // A text on one line at y1 in the first of `fonts` that fits, else on two lines in the
    // first of `two` that fits there (broken where the two lines are most even); in the last
    // font line B is cut, with the ellipsis token, only when nothing else works (spec §2.8).
    // yA and yB are the two lines of the largest font; a smaller font keeps their middle and
    // its own line pitch, so its lines move in, where the circle is wider, and read as one
    // name. Returns the lines it took.
    function lines(dc as Graphics.Dc, y1 as Number, yA as Number, yB as Number, r as Number,
            text as String, one as Array<Graphics.FontDefinition>, two as Array<Graphics.FontDefinition>,
            color as Number, rtl as Boolean) as Number {
        if (text.length() == 0) {
            return 1;
        }
        var x = dc.getWidth() / 2;
        var just = Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        for (var i = 0; i < one.size(); i++) {
            if (dc.getTextWidthInPixels(text, one[i]) <= cw(dc, one[i], y1, r)) {
                dc.drawText(x, y1, one[i], text, just);
                linesFont = one[i];
                return 1;
            }
        }
        var n = two.size();
        var mid = (yA + yB) / 2;
        linesFont = two[n - 1];
        for (var i = 0; i < n; i++) {
            var f = two[i];
            var pitch = yB - yA;
            var fh = dc.getFontHeight(f);
            if (fh < pitch) {
                pitch = fh;
            }
            var ya = mid - pitch / 2;
            var yb = ya + pitch;
            var wB = cw(dc, f, yb, r);
            var cut = breakAt(dc, text, f, cw(dc, f, ya, r), wB, i == n - 1);
            if (cut > 0) {
                var a = text.substring(0, cut);
                var b = text.substring(cut + 1, text.length());
                if (a != null && b != null) {
                    linesFont = f;
                    dc.setColor(color, Graphics.COLOR_TRANSPARENT);
                    dc.drawText(x, ya, f, a, just);
                    if (dc.getTextWidthInPixels(b, f) <= wB) {
                        dc.drawText(x, yb, f, b, just);
                    } else {
                        drawCut(dc, x, yb, wB, b, f, color, rtl);
                    }
                    return 2;
                }
            }
        }
        // One long word: one line, cut.
        textRow(dc, y1, r, text, [two[n - 1]] as Array<Graphics.FontDefinition>, color, rtl, true);
        return 1;
    }

    // The space to break `text` at: the part before it fits maxA, the part after
    // it fits maxB, and the fuller of the two lines (its width over its room) is as
    // empty as it can be (spec §2.8). When no space gives that and `longTail` is set, the
    // last space whose first part fits (the second line gets shortened). -1 when nothing
    // works.
    function breakAt(dc as Graphics.Dc, text as String, f as Graphics.FontDefinition,
            maxA as Number, maxB as Number, longTail as Boolean) as Number {
        var chars = text.toCharArray();
        var cut = -1;
        var best = 0;
        var last = -1;
        var ra = maxA > 0 ? maxA : 1;
        var rb = maxB > 0 ? maxB : 1;
        for (var i = 1; i < chars.size(); i++) {
            if (chars[i] == ' ') {
                var head = text.substring(0, i);
                var tail = text.substring(i + 1, text.length());
                if (head == null || tail == null) {
                    break;
                }
                var wa = dc.getTextWidthInPixels(head, f);
                if (wa > maxA) {
                    break;
                }
                last = i;
                var wb = dc.getTextWidthInPixels(tail, f);
                var fa = wa * 1000 / ra;
                var fb = wb * 1000 / rb;
                var worst = fa > fb ? fa : fb;
                if (wb <= maxB && (cut < 0 || worst < best)) {
                    cut = i;
                    best = worst;
                }
            }
        }
        return cut < 0 && longTail ? last : cut;
    }

    // `fmt` with its "#" replaced by `v` ("# logged" -> "8 logged"); the order of the words
    // around the number belongs to each language's string.
    function fill(fmt as String, v as String) as String {
        var at = fmt.find("#");
        if (at == null) {
            return fmt + " " + v;
        }
        var a = fmt.substring(0, at);
        var b = fmt.substring(at + 1, fmt.length());
        return (a != null ? a : "") + v + (b != null ? b : "");
    }

    // `fmt` with its "#" replaced by the set number; with no number (0: a set started on the
    // rest the watch guessed) the "#" goes with one space beside it ("Start set", never
    // "set 0"), as Session.fillSetNo does.
    function fillSetNo(fmt as String, n as Number) as String {
        if (n > 0) {
            return fill(fmt, n.toString());
        }
        var at = fmt.find("#");
        if (at == null) {
            return fmt;
        }
        var head = fmt.substring(0, at);
        var tail = fmt.substring(at + 1, fmt.length());
        var a = head != null ? head : "";
        var b = tail != null ? tail : "";
        if (b.find(" ") == 0) {
            var restB = b.substring(1, b.length());
            b = restB != null ? restB : "";
        } else if (a.length() > 0) {
            var last = a.substring(a.length() - 1, a.length());
            if (last != null && last.equals(" ")) {
                var restA = a.substring(0, a.length() - 1);
                a = restA != null ? restA : "";
            }
        }
        return a + b;
    }

    // A heart of half-width w centred at (x, y): two lobes and a point, drawn with lines.
    function heart(dc as Graphics.Dc, x as Number, y as Number, w as Number, color as Number) as Void {
        var r = w / 2;
        var top = y - r / 2;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.fillCircle(x - r, top, r);
        dc.fillCircle(x + r, top, r);
        dc.setPenWidth(1);
        for (var i = 0; i <= w; i++) {
            dc.drawLine(x - (w - i), top + i, x + (w - i) + 1, top + i);
        }
    }

    // A stopwatch r wide each side of (x, y): a ring, its crown and one hand.
    function stopwatch(dc as Graphics.Dc, x as Number, y as Number, r as Number, color as Number) as Void {
        var pen = maxN(2, dc.getHeight() / 160);
        var rr = r - pen / 2;
        var yc = y + r / 6;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(pen);
        dc.drawCircle(x, yc, rr);
        dc.drawLine(x, yc - rr - pen, x, yc - rr - pen - r / 3);
        dc.drawLine(x - r / 3, yc - rr - pen - r / 3, x + r / 3 + 1, yc - rr - pen - r / 3);
        dc.drawLine(x, yc, x + rr * 6 / 10, yc - rr * 6 / 10);
        dc.setPenWidth(1);
    }

    // Seconds as m:ss, or h:mm:ss from an hour on.
    function clock(secs as Number) as String {
        var t = absN(secs);
        var h = t / 3600;
        var m = (t % 3600) / 60;
        var s = t % 60;
        if (h > 0) {
            return h.toString() + ":" + m.format("%02d") + ":" + s.format("%02d");
        }
        return m.toString() + ":" + s.format("%02d");
    }

    // A chevron of half-width a and half-height b at (x, y), pointing up or down.
    function chevron(dc as Graphics.Dc, x as Number, y as Number, a as Number, b as Number, up as Boolean) as Void {
        var tip = up ? y - b : y + b;
        var base = up ? y + b : y - b;
        dc.drawLine(x - a, base, x, tip);
        dc.drawLine(x, tip, x + a, base);
    }

    // ---- Token rows ----------------------------------------------------------------

    // One row of tokens (Row) centred on the axis at y, in reading order: right to left when
    // `rtl`. Ladder step i draws numbers in nf[i], text in tf[i] and units in uf[i]; the first
    // step whose row fits the centred width wins, else the last. Returns the step used.
    function flow(dc as Graphics.Dc, y as Number, row as Row, nf as Array<Graphics.FontDefinition>,
            tf as Array<Graphics.FontDefinition>, uf as Array<Graphics.FontDefinition>, r as Number,
            rtl as Boolean) as Number {
        var steps = tf.size();
        if (row.n == 0) {
            return 0;
        }
        var step = steps - 1;
        var total = 0;
        for (var i = 0; i < steps; i++) {
            total = rowW(dc, row, nf[i], tf[i], uf[i]);
            if (total <= cwOf(dc, y, rowHalf(dc, row, nf[i], tf[i], uf[i]), r)) {
                step = i;
                break;
            }
        }
        drawRow(dc, y, row, nf[step], tf[step], uf[step], total, rtl);
        return step;
    }

    // True when the row fits at y in the given fonts.
    function rowFits(dc as Graphics.Dc, y as Number, row as Row, nf as Graphics.FontDefinition,
            tf as Graphics.FontDefinition, uf as Graphics.FontDefinition, r as Number) as Boolean {
        return rowW(dc, row, nf, tf, uf) <= cwOf(dc, y, rowHalf(dc, row, nf, tf, uf), r);
    }

    function rowHalf(dc as Graphics.Dc, row as Row, nf as Graphics.FontDefinition,
            tf as Graphics.FontDefinition, uf as Graphics.FontDefinition) as Number {
        var h = band(dc, tf);
        for (var i = 0; i < row.n; i++) {
            var k = row.kind[i];
            if (k == T_NUM) {
                h = maxN(h, band(dc, nf));
            } else if (k == T_UNIT) {
                h = maxN(h, band(dc, uf));
            }
        }
        return h / 2;
    }

    function rowW(dc as Graphics.Dc, row as Row, nf as Graphics.FontDefinition,
            tf as Graphics.FontDefinition, uf as Graphics.FontDefinition) as Number {
        var w = 0;
        for (var i = 0; i < row.n; i++) {
            w += tokW(dc, row, i, nf, tf, uf);
            if (i > 0) {
                w += gap(dc, row.kind[i - 1], row.kind[i], nf, uf);
            }
        }
        return w;
    }

    function tokW(dc as Graphics.Dc, row as Row, i as Number, nf as Graphics.FontDefinition,
            tf as Graphics.FontDefinition, uf as Graphics.FontDefinition) as Number {
        var k = row.kind[i];
        if (k == T_TXT || k == T_MARK) {
            return dc.getTextWidthInPixels(row.txt[i], tf);
        }
        if (k == T_NUM) {
            return dc.getTextWidthInPixels(row.txt[i], nf);
        }
        if (k == T_UNIT) {
            return dc.getTextWidthInPixels(row.txt[i], uf);
        }
        if (k == T_TIMES) {
            return inkH(dc, nf) * 32 / 100;
        }
        if (k == T_CHEV) {
            return 2 * chevA(dc, nf);
        }
        if (k == T_DOTS) {
            return 8 * dotR(dc, tf);
        }
        if (k == T_WATCH) {
            return dc.getFontHeight(tf) * 11 / 20;
        }
        return dc.getFontHeight(tf) * 2 / 5; // T_HEART, T_CHECK
    }

    // The gap between two tokens in reading order: a number and its unit sit close, the "×"
    // has room on both sides, the chevrons hug their number.
    function gap(dc as Graphics.Dc, a as Number, b as Number, nf as Graphics.FontDefinition,
            uf as Graphics.FontDefinition) as Number {
        if (a == T_MARK || b == T_MARK) {
            return maxN(2, dc.getHeight() / 150);
        }
        if (a == T_TIMES || b == T_TIMES) {
            return maxN(inkH(dc, nf) / 4, dc.getHeight() / 45);
        }
        if (b == T_CHEV || a == T_CHEV) {
            return maxN(inkH(dc, nf) * 15 / 100, dc.getHeight() / 70);
        }
        if ((a == T_NUM && b == T_UNIT) || (a == T_UNIT && b == T_NUM)) {
            return maxN(inkH(dc, uf) * 3 / 10, dc.getHeight() / 60);
        }
        return dc.getHeight() / 50;
    }

    // How far below a TEXT_JUSTIFY_VCENTER y the font's baseline is.
    function baseBelow(dc as Graphics.Dc, f as Graphics.FontDefinition) as Number {
        return Graphics.getFontAscent(f) - dc.getFontHeight(f) / 2;
    }

    function chevA(dc as Graphics.Dc, nf as Graphics.FontDefinition) as Number {
        return maxN(inkH(dc, nf) / 5, dc.getHeight() / 50);
    }

    function dotR(dc as Graphics.Dc, f as Graphics.FontDefinition) as Number {
        return maxN(2, inkH(dc, f) / 9);
    }

    // Draws a row already measured (total wide) centred at y.
    function drawRow(dc as Graphics.Dc, y as Number, row as Row, nf as Graphics.FontDefinition,
            tf as Graphics.FontDefinition, uf as Graphics.FontDefinition, total as Number, rtl as Boolean) as Void {
        var n = row.n;
        var x = dc.getWidth() / 2 - total / 2;
        var hn = inkH(dc, nf);
        // Units and words beside numbers of a bigger font sit on the numbers' baseline: a
        // centred line's baseline is its ascent minus half its height below y (the number
        // fonts carry much more room under the digits than the text fonts under the letters).
        var yUnit = y;
        if (nf != uf) {
            for (var i = 0; i < n; i++) {
                if (row.kind[i] == T_NUM) {
                    yUnit = y + baseBelow(dc, nf) - baseBelow(dc, uf);
                    break;
                }
            }
        }
        var jl = Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER;
        for (var v = 0; v < n; v++) {
            var i = rtl ? n - 1 - v : v;
            if (v > 0) {
                var p = rtl ? i + 1 : i - 1;
                x += rtl ? gap(dc, row.kind[i], row.kind[p], nf, uf) : gap(dc, row.kind[p], row.kind[i], nf, uf);
            }
            var k = row.kind[i];
            var c = row.col[i];
            var w = tokW(dc, row, i, nf, tf, uf);
            dc.setColor(c, Graphics.COLOR_TRANSPARENT);
            if (k == T_TXT || k == T_MARK) {
                dc.drawText(x, y, tf, row.txt[i], jl);
            } else if (k == T_NUM) {
                dc.drawText(x, y, nf, row.txt[i], jl);
            } else if (k == T_UNIT) {
                dc.drawText(x, yUnit, uf, row.txt[i], jl);
            } else if (k == T_TIMES) {
                times(dc, x, y, w, c);
            } else if (k == T_CHEV) {
                chevrons(dc, x + w / 2, y, w / 2, hn, c);
            } else if (k == T_HEART) {
                heart(dc, x + w / 2, y, w / 2, c);
            } else if (k == T_WATCH) {
                stopwatch(dc, x + w / 2, y, w / 2, c);
            } else if (k == T_DOTS) {
                var dr = dotR(dc, tf);
                dots(dc, x, y + inkH(dc, tf) / 2 - dr, dr, row.txt[i].equals("~") ? animStep + 1 : 3, c, DIM);
            } else if (k == T_CHECK) {
                checkIcon(dc, x, y, w, c);
            }
            x += w;
        }
    }

    // The "×": two crossed lines, s wide, centred on y.
    function times(dc as Graphics.Dc, x as Number, y as Number, s as Number, color as Number) as Void {
        var h = s / 2;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(maxN(2, dc.getHeight() / 150));
        dc.drawLine(x, y - h, x + s, y + h);
        dc.drawLine(x, y + h, x + s, y - h);
        dc.setPenWidth(1);
    }

    // The UP / DOWN pair (▲ over ▼) of half-width a, centred at (x, y), beside a number hn tall.
    function chevrons(dc as Graphics.Dc, x as Number, y as Number, a as Number, hn as Number, color as Number) as Void {
        var b = a * 6 / 10;
        var dy = b + maxN(3, hn / 10);
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(maxN(3, dc.getHeight() / 120));
        chevron(dc, x, y - dy, a, b, true);
        chevron(dc, x, y + dy, a, b, false);
        dc.setPenWidth(1);
    }

    // Three dots of radius dr from x, centred on yc; the first `lit` in `color`, the others `dim`.
    function dots(dc as Graphics.Dc, x as Number, yc as Number, dr as Number, lit as Number,
            color as Number, dim as Number) as Void {
        for (var i = 0; i < 3; i++) {
            dc.setColor(i < lit ? color : dim, Graphics.COLOR_TRANSPARENT);
            dc.fillCircle(x + dr + 3 * dr * i, yc, dr);
        }
    }

    // ---- Lines with an icon, the action line, the keys -------------------------------

    // An icon and a text centred on the axis at y, the icon first in reading order (right of
    // the text in Hebrew), in the first of `fonts` that fits; at the last, without the icon
    // when it still does not fit. Never cut.
    function iconLine(dc as Graphics.Dc, y as Number, r as Number, icon as Number, text as String,
            fonts as Array<Graphics.FontDefinition>, color as Number, rtl as Boolean) as Void {
        var n = fonts.size();
        var font = fonts[n - 1];
        var iw = 0;
        var gp = 0;
        var tw = 0;
        for (var i = 0; i <= n; i++) {
            font = fonts[i < n ? i : n - 1];
            var ic = i < n ? icon : IC_NONE;
            iw = ic == IC_NONE ? 0 : dc.getFontHeight(font) * 2 / 5;
            gp = ic == IC_NONE ? 0 : dc.getHeight() / 45;
            tw = dc.getTextWidthInPixels(text, font);
            if (iw + gp + tw <= cw(dc, font, y, r) || i == n) {
                break;
            }
        }
        var total = iw + gp + tw;
        var x0 = dc.getWidth() / 2 - total / 2;
        var xt = rtl ? x0 : x0 + iw + gp;
        var xi = rtl ? x0 + tw + gp : x0;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.drawText(xt, y, font, text, Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER);
        if (iw > 0) {
            if (icon == IC_PLAY) {
                playIcon(dc, xi, y, iw, color);
            } else if (icon == IC_CHECK) {
                checkIcon(dc, xi, y, iw, color);
            } else if (icon == IC_PAUSE) {
                pauseIcon(dc, xi, y, iw, color);
            }
        }
    }

    // The bottom action line (y 0.83): what START does now, in its colour, and the START key's
    // arc in the same colour. r: the text radius of the screen (a ring narrows it).
    function action(dc as Graphics.Dc, icon as Number, text as String, color as Number, r as Number,
            rtl as Boolean) as Void {
        iconLine(dc, (dc.getHeight() * 0.83).toNumber(), r, icon, text,
            [Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>, color, rtl);
        keyArc(dc, K_START, color);
    }

    // The point at radius rr from the centre towards a key (into Ui.pt).
    function at(dc as Graphics.Dc, angle as Number, rr as Number) as Array<Number> {
        var cx = dc.getWidth() / 2;
        var cy = dc.getHeight() / 2;
        if (angle == K_UP) {
            pt[0] = cx - rr;
            pt[1] = cy;
            return pt;
        }
        var dx = rr * 866 / 1000;
        var dy = rr / 2;
        pt[0] = angle == K_DOWN ? cx - dx : cx + dx;
        pt[1] = angle == K_START ? cy - dy : cy + dy;
        return pt;
    }

    // The arc beside a key, on the bezel: key angle ± 8 degrees.
    function keyArc(dc as Graphics.Dc, angle as Number, color as Number) as Void {
        var h = dc.getHeight();
        var pen = maxN(4, h / 70);
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(pen);
        dc.drawArc(dc.getWidth() / 2, h / 2, h / 2 - pen / 2 - 2, Graphics.ARC_COUNTER_CLOCKWISE, angle - 8, angle + 8);
        dc.setPenWidth(1);
    }

    // The menu's scroll mark, by UP and DOWN on the left of the bezel: a dim track over 50°
    // around 9 o'clock and, on it, the part of the list the window shows (its top up).
    function scrollArc(dc as Graphics.Dc, top as Number, m as Number, n as Number) as Void {
        var h = dc.getHeight();
        var pen = maxN(3, h / 100);
        var rr = h / 2 - maxN(4, h / 70) / 2 - 2;
        var a0 = 155;
        var span = 50;
        dc.setPenWidth(pen);
        dc.setColor(DIM, Graphics.COLOR_TRANSPARENT);
        dc.drawArc(dc.getWidth() / 2, h / 2, rr, Graphics.ARC_COUNTER_CLOCKWISE, a0, a0 + span);
        dc.setColor(INK2, Graphics.COLOR_TRANSPARENT);
        dc.drawArc(dc.getWidth() / 2, h / 2, rr, Graphics.ARC_COUNTER_CLOCKWISE,
            a0 + span * top / n, a0 + span * (top + m) / n);
        dc.setPenWidth(1);
    }

    // The bezel glyph box size (↶ at BACK, ▶| at DOWN) and its centre radius: inside the ring
    // on a ring screen.
    function glyphG(dc as Graphics.Dc) as Number {
        return dc.getHeight() / 20;
    }

    function glyphR(dc as Graphics.Dc, ring as Boolean) as Number {
        var h = dc.getHeight();
        if (ring) {
            return h / 2 - 12 - h / 42 - 6 - glyphG(dc) / 2;
        }
        return h / 2 - 34 * h / 454;
    }

    // The glyph's keep-out box at a key.
    function glyphBox(dc as Graphics.Dc, angle as Number, ring as Boolean) as Array<Number> {
        var p = at(dc, angle, glyphR(dc, ring));
        var g = glyphG(dc) / 2 + 2;
        return [p[0] - g, p[1] - g, p[0] + g, p[1] + g] as Array<Number>;
    }

    // Undo (↶): an arrow turning back, at a key.
    function undoGlyph(dc as Graphics.Dc, angle as Number, ring as Boolean, color as Number) as Void {
        var p = at(dc, angle, glyphR(dc, ring));
        undoAt(dc, p[0], p[1], color);
    }

    // The undo arrow centred at (x0, y0), in a box of glyphG.
    function undoAt(dc as Graphics.Dc, x0 as Number, y0 as Number, color as Number) as Void {
        var x = x0 + 2;
        var y = y0 + 2;
        var h = dc.getHeight();
        var rr = h / 50;
        var k = rr * 6 / 10;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(maxN(3, h / 150));
        dc.drawArc(x, y, rr, Graphics.ARC_COUNTER_CLOCKWISE, 330, 180);
        dc.drawLine(x - rr, y + k, x - rr - k, y - 1);
        dc.drawLine(x - rr, y + k, x - rr + k, y - 1);
        dc.setPenWidth(1);
    }

    // Skip (▶|): a triangle and a bar, at a key.
    function skipGlyph(dc as Graphics.Dc, angle as Number, ring as Boolean, color as Number) as Void {
        var p = at(dc, angle, glyphR(dc, ring));
        skipAt(dc, p[0], p[1], color);
    }

    // The skip mark centred at (xc, yc), in a box of glyphG.
    function skipAt(dc as Graphics.Dc, xc as Number, yc as Number, color as Number) as Void {
        var g = glyphG(dc);
        var w = g * 6 / 10;
        var x0 = xc - g / 2 + 1;
        playIcon(dc, x0, yc, w, color);
        var bw = maxN(3, g / 6);
        dc.fillRoundedRectangle(x0 + w + 2, yc - w * 6 / 10, bw, w * 12 / 10 + 1, 1);
    }

    // The menu sign beside UP: three short lines at 9 o'clock, at least 18 px each way,
    // `inset` px in from the edge. Its box.
    function menuSignBox(dc as Graphics.Dc, inset as Number) as Array<Number> {
        var h = dc.getHeight();
        var w = h / 20 < 18 ? 18 : h / 20;
        var step = h / 50 < 8 ? 8 : h / 50;
        var cy = h / 2;
        return [inset, cy - step - 2, inset + w, cy + step + 2] as Array<Number>;
    }

    function menuSign(dc as Graphics.Dc, box as Array<Number>, color as Number) as Void {
        var cy = (box[1] + box[3]) / 2;
        var step = (box[3] - box[1] - 4) / 2;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        for (var k = -1; k <= 1; k++) {
            dc.fillRoundedRectangle(box[0], cy + k * step - 1, box[2] - box[0], 3, 1);
        }
    }

    // ---- Icons ---------------------------------------------------------------------

    // A filled triangle pointing right, w wide, centred on yc.
    function playIcon(dc as Graphics.Dc, x0 as Number, yc as Number, w as Number, color as Number) as Void {
        var hh = w * 6 / 10;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(1);
        for (var i = 0; i <= w; i++) {
            var a = hh * (w - i) / w;
            dc.drawLine(x0 + i, yc - a, x0 + i, yc + a + 1);
        }
    }

    // A check w wide; its ink is 0.8 w tall plus the pen.
    function checkIcon(dc as Graphics.Dc, x0 as Number, yc as Number, w as Number, color as Number) as Void {
        var pen = w / 5;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(pen < 3 ? 3 : pen);
        var k = w * 2 / 5;
        dc.drawLine(x0, yc, x0 + k, yc + k);
        dc.drawLine(x0 + k, yc + k, x0 + w, yc - k);
        dc.setPenWidth(1);
    }

    // Pause: two bars, each a third of w, a third apart.
    function pauseIcon(dc as Graphics.Dc, x0 as Number, yc as Number, w as Number, color as Number) as Void {
        var bw = maxN(2, w / 3);
        var hh = w * 6 / 10;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.fillRoundedRectangle(x0, yc - hh, bw, 2 * hh + 1, 1);
        dc.fillRoundedRectangle(x0 + w - bw, yc - hh, bw, 2 * hh + 1, 1);
    }

    // The ring: the track, then the arc clockwise from 12 o'clock for `frac` of the circle.
    function ring(dc as Graphics.Dc, frac as Float, color as Number) as Void {
        var h = dc.getHeight();
        var cx = dc.getWidth() / 2;
        var pen = h / 42;
        var rr = h / 2 - 12 - pen / 2;
        dc.setPenWidth(pen);
        dc.setColor(TRACK, Graphics.COLOR_TRANSPARENT);
        dc.drawCircle(cx, h / 2, rr);
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        if (frac >= 0.999) {
            dc.drawCircle(cx, h / 2, rr);
        } else {
            var sweep = (frac * 360.0).toNumber();
            if (sweep >= 1) {
                var end = 90 - sweep;
                if (end < 0) {
                    end += 360;
                }
                dc.drawArc(cx, h / 2, rr, Graphics.ARC_CLOCKWISE, 90, end);
            }
        }
        dc.setPenWidth(1);
    }

    // The status row: the time of day (when the owner shows it), the red dot while the watch
    // records and the hollow amber ring while a press waits for the phone (when the owner shows
    // the sync dot). With the time the dots sit on either side of it, else at the centre.
    function status(dc as Graphics.Dc, y as Number, rec as Boolean, late as Boolean) as Void {
        var h = dc.getHeight();
        var cx = dc.getWidth() / 2;
        var rd = h / 64 + 1;
        var half = timeRow(dc, y);
        if (rec) {
            dc.setColor(DANGER, Graphics.COLOR_TRANSPARENT);
            dc.fillCircle(half > 0 ? cx - dotOff(dc, half) : cx, y, rd);
        }
        if ((late && fieldOn(F_SYNC)) || forceLate) {
            dc.setColor(WARN, Graphics.COLOR_TRANSPARENT);
            dc.setPenWidth(2);
            var x = rec ? cx + h / 24 : cx;
            if (half > 0) {
                x = cx + dotOff(dc, half);
            }
            dc.drawCircle(x, y, rd);
            dc.setPenWidth(1);
        }
    }

    // The time of day centred at y, XTINY in INK2, when the owner shows it (D55): returns its
    // half width, 0 when it is not drawn. The digits sit on the dots' centre line.
    function timeRow(dc as Graphics.Dc, y as Number) as Number {
        if (!fieldOn(F_TIME)) {
            return 0;
        }
        var f = Graphics.FONT_XTINY;
        var t = timeOfDay();
        dc.setColor(INK2, Graphics.COLOR_TRANSPARENT);
        dc.drawText(dc.getWidth() / 2, y + digitShift(dc, f), f, t, Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER);
        return dc.getTextWidthInPixels(t, f) / 2;
    }

    // How far a VCENTER line of digits in f is moved so the digits' middle is at y: the text
    // fonts keep room under the baseline that digits never use.
    function digitShift(dc as Graphics.Dc, f as Graphics.FontDefinition) as Number {
        return inkH(dc, f) / 2 - baseBelow(dc, f);
    }

    // A dot's distance from the centre beside a time half wide.
    function dotOff(dc as Graphics.Dc, half as Number) as Number {
        var h = dc.getHeight();
        return half + h / 45 + h / 64 + 1;
    }

    // "18:42", or "6:42" when the watch keeps a 12-hour clock (no am / pm: it is small and
    // quiet, and the hour is not in doubt at the gym).
    function timeOfDay() as String {
        var c = System.getClockTime();
        var hr = c.hour;
        if (forceH12 || !System.getDeviceSettings().is24Hour) {
            hr = hr % 12;
            if (hr == 0) {
                hr = 12;
            }
        }
        return hr.toString() + ":" + c.min.format("%02d");
    }

    // The minute of the day: the views redraw when it changes (the time of day is shown).
    function minuteNow() as Number {
        var c = System.getClockTime();
        return c.hour * 60 + c.min;
    }

    function fieldOn(f as Number) as Boolean {
        for (var i = 0; i < fields.size(); i++) {
            if (fields[i] == f) {
                return true;
            }
        }
        return false;
    }

    // The phone's `wf` (codes 1-9 in the owner's order, unknown codes dropped), kept for the
    // next start, tennis and the idle screen, which no state reaches with it.
    function setFields(list as Array<Number>) as Void {
        var out = [] as Array<Number>;
        for (var i = 0; i < list.size(); i++) {
            var f = list[i];
            if (f >= F_TIME && f <= F_SYNC && !inList(out, f)) {
                out.add(f);
            }
        }
        var same = out.size() == fields.size();
        for (var j = 0; same && j < out.size(); j++) {
            same = out[j] == fields[j];
        }
        if (same) {
            return;
        }
        fields = out;
        try {
            Application.Storage.setValue("wf", out);
        } catch (e) {
        }
    }

    // At start: the fields of the last workout (the default until a phone sends them).
    function loadFields() as Void {
        try {
            var v = Application.Storage.getValue("wf");
            if (v instanceof Lang.Array) {
                var out = [] as Array<Number>;
                for (var i = 0; i < v.size(); i++) {
                    var f = v[i];
                    if (f instanceof Lang.Number && f >= F_TIME && f <= F_SYNC && !inList(out, f)) {
                        out.add(f);
                    }
                }
                fields = out;
            }
        } catch (e) {
        }
    }

    function inList(list as Array<Number>, f as Number) as Boolean {
        for (var i = 0; i < list.size(); i++) {
            if (list[i] == f) {
                return true;
            }
        }
        return false;
    }

    // The rest's count with its total beside it, smaller ("1:22 / 2:00", requests §9, D57):
    // the count in the first of `fonts` where both fit the width at y, the total in `small`
    // on the digits' baseline. Numbers read left to right in both languages. Without a total,
    // the count alone (as textRow).
    function countRow(dc as Graphics.Dc, y as Number, r as Number, count as String, total as String,
            fonts as Array<Graphics.FontDefinition>, small as Graphics.FontDefinition, color as Number,
            totalColor as Number) as Void {
        if (total.length() == 0) {
            textRow(dc, y, r, count, fonts, color, false, false);
            return;
        }
        var tail = "/ " + total;
        var n = fonts.size();
        var f = fonts[n - 1];
        var gp = dc.getHeight() / 45;
        var wc = 0;
        var wt = dc.getTextWidthInPixels(tail, small);
        for (var i = 0; i < n; i++) {
            f = fonts[i];
            wc = dc.getTextWidthInPixels(count, f);
            if (wc + gp + wt <= cw(dc, f, y, r)) {
                break;
            }
        }
        var x0 = dc.getWidth() / 2 - (wc + gp + wt) / 2;
        var jl = Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.drawText(x0, y, f, count, jl);
        dc.setColor(totalColor, Graphics.COLOR_TRANSPARENT);
        dc.drawText(x0 + wc + gp, y + baseBelow(dc, f) - baseBelow(dc, small), small, tail, jl);
    }

    // "- -": two bars for a count not known yet, centred on the axis at y, for digits hn tall.
    function bars(dc as Graphics.Dc, y as Number, hn as Number, color as Number) as Void {
        var bw = hn / 2;
        var pen = maxN(4, dc.getHeight() / 60);
        var gp = hn * 3 / 10;
        var x0 = dc.getWidth() / 2 - bw - gp / 2;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.fillRoundedRectangle(x0, y - pen / 2, bw, pen, pen / 2);
        dc.fillRoundedRectangle(x0 + bw + gp, y - pen / 2, bw, pen, pen / 2);
    }

    // The highlight of a list row: w wide, ht tall, centred on the axis at y.
    function pill(dc as Graphics.Dc, y as Number, w as Number, ht as Number) as Void {
        dc.setColor(TRACK, Graphics.COLOR_TRANSPARENT);
        dc.fillRoundedRectangle(dc.getWidth() / 2 - w / 2, y - ht / 2, w, ht, ht / 2);
    }

    // The box of a word beside a key: from the verb radius inwards, `dy` lower, at most maxW.
    function verbBox(dc as Graphics.Dc, angle as Number, text as String, font as Graphics.FontDefinition,
            dy as Number, maxW as Number) as Array<Number> {
        var h = dc.getHeight();
        var p = at(dc, angle, h / 2 - 64 * h / 454);
        var y = p[1] + dy;
        var w = dc.getTextWidthInPixels(text, font);
        if (w > maxW) {
            w = maxW;
        }
        var hb = band(dc, font) / 2;
        if (p[0] < dc.getWidth() / 2) {
            return [p[0], y - hb, p[0] + w, y + hb] as Array<Number>;
        }
        return [p[0] - w, y - hb, p[0], y + hb] as Array<Number>;
    }
}

// A row of tokens (Ui.flow): what each one says, what kind it is and its colour, in reading
// order. Fixed arrays, filled again for every frame: nothing is allocated but the texts.
class Row {
    var n as Number = 0;
    var txt as Array<String>;
    var kind as Array<Number>;
    var col as Array<Number>;

    function initialize() {
        txt = ["", "", "", "", "", "", "", "", "", "", "", ""] as Array<String>;
        kind = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0] as Array<Number>;
        col = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0] as Array<Number>;
    }

    function reset() as Row {
        n = 0;
        return self;
    }

    function put(t as String, k as Number, c as Number) as Row {
        if (n < txt.size()) {
            txt[n] = t;
            kind[n] = k;
            col[n] = c;
            n += 1;
        }
        return self;
    }

    // The row ends before token `from`.
    function cutAt(from as Number) as Void {
        if (from < n) {
            n = from;
        }
    }
}
