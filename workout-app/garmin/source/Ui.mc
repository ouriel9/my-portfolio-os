import Toybox.Graphics;
import Toybox.Lang;
import Toybox.Math;

// Colours and drawing helpers for a round AMOLED screen. Every text line is fitted
// to the width of the circle at its own height, so nothing is cut by the edge.
module Ui {
    // Mostly black; one accent (Spotter's yellow); text in three greys.
    const BG = 0x000000;
    const INK = 0xF0EEEA;
    const INK2 = 0xB4B0AC;
    const INK3 = 0x8A8480;
    const ACCENT = 0xF6D236;
    const TRACK = 0x2E2A27;
    const DANGER = 0xF45249;
    const GO = 0x4CC779;     // GO: the next set is due (V3-WORKOUT-UX §2.8)

    // Kept clear on both sides of every text line.
    const PAD = 6;

    // Boxes no text may cover, each [left, top, right, bottom]: the menu sign beside UP and
    // the START hint's label (V3-WORKOUT-UX, owner directive 2). The view sets them before
    // it draws a frame; a text row they cross is narrowed on their side and nudged off them.
    var _keepOut as Array<Array<Number> > = [] as Array<Array<Number> >;

    function setKeepOut(boxes as Array<Array<Number> >) as Void {
        _keepOut = boxes;
    }

    function absN(n as Number) as Number {
        return n < 0 ? -n : n;
    }

    function isNumberFont(f as Graphics.FontDefinition) as Boolean {
        return f == Graphics.FONT_NUMBER_MILD || f == Graphics.FONT_NUMBER_MEDIUM
            || f == Graphics.FONT_NUMBER_HOT || f == Graphics.FONT_NUMBER_THAI_HOT;
    }

    // Height the glyphs of a font really cover. A font's line box has padding;
    // the number fonts have more of it (digits only, no descenders).
    function band(dc as Graphics.Dc, f as Graphics.FontDefinition) as Number {
        var fh = dc.getFontHeight(f);
        return isNumberFont(f) ? fh * 72 / 100 : fh * 86 / 100;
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

    // The free stretch [lo, hi] of a text row in font f at y: the circle of radius r across
    // the font's band, PAD in from both ends, and clear of every keep-out box the band crosses.
    function span(dc as Graphics.Dc, f as Graphics.FontDefinition, y as Number, r as Number) as Array<Number> {
        var cx = dc.getWidth() / 2;
        var half = band(dc, f) / 2;
        var top = y - half;
        var bottom = y + half;
        var w = room(dc.getHeight() / 2, r, top, bottom);
        var lo = cx - w / 2;
        var hi = cx + w / 2;
        for (var i = 0; i < _keepOut.size(); i++) {
            var b = _keepOut[i];
            if (b[1] < bottom && b[3] > top) {
                if (b[0] + b[2] < 2 * cx) {
                    if (b[2] + PAD > lo) {
                        lo = b[2] + PAD;
                    }
                } else if (b[0] - PAD < hi) {
                    hi = b[0] - PAD;
                }
            }
        }
        return [lo, hi > lo ? hi : lo] as Array<Number>;
    }

    // Where a line w pixels wide is centred in the stretch sp: the screen's centre, moved
    // just enough to keep it off a keep-out box.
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

    // `text`, shortened with an ellipsis until it is at most maxW pixels wide.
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

    // `text` centred on y1: on one line when it fits, else on two lines one font
    // height apart (as the firmware spaces lines), broken at a space. Each font,
    // largest first, gets both tries before the next one: two big lines read
    // better at a glance than one small line. In the smallest font the second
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

    // The space to break `text` at: the part before it fits maxA, the part after
    // it fits maxB, and the longer of the two is as short as it can be (even
    // lines). When no space gives that and `longTail` is set, the last space whose
    // first part fits (the second line gets shortened). -1 when nothing works.
    function breakAt(dc as Graphics.Dc, text as String, f as Graphics.FontDefinition,
            maxA as Number, maxB as Number, longTail as Boolean) as Number {
        var chars = text.toCharArray();
        var cut = -1;
        var best = 0;
        var last = -1;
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
                var worst = wa > wb ? wa : wb;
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

    // The menu sign beside UP (owner directive 2): three short lines at the left edge, at
    // 9 o'clock, at least 18 px each way, `inset` px in from the edge. Its box.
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

    // The START hint's label (owner directive 2): what START does now, in the accent colour,
    // inside the START arc at 30 degrees, its far corner `inner` px from the centre (inside
    // the arc, or inside the rest ring). Its box.
    function startLabelBox(dc as Graphics.Dc, label as String, inner as Number) as Array<Number> {
        var cx = dc.getWidth() / 2;
        var cy = dc.getHeight() / 2;
        var half = band(dc, Graphics.FONT_XTINY) / 2;
        var yl = cy - inner / 2;
        var dy = inner / 2 + half;
        var xr = cx + Math.sqrt((inner * inner - dy * dy).toFloat()).toNumber();
        var w = dc.getTextWidthInPixels(label, Graphics.FONT_XTINY);
        return [xr - w, yl - half, xr, yl + half] as Array<Number>;
    }

    function startLabel(dc as Graphics.Dc, label as String, box as Array<Number>, color as Number) as Void {
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.drawText(box[2], (box[1] + box[3]) / 2, Graphics.FONT_XTINY, label,
            Graphics.TEXT_JUSTIFY_RIGHT | Graphics.TEXT_JUSTIFY_VCENTER);
    }

    // The START arc's inner edge: what sits inside it stays this far from the centre.
    function startCueInner(dc as Graphics.Dc) as Number {
        var pen = dc.getHeight() / 70;
        return dc.getHeight() / 2 - 2 - (pen < 4 ? 4 : pen);
    }

    // The START button sits at about 30 degrees (2 o'clock) on the bezel.
    function startCue(dc as Graphics.Dc, color as Number) as Void {
        var cx = dc.getWidth() / 2;
        var cy = dc.getHeight() / 2;
        var pen = dc.getHeight() / 70;
        if (pen < 4) {
            pen = 4;
        }
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(pen);
        dc.drawArc(cx, cy, cy - pen / 2 - 2, Graphics.ARC_COUNTER_CLOCKWISE, 22, 38);
        dc.setPenWidth(1);
    }
}
