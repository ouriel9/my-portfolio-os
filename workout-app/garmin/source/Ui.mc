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

    // Kept clear on both sides of every text line.
    const PAD = 6;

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

    // Room for a line of font f centred at (x, y); x off-centre loses width on both sides.
    function roomFor(dc as Graphics.Dc, f as Graphics.FontDefinition, x as Number, y as Number, r as Number) as Number {
        var half = band(dc, f) / 2;
        return room(dc.getHeight() / 2, r, y - half, y + half) - 2 * absN(x - dc.getWidth() / 2);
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
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.drawText(x, y, font, fit(dc, text, font, maxW),
            Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER);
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
            if (dc.getTextWidthInPixels(text, f) <= roomFor(dc, f, x, y1, r)) {
                dc.setColor(color, Graphics.COLOR_TRANSPARENT);
                dc.drawText(x, y1, f, text, just);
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
                    dc.setColor(color, Graphics.COLOR_TRANSPARENT);
                    dc.drawText(x, yA, f, a, just);
                    dc.drawText(x, yB, f, fit(dc, b, f, w2), just);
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
