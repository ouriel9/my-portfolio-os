import Toybox.Graphics;
import Toybox.Lang;
import Toybox.System;
import Toybox.Time;
import Toybox.WatchUi;

// The tennis screens (design §2.4), drawn from what TennisRun caches after each press, so a
// frame is layout only. Positions are fractions of the screen height, as in MainView.
//
// The visual language (design §2.3): green for me and for go / success, ink for the
// opponent, sky blue for rest and pause, amber for warnings, red for errors and the rec dot,
// greys for what is secondary. Each screen has one bottom action line (y 0.83) saying what
// START does, and the START key's bezel arc in the same colour; on PLAY the serve takes that
// line, and the bezel carries the four keys (UP green, DOWN white, BACK undo, START menu).
//
// Numbers never go through bidi: a score of several sets is drawn as separate tokens, left
// to right in both languages (flow), and every icon (play, check, heart, undo, menu) is
// drawn, not a font glyph.
class TennisView extends WatchUi.View {
    // A row that cannot be chosen; the undo sign with nothing to undo.
    const DIM = 0x45403C;
    // Icons of an action line.
    const IC_NONE = 0;
    const IC_PLAY = 1;
    const IC_CHECK = 2;

    private var _h as Number = 454;
    private var _w as Number = 454;
    private var _cx as Number = 227;
    private var _cy as Number = 227;
    private var _rtl as Boolean = false;
    private var _row as Row;
    private var _tHalf as Number = 0; // half the width of the time of day this frame (0: none)

    // Font ladders, largest first: a line takes the first one that fits.
    private var _fTop as Array<Graphics.FontDefinition> =
        [Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fTitle as Array<Graphics.FontDefinition> =
        [Graphics.FONT_MEDIUM, Graphics.FONT_SMALL, Graphics.FONT_TINY] as Array<Graphics.FontDefinition>;
    private var _fBig as Array<Graphics.FontDefinition> =
        [Graphics.FONT_LARGE, Graphics.FONT_MEDIUM] as Array<Graphics.FontDefinition>;
    private var _fSmall as Array<Graphics.FontDefinition> =
        [Graphics.FONT_SMALL, Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fTiny as Array<Graphics.FontDefinition> =
        [Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fCap as Array<Graphics.FontDefinition> =
        [Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>;
    private var _fMed as Array<Graphics.FontDefinition> = [Graphics.FONT_MEDIUM] as Array<Graphics.FontDefinition>;
    private var _fTwo as Array<Graphics.FontDefinition> =
        [Graphics.FONT_SMALL, Graphics.FONT_TINY] as Array<Graphics.FontDefinition>;

    function initialize() {
        View.initialize();
        _row = new Row();
    }

    // Session's timer ticks the match (TennisRun.tick), shown or not.
    function onShow() as Void {
        TennisRun.shownChanged(true);
    }

    function onHide() as Void {
        TennisRun.shownChanged(false);
    }

    function onUpdate(dc as Graphics.Dc) as Void {
        _h = dc.getHeight();
        _w = dc.getWidth();
        _cx = _w / 2;
        _cy = _h / 2;
        dc.setColor(Ui.BG, Ui.BG);
        dc.clear();
        if (dc has :setAntiAlias) {
            dc.setAntiAlias(true);
        }
        var t = TennisRun.txt();
        _rtl = t.rtl;
        var now = System.getTimer();
        Ui.setKeepOut([] as Array<Array<Number> >);
        // The time of day at the top centre, as on every screen of the app (D55); the rec dot
        // moves beside it.
        _tHalf = Ui.timeRow(dc, y(0.085));
        var sc = TennisRun.screen;
        if (sc == TennisMap.SC_SETUP) {
            drawSetup(dc, t);
        } else if (sc == TennisMap.SC_FORMAT) {
            drawFormat(dc, t);
        } else if (sc == TennisMap.SC_PLAY) {
            drawPlay(dc, t, now);
        } else if (sc == TennisMap.SC_MENU) {
            drawMenu(dc, t);
        } else if (sc == TennisMap.SC_CONFIRM) {
            drawConfirm(dc, t);
        } else if (sc == TennisMap.SC_PAUSED) {
            drawPaused(dc, t);
        } else if (sc == TennisMap.SC_RESULT) {
            drawResult(dc, t);
        } else if (sc == TennisMap.SC_SAVED) {
            drawSaved(dc, t, now);
        } else if (sc == TennisMap.SC_RESTORE) {
            drawRestore(dc, t);
        } else {
            drawFail(dc, t);
        }
        Ui.setKeepOut([] as Array<Array<Number> >);
        // A match the app reopened straight into (D58) clears the crash guard on its first frame,
        // as RESTORE's does.
        TennisRun.restoreDrawn();
    }

    // ---- Screens ---------------------------------------------------------------

    // SETUP: who serves first. "Me" and "Opponent" sit beside their keys (the main action);
    // START opens the format list.
    private function drawSetup(dc as Graphics.Dc, t as TennisTxt) as Void {
        var r = _cy - 12;
        var vib = TennisFeedback.vibeOn();
        Ui.line(dc, _cx, y(0.165), r, vib ? t.title : t.vibeOff, _fTop, vib ? Ui.INK2 : Ui.WARN);
        var dbl = TennisRun.form[TennisRun.FR_TYPE] != 0;
        var mine = dbl ? t.us : t.meWord;
        var theirs = dbl ? t.them : t.opp;
        var f = Graphics.FONT_SMALL;
        var bMe = verbBox(dc, TennisMap.K_UP, mine, f, _h / 24);
        var bOpp = verbBox(dc, TennisMap.K_DOWN, theirs, f, angle(TennisMap.K_DOWN) == 210 ? _h / 24 : 0);
        Ui.setKeepOut([bMe, bOpp] as Array<Array<Number> >);
        Ui.line(dc, _cx, y(0.265), r, t.whoServes, _fTitle, Ui.INK);
        // The format in two lines of one size: the larger one when both fit it.
        var fl = TennisRun.formatLines();
        var y1 = y(0.365);
        var y2 = y(0.445);
        var ff = Graphics.FONT_TINY;
        if (dc.getTextWidthInPixels(fl[0], ff) > Ui.roomFor(dc, ff, _cx, y1, r)
                || dc.getTextWidthInPixels(fl[1], ff) > Ui.roomFor(dc, ff, _cx, y2, r)) {
            ff = Graphics.FONT_XTINY;
        }
        var fs = [ff] as Array<Graphics.FontDefinition>;
        Ui.line(dc, _cx, y1, r, fl[0], fs, Ui.INK2);
        Ui.line(dc, _cx, y2, r, fl[1], fs, Ui.INK2);
        Ui.setKeepOut([] as Array<Array<Number> >);
        keyArc(dc, TennisMap.K_UP, Ui.GO);
        keyArc(dc, TennisMap.K_DOWN, Ui.INK);
        drawVerb(dc, bMe, mine, f, Ui.GO, false);
        drawVerb(dc, bOpp, theirs, f, Ui.INK, false);
        action(dc, IC_PLAY, t.changeFormat, Ui.INK2);
    }

    // FORMAT: six rows, label and value apart; the highlighted one on a pill.
    private function drawFormat(dc as Graphics.Dc, t as TennisTxt) as Void {
        var r = _cy - 12;
        Ui.line(dc, _cx, y(0.165), r, t.format, _fTop, Ui.INK2);
        var form = TennisRun.form;
        var labels = [t.rowSets, t.rowScoring, t.rowTb, t.rowFinal, t.rowType, t.rowWrist] as Array<String>;
        var values = [
            form[TennisRun.FR_SETS] == 3 ? t.bestOf3 : t.oneSet,
            form[TennisRun.FR_AD] != 0 ? t.ad : t.noAd,
            form[TennisRun.FR_TB] != 0 ? t.yes : t.no,
            form[TennisRun.FR_FINAL] != 0 ? t.finalTb : t.finalFull,
            form[TennisRun.FR_TYPE] != 0 ? t.doubles : t.singles,
            form[TennisRun.FR_WRIST] != 0 ? t.rightWrist : t.leftWrist
        ] as Array<String>;
        // One size for every row: the larger one when all of them fit it.
        var font = Graphics.FONT_TINY;
        for (var i = 0; i < TennisRun.FORMAT_N; i++) {
            if (!pairFits(dc, y(0.25 + 0.097 * i), r, labels[i], values[i], font)) {
                font = Graphics.FONT_XTINY;
            }
        }
        for (var i = 0; i < TennisRun.FORMAT_N; i++) {
            var yy = y(0.25 + 0.097 * i);
            var on = i == TennisRun.sel;
            var off = i == TennisRun.FR_FINAL && form[TennisRun.FR_SETS] == 1;
            if (on) {
                pill(dc, yy, font, r);
            }
            pair(dc, yy, r, labels[i], values[i], font, off ? DIM : (on ? Ui.INK : Ui.INK2),
                off ? DIM : (on ? Ui.GO : Ui.INK));
        }
        action(dc, IC_PLAY, t.change, Ui.INK2);
    }

    // PLAY: the scoreboard; the key map over it when it shows.
    private function drawPlay(dc as Graphics.Dc, t as TennisTxt, now as Number) as Void {
        var km = TennisRun.keysShown(now);
        var ring = TennisRun.ends == TennisRun.EN_RING;
        if (ring) {
            drawRing(dc, TennisRun.ringFrac(now), TennisRun.SKY);
        }
        var r = ring ? _cy - 23 * _h / 454 : _cy - 12;
        if (!km) {
            drawBoard(dc);
        }
        if (km) {
            // The board steps aside for the words; the score stays readable on the top line.
            flow(dc, y(0.165), scoreItems(), _fTop, r, Ui.INK2, true);
        } else {
            TennisRun.computeTop(now);
            if (TennisRun.topIsTime) {
                var items = [Ui.clock(TennisRun.movingSecs(Time.now().value()))] as Array<String>;
                if (TennisRun.bpmNow > 0) {
                    items.add("·");
                    items.add("@h");
                    items.add(TennisRun.bpmNow.toString());
                }
                flow(dc, y(0.165), items, _fTop, r, Ui.INK3, false);
            } else {
                Ui.line(dc, _cx, y(0.165), r, TennisRun.topText, _fTop, TennisRun.topColor);
            }
        }
        Ui.line(dc, _cx, y(ring ? 0.805 : 0.83), r, km ? t.touchOff : TennisRun.serveLine(), _fTiny,
            km ? Ui.INK3 : Ui.INK2);
        keyArc(dc, TennisMap.K_UP, Ui.GO);
        keyArc(dc, TennisMap.K_DOWN, Ui.INK);
        // Inside the rest ring when it shows, so the glyphs never touch it.
        var gr = _cy - (ring ? 44 : 34) * _h / 454;
        undoGlyph(dc, TennisMap.K_BACK, gr, (TennisRun.flags() & TennisMap.FL_UNDO) != 0 ? Ui.INK2 : DIM);
        menuGlyph(dc, TennisMap.K_START, gr, Ui.INK2);
        if (km) {
            var dbl = TennisRun.fmt[Tennis.F_DBL] != 0;
            // The scoreboard steps aside for the words (3 s, or 5 s from the menu). The two at
            // 8 and 4 o'clock would share a row and read as one phrase ("Undo their point"):
            // the 4 o'clock one rises above its key, the 8 o'clock one sits on its arc. When
            // they would still crowd each other, both go down a size.
            var keys = [TennisMap.K_UP, TennisMap.K_DOWN, TennisMap.K_BACK, TennisMap.K_START] as Array<Number>;
            var words = [dbl ? t.kmUs : t.kmMe, dbl ? t.kmThem : t.kmOpp, t.kmUndo, t.kmMenu] as Array<String>;
            var colors = [Ui.GO, Ui.INK, Ui.INK2, Ui.INK2] as Array<Number>;
            var low = Graphics.FONT_SMALL;
            var lw = 0;
            for (var i = 0; i < 4; i++) {
                var a = angle(keys[i]);
                if (a == 210 || a == 330) {
                    lw += dc.getTextWidthInPixels(words[i], low);
                }
            }
            var pairRoom = 2 * (_cy - 64 * _h / 454) * 866 / 1000 - _h / 12;
            if (lw > pairRoom) {
                low = Graphics.FONT_TINY;
            }
            for (var i = 0; i < 4; i++) {
                var a = angle(keys[i]);
                var f = a == 210 || a == 330 ? low : Graphics.FONT_SMALL;
                var dy = a == 210 ? _h / 18 : (a == 330 ? -_h / 22 : 0);
                drawVerb(dc, verbBox(dc, keys[i], words[i], f, dy), words[i], f, colors[i], false);
            }
        }
        recDot(dc, !TennisRun.recOn);
    }

    // MENU: six rows; the bottom line says what START does with the highlighted one.
    // MENU: the main menu's drawing (MainView.drawMenu): a window of at most four rows that
    // follows the highlight, one font for every row, the pill, the scroll mark by UP and DOWN.
    private function drawMenu(dc as Graphics.Dc, t as TennisTxt) as Void {
        var r = _cy - 12;
        flow(dc, y(0.165), scoreItems(), _fTop, r, Ui.INK3, true);
        var items = [t.mnBack, t.mnSwap, t.mnPause, t.mnKeys, t.mnEnd, t.mnDelete] as Array<String>;
        var sel = TennisRun.sel;
        list(dc, items, sel, TennisRun.MI_DELETE, r);
        var del = sel == TennisRun.MI_DELETE;
        action(dc, del ? IC_NONE : IC_PLAY, items[sel], del ? Ui.DANGER : Ui.INK2);
        recDot(dc, false);
    }

    // A list as the main menu draws it; the row `danger` in red (-1: none).
    private function list(dc as Graphics.Dc, items as Array<String>, sel as Number, danger as Number,
            r as Number) as Void {
        var n = items.size();
        var m = n < MenuModel.VISIBLE ? n : MenuModel.VISIBLE;
        var top = MenuModel.first(sel, n);
        var f = Graphics.FONT_SMALL;
        for (var i = 0; i < n && f == Graphics.FONT_SMALL; i++) {
            var w = dc.getTextWidthInPixels(items[i], f);
            for (var j = 0; j < n; j++) {
                var k = i - MenuModel.first(j, n);
                if (k >= 0 && k < m && w > Ui.cw(dc, f, rowY(k, m), r)) {
                    f = Graphics.FONT_TINY;
                    break;
                }
            }
        }
        var pillH = Ui.inkH(dc, f) + 2 * (_h / 50);
        var just = Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER;
        for (var k = 0; k < m; k++) {
            var i = top + k;
            var yi = rowY(k, m);
            if (i == sel) {
                var w = dc.getTextWidthInPixels(items[i], f) + 2 * _h / 30;
                var maxW = Ui.cw(dc, f, yi, r) + 12;
                Ui.pill(dc, yi, w < maxW ? w : maxW, pillH);
            }
            dc.setColor(i == danger ? Ui.DANGER : (i == sel ? Ui.INK : Ui.INK2), Graphics.COLOR_TRANSPARENT);
            dc.drawText(_cx, yi, f, items[i], just);
        }
        if (m < n) {
            scrollArc(dc, top, m, n);
        }
    }

    // The y of row k of a window of m rows (MainView.menuY).
    private function rowY(k as Number, m as Number) as Number {
        return (_h * (0.495 + (k.toFloat() - (m - 1).toFloat() / 2.0) * 0.12)).toNumber();
    }

    // Ui.scrollArc by this wrist's UP and DOWN: the left of the bezel, or the right on the
    // right wrist; the list's top up on both.
    private function scrollArc(dc as Graphics.Dc, top as Number, m as Number, n as Number) as Void {
        if (TennisRun.wrist != TennisMap.W_RIGHT) {
            Ui.scrollArc(dc, top, m, n);
            return;
        }
        var pen = Ui.maxN(3, _h / 100);
        var rr = _h / 2 - Ui.maxN(4, _h / 70) / 2 - 2;
        var span = 50;
        var a1 = 25;
        dc.setPenWidth(pen);
        dc.setColor(Ui.DIM, Graphics.COLOR_TRANSPARENT);
        dc.drawArc(_cx, _cy, rr, Graphics.ARC_COUNTER_CLOCKWISE, a1 - span, a1);
        dc.setColor(Ui.INK2, Graphics.COLOR_TRANSPARENT);
        dc.drawArc(_cx, _cy, rr, Graphics.ARC_COUNTER_CLOCKWISE, a1 - span * (top + m) / n, a1 - span * top / n);
        dc.setPenWidth(1);
    }

    // CONFIRM: the redesign's drawn confirm (MainView.drawConfirm): the question with its "?"
    // as a token, "Cancel" beside BACK, what START does on the bottom line; end (green) or
    // delete (red).
    private function drawConfirm(dc as Graphics.Dc, t as TennisTxt) as Void {
        var r = _cy - 12;
        flow(dc, y(0.165), scoreItems(), _fTop, r, Ui.INK3, true);
        var end = TennisRun.confirm == TennisRun.CF_END;
        confirmTitle(dc, end ? t.cfEnd : t.cfDelete, r);
        if (!end) {
            Ui.textRow(dc, y(0.585), r, t.cfDeleteSub, _fCap, Ui.INK2, _rtl, false);
        }
        var p = at(TennisMap.K_BACK, _cy - 64 * _h / 454);
        dc.setColor(Ui.INK3, Graphics.COLOR_TRANSPARENT);
        dc.drawText(p[0], p[1], Graphics.FONT_TINY, t.cancel,
            (p[0] < _cx ? Graphics.TEXT_JUSTIFY_LEFT : Graphics.TEXT_JUSTIFY_RIGHT) | Graphics.TEXT_JUSTIFY_VCENTER);
        keyArc(dc, TennisMap.K_BACK, Ui.INK3);
        if (end) {
            action(dc, IC_CHECK, t.cfEndAct, Ui.GO);
        } else {
            action(dc, IC_NONE, t.cfDeleteAct, Ui.DANGER);
        }
        recDot(dc, false);
    }

    // The question with its "?" as a token on the end side (MainView.confirmTitle): one line
    // at 0.42 in MEDIUM, else two lines (0.364, 0.476) in MEDIUM, then SMALL.
    private function confirmTitle(dc as Graphics.Dc, title as String, r as Number) as Void {
        var row = _row;
        var fm = Graphics.FONT_MEDIUM;
        var y1 = y(0.42);
        row.reset().put(title, Ui.T_TXT, Ui.INK).put("?", Ui.T_MARK, Ui.INK);
        if (Ui.rowFits(dc, y1, row, fm, fm, fm, r)) {
            Ui.flow(dc, y1, row, _fMed, _fMed, _fMed, r, _rtl);
            return;
        }
        var yA = y(0.364);
        var yB = y(0.476);
        var fonts = [Graphics.FONT_MEDIUM, Graphics.FONT_SMALL] as Array<Graphics.FontDefinition>;
        for (var i = 0; i < fonts.size(); i++) {
            var f = fonts[i];
            var qw = dc.getTextWidthInPixels("?", f) + Ui.maxN(2, _h / 150);
            var cut = Ui.breakAt(dc, title, f, Ui.cw(dc, f, yA, r), Ui.cw(dc, f, yB, r) - qw, i == fonts.size() - 1);
            if (cut > 0) {
                var a = title.substring(0, cut);
                var b = title.substring(cut + 1, title.length());
                if (a != null && b != null) {
                    dc.setColor(Ui.INK, Graphics.COLOR_TRANSPARENT);
                    dc.drawText(_cx, yA, f, a, Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER);
                    row.reset().put(b, Ui.T_TXT, Ui.INK).put("?", Ui.T_MARK, Ui.INK);
                    var one = [f] as Array<Graphics.FontDefinition>;
                    Ui.flow(dc, yB, row, one, one, one, r, _rtl);
                    return;
                }
            }
        }
        Ui.flow(dc, y1, row, _fTwo, _fTwo, _fTwo, r, _rtl);
    }

    // PAUSED: sky blue; the recording goes on.
    private function drawPaused(dc as Graphics.Dc, t as TennisTxt) as Void {
        var r = _cy - 12;
        Ui.line(dc, _cx, y(0.40), r, t.paused, _fBig, TennisRun.SKY);
        if (TennisRun.recOn) {
            Ui.line(dc, _cx, y(0.52), r, t.stillRec, _fTiny, Ui.INK2);
        }
        flow(dc, y(0.64), scoreItems(), _fTiny, r, Ui.INK3, true);
        action(dc, IC_PLAY, t.resume, Ui.GO);
        recDot(dc, false);
    }

    // RESULT: the outcome, the games of every set, time, heart rate and energy. After an
    // early end UP / DOWN choose the outcome.
    private function drawResult(dc as Graphics.Dc, t as TennisTxt) as Void {
        var r = _cy - 12;
        var early = TennisRun.early;
        var res = TennisRun.resultNow();
        var word = t.unfinished;
        var c = Ui.INK2;
        if (res == Tennis.RES_WON) {
            word = t.won;
            c = Ui.GO;
        } else if (res == Tennis.RES_LOST) {
            word = t.lost;
            c = Ui.INK;
        }
        var dy = 0.0;
        if (early) {
            // "Result" clear of the time of day above it (D55), the rest the same step lower.
            dy = 0.05;
            Ui.line(dc, _cx, y(0.17), r, t.result, _fTop, Ui.INK3);
            keyArc(dc, TennisMap.K_UP, Ui.INK2);
            keyArc(dc, TennisMap.K_DOWN, Ui.INK2);
        }
        // Under "Result" after an early end; else higher, clear of a match tiebreak's frame.
        Ui.line(dc, _cx, y(early ? 0.27 : 0.19), r, word, _fBig, c);
        drawSets(dc, y(0.36 + dy), y(0.505 + dy));
        var items = [Ui.clock(TennisRun.movingSecs(Time.now().value()))] as Array<String>;
        if (TennisRun.hasHr()) {
            items.add("·");
            items.add("@h");
            items.add(TennisRun.hrAvg.toString() + "/" + TennisRun.hrMax.toString());
        }
        if (TennisRun.kcal > 0) {
            items.add("·");
            items.add(TennisRun.kcal.toString());
            items.add(t.kcal);
        }
        flow(dc, y(0.645 + dy), items, _fTiny, r, Ui.INK2, false);
        action(dc, IC_CHECK, t.save, Ui.GO);
        recDot(dc, false);
    }

    // SAVED: on the watch (or not), then on its way to the phone.
    private function drawSaved(dc as Graphics.Dc, t as TennisTxt, now as Number) as Void {
        var r = _cy - 12;
        flow(dc, y(0.165), scoreItems(), _fTop, r, Ui.INK3, true);
        var failed = TennisRun.saveFailed;
        var ys = 0.50;
        if (failed) {
            Ui.line(dc, _cx, y(0.32), r, t.saveFailed, _fSmall, Ui.DANGER);
            Ui.line(dc, _cx, y(0.43), r, t.scoreKept, _fTiny, Ui.INK2);
            ys = 0.535;
        } else {
            // Nothing was recorded (scored without a recording): only the score was kept.
            iconLine(dc, y(0.36), IC_CHECK, TennisRun.noFit ? t.scoreKept : t.savedWatch, _fSmall, Ui.GO);
        }
        var sy = TennisRun.syncNow(now);
        if (sy == TennisRun.SY_PHONE) {
            iconLine(dc, y(ys), IC_CHECK, t.onPhone, _fTiny, Ui.GO);
        } else if (sy == TennisRun.SY_WAITING) {
            Ui.line(dc, _cx, y(ys), r, t.syncLater, _fTiny, Ui.WARN);
            Ui.line(dc, _cx, y(ys + 0.09), r, t.openPhone, _fTiny, Ui.WARN);
        } else {
            Ui.line(dc, _cx, y(ys), r, t.sending, _fTiny, Ui.INK2);
        }
        action(dc, IC_NONE, t.finish, Ui.INK2);
    }

    // RESTORE: the match the app was closed in; continue, end and save, or delete.
    private function drawRestore(dc as Graphics.Dc, t as TennisTxt) as Void {
        var r = _cy - 12;
        Ui.line(dc, _cx, y(0.165), r, t.savedMatch, _fTop, Ui.INK2);
        flow(dc, y(0.285), scoreItems(), _fSmall, r, Ui.INK, true);
        // "Continue" only while a part more fits (TennisRun.restoreRows).
        var ri = TennisRun.restoreRows();
        var names = [t.cont, t.endSave, t.del] as Array<String>;
        var items = [] as Array<String>;
        for (var i = 0; i < ri.size(); i++) {
            items.add(names[ri[i]]);
        }
        var sel = TennisRun.sel < ri.size() ? TennisRun.sel : 0;
        for (var i = 0; i < ri.size(); i++) {
            var yy = y(0.445 + 0.11 * i);
            var on = i == sel;
            if (on) {
                pillFor(dc, yy, items[i], Graphics.FONT_SMALL, r);
            }
            var c = on ? Ui.INK : Ui.INK2;
            if (ri[i] == TennisRun.RI_DELETE) {
                c = Ui.DANGER;
            }
            Ui.line(dc, _cx, yy, r, items[i], _fSmall, c);
        }
        if (ri[sel] == TennisRun.RI_CONTINUE) {
            action(dc, IC_PLAY, items[sel], Ui.GO);
        } else if (ri[sel] == TennisRun.RI_SAVE) {
            action(dc, IC_CHECK, items[sel], Ui.GO);
        } else {
            action(dc, IC_NONE, items[sel], Ui.DANGER);
        }
        TennisRun.restoreDrawn();
    }

    // FAIL: the recording could not start; scoring works without it.
    private function drawFail(dc as Graphics.Dc, t as TennisTxt) as Void {
        var r = _cy - 12;
        Ui.line(dc, _cx, y(0.165), r, t.title, _fTop, Ui.INK3);
        Ui.twoLines(dc, y(0.415), r, t.cantRecord, _fTitle, Ui.DANGER);
        Ui.twoLines(dc, y(0.545), r, t.noRecOk, _fTiny, Ui.INK2);
        action(dc, IC_PLAY, t.noRec, Ui.GO);
    }

    // ---- The scoreboard -----------------------------------------------------------

    // My row above, the opponent's below, left to right in both languages: the sets done,
    // the games, the points; the serve dot on the server's row, on the side they serve from.
    private function drawBoard(dc as Graphics.Dc) as Void {
        var st = TennisRun.st;
        var rows = TennisRun.rows;
        var yMe = y(0.38);
        var yOp = y(0.62);
        var mtb = st[Tennis.S_TB] == Tennis.TB_10;
        var cMe = Ui.GO;
        var cOp = Ui.INK;
        var jc = Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER;

        dc.setColor(Ui.TRACK, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(2);
        dc.drawLine(x(0.20), y(0.50), x(0.80), y(0.50));
        dc.setPenWidth(1);

        // The sets done.
        var done = st[Tennis.S_SET];
        if (done > rows.size()) {
            done = rows.size();
        }
        var xs = [x(0.29)] as Array<Number>;
        if (mtb) {
            xs = [x(0.24), x(0.36)] as Array<Number>;
        } else if (done > 1) {
            xs = [x(0.20), x(0.30)] as Array<Number>;
        }
        var mf = Graphics.FONT_NUMBER_MILD;
        for (var i = 0; i < done && i < xs.size(); i++) {
            var row = rows[i];
            var mine = row[0] > row[1];
            var cw = Ui.INK2;
            var cl = Ui.INK3;
            dc.setColor(mine ? cw : cl, Graphics.COLOR_TRANSPARENT);
            dc.drawText(xs[i], yMe, mf, row[0].toString(), jc);
            dc.setColor(mine ? cl : cw, Graphics.COLOR_TRANSPARENT);
            dc.drawText(xs[i], yOp, mf, row[1].toString(), jc);
            if (row[4] == Tennis.K_TB) {
                // The tiebreak loser's points, small beside the 6.
                var ly = mine ? yOp : yMe;
                var lg = mine ? row[1] : row[0];
                var lp = mine ? row[3] : row[2];
                var gw = dc.getTextWidthInPixels(lg.toString(), mf);
                dc.setColor(cl, Graphics.COLOR_TRANSPARENT);
                dc.drawText(xs[i] + gw / 2 + 2, ly - Ui.band(dc, mf) / 2, Graphics.FONT_XTINY, lp.toString(),
                    Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER);
            }
        }

        // The games (none in a match tiebreak: its points take the points column).
        if (!mtb) {
            var gf = Graphics.FONT_NUMBER_MEDIUM;
            dc.setColor(cMe, Graphics.COLOR_TRANSPARENT);
            dc.drawText(x(0.445), yMe, gf, st[Tennis.S_GM].toString(), jc);
            dc.setColor(cOp, Graphics.COLOR_TRANSPARENT);
            dc.drawText(x(0.445), yOp, gf, st[Tennis.S_GO].toString(), jc);
        }

        // The points. At an advantage "AD" is a word in a text font, smaller than the other
        // row's 40: that 40 steps back to grey, so the leader reads first.
        var xp = mtb ? x(0.63) : x(0.68);
        var adMe = TennisRun.ptMe.equals("AD");
        var adOp = TennisRun.ptOpp.equals("AD");
        drawPoints(dc, xp, yMe, TennisRun.ptMe, adOp ? Ui.INK3 : cMe);
        drawPoints(dc, xp, yOp, TennisRun.ptOpp, adMe ? Ui.INK3 : cOp);

        // The serve dot.
        var sy = TennisRun.server == Tennis.ME ? yMe : yOp;
        var sc = TennisRun.server == Tennis.ME ? Ui.GO : Ui.INK;
        var rd = _h / 50;
        dc.setColor(sc, Graphics.COLOR_TRANSPARENT);
        if (TennisRun.side == Tennis.SIDE_CHOICE) {
            dc.fillCircle(x(0.10), sy, rd * 2 / 3);
            dc.fillCircle(x(0.90), sy, rd * 2 / 3);
        } else {
            dc.fillCircle(TennisRun.side == Tennis.SIDE_LEFT ? x(0.10) : x(0.90), sy, rd);
        }
    }

    // "AD" is a word: the number fonts have no letters.
    private function drawPoints(dc as Graphics.Dc, xp as Number, yy as Number, p as String, c as Number) as Void {
        var f = Graphics.FONT_NUMBER_HOT;
        if (p.equals("AD")) {
            f = Graphics.FONT_LARGE;
        }
        dc.setColor(c, Graphics.COLOR_TRANSPARENT);
        dc.drawText(xp, yy, f, p, Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER);
    }

    // RESULT's table: one column per set, my games above; a tiebreak set has the loser's
    // points small beside the 6, the match tiebreak has a thin outline.
    private function drawSets(dc as Graphics.Dc, y1 as Number, y2 as Number) as Void {
        var rows = TennisRun.rows;
        var n = rows.size();
        if (n == 0) {
            rows = [[0, 0, 0, 0, Tennis.K_OPEN] as Array<Number>] as Array<Array<Number> >;
            n = 1;
        }
        var mf = Graphics.FONT_NUMBER_MILD;
        var band = Ui.band(dc, mf);
        var pitch = _h * 17 / 100;
        var x0 = _cx - (n - 1) * pitch / 2;
        var jc = Graphics.TEXT_JUSTIFY_CENTER | Graphics.TEXT_JUSTIFY_VCENTER;
        var half = (n - 1) * pitch / 2 + _h / 16;
        dc.setColor(Ui.TRACK, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(2);
        dc.drawLine(_cx - half, (y1 + y2) / 2, _cx + half, (y1 + y2) / 2);
        dc.setPenWidth(1);
        for (var i = 0; i < n; i++) {
            var row = rows[i];
            var xx = x0 + i * pitch;
            var mtb = row[4] == Tennis.K_MTB;
            var a = mtb ? row[2] : row[0];
            var b = mtb ? row[3] : row[1];
            if (mtb) {
                var cw = dc.getTextWidthInPixels("10", mf) + _h / 18;
                var top = y1 - band / 2 - _h / 90;
                var hh = y2 - y1 + band + 2 * (_h / 90);
                dc.setColor(Ui.INK3, Graphics.COLOR_TRANSPARENT);
                dc.fillRoundedRectangle(xx - cw / 2, top, cw, hh, _h / 40);
                dc.setColor(Ui.BG, Graphics.COLOR_TRANSPARENT);
                dc.fillRoundedRectangle(xx - cw / 2 + 2, top + 2, cw - 4, hh - 4, _h / 40 - 2);
            }
            var open = row[4] == Tennis.K_OPEN;
            dc.setColor(open ? Ui.INK3 : Ui.GO, Graphics.COLOR_TRANSPARENT);
            dc.drawText(xx, y1, mf, a.toString(), jc);
            dc.setColor(open ? Ui.INK3 : Ui.INK, Graphics.COLOR_TRANSPARENT);
            dc.drawText(xx, y2, mf, b.toString(), jc);
            if (row[4] == Tennis.K_TB) {
                var mine = row[0] > row[1];
                var lg = mine ? row[1] : row[0];
                var lp = mine ? row[3] : row[2];
                var gw = dc.getTextWidthInPixels(lg.toString(), mf);
                dc.setColor(Ui.INK3, Graphics.COLOR_TRANSPARENT);
                dc.drawText(xx + gw / 2 + 2, (mine ? y2 : y1) - band / 2, Graphics.FONT_XTINY, lp.toString(),
                    Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER);
            }
        }
    }

    // The score as tokens: "6-4", "·", "3-2", "·", "30-15".
    private function scoreItems() as Array<String> {
        var tok = TennisRun.tokMain;
        var out = [] as Array<String>;
        for (var i = 0; i < tok.size(); i++) {
            if (i > 0) {
                out.add("·");
            }
            out.add(tok[i]);
        }
        if (out.size() == 0) {
            out.add("0-0");
        }
        return out;
    }

    // ---- Rows, lines and icons --------------------------------------------------------

    // One row of tokens centred at yy, in the first font of `fonts` they fit: "@h" is the
    // heart, anything else a text of its own. Left to right when `ltr` (a score), else in the
    // language's order (Hebrew: the first token on the right).
    private function flow(dc as Graphics.Dc, yy as Number, items as Array<String>,
            fonts as Array<Graphics.FontDefinition>, r as Number, color as Number, ltr as Boolean) as Void {
        var n = items.size();
        if (n == 0) {
            return;
        }
        var gap = _h / 50;
        var font = fonts[0];
        var sp = Ui.span(dc, font, yy, r);
        var total = 0;
        for (var f = 0; f < fonts.size(); f++) {
            font = fonts[f];
            sp = Ui.span(dc, font, yy, r);
            total = 0;
            for (var i = 0; i < n; i++) {
                total += tokenW(dc, items[i], font) + (i > 0 ? gap : 0);
            }
            if (total <= sp[1] - sp[0]) {
                break;
            }
        }
        var xx = Ui.placeX(dc, sp, total) - total / 2;
        for (var i = 0; i < n; i++) {
            var it = items[ltr || !_rtl ? i : n - 1 - i];
            var w = tokenW(dc, it, font);
            if (it.equals("@h")) {
                Ui.heart(dc, xx + w / 2, yy, w / 2, color);
            } else {
                dc.setColor(color, Graphics.COLOR_TRANSPARENT);
                dc.drawText(xx, yy, font, it, Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER);
            }
            xx += w + gap;
        }
    }

    private function tokenW(dc as Graphics.Dc, it as String, font as Graphics.FontDefinition) as Number {
        if (it.equals("@h")) {
            return dc.getFontHeight(font) * 2 / 5;
        }
        return dc.getTextWidthInPixels(it, font);
    }

    // The bottom action line: what START does, in its colour, with the START key's arc.
    private function action(dc as Graphics.Dc, icon as Number, text as String, color as Number) as Void {
        iconLine(dc, y(0.83), icon, text, _fTiny, color);
        keyArc(dc, TennisMap.K_START, color);
    }

    // An icon and a text, centred at yy; the icon first in the language's order.
    private function iconLine(dc as Graphics.Dc, yy as Number, icon as Number, text as String,
            fonts as Array<Graphics.FontDefinition>, color as Number) as Void {
        var r = _cy - 12;
        var font = fonts[0];
        var sp = Ui.span(dc, font, yy, r);
        var iw = 0;
        var gap = 0;
        var tw = 0;
        for (var f = 0; f < fonts.size(); f++) {
            font = fonts[f];
            sp = Ui.span(dc, font, yy, r);
            iw = icon == IC_NONE ? 0 : dc.getFontHeight(font) * 2 / 5;
            gap = icon == IC_NONE ? 0 : _h / 45;
            tw = dc.getTextWidthInPixels(text, font);
            if (iw + gap + tw <= sp[1] - sp[0]) {
                break;
            }
        }
        var shown = Ui.fit(dc, text, font, sp[1] - sp[0] - iw - gap);
        tw = dc.getTextWidthInPixels(shown, font);
        var total = iw + gap + tw;
        var x0 = Ui.placeX(dc, sp, total) - total / 2;
        var xt = _rtl ? x0 : x0 + iw + gap;
        var xi = _rtl ? x0 + tw + gap : x0;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.drawText(xt, yy, font, shown, Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER);
        if (icon == IC_PLAY) {
            playIcon(dc, xi, yy, iw, color);
        } else if (icon == IC_CHECK) {
            checkIcon(dc, xi, yy, iw, color);
        }
    }

    // A label and its value on one row: the label where the language starts, the value at
    // the other end.
    private function pair(dc as Graphics.Dc, yy as Number, r as Number, label as String, value as String,
            font as Graphics.FontDefinition, cl as Number, cv as Number) as Void {
        var sp = Ui.span(dc, font, yy, r);
        var inset = _h / 40;
        var room = sp[1] - sp[0] - 2 * inset;
        var gap = _h / 30;
        var vs = Ui.fit(dc, value, font, room * 6 / 10);
        var ls = Ui.fit(dc, label, font, room - gap - dc.getTextWidthInPixels(vs, font));
        var lo = sp[0] + inset;
        var hi = sp[1] - inset;
        var jv = Graphics.TEXT_JUSTIFY_VCENTER;
        dc.setColor(cl, Graphics.COLOR_TRANSPARENT);
        dc.drawText(_rtl ? hi : lo, yy, font, ls, (_rtl ? Graphics.TEXT_JUSTIFY_RIGHT : Graphics.TEXT_JUSTIFY_LEFT) | jv);
        dc.setColor(cv, Graphics.COLOR_TRANSPARENT);
        dc.drawText(_rtl ? lo : hi, yy, font, vs, (_rtl ? Graphics.TEXT_JUSTIFY_LEFT : Graphics.TEXT_JUSTIFY_RIGHT) | jv);
    }

    // True when a label and its value fit one row at yy in `font` (pair).
    private function pairFits(dc as Graphics.Dc, yy as Number, r as Number, label as String, value as String,
            font as Graphics.FontDefinition) as Boolean {
        var sp = Ui.span(dc, font, yy, r);
        return dc.getTextWidthInPixels(label, font) + _h / 30 + dc.getTextWidthInPixels(value, font)
            <= sp[1] - sp[0] - 2 * (_h / 40);
    }

    // The highlight of a list row.
    private function pill(dc as Graphics.Dc, yy as Number, font as Graphics.FontDefinition, r as Number) as Void {
        var ph = Ui.band(dc, font) + 2;
        var sp = Ui.span(dc, font, yy, r);
        dc.setColor(Ui.TRACK, Graphics.COLOR_TRANSPARENT);
        dc.fillRoundedRectangle(sp[0] - 6, yy - ph / 2, sp[1] - sp[0] + 12, ph, ph / 2);
    }

    // The highlight of a centred list row: the text's width and some, at least 60% of the row.
    private function pillFor(dc as Graphics.Dc, yy as Number, text as String, font as Graphics.FontDefinition,
            r as Number) as Void {
        var ph = Ui.band(dc, font) + 6;
        var sp = Ui.span(dc, font, yy, r);
        var room = sp[1] - sp[0];
        var w = dc.getTextWidthInPixels(text, font) + _h / 9;
        if (w < room * 6 / 10) {
            w = room * 6 / 10;
        }
        if (w > room + 12) {
            w = room + 12;
        }
        dc.setColor(Ui.TRACK, Graphics.COLOR_TRANSPARENT);
        dc.fillRoundedRectangle(_cx - w / 2, yy - ph / 2, w, ph, ph / 2);
    }

    // A filled triangle pointing right, w wide, centred on yc.
    private function playIcon(dc as Graphics.Dc, x0 as Number, yc as Number, w as Number, color as Number) as Void {
        var hh = w * 6 / 10;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(1);
        for (var i = 0; i <= w; i++) {
            var a = hh * (w - i) / w;
            dc.drawLine(x0 + i, yc - a, x0 + i, yc + a + 1);
        }
    }

    private function checkIcon(dc as Graphics.Dc, x0 as Number, yc as Number, w as Number, color as Number) as Void {
        var pen = w / 5;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(pen < 3 ? 3 : pen);
        var k = w * 2 / 5;
        dc.drawLine(x0, yc, x0 + k, yc + k);
        dc.drawLine(x0 + k, yc + k, x0 + w, yc - k);
        dc.setPenWidth(1);
    }

    // The red dot at the top while recording (hollow on PLAY when the match is not recorded).
    private function recDot(dc as Graphics.Dc, hollow as Boolean) as Void {
        var rd = _h / 64 + 1;
        var x = _tHalf > 0 ? _cx - Ui.dotOff(dc, _tHalf) : _cx;
        dc.setColor(Ui.DANGER, Graphics.COLOR_TRANSPARENT);
        if (TennisRun.recOn) {
            dc.fillCircle(x, y(0.085), rd);
        } else if (hollow) {
            dc.setPenWidth(2);
            dc.drawCircle(x, y(0.085), rd - 1);
            dc.setPenWidth(1);
        }
    }

    // The rest ring: it drains clockwise from 12 o'clock, inside the key arcs.
    private function drawRing(dc as Graphics.Dc, frac as Float, color as Number) as Void {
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

    // ---- The keys on the bezel -----------------------------------------------------

    // The bezel angle (degrees, counter-clockwise from 3 o'clock) of a key as TennisMap names
    // it (K_*), on this wrist: UP 9 o'clock, DOWN 8, START 2, BACK 4 on the left wrist.
    private function angle(key as Number) as Number {
        var k = TennisMap.logical(key, TennisRun.wrist);
        if (k == TennisMap.K_UP) {
            return 180;
        }
        if (k == TennisMap.K_DOWN) {
            return 210;
        }
        return k == TennisMap.K_START ? 30 : 330;
    }

    // The point at radius rr towards a key.
    private function at(key as Number, rr as Number) as Array<Number> {
        var a = angle(key);
        if (a == 180) {
            return [_cx - rr, _cy] as Array<Number>;
        }
        var dx = rr * 866 / 1000;
        var dy = rr / 2;
        if (a == 210) {
            return [_cx - dx, _cy + dy] as Array<Number>;
        }
        return [_cx + dx, a == 30 ? _cy - dy : _cy + dy] as Array<Number>;
    }

    private function keyArc(dc as Graphics.Dc, key as Number, color as Number) as Void {
        var a = angle(key);
        var pen = _h / 70;
        if (pen < 4) {
            pen = 4;
        }
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(pen);
        dc.drawArc(_cx, _cy, _cy - pen / 2 - 2, Graphics.ARC_COUNTER_CLOCKWISE, a - 8, a + 8);
        dc.setPenWidth(1);
    }

    // Undo: an arrow turning back, inside the bezel at its key, `rr0` from the centre.
    private function undoGlyph(dc as Graphics.Dc, key as Number, rr0 as Number, color as Number) as Void {
        var p = at(key, rr0);
        var rr = _h / 45;
        var pen = _h / 150;
        var k = rr * 6 / 10;
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.setPenWidth(pen < 3 ? 3 : pen);
        dc.drawArc(p[0], p[1], rr, Graphics.ARC_COUNTER_CLOCKWISE, 330, 180);
        dc.drawLine(p[0] - rr, p[1] + k, p[0] - rr - k, p[1] - 1);
        dc.drawLine(p[0] - rr, p[1] + k, p[0] - rr + k, p[1] - 1);
        dc.setPenWidth(1);
    }

    // The menu sign (three lines), inside the bezel at its key, `rr0` from the centre.
    private function menuGlyph(dc as Graphics.Dc, key as Number, rr0 as Number, color as Number) as Void {
        var p = at(key, rr0);
        var w = _h / 20 < 18 ? 18 : _h / 20;
        var step = _h / 50 < 8 ? 8 : _h / 50;
        Ui.menuSign(dc, [p[0] - w / 2, p[1] - step - 2, p[0] + w / 2, p[1] + step + 2] as Array<Number>, color);
    }

    // The box of a word beside a key, inside its glyph: from the key inwards, `dy` lower.
    private function verbBox(dc as Graphics.Dc, key as Number, text as String, font as Graphics.FontDefinition,
            dy as Number) as Array<Number> {
        var p = at(key, _cy - 64 * _h / 454);
        p[1] += dy;
        var w = dc.getTextWidthInPixels(text, font);
        var a = angle(key);
        var max = a == 210 || a == 330 ? _cx - _h / 20 : _w * 3 / 5;
        if (w > max) {
            w = max;
        }
        var hb = Ui.band(dc, font) / 2;
        if (p[0] < _cx) {
            return [p[0], p[1] - hb, p[0] + w, p[1] + hb] as Array<Number>;
        }
        return [p[0] - w, p[1] - hb, p[0], p[1] + hb] as Array<Number>;
    }

    // A word in its box; on a black chip when it sits over something.
    private function drawVerb(dc as Graphics.Dc, box as Array<Number>, text as String, font as Graphics.FontDefinition,
            color as Number, chip as Boolean) as Void {
        var shown = Ui.fit(dc, text, font, box[2] - box[0]);
        if (chip) {
            var m = _h / 60;
            dc.setColor(Ui.BG, Graphics.COLOR_TRANSPARENT);
            dc.fillRoundedRectangle(box[0] - m, box[1] - m / 2, box[2] - box[0] + 2 * m, box[3] - box[1] + m, m);
        }
        dc.setColor(color, Graphics.COLOR_TRANSPARENT);
        dc.drawText(box[0], (box[1] + box[3]) / 2, font, shown, Graphics.TEXT_JUSTIFY_LEFT | Graphics.TEXT_JUSTIFY_VCENTER);
    }


    private function y(f as Float) as Number {
        return (_h * f).toNumber();
    }

    private function x(f as Float) as Number {
        return (_w * f).toNumber();
    }
}

// What other screens draw of tennis: MainView's idle calls idleNote.
module TennisDraw {
    // The idle screen's top line while a saved match could not be loaded (amber), else nothing.
    function idleNote(dc as Graphics.Dc) as Void {
        var s = TennisRun.idleNote();
        if (s.length() > 0) {
            var h = dc.getHeight();
            Ui.line(dc, dc.getWidth() / 2, (h * 0.2).toNumber(), h / 2 - 12, s,
                [Graphics.FONT_TINY, Graphics.FONT_XTINY] as Array<Graphics.FontDefinition>, Ui.WARN);
        }
    }
}

