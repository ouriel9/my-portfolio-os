import Toybox.Application;
import Toybox.Attention;
import Toybox.Lang;
import Toybox.System;
import Toybox.Time;
import Toybox.WatchUi;

// Tennis on the watch: the match the screens show (TennisView) and the presses act on
// (TennisDelegate), as one module, so the hooks in Session are single calls: openSetup(),
// restore(), tick(), onPhone(), appStopping(), yieldToPhone(), onTop(), attach(), useRec().
//
// Every press acts on key-down: press() asks TennisMap what the key does on this screen
// (the press table and every key rule live there, tested in Node), runs it through the
// engine (Tennis.apply, O(1)), caches what the screen shows (derive), starts the buzz and
// asks for a redraw in the same frame. Storage, laps and messages wait for the next tick.
//
// The log and the set checkpoints (design §3.5): `_log[0.._n)` is the match; undo replays it
// from the last checkpoint below `_n` (one set at most), so it brings back the events of the
// entry before it (the set-end notice, a change of ends). A new entry after an undo
// overwrites `_log[_n]`; the wrist-bend guard redoes it.
//
// Recording goes through TennisRec (below), which forwards to the Recorder's tennis region
// (ActivityRecording stays in Recorder.mc). Messages go through Session's Link (attach()).
//
// Parts: each app run that records the match is a part [start, end, g, FIT saved]. A part is
// at most PART_MAX_S long (the phone's rule): at that length the match is saved as it stands.
// "Continue" on RESTORE adds a part only while there is room (PARTS_MAX) and the whole match
// still fits SPAN_MAX_S; otherwise RESTORE offers only "end and save" and "delete", so a part
// is never stretched over the gap the app was closed for.
//
// Storage: tnFmt the format list [sets, ad, tb, mtb, dbl, wrist]; tnLive the open match,
// written on the tick at most once a second; tnPend the saved summaries the phone has not
// acknowledged (10 at most); tnBoot the restore crash guard; tnBad a tnLive that failed checks.
module TennisRun {
    const TICK_MS = 250;
    const SKY = 0x7DD3F8;        // rest and change of ends (the phone's --color-rest)
    const FIRST_MS = 3000;       // the verbs beside the keys when a match starts
    const KEYMAP_MS = 3000;      // ... after a short press of the menu key
    const KEYS_MS = 5000;        // ... from the menu's "Keys"
    const UNDO_MS = 3000;        // the undo notice
    const SET_MS = 4000;         // the set-end notice
    const NOTE_MS = 2500;        // the server-switch notice
    const MENU_IDLE_MS = 10000;  // the menu closes, a confirmation cancels
    const CONFIRM_GUARD_MS = 500; // START on CONFIRM this soon is the press that chose the row, again
    const RESULT_SAVE_MS = 300000;
    const SAVED_IDLE_MS = 60000;
    const SYNC_WAIT_MS = 20000;  // then "syncs when the phone connects"
    const REST_MS = 90000;
    const BREAK_MS = 120000;
    const LIVE_MS = 1000;        // tnLive at most this often after a change
    const LIVE_KEEP_MS = 60000;  // ... and this often without one (the part's end stays fresh)
    const RESEND_MS = 30000;
    const RESEND_GAP_MS = 1500;  // between two summaries of one round (Link's queue holds 6)
    const PHONE_RESEND_MS = 10000; // a phone message starts a round at most this often
    const RESEND_SLOW_MS = 600000;
    const RESEND_FAST = 20;      // tries before the slow resend
    const PEND_MAX = 10;
    const PARTS_MAX = 8;
    const PACKED_MAX = 64;       // pn <= 15 x 64 = 960
    const OLD_S = 43200;         // a match left this long: the restore offers "end and save" first
    const BACK_S = 600;          // a match left less than this goes straight back on (D58)
    const PART_MAX_S = 43200;    // a part's longest span (the phone refuses a longer one)
    const SPAN_MAX_S = 604800;   // start to end of a match of several parts (the phone's 7 days)

    // MENU items.
    const MI_BACK = 0;
    const MI_SWAP = 1;
    const MI_PAUSE = 2;
    const MI_KEYS = 3;
    const MI_END = 4;
    const MI_DELETE = 5;
    const MENU_N = 6;
    // FORMAT rows, in tnFmt's order.
    const FR_SETS = 0;
    const FR_AD = 1;
    const FR_TB = 2;
    const FR_FINAL = 3;
    const FR_TYPE = 4;
    const FR_WRIST = 5;
    const FORMAT_N = 6;
    // RESTORE items.
    const RI_CONTINUE = 0;
    const RI_SAVE = 1;
    const RI_DELETE = 2;
    const RESTORE_N = 3;
    // CONFIRM kinds.
    const CF_END = 0;
    const CF_DELETE = 1;
    // SAVED: the summary's way to the phone.
    const SY_SENDING = 0;
    const SY_PHONE = 1;
    const SY_WAITING = 2;
    // The change of ends shown on PLAY.
    const EN_NONE = 0;
    const EN_TEXT = 1;           // "Change ends", no rest
    const EN_RING = 2;           // with the rest ring

    // ---- The match -------------------------------------------------------------

    var form as Array<Number> = [3, 1, 1, 1, 0, 0] as Array<Number>; // tnFmt, as the list edits it
    var fmt as Array<Number> = [3, 1, 1, 1, 0, 0] as Array<Number>;  // Tennis F_*: the match's
    var wrist as Number = 0;                                          // the keys' wrist (TennisMap W_*)
    var st as Array<Number> = [] as Array<Number>;
    var screen as Number = 0;          // TennisMap.SC_*
    var sel as Number = 0;             // the highlighted row of FORMAT, MENU or RESTORE
    var confirm as Number = 0;         // CF_*
    var early as Boolean = false;      // the menu ended the match: UP / DOWN set the result
    var ro as Number = 0;              // that result (Tennis.RES_*)
    var recOn as Boolean = false;      // this part is being recorded
    var _open as Boolean = false;      // TennisRec started this part (the recorder belongs to it)
    var mid as String = "";
    var ver as Number = 1;
    var _log as Array<Number> = [] as Array<Number>;
    var _n as Number = 0;
    var _ckAt as Array<Number> = [] as Array<Number>;          // a checkpoint's log index
    var _ckSt as Array<Array<Number> > = [] as Array<Array<Number> >; // ... and its state
    var _a as Number = 0;                                      // the start (epoch s)
    var _parts as Array<Array<Number> > = [] as Array<Array<Number> >; // [a, b, g, fit saved]
    var _pz as Array<Array<Number> > = [] as Array<Array<Number> >;    // pauses [a, b]
    var _pauseA as Number = 0;
    var _lapped as Number = 0;   // sets whose lap was added
    var _lapDue as Boolean = false;

    // Heart rate and energy, for the result screen and the summary.
    var bpmNow as Number = 0;
    var hrAvg as Number = 0;
    var hrMax as Number = 0;
    var kcal as Number = 0;
    var _hrSum as Number = 0;
    var _hrN as Number = 0;
    var _kcPrev as Number = 0;   // kcal of the parts closed before this one (tnLive keeps it)

    // ---- What the screen shows (derive) ----------------------------------------

    var status as Number = 0;          // Tennis.ST_*
    var pressMe as Number = 0;         // Tennis.P_*
    var pressOpp as Number = 0;
    var server as Number = 0;
    var side as Number = 0;
    var ptMe as String = "0";
    var ptOpp as String = "0";
    var rows as Array<Array<Number> > = [] as Array<Array<Number> >; // Tennis.sets()
    var tokMain as Array<String> = [] as Array<String>;   // the score as tokens: "6-4", "3-2", "30-15"
    var tokSmall as Array<String> = [] as Array<String>;  // a tiebreak's loser points beside one, or ""

    // Notices and overlays (System.getTimer() times).
    var toast as String = "";
    var toastColor as Number = 0;
    var _toastUntil as Number = 0;
    var setNote as String = "";        // "Set 1 to me"
    var setScore as String = "";       // "6-4"
    var setMine as Boolean = false;
    var _setUntil as Number = 0;
    var ends as Number = 0;            // EN_*
    var ringAt as Number = 0;
    var ringMs as Number = 0;
    var keysUntil as Number = 0;
    var _menuAt as Number = 0;
    var _resultAt as Number = 0;
    var savedAt as Number = 0;
    var sync as Number = 0;            // SY_*
    var saveFailed as Boolean = false;
    var restoreOld as Boolean = false;
    var bootBad as Boolean = false;    // the crash guard skipped the restore: idle says so
    var noFit as Boolean = false;      // SAVED: no part of the match was recorded
    var topText as String = "";        // computeTop()
    var topColor as Number = 0;
    var topIsTime as Boolean = false;
    var shown as Boolean = false;      // TennisView is the top view

    // ---- The rest of the app ---------------------------------------------------

    var _ks as Array<Number> = [] as Array<Number>;
    var _txt as TennisTxt or Null = null;
    var _rec as TennisRec or Null = null;
    var _view as TennisView or Null = null;
    var _link as Link or Null = null;
    var _pend as Array<Dictionary> or Null = null;
    var _sendAt as Number = 0;
    var _sendIx as Number = 0;     // the next summary of the round going out
    var _roundAt as Number = 0;    // when that round began
    var _tries as Number = 0;
    var _liveDirty as Boolean = false;
    var _liveAt as Number = 0;
    var _liveClear as Boolean = false;
    var _formDirty as Boolean = false;
    var _pendDirty as Boolean = false;
    var _bootClear as Boolean = false;
    var _bootArm as Boolean = false; // RESTORE's first frame clears the crash guard
    var _sec as Number = -1;   // the second last drawn (the clock on the top line)
    var _dirty as Boolean = false;
    var _liveScreen as Number = 2; // the screen tnLive was written on (restore)
    var _pushing as Boolean = false; // show() pushed TennisView; its onShow has not come yet

    // ---- Entry points ----------------------------------------------------------

    // Idle START (Session.press): the "who serves first?" screen; the open match if there is one.
    // A match left on RESTORE with "later" is still in tnLive: START brings RESTORE back, since
    // a new match would overwrite it there.
    function openSetup() as Void {
        ensure();
        if (screen == TennisMap.SC_RESTORE) {
            restoreOld = Time.now().value() - _parts[_parts.size() - 1][1] >= OLD_S;
            sel = restoreOld || !canContinue() ? restoreAt(RI_SAVE) : 0;
        } else if (!inMatch()) {
            screen = TennisMap.SC_SETUP;
            sel = 0;
        }
        show();
    }

    // At app start (Session's first tick): a match the app was closed in comes back on RESTORE. True when it
    // did. A tnLive that fails its checks goes to tnBad; a restore that crashed twice is
    // skipped (the idle screen says so, idleNote()).
    function restore() as Boolean {
        ensure();
        loadPend();
        var raw = null;
        var boot = 0;
        try {
            raw = Application.Storage.getValue("tnLive");
            boot = Proto.num(Application.Storage.getValue("tnBoot"), 0);
        } catch (e) {
            return false;
        }
        if (raw == null) {
            return false;
        }
        if (boot >= 2) {
            bootBad = true;
            return false;
        }
        try {
            Application.Storage.setValue("tnBoot", boot + 1);
        } catch (e) {
        }
        var ok = false;
        if (raw instanceof Lang.Dictionary) {
            ok = loadLive(raw);
        }
        if (!ok) {
            try {
                Application.Storage.setValue("tnBad", raw);
                Application.Storage.deleteValue("tnLive");
                Application.Storage.deleteValue("tnBoot");
            } catch (e) {
            }
            return false;
        }
        var away = Time.now().value() - _parts[_parts.size() - 1][1];
        restoreOld = away >= OLD_S;
        _bootArm = true;
        screen = TennisMap.SC_RESTORE;
        sel = restoreOld || !canContinue() ? restoreAt(RI_SAVE) : 0;
        derive();
        if (away < BACK_S && canContinue()) {
            // D58: a short exit (a glance, a notification, Exit by mistake) needs no question:
            // the match goes on where it was, a new part as "continue" makes it, with its buzz.
            sel = restoreAt(RI_CONTINUE);
            chooseRestore(System.getTimer());
        }
        show();
        return true;
    }

    // The idle screen's top line while a saved match could not be loaded, else "".
    function idleNote() as String {
        return bootBad ? txt().bootBad : "";
    }

    // The idle menu offers "delete the saved match" (MenuModel I_DROP_SAVED).
    function savedBad() as Boolean {
        return bootBad;
    }

    // The idle menu's "delete the saved match".
    function dropSaved() as Void {
        bootBad = false;
        try {
            Application.Storage.deleteValue("tnLive");
            Application.Storage.deleteValue("tnBoot");
        } catch (e) {
        }
    }

    // The app is closing (Session.stop and leave, before the recorder saves): the match stays in tnLive, and
    // what waited for the next tick (a saved summary, a cleared match, the format) is written.
    // The part being recorded is saved here, with its score in the FIT fields (the phone hears
    // it directly: the app may be gone before the link's next tick), and tnLive says so.
    function appStopping() as Void {
        var now = System.getTimer();
        if (inMatch() && _parts.size() > 0) {
            var wasRec = recOn;
            var res = closeRec(true, true);
            if (wasRec) {
                _parts[_parts.size() - 1][3] = res[0];
            }
            _kcPrev += res[1];
            _liveDirty = false;
            writeLive(Time.now().value());
            _liveAt = now;
        } else if (_open) {
            closeRec(false, true);
        }
        store(now);
    }

    // A phone workout wants the screen (Session, on an active state): tennis gives it up before a match starts.
    function yieldToPhone() as Void {
        if (shown && (screen == TennisMap.SC_SETUP || screen == TennisMap.SC_FORMAT)) {
            TennisMap.leave(_ks, System.getTimer());
        }
    }

    function onTop() as Boolean {
        return shown;
    }

    // The link to the phone (Session's), for the summaries.
    function attach(link as Link or Null) as Void {
        var now = System.getTimer();
        _link = link;
        _sendAt = now;
        _sendIx = 0;
        _roundAt = now - PHONE_RESEND_MS;
    }

    // The recording (Session.start: a TennisRec on its Recorder).
    function useRec(r as TennisRec) as Void {
        _rec = r;
    }

    // A phone message (Session forwards every one): pending summaries go out again at once, and
    // `tk` [mid, v, hg, hn] acknowledges one.
    function onPhone(data as Dictionary) as Void {
        var now = System.getTimer();
        _tries = 0;
        // A round at once, but at most every PHONE_RESEND_MS: the phone sends states often
        // during its own workout, and an old phone never acknowledges.
        if (_sendIx == 0) {
            var due = now - _roundAt >= PHONE_RESEND_MS ? now : _roundAt + PHONE_RESEND_MS;
            if (_sendAt - due > 0) {
                _sendAt = due;
            }
        }
        var tk = data["tk"];
        if (!(tk instanceof Lang.Array)) {
            return;
        }
        if (tk.size() < 2) {
            return;
        }
        var m = tk[0];
        var v = Proto.num(tk[1], -1);
        if (!(m instanceof Lang.String)) {
            return;
        }
        if (v < 1) {
            return;
        }
        if (tk.size() >= 4) {
            // The match's heart-rate ack (-1, -1: nothing stored; the recorder ignores g < 1).
            rec().ack(m, Proto.num(tk[2], -1), Proto.num(tk[3], -1));
        }
        var pend = loadPend();
        var keep = [] as Array<Dictionary>;
        for (var i = 0; i < pend.size(); i++) {
            var d = pend[i];
            var dm = d["m"];
            var acked = false;
            if (dm instanceof Lang.String) {
                acked = dm.equals(m) && Proto.num(d["v"], 0) <= v;
            }
            if (!acked) {
                keep.add(d);
            }
        }
        if (keep.size() != pend.size()) {
            _pend = keep;
            _pendDirty = true;
        }
        if (m.equals(mid) && screen == TennisMap.SC_SAVED) {
            sync = SY_PHONE;
            redraw();
        }
    }

    // ---- Keys (TennisDelegate) -------------------------------------------------

    // onKeyPressed: the press acts now.
    function press(key as Number) as Void {
        ensure();
        var now = System.getTimer();
        perform(TennisMap.keyDown(_ks, key, now, screen, wrist, flags()), now);
    }

    // onKeyReleased and the release behaviours.
    function release(key as Number) as Void {
        ensure();
        var now = System.getTimer();
        perform(TennisMap.keyRelease(_ks, key, now, screen, wrist, flags()), now);
    }

    // onKey: the end of a press that acted, or a whole press on a firmware without onKeyPressed.
    function fallback(key as Number) as Void {
        ensure();
        var now = System.getTimer();
        perform(TennisMap.keyFallback(_ks, key, now, screen, wrist, flags()), now);
    }

    function flags() as Number {
        var f = 0;
        if (_n > 0) {
            f = f | TennisMap.FL_UNDO;
        }
        if (early) {
            f = f | TennisMap.FL_OPEN;
        }
        return f;
    }

    // What a press does, carried out: engine, cached texts, buzz, redraw.
    function perform(a as Number, now as Number) as Void {
        if (a == TennisMap.A_NONE || a == TennisMap.A_WAIT) {
            return;
        }
        if (a == TennisMap.A_NOPE) {
            TennisFeedback.nope();
            return;
        }
        if (a == TennisMap.A_POINT_ME) {
            score(Tennis.L_ME, now);
        } else if (a == TennisMap.A_POINT_OPP) {
            score(Tennis.L_OPP, now);
        } else if (a == TennisMap.A_UNDO) {
            undo(now);
        } else if (a == TennisMap.A_BEND) {
            bend();
        } else if (a == TennisMap.A_KEYMAP) {
            keysUntil = now + KEYMAP_MS;
            TennisFeedback.tap();
        } else if (a == TennisMap.A_MENU) {
            screen = TennisMap.SC_MENU;
            sel = MI_BACK;
            _menuAt = now;
            TennisFeedback.tap();
        } else if (a == TennisMap.A_SERVE_ME) {
            startMatch(Tennis.ME, now);
        } else if (a == TennisMap.A_SERVE_OPP) {
            startMatch(Tennis.OPP, now);
        } else if (a == TennisMap.A_FORMAT) {
            screen = TennisMap.SC_FORMAT;
            sel = FR_SETS;
            TennisFeedback.tap();
        } else if (a == TennisMap.A_LEAVE) {
            TennisFeedback.tap(); // TennisMap has started the deferred exit
        } else if (a == TennisMap.A_PREV || a == TennisMap.A_NEXT) {
            step(a == TennisMap.A_NEXT ? 1 : -1, now);
        } else if (a == TennisMap.A_CHANGE) {
            change();
        } else if (a == TennisMap.A_STORE) {
            wrist = form[FR_WRIST];
            _formDirty = true;
            screen = TennisMap.SC_SETUP;
            TennisFeedback.tap();
        } else if (a == TennisMap.A_CHOOSE) {
            if (screen == TennisMap.SC_MENU) {
                choose(now);
            } else {
                chooseRestore(now);
            }
        } else if (a == TennisMap.A_CLOSE) {
            screen = TennisMap.SC_PLAY;
            TennisFeedback.tap();
        } else if (a == TennisMap.A_CONFIRM) {
            // A double START on "Delete match" must not delete at once (as Modal's confirm):
            // swallowed, no nope.
            if (now - _menuAt >= CONFIRM_GUARD_MS) {
                confirmed(now);
            }
        } else if (a == TennisMap.A_CANCEL) {
            screen = TennisMap.SC_MENU;
            _menuAt = now;
            TennisFeedback.tap();
        } else if (a == TennisMap.A_RESUME) {
            resume();
            TennisFeedback.tap();
        } else if (a == TennisMap.A_SAVE) {
            save(now, true);
        } else if (a == TennisMap.A_REOPEN) {
            reopen(now);
        } else if (a == TennisMap.A_NO_REC) {
            play(now);
        } else if (a == TennisMap.A_TO_SETUP) {
            closeRec(false, false); // the recording never started: the stream stops too
            screen = TennisMap.SC_SETUP;
            TennisFeedback.tap();
        }
        if (inMatch()) {
            _liveDirty = true;
        }
        redraw();
    }

    // ---- The match itself ------------------------------------------------------

    function startMatch(first as Number, now as Number) as Void {
        fmt = [form[FR_SETS], form[FR_AD], form[FR_TB], form[FR_FINAL], first, form[FR_TYPE]] as Array<Number>;
        wrist = form[FR_WRIST];
        var t = Time.now().value();
        begin(t);
        mid = "tw" + t.toString();
        ver = 1;
        _parts = [[t, t, 1, 1] as Array<Number>] as Array<Array<Number> >;
        // The new match takes tnLive: a stored one the crash guard skipped is gone, so its
        // idle line goes and the guard starts again (else this match could not be restored).
        bootBad = false;
        _bootClear = true;
        _liveClear = false; // the new match takes tnLive (a summary not yet written stays in _pend)
        recOn = rec().start(mid, 1);
        _open = true;
        if (!recOn) {
            _parts[0][3] = 0;
            screen = TennisMap.SC_FAIL;
            TennisFeedback.nope();
            return;
        }
        play(now);
    }

    // A fresh match on `fmt`, started at `t`.
    function begin(t as Number) as Void {
        st = Tennis.init(fmt);
        _log = [] as Array<Number>;
        _n = 0;
        _ckAt = [0] as Array<Number>;
        _ckSt = [Tennis.copy(st)] as Array<Array<Number> >;
        _a = t;
        _pz = [] as Array<Array<Number> >;
        _lapped = 0;
        _lapDue = false;
        early = false;
        ro = Tennis.RES_OPEN;
        _hrSum = 0;
        _hrN = 0;
        _kcPrev = 0;
        hrAvg = 0;
        hrMax = 0;
        kcal = 0;
        quiet();
        derive();
    }

    // Clears the notices and overlays.
    function quiet() as Void {
        toast = "";
        _toastUntil = 0;
        setNote = "";
        _setUntil = 0;
        ends = EN_NONE;
        keysUntil = 0;
    }

    // From SETUP (or FAIL): the scoreboard, the verbs beside the keys for 3 s, one firm buzz.
    function play(now as Number) as Void {
        screen = TennisMap.SC_PLAY;
        keysUntil = now + FIRST_MS;
        TennisFeedback.start();
        _liveDirty = true;
    }

    // A log entry: applied, logged, a checkpoint at a set start. Its events (E_REFUSED: none).
    // The log holds PACKED_MAX x Tennis.PACK entries at most: a longer one would fail the
    // phone's check (pl <= 64) and the restore's, and the match would be lost.
    function enter(code as Number) as Number {
        if (_n >= PACKED_MAX * Tennis.PACK) {
            return Tennis.E_REFUSED;
        }
        var ev = Tennis.apply(fmt, st, code);
        if (Tennis.hit(ev, Tennis.E_REFUSED)) {
            return ev;
        }
        if (_n < _log.size()) {
            _log[_n] = code;
        } else {
            _log.add(code);
        }
        _n += 1;
        checkpoint(ev);
        return ev;
    }

    function checkpoint(ev as Number) as Void {
        if (Tennis.hit(ev, Tennis.E_SET) && !Tennis.hit(ev, Tennis.E_MATCH)) {
            _ckAt.add(st[Tennis.S_CK]);
            _ckSt.add(Tennis.copy(st));
        }
    }

    // A point (UP / DOWN on PLAY).
    function score(code as Number, now as Number) as Void {
        var ev = enter(code);
        if (Tennis.hit(ev, Tennis.E_REFUSED)) {
            TennisFeedback.nope();
            return;
        }
        keysUntil = 0;      // a scoring press closes the key map
        toast = "";         // and the undo notice
        _toastUntil = 0;
        changeover(ev, now, true);
        if (Tennis.hit(ev, Tennis.E_SET)) {
            setEnd(now);
        }
        if (!Tennis.hit(ev, Tennis.E_SET) && st[Tennis.S_SET] > _lapped) {
            _lapDue = true; // the first point of a new set: the last set's lap (on the tick)
        }
        derive();
        var tail = TennisFeedback.T_POINT;
        if (Tennis.hit(ev, Tennis.E_MATCH)) {
            tail = TennisFeedback.T_MATCH;
        } else if (Tennis.hit(ev, Tennis.E_SET)) {
            tail = TennisFeedback.T_SET;
        } else if (Tennis.hit(ev, Tennis.E_GAME)) {
            tail = TennisFeedback.T_GAME;
        }
        TennisFeedback.point(code, tail);
        if (Tennis.hit(ev, Tennis.E_MATCH)) {
            screen = TennisMap.SC_RESULT; // in the same frame as the deciding point
            early = false;
            _resultAt = now;
        }
    }

    // The change of ends the events call for: the text, and the rest ring when `ring`.
    function changeover(ev as Number, now as Number, ring as Boolean) as Void {
        var r = Tennis.rest(ev);
        if (r == Tennis.R_NONE) {
            ends = EN_NONE;
        } else if (r == Tennis.R_ENDS || !ring) {
            ends = Tennis.hit(ev, Tennis.E_ENDS) ? EN_TEXT : EN_NONE;
        } else {
            ends = EN_RING;
            ringAt = now;
            ringMs = r == Tennis.R_BREAK ? BREAK_MS : REST_MS;
        }
    }

    // The set that just ended, for its notice: "Set 1 to me · 6-4".
    function setEnd(now as Number) as Void {
        var n = st[Tennis.S_SET];
        if (n < 1) {
            return;
        }
        var h = Tennis.H0 + (n - 1) * Tennis.HW;
        var gm = st[h];
        var go = st[h + 1];
        if (st[h + 4] == Tennis.K_MTB) {
            gm = st[h + 2];
            go = st[h + 3];
        }
        setMine = st[h] > st[h + 1];
        var t = txt();
        setNote = Ui.fill(t.setFmt, n.toString()) + " " + toWho(setMine ? Tennis.ME : Tennis.OPP);
        setScore = gm.toString() + "-" + go.toString();
        _setUntil = now + SET_MS;
    }

    // BACK on PLAY: the last entry undone, the state replayed from the last checkpoint below it.
    function undo(now as Number) as Void {
        if (_n == 0) {
            TennisFeedback.nope();
            return;
        }
        var code = _log[_n - 1];
        var ev = rewind(_n - 1);
        changeover(ev, now, false); // "Change ends" again, without the ring
        setNote = "";
        _setUntil = 0;
        if (Tennis.hit(ev, Tennis.E_SET)) {
            setEnd(now);
        }
        var t = txt();
        toast = code == Tennis.L_SWAP ? t.undidSwap : t.undid + " · " + toWho(code);
        toastColor = Ui.WARN;
        _toastUntil = now + UNDO_MS;
        derive();
        TennisFeedback.undo();
    }

    // The state after the first `n` entries: replayed from the last checkpoint below n (from the
    // start when n is 0); checkpoints above n are dropped. The events of entry n - 1.
    function rewind(n as Number) as Number {
        _n = n;
        var k = _ckAt.size();
        while (k > 1 && _ckAt[k - 1] > n) {
            k -= 1;
        }
        if (k < _ckAt.size()) {
            _ckAt = _ckAt.slice(0, k);
            _ckSt = _ckSt.slice(0, k);
        }
        var j = k - 1;
        while (j > 0 && _ckAt[j] >= n) {
            j -= 1;
        }
        st = Tennis.copy(_ckSt[j]);
        return Tennis.replay(fmt, st, _log, _ckAt[j], n);
    }

    // The wrist-bend guard: BACK's undo is put back (the entry is still at _log[_n]).
    function bend() as Void {
        if (_n >= _log.size()) {
            TennisFeedback.nope();
            return;
        }
        var ev = Tennis.apply(fmt, st, _log[_n]);
        if (!Tennis.hit(ev, Tennis.E_REFUSED)) {
            _n += 1;
            checkpoint(ev); // the undo dropped this set's checkpoint
            changeover(ev, 0, false);
            if (Tennis.hit(ev, Tennis.E_MATCH)) {
                screen = TennisMap.SC_RESULT;
                _resultAt = System.getTimer();
            }
        }
        toast = "";
        _toastUntil = 0;
        derive();
        TennisFeedback.nope();
    }

    // UP / DOWN on FORMAT, MENU, RESTORE, and on RESULT after an early end.
    function step(d as Number, now as Number) as Void {
        if (screen == TennisMap.SC_FORMAT) {
            sel = (sel + d + FORMAT_N) % FORMAT_N;
            if (sel == FR_FINAL && form[FR_SETS] == 1) {
                sel = (sel + d + FORMAT_N) % FORMAT_N; // the deciding set: only in a best of 3
            }
        } else if (screen == TennisMap.SC_MENU) {
            sel = MenuModel.step(sel, MENU_N, d); // no wrap, as the main menu (redesign §4.4)
            _menuAt = now;
        } else if (screen == TennisMap.SC_RESTORE) {
            sel = MenuModel.step(sel, restoreRows().size(), d);
        } else if (screen == TennisMap.SC_RESULT) {
            // Not finished -> won -> lost.
            ro = (ro + d + 3) % 3;
            _resultAt = now;
        }
        TennisFeedback.tap();
    }

    // START on FORMAT: the highlighted value.
    function change() as Void {
        if (sel == FR_SETS) {
            form[FR_SETS] = form[FR_SETS] == 3 ? 1 : 3;
        } else {
            form[sel] = 1 - form[sel];
        }
        TennisFeedback.tap();
    }

    // START on MENU.
    function choose(now as Number) as Void {
        if (sel == MI_SWAP) {
            if (Tennis.hit(enter(Tennis.L_SWAP), Tennis.E_REFUSED)) {
                screen = TennisMap.SC_PLAY;
                TennisFeedback.nope();
                return;
            }
            derive();
            toast = txt().swapped;
            toastColor = Ui.INK2;
            _toastUntil = now + NOTE_MS;
            screen = TennisMap.SC_PLAY;
            TennisFeedback.swap();
            return;
        }
        if (sel == MI_PAUSE) {
            screen = TennisMap.SC_PAUSED;
            _pauseA = Time.now().value();
        } else if (sel == MI_KEYS) {
            screen = TennisMap.SC_PLAY;
            keysUntil = now + KEYS_MS;
        } else if (sel == MI_END || sel == MI_DELETE) {
            screen = TennisMap.SC_CONFIRM;
            confirm = sel == MI_END ? CF_END : CF_DELETE;
            _menuAt = now;
        } else {
            screen = TennisMap.SC_PLAY;
        }
        TennisFeedback.tap();
    }

    // START on CONFIRM.
    function confirmed(now as Number) as Void {
        if (confirm == CF_END) {
            screen = TennisMap.SC_RESULT;
            early = true;
            ro = Tennis.RES_OPEN;
            _resultAt = now;
            TennisFeedback.tap();
            return;
        }
        discard();
        TennisMap.leave(_ks, now);
        TennisFeedback.undo();
    }

    // The recording and the stored match are dropped; nothing goes to the phone.
    function discard() as Void {
        closeRec(false, false);
        _liveClear = true;
        _liveDirty = false;
        screen = TennisMap.SC_SAVED; // never drawn: the view closes
    }

    function resume() as Void {
        var t = Time.now().value();
        if (t > _pauseA) {
            if (_pz.size() >= PARTS_MAX) {
                _pz[PARTS_MAX - 1][1] = t; // one span from the last one on
            } else {
                _pz.add([_pauseA, t] as Array<Number>);
            }
        }
        screen = TennisMap.SC_PLAY;
    }

    // BACK on RESULT: an early end goes back as it was; a match the score ended loses its
    // deciding point.
    function reopen(now as Number) as Void {
        screen = TennisMap.SC_PLAY;
        if (early) {
            early = false;
            TennisFeedback.tap();
            return;
        }
        undo(now);
    }

    // START on RESULT (`live`), or the restore's "end and save": the part is closed and saved,
    // the summary waits in tnPend until the phone acknowledges it. A match saved from RESTORE
    // ended when the app last wrote it, not now (hours may have passed: the phone matches
    // Garmin's records to the match by its span).
    function save(now as Number, live as Boolean) as Void {
        var last = _parts.size() - 1;
        var t = _parts[last][1];
        if (live) {
            t = partEnd(Time.now().value());
            _parts[last][1] = t;
        }
        var wasRec = recOn;
        var res = closeRec(true, false);
        saveFailed = false;
        if (wasRec) {
            _parts[last][3] = res[0];
            saveFailed = res[0] == 0;
        }
        // kcal: every part's; heart rate: Garmin's own for one part, else the samples of every
        // part (tnLive keeps their sums across the restart).
        if (res[1] + _kcPrev > 0) {
            kcal = res[1] + _kcPrev;
        }
        if (res[2] > 0 && last == 0) {
            hrAvg = res[2];
            hrMax = res[3];
        } else if (res[3] > hrMax) {
            hrMax = res[3];
        }
        noFit = true;
        for (var i = 0; i <= last; i++) {
            if (_parts[i][3] != 0) {
                noFit = false;
            }
        }
        var pend = loadPend();
        while (pend.size() >= PEND_MAX) {
            pend = pend.slice(1, pend.size());
        }
        pend.add(summary(t));
        _pend = pend;
        _pendDirty = true;
        _liveClear = true;
        _liveDirty = false;
        screen = TennisMap.SC_SAVED;
        savedAt = now;
        sync = SY_SENDING;
        _tries = 0;
        _sendAt = now;
        TennisFeedback.start();
    }

    // [sets me, sets opp, result, points me, points opp, format] for the recording's session
    // fields; the format as one number (sets + 10 ad + 100 tb + 1000 mtb + 10000 dbl +
    // 100000 first, the tennis design §4.4).
    function totals() as Array<Number> {
        var code = fmt[Tennis.F_SETS] + 10 * fmt[Tennis.F_AD] + 100 * fmt[Tennis.F_TB] + 1000 * fmt[Tennis.F_MTB]
            + 10000 * fmt[Tennis.F_DBL] + 100000 * fmt[Tennis.F_FIRST];
        return [st[Tennis.S_SM], st[Tennis.S_SO], resultNow(), st[Tennis.S_TPM], st[Tennis.S_TPO], code] as Array<Number>;
    }

    // The part is over: TennisRec closes it (saved or discarded; `partial`: the app is closing).
    // Every finished set without a lap gets one first; the set in play goes with the last lap.
    // [FIT saved 1 / 0, kcal, HR average, HR max], zeros when no part was open.
    function closeRec(save as Boolean, partial as Boolean) as Array<Number> {
        var res = [0, 0, 0, 0] as Array<Number>;
        if (_open) {
            _open = false;
            var rs = Tennis.sets(st);
            var r = rec();
            while (_lapped < rs.size() - 1) {
                var row = rs[_lapped];
                r.lap(_lapped, row[0], row[1], row[2], row[3]);
                _lapped += 1;
            }
            var lastLap = null;
            if (_lapped < rs.size()) {
                var lr = rs[_lapped];
                lastLap = [lr[0], lr[1], lr[2], lr[3]] as Array<Number>;
            }
            _lapDue = false;
            res = r.finish(save && recOn, totals(), lastLap, partial);
        }
        recOn = false;
        return res;
    }

    // The end of the part in play at epoch `t`: at most PART_MAX_S after its start.
    function partEnd(t as Number) as Number {
        var cap = _parts[_parts.size() - 1][0] + PART_MAX_S;
        return t > cap ? cap : t;
    }

    // RESTORE may add a part: there is room for one, and the match, with a whole part more,
    // still fits SPAN_MAX_S from its start.
    function canContinue() as Boolean {
        return _parts.size() < PARTS_MAX && Time.now().value() - _a <= SPAN_MAX_S - PART_MAX_S;
    }

    // RESTORE's rows (RI_*): "continue" only when canContinue().
    function restoreRows() as Array<Number> {
        if (canContinue()) {
            return [RI_CONTINUE, RI_SAVE, RI_DELETE] as Array<Number>;
        }
        return [RI_SAVE, RI_DELETE] as Array<Number>;
    }

    // The row of `ri` on RESTORE.
    function restoreAt(ri as Number) as Number {
        var rows = restoreRows();
        for (var i = 0; i < rows.size(); i++) {
            if (rows[i] == ri) {
                return i;
            }
        }
        return 0;
    }

    // The result as it stands: the engine's, or the owner's after an early end.
    function resultNow() as Number {
        return early ? ro : Tennis.result(st);
    }

    // The match summary for the phone (design §5.2). Untyped: Link takes it as it is. kc, ha and
    // hm only when known: the phone would take a 0 kcal over an import's.
    function summary(b as Number) {
        var d = {
            "t" => "tennis", "p" => 1, "m" => mid, "v" => ver, "st" => "end",
            "a" => _a, "b" => b, "du" => movingSecs(b), "f" => fmt, "g" => Tennis.sets(st),
            "r" => resultNow(), "pw" => [st[Tennis.S_TPM], st[Tennis.S_TPO]],
            "pl" => Tennis.pack(_log, _n), "pn" => _n, "ps" => _parts, "pz" => _pz
        };
        if (kcal > 0) {
            d.put("kc", kcal);
        }
        if (hrAvg > 0) {
            d.put("ha", hrAvg);
            d.put("hm", hrMax);
        }
        return d;
    }

    // RESTORE's START.
    function chooseRestore(now as Number) as Void {
        var rows = restoreRows();
        var ri = rows[sel < rows.size() ? sel : 0];
        if (ri == RI_SAVE) {
            save(now, false);
            return;
        }
        if (ri == RI_DELETE) {
            discard();
            TennisMap.leave(_ks, now);
            TennisFeedback.undo();
            return;
        }
        // Continue: a new part of the same match (restoreRows offers it only when it fits), and a
        // new revision, so its summary replaces any the phone has of the match (design §5.2).
        if (ver < 999) {
            ver += 1;
        }
        var t = Time.now().value();
        var g = _parts[_parts.size() - 1][2] + 1;
        _parts.add([t, t, g, 1] as Array<Number>);
        recOn = rec().start(mid, g);
        _open = true;
        if (!recOn) {
            _parts[_parts.size() - 1][3] = 0;
        }
        screen = _liveScreen;
        if (screen == TennisMap.SC_PAUSED) {
            _pauseA = t;
        }
        if (screen == TennisMap.SC_RESULT) {
            _resultAt = now;
        }
        TennisFeedback.start();
    }

    // ---- What the screen shows -------------------------------------------------

    // The engine's view of the match, cached after every change (the handler's only "work").
    function derive() as Void {
        status = Tennis.status(fmt, st);
        pressMe = Tennis.pressure(fmt, st, Tennis.ME);
        pressOpp = Tennis.pressure(fmt, st, Tennis.OPP);
        server = Tennis.server(st);
        side = Tennis.side(fmt, st);
        ptMe = Tennis.pointText(fmt, st, Tennis.ME);
        ptOpp = Tennis.pointText(fmt, st, Tennis.OPP);
        rows = Tennis.sets(st);
        var main = [] as Array<String>;
        var small = [] as Array<String>;
        var tb10 = st[Tennis.S_TB] == Tennis.TB_10;
        for (var i = 0; i < rows.size(); i++) {
            var r = rows[i];
            if (r[4] == Tennis.K_MTB || (r[4] == Tennis.K_OPEN && tb10)) {
                main.add(r[2].toString() + "-" + r[3].toString());
                small.add("");
            } else {
                main.add(r[0].toString() + "-" + r[1].toString());
                small.add(r[4] == Tennis.K_TB ? (r[0] > r[1] ? r[3] : r[2]).toString() : "");
            }
        }
        if (st[Tennis.S_DONE] == 0 && !tb10 && st[Tennis.S_PM] + st[Tennis.S_PO] > 0) {
            main.add(ptMe + "-" + ptOpp);
            small.add("");
        }
        tokMain = main;
        tokSmall = small;
    }

    // The top line of PLAY, highest priority first (design §2.4): the undo notice, the set-end
    // notice, the change of ends, match / set point, the deciding point, advantage, deuce, the
    // tiebreak, else the time (topIsTime).
    function computeTop(now as Number) as Void {
        var t = txt();
        topIsTime = false;
        if (toast.length() > 0 && now - _toastUntil < 0) {
            topText = toast;
            topColor = toastColor;
        } else if (setNote.length() > 0 && now - _setUntil < 0) {
            topText = setNote + " · " + setScore;
            topColor = setMine ? Ui.GO : Ui.INK;
        } else if (ends != EN_NONE) {
            topText = t.changeEnds;
            topColor = SKY;
        } else if (pressMe == Tennis.P_MATCH || pressOpp == Tennis.P_MATCH) {
            topText = t.matchPoint;
            topColor = pressMe == Tennis.P_MATCH ? Ui.GO : Ui.INK;
        } else if (pressMe == Tennis.P_SET || pressOpp == Tennis.P_SET) {
            topText = t.setPoint;
            topColor = pressMe == Tennis.P_SET ? Ui.GO : Ui.INK;
        } else if (status == Tennis.ST_DECIDING) {
            topText = t.deciding;
            topColor = Ui.INK;
        } else if (status == Tennis.ST_ADV_ME || status == Tennis.ST_ADV_OPP) {
            var mine = status == Tennis.ST_ADV_ME;
            topText = t.advantage + " " + toWho(mine ? Tennis.ME : Tennis.OPP);
            topColor = mine ? Ui.GO : Ui.INK;
        } else if (status == Tennis.ST_DEUCE) {
            topText = t.deuce;
            topColor = Ui.INK;
        } else if (status == Tennis.ST_TB7 || status == Tennis.ST_TB10) {
            topText = status == Tennis.ST_TB7 ? t.tb7 : t.tb10;
            topColor = Ui.INK2;
        } else {
            topText = "";
            topColor = Ui.INK3;
            topIsTime = true;
        }
    }

    // "Serve: me · right" (the bottom line of PLAY).
    function serveLine() as String {
        var t = txt();
        var who = server == Tennis.ME ? (fmt[Tennis.F_DBL] != 0 ? t.us : t.meWord) : (fmt[Tennis.F_DBL] != 0 ? t.them : t.opp);
        var where = side == Tennis.SIDE_CHOICE ? t.sideChoice : (side == Tennis.SIDE_RIGHT ? t.sideRight : t.sideLeft);
        return Ui.fill(fmt[Tennis.F_DBL] != 0 ? t.serveDblFmt : t.serveFmt, who) + " · " + where;
    }

    // "to me", "to opponent" (doubles: "to us", "to them").
    function toWho(who as Number) as String {
        var t = txt();
        if (fmt[Tennis.F_DBL] != 0) {
            return who == Tennis.ME ? t.toUs : t.toThem;
        }
        return who == Tennis.ME ? t.toMe : t.toOpp;
    }

    // The two lines of the format on SETUP.
    function formatLines() as Array<String> {
        var t = txt();
        var a = (form[FR_SETS] == 3 ? t.bestOf3 : t.oneSet) + " · " + (form[FR_AD] != 0 ? t.ad : t.noAd)
            + " · " + (form[FR_TYPE] != 0 ? t.doubles : t.singles);
        var b = form[FR_TB] != 0 ? t.tbAt : t.noTb;
        if (form[FR_SETS] == 3) {
            b = b + " · " + (form[FR_FINAL] != 0 ? t.mtbTo : t.fullThird);
        }
        return [a, b] as Array<String>;
    }

    // Moving time (s) at epoch `t`: every part, less the pauses.
    function movingSecs(t as Number) as Number {
        var s = 0;
        var last = _parts.size() - 1;
        for (var i = 0; i <= last; i++) {
            var b = i == last && inMatch() ? partEnd(t) : _parts[i][1];
            s += b - _parts[i][0];
        }
        for (var i = 0; i < _pz.size(); i++) {
            s -= _pz[i][1] - _pz[i][0];
        }
        if (screen == TennisMap.SC_PAUSED && t > _pauseA) {
            s -= t - _pauseA;
        }
        return s > 0 ? s : 0;
    }

    function hasHr() as Boolean {
        return hrMax > 0;
    }

    // The match is open (the scoreboard, its overlays and screens, the result).
    function inMatch() as Boolean {
        return screen == TennisMap.SC_PLAY || screen == TennisMap.SC_MENU || screen == TennisMap.SC_CONFIRM
            || screen == TennisMap.SC_PAUSED || screen == TennisMap.SC_RESULT;
    }

    function keysShown(now as Number) as Boolean {
        return screen == TennisMap.SC_PLAY && keysUntil != 0 && now - keysUntil < 0;
    }

    function ringFrac(now as Number) as Float {
        if (ends != EN_RING || ringMs <= 0) {
            return 0.0;
        }
        var left = ringMs - (now - ringAt);
        return left <= 0 ? 0.0 : left.toFloat() / ringMs.toFloat();
    }

    // SAVED: SY_SENDING, then SY_WAITING after SYNC_WAIT_MS, or SY_PHONE once acknowledged.
    function syncNow(now as Number) as Number {
        if (sync == SY_SENDING && now - savedAt >= SYNC_WAIT_MS) {
            return SY_WAITING;
        }
        return sync;
    }

    // ---- The tick (Session's timer, shown or not) ------------------------------

    function tick() as Void {
        ensure();
        var now = System.getTimer();
        perform(TennisMap.holdDue(_ks, now, screen, wrist, flags()), now);
        if (TennisMap.leaveDue(_ks, now)) {
            if (_open && !inMatch()) {
                closeRec(false, false);
            }
            store(now); // a delete or a save just before the exit is written first
            if (shown) {
                WatchUi.popView(WatchUi.SLIDE_IMMEDIATE);
            }
            return;
        }
        expire(now);
        if (inMatch()) {
            sampleHr();
        }
        var r = _rec;
        if (_lapDue && r != null) {
            _lapDue = false;
            var rs = Tennis.sets(st);
            while (_lapped < st[Tennis.S_SET] && _lapped < rs.size()) {
                var row = rs[_lapped];
                r.lap(_lapped, row[0], row[1], row[2], row[3]);
                _lapped += 1;
            }
        }
        store(now);
        resend(now);
        var sec = now / 1000;
        if (shown && (_dirty || sec != _sec)) {
            _sec = sec;
            _dirty = false;
            WatchUi.requestUpdate();
        }
    }

    // The timed parts of the screens.
    function expire(now as Number) as Void {
        if (toast.length() > 0 && now - _toastUntil >= 0) {
            toast = "";
            _dirty = true;
        }
        if (setNote.length() > 0 && now - _setUntil >= 0) {
            setNote = "";
            _dirty = true;
        }
        if (keysUntil != 0 && now - keysUntil >= 0) {
            keysUntil = 0;
            _dirty = true;
        }
        if (ends == EN_RING && now - ringAt >= ringMs) {
            ends = EN_NONE;
            _dirty = true;
        }
        if ((screen == TennisMap.SC_MENU || screen == TennisMap.SC_CONFIRM) && now - _menuAt >= MENU_IDLE_MS) {
            screen = TennisMap.SC_PLAY;
            _dirty = true;
        }
        if (screen == TennisMap.SC_RESULT && now - _resultAt >= RESULT_SAVE_MS) {
            save(now, true);
            _dirty = true;
        }
        if (inMatch() && _parts.size() > 0 && Time.now().value() - _parts[_parts.size() - 1][0] >= PART_MAX_S) {
            save(now, true); // a part as long as the phone takes: the match is saved as it stands
            _dirty = true;
        }
        if (screen == TennisMap.SC_SAVED && shown && now - savedAt >= SAVED_IDLE_MS) {
            TennisMap.leave(_ks, now);
        }
    }

    function sampleHr() as Void {
        var b = rec().bpm();
        if (b != bpmNow) {
            bpmNow = b;
            _dirty = true;
        }
        if (b > 0 && screen != TennisMap.SC_PAUSED) {
            _hrSum += b;
            _hrN += 1;
            hrAvg = _hrSum / _hrN;
            if (b > hrMax) {
                hrMax = b;
            }
        }
    }

    // Storage, never in a key handler. A saved summary is written before its match leaves
    // tnLive: when tnPend cannot be written (storage full), the match stays there for the
    // restore, and both are tried again on the next tick.
    function store(now as Number) as Void {
        var pend = _pend;
        if (_pendDirty && pend != null) {
            try {
                Application.Storage.setValue("tnPend", pend);
                _pendDirty = false;
            } catch (e) {
            }
        }
        try {
            if (_formDirty) {
                _formDirty = false;
                Application.Storage.setValue("tnFmt", form);
            }
            if (_liveClear) {
                if (!_pendDirty) {
                    _liveClear = false;
                    Application.Storage.deleteValue("tnLive");
                    Application.Storage.deleteValue("tnBoot");
                }
            } else if (inMatch() && now - _liveAt >= (_liveDirty ? LIVE_MS : LIVE_KEEP_MS)) {
                _liveDirty = false;
                writeLive(Time.now().value());
                _liveAt = now;
            }
            if (_bootClear) {
                _bootClear = false;
                Application.Storage.deleteValue("tnBoot");
            }
        } catch (e) {
        }
    }

    // Pending summaries go out in rounds, every RESEND_MS, every RESEND_SLOW_MS after
    // RESEND_FAST rounds. A round sends one summary per RESEND_GAP_MS: Link's queue holds 6
    // and drops the oldest waiting message when full, which would be another summary or a
    // press of a phone workout.
    function resend(now as Number) as Void {
        var link = _link;
        if (link == null || now - _sendAt < 0) {
            return;
        }
        var pend = loadPend();
        if (pend.size() == 0) {
            _sendIx = 0;
            _sendAt = now + RESEND_MS;
            return;
        }
        if (_sendIx >= pend.size()) {
            _sendIx = 0; // acknowledged ones left the list
        }
        if (_sendIx == 0) {
            _roundAt = now;
        }
        // This run's ws (a summary saved in an earlier run carried that run's), and t0, which
        // Link sets at each transmit.
        var d = pend[_sendIx];
        d.put("ws", link.ws);
        d.put(Proto.T0_KEY, now);
        link.send(d);
        _sendIx += 1;
        if (_sendIx < pend.size()) {
            _sendAt = now + RESEND_GAP_MS;
            return;
        }
        _sendIx = 0;
        _tries += 1;
        _sendAt = now + (_tries >= RESEND_FAST ? RESEND_SLOW_MS : RESEND_MS);
    }

    // ---- Storage ---------------------------------------------------------------

    function writeLive(t as Number) as Void {
        var last = _parts.size() - 1;
        if (last < 0) {
            return;
        }
        _parts[last][1] = partEnd(t);
        var sc = "play";
        if (screen == TennisMap.SC_PAUSED) {
            sc = "paused";
        } else if (screen == TennisMap.SC_RESULT) {
            sc = "result";
        }
        // A pause still open counts up to now, so a match closed while paused and then saved
        // from RESTORE leaves it out of the moving time.
        var pz = _pz;
        if (screen == TennisMap.SC_PAUSED && t > _pauseA) {
            pz = _pz.slice(0, _pz.size());
            if (pz.size() >= PARTS_MAX) {
                pz[PARTS_MAX - 1] = [pz[PARTS_MAX - 1][0], t] as Array<Number>;
            } else {
                pz.add([_pauseA, t] as Array<Number>);
            }
        }
        try {
            Application.Storage.setValue("tnLive", {
                "m" => mid, "v" => ver, "f" => fmt, "a" => _a, "pl" => Tennis.pack(_log, _n), "pn" => _n,
                "ps" => _parts, "pz" => pz, "g" => _parts[last][2], "ro" => early ? ro : -1, "sc" => sc,
                "rc" => recOn ? 1 : 0, "hr" => [_hrSum, _hrN, hrMax, _kcPrev]
            });
        } catch (e) {
        }
    }

    // A stored match, checked field by field and replayed; false (nothing changed) when any
    // check fails.
    function loadLive(d as Dictionary) as Boolean {
        var m = d["m"];
        var v = Proto.num(d["v"], 0);
        var f = nums(d["f"], 6, 6);
        var a = Proto.num(d["a"], 0);
        var pl = nums(d["pl"], 0, PACKED_MAX);
        var pn = Proto.num(d["pn"], -1);
        var ps = pairs(d["ps"], 4);
        var pz = pairs(d["pz"], 2);
        var g = Proto.num(d["g"], 0);
        var r = Proto.num(d["ro"], -2);
        var sc = d["sc"];
        if (!(m instanceof Lang.String) || !(sc instanceof Lang.String)) {
            return false;
        }
        if (f == null) {
            return false;
        }
        if (pl == null) {
            return false;
        }
        if (ps == null) {
            return false;
        }
        if (pz == null) {
            return false;
        }
        if (m.length() < 11 || m.length() > 14 || m.find("tw") != 0 || v < 1 || v > 999 || a <= 0
                || ps.size() < 1 || g < 1 || r < -1 || r > 2) {
            return false;
        }
        if (pn < 0 || pn > Tennis.PACK * pl.size()) {
            return false;
        }
        if ((f[0] != 1 && f[0] != 3) || f[1] < 0 || f[1] > 1 || f[2] < 0 || f[2] > 1 || f[3] < 0 || f[3] > 1
                || f[4] < 0 || f[4] > 1 || f[5] < 0 || f[5] > 1) {
            return false;
        }
        for (var i = 0; i < pl.size(); i++) {
            if (pl[i] < 0) {
                return false;
            }
        }
        var scr = TennisMap.SC_PLAY;
        if (sc.equals("paused")) {
            scr = TennisMap.SC_PAUSED;
        } else if (sc.equals("result")) {
            scr = TennisMap.SC_RESULT;
        } else if (!sc.equals("play")) {
            return false;
        }
        if (r >= 0 && scr != TennisMap.SC_RESULT) {
            return false; // the owner's result exists only after an early end, on RESULT
        }
        // The replay: every code known, none refused, the end where the screen says.
        var log = Tennis.unpack(pl, pn);
        var s = Tennis.init(f);
        var ckAt = [0] as Array<Number>;
        var ckSt = [Tennis.copy(s)] as Array<Array<Number> >;
        for (var i = 0; i < pn; i++) {
            var ev = Tennis.apply(f, s, log[i]);
            if (Tennis.hit(ev, Tennis.E_REFUSED)) {
                return false;
            }
            if (Tennis.hit(ev, Tennis.E_SET) && !Tennis.hit(ev, Tennis.E_MATCH)) {
                ckAt.add(s[Tennis.S_CK]);
                ckSt.add(Tennis.copy(s));
            }
        }
        var done = s[Tennis.S_DONE] != 0;
        if (done != (scr == TennisMap.SC_RESULT && r < 0)) {
            if (done || scr != TennisMap.SC_RESULT || r < 0) {
                return false;
            }
        }
        fmt = f;
        wrist = form[FR_WRIST];
        st = s;
        _log = log;
        _n = pn;
        _ckAt = ckAt;
        _ckSt = ckSt;
        mid = m;
        ver = v;
        _a = a;
        _parts = ps;
        if (Proto.num(d["rc"], 0) == 1) {
            // The part was still recording when the app stopped without closing it (a crash):
            // its FIT was never saved.
            _parts[_parts.size() - 1][3] = 0;
        }
        _pz = pz;
        _lapped = s[Tennis.S_SET]; // laps of the earlier part are in its FIT
        _lapDue = false;
        early = r >= 0;
        ro = r >= 0 ? r : Tennis.RES_OPEN;
        recOn = false;
        _liveScreen = scr;
        // The heart-rate samples and kcal of the earlier parts (absent in an older tnLive).
        var hr = nums(d["hr"], 4, 4);
        if (hr == null || hr[0] < 0 || hr[1] < 0 || hr[2] < 0 || hr[3] < 0) {
            hr = [0, 0, 0, 0] as Array<Number>;
        }
        _hrSum = hr[0];
        _hrN = hr[1];
        hrAvg = _hrN > 0 ? _hrSum / _hrN : 0;
        hrMax = hr[2];
        _kcPrev = hr[3];
        kcal = 0;
        quiet();
        _bootClear = false;
        return true;
    }

    // An array of `min`..`max` whole numbers, or null.
    function nums(v, min as Number, max as Number) as Array<Number> or Null {
        if (!(v instanceof Lang.Array) || v.size() < min || v.size() > max) {
            return null;
        }
        var out = [] as Array<Number>;
        for (var i = 0; i < v.size(); i++) {
            var n = Proto.numOrNull(v[i]);
            if (n == null) {
                return null;
            }
            out.add(n);
        }
        return out;
    }

    // At most PARTS_MAX rows of `w` whole numbers, or null.
    function pairs(v, w as Number) as Array<Array<Number> > or Null {
        if (!(v instanceof Lang.Array) || v.size() > PARTS_MAX) {
            return null;
        }
        var out = [] as Array<Array<Number> >;
        for (var i = 0; i < v.size(); i++) {
            var row = nums(v[i], w, w);
            if (row == null) {
                return null;
            }
            out.add(row);
        }
        return out;
    }

    function loadPend() as Array<Dictionary> {
        var pend = _pend;
        if (pend != null) {
            return pend;
        }
        var out = [] as Array<Dictionary>;
        try {
            var raw = Application.Storage.getValue("tnPend");
            if (raw instanceof Lang.Array) {
                for (var i = 0; i < raw.size() && out.size() < PEND_MAX; i++) {
                    var d = raw[i];
                    if (d instanceof Lang.Dictionary) {
                        out.add(d);
                    }
                }
            }
        } catch (e) {
        }
        _pend = out;
        return out;
    }

    // tnFmt, checked; the defaults (best of 3, ad, tiebreaks, match tiebreak, singles, left
    // wrist) for anything else.
    function loadForm() as Void {
        var f = null;
        try {
            f = nums(Application.Storage.getValue("tnFmt"), 6, 6);
        } catch (e) {
        }
        if (f != null && (f[0] == 1 || f[0] == 3)) {
            var ok = true;
            for (var i = 1; i < 6; i++) {
                if (f[i] < 0 || f[i] > 1) {
                    ok = false;
                }
            }
            if (ok) {
                form = f;
            }
        }
        wrist = form[FR_WRIST];
    }

    // ---- Plumbing --------------------------------------------------------------

    function ensure() as Void {
        if (_ks.size() == 0) {
            _ks = TennisMap.fresh();
            loadForm();
            st = Tennis.init(fmt);
            derive();
        }
    }

    // The tennis words, in the language of the watch's words now (Words: the phone's `lg`).
    function txt() as TennisTxt {
        var t = _txt;
        if (t == null || !t.lang.equals(Words.code)) {
            t = new TennisTxt(Words.code);
            _txt = t;
        }
        return t;
    }

    function rec() as TennisRec {
        var r = _rec;
        if (r == null) {
            r = new TennisRec(null);
            _rec = r;
        }
        return r;
    }

    function show() as Void {
        var v = _view;
        if (v == null) {
            v = new TennisView();
            _view = v;
        }
        shownChanged(true); // before onShow: a press right after the push is tennis's own
        _pushing = true;
        WatchUi.pushView(v, new TennisDelegate(), WatchUi.SLIDE_IMMEDIATE);
    }

    // TennisView became the top view, or stopped being it. A hide that arrives while the view
    // is being pushed again belongs to the pop before that push: it changes nothing, so a
    // press made right after the push (a held START) keeps its hold.
    function shownChanged(on as Boolean) as Void {
        if (!on && _pushing) {
            return;
        }
        if (on && shown) {
            _pushing = false;
        }
        if (on && !shown) {
            ensure();
            TennisMap.enter(_ks, System.getTimer());
        }
        shown = on;
        _dirty = true;
    }

    // RESTORE's first frame is up: the crash guard clears on the next tick (once, not on
    // every frame).
    function restoreDrawn() as Void {
        if (_bootArm) {
            _bootArm = false;
            _bootClear = true;
        }
    }

    function redraw() as Void {
        if (shown) {
            WatchUi.requestUpdate();
        }
    }

    // ---- The screenshot gallery (TennisShots) -----------------------------------

    // A clean slate: no stored tennis, the default format, `r` as the recording.
    (:gallery)
    function galleryReset(r as TennisRec) as Void {
        try {
            var keys = ["tnFmt", "tnLive", "tnPend", "tnBoot", "tnBad"] as Array<String>;
            for (var i = 0; i < keys.size(); i++) {
                Application.Storage.deleteValue(keys[i]);
            }
        } catch (e) {
        }
        _ks = [] as Array<Number>;
        _pend = null;
        form = [3, 1, 1, 1, 0, 0] as Array<Number>;
        bootBad = false;
        shown = false;
        _pushing = false;
        _rec = r;
        ensure();
        screen = TennisMap.SC_SETUP;
    }

    // A match on PLAY (or RESULT when the log ends it) that began `ago` seconds ago, built from
    // `log` by the same path as the presses, without their buzzes.
    (:gallery)
    function galleryMatch(f as Array<Number>, wr as Number, log as Array<Number>, ago as Number) as Void {
        fmt = f;
        wrist = wr;
        form[FR_WRIST] = wr;
        form[FR_TYPE] = f[Tennis.F_DBL];
        var t = Time.now().value() - ago;
        begin(t);
        mid = "tw" + t.toString();
        ver = 1;
        _parts = [[t, t, 1, 1] as Array<Number>] as Array<Array<Number> >;
        recOn = rec().start(mid, 1);
        _open = true;
        if (!recOn) {
            _parts[0][3] = 0; // scored without a recording, as after FAIL
        }
        screen = TennisMap.SC_PLAY;
        var now = System.getTimer();
        for (var i = 0; i < log.size(); i++) {
            var ev = enter(log[i]);
            if (Tennis.hit(ev, Tennis.E_MATCH)) {
                screen = TennisMap.SC_RESULT;
                _resultAt = now;
            }
        }
        _lapped = st[Tennis.S_SET];
        derive();
    }

    (:gallery)
    function galleryShow() as Void {
        show();
    }

    (:gallery)
    function galleryScreen(sc as Number) as Void {
        screen = sc;
        sel = 0;
        _menuAt = System.getTimer();
    }

    (:gallery)
    function galleryStats(avg as Number, max as Number, kc as Number) as Void {
        hrAvg = avg;
        hrMax = max;
        kcal = kc;
    }

    // SAVED as it shows `ms` after the save.
    (:gallery)
    function gallerySavedAgo(ms as Number) as Void {
        savedAt = System.getTimer() - ms;
    }

    // The open match into tnLive now, and out of memory, as after the app was closed.
    (:gallery)
    function galleryKeepLive() as Void {
        writeLive(Time.now().value());
        screen = TennisMap.SC_SETUP;
        st = Tennis.init(fmt);
        _log = [] as Array<Number>;
        _n = 0;
    }

    (:gallery)
    function galleryBoot(n as Number) as Void {
        try {
            Application.Storage.setValue("tnBoot", n);
        } catch (e) {
        }
    }
}

// The recording seam (design §7.1): it forwards to the Recorder's tennis region
// (ActivityRecording stays in Recorder.mc). Without a Recorder (null) nothing records, and it
// says so (no red dot, no "saved on the watch" for a recording that never ran).
class TennisRec {
    private var _r as Recorder or Null;

    function initialize(r as Recorder or Null) {
        _r = r;
    }

    // Starts part `g` of match `mid`: the heart-rate stream (sid = mid) and the FIT recording.
    // False when the recording could not start: the FAIL screen then offers scoring without it.
    function start(mid as String, g as Number) as Boolean {
        var r = _r;
        if (r == null) {
            return false;
        }
        return r.tennisStart(mid, g, System.getTimer());
    }

    // Set `set` (from 0) is over: its lap, with its games and tiebreak points.
    function lap(set as Number, gm as Number, go as Number, tbm as Number, tbo as Number) as Void {
        var r = _r;
        if (r != null) {
            r.tennisLap(set, gm, go, tbm, tbo);
        }
    }

    // Closes the part: saved (`save`) or discarded; `partial`: the app is closing. `totals` =
    // [sets me, sets opp, result, points me, points opp, format]; `last` the set in play for the
    // last lap [games me, games opp, tb me, tb opp] or null. Returns [FIT saved 1 / 0, kcal,
    // HR average, HR max] (0: unknown).
    function finish(save as Boolean, totals as Array<Number>, last as Array<Number> or Null,
            partial as Boolean) as Array<Number> {
        var r = _r;
        if (r == null) {
            return [0, 0, 0, 0] as Array<Number>;
        }
        return r.tennisEnd(save, totals, last, partial);
    }

    // The phone's heart-rate ack of the match (`tk`'s hg / hn).
    function ack(mid as String, hg as Number, hn as Number) as Void {
        var r = _r;
        if (r != null) {
            r.onAck(mid, hg, hn, System.getTimer());
        }
    }

    // The heart rate now, 0 when there is none.
    function bpm() as Number {
        var r = _r;
        if (r == null) {
            return 0;
        }
        return r.liveBpm(System.getTimer());
    }
}

// The tennis buzzes (design §2.5). All skipped when the watch's vibration is off; a new one
// replaces one still playing, so quick presses never queue buzzes.
module TennisFeedback {
    const T_POINT = 0;
    const T_GAME = 1;
    const T_SET = 2;
    const T_MATCH = 3;

    function play(seq as Array<Attention.VibeProfile>) as Void {
        var ds = System.getDeviceSettings();
        if (Attention has :vibrate && ds.vibrateOn) {
            Attention.vibrate(seq);
        }
    }

    function vibeOn() as Boolean {
        return System.getDeviceSettings().vibrateOn;
    }

    function v(duty as Number, ms as Number) as Attention.VibeProfile {
        return new Attention.VibeProfile(duty, ms);
    }

    // A point to `who`: one tick for me, two for the opponent; then a long one for a game, two
    // for a set, a very long one for the match.
    function point(who as Number, tail as Number) as Void {
        var seq = [v(70, 60)] as Array<Attention.VibeProfile>;
        if (who != Tennis.ME) {
            seq.add(v(0, 90));
            seq.add(v(70, 60));
        }
        if (tail != T_POINT) {
            seq.add(v(0, 150));
            seq.add(v(100, tail == T_MATCH ? 600 : 250));
        }
        if (tail == T_SET) {
            seq.add(v(0, 120));
            seq.add(v(100, 250));
        }
        play(seq);
    }

    // Undo: one strong long buzz with no tick in front, unlike any point (the phantom-press alarm).
    function undo() as Void {
        play([v(100, 400)] as Array<Attention.VibeProfile>);
    }

    function swap() as Void {
        play([v(70, 60), v(0, 60), v(70, 60), v(0, 60), v(70, 60)] as Array<Attention.VibeProfile>);
    }

    // Refused: a weak triple.
    function nope() as Void {
        play([v(25, 30), v(0, 60), v(25, 30), v(0, 60), v(25, 30)] as Array<Attention.VibeProfile>);
    }

    // The match starts (and a save): one firm buzz.
    function start() as Void {
        play([v(100, 300)] as Array<Attention.VibeProfile>);
    }

    // The menu, the key map, pause and resume, a list move, a format change.
    function tap() as Void {
        play([v(40, 40)] as Array<Attention.VibeProfile>);
    }
}

// The tennis screens of the screenshot gallery (Gallery.mc's steps "NN-tn-..."), each reached
// by the real path: a log through the engine as the presses enter it, then the presses
// themselves through TennisMap (keyDown, its releases), so the undo, the key map, the held
// menu, the confirmations, the save and the restore are the app's own.
(:gallery)
class TennisShots {
    // The gallery's session: the steps reach it through TennisRun and the views.
    function initialize(s as Session) {
    }

    // The step `name`; true when it put a view over the main one.
    function enter(name as String) as Boolean {
        var bo3 = [3, 1, 1, 1, 0, 0] as Array<Number>;
        var rec = new GalleryTennisRec(142, false, false);
        if (name.equals("69-tn-fail")) {
            rec = new GalleryTennisRec(0, true, false);
        } else if (name.equals("86-tn-saved-failed")) {
            rec = new GalleryTennisRec(141, false, true);
        } else if (name.equals("83-tn-result-won")) {
            rec = new GalleryTennisRec(0, false, false); // the heart rate the result shows stays 141 / 178
        } else if (name.equals("91-tn-saved-score")) {
            rec = new GalleryTennisRec(0, true, false); // scored without a recording
        }
        TennisRun.galleryReset(rec);

        if (name.equals("67-tn-setup")) {
            TennisRun.openSetup();
        } else if (name.equals("68-tn-format")) {
            TennisRun.openSetup();
            tap(TennisMap.K_START);
            tap(TennisMap.K_DOWN);
        } else if (name.equals("69-tn-fail")) {
            TennisRun.openSetup();
            tap(TennisMap.K_UP); // the recording cannot start
        } else if (name.equals("70-tn-play")) {
            playing(bo3, 0, plain());
        } else if (name.equals("71-tn-deuce")) {
            var log = set64();
            games(log, [0, 1, 0, 1] as Array<Number>);
            pts(log, [0, 1, 0, 1, 1, 0] as Array<Number>);
            playing(bo3, 0, log);
        } else if (name.equals("72-tn-advantage")) {
            var log = set64();
            games(log, [0, 1, 0, 1] as Array<Number>);
            pts(log, [0, 1, 0, 1, 1, 0, 0] as Array<Number>);
            playing(bo3, 0, log);
        } else if (name.equals("73-tn-tiebreak")) {
            var log = set64();
            games(log, [0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 1, 0] as Array<Number>);
            pts(log, [0, 1, 1, 0, 0, 1, 0] as Array<Number>);
            playing(bo3, 0, log);
        } else if (name.equals("74-tn-changeover")) {
            var log = set64();
            games(log, [0, 0] as Array<Number>);
            pts(log, [1, 1, 1] as Array<Number>);
            playing(bo3, 0, log);
            tap(TennisMap.K_DOWN); // 2-1: change ends, with the 90 s rest
        } else if (name.equals("75-tn-set-end")) {
            var log = [] as Array<Number>;
            games(log, [0, 1, 0, 1, 0, 1, 0, 1, 0] as Array<Number>);
            pts(log, [0, 0, 1, 0] as Array<Number>);
            playing(bo3, 0, log);
            tap(TennisMap.K_UP); // 6-4: the set-end notice and the set break
        } else if (name.equals("76-tn-match-point")) {
            var log = golden();
            playing(bo3, 0, log.slice(0, log.size() - 1)); // 9-8 in the match tiebreak
        } else if (name.equals("77-tn-undo")) {
            playing(bo3, 0, plain());
            tap(TennisMap.K_BACK);
        } else if (name.equals("78-tn-keymap")) {
            playing(bo3, 0, plain());
            tap(TennisMap.K_START);
        } else if (name.equals("79-tn-right-wrist")) {
            playing(bo3, TennisMap.W_RIGHT, plain());
            tap(TennisMap.K_UP); // the menu key on the right wrist: the key map
        } else if (name.equals("80-tn-menu")) {
            playing(bo3, 0, plain());
            TennisRun.press(TennisMap.K_START); // held: the menu opens on the tick at 0.6 s
        } else if (name.equals("81-tn-confirm-delete")) {
            playing(bo3, 0, plain());
            TennisRun.galleryScreen(TennisMap.SC_MENU);
            for (var i = 0; i < TennisRun.MI_DELETE; i++) {
                tap(TennisMap.K_DOWN);
            }
            tap(TennisMap.K_START);
        } else if (name.equals("82-tn-paused")) {
            playing(bo3, 0, plain());
            TennisRun.galleryScreen(TennisMap.SC_MENU);
            tap(TennisMap.K_DOWN);
            tap(TennisMap.K_DOWN);
            tap(TennisMap.K_START);
        } else if (name.equals("83-tn-result-won")) {
            result();
        } else if (name.equals("84-tn-result-open")) {
            playing(bo3, 0, plain());
            TennisRun.galleryScreen(TennisMap.SC_MENU);
            for (var i = 0; i < TennisRun.MI_END; i++) {
                tap(TennisMap.K_DOWN);
            }
            tap(TennisMap.K_START);
            TennisRun.confirmed(System.getTimer()); // ended early: the result can be set (no wait for the confirm guard)
        } else if (name.equals("85-tn-saved")) {
            result();
            tap(TennisMap.K_START);
        } else if (name.equals("86-tn-saved-failed")) {
            result();
            tap(TennisMap.K_START);
        } else if (name.equals("87-tn-saved-phone")) {
            result();
            tap(TennisMap.K_START);
            TennisRun.onPhone({ "t" => "state", "tk" => [TennisRun.mid, 1, -1, -1] } as Dictionary);
        } else if (name.equals("91-tn-saved-score")) {
            result();
            tap(TennisMap.K_START);
        } else if (name.equals("88-tn-saved-waiting")) {
            result();
            tap(TennisMap.K_START);
            TennisRun.gallerySavedAgo(TennisRun.SYNC_WAIT_MS + 1000);
        } else if (name.equals("89-tn-restore")) {
            TennisRun.galleryMatch(bo3, 0, plain(), 2440);
            TennisRun.galleryKeepLive();
            return TennisRun.restore();
        } else if (name.equals("90-tn-idle-note")) {
            TennisRun.galleryMatch(bo3, 0, plain(), 2440);
            TennisRun.galleryKeepLive();
            TennisRun.galleryBoot(2); // the restore failed twice
            TennisRun.restore();
            WatchUi.requestUpdate(); // MainView's idle draws the line (TennisDraw.idleNote)
            return false;
        } else {
            return false;
        }
        return true;
    }

    // A press as the firmware delivers it: key-down, its release, its onKey.
    private function tap(key as Number) as Void {
        TennisRun.press(key);
        TennisRun.release(key);
        TennisRun.fallback(key);
    }

    private function playing(f as Array<Number>, wr as Number, log as Array<Number>) as Void {
        TennisRun.galleryMatch(f, wr, log, 2440);
        TennisRun.galleryShow();
    }

    // The golden match, ended: 6-4 3-6 10-8, 1:37:12.
    private function result() as Void {
        TennisRun.galleryMatch([3, 1, 1, 1, 0, 0] as Array<Number>, 0, golden(), 5832);
        TennisRun.galleryStats(141, 178, 812);
        TennisRun.galleryShow();
    }

    // 6-4, 3-2, 30-15 (my last point).
    private function plain() as Array<Number> {
        var log = set64();
        games(log, [0, 1, 0, 1, 0] as Array<Number>);
        pts(log, [1, 0, 0] as Array<Number>);
        return log;
    }

    // A first set 6-4.
    private function set64() as Array<Number> {
        var log = [] as Array<Number>;
        games(log, [0, 1, 0, 1, 0, 1, 0, 1, 0, 0] as Array<Number>);
        return log;
    }

    // One love game per entry, won by it.
    private function games(log as Array<Number>, who as Array<Number>) as Void {
        for (var i = 0; i < who.size(); i++) {
            for (var k = 0; k < 4; k++) {
                log.add(who[i]);
            }
        }
    }

    private function pts(log as Array<Number>, who as Array<Number>) as Void {
        for (var i = 0; i < who.size(); i++) {
            log.add(who[i]);
        }
    }

    // The shared golden log (tools/fixtures/tennis-golden.json, case 1).
    private function golden() as Array<Number> {
        return Tennis.unpack([358630468, 352343296, 87041, 352342288, 335631361, 71652693, 1118481] as Array<Number>, 103);
    }
}

// The gallery's recording: a heart rate to show, and a start or a save that fails on demand.
(:gallery)
class GalleryTennisRec extends TennisRec {
    private var _bpm as Number;
    private var _failStart as Boolean;
    private var _failSave as Boolean;

    function initialize(bpm as Number, failStart as Boolean, failSave as Boolean) {
        TennisRec.initialize(null);
        _bpm = bpm;
        _failStart = failStart;
        _failSave = failSave;
    }

    function start(mid as String, g as Number) as Boolean {
        return !_failStart;
    }

    function finish(save as Boolean, totals as Array<Number>, last as Array<Number> or Null,
            partial as Boolean) as Array<Number> {
        return [save && !_failSave ? 1 : 0, 812, 141, 178] as Array<Number>;
    }

    function bpm() as Number {
        return _bpm;
    }
}
