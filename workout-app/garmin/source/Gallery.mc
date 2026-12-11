import Toybox.Application;
import Toybox.Communications;
import Toybox.Graphics;
import Toybox.Lang;
import Toybox.System;
import Toybox.Time;
import Toybox.Timer;
import Toybox.WatchUi;

// The screenshot gallery (.github/workflows/watch-shots.yml): a build of the app that steps
// through every screen on a timer while the workflow photographs the simulator. It is built
// with shots.jungle (English) or shots-he.jungle (Hebrew) and a copy of manifest.xml whose
// entry is GalleryApp; monkey.jungle excludes everything marked :gallery, so the app itself
// does not carry any of it.
//
// The screens are the real ones, reached the real way: Session gets the `state` messages the
// phone sends (WorkoutWatch.java, docs/V3-WORKOUT-UX.md §2.8), and the presses, the menu and
// the confirmations go through Session as the buttons do. Only two things stand in for
// hardware the simulator lacks: the phone link (GalleryLink sends nothing, so no failed send
// puts "Phone not connected" on a screen that is not about it) and the heart-rate reading.
//
// Each step prints "SHOT <name>" once its screen is up and keeps it for AFTER_MS; the workflow
// photographs the simulator on that line. "00-cal" fills the screen with magenta first, so the
// workflow can find the display in the simulator window.
(:gallery)
class GalleryApp extends Application.AppBase {
    private var _s as Session or Null = null;
    private var _link as GalleryLink or Null = null;
    private var _g as GallerySteps or Null = null;

    function initialize() {
        AppBase.initialize();
    }

    function onStart(state as Dictionary?) as Void {
        session().start();
    }

    function onStop(state as Dictionary?) as Void {
        var s = _s;
        if (s != null) {
            s.stop();
        }
    }

    function getInitialView() as [WatchUi.Views] or [WatchUi.Views, WatchUi.InputDelegates] {
        var s = session();
        var g = new GallerySteps(s, link());
        _g = g;
        g.begin();
        return [new MainView(s), new MainDelegate(s)];
    }

    private function session() as Session {
        var s = _s;
        if (s != null) {
            return s;
        }
        // The first-run hint shows once per install: every gallery run shows it again.
        try {
            Application.Storage.deleteValue("otHint2");
        } catch (e) {
        }
        var made = new Session();
        made.galleryUse(link());
        _s = made;
        return made;
    }

    private function link() as GalleryLink {
        var l = _link;
        if (l != null) {
            return l;
        }
        var made = new GalleryLink();
        _link = made;
        return made;
    }
}

// The simulator has no phone: nothing is sent. `failed` stays as the gallery sets it.
(:gallery)
class GalleryLink extends Link {
    function initialize() {
        Link.initialize();
    }

    function send(msg as Communications.TransmitType) as Void {
    }

    function sendAux(msg as Communications.TransmitType, rec as Recorder) as Boolean {
        return false;
    }

    function tick(now as Number) as Void {
    }
}

// A colour no screen uses, over the whole display: the workflow finds the display by it.
// It also logs the system fonts' metrics once, so the workflow can compare the simulator's
// fonts of the two languages (the Hebrew run swaps them; tools/sim-hebrew-fonts.py).
(:gallery)
class GalleryCal extends WatchUi.View {
    private var _told as Boolean = false;

    function initialize() {
        View.initialize();
    }

    function onUpdate(dc as Graphics.Dc) as Void {
        dc.setColor(0xFF00FF, 0xFF00FF);
        dc.clear();
        if (!_told) {
            _told = true;
            var fonts = [Graphics.FONT_XTINY, Graphics.FONT_TINY, Graphics.FONT_SMALL, Graphics.FONT_MEDIUM,
                Graphics.FONT_LARGE] as Array<Graphics.FontDefinition>;
            for (var i = 0; i < fonts.size(); i++) {
                System.println("FONT " + i.toString() + " height " + dc.getFontHeight(fonts[i]).toString()
                    + " width " + dc.getTextWidthInPixels("Set 1 · 80×8", fonts[i]).toString());
            }
        }
    }
}

// The steps, in order. A name is the file name of its shot (he-<name>.png, en-<name>.png).
(:gallery)
class GallerySteps {
    const START_MS = 3000;  // after the app starts
    const SETTLE_MS = 1300; // from a step to its shot: the screen is drawn, a menu has slid in
    const AFTER_MS = 2200;  // the workflow takes the shot meanwhile

    private var _steps as Array<String> = [
        "00-cal",
        "01-connecting",
        "02-connecting-hint",
        "03-idle",
        "04-menu-idle",
        "05-update-watch",
        "06-update-phone",
        "07-v2-ready",
        "08-v2-working",
        "09-v2-rest",
        "10-v2-rest-overtime",
        "11-v2-rest-timed",
        "12-hint",
        "13-go-first-set",
        "14-working",
        "15-rest",
        "16-rest-pr",
        "17-rest-last-10",
        "18-go-late",
        "19a-start-from-go",
        "19b-done-predicted",
        "20-rest-next-exercise",
        "21-go-long-name",
        "22-working-long-name",
        "23-rest-link-lost",
        "24-rest-undo",
        "25-menu-rest",
        "26-menu-rest-bottom",
        "27-confirm-end",
        "28-confirm-exit",
        "29-go-bodyweight",
        "30-rest-timed",
        "31-working-timed",
        "32-done",
        "33-done-undo-hint",
        "34-menu-done",
        "35-stretch-go",
        "36-stretch-hold",
        "37-stretch-switch",
        "38-stretch-paused",
        "39-stretch-next-item",
        "40-stretch-last-hold",
        "41-menu-stretch",
        "42-v4-go",
        "43-v4-start",
        "44-v4-done-predicted",
        "45-v4-rest",
        "46-v4-working-late",
        "47-v4-menu-working",
        "48-v4-rest-degraded"
    ] as Array<String>;

    private var _s as Session;
    private var _link as Link;
    private var _timer as Timer.Timer;
    private var _he as Boolean;
    private var _i as Number = 0;
    private var _name as String = "";
    private var _settle as Number = 0;
    private var _top as Boolean = false; // a view over the main one (the gallery's, a menu, a confirmation)
    // The message being built, and the phone's side of it.
    private var _d as Dictionary = {} as Dictionary;
    private var _rv as Number = 100;
    private var _sid as String = "";
    private var _kind as String = "";
    private var _ec as Number = 6;
    private var _total as Number = 18;
    private var _peak as Number = 0;      // the most memory in use at a shot, in bytes
    private var _peakAt as String = "";

    function initialize(s as Session, link as Link) {
        _s = s;
        _link = link;
        _he = s.txt.rtl;
        _timer = new Timer.Timer();
    }

    function begin() as Void {
        System.println("GALLERY START " + (_he ? "he" : "en") + " " + _steps.size().toString() + " steps");
        _timer.start(method(:onStep), START_MS, false);
    }

    // The next step: its screen now, its shot after _settle.
    function onStep() as Void {
        if (_i >= _steps.size()) {
            closeTop();
            endRecording();
            var st = System.getSystemStats();
            System.println("MEMORY peak " + _peak.toString() + " of " + st.totalMemory.toString() + " at " + _peakAt);
            System.println("GALLERY END");
            System.exit();
            return;
        }
        _name = _steps[_i];
        _i += 1;
        _settle = SETTLE_MS;
        if (!_name.equals("26-menu-rest-bottom")) {
            closeTop();
        }
        enter(_name);
        _timer.start(method(:onShot), _settle, false);
    }

    function onShot() as Void {
        System.println("SHOT " + _name + " " + System.getTimer().toString());
        var st = System.getSystemStats();
        if (st.usedMemory > _peak) {
            _peak = st.usedMemory;
            _peakAt = _name;
        }
        _timer.start(method(:onStep), AFTER_MS, false);
    }

    private function enter(name as String) as Void {
        var bench = tr("לחיצת חזה במוט", "Barbell bench press");
        var row = tr("חתירה ביד אחת עם משקולת יד על ספסל משופע", "Single-arm dumbbell row on an incline bench");
        var pull = tr("מתח", "Pull-up");
        var plank = tr("פלאנק", "Plank");
        var ham = tr("מתיחת ירך אחורית", "Hamstring stretch");
        var chest = tr("מתיחת חזה בפתח דלת", "Doorway chest stretch");
        var child = tr("תנוחת הילד", "Child's pose");
        var kg80 = tr("80 ק״ג", "80 kg");
        var hand = tr("22.5 ק״ג לכל יד", "22.5 kg/hand");
        // `nx` as the phone writes it: "<name> · <load> × <reps>", "<name> · 45s".
        var benchNx = bench + " · " + kg80 + " × 8";
        var rowNx = row + " · " + hand + " × 10";
        var plankNx = plank + " · 45s";
        var hamNx = ham + " · 30s";
        var chestNx = chest + " · 30s";
        var memo1 = tr("מתלה 2, פינים בגובה 5", "Rack 2, pins at 5");
        var memo2 = tr("ספסל 3, שיפוע 30", "Bench 3, incline 30");

        if (name.equals("00-cal")) {
            WatchUi.pushView(new GalleryCal(), null, WatchUi.SLIDE_IMMEDIATE);
            _top = true;
        } else if (name.equals("01-connecting")) {
            // Nothing from the phone yet.
        } else if (name.equals("02-connecting-hint")) {
            _link.failed = true; // the hello did not go out
        } else if (name.equals("03-idle")) {
            idle();
            send();
        } else if (name.equals("04-menu-idle")) {
            showMenu();
        } else if (name.equals("05-update-watch")) {
            other(2); // the phone speaks a newer protocol
        } else if (name.equals("06-update-phone")) {
            other(0); // an older one

        // A v2 phone: no `ot`, no session, nothing recorded.
        } else if (name.equals("07-v2-ready")) {
            msg("ready", bench, 1, 4, 1, kg80, 8, 0);
            send();
        } else if (name.equals("08-v2-working")) {
            msg("working", bench, 1, 4, 1, kg80, 8, 0);
            kv("el", 23);
            kv("wt", 95);
            send();
        } else if (name.equals("09-v2-rest")) {
            msg("rest", bench, 2, 4, 1, kg80, 8, 1);
            rest(7, 83, benchNx, 160);
            send();
        } else if (name.equals("10-v2-rest-overtime")) {
            msg("rest", bench, 2, 4, 1, kg80, 8, 1);
            rest(115, -25, benchNx, 268);
            send();
        } else if (name.equals("11-v2-rest-timed")) {
            msg("rest", plank, 2, 3, 4, "", 0, 10);
            rest(10, 50, plankNx, 1900);
            kv("k", "time");
            kv("d", 45);
            send();

        // A v3 phone (the one-tap map); the watch records the workout (the red dot).
        } else if (name.equals("12-hint")) {
            _sid = "gallery-strength";
            msg("ready", bench, 1, 4, 1, kg80, 8, 0);
            v3(0);
            kv("mm", memo1);
            send();
        } else if (name.equals("13-go-first-set")) {
            _settle = 4000; // the hint goes 6 s after it came
        } else if (name.equals("14-working")) {
            msg("working", bench, 1, 4, 1, kg80, 8, 0);
            v3(0);
            kv("el", 23);
            kv("wt", 95);
            send();
        } else if (name.equals("15-rest")) {
            msg("rest", bench, 2, 4, 1, kg80, 8, 1);
            v3(1);
            rest(7, 83, benchNx, 160);
            kv("nr", 8);
            kv("gn", 1);
            send();
            _s.galleryBpm(128);
        } else if (name.equals("16-rest-pr")) {
            msg("rest", bench, 3, 4, 1, kg80, 9, 2);
            v3(2);
            rest(12, 78, benchNx, 330);
            kv("nr", 8);
            kv("gn", 2);
            kv("pr", 1);
            send();
            _s.galleryBpm(131);
        } else if (name.equals("17-rest-last-10")) {
            msg("rest", bench, 3, 4, 1, kg80, 9, 2);
            v3(2);
            rest(81, 9, benchNx, 399);
            kv("nr", 8);
            kv("gn", 2);
            kv("pr", 1);
            send();
            _s.galleryBpm(124);
        } else if (name.equals("18-go-late")) {
            msg("rest", bench, 3, 4, 1, kg80, 9, 2);
            v3(2);
            rest(132, -42, benchNx, 450);
            kv("nr", 8);
            kv("gn", 2);
            kv("pr", 1);
            send();
        } else if (name.equals("19a-start-from-go")) {
            _s.press(ButtonMap.B_START); // D38: START in GO starts the set ("Done" dimmed for 3 s)
        } else if (name.equals("19b-done-predicted")) {
            _s.press(ButtonMap.B_START); // over 3 s later: done, the rest at once ("--", "Set 3 done")
            _settle = 700;
        } else if (name.equals("20-rest-next-exercise")) {
            msg("rest", row, 1, 3, 2, hand, 9, 4);
            v3(100);
            rest(4, 116, rowNx, 840);
            kv("nr", 10);
            kv("gn", 4);
            kv("mm", memo2);
            send();
            _s.galleryBpm(128);
        } else if (name.equals("21-go-long-name")) {
            msg("ready", row, 1, 3, 2, hand, 10, 4);
            v3(100);
            kv("mm", memo2);
            kv("wt", 960);
            send();
        } else if (name.equals("22-working-long-name")) {
            msg("working", row, 1, 3, 2, hand, 10, 4);
            v3(100);
            kv("el", 31);
            kv("wt", 1000);
            send();
        } else if (name.equals("23-rest-link-lost")) {
            msg("rest", row, 2, 3, 2, hand, 10, 5);
            v3(101);
            rest(20, 70, rowNx, 1080);
            kv("nr", 10);
            kv("gn", 1);
            send();
            _s.galleryBpm(128);
            _link.failed = true; // a send did not go out after its retry
        } else if (name.equals("24-rest-undo")) {
            msg("rest", row, 2, 3, 2, hand, 10, 5);
            v3(101);
            rest(26, 64, rowNx, 1086);
            kv("nr", 10);
            kv("gn", 1);
            send();
            _s.galleryBpm(127);
            _s.undo(); // the menu's "Undo last set": "Undoing..." until the phone answers
            _settle = 500;
        } else if (name.equals("25-menu-rest")) {
            msg("rest", row, 2, 3, 2, hand, 10, 5);
            v3(101);
            rest(30, 60, rowNx, 1090);
            kv("nr", 10);
            kv("gn", 1);
            send();
            showMenu();
        } else if (name.equals("26-menu-rest-bottom")) {
            menuFocus(4); // the same menu, on its last item (Exit app, after Set N already done)
        } else if (name.equals("27-confirm-end")) {
            _s.confirmEnd();
            _top = true;
        } else if (name.equals("28-confirm-exit")) {
            _s.confirmExit();
            _top = true;
        } else if (name.equals("29-go-bodyweight")) {
            msg("ready", pull, 1, 3, 3, "", 8, 8);
            v3(200);
            kv("wt", 1500);
            send();
        } else if (name.equals("30-rest-timed")) {
            msg("rest", plank, 2, 3, 4, "", 0, 12);
            v3(301);
            rest(15, 45, plankNx, 2300);
            kv("k", "time");
            kv("d", 45);
            kv("gn", 1);
            send();
            _s.galleryBpm(118);
        } else if (name.equals("31-working-timed")) {
            msg("working", plank, 2, 3, 4, "", 0, 12);
            v3(301);
            kv("k", "time");
            kv("d", 45);
            kv("el", 18);
            kv("wt", 2380);
            send();
        } else if (name.equals("32-done")) {
            msg("done", "", 0, 0, 6, "", 0, 18);
            v3(-1);
            kv("wt", 3125);
            send();
        } else if (name.equals("33-done-undo-hint")) {
            _s.press(ButtonMap.B_LAP); // LAP in DONE: the notice shows 2 s
            _settle = 500;
        } else if (name.equals("34-menu-done")) {
            showMenu();

        // Stretching on auto pace (V3-SPEC §9.6): the watch counts the holds itself.
        } else if (name.equals("35-stretch-go")) {
            endRecording(); // the strength workout was saved on the phone
            _sid = "gallery-stretch";
            _kind = "stretch";
            _ec = 3;
            _total = 5;
            stretch("ready", ham, 1, 2, 1, 0, 0, "r");
            hold(30, hamNx, "l", true, 10);
            send();
        } else if (name.equals("36-stretch-hold")) {
            stretch("working", ham, 1, 2, 1, 0, 0, "r");
            hold(30, hamNx, "l", true, 10);
            kv("el", 12);
            kv("wt", 25);
            send();
            _s.galleryBpm(96);
        } else if (name.equals("37-stretch-switch")) {
            stretch("rest", ham, 2, 2, 1, 1, 1, "l");
            kv("k", "time");
            kv("d", 30); // the hold just logged
            kv("el", 4);
            kv("rl", 6);
            kv("nx", hamNx);
            kv("gn", 1);
            kv("sw", 1);
            kv("nd", 30);
            kv("wt", 46);
            send();
            _s.galleryBpm(99);
        } else if (name.equals("38-stretch-paused")) {
            stretch("working", ham, 2, 2, 1, 1, 1, "l");
            hold(30, chestNx, "", false, 15);
            kv("el", 11);
            kv("pz", 1);
            kv("wt", 70);
            send();
            _s.galleryBpm(97);
        } else if (name.equals("39-stretch-next-item")) {
            stretch("working", ham, 2, 2, 1, 1, 1, "l");
            hold(30, chestNx, "", false, 15);
            kv("el", 14);
            kv("wt", 95);
            send();
            _s.galleryBpm(101);
        } else if (name.equals("40-stretch-last-hold")) {
            stretch("working", child, 1, 1, 3, 4, 200, "");
            hold(40, "", "", false, 0);
            kv("el", 9);
            kv("wt", 240);
            send();
            _s.galleryBpm(92);
        } else if (name.equals("41-menu-stretch")) {
            showMenu();

        // A sync v4 phone (V3-CONTRACTS §15): states with `cy`, the timers from the phone's anchors,
        // every press an entry shown at once (Cycle) and sent until a state acknowledges it.
        } else if (name.equals("42-v4-go")) {
            endRecording(); // the stretching was saved on the phone
            _sid = "gallery-v4";
            _kind = "";
            _ec = 6;
            _total = 18;
            msg("ready", bench, 1, 4, 1, kg80, 8, 0);
            v4(0, 0);
            kv("mm", memo1);
            kv("wt", 60);
            next(1, bench, 2, kg80, 8, benchNx);
            send();
        } else if (name.equals("43-v4-start")) {
            _s.press(ButtonMap.B_START); // WORKING at once, its timer from the press
        } else if (name.equals("44-v4-done-predicted")) {
            _s.press(ButtonMap.B_START); // over 3 s later: the REST `nn` previews, counting down
            _settle = 700;
        } else if (name.equals("45-v4-rest")) {
            var t = System.getTimer();
            msg("rest", bench, 2, 4, 1, kg80, 8, 1);
            v4(1, 99); // both presses handled
            rest(21, 69, benchNx, 160);
            kv("ps", t - 21000);
            kv("re", t + 69000);
            kv("nr", 8);
            kv("gn", 1);
            next(2, bench, 3, kg80, 8, benchNx);
            send();
            _s.galleryBpm(126);
        } else if (name.equals("46-v4-working-late")) {
            _s.press(ButtonMap.B_START); // set 2 at once; no answer for 5 s: the hollow dot
            _settle = 5600;
        } else if (name.equals("47-v4-menu-working")) {
            showMenu(); // a set running: "Cancel set 2" (sync v4 phones only)
        } else if (name.equals("48-v4-rest-degraded")) {
            // No preview in the state (`nn`): done shows the REST it can, its length unknown.
            var at = System.getTimer();
            msg("working", bench, 2, 4, 1, kg80, 8, 1);
            v4(1, 99);
            kv("ps", at - 40000);
            kv("wt", 240);
            send();
            _s.press(ButtonMap.B_START);
            _settle = 700;
        }
    }

    // ---- The phone's messages (WorkoutWatch.state) ---------------------------------

    // The v2 keys of a `state`; the step adds the others.
    private function msg(ph as String, ex as String, sn as Number, sc as Number, en as Number,
            w as String, r as Number, sd as Number) as Void {
        _rv += 1;
        _d = {
            "t" => "state", "p" => 1, "ts" => Time.now().value(), "rv" => _rv, "ph" => ph,
            "ex" => ex, "sn" => sn, "sc" => sc, "en" => en, "ec" => _ec, "w" => w, "r" => r,
            "el" => 0, "sd" => sd, "st" => _total, "wt" => 0
        } as Dictionary;
    }

    private function kv(k as String, v as String or Number) as Void {
        _d.put(k, v);
    }

    private function send() as Void {
        _s.galleryFeed(_d);
    }

    // No workout on the phone.
    private function idle() as Void {
        msg("idle", "", 0, 0, 0, "", 0, 0);
        kv("ec", 0);
        kv("st", 0);
    }

    // A message in another protocol version.
    private function other(p as Number) as Void {
        _d = { "t" => "state", "p" => p } as Dictionary;
        send();
    }

    // A rest: seconds into it, seconds left (below 0: overtime), the cursor set's `nx`.
    private function rest(el as Number, rl as Number, nx as String, wt as Number) as Void {
        kv("el", el);
        kv("rl", rl);
        kv("nx", nx);
        kv("wt", wt);
    }

    // The v3 keys: the one-tap map, the session and its recording, the step key (-1: none).
    private function v3(sk as Number) as Void {
        kv("ot", 1);
        kv("sid", _sid);
        kv("rec", 1);
        if (_kind.length() > 0) {
            kv("ak", _kind);
        }
        if (sk >= 0) {
            kv("sk", sk);
        }
    }

    // The sync v4 keys: `cy`, the phone's session ms (the watch's own timer, for the gallery) and
    // the presses of this run it handled, up to `aq`.
    private function v4(sk as Number, aq as Number) as Void {
        v3(sk);
        kv("cy", 1);
        kv("tp", System.getTimer());
        kv("aw", _link.ws);
        kv("aq", aq);
    }

    // `nn`: the state after the set on screen is done, set `sn` of 4 of the first exercise next.
    private function next(sk as Number, ex as String, sn as Number, w as String, nr as Number,
            nx as String) as Void {
        _d.put("nn", { "sk" => sk, "ex" => ex, "sn" => sn, "sc" => 4, "en" => 1, "w" => w, "nr" => nr,
            "nx" => nx, "rl" => 90 } as Dictionary);
    }

    // A stretch step on auto pace; `side` "l", "r" or "".
    private function stretch(ph as String, ex as String, sn as Number, sc as Number, en as Number,
            sd as Number, sk as Number, side as String) as Void {
        msg(ph, ex, sn, sc, en, "", 0, sd);
        v3(sk);
        kv("au", 1);
        if (side.length() > 0) {
            kv("lr", side);
        }
    }

    // A hold's target, and what follows it (nothing after the last hold).
    private function hold(secs as Number, nx as String, nlr as String, sw as Boolean, nrs as Number) as Void {
        kv("k", "time");
        kv("d", secs);
        if (nx.length() == 0) {
            return;
        }
        kv("nx", nx);
        if (nlr.length() > 0) {
            kv("nlr", nlr);
        }
        if (sw) {
            kv("sw", 1);
        }
        kv("nrs", nrs);
    }

    // The phone ended the workout and saved it: so does the watch's recording.
    private function endRecording() as Void {
        if (_sid.length() > 0) {
            idle();
            kv("ls", _sid);
            kv("le", "save");
            send();
            _sid = "";
        }
    }

    // ---- Views ----------------------------------------------------------------

    private function showMenu() as Void {
        _s.openMenu(); // what holding UP opens
        _top = true;
    }

    // The open menu again, on item n: a menu shows its focus as it is pushed.
    private function menuFocus(n as Number) as Void {
        var cur = WatchUi.getCurrentView();
        var v = cur[0];
        var d = cur[1];
        if (v instanceof WatchUi.Menu2 && d != null) {
            WatchUi.popView(WatchUi.SLIDE_IMMEDIATE);
            focus(v as WatchUi.Menu2, n);
            WatchUi.pushView(v as WatchUi.Menu2, d as WatchUi.Menu2InputDelegate, WatchUi.SLIDE_IMMEDIATE);
        }
    }

    private function focus(m2 as WatchUi.Menu2, n as Number) as Void {
        m2.setFocus(n);
    }

    private function closeTop() as Void {
        if (_top) {
            _top = false;
            WatchUi.popView(WatchUi.SLIDE_IMMEDIATE);
        }
    }

    private function tr(he as String, en as String) as String {
        return _he ? he : en;
    }
}
