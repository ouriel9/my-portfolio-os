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
// with shots.jungle (English), shots-he.jungle (Hebrew) or shots-fr.jungle (French) and a copy
// of manifest.xml whose entry is GalleryApp; monkey.jungle excludes everything marked :gallery,
// so the app itself does not carry any of it.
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
        // The first-run hint shows once per install: every gallery run shows it again. The language
        // is the build's (LangCode, shots-he.jungle), not the last run's `lg`.
        try {
            Application.Storage.deleteValue("otHint2");
            Application.Storage.deleteValue("lg");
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
                Graphics.FONT_LARGE, Graphics.FONT_NUMBER_MILD, Graphics.FONT_NUMBER_MEDIUM,
                Graphics.FONT_NUMBER_HOT, Graphics.FONT_NUMBER_THAI_HOT] as Array<Graphics.FontDefinition>;
            for (var i = 0; i < fonts.size(); i++) {
                System.println("FONT " + i.toString() + " height " + dc.getFontHeight(fonts[i]).toString()
                    + " ascent " + Graphics.getFontAscent(fonts[i]).toString()
                    + " width " + dc.getTextWidthInPixels(i < 5 ? "Set 1 · 80×8" : "1:23", fonts[i]).toString());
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
        "03-no-phone",
        "04-idle",
        "05-menu-idle",
        "06-keys-idle",
        "07-update-watch",
        "08-update-phone",
        "09-v2-ready",
        "10-v2-working",
        "11-v2-rest",
        "12-v2-rest-overtime",
        "13-v2-rest-timed",
        "14-v2-rest-next-exercise",
        "15-v2-done",
        "16-keys-v2",
        "17-hint",
        "18-go-first-set",
        "19-keys-v3",
        "20-working",
        "21-rest",
        "22-rest-pr",
        "23-rest-last-10",
        "24-go-late",
        "25-start-from-go",
        "26-done-predicted",
        "27-working-set-unknown",
        "28-rest-next-exercise",
        "28b-rest-next-reps",
        "29-go-long-name",
        "30-working-long-name",
        "30b-working-link-lost",
        "31-rest-link-lost",
        "32-rest-undo",
        "33-undone",
        "34a-undo-again",
        "34b-not-undone",
        "35-menu-rest",
        "36-menu-rest-exit",
        "37-menu-rest-undo",
        "38-confirm-end",
        "39-confirm-exit",
        "40-go-bodyweight",
        "41-menu-go",
        "42-go-sync-late",
        "42b-menu-sync-late",
        "43-rest-timed",
        "44-working-timed",
        "45-working-timed-over",
        "46-menu-working",
        "47-done",
        "48-done-undo-hint",
        "49-menu-done",
        "50-confirm-done",
        "51-stretch-go",
        "52-keys-auto",
        "53-stretch-hold",
        "54-stretch-switch",
        "55-stretch-prepare",
        "56-stretch-paused",
        "57-stretch-next-item",
        "58-stretch-last-hold",
        "59-menu-stretch",
        "60-v4-go",
        "61-v4-start",
        "62-v4-done-predicted",
        "63-v4-rest",
        "64-v4-working-late",
        "65-v4-menu-working",
        "66-v4-rest-degraded",
        // 3.2.0: the owner's fields and rest display (requests §9, §10, §15; D55-D57).
        "66b-fields-all-working",
        "66c-fields-all-rest",
        "66d-fields-all-go",
        "66e-fields-order-working",
        "66f-fields-none-rest",
        "66g-rest-up-total",
        "66h-rest-total-last10",
        "66i-trans-up-total",
        "66j-fields-all-stretch",
        "66k-rest-12h",
        // 3.2.0: the reps counted on the set screen (requests §7, D71).
        "66l-working-reps",
        "66m-working-reps-bodyweight",
        // Tennis (TennisShots in TennisRun.mc).
        "67-tn-setup",
        "68-tn-format",
        "69-tn-fail",
        "70-tn-play",
        "71-tn-deuce",
        "72-tn-advantage",
        "73-tn-tiebreak",
        "74-tn-changeover",
        "75-tn-set-end",
        "76-tn-match-point",
        "77-tn-undo",
        "78-tn-keymap",
        "79-tn-right-wrist",
        "80-tn-menu",
        "81-tn-confirm-delete",
        "82-tn-paused",
        "83-tn-result-won",
        "84-tn-result-open",
        "85-tn-saved",
        "86-tn-saved-failed",
        "87-tn-saved-phone",
        "88-tn-saved-waiting",
        "89-tn-restore",
        "90-tn-idle-note",
        "91-tn-saved-score"
    ] as Array<String>;

    // Every field in the settings' order, and the default (D56).
    private var _all as Array<Number> = [Ui.F_TIME, Ui.F_HR, Ui.F_ZONE, Ui.F_SET, Ui.F_EX, Ui.F_ELAPSED,
        Ui.F_KCAL, Ui.F_PREV, Ui.F_SYNC] as Array<Number>;
    private var _dflt as Array<Number> = [Ui.F_TIME, Ui.F_SET, Ui.F_HR, Ui.F_SYNC] as Array<Number>;

    private var _s as Session;
    private var _link as Link;
    private var _timer as Timer.Timer;
    private var _he as Boolean;
    private var _lang as String;  // the build's language: the `lg` of the gallery's states
    // The gallery's phone in French (shots-fr.jungle, watch-render --lang fr), by the English.
    private var _fr as Dictionary<String, String> = {
        "Barbell bench press" => "Développé couché à la barre",
        "Push-up" => "Pompes",
        "Single-arm dumbbell row on an incline bench" => "Rowing unilatéral haltère sur banc incliné",
        "Pull-up" => "Traction",
        "Plank" => "Gainage ventral",
        "Hamstring stretch" => "Étirement des ischio-jambiers",
        "Doorway chest stretch" => "Étirement des pectoraux à la porte",
        "Child's pose" => "Posture de l'enfant",
        "22.5 kg/hand" => "22,5 kg/main",
        "Rack 2, pins at 5" => "Rack 2, sécurités au 5",
        "Bench 3, incline 30" => "Banc 3, inclinaison 30"
    } as Dictionary<String, String>;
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
        _lang = s.txt.lang;
        _timer = new Timer.Timer();
    }

    function begin() as Void {
        System.println("GALLERY START " + _lang + " " + _steps.size().toString() + " steps");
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
        }
        _name = _steps[_i];
        _i += 1;
        _settle = SETTLE_MS;
        Ui.forceLate = false;
        _s.galleryReps(-1);
        if (!_name.equals("36-menu-rest-exit") && !_name.equals("37-menu-rest-undo")) {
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
            _settle = 5000; // nothing for 10 s: the hint and "Try again"
        } else if (name.equals("03-no-phone")) {
            _link.failed = true; // the hello did not go out
        } else if (name.equals("04-idle")) {
            _link.failed = false;
            idle();
            send();
        } else if (name.equals("05-menu-idle")) {
            showMenu();
        } else if (name.equals("06-keys-idle")) {
            showMenu();
            Modal.mode = Modal.KEYS; // the menu's "Keys"
        } else if (name.equals("07-update-watch")) {
            other(2); // the phone speaks a newer protocol
        } else if (name.equals("08-update-phone")) {
            other(0); // an older one

        // A v2 phone: no `ot`, no session, nothing recorded.
        } else if (name.equals("09-v2-ready")) {
            msg("ready", bench, 1, 4, 1, kg80, 8, 0);
            send();
        } else if (name.equals("10-v2-working")) {
            msg("working", bench, 1, 4, 1, kg80, 8, 0);
            kv("el", 23);
            kv("wt", 95);
            send();
        } else if (name.equals("11-v2-rest")) {
            msg("rest", bench, 2, 4, 1, kg80, 8, 1);
            rest(7, 83, benchNx, 160);
            send();
        } else if (name.equals("12-v2-rest-overtime")) {
            msg("rest", bench, 2, 4, 1, kg80, 8, 1);
            rest(115, -25, benchNx, 268);
            send();
        } else if (name.equals("13-v2-rest-timed")) {
            msg("rest", plank, 2, 3, 4, "", 0, 10);
            rest(10, 50, plankNx, 1900);
            kv("k", "time");
            kv("d", 45);
            send();
        } else if (name.equals("14-v2-rest-next-exercise")) {
            msg("rest", row, 1, 3, 2, hand, 10, 4);
            rest(4, 116, rowNx, 840);
            send();
        } else if (name.equals("15-v2-done")) {
            msg("done", "", 0, 0, 6, "", 0, 18);
            kv("wt", 3125);
            send();
        } else if (name.equals("16-keys-v2")) {
            msg("rest", bench, 2, 4, 1, kg80, 8, 1);
            rest(9, 81, benchNx, 3200);
            send();
            showMenu();
            Modal.mode = Modal.KEYS;

        // A v3 phone (the one-tap map); the watch records the workout (the red dot).
        } else if (name.equals("17-hint")) {
            _sid = "gallery-strength";
            msg("ready", bench, 1, 4, 1, kg80, 8, 0);
            v3(0);
            kv("mm", memo1);
            send();
        } else if (name.equals("18-go-first-set")) {
            _settle = 4000; // the first-run key map goes 6 s after it came
        } else if (name.equals("19-keys-v3")) {
            showMenu();
            Modal.mode = Modal.KEYS;
        } else if (name.equals("20-working")) {
            msg("working", bench, 1, 4, 1, kg80, 8, 0);
            v3(0);
            kv("el", 23);
            kv("wt", 95);
            send();
            _s.galleryBpm(142);
        } else if (name.equals("21-rest")) {
            msg("rest", bench, 2, 4, 1, kg80, 8, 1);
            v3(1);
            rest(7, 83, benchNx, 160);
            kv("nr", 8);
            kv("gn", 1);
            send();
            _s.galleryBpm(128);
        } else if (name.equals("22-rest-pr")) {
            msg("rest", bench, 3, 4, 1, kg80, 9, 2);
            v3(2);
            rest(12, 78, benchNx, 330);
            kv("nr", 8);
            kv("gn", 2);
            kv("pr", 1);
            send();
            _s.galleryBpm(131);
        } else if (name.equals("23-rest-last-10")) {
            msg("rest", bench, 3, 4, 1, kg80, 9, 2);
            v3(2);
            rest(81, 9, benchNx, 399);
            kv("nr", 8);
            kv("gn", 2);
            kv("pr", 1);
            send();
            _s.galleryBpm(124);
        } else if (name.equals("24-go-late")) {
            msg("rest", bench, 3, 4, 1, kg80, 9, 2);
            v3(2);
            rest(132, -42, benchNx, 450);
            kv("nr", 8);
            kv("gn", 2);
            kv("pr", 1);
            send();
        } else if (name.equals("25-start-from-go")) {
            _s.press(ButtonMap.B_START); // D38: START in GO starts the set ("Set 3 done" dimmed for 3 s)
        } else if (name.equals("26-done-predicted")) {
            _s.press(ButtonMap.B_START); // over 3 s later: done, the rest at once ("- -", "Set 3 done")
            _settle = 700;
        } else if (name.equals("27-working-set-unknown")) {
            _s.press(ButtonMap.B_START); // a start on that rest: the set's number is not known yet
        } else if (name.equals("28-rest-next-exercise")) {
            // The phone's answer to that start (set 4 under way) ends the watch's guess; then
            // the rest it sends when the set is done.
            msg("working", bench, 4, 4, 1, kg80, 8, 3);
            v3(3);
            kv("el", 3);
            send();
            msg("rest", row, 1, 3, 2, hand, 9, 4);
            v3(100);
            rest(4, 116, rowNx, 840);
            kv("nr", 10);
            kv("gn", 4);
            kv("mm", memo2);
            send();
            _s.galleryBpm(128);
        } else if (name.equals("28b-rest-next-reps")) {
            _s.press(ButtonMap.B_UP); // a reps edit: "Reps 10" in the top line for 1.5 s
            _settle = 600;
        } else if (name.equals("29-go-long-name")) {
            msg("ready", row, 1, 3, 2, hand, 10, 4);
            v3(100);
            kv("mm", memo2);
            kv("wt", 960);
            send();
        } else if (name.equals("30-working-long-name")) {
            msg("working", row, 1, 3, 2, hand, 10, 4);
            v3(100);
            kv("el", 31);
            kv("wt", 1000);
            send();
        } else if (name.equals("30b-working-link-lost")) {
            _link.failed = true; // the red top line on every workout screen, not only a rest
        } else if (name.equals("31-rest-link-lost")) {
            restRow(row, hand, rowNx, 20, 70, 1080);
            _s.galleryBpm(128);
            _link.failed = true; // a send did not go out after its retry
            Ui.forceLate = true; // and a press waits for the phone
        } else if (name.equals("32-rest-undo")) {
            _link.failed = false;
            restRow(row, hand, rowNx, 26, 64, 1086);
            _s.galleryBpm(127);
            _s.undo(); // the menu's "Undo last set": "Undoing" until the phone answers
            _settle = 500;
        } else if (name.equals("33-undone")) {
            // The phone's answer: the set is gone (one set fewer done, the rest before it).
            msg("rest", row, 1, 3, 2, hand, 10, 4);
            v3(100);
            rest(30, 60, rowNx, 1090);
            kv("nr", 10);
            kv("gn", 4);
            send();
            _settle = 500;
        } else if (name.equals("34a-undo-again")) {
            _s.undo();
            _settle = 1000;
        } else if (name.equals("34b-not-undone")) {
            // Still the same state once the phone had time to answer: it did not undo.
            msg("rest", row, 1, 3, 2, hand, 10, 4);
            v3(100);
            rest(34, 56, rowNx, 1094);
            kv("nr", 10);
            kv("gn", 4);
            send();
            _settle = 500;
        } else if (name.equals("35-menu-rest")) {
            restRow(row, hand, rowNx, 30, 60, 1100);
            showMenu();
        } else if (name.equals("36-menu-rest-exit")) {
            menuFocus(MenuModel.I_EXIT_REC); // the same menu, on Exit app
        } else if (name.equals("37-menu-rest-undo")) {
            menuFocus(MenuModel.I_UNDO); // and on its last row
        } else if (name.equals("38-confirm-end")) {
            restRow(row, hand, rowNx, 40, 50, 1110);
            showMenu();
            Modal.openConfirm(Modal.CF_END, true, System.getTimer());
        } else if (name.equals("39-confirm-exit")) {
            showMenu();
            Modal.openConfirm(Modal.CF_EXIT, true, System.getTimer());
        } else if (name.equals("40-go-bodyweight")) {
            msg("ready", pull, 1, 3, 3, "", 8, 8);
            v3(200);
            kv("wt", 1500);
            send();
        } else if (name.equals("41-menu-go")) {
            showMenu();
        } else if (name.equals("42-go-sync-late")) {
            Ui.forceLate = true;
        } else if (name.equals("42b-menu-sync-late")) {
            Ui.forceLate = true; // the mark stays on a menu over a workout
            showMenu();
        } else if (name.equals("43-rest-timed")) {
            msg("rest", plank, 2, 3, 4, "", 0, 12);
            v3(301);
            rest(15, 45, plankNx, 2300);
            kv("k", "time");
            kv("d", 45);
            kv("gn", 1);
            send();
            _s.galleryBpm(118);
        } else if (name.equals("44-working-timed")) {
            msg("working", plank, 2, 3, 4, "", 0, 12);
            v3(301);
            kv("k", "time");
            kv("d", 45);
            kv("el", 18);
            kv("wt", 2380);
            send();
            _s.galleryBpm(136);
        } else if (name.equals("45-working-timed-over")) {
            msg("working", plank, 2, 3, 4, "", 0, 12);
            v3(301);
            kv("k", "time");
            kv("d", 45);
            kv("el", 52);
            kv("wt", 2414);
            send();
        } else if (name.equals("46-menu-working")) {
            showMenu();
        } else if (name.equals("47-done")) {
            msg("done", "", 0, 0, 6, "", 0, 18);
            v3(-1);
            kv("wt", 3125);
            send();
            Shots.avgHr = 128; // what the recording would say (the simulator records no heart rate)
            Shots.kcal = 412;
        } else if (name.equals("48-done-undo-hint")) {
            _s.press(ButtonMap.B_LAP); // LAP in DONE: the notice shows 2 s, the menu sign amber
            _settle = 500;
        } else if (name.equals("49-menu-done")) {
            showMenu();
        } else if (name.equals("50-confirm-done")) {
            Modal.openConfirm(Modal.CF_END, false, System.getTimer()); // START on DONE

        // Stretching on auto pace (V3-SPEC §9.6): the watch counts the holds itself.
        } else if (name.equals("51-stretch-go")) {
            endRecording(); // the strength workout was saved on the phone
            Shots.avgHr = 0;
            Shots.kcal = 0;
            _sid = "gallery-stretch";
            _kind = "stretch";
            _ec = 3;
            _total = 5;
            stretch("ready", ham, 1, 2, 1, 0, 0, "r");
            hold(30, hamNx, "l", true, 10);
            send();
        } else if (name.equals("52-keys-auto")) {
            showMenu();
            Modal.mode = Modal.KEYS;
        } else if (name.equals("53-stretch-hold")) {
            stretch("working", ham, 1, 2, 1, 0, 0, "r");
            hold(30, hamNx, "l", true, 10);
            kv("el", 12);
            kv("wt", 25);
            send();
            _s.galleryBpm(96);
        } else if (name.equals("54-stretch-switch")) {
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
        } else if (name.equals("55-stretch-prepare")) {
            stretch("rest", chest, 1, 1, 2, 2, 100, "");
            kv("k", "time");
            kv("d", 30);
            kv("el", 3);
            kv("rl", 12);
            kv("nx", chestNx);
            kv("gn", 2);
            kv("nd", 30);
            kv("wt", 80);
            send();
            _s.galleryBpm(95);
        } else if (name.equals("56-stretch-paused")) {
            stretch("working", ham, 2, 2, 1, 1, 1, "l");
            hold(30, chestNx, "", false, 15);
            kv("el", 11);
            kv("pz", 1);
            kv("wt", 70);
            send();
            _s.galleryBpm(97);
        } else if (name.equals("57-stretch-next-item")) {
            stretch("working", ham, 2, 2, 1, 1, 1, "l");
            hold(30, chestNx, "", false, 15);
            kv("el", 14);
            kv("wt", 95);
            send();
            _s.galleryBpm(101);
        } else if (name.equals("58-stretch-last-hold")) {
            stretch("working", child, 1, 1, 3, 4, 200, "");
            hold(40, "", "", false, 0);
            kv("el", 9);
            kv("wt", 240);
            send();
            _s.galleryBpm(92);
        } else if (name.equals("59-menu-stretch")) {
            showMenu();

        // A sync v4 phone (V3-CONTRACTS §15): states with `cy`, the timers from the phone's anchors,
        // every press an entry shown at once (Cycle) and sent until a state acknowledges it.
        } else if (name.equals("60-v4-go")) {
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
        } else if (name.equals("61-v4-start")) {
            _s.press(ButtonMap.B_START); // WORKING at once, its timer from the press
        } else if (name.equals("62-v4-done-predicted")) {
            _s.press(ButtonMap.B_START); // over 3 s later: the REST `nn` previews, counting down
            _settle = 700;
        } else if (name.equals("63-v4-rest")) {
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
        } else if (name.equals("64-v4-working-late")) {
            _s.press(ButtonMap.B_START); // set 2 at once; no answer for 5 s: the hollow dot
            _settle = 5600;
        } else if (name.equals("65-v4-menu-working")) {
            showMenu(); // a set running: "Cancel set 2" (sync v4 phones only)
        } else if (name.equals("66-v4-rest-degraded")) {
            // No preview in the state (`nn`): done shows the REST it can, its length unknown.
            var at = System.getTimer();
            msg("working", bench, 2, 4, 1, kg80, 8, 1);
            v4(1, 99);
            kv("ps", at - 40000);
            kv("wt", 240);
            send();
            _s.press(ButtonMap.B_START);
            _settle = 700;

        // 3.2.0: every field on, in the settings' order (the time, the heart rate and its zone,
        // the set, the exercise, the workout's time, kcal, the previous set, the sync dot); then
        // another order, none, the rest display's choices and a 12-hour clock.
        } else if (name.equals("66b-fields-all-working")) {
            endRecording();
            _sid = "gallery-fields";
            _kind = "";
            _ec = 6;
            _total = 18;
            Shots.kcal = 186;
            var t0 = System.getTimer();
            // Set 1 ran, its rest logged 9, set 2 runs: the previous set is 80 × 9.
            msg("working", bench, 1, 4, 1, kg80, 8, 0);
            v4(0, 0);
            kv("ps", t0 - 60000);
            wf(_all);
            send();
            msg("rest", bench, 2, 4, 1, kg80, 9, 1);
            v4(1, 0);
            rest(5, 85, benchNx, 300);
            kv("ps", t0 - 5000);
            kv("re", t0 + 85000);
            kv("nr", 8);
            kv("gn", 1);
            wf(_all);
            send();
            msg("working", bench, 2, 4, 1, kg80, 8, 1);
            v4(1, 0);
            kv("ps", t0 - 24000);
            kv("wt", 438);
            wf(_all);
            send();
            _s.galleryBpm(142);
        } else if (name.equals("66c-fields-all-rest")) {
            var t1 = System.getTimer();
            msg("rest", bench, 3, 4, 1, kg80, 8, 2);
            v4(2, 0);
            rest(12, 78, benchNx, 510);
            kv("ps", t1 - 12000);
            kv("re", t1 + 78000);
            kv("nr", 8);
            kv("gn", 2);
            wf(_all);
            send();
            _s.galleryBpm(131);
        } else if (name.equals("66d-fields-all-go")) {
            msg("ready", bench, 3, 4, 1, kg80, 8, 2);
            v4(2, 0);
            kv("wt", 600);
            wf(_all);
            send();
        } else if (name.equals("66e-fields-order-working")) {
            var t2 = System.getTimer();
            msg("working", bench, 3, 4, 1, kg80, 8, 2);
            v4(2, 0);
            kv("ps", t2 - 14000);
            kv("wt", 640);
            wf([Ui.F_ELAPSED, Ui.F_KCAL, Ui.F_PREV, Ui.F_TIME] as Array<Number>);
            send();
            _s.galleryBpm(138);
        } else if (name.equals("66f-fields-none-rest")) {
            var t3 = System.getTimer();
            msg("rest", bench, 4, 4, 1, kg80, 8, 3);
            v4(3, 0);
            rest(20, 70, benchNx, 700);
            kv("ps", t3 - 20000);
            kv("re", t3 + 70000);
            kv("nr", 8);
            kv("gn", 3);
            wf([] as Array<Number>);
            send();
            _s.galleryBpm(129);
        } else if (name.equals("66g-rest-up-total")) {
            var t4 = System.getTimer();
            msg("rest", bench, 4, 4, 1, kg80, 8, 3);
            v4(3, 0);
            rest(82, 38, benchNx, 760);
            kv("ps", t4 - 82000);
            kv("re", t4 + 38000);
            kv("nr", 8);
            kv("gn", 3);
            kv("rd", Proto.RD_UP | Proto.RD_TOTAL);
            wf(_dflt);
            send();
            _s.galleryBpm(124);
        } else if (name.equals("66h-rest-total-last10")) {
            var t5 = System.getTimer();
            msg("rest", bench, 4, 4, 1, kg80, 8, 3);
            v4(3, 0);
            rest(112, 8, benchNx, 790);
            kv("ps", t5 - 112000);
            kv("re", t5 + 8000);
            kv("nr", 8);
            kv("gn", 3);
            kv("rd", Proto.RD_TOTAL);
            wf(_dflt);
            send();
            _s.galleryBpm(118);
        } else if (name.equals("66i-trans-up-total")) {
            var t6 = System.getTimer();
            msg("rest", row, 1, 3, 2, hand, 8, 4);
            v4(100, 0);
            rest(30, 150, rowNx, 900);
            kv("ps", t6 - 30000);
            kv("re", t6 + 150000);
            kv("nr", 10);
            kv("gn", 4);
            kv("rd", Proto.RD_UP | Proto.RD_TOTAL);
            wf(_dflt);
            send();
            _s.galleryBpm(121);
        } else if (name.equals("66j-fields-all-stretch")) {
            endRecording();
            _sid = "gallery-stretch-fields";
            _kind = "stretch";
            _ec = 3;
            _total = 5;
            stretch("working", ham, 1, 2, 1, 0, 0, "r");
            hold(30, hamNx, "l", true, 10);
            kv("el", 12);
            kv("wt", 25);
            wf(_all);
            send();
            _s.galleryBpm(96);
        } else if (name.equals("66k-rest-12h")) {
            // The default fields, on a watch that keeps a 12-hour clock: "6:42".
            endRecording();
            _sid = "gallery-12h";
            _kind = "";
            _ec = 6;
            _total = 18;
            Shots.kcal = 0;
            Ui.forceH12 = true;
            var t7 = System.getTimer();
            msg("rest", bench, 2, 4, 1, kg80, 8, 1);
            v4(1, 0);
            rest(7, 83, benchNx, 160);
            kv("ps", t7 - 7000);
            kv("re", t7 + 83000);
            kv("nr", 8);
            kv("gn", 1);
            wf(_dflt);
            send();
            _s.galleryBpm(128);
        } else if (name.equals("66l-working-reps")) {
            // A counted set (mv): 5 of the 8 so far.
            endRecording();
            Ui.forceH12 = false;
            _sid = "gallery-reps";
            _kind = "";
            _ec = 6;
            _total = 18;
            var t8 = System.getTimer();
            msg("working", bench, 2, 4, 1, kg80, 8, 1);
            v4(1, 0);
            kv("ps", t8 - 17000);
            kv("mv", 1);
            next(2, bench, 3, kg80, 8, benchNx);
            wf(_dflt);
            send();
            _s.galleryBpm(139);
            _s.galleryReps(5);
        } else if (name.equals("66m-working-reps-bodyweight")) {
            // No load: 11 of 15 push-ups.
            var t9 = System.getTimer();
            msg("working", tr("שכיבות סמיכה", "Push-up"), 1, 3, 2, "", 15, 4);
            v4(100, 0);
            kv("ps", t9 - 26000);
            kv("mv", 1);
            wf(_dflt);
            send();
            _s.galleryBpm(133);
            _s.galleryReps(11);
        } else if (name.find("-tn-") != null) {
            // Tennis, over an idle main screen.
            Ui.forceH12 = false;
            endRecording();
            idle();
            send();
            _top = new TennisShots(_s).enter(name);
        }
    }

    // A rest in the second exercise, the set after the first one logged.
    private function restRow(ex as String, w as String, nx as String, el as Number, rl as Number, wt as Number) as Void {
        msg("rest", ex, 2, 3, 2, w, 10, 5);
        v3(101);
        rest(el, rl, nx, wt);
        kv("nr", 10);
        kv("gn", 1);
        send();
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
        if (!ph.equals("idle")) {
            _d.put("lg", _lang); // the app's language, in every non-idle state
        }
    }

    private function kv(k as String, v as String or Number) as Void {
        _d.put(k, v);
    }

    // The owner's fields (`wf`, D56), as the phone sends them.
    private function wf(list as Array<Number>) as Void {
        _d.put("wf", list);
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

    // The drawn menu, as holding UP opens it.
    private function showMenu() as Void {
        Modal.close();
        Modal.openedAt = -100000;
        Modal.openMenu(_s, System.getTimer());
    }

    // The open menu again, on the row with this id.
    private function menuFocus(id as Number) as Void {
        var ids = Modal.ids;
        for (var i = 0; i < ids.size(); i++) {
            if (ids[i] == id) {
                Modal.sel = i;
            }
        }
        Modal.keyAt = System.getTimer();
        WatchUi.requestUpdate();
    }

    private function closeTop() as Void {
        if (_top) {
            _top = false;
            WatchUi.popView(WatchUi.SLIDE_IMMEDIATE);
        }
        if (Modal.isOpen()) {
            Modal.close();
        }
    }

    private function tr(he as String, en as String) as String {
        if (_he) {
            return he;
        }
        var fr = _lang.equals("fr") ? _fr[en] : null;
        return fr != null ? fr : en;
    }
}
