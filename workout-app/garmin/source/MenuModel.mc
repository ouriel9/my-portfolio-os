import Toybox.Lang;

// What the watch shows it can do (docs/V3-WORKOUT-UX.md, owner directive 2) as pure
// functions, so every row is tested: tools/menu-model.test.mjs runs this file in Node.
//
// The menu (hold UP, hold BACK, or touch and hold), in this order, with only the items
// that apply:
//   Undo last set    a set was logged; not in a set of the one-tap map (there an undo
//                    would take back the start: Cancel set says so)
//   Set N already    the one-tap map before a set (READY, GO, REST) whose set is counted in
//   done             reps: the one-press log that START was before D38 (`log {sk}`)
//   Cancel set N     the one-tap map in a set: back to before its start (D38)
//   End rest         REST
//   Pause / Resume   auto pace (V3-SPEC §9.6)
//   End workout      during a workout: "End and save the workout?", then `end`. When the
//                    watch records, that one answer ends and saves both (the recording is
//                    saved when the idle `ls` / `le` arrive); no second question
//   Exit app         always. During a workout its sub-label says the workout goes on on
//                    the phone; while the watch records it asks first, and the recording
//                    so far is saved (V3-SPEC §7.1)
// Outside a workout the menu holds Tennis (a match scored on the watch, the tennis design
// §1.1) and Exit app.
//
// The START hint names what START does now: the action ButtonMap.cmd gives START.
//
// Plain Monkey C only, like ButtonMap (no `and` / `or` keywords, no Toybox calls).
module MenuModel {
    // Menu items.
    const I_UNDO = 1;
    const I_END_REST = 2;
    const I_PAUSE = 3;
    const I_RESUME = 4;
    const I_END = 5;
    const I_EXIT = 6;      // outside a workout
    const I_EXIT_ON = 7;   // during a workout: "The workout goes on on the phone"
    const I_EXIT_REC = 8;  // the same while the watch records: asks first
    const I_ALREADY_DONE = 9; // "Set N already done": log {sk} in one press (D38)
    const I_CANCEL_SET = 10;  // "Cancel set N": the set's start is undone (D38)
    // The drawn menu (MainView, Menus.mc: Modal) adds these.
    const I_BACK = 11;        // "Back to workout" ("Back" outside a workout and on DONE): closes it
    const I_KEYS = 12;        // "Keys": the key map
    const I_FINISH = 13;      // DONE: "Finish and save" (the End confirm)
    const I_UNDO_HOLD = 14;   // auto pace: "Undo last hold"
    // Tennis (TennisRun) outside a workout.
    const I_TENNIS = 15;      // "Tennis": the match setup
    const I_DROP_SAVED = 16;  // "Delete the saved match": a stored match the app could not load

    // What a row is, for its colour and the bottom line.
    const R_SAFE = 0;     // closes or shows something
    const R_NORMAL = 1;
    const R_GO = 2;       // finishes and saves
    const R_DANGER = 3;   // undoes: red, last

    // At most this many rows; "Keys" goes first when there are more.
    const MAX_ROWS = 6;
    // The drawn menu shows at most this many rows at a time (a window that follows the
    // highlight), so every row keeps a calm pitch on the 42 mm screen.
    const VISIBLE = 4;

    // START hint labels (at most 8 characters each).
    const L_NONE = 0;
    const L_START = 1;     // "Start": READY, GO and REST start the set (D38; a v2 phone's start)
    const L_DONE = 2;      // "Done": WORKING, the set is done (D38)
    const L_END_SET = 3;   // "End set": a v2 phone's WORKING
    const L_FINISH = 4;    // "Finish": DONE confirms the end
    const L_PAUSE = 5;     // auto pace
    const L_RESUME = 6;    // auto pace, paused

    // active: a workout runs on the phone; phase: Proto.PH_*; logged: a set was logged
    // ([sd] > 0); au / paused: the last state had `au` / `pz`; recording: the watch
    // records this workout; ot: the last state had `ot` (the one-tap map); repsSet: the set
    // START starts next is known ([sk]) and counted in reps, so one press can log it (a timed
    // set's one-press log only starts it on the phone).
    function items(active as Boolean, phase as Number, logged as Boolean, au as Boolean,
            paused as Boolean, recording as Boolean, ot as Boolean, repsSet as Boolean) as Array<Number> {
        var out = [] as Array<Number>;
        if (!active || phase == Proto.PH_IDLE) {
            out.add(I_TENNIS);
            out.add(I_EXIT);
            return out;
        }
        var oneTap = ot && !au;
        if (logged && !(oneTap && phase == Proto.PH_WORKING)) {
            out.add(I_UNDO);
        }
        if (oneTap && repsSet && (phase == Proto.PH_READY || phase == Proto.PH_REST)) {
            out.add(I_ALREADY_DONE);
        }
        if (oneTap && phase == Proto.PH_WORKING) {
            out.add(I_CANCEL_SET);
        }
        if (phase == Proto.PH_REST) {
            out.add(I_END_REST);
        }
        if (au && phase != Proto.PH_DONE) {
            out.add(paused ? I_RESUME : I_PAUSE);
        }
        out.add(I_END);
        out.add(recording ? I_EXIT_REC : I_EXIT_ON);
        return out;
    }

    // The START hint: L_NONE when START has nothing to name (outside a workout).
    function startLabel(phase as Number, countdownOver as Boolean, ot as Boolean,
            au as Boolean, paused as Boolean) as Number {
        var a = ButtonMap.cmd(ButtonMap.B_START, phase, countdownOver, ot, au);
        if (a == ButtonMap.A_START) {
            return L_START;
        }
        if (a == ButtonMap.A_DONE) {
            return L_DONE;
        }
        if (a == ButtonMap.A_FINISH) {
            return L_END_SET;
        }
        if (a == ButtonMap.A_CONFIRM_END) {
            return L_FINISH;
        }
        if (a == ButtonMap.A_PAUSE) {
            return paused ? L_RESUME : L_PAUSE;
        }
        return L_NONE;
    }

    // The drawn menu (redesign spec §4.2, §4.3): a safe first row, the state's safe actions,
    // Keys, End workout, Exit app, then the undoing rows, last; at most six, Keys dropped
    // first. countdownOver: a REST whose count reached 0 (GO), where End rest has nothing to
    // end. In auto pace the countdown is skipped with DOWN, so it has no End rest either.
    // Outside a workout: Back, Tennis, Keys, Exit app, and "Delete the saved match" last while
    // a stored match could not be loaded (savedBad, TennisRun's crash guard).
    function rows(active as Boolean, phase as Number, logged as Boolean, au as Boolean,
            paused as Boolean, recording as Boolean, ot as Boolean, repsSet as Boolean,
            countdownOver as Boolean, savedBad as Boolean) as Array<Number> {
        var out = [I_BACK] as Array<Number>;
        if (!active || phase == Proto.PH_IDLE) {
            out.add(I_TENNIS);
            out.add(I_KEYS);
            out.add(I_EXIT);
            if (savedBad) {
                out.add(I_DROP_SAVED);
            }
            return out;
        }
        var exit = recording ? I_EXIT_REC : I_EXIT_ON;
        var undo = au ? I_UNDO_HOLD : I_UNDO;
        if (phase == Proto.PH_DONE) {
            out.add(I_KEYS);
            out.add(I_FINISH);
            out.add(exit);
            if (logged) {
                out.add(undo);
            }
            return out;
        }
        var oneTap = ot && !au;
        if (phase == Proto.PH_REST && !au && !(oneTap && countdownOver)) {
            out.add(I_END_REST);
        }
        if (oneTap && repsSet && (phase == Proto.PH_READY || phase == Proto.PH_REST)) {
            out.add(I_ALREADY_DONE);
        }
        if (au) {
            out.add(paused ? I_RESUME : I_PAUSE);
        }
        var last = 0;
        if (oneTap && phase == Proto.PH_WORKING) {
            last = I_CANCEL_SET;
        } else if (logged) {
            last = undo;
        }
        var n = out.size() + 3 + (last > 0 ? 1 : 0);
        if (n <= MAX_ROWS) {
            out.add(I_KEYS);
        }
        out.add(I_END);
        out.add(exit);
        if (last > 0) {
            out.add(last);
        }
        return out;
    }

    function role(id as Number) as Number {
        if (id == I_UNDO || id == I_UNDO_HOLD || id == I_CANCEL_SET || id == I_DROP_SAVED) {
            return R_DANGER;
        }
        if (id == I_FINISH) {
            return R_GO;
        }
        if (id == I_BACK || id == I_KEYS) {
            return R_SAFE;
        }
        return R_NORMAL;
    }

    // The first row the window shows while row `sel` of `n` is highlighted: the highlight
    // keeps one row above it in view and, while there are rows below, two of them, so the
    // red undo row at the end shows two presses before it can be reached. The menu opens on
    // the first row with the window at the top.
    function first(sel as Number, n as Number) as Number {
        var top = sel - 1;
        if (top > n - VISIBLE) {
            top = n - VISIBLE;
        }
        return top > 0 ? top : 0;
    }

    // The highlighted row after UP (dir -1) or DOWN (+1): it stops at both ends (no wrap,
    // so a stray press cannot jump from the safe first row to the undo at the bottom).
    function step(sel as Number, n as Number, dir as Number) as Number {
        var next = sel + dir;
        if (next < 0) {
            return 0;
        }
        if (next > n - 1) {
            return n > 0 ? n - 1 : 0;
        }
        return next;
    }
}
