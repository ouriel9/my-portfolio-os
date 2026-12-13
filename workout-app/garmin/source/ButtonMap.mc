import Toybox.Lang;

// The watch button map (docs/V3-WORKOUT-UX.md section 2.8, decision D38) as one pure function,
// so every cell is tested: tools/button-map.test.mjs runs this file in Node.
//
// With `ot` (a v3 phone), manual pace (D38: the phone card's two taps, D33):
//   button      READY / GO / REST      WORKING   DONE
//   START       start the set          done      confirm end
//   LAP         start the set          done      "Undo: hold BACK"
//   UP / DOWN   REST: reps of the logged set; GO and READY: nreps of the GO target
//   long BACK   the menu (MenuModel: undo, "Set N already done", cancel the set, ...)
// GO is READY, or a rest whose count reached 0. The one-press log ("Set N already done") is a
// menu item, never a button.
// Without `ot` (a v2 phone): START starts / finishes / confirms the end, BACK
// undoes, UP / DOWN correct the logged reps in rest.
// With `au` (auto pace, V3-SPEC §9.6, V3-CONTRACTS §14.5), before DONE: START pauses or
// resumes (READY: starts the first hold), DOWN skips (finish in a hold, start in a
// countdown or READY), UP adds 10 s to the hold or the countdown (cmd hold with the new
// total), BACK undoes, long BACK is the menu.
//
// MenuModel.startLabel names the START action of this map on the screen (owner directive 2).
//
// Plain Monkey C only (no `and` / `or` keywords, no Toybox calls): the Node test
// strips the types and runs it as JavaScript.
module ButtonMap {
    // Buttons.
    const B_START = 0;     // START, or a tap on the screen
    const B_LAP = 1;       // BACK pressed briefly: Garmin's LAP
    const B_UP = 2;
    const B_DOWN = 3;
    const B_LONG_BACK = 4; // BACK held

    // What a press does.
    const A_NONE = 0;
    const A_START = 1;       // cmd start: the set begins (WORKING at once)
    const A_FINISH = 2;      // cmd finish: a v2 phone's set ends; auto pace skips a hold
    const A_LOG = 3;         // cmd log {sk} from READY / GO / REST: the menu's "Set N already done"
                             // (never a button since D38)
    const A_UNDO = 4;        // cmd undo (a v2 phone's BACK)
    const A_REPS = 5;        // cmd reps: the logged set's reps, absolute
    const A_NREPS = 6;       // cmd nreps {sk}: the GO target's reps, absolute
    const A_CONFIRM_END = 7; // "End and save the workout?"
    const A_MENU = 8;
    const A_UNDO_HINT = 9;   // DONE: "Undo: hold BACK" for 2 s
    const A_PAUSE = 10;      // auto pace: cmd pause, or resume when paused
    const A_HOLD = 11;       // auto pace: cmd hold {v: the target + 10 s, sk}
    const A_DONE = 12;       // cmd log {sk} from WORKING: the running set is done (D38)

    // phase: Proto.PH_*; countdownOver: the watch's own rest count reached 0 (GO
    // in a rest); ot: the last state had `ot`; au: it had `au`.
    function cmd(button as Number, phase as Number, countdownOver as Boolean, ot as Boolean,
            au as Boolean) as Number {
        if (phase == Proto.PH_IDLE) {
            return A_NONE;
        }
        if (button == B_LONG_BACK) {
            return A_MENU;
        }
        if (au && phase != Proto.PH_DONE) {
            return auto(button, phase);
        }
        if (!ot) {
            return v2(button, phase);
        }
        var go = phase == Proto.PH_READY || (phase == Proto.PH_REST && countdownOver);
        if (button == B_START || button == B_LAP) {
            if (phase == Proto.PH_WORKING) {
                return A_DONE; // the second tap: the set is done, the rest after it shows at once
            }
            if (phase == Proto.PH_DONE) {
                return button == B_START ? A_CONFIRM_END : A_UNDO_HINT;
            }
            return A_START; // the first tap, from READY, GO or a rest cut short: the set starts
        }
        if (button == B_UP || button == B_DOWN) {
            if (phase == Proto.PH_REST && !countdownOver) {
                return A_REPS;
            }
            if (go) {
                return A_NREPS;
            }
        }
        return A_NONE;
    }

    // Auto pace (V3-SPEC §9.6): the watch counts the holds and countdowns, the buttons steer them.
    function auto(button as Number, phase as Number) as Number {
        if (button == B_START) {
            return phase == Proto.PH_READY ? A_START : A_PAUSE;
        }
        if (button == B_DOWN) {
            return phase == Proto.PH_WORKING ? A_FINISH : A_START; // skip
        }
        if (button == B_LAP) {
            return A_UNDO;
        }
        if (button == B_UP && phase != Proto.PH_READY) {
            return A_HOLD; // +10 s
        }
        return A_NONE;
    }

    // The v2 map: what the buttons did before `ot`.
    function v2(button as Number, phase as Number) as Number {
        if (button == B_START) {
            if (phase == Proto.PH_WORKING) {
                return A_FINISH;
            }
            if (phase == Proto.PH_DONE) {
                return A_CONFIRM_END;
            }
            return A_START;
        }
        if (button == B_LAP) {
            return A_UNDO;
        }
        if ((button == B_UP || button == B_DOWN) && phase == Proto.PH_REST) {
            return A_REPS;
        }
        return A_NONE;
    }
}
