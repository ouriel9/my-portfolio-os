import Toybox.Lang;

// The watch's presses on their way to the phone (sync v4, docs/V3-CONTRACTS.md §15, D38), as
// pure functions, so tools/sync.test.mjs runs every rule in Node.
//
// Every press the watch accepts becomes an entry with a sequence number `q`, and stays in the
// pending list `p` until a phone state acknowledges it (`aq` >= q, for this run's `ws`). Each
// `cmd` carries the whole list (`cs`), so a lost message loses nothing: the next one, or a
// resend, carries the same entries, and the phone skips the ones it already handled.
//
// Entry: [q, c, sk, v, pt, x, pl], all Numbers. c and x are the codes below (Protocol maps them
// to the strings of the message); sk the stepKey shown when pressed (-1: "the cursor", after a
// degraded rest); v the value of reps / nreps / hold; pt the press time in phone session ms
// (-1 while the clock is unknown, see stamp); pl the press time on the watch.
//
// State `s`, eight Numbers: [ws, nextQ, undoQ, undoState, undoAt, lastTp, sentAt, backoff].
//   reps, nreps, hold: a newer value replaces the pending one of the same set (and the same
//     phase, for hold) and takes a new q, which a phone that saw the old one still applies.
//   At most CAP entries: then add refuses the press ("phone not connected").
//   Resend while anything is pending: 1 s, 2 s, 4 s, then every 5 s after the last send; a
//     state that acknowledges something starts the waits again.
//   Undo: 0 none, 1 sent, 2 deferred by the phone (`ad`), back to 0 when acknowledged without
//     `ad`; presses wait while it is busy, for UNDO_CAP_MS at most.
// Storage (`syncP`) and the message itself live in Session and Protocol: nothing here calls
// Toybox.
//
// Plain Monkey C only, like ButtonMap (no `and` / `or` / `has` / `new`, no method calls but
// Array.add / Array.size).
module Sync {
    // Commands (`c`).
    const C_START = 1;
    const C_LOG = 2;
    const C_REPS = 3;
    const C_NREPS = 4;
    const C_SKIP = 5;    // "End rest"
    const C_UNDO = 6;
    const C_PAUSE = 7;
    const C_RESUME = 8;
    const C_HOLD = 9;
    const C_AE = 10;     // auto pace: a hold reached its end
    const C_AS = 11;     // auto pace: a countdown reached its end
    const C_FINISH = 12; // auto pace: skip a hold (manual pace never sends it)

    // `x`: what an undo undoes, or the phase of a hold (+10 s).
    const X_NONE = 0;
    const X_LOGGED = 1;  // "l": the set just logged
    const X_STARTED = 2; // "s": the set running ("Cancel set")
    const X_HOLD = 3;    // "w": the hold itself
    const X_COUNT = 4;   // "r": the countdown before it

    // Entry fields.
    const E_Q = 0;
    const E_C = 1;
    const E_SK = 2;
    const E_V = 3;
    const E_PT = 4;
    const E_X = 5;
    const E_PL = 6;

    // State fields.
    const S_WS = 0;
    const S_NEXT_Q = 1;
    const S_UNDO_Q = 2;
    const S_UNDO = 3;
    const S_UNDO_AT = 4;
    const S_LAST_TP = 5;
    const S_SENT_AT = 6;
    const S_BACKOFF = 7;

    // Undo states.
    const U_NONE = 0;
    const U_SENT = 1;
    const U_DEFERRED = 2;

    const CAP = 16;
    const FIRST_WAIT_MS = 1000;
    const MAX_WAIT_MS = 5000;
    const UNDO_CAP_MS = 10000;
    // A state older than the last one by more than this is a phone clock that jumped back,
    // not one that crossed a newer state on the way (those are seconds apart).
    const TP_WINDOW_MS = 30000;

    // This run's id, from Time.now().value() and System.getTimer(): below 2^31, never 0.
    function wsOf(epochS as Number, timer as Number) as Number {
        var w = (epochS % 1000000) * 1000 + (timer % 1000 + 1000) % 1000;
        return w == 0 ? 1 : w;
    }

    // A new run (nextQ 1), or one restored from storage with its ws and nextQ.
    function make(ws as Number, nextQ as Number) as Array<Number> {
        return [ws, nextQ, 0, U_NONE, 0, -1, 0, 0] as Array<Number>;
    }

    // A run restored with the presses its last run could not send (syncP): an undo among them
    // still waits for the phone, from its press (or from now, when its time is not on this
    // timer: the watch restarted).
    function restored(s as Array<Number>, p as Array<Array>, now as Number) as Void {
        for (var i = 0; i < p.size(); i += 1) {
            var e = p[i];
            if (e[E_C] == C_UNDO) {
                var pl = e[E_PL] as Number;
                s[S_UNDO_Q] = e[E_Q];
                s[S_UNDO] = U_SENT;
                s[S_UNDO_AT] = now - pl >= 0 ? pl : now;
            }
        }
    }

    // The press as an entry at the end of the list: the new list, or null when the list is
    // full (the press is refused; nothing changed).
    function add(s as Array<Number>, p as Array<Array>, c as Number, sk as Number, v as Number,
            pt as Number, x as Number, pl as Number) as Array<Array> or Null {
        var coalesce = c == C_REPS || c == C_NREPS || c == C_HOLD;
        var out = [] as Array<Array>;
        for (var i = 0; i < p.size(); i += 1) {
            var e = p[i];
            if (!(coalesce && e[E_C] == c && e[E_SK] == sk && e[E_X] == x)) {
                out.add(e);
            }
        }
        if (out.size() >= CAP) {
            return null;
        }
        var q = s[S_NEXT_Q];
        s[S_NEXT_Q] = q + 1;
        out.add([q, c, sk, v, pt, x, pl]);
        if (c == C_UNDO) {
            s[S_UNDO_Q] = q;
            s[S_UNDO] = U_SENT;
            s[S_UNDO_AT] = pl;
        }
        return out;
    }

    // The presses' phone times (Clock state `c`), for the message and the replay alike. A tight
    // clock (Clock.tight: only then do the times go to the phone) dates every entry again, a
    // press restored from the last run too (that run's clock may have been a loose one).
    // Otherwise an entry pressed before the clock was known gets one once it is, and one pressed
    // in this run (q >= fromQ) gets it again from the clock as it is now (the first states after
    // a start can be old ones from the mailbox), while a restored press keeps its time.
    function stamp(p as Array<Array>, c as Array<Number>, fromQ as Number) as Void {
        if (!Clock.known(c)) {
            return;
        }
        var all = Clock.tight(c);
        for (var i = 0; i < p.size(); i += 1) {
            var e = p[i];
            if (all || e[E_PT] == -1 || e[E_Q] >= fromQ) {
                e[E_PT] = Clock.pressTime(c, e[E_PL]);
            }
        }
    }

    // A state with `tp`: false when it is older than the last one (it crossed a newer one on
    // the way) and must be ignored; otherwise it becomes the last one.
    function fresh(s as Array<Number>, tp as Number) as Boolean {
        var back = s[S_LAST_TP] - tp;
        if (back > 0 && back <= TP_WINDOW_MS) {
            return false;
        }
        s[S_LAST_TP] = tp;
        return true;
    }

    // The acknowledgement says a start, a log or an "End rest" of this run was handled: the
    // presses the watch predicts, so a state that then differs overrides one of them.
    function ackedCycle(s as Array<Number>, p as Array<Array>, aw as Number, aq as Number) as Boolean {
        if (aw != s[S_WS]) {
            return false;
        }
        for (var i = 0; i < p.size(); i += 1) {
            var e = p[i];
            var c = e[E_C];
            if (e[E_Q] <= aq && (c == C_START || c == C_LOG || c == C_SKIP)) {
                return true;
            }
        }
        return false;
    }

    // The undo's progress from a state's `aw`, `aq` and `ad` (-1 when absent). True once it is
    // resolved: the phone handled it and does not wait for its app any more.
    function undoAck(s as Array<Number>, aw as Number, aq as Number, ad as Number) as Boolean {
        if (aw != s[S_WS] || s[S_UNDO] == U_NONE) {
            return false;
        }
        if (ad == s[S_UNDO_Q]) {
            s[S_UNDO] = U_DEFERRED;
            return false;
        }
        if (aq >= s[S_UNDO_Q]) {
            s[S_UNDO] = U_NONE;
            return true;
        }
        return false;
    }

    // The entries still pending after a state of run `aw` acknowledged up to `aq` (only this
    // run's). Progress starts the resend waits again.
    function ack(s as Array<Number>, p as Array<Array>, aw as Number, aq as Number,
            now as Number) as Array<Array> {
        if (aw != s[S_WS]) {
            return p;
        }
        var out = [] as Array<Array>;
        for (var i = 0; i < p.size(); i += 1) {
            var e = p[i];
            if (e[E_Q] > aq) {
                out.add(e);
            }
        }
        if (out.size() < p.size()) {
            s[S_SENT_AT] = now;
            s[S_BACKOFF] = FIRST_WAIT_MS;
        }
        return out;
    }

    // Another plan (`sid`): presses made on the old one are void. Keeps ws and nextQ (the phone
    // skips any q it already saw from this ws).
    function clear(s as Array<Number>) as Array<Array> {
        s[S_UNDO_Q] = 0;
        s[S_UNDO] = U_NONE;
        s[S_UNDO_AT] = 0;
        s[S_LAST_TP] = -1;
        s[S_BACKOFF] = 0;
        return [] as Array<Array>;
    }

    // A cmd went out at `now`: `press` for a new press, false for a resend.
    function sent(s as Array<Number>, now as Number, press as Boolean) as Void {
        var b = s[S_BACKOFF];
        if (press || b < FIRST_WAIT_MS) {
            b = FIRST_WAIT_MS;
        } else {
            b = b * 2 > MAX_WAIT_MS ? MAX_WAIT_MS : b * 2;
        }
        s[S_BACKOFF] = b;
        s[S_SENT_AT] = now;
    }

    // Something is pending and its wait since the last send (or acknowledgement) is over; at
    // once when it never went out (restored from storage).
    function due(s as Array<Number>, p as Array<Array>, now as Number) as Boolean {
        return p.size() > 0 && (s[S_BACKOFF] == 0 || now - s[S_SENT_AT] >= s[S_BACKOFF]);
    }

    // How long the oldest pending entry has waited (ms), or -1 when nothing is pending: the
    // view's "late" dot and the heart-rate batches' pause read it.
    function age(p as Array<Array>, now as Number) as Number {
        var a = -1;
        for (var i = 0; i < p.size(); i += 1) {
            var e = p[i];
            var w = now - e[E_PL];
            if (w > a) {
                a = w;
            }
        }
        return a;
    }

    // An undo waits for the phone: cycle presses are refused meanwhile, UNDO_CAP_MS at most.
    function undoBusy(s as Array<Number>, now as Number) as Boolean {
        return s[S_UNDO] != U_NONE && now - s[S_UNDO_AT] <= UNDO_CAP_MS;
    }

    // True once, when a busy undo passed UNDO_CAP_MS ("the undo waits for the phone app"); its
    // entry stays pending.
    function undoExpired(s as Array<Number>, now as Number) as Boolean {
        if (s[S_UNDO] != U_NONE && now - s[S_UNDO_AT] > UNDO_CAP_MS) {
            s[S_UNDO] = U_NONE;
            return true;
        }
        return false;
    }
}
