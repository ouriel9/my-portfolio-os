import Toybox.Lang;

// What the watch shows, and what a press does to it at once (sync v4, docs/V3-CONTRACTS.md
// §15, D38), as pure functions, so tools/cycle.test.mjs runs every rule in Node.
//
// The display record `d` is a Dictionary with the state's keys:
//   ph sk ex sn sc en ec w r nr nx gn sd st mm ps re nd k d pr nn pz pu rk mv
// ph is a Proto.PH_* code; k is 1 for a timed set (the set `r` is about), else 0; ex, w, nx and
// mm are Strings, shown and never compared; ps, re and pu are phone session ms (the phase
// start, the rest end, the pause); nn is the phone's preview of the state after the cursor set
// is done ({ph: Proto.PH_DONE} when that ends the plan), with NN_KEYS and rl; rk is 0 for a
// degraded rest whose length and next set are unknown, else 1; mv is the cursor set's movement
// class when the phone wants its reps counted (D71). Every other key is a Number. A key the phone
// did not send is absent, read as null.
//
// A press is predicted from the record alone, the moment it is accepted:
//   start (READY or REST, the set on screen): WORKING from the press, the GO target's reps.
//   log from WORKING ("done"): the REST that `nn` previews, counting down from the press; the
//     last set: DONE; no preview (offline beyond one cycle): a degraded REST, sk -1, rk 0. A
//     timed set's rest shows the seconds held, as the phone logs them; a counted set (v > 0)
//     its count as the reps logged.
//   log from READY or REST ("already done"): start, then done, at the same time; a timed set
//     only starts (the phone's LOG starts its hold).
//   reps / nreps: the logged set's reps / the GO target's reps (READY or WORKING: the set's
//     own). skip ("End rest"): GO now, while the countdown still runs (the phone ends nothing
//     else).
//   pause / resume / hold (auto pace): the pause, the shifted times, the new target.
//   undo, finish and the auto edges are not predicted: the phone's state shows them.
// Each prediction holds only while its set and phase still match, so replaying the pending
// presses on a newer phone state (replay) applies each one at most once and never on the
// wrong set. guard refuses a press that comes too soon after the last one on the screen.
// moved tells whether the phone's state disagrees with the screen (the override).
//
// Plain Monkey C only, like ButtonMap (no `and` / `or` / `has` / `new`, no method calls but
// Array.add / Array.size, no strings compared). Sync holds the command codes.
module Cycle {
    // guard
    const G_OK = 0;
    const G_EARLY = 1; // too soon after the last press on the screen
    const G_BUSY = 2;  // an undo waits for the phone

    const DONE_GUARD_MS = 3000;  // done: the set on screen ran this long (the phone's SET_GUARD_MS)
    const START_GUARD_MS = 2000; // start or "already done" this long after the log on screen
                                 // (the phone's START_GUARD_MS and LOG_GUARD_MS)

    const KEYS = ["ph", "sk", "ex", "sn", "sc", "en", "ec", "w", "r", "nr", "nx", "gn", "sd", "st",
        "mm", "ps", "re", "nd", "k", "d", "pr", "nn", "pz", "pu", "rk", "mv"] as Array<String>;
    // What the REST after a done takes from `nn` (with `rl`, its rest seconds).
    const NN_KEYS = ["sk", "ex", "sn", "sc", "en", "w", "nr", "nx", "mm", "nd", "mv"] as Array<String>;

    // A copy of the record (its keys that have a value).
    function copy(d as Dictionary) as Dictionary {
        var o = {};
        for (var i = 0; i < KEYS.size(); i += 1) {
            keep(o, d, KEYS[i]);
        }
        return o;
    }

    // o[k] = from[k] when it has a value.
    function keep(o as Dictionary, from as Dictionary, k as String) as Void {
        var v = from[k];
        if (v != null) {
            o[k] = v;
        }
    }

    // Whether the phone would apply command `c` for set `sk` (x: Sync.X_*) to the state on
    // screen (V3-CONTRACTS §15, "How the phone resolves entries"): the same set (sk -1 is "the
    // cursor", for start in READY or REST and for log in WORKING only) and phase.
    function valid(d as Dictionary, c as Number, sk as Number, x as Number) as Boolean {
        var ph = d["ph"];
        var rest = ph == Proto.PH_REST;
        var mine = sk != -1 && d["sk"] == sk;
        var gn = d["gn"];
        var logged = gn != null && gn > 0; // REST shows a logged set ("Set 2 · 8 logged")
        if (c == Sync.C_START) {
            return (ph == Proto.PH_READY || rest) && (mine || sk == -1);
        }
        if (c == Sync.C_LOG) {
            if (sk == -1) {
                return ph == Proto.PH_WORKING;
            }
            return mine && (ph == Proto.PH_READY || rest || ph == Proto.PH_WORKING);
        }
        if (c == Sync.C_REPS) {
            return mine && rest && logged;
        }
        if (c == Sync.C_NREPS) {
            return mine; // any phase of the cursor set (DONE has none)
        }
        if (c == Sync.C_SKIP || c == Sync.C_AS) {
            return mine && rest;
        }
        if (c == Sync.C_UNDO) {
            if (x == Sync.X_STARTED) {
                return mine && ph == Proto.PH_WORKING;
            }
            return mine && rest && logged;
        }
        if (c == Sync.C_PAUSE) {
            return mine && (ph == Proto.PH_WORKING || rest) && d["pz"] != 1;
        }
        if (c == Sync.C_RESUME) {
            return mine && d["pz"] == 1;
        }
        if (c == Sync.C_HOLD) {
            return mine && ((x == Sync.X_HOLD && ph == Proto.PH_WORKING) || (x == Sync.X_COUNT && rest));
        }
        if (c == Sync.C_FINISH || c == Sync.C_AE) {
            return mine && ph == Proto.PH_WORKING;
        }
        return false;
    }

    // Before a press is accepted: G_BUSY while an undo waits for the phone (every press but the
    // auto edges), G_EARLY for a done less than 3 s into the set on screen, or a start / "already
    // done" less than 2 s after the log on screen (a REST's ps is its log). pn: Clock.phoneNow.
    function guard(d as Dictionary, c as Number, pn as Number, undoBusy as Boolean) as Number {
        if (undoBusy && c != Sync.C_AE && c != Sync.C_AS) {
            return G_BUSY;
        }
        var ps = d["ps"];
        if (ps == null) {
            return G_OK;
        }
        var ph = d["ph"];
        if (c == Sync.C_LOG && ph == Proto.PH_WORKING) {
            return pn - ps < DONE_GUARD_MS ? G_EARLY : G_OK;
        }
        if ((c == Sync.C_START || c == Sync.C_LOG) && ph == Proto.PH_REST) {
            return pn - ps < START_GUARD_MS ? G_EARLY : G_OK;
        }
        return G_OK;
    }

    // The record after entry `e` (Sync's [q, c, sk, v, pt, x, pl]); `d` itself when it does not
    // apply or is not predicted. `d` is never changed.
    function apply(d as Dictionary, e as Array) as Dictionary {
        var c = e[Sync.E_C];
        var x = e[Sync.E_X];
        if (!valid(d, c, e[Sync.E_SK], x)) {
            return d;
        }
        var v = e[Sync.E_V];
        var pt = e[Sync.E_PT];
        if (c == Sync.C_START) {
            return started(d, pt);
        }
        if (c == Sync.C_LOG) {
            if (d["ph"] == Proto.PH_WORKING) {
                return done(d, pt, v);
            }
            var s = started(d, pt);
            return s["k"] == 1 ? s : done(s, pt, v); // a timed set only starts, as on the phone
        }
        var o = copy(d);
        if (c == Sync.C_REPS) {
            o["r"] = v;
        } else if (c == Sync.C_NREPS) {
            if (d["ph"] == Proto.PH_REST) {
                o["nr"] = v; // the GO target of a rest
            } else {
                o["r"] = v; // READY's own target, or the running set's (the phone's pending reps)
            }
        } else if (c == Sync.C_SKIP) {
            // The phone ends a countdown that still runs, nothing else (its endRest).
            var re = d["re"];
            var at = pt != -1 ? pt : d["ps"];
            if (re == null || at == null || re - at <= 0) {
                return d;
            }
            o["re"] = at;
        } else if (c == Sync.C_PAUSE) {
            o["pz"] = 1;
            o["pu"] = pt != -1 ? pt : null;
        } else if (c == Sync.C_RESUME) {
            var pu = d["pu"];
            if (pt != -1 && pu != null && pt - pu > 0) {
                // The times move on by the pause.
                var ps = d["ps"];
                var re = d["re"];
                if (ps != null) {
                    o["ps"] = ps + pt - pu;
                }
                if (re != null) {
                    o["re"] = re + pt - pu;
                }
            }
            o["pz"] = 0;
            o["pu"] = null;
        } else if (c == Sync.C_HOLD) {
            if (x == Sync.X_HOLD) {
                o["k"] = 1;
                o["d"] = v; // the hold's new target (s)
            } else {
                var ps = d["ps"];
                if (ps != null) {
                    o["re"] = ps + v * 1000; // the countdown's new length, from its start
                }
            }
        } else {
            return d;
        }
        return o;
    }

    // READY or REST -> WORKING at `pt`: the cursor set (a rest's ex sn sc en w already name it),
    // its GO target's reps (`nr`; else the reps on screen stay, the best guess after a degraded
    // rest) and, timed, its seconds (`nd`; READY's own k / d otherwise). The memo stays: the phone
    // shows it while the exercise's first set runs. rk stays as it was (a degraded rest's set is
    // still unknown). Running: the phone's start ends a pause.
    function started(d as Dictionary, pt as Number) as Dictionary {
        var o = copy(d);
        var nr = d["nr"];
        var nd = d["nd"];
        o["ph"] = Proto.PH_WORKING;
        o["ps"] = pt != -1 ? pt : null;
        if (nr != null) {
            o["r"] = nr;
        }
        if (nd != null) {
            o["k"] = 1;
            o["d"] = nd;
        } else if (d["ph"] != Proto.PH_READY) {
            o["k"] = 0; // a rest's k / d were the logged set's
            o["d"] = null;
        }
        o["nr"] = null;
        o["nd"] = null;
        o["re"] = null;
        o["nx"] = null;
        o["gn"] = null;
        o["pr"] = null;
        o["pz"] = null;
        o["pu"] = null;
        return o;
    }

    // WORKING -> the record after the set is done at `pt`, from the phone's preview `nn`; `v` > 0:
    // the reps counted (the phone logs them, WatchSync / workoutSession.ts).
    function done(w as Dictionary, pt as Number, v as Number) as Dictionary {
        var o = {};
        keep(o, w, "ec");
        keep(o, w, "st");
        var sd = w["sd"];
        o["sd"] = sd == null ? 1 : sd + 1;
        o["rk"] = 1;
        var n = w["nn"] as Dictionary or Null;
        if (n != null && n["ph"] == Proto.PH_DONE) {
            o["ph"] = Proto.PH_DONE;
            return o;
        }
        o["ph"] = Proto.PH_REST;
        keep(o, w, "r"); // the reps logged: the set's own (target or edited), or the count
        if (v > 0 && w["k"] != 1) {
            o["r"] = v;
        }
        keep(o, w, "k");
        keep(o, w, "d");
        var ps = w["ps"];
        if (w["k"] == 1 && pt != -1 && ps != null) {
            // A timed set logs the seconds held, rounded (the phone's finishLogged), not its target.
            var held = pt - ps;
            o["d"] = held > 0 ? Clock.div(held + 500, 1000) : 0;
        }
        var sn = w["sn"];
        if (sn != null) {
            o["gn"] = sn; // the set just logged
        }
        if (pt != -1) {
            o["ps"] = pt;
        }
        if (n == null) {
            // Offline beyond one cycle: the rest's length and the next set are not known; the
            // next start and done go out for "the cursor" (sk -1).
            o["sk"] = -1;
            o["rk"] = 0;
            return o;
        }
        for (var i = 0; i < NN_KEYS.size(); i += 1) {
            keep(o, n, NN_KEYS[i]);
        }
        var rl = n["rl"];
        if (pt == -1) {
            o["rk"] = 0;
        } else {
            o["re"] = rl == null ? pt : pt + rl * 1000;
        }
        return o;
    }

    // The pending presses replayed, in order, on the phone's latest state.
    function replay(base as Dictionary, p as Array<Array>) as Dictionary {
        var d = base;
        for (var i = 0; i < p.size(); i += 1) {
            d = apply(d, p[i]);
        }
        return d;
    }

    // (ph, sk, sd) as one Number, to tell whether the phone's state moved the cycle elsewhere.
    function key(d as Dictionary) as Number {
        var ph = d["ph"];
        var sk = d["sk"];
        var sd = d["sd"];
        return (ph == null ? 0 : ph) * 100000000 + (sk == null ? 0 : sk + 1) * 1000 + (sd == null ? 0 : sd);
    }

    // Whether record `b` shows the cycle elsewhere than `a`: another phase, set or sets done (the
    // override when `a` was the prediction of an acknowledged press). A degraded record does not
    // know its set (sk -1), so another record naming the set does not disagree with it.
    function moved(a as Dictionary, b as Dictionary) as Boolean {
        var sa = a["sk"];
        var sb = b["sk"];
        return a["ph"] != b["ph"] || a["sd"] != b["sd"] || (sa != sb && sa != -1 && sb != -1);
    }
}
