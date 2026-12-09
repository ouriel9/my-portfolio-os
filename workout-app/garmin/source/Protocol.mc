import Toybox.Lang;

// Watch protocol v1 (docs/V2-CONTRACTS.md, section 7). The phone is the source
// of truth: it sends `state`, the watch shows it and sends back `hello` and `cmd`.
module Proto {
    const VERSION = 1;

    // Protocol health, from the `p` of the last message.
    const OK = 0;
    const WATCH_OLD = 1; // the phone speaks a newer protocol: update the watch app
    const PHONE_OLD = 2; // the phone speaks an older one: update the phone app

    // Phases (`ph`).
    const PH_IDLE = 0;
    const PH_READY = 1;
    const PH_WORKING = 2;
    const PH_REST = 3;
    const PH_DONE = 4;

    // Separator the phone puts between the name and the target in `nx`.
    const NX_SEP = " · ";

    // `k` (additive, requested in docs/v2-requests/garmin.md): "time" when the set
    // `r` is about is timed; `d` then holds its seconds (target in ready / working,
    // held in rest). Absent from older phones: reps then decide (a timed set has 0).
    const K_TIME = "time";

    function phase(name as String) as Number {
        if (name.equals("ready")) {
            return PH_READY;
        }
        if (name.equals("working")) {
            return PH_WORKING;
        }
        if (name.equals("rest")) {
            return PH_REST;
        }
        if (name.equals("done")) {
            return PH_DONE;
        }
        return PH_IDLE;
    }

    // Numbers can arrive as Number, Long, Float or Double, depending on how the
    // phone boxed them.
    function num(v, fallback as Number) as Number {
        if (v instanceof Lang.Number) {
            return v;
        }
        if (v instanceof Lang.Long || v instanceof Lang.Float || v instanceof Lang.Double) {
            return v.toNumber();
        }
        return fallback;
    }

    function numOrNull(v) as Number or Null {
        if (v instanceof Lang.Number) {
            return v;
        }
        if (v instanceof Lang.Long || v instanceof Lang.Float || v instanceof Lang.Double) {
            return v.toNumber();
        }
        return null;
    }

    function str(v, fallback as String) as String {
        if (v instanceof Lang.String) {
            return v;
        }
        return fallback;
    }

    // Messages are plain dictionaries (Communications.transmit sends them as is).
    // Left untyped on purpose: the dictionary literal's inferred type is not the
    // one Communications.TransmitType names, and untyped values pass the checker.
    function hello() {
        return { "t" => "hello", "p" => VERSION };
    }

    // On leaving the app (Exit app, or best effort when it stops): the phone takes
    // the rest-end alert back at once instead of up to 75 s later. Older phones
    // ignore an unknown `t`.
    function bye() {
        return { "t" => "bye", "p" => VERSION };
    }

    // `c`: start | finish | skip | reps | undo | end. `v`: absolute reps for `reps`.
    // `rv`: the revision of the state the press was made on.
    function cmd(c as String, v as Number or Null, rv as Number) {
        var m = { "t" => "cmd", "p" => VERSION, "c" => c, "rv" => rv };
        if (v != null) {
            m.put("v", v);
        }
        return m;
    }

    function isCmd(msg, c as String) as Boolean {
        if (msg instanceof Lang.Dictionary) {
            return c.equals(msg["c"]);
        }
        return false;
    }
}
