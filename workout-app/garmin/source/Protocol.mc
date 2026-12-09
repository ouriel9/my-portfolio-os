import Toybox.Lang;

// Watch protocol v1 (docs/V2-CONTRACTS.md, section 7). The phone is the source
// of truth: it sends `state`, the watch shows it and sends back `hello` and `cmd`.
module Proto {
    const VERSION = 1;
    // The watch app's level, sent in `hello` (V3-SPEC §5.5): 3 reads `ot` and `sid`, and sends
    // `log`, `nreps`, `hr` and `rec`. A v2 watch app sends none (the phone reads 2).
    const APP_LEVEL = 3;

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

    // A list of whole positive numbers, at most `max` of them (the auto-pace cues [cu]);
    // null when absent, malformed or empty.
    function nums(v, max as Number) as Array<Number> or Null {
        if (!(v instanceof Lang.Array)) {
            return null;
        }
        var out = [] as Array<Number>;
        for (var i = 0; i < v.size() && out.size() < max; i += 1) {
            var n = numOrNull(v[i]);
            if (n != null && n > 0) {
                out.add(n);
            }
        }
        return out.size() > 0 ? out : null;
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
        return { "t" => "hello", "p" => VERSION, "av" => APP_LEVEL };
    }

    // On leaving the app (Exit app, or best effort when it stops): the phone takes
    // the rest-end alert back at once instead of up to 75 s later. Older phones
    // ignore an unknown `t`.
    function bye() {
        return { "t" => "bye", "p" => VERSION };
    }

    // `c`: start | finish | skip | reps | undo | end (and log | nreps, see cmdSk). `v`: absolute
    // reps for `reps` and `nreps`.
    // `rv`: the revision of the state the press was made on.
    function cmd(c as String, v as Number or Null, rv as Number) {
        var m = { "t" => "cmd", "p" => VERSION, "c" => c, "rv" => rv };
        if (v != null) {
            m.put("v", v);
        }
        return m;
    }

    // `log` and `nreps` (V3-WORKOUT-UX §2.8, only after a state with `ot`): `sk` names the set,
    // so a copy that waited behind a heart-rate batch cannot land on another one.
    function cmdSk(c as String, v as Number or Null, rv as Number, sk as Number) {
        var m = cmd(c, v, rv);
        m.put("sk", sk);
        return m;
    }

    // Auto pace UP: the new total `v` (s) for the set `sk`, and `ph` the phase it was pressed in
    // ("w" the hold, "r" the countdown before it; V3-CONTRACTS §14.3), so a +10 s meant for the
    // countdown cannot land on the hold the phone started meanwhile.
    function holdCmd(v as Number, rv as Number, sk as Number, inHold as Boolean) {
        var m = cmdSk("hold", v, rv, sk);
        m.put("ph", inHold ? "w" : "r");
        return m;
    }

    // A heart-rate batch (V3-SPEC §5.3): one bpm a second from offset `o` (s) of segment `g`,
    // 0 = no reading; `e` = ms since the segment began, at sending; `kc` = kcal so far.
    function hr(sid as String, g as Number, o as Number, h as Array<Number>, e as Number,
            kc as Number or Null) {
        var m = { "t" => "hr", "p" => VERSION, "sid" => sid, "g" => g, "o" => o, "h" => h, "e" => e };
        if (kc != null) {
            m.put("kc", kc);
        }
        return m;
    }

    // A recording change (V3-SPEC §5.3), `st`: started | saved | discarded | failed. The
    // recorder adds the other keys.
    function rec(sid as String, g as Number, st as String) {
        return { "t" => "rec", "p" => VERSION, "sid" => sid, "g" => g, "st" => st };
    }

    function floatOrNull(v) as Float or Null {
        if (v instanceof Lang.Float) {
            return v;
        }
        if (v instanceof Lang.Number || v instanceof Lang.Long || v instanceof Lang.Double) {
            return v.toFloat();
        }
        return null;
    }

    // Both are `hold` commands for the same set (`sk`) and phase (`ph`). isCmd checked that both
    // are dictionaries; the casts tell the type checker (container access on an untyped value).
    function isHoldFor(a, b) as Boolean {
        if (isCmd(a, "hold") && isCmd(b, "hold")) {
            var da = a as Dictionary;
            var db = b as Dictionary;
            var ka = numOrNull(da["sk"]);
            return ka != null && ka == numOrNull(db["sk"]) && str(da["ph"], "").equals(str(db["ph"], ""));
        }
        return false;
    }

    function isCmd(msg, c as String) as Boolean {
        if (msg instanceof Lang.Dictionary) {
            return c.equals(msg["c"]);
        }
        return false;
    }
}
