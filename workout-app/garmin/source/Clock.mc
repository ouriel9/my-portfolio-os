import Toybox.Lang;

// The phone's session clock as seen from the watch (sync v4, docs/V3-CONTRACTS.md §15, D38),
// as pure functions, so tools/clock.test.mjs runs every rule in Node.
//
// `off` = phone session ms - the watch's System.getTimer(). It is bounded from both sides,
// Cristian / NTP style, and never measured from one side only:
//   L (lower): a state stamped `tp` at sending and received at watch time t3 says the phone
//     read at least tp at t3, so off >= tp - t3.
//   U (upper): the phone's echo of a watch message (`tw` = its t0 at transmit, `tr` = the
//     phone's session ms at receipt) says the phone read at most tr at tw, so off <= tr - tw.
// Each bound loosens by 100 ppm of the time since it was taken (twice the worst crystal), so a
// slow drift never leaves the true offset outside. L > U means the phone's clock jumped: both
// restart from this message. The estimate is the middle of the two, or L + 500 ms of assumed
// transit while there is no echo yet. The offset the screen uses (`offD`) jumps to the
// estimate when it is more than 1.5 s off, and otherwise slews toward it by at most 100 ms per
// second, so a countdown never jumps a second.
//
// State `c`, nine Numbers: [hasL, L, lAt, hasU, U, uAt, hasD, offD, dAt]. Watch times wrap
// after 24.8 days, so times and offsets are compared by difference, never directly.
//
// Plain Monkey C only, like ButtonMap (no `and` / `or` / `has` / `new`, no method calls but
// Array.add / Array.size, integer division through div).
module Clock {
    // Indexes into the state.
    const HAS_L = 0;
    const L = 1;
    const L_AT = 2;
    const HAS_U = 3;
    const U = 4;
    const U_AT = 5;
    const HAS_D = 6;
    const OFF = 7;
    const D_AT = 8;

    const DRIFT_DIV = 10000;  // the bounds loosen by 1 ms per 10 s (100 ppm)
    const TRANSIT_MS = 500;   // assumed one-way transit while only L is known
    const JUMP_MS = 1500;     // a larger gap jumps instead of slewing
    const SLEW_DIV = 10;      // at most 1 ms per 10 ms (100 ms per second)
    const SPREAD_MS = 2000;   // press times go to the phone only from bounds this close

    // A clock that knows nothing: at start, and again on another `sid` (the session-ms origin
    // changed).
    function make() as Array<Number> {
        return [0, 0, 0, 0, 0, 0, 0, 0, 0] as Array<Number>;
    }

    // Integer division, truncated toward zero in Monkey C and in JavaScript alike.
    function div(a as Number, b as Number) as Number {
        return (a - a % b) / b;
    }

    // How much a bound taken `dt` ms ago has loosened.
    function drift(dt as Number) as Number {
        return dt > 0 ? div(dt, DRIFT_DIV) : 0;
    }

    // A state with `tp` (phone session ms at sending) received at watch time t3; `echo` when it
    // carries the echo of this run's own message (aw == ws): `tw` its t0, `tr` its receipt.
    function onState(c as Array<Number>, tp as Number, t3 as Number, echo as Boolean,
            tw as Number, tr as Number) as Void {
        var sL = tp - t3;
        if (c[HAS_L] == 1) {
            var l = c[L] - drift(t3 - c[L_AT]);
            c[L] = l - sL > 0 ? l : sL;
        } else {
            c[L] = sL;
        }
        c[HAS_L] = 1;
        c[L_AT] = t3;
        // The echo was true at tw: loosened to t3 like a kept bound. One from the future of
        // this watch (another run's timer) is not an echo.
        var useEcho = echo && t3 - tw >= 0;
        var sU = tr - tw + drift(t3 - tw);
        if (useEcho) {
            if (c[HAS_U] == 1) {
                var u = c[U] + drift(t3 - c[U_AT]);
                c[U] = u - sU < 0 ? u : sU;
            } else {
                c[U] = sU;
            }
            c[HAS_U] = 1;
            c[U_AT] = t3;
        }
        if (c[HAS_U] == 1 && c[L] - c[U] > 0) {
            // The phone's clock jumped: start again from this message alone.
            c[L] = sL;
            c[HAS_U] = 0;
            if (useEcho && sL - sU <= 0) {
                c[U] = sU;
                c[HAS_U] = 1;
            }
        }
    }

    // The best estimate of the offset (meaningful once known(c)).
    function estimate(c as Array<Number>) as Number {
        if (c[HAS_U] == 1) {
            return c[L] + div(c[U] - c[L], 2); // the middle, without adding two large offsets
        }
        return c[L] + TRANSIT_MS;
    }

    // Moves the screen's offset toward the estimate: on every state and every tick.
    function slew(c as Array<Number>, now as Number) as Void {
        if (c[HAS_L] == 0) {
            return;
        }
        var est = estimate(c);
        var gap = est - c[OFF];
        if (c[HAS_D] == 0 || gap > JUMP_MS || gap < -JUMP_MS) {
            c[OFF] = est;
        } else {
            var step = now - c[D_AT] > 0 ? div(now - c[D_AT], SLEW_DIV) : 0;
            if (gap > step) {
                c[OFF] = c[OFF] + step;
            } else if (gap < -step) {
                c[OFF] = c[OFF] - step;
            } else {
                c[OFF] = est;
            }
        }
        c[HAS_D] = 1;
        c[D_AT] = now;
    }

    // The screen has an offset (after the first slew of a state with `tp`).
    function known(c as Array<Number>) as Boolean {
        return c[HAS_D] == 1;
    }

    // Both bounds known and close: the press times are worth sending. Otherwise the phone dates
    // a press by its receipt less the watch's own age of the press (design §5.5), which a mailbox
    // state's loose lower bound cannot spoil.
    function tight(c as Array<Number>) as Boolean {
        return c[HAS_D] == 1 && c[HAS_U] == 1 && c[U] - c[L] <= SPREAD_MS;
    }

    // The phone's session ms now, as the screen counts it.
    function phoneNow(c as Array<Number>, now as Number) as Number {
        return now + c[OFF];
    }

    // A press at watch time `pl` in phone session ms (`pt`), with the offset the screen uses,
    // so a guard measured on the screen is the same gap between two `pt`; -1 while unknown. A
    // watch clock behind the phone's can read a press just after the session start as before it
    // (pt < 0): the phone clamps that to the phase start (V3-CONTRACTS §15), and a guard keeps
    // measuring the true gap. -1 itself is never a time.
    function pressTime(c as Array<Number>, pl as Number) as Number {
        if (c[HAS_D] == 0) {
            return -1;
        }
        var pt = pl + c[OFF];
        return pt == -1 ? -2 : pt;
    }

    // Whole seconds since `ps`, the phase start (0 before it).
    function elapsedS(ps as Number, pn as Number) as Number {
        var s = div(pn - ps, 1000);
        return s > 0 ? s : 0;
    }

    // Milliseconds left until `re`, the rest end (negative in overtime).
    function leftMs(re as Number, pn as Number) as Number {
        return re - pn;
    }

    // Whole seconds shown for `ms` left: any part of a second counts as one.
    function ceilS(ms as Number) as Number {
        return ms <= 0 ? 0 : div(ms + 999, 1000);
    }
}
