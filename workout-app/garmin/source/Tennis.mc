import Toybox.Lang;

// The tennis scoring engine as a pure module, so every rule is tested in Node:
// tools/tennis.test.mjs runs this file (tools/mc-module.mjs strips its types).
//
// A match is a format `fmt` and a log of codes: a point to me, a point to the opponent, or a
// server switch. The state `st` is one fixed array of LEN Numbers. `apply` changes it in place
// by one log entry and returns what happened as event flags. Undo replays the log from the
// last set checkpoint (TennisRun keeps the log and the checkpoints; a checkpoint replay always
// equals a full replay from `init`).
//
// The rules:
//   Game       advantage: won at 4 points or more with a lead of 2. No-ad: won at 4 points;
//              at 3-3 the next point decides, and the receiver chooses the side.
//              The server changes after every game.
//   Set        won at 6 games or more with a lead of 2 (6-4, 7-5). With tiebreaks, 6-6 starts a
//              tiebreak to 7 by 2; without, the set goes on until someone leads by 2.
//   Tiebreak   the first point is served by the player whose turn it is, then A B B A A B B ...;
//              the side is the deuce court on even points; ends change after every 6 points.
//              A 7-point tiebreak makes the set 7-6, and whoever served its first point
//              receives first in the next set.
//   Match      best of 1 or 3. In a best of 3 with a match tiebreak, 1-1 in sets starts a
//              tiebreak to 10 by 2 at once, served first by the next server in turn.
//   Ends       change after the odd games of each set (ITF rule 10: counted per set), with a
//              90 s rest except after a set's first game; at a set end when that set's game
//              total is odd (a 7-6 set counts 13). Every set end that does not end the match
//              has a 120 s set break. A set-ending game never also gets the 90 s rest.
//
// Plain Monkey C only, like ButtonMap: no `and` / `or` keywords, no Toybox, no method calls
// but Array.add, no explicit local types, no integer division but exact ones.
module Tennis {
    // The format `fmt` (the summary's `f`, in this order).
    const F_SETS = 0;    // best of 1 or 3
    const F_AD = 1;      // 1 advantage, 0 no-ad
    const F_TB = 2;      // 1 a tiebreak to 7 at 6-6
    const F_MTB = 3;     // 1 the deciding set is a match tiebreak to 10 (best of 3 only)
    const F_FIRST = 4;   // who serves first: ME or OPP
    const F_DBL = 5;     // 1 doubles (the engine follows the serving team only)

    const ME = 0;
    const OPP = 1;

    // The state `st`.
    const S_SM = 0;      // sets won: me
    const S_SO = 1;      // sets won: the opponent
    const S_GM = 2;      // games in the current set
    const S_GO = 3;
    const S_PM = 4;      // points in the current game or tiebreak
    const S_PO = 5;
    const S_TB = 6;      // TB_NONE, TB_7 or TB_10
    const S_TBF = 7;     // who served the first point of the current tiebreak
    const S_SRV = 8;     // who serves the current game (in a tiebreak it equals S_TBF)
    const S_SET = 9;     // the current set, from 0
    const S_DONE = 10;   // 1 once the match is over
    const S_WIN = 11;    // -1, ME or OPP
    const S_TPM = 12;    // points won in the match
    const S_TPO = 13;
    const S_CK = 14;     // log entries applied when the current set began (its checkpoint index)
    const S_N = 15;      // log entries applied (so a set end can set S_CK)
    const H0 = 16;       // the sets played: 3 rows of HW, [games me, games opp, tb me, tb opp, kind]
    const HW = 5;
    const LEN = 31;

    const TB_NONE = 0;
    const TB_7 = 1;      // a tiebreak to 7 at 6-6
    const TB_10 = 2;     // a match tiebreak to 10

    // The kind of a set row.
    const K_SET = 0;     // won in games
    const K_TB = 1;      // won 7-6 in a tiebreak to 7
    const K_MTB = 2;     // a match tiebreak to 10 (games 1-0 or 0-1)
    const K_OPEN = 3;    // the current set, unfinished (sets() only)

    // Log codes.
    const L_ME = 0;
    const L_OPP = 1;
    const L_SWAP = 2;    // switch server

    // Events returned by apply (bit flags).
    const E_POINT = 1;
    const E_GAME = 2;
    const E_SET = 4;
    const E_MATCH = 8;
    const E_TB = 16;        // a tiebreak to 7 began
    const E_ENDS = 32;      // change ends
    const E_SWAP = 64;
    const E_REFUSED = 128;  // nothing changed: the match is over (or an unknown code)
    const E_MTB = 256;      // a match tiebreak began
    const E_REST = 512;     // the change of ends has a 90 s rest
    const E_SETBREAK = 1024;

    // status()
    const ST_NONE = 0;
    const ST_DEUCE = 1;
    const ST_ADV_ME = 2;
    const ST_ADV_OPP = 3;
    const ST_DECIDING = 4;  // no-ad at 3-3: the next point decides
    const ST_TB7 = 5;
    const ST_TB10 = 6;

    // rest()
    const R_NONE = 0;
    const R_ENDS = 1;       // change ends, no rest
    const R_REST = 2;       // change ends, 90 s
    const R_BREAK = 3;      // set break, 120 s

    // pressure()
    const P_NONE = 0;
    const P_GAME = 1;
    const P_SET = 2;
    const P_MATCH = 3;

    // result()
    const RES_OPEN = 0;
    const RES_WON = 1;
    const RES_LOST = 2;

    // side()
    const SIDE_RIGHT = 0;   // the deuce court
    const SIDE_LEFT = 1;    // the ad court
    const SIDE_CHOICE = 2;  // no-ad deciding point: the receiver chooses

    const PACK = 15;        // log codes per packed Number (base 4: 4^15 - 1 < 2^31)

    // A fresh match: no points, `fmt`'s first server.
    function init(fmt as Array<Number>) as Array<Number> {
        var st = [] as Array<Number>;
        for (var i = 0; i < LEN; i++) {
            st.add(0);
        }
        st[S_WIN] = -1;
        st[S_SRV] = fmt[F_FIRST];
        return st;
    }

    function copy(st as Array<Number>) as Array<Number> {
        var out = [] as Array<Number>;
        for (var i = 0; i < LEN; i++) {
            out.add(st[i]);
        }
        return out;
    }

    // One log entry. Changes `st` and returns its events; E_REFUSED changes nothing.
    function apply(fmt as Array<Number>, st as Array<Number>, code as Number) as Number {
        if (st[S_DONE] != 0 || code < L_ME || code > L_SWAP) {
            return E_REFUSED;
        }
        st[S_N] = st[S_N] + 1;
        if (code == L_SWAP) {
            st[S_SRV] = 1 - st[S_SRV];
            if (st[S_TB] != TB_NONE) {
                st[S_TBF] = 1 - st[S_TBF]; // the A B B A pattern goes on from the new first server
            }
            return E_SWAP;
        }
        var w = code;
        st[S_PM + w] = st[S_PM + w] + 1;
        st[S_TPM + w] = st[S_TPM + w] + 1;
        var pw = st[S_PM + w];
        var pl = st[S_PM + 1 - w];
        if (st[S_TB] != TB_NONE) {
            var target = st[S_TB] == TB_10 ? 10 : 7;
            if (pw >= target && pw - pl >= 2) {
                return E_POINT | tiebreakWon(fmt, st, w);
            }
            // Ends change every 6 points; the last point of a tiebreak is the set rule's.
            return (pw + pl) % 6 == 0 ? (E_POINT | E_ENDS) : E_POINT;
        }
        var won = fmt[F_AD] != 0 ? (pw >= 4 && pw - pl >= 2) : pw >= 4;
        if (!won) {
            return E_POINT;
        }
        return E_POINT | gameWon(fmt, st, w);
    }

    // A regular game won by `w`: the server changes, then the set check.
    function gameWon(fmt as Array<Number>, st as Array<Number>, w as Number) as Number {
        st[S_GM + w] = st[S_GM + w] + 1;
        st[S_PM] = 0;
        st[S_PO] = 0;
        st[S_SRV] = 1 - st[S_SRV];
        var gw = st[S_GM + w];
        var gl = st[S_GM + 1 - w];
        if (gw >= 6 && gw - gl >= 2) {
            return E_GAME | setWon(fmt, st, w, K_SET, 0, 0);
        }
        var ev = E_GAME;
        if (fmt[F_TB] != 0 && gw == 6 && gl == 6) {
            st[S_TB] = TB_7;
            st[S_TBF] = st[S_SRV];
            ev = ev | E_TB;
        }
        var total = gw + gl;
        if (total % 2 == 1) {
            ev = ev | E_ENDS;
            if (total > 1) {
                ev = ev | E_REST; // no rest after the first game of a set
            }
        }
        return ev;
    }

    // A tiebreak won by `w`: a 7-point one makes the set 7-6, a match tiebreak the set 1-0.
    function tiebreakWon(fmt as Array<Number>, st as Array<Number>, w as Number) as Number {
        var tbm = st[S_PM];
        var tbo = st[S_PO];
        var kind = st[S_TB] == TB_10 ? K_MTB : K_TB;
        // Assigned, not flipped, and before the set end, so a match tiebreak that follows
        // reads the right server.
        st[S_SRV] = 1 - st[S_TBF];
        st[S_GM + w] = st[S_GM + w] + 1;
        return E_GAME | setWon(fmt, st, w, kind, tbm, tbo);
    }

    function setWon(fmt as Array<Number>, st as Array<Number>, w as Number, kind as Number,
            tbm as Number, tbo as Number) as Number {
        var gm = st[S_GM];
        var go = st[S_GO];
        var h = H0 + st[S_SET] * HW;
        if (h + HW <= LEN) {
            st[h] = gm;
            st[h + 1] = go;
            st[h + 2] = tbm;
            st[h + 3] = tbo;
            st[h + 4] = kind;
        }
        st[S_SM + w] = st[S_SM + w] + 1;
        st[S_GM] = 0;
        st[S_GO] = 0;
        st[S_PM] = 0;
        st[S_PO] = 0;
        st[S_TB] = TB_NONE;
        st[S_SET] = st[S_SET] + 1;
        st[S_CK] = st[S_N];
        if (st[S_SM + w] >= (fmt[F_SETS] == 1 ? 1 : 2)) {
            st[S_DONE] = 1;
            st[S_WIN] = w;
            return E_SET | E_MATCH;
        }
        var ev = E_SET | E_SETBREAK;
        if ((gm + go) % 2 == 1) {
            ev = ev | E_ENDS;
        }
        if (fmt[F_SETS] == 3 && fmt[F_MTB] != 0 && st[S_SM] == 1 && st[S_SO] == 1) {
            st[S_TB] = TB_10;
            st[S_TBF] = st[S_SRV];
            ev = ev | E_MTB;
        }
        return ev;
    }

    // Applies log[at..n) to `st` (a copy of a checkpoint, or init). Returns the events of the
    // last entry applied, 0 when there was none.
    function replay(fmt as Array<Number>, st as Array<Number>, log as Array<Number>, at as Number,
            n as Number) as Number {
        var ev = 0;
        for (var i = at; i < n; i++) {
            ev = apply(fmt, st, log[i]);
        }
        return ev;
    }

    // Who serves the next point: ME or OPP.
    function server(st as Array<Number>) as Number {
        if (st[S_TB] == TB_NONE) {
            return st[S_SRV];
        }
        var k = st[S_PM] + st[S_PO];
        return (k + 1) % 4 < 2 ? st[S_TBF] : 1 - st[S_TBF];
    }

    // The side the next point is served from: SIDE_RIGHT, SIDE_LEFT or SIDE_CHOICE.
    function side(fmt as Array<Number>, st as Array<Number>) as Number {
        var k = st[S_PM] + st[S_PO];
        if (st[S_TB] == TB_NONE && fmt[F_AD] == 0 && st[S_PM] == 3 && st[S_PO] == 3) {
            return SIDE_CHOICE;
        }
        return k % 2 == 0 ? SIDE_RIGHT : SIDE_LEFT;
    }

    // `who`'s points as shown: "0", "15", "30", "40", "AD", or the tiebreak points.
    function pointText(fmt as Array<Number>, st as Array<Number>, who as Number) as String {
        var p = st[S_PM + who];
        if (st[S_TB] != TB_NONE) {
            return "" + p;
        }
        var q = st[S_PM + 1 - who];
        if (p >= 3 && q >= 3) {
            return p > q ? "AD" : "40";
        }
        if (p == 0) {
            return "0";
        }
        if (p == 1) {
            return "15";
        }
        return p == 2 ? "30" : "40";
    }

    function status(fmt as Array<Number>, st as Array<Number>) as Number {
        if (st[S_DONE] != 0) {
            return ST_NONE;
        }
        if (st[S_TB] == TB_7) {
            return ST_TB7;
        }
        if (st[S_TB] == TB_10) {
            return ST_TB10;
        }
        var p = st[S_PM];
        var q = st[S_PO];
        if (p < 3 || q < 3) {
            return ST_NONE;
        }
        if (p == q) {
            return fmt[F_AD] != 0 ? ST_DEUCE : ST_DECIDING;
        }
        return p > q ? ST_ADV_ME : ST_ADV_OPP;
    }

    // What the next point to `who` would win: P_NONE, P_GAME, P_SET or P_MATCH.
    function pressure(fmt as Array<Number>, st as Array<Number>, who as Number) as Number {
        if (st[S_DONE] != 0) {
            return P_NONE;
        }
        var ev = apply(fmt, copy(st), who);
        if (hit(ev, E_MATCH)) {
            return P_MATCH;
        }
        if (hit(ev, E_SET)) {
            return P_SET;
        }
        return hit(ev, E_GAME) ? P_GAME : P_NONE;
    }

    // The rest the events call for: R_BREAK before R_REST before R_ENDS.
    function rest(ev as Number) as Number {
        if (hit(ev, E_MATCH)) {
            return R_NONE;
        }
        if (hit(ev, E_SETBREAK)) {
            return R_BREAK;
        }
        if (hit(ev, E_REST)) {
            return R_REST;
        }
        return hit(ev, E_ENDS) ? R_ENDS : R_NONE;
    }

    function hit(ev as Number, flag as Number) as Boolean {
        return (ev & flag) != 0;
    }

    function result(st as Array<Number>) as Number {
        if (st[S_DONE] == 0) {
            return RES_OPEN;
        }
        return st[S_WIN] == ME ? RES_WON : RES_LOST;
    }

    // The sets as rows [games me, games opp, tb me, tb opp, kind], plus the current set as
    // K_OPEN while the match goes on and the set has games or tiebreak points (a match
    // tiebreak in progress is [0, 0, its points, K_OPEN]).
    function sets(st as Array<Number>) as Array<Array<Number>> {
        var out = [] as Array<Array<Number>>;
        for (var i = 0; i < st[S_SET]; i++) {
            var h = H0 + i * HW;
            out.add([st[h], st[h + 1], st[h + 2], st[h + 3], st[h + 4]] as Array<Number>);
        }
        if (st[S_DONE] != 0) {
            return out;
        }
        var tbm = st[S_TB] != TB_NONE ? st[S_PM] : 0;
        var tbo = st[S_TB] != TB_NONE ? st[S_PO] : 0;
        if (st[S_GM] + st[S_GO] + tbm + tbo > 0) {
            out.add([st[S_GM], st[S_GO], tbm, tbo, K_OPEN] as Array<Number>);
        }
        return out;
    }

    // log[0..n) in base 4, PACK codes per Number, the first code in the lowest digits.
    function pack(log as Array<Number>, n as Number) as Array<Number> {
        var out = [] as Array<Number>;
        var cur = 0;
        var m = 1;
        var c = 0;
        for (var i = 0; i < n; i++) {
            cur = cur + log[i] * m;
            m = m * 4;
            c = c + 1;
            if (c == PACK) {
                out.add(cur);
                cur = 0;
                m = 1;
                c = 0;
            }
        }
        if (c > 0) {
            out.add(cur);
        }
        return out;
    }

    // The first n codes of a packed log. Only exact divisions, so Monkey C and JavaScript agree.
    function unpack(packed as Array<Number>, n as Number) as Array<Number> {
        var out = [] as Array<Number>;
        var p = 0;
        var c = PACK;
        var j = 0;
        for (var i = 0; i < n; i++) {
            if (c == PACK) {
                p = packed[j];
                j = j + 1;
                c = 0;
            }
            var d = p % 4;
            out.add(d);
            p = (p - d) / 4;
            c = c + 1;
        }
        return out;
    }
}
