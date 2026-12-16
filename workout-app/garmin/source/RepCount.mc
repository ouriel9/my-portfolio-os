import Toybox.Lang;
import Toybox.Math;

// Counts the reps of a set from the wrist's accelerometer (requests §7, D71). Connect IQ gives an
// app no access to the rep count of Garmin's own Strength activity, so Spotter counts its own:
// the watch feeds this class the samples of one set (RepSensor, only while the set runs), shows
// `live` small on the set screen, and at "done" the set is logged with result() unless it is 0;
// UP / DOWN in the rest after it fix the number as before.
//
// The signal. Each axis is smoothed (2 Hz) and its slow part (gravity where the watch rests)
// taken away; the motion's own axis is the strongest direction of what is left (the leading
// eigenvector of its covariance, kept by power iteration, so its sign never flips). The
// acceleration along that axis is integrated once, leaky so it cannot drift away: the wrist's
// speed along the motion, one lobe for the way down and one for the way up, whatever the
// movement (a press, a squat, a curl, a raise).
// A Schmitt trigger around the middle of a decaying envelope finds the turning points (tops and
// bottoms). A turning point counts when the swing that reached it is at least REL of the set's
// median swing and at most HI times it; at the set's ends at most END_HI times it, so the
// unrack, the re-rack, the dumbbells picked up or put down, a shake or a partial rep do not.
// The reps are the full cycles, min(tops, bottoms), the half still running included.
//
// Pure: no Toybox call but Math, so tools/rep-count.test.mjs runs it in Node on recorded and
// synthetic sets. The class codes are the phone's `mv` (src/data/repMotion.ts).
class RepCount {
    // Movement classes (`mv`).
    const MV_NONE = 0;
    const MV_PRESS = 1;  // bench, overhead press, dip, push-up
    const MV_PULL = 2;   // pulldown, rows
    const MV_SQUAT = 3;  // squat and hinge: the body carries the wrist
    const MV_CURL = 4;   // curl and triceps extension: the forearm turns
    const MV_RAISE = 5;  // lateral raise, face pull, back extension: the arm or trunk turns
    const MV_FLY = 6;    // pec deck, crossover, reverse fly: a level arc
    const MV_MAX = 6;

    // Per class: [REL, END_HI], tuned on tools/rep-fixtures.mjs.
    const TUNE = [
        [0.6, 1.4],  // none (not counted)
        [0.6, 1.4],  // press
        [0.5, 1.2],  // pull: the bar or the handles taken look like a rep's half
        [0.6, 1.6],  // squat
        [0.6, 1.6],  // curl
        [0.5, 1.6],  // raise
        [0.5, 1.2]   // fly
    ] as Array<Array<Float>>;

    const LP_HZ = 2.0;       // smoothing
    const BASE_S = 2.0;      // the slow part taken away
    const COV_S = 4.0;       // the motion's axis follows this window
    const LEAK_S = 1.0;      // the speed's leak
    const ENV_S = 2.0;       // the envelope decays toward the signal
    const Q = 0.2;           // the trigger's half width, of the envelope's range
    const H_MIN = 4.0;       // ... and at least this (mg·s, about cm/s): stillness is not a rep
    const MIN_HALF_MS = 300; // a turning point at least this long after the last
    const HI = 3.0;          // a swing counts up to this many times the median
    const CAP = 96;          // turning points kept

    var live as Number = 0;  // the count so far, for the set screen

    private var _cls as Number = 0;
    private var _n as Number = 0;          // samples fed
    private var _aLp as Float = 0.0;
    private var _aBase as Float = 0.0;
    private var _aCov as Float = 0.0;
    private var _aEnv as Float = 0.0;
    private var _leak as Float = 1.0;
    private var _dt as Float = 0.04;
    private var _minHalf as Number = 8;    // samples
    private var _lp as Array<Float> = [0.0, 0.0, 0.0] as Array<Float>;
    private var _base as Array<Float> = [0.0, 0.0, 0.0] as Array<Float>;
    private var _cov as Array<Float> = [0.0, 0.0, 0.0, 0.0, 0.0, 0.0] as Array<Float>; // xx yy zz xy xz yz
    private var _u as Array<Float> = [0.577, 0.577, 0.577] as Array<Float>;
    private var _vel as Float = 0.0;
    // The trigger: the envelope, the state (-1 low, 0 none yet, 1 high), the extreme of the
    // current half, the value the first swing started from, the last turn's sample.
    private var _hi as Float = 0.0;
    private var _lo as Float = 0.0;
    private var _st as Number = 0;
    private var _ext as Float = 0.0;
    private var _e0 as Float = 0.0;
    private var _turnAt as Number = 0;
    // The turning points: value and side; _k of them.
    private var _tv as Array<Float> = [] as Array<Float>;
    private var _ts as Array<Number> = [] as Array<Number>;
    private var _k as Number = 0;

    function initialize() {
        begin(MV_NONE, 25);
    }

    // A new set: movement class `cls`, samples at `hz`.
    function begin(cls as Number, hz as Number) as Void {
        _cls = cls >= 0 && cls <= MV_MAX ? cls : MV_NONE;
        var fs = (hz > 0 ? hz : 25).toFloat();
        var w = 2.0 * Math.PI * LP_HZ;
        _aLp = w / (fs + w).toFloat();
        _aBase = 1.0 / (BASE_S * fs + 1.0);
        _aCov = 1.0 / (COV_S * fs + 1.0);
        _aEnv = 1.0 / (ENV_S * fs + 1.0);
        _dt = 1.0 / fs;
        _leak = 1.0 - _dt / LEAK_S.toFloat();
        _minHalf = (MIN_HALF_MS.toFloat() * fs * 0.001 + 0.5).toNumber();
        _n = 0;
        live = 0;
        _u = [0.577, 0.577, 0.577] as Array<Float>;
        _cov = [0.0, 0.0, 0.0, 0.0, 0.0, 0.0] as Array<Float>;
        _vel = 0.0;
        _st = 0;
        _k = 0;
        _turnAt = 0;
        _tv = new [CAP] as Array<Float>;
        _ts = new [CAP] as Array<Number>;
        for (var i = 0; i < CAP; i++) {
            _tv[i] = 0.0;
            _ts[i] = 0;
        }
    }

    // A batch of samples (mg), as Sensor.AccelerometerData gives them.
    function feed(xs as Array<Number>, ys as Array<Number>, zs as Array<Number>) as Void {
        var m = xs.size();
        if (ys.size() < m) {
            m = ys.size();
        }
        if (zs.size() < m) {
            m = zs.size();
        }
        var turned = false;
        for (var i = 0; i < m; i++) {
            if (sample(xs[i].toFloat(), ys[i].toFloat(), zs[i].toFloat())) {
                turned = true;
            }
        }
        if (turned) {
            live = result();
        }
    }

    // One sample; true when the trigger turned.
    private function sample(x as Float, y as Float, z as Float) as Boolean {
        if (_n == 0) {
            _lp = [x, y, z] as Array<Float>;
            _base = [x, y, z] as Array<Float>;
        }
        _n += 1;
        var lp = _lp;
        var base = _base;
        lp[0] += _aLp * (x - lp[0]);
        lp[1] += _aLp * (y - lp[1]);
        lp[2] += _aLp * (z - lp[2]);
        base[0] += _aBase * (lp[0] - base[0]);
        base[1] += _aBase * (lp[1] - base[1]);
        base[2] += _aBase * (lp[2] - base[2]);
        var dx = lp[0] - base[0];
        var dy = lp[1] - base[1];
        var dz = lp[2] - base[2];
        var c = _cov;
        var a = _aCov;
        c[0] += a * (dx * dx - c[0]);
        c[1] += a * (dy * dy - c[1]);
        c[2] += a * (dz * dz - c[2]);
        c[3] += a * (dx * dy - c[3]);
        c[4] += a * (dx * dz - c[4]);
        c[5] += a * (dy * dz - c[5]);
        if (_n % 5 == 1) {
            axis();
        }
        var u = _u;
        _vel = _vel * _leak + (dx * u[0] + dy * u[1] + dz * u[2]) * _dt;
        return trigger(_vel);
    }

    // The leading eigenvector of the covariance: two steps of power iteration from the last one.
    private function axis() as Void {
        var c = _cov;
        var u = _u;
        for (var it = 0; it < 2; it++) {
            var vx = c[0] * u[0] + c[3] * u[1] + c[4] * u[2];
            var vy = c[3] * u[0] + c[1] * u[1] + c[5] * u[2];
            var vz = c[4] * u[0] + c[5] * u[1] + c[2] * u[2];
            var nn = Math.sqrt(vx * vx + vy * vy + vz * vz).toFloat();
            if (nn < 0.000001) {
                return; // no motion yet: the axis stays
            }
            u = [vx / nn, vy / nn, vz / nn] as Array<Float>;
        }
        _u = u;
    }

    // The trigger on signal `s`; true when it turned.
    private function trigger(s as Float) as Boolean {
        if (_n == 1) {
            _hi = s;
            _lo = s;
            _ext = s;
            return false;
        }
        var hi = s > _hi ? s : _hi - (_hi - s) * _aEnv;
        var lo = s < _lo ? s : _lo + (s - _lo) * _aEnv;
        _hi = hi;
        _lo = lo;
        var st = _st;
        if ((st == 1 && s > _ext) || (st == -1 && s < _ext)) {
            _ext = s;
        }
        var mid = (hi + lo) * 0.5;
        var h = Q * (hi - lo);
        if (h < H_MIN) {
            h = H_MIN;
        }
        var to = 0;
        if (st != 1 && s > mid + h) {
            to = 1;
        } else if (st != -1 && s < mid - h) {
            to = -1;
        }
        if (to == 0) {
            return false;
        }
        if (st == 0) {
            // The first half: the swing into it is measured from the other side of the envelope.
            _e0 = to == 1 ? lo : hi;
        } else {
            if (_n - _turnAt < _minHalf) {
                return false; // too soon after the last turn: a wobble
            }
            if (_k < CAP) {
                _tv[_k] = _ext;
                _ts[_k] = st;
                _k += 1;
            }
        }
        _st = to;
        _ext = s;
        _turnAt = _n;
        return true;
    }

    // The reps: the full cycles of the swings that count (0 when the class is not counted).
    function result() as Number {
        var n = _k + (_st != 0 ? 1 : 0); // the half still running has its extreme so far
        if (_cls == MV_NONE || n == 0) {
            return 0;
        }
        var tune = TUNE[_cls] as Array<Float>;
        // The swing into each turning point.
        var sw = new [n] as Array<Float>;
        var sides = new [n] as Array<Number>;
        var prev = _e0;
        var big = [] as Array<Float>;
        for (var i = 0; i < n; i++) {
            var v = i < _k ? _tv[i] : _ext;
            sides[i] = i < _k ? _ts[i] : _st;
            sw[i] = v > prev ? v - prev : prev - v;
            prev = v;
            if (sw[i] >= 2.0 * H_MIN) {
                big.add(sw[i]);
            }
        }
        if (big.size() == 0) {
            return 0;
        }
        var med = median(big);
        var lo = tune[0] * med;
        if (lo < 2.0 * H_MIN) {
            lo = 2.0 * H_MIN;
        }
        var ok = new [n] as Array<Boolean>;
        var first = -1;
        var last = -1;
        for (var i = 0; i < n; i++) {
            ok[i] = sw[i] >= lo && sw[i] <= HI * med;
            if (ok[i]) {
                if (first < 0) {
                    first = i;
                }
                last = i;
            }
        }
        // At either end, a swing well above the reps' is the unrack, the re-rack, the dumbbells
        // picked up or put down: not a rep's half.
        var endHi = tune[1] * med;
        while (first >= 0 && first < last && sw[first] > endHi) {
            ok[first] = false;
            first = next(ok, first, 1);
        }
        while (last > first && sw[last] > endHi) {
            ok[last] = false;
            last = next(ok, last, -1);
        }
        var tops = 0;
        var bottoms = 0;
        for (var i = 0; i < n; i++) {
            if (ok[i]) {
                if (sides[i] == 1) {
                    tops += 1;
                } else {
                    bottoms += 1;
                }
            }
        }
        return tops < bottoms ? tops : bottoms;
    }

    // The next index from `i` in direction `step` where `ok` holds (-1 when none).
    private function next(ok as Array<Boolean>, i as Number, step as Number) as Number {
        for (var j = i + step; j >= 0 && j < ok.size(); j += step) {
            if (ok[j]) {
                return j;
            }
        }
        return -1;
    }

    // The median of `a` (sorted in place).
    private function median(a as Array<Float>) as Float {
        var n = a.size();
        for (var i = 1; i < n; i++) {
            var v = a[i];
            var j = i - 1;
            while (j >= 0 && a[j] > v) {
                a[j + 1] = a[j];
                j -= 1;
            }
            a[j + 1] = v;
        }
        var h = n / 2;
        return n % 2 == 1 ? a[h] : (a[h - 1] + a[h]) * 0.5;
    }
}
