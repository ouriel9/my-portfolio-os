import Toybox.Communications;
import Toybox.Lang;
import Toybox.System;

// Sends messages to the phone one at a time, in order.
//
// The next message goes out the moment the last one completes (design §6.6): a completion
// that comes back asynchronously pumps at once. Listeners can also be called back
// synchronously from inside transmit(), so a callback never transmits from there: the pump
// loop that made the transmit goes on when it returns.
//
// A press the phone must see (start, log, finish, skip, end) is never dropped by a retry or
// to make room: it is tried again after 0.7, 1.4, 2.8, then every 5 s until delivered, for
// CYCLE_MAX_MS at most (a phone before sync v4 applies a command when it lands, however
// late). When the queue is full of them, hasRoom() is false and Session refuses the press.
// Other messages get one retry. `failed` (the screens say the phone is not connected) is set
// after two failed tries, and clears on the next delivery or on any message from the phone.
//
// `undo` is not sent again after a timeout: the first copy may still arrive (a timed-out
// transmit is not cancelled), and a plain undo has no guard on the phone, so a second copy
// could undo a second set.
//
// A hello is not queued while a command is queued or in flight (the phone answers that with
// its state anyway); a newer hello replaces a queued one. A `log` or `finish` goes out at
// least LOG_GAP_MS after the last start or log was delivered, so the phone's own 2 s guards
// cannot take it for a bounce when the two were bunched up on the way.
//
// A transmit whose listener never answers (it happens) counts as failed after
// SEND_TIMEOUT_MS, so one lost callback cannot stall every later press.
//
// Sync v4 (V3-CONTRACTS §15): a `cmd` with `cs` carries every press the phone has not
// acknowledged, so one waits at most: a newer one replaces it while it is not in flight. It gets
// one retry, like a hello, unless a newer one waits behind it (that one goes instead); Session
// sends the pending presses again until the phone acknowledges them (Sync's resend), with no time
// limit. Every message with a `t0` gets the watch's time at each transmit, retries included.
//
// Heart-rate batches (V3-SPEC §5.1, §7.3) take a side path, sendAux: one goes out only
// when nothing else is in flight or waiting, it never enters the queue and is never
// retried (the recorder resends from its ring). A press made while one is in flight
// waits for that one transmit.
//
// Every transmit happens in send, sendAux, tick or the pump they start (GalleryLink overrides
// the three, so the gallery never transmits).
class Link {
    const MAX_QUEUE = 6;
    const RETRY_MS = 700;
    const BACKOFF_MAX_MS = 5000;
    const CYCLE_MAX_MS = 30000;
    const LOG_GAP_MS = 2200;
    const SEND_TIMEOUT_MS = 8000;

    var failed as Boolean = false;
    var ws as Number = 0;              // this run of the watch app (sync v4), for the recorder's messages
    var cmdWaits as Boolean = false;   // a sync v4 press waits for the phone: no heart-rate batch now

    private var _queue as Array<Communications.TransmitType> = [];
    private var _busy as Boolean = false;
    private var _inTx as Boolean = false;  // inside Communications.transmit
    private var _tries as Number = 0;
    private var _wakeAt as Number or Null = null;  // pump then: a log's gap, a batch that ended
    private var _retryAt as Number or Null = null; // the head failed: its next try
    private var _headAt as Number = 0;     // the head's first try
    private var _cycleAt as Number or Null = null; // the last start or log delivered
    private var _seq as Number = 0;    // the transmit in flight; callbacks of older ones are ignored
    private var _sentAt as Number = 0; // System.getTimer() when it started
    private var _aux as Recorder or Null = null; // the transmit in flight is this recorder's batch

    function initialize() {
    }

    function send(msg as Communications.TransmitType) as Void {
        var n = _queue.size();
        var first = tried();
        if (isV4(msg)) {
            // The newest list of presses replaces one still waiting (even for its retry).
            for (var i = _busy && _aux == null ? 1 : 0; i < n; i++) {
                if (isV4(_queue[i])) {
                    _queue[i] = msg;
                    pump();
                    return;
                }
            }
        }
        if (isType(msg, "hello")) {
            for (var i = 0; i < n; i++) {
                if (isType(_queue[i], "cmd")) {
                    return; // the phone answers that command with its state
                }
                if (i >= first && isType(_queue[i], "hello")) {
                    _queue[i] = msg;
                    return;
                }
            }
        }
        // A newer absolute reps value replaces one still waiting at the end; so does a newer
        // hold target for the same set (auto pace, V3-CONTRACTS §14.2).
        if (n > first && ((Proto.isCmd(msg, "reps") && Proto.isCmd(_queue[n - 1], "reps"))
                || (Proto.isCmd(msg, "nreps") && Proto.isCmd(_queue[n - 1], "nreps"))
                || Proto.isHoldFor(msg, _queue[n - 1]))) {
            _queue[n - 1] = msg;
            return;
        }
        if (n >= MAX_QUEUE) {
            // Make room: the oldest hello or reps value waiting, else the oldest message that is
            // not a press the phone must see; with none, the new message is not sent.
            var drop = oldest(first, true);
            if (drop < 0) {
                drop = oldest(first, false);
            }
            if (drop < 0) {
                return;
            }
            var keep = [] as Array<Communications.TransmitType>;
            for (var i = 0; i < n; i++) {
                if (i != drop) {
                    keep.add(_queue[i]);
                }
            }
            _queue = keep;
        }
        _queue.add(msg);
        pump();
    }

    // Room for one more press the phone must see (Session refuses the press otherwise).
    function hasRoom() as Boolean {
        return _queue.size() < MAX_QUEUE || oldest(tried(), false) >= 0;
    }

    // 1 when the head is on its way (in flight, or waiting for its retry): it stays as it is.
    private function tried() as Number {
        return _queue.size() > 0 && ((_busy && _aux == null) || _tries > 0) ? 1 : 0;
    }

    // A message from the phone: it is back, so a waiting retry goes now.
    function heard() as Void {
        if (_retryAt != null) {
            var now = System.getTimer();
            _retryAt = now;
            tick(now);
        }
    }

    // A heart-rate batch: sent only when the link is idle (nothing in flight, queued or waiting
    // for a retry). True when it went out; the recorder hears how it went through onHrSent,
    // possibly before this returns.
    function sendAux(msg as Communications.TransmitType, rec as Recorder) as Boolean {
        if (_busy || _inTx || _queue.size() > 0 || _wakeAt != null || _retryAt != null) {
            return false;
        }
        _busy = true;
        _aux = rec;
        _seq += 1;
        _sentAt = System.getTimer();
        var seq = _seq;
        stamp(msg, _sentAt);
        _inTx = true;
        try {
            Communications.transmit(msg, null, new LinkListener(self, seq));
        } catch (e) {
            onSent(false, seq);
        }
        _inTx = false;
        pump(); // commands that came while it was in transmit, if it already completed
        return true;
    }

    function tick(now as Number) as Void {
        if (_busy && now - _sentAt > SEND_TIMEOUT_MS) {
            // No answer from the listener: a failed try. A late callback is ignored.
            _seq += 1;
            if (_aux == null && _queue.size() > 0 && Proto.isCmd(_queue[0], "undo")) {
                _tries = 2; // it may still be delivered: no second copy
            }
            finished(false);
        }
        var r = _retryAt;
        if (r != null && now - r >= 0) {
            _retryAt = null;
        }
        var at = _wakeAt;
        if (at != null && now - at >= 0) {
            _wakeAt = null;
        }
        pump();
    }

    // Called by LinkListener with the number of the transmit it belongs to.
    function onSent(ok as Boolean, seq as Number) as Void {
        if (_busy && seq == _seq) {
            finished(ok);
        }
    }

    private function finished(ok as Boolean) as Void {
        _busy = false;
        var now = System.getTimer();
        var rec = _aux;
        if (rec != null) {
            // A heart-rate batch: no retry, the queue is untouched; commands that came meanwhile go next.
            _aux = null;
            if (ok) {
                failed = false;
            }
            rec.onHrSent(ok);
            pump();
            return;
        }
        if (_queue.size() == 0) {
            return;
        }
        var head = _queue[0];
        var cycle = isCycle(head) && !isV4(head); // Session resends a v4 list itself
        if (ok) {
            failed = false;
            _tries = 0;
            if (Proto.isCmd(head, "start") || Proto.isCmd(head, "log")) {
                _cycleAt = now;
            }
            dropHead();
        } else if (cycle && now - _headAt < CYCLE_MAX_MS) {
            if (_tries >= 2) {
                failed = true;
            }
            var wait = RETRY_MS;
            for (var i = 1; i < _tries && wait < BACKOFF_MAX_MS; i++) {
                wait *= 2;
            }
            _retryAt = now + (wait < BACKOFF_MAX_MS ? wait : BACKOFF_MAX_MS);
        } else if (isV4(head) && newerV4()) {
            _tries = 0; // a newer list waits behind it with every press it carried still pending
            dropHead();
        } else if (!cycle && _tries < 2) {
            _retryAt = now + RETRY_MS;
        } else {
            failed = true;
            _tries = 0;
            dropHead();
        }
        pump();
    }

    // The next message, unless one is in flight, a retry or a log's gap waits, or this is a
    // callback from inside transmit (the loop below goes on when transmit returns).
    private function pump() as Void {
        while (!_busy && !_inTx && _queue.size() > 0 && _retryAt == null) {
            var now = System.getTimer();
            var head = _queue[0];
            var last = _cycleAt;
            if (last != null && now - last < LOG_GAP_MS
                    && (Proto.isCmd(head, "log") || Proto.isCmd(head, "finish"))) {
                _wakeAt = last + LOG_GAP_MS;
                return;
            }
            _wakeAt = null;
            if (_tries == 0) {
                _headAt = now;
            }
            _busy = true;
            _tries += 1;
            _seq += 1;
            _sentAt = now;
            var seq = _seq;
            stamp(head, now);
            _inTx = true;
            try {
                Communications.transmit(head, null, new LinkListener(self, seq));
            } catch (e) {
                onSent(false, seq);
            }
            _inTx = false;
        }
    }

    // The oldest message waiting (not in flight) that may be dropped to make room: with `soft`
    // a hello or a reps / nreps value, else anything but a press the phone must see or an undo.
    // -1 when there is none.
    private function oldest(first as Number, soft as Boolean) as Number {
        for (var i = first; i < _queue.size(); i++) {
            var m = _queue[i];
            if (soft ? (isType(m, "hello") || Proto.isCmd(m, "reps") || Proto.isCmd(m, "nreps"))
                    : (!isCycle(m) && !Proto.isCmd(m, "undo"))) {
                return i;
            }
        }
        return -1;
    }

    // start, log, finish, skip, end: retried until delivered and never dropped to make room
    // (a sync v4 list is not dropped either).
    private function isCycle(m) as Boolean {
        return Proto.isCmd(m, "start") || Proto.isCmd(m, "log") || Proto.isCmd(m, "finish")
            || Proto.isCmd(m, "skip") || Proto.isCmd(m, "end") || isV4(m);
    }

    // A sync v4 list waits behind the head.
    private function newerV4() as Boolean {
        for (var i = 1; i < _queue.size(); i++) {
            if (isV4(_queue[i])) {
                return true;
            }
        }
        return false;
    }

    // A sync v4 `cmd`: the list of presses (`cs`).
    private function isV4(m) as Boolean {
        return m instanceof Lang.Dictionary && m.hasKey("cs");
    }

    // Sync v4: the watch's time at this transmit, in a message that carries `t0`.
    private function stamp(m, now as Number) as Void {
        if (m instanceof Lang.Dictionary && m.hasKey(Proto.T0_KEY)) {
            m.put(Proto.T0_KEY, now);
        }
    }

    // A message of type `t` ("hello", "cmd", ...).
    private function isType(m, t as String) as Boolean {
        if (m instanceof Lang.Dictionary) {
            return t.equals(m["t"]);
        }
        return false;
    }

    private function dropHead() as Void {
        if (_queue.size() > 0) {
            _queue = _queue.slice(1, null);
        }
    }
}

// The `bye` sent by Exit app: the app exits once it is out (or failed).
// Called from inside transmit() at times, so it only marks the exit for the next tick.
class ByeListener extends Communications.ConnectionListener {
    private var _s as Session;

    function initialize(s as Session) {
        Communications.ConnectionListener.initialize();
        _s = s;
    }

    function onComplete() as Void {
        _s.byeDone();
    }

    function onError() as Void {
        _s.byeDone();
    }
}

class LinkListener extends Communications.ConnectionListener {
    private var _link as Link;
    private var _seq as Number;

    function initialize(link as Link, seq as Number) {
        Communications.ConnectionListener.initialize();
        _link = link;
        _seq = seq;
    }

    function onComplete() as Void {
        _link.onSent(true, _seq);
    }

    function onError() as Void {
        _link.onSent(false, _seq);
    }
}
