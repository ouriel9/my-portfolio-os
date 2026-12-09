import Toybox.Communications;
import Toybox.Lang;
import Toybox.System;

// Sends messages to the phone one at a time, in order. Each message gets one
// retry; when the retry fails too, `failed` is set so the screens can say the
// phone is not connected. It clears on the next delivery or on any message from
// the phone.
//
// `undo` is not sent again after a timeout: the first copy may still arrive (a
// timed-out transmit is not cancelled), and the phone drops a repeat only within
// 1.5 s, so a second copy could undo a second set. The other commands are safe
// to repeat (the same start / finish / skip / end / absolute reps).
//
// Listeners can be called back synchronously from inside transmit(), so a
// callback never transmits directly: it asks for the next tick instead. A
// transmit whose listener never answers (it happens) counts as failed after
// SEND_TIMEOUT_MS, so one lost callback cannot stall every later press.
//
// Heart-rate batches (V3-SPEC §5.1, §7.3) take a side path, sendAux: one goes out only
// when nothing else is in flight or waiting, it never enters the queue and is never
// retried (the recorder resends from its ring). A press made while one is in flight
// waits for that one transmit.
class Link {
    const MAX_QUEUE = 6;
    const RETRY_MS = 700;
    const SEND_TIMEOUT_MS = 8000;

    var failed as Boolean = false;

    private var _queue as Array<Communications.TransmitType> = [];
    private var _busy as Boolean = false;
    private var _tries as Number = 0;
    private var _wakeAt as Number or Null = null;
    private var _seq as Number = 0;    // the transmit in flight; callbacks of older ones are ignored
    private var _sentAt as Number = 0; // System.getTimer() when it started
    private var _aux as Recorder or Null = null; // the transmit in flight is this recorder's batch

    function initialize() {
    }

    function send(msg as Communications.TransmitType) as Void {
        var n = _queue.size();
        var first = _busy && _aux == null ? 1 : 0; // the head is on its way
        // A newer absolute reps value replaces one still waiting at the end; so does a newer
        // hold target for the same set (auto pace, V3-CONTRACTS §14.2).
        if (n > first && ((Proto.isCmd(msg, "reps") && Proto.isCmd(_queue[n - 1], "reps"))
                || (Proto.isCmd(msg, "nreps") && Proto.isCmd(_queue[n - 1], "nreps"))
                || Proto.isHoldFor(msg, _queue[n - 1]))) {
            _queue[n - 1] = msg;
            return;
        }
        if (n >= MAX_QUEUE && n > first) {
            // Drop the oldest message that is not on its way.
            var keep = [] as Array<Communications.TransmitType>;
            for (var i = 0; i < n; i++) {
                if (i != first) {
                    keep.add(_queue[i]);
                }
            }
            _queue = keep;
        }
        _queue.add(msg);
        if (_wakeAt == null) {
            pump();
        }
    }

    // A heart-rate batch: sent only when the link is idle (nothing in flight, queued or waiting
    // for a retry). True when it went out; the recorder hears how it went through onHrSent,
    // possibly before this returns.
    function sendAux(msg as Communications.TransmitType, rec as Recorder) as Boolean {
        if (_busy || _queue.size() > 0 || _wakeAt != null) {
            return false;
        }
        _busy = true;
        _aux = rec;
        _seq += 1;
        _sentAt = System.getTimer();
        var seq = _seq;
        try {
            Communications.transmit(msg, null, new LinkListener(self, seq));
        } catch (e) {
            onSent(false, seq);
        }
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
        var at = _wakeAt;
        if (at != null && now - at >= 0) {
            _wakeAt = null;
            pump();
        }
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
            if (_queue.size() > 0) {
                _wakeAt = now;
            }
            rec.onHrSent(ok);
            return;
        }
        if (ok) {
            failed = false;
            _tries = 0;
            dropHead();
            _wakeAt = now;
        } else if (_tries < 2) {
            _wakeAt = now + RETRY_MS;
        } else {
            failed = true;
            _tries = 0;
            dropHead();
            _wakeAt = now;
        }
    }

    private function pump() as Void {
        if (_busy || _queue.size() == 0) {
            return;
        }
        _busy = true;
        _tries += 1;
        _seq += 1;
        _sentAt = System.getTimer();
        var seq = _seq;
        try {
            Communications.transmit(_queue[0], null, new LinkListener(self, seq));
        } catch (e) {
            onSent(false, seq);
        }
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
