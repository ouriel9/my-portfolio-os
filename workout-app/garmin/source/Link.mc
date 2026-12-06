import Toybox.Communications;
import Toybox.Lang;
import Toybox.System;

// Sends messages to the phone one at a time, in order. Each message gets one
// retry; when the retry fails too, `failed` is set so the screens can say the
// phone is not connected. It clears on the next delivery or on any message from
// the phone.
//
// Listeners can be called back synchronously from inside transmit(), so a
// callback never transmits directly: it asks for the next tick instead.
class Link {
    const MAX_QUEUE = 6;
    const RETRY_MS = 700;

    var failed as Boolean = false;

    private var _queue as Array<Communications.TransmitType> = [];
    private var _busy as Boolean = false;
    private var _tries as Number = 0;
    private var _wakeAt as Number or Null = null;

    function initialize() {
    }

    function send(msg as Communications.TransmitType) as Void {
        var n = _queue.size();
        var first = _busy ? 1 : 0;
        // A newer absolute reps value replaces one still waiting at the end.
        if (n > first && Proto.isCmd(msg, "reps") && Proto.isCmd(_queue[n - 1], "reps")) {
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

    function tick(now as Number) as Void {
        var at = _wakeAt;
        if (at != null && now - at >= 0) {
            _wakeAt = null;
            pump();
        }
    }

    // Called by LinkListener.
    function onSent(ok as Boolean) as Void {
        _busy = false;
        var now = System.getTimer();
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
        try {
            Communications.transmit(_queue[0], null, new LinkListener(self));
        } catch (e) {
            onSent(false);
        }
    }

    private function dropHead() as Void {
        if (_queue.size() > 0) {
            _queue = _queue.slice(1, null);
        }
    }
}

class LinkListener extends Communications.ConnectionListener {
    private var _link as Link;

    function initialize(link as Link) {
        Communications.ConnectionListener.initialize();
        _link = link;
    }

    function onComplete() as Void {
        _link.onSent(true);
    }

    function onError() as Void {
        _link.onSent(false);
    }
}
