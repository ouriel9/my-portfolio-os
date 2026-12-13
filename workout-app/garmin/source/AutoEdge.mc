import Toybox.Lang;

// When the watch sends an auto-pace edge (`ae` at a hold's 0, `as` at a countdown's 0;
// V3-CONTRACTS §14.3, §14.5) as a pure function, so tools/auto-edge.test.mjs runs it in Node.
//
// The phone does not advance on its own (§14.4), so an edge lost on the way (after Link's one
// retry) would stall a screen-off session. The first send goes out once per hold or countdown
// (key = sk * 8 + phase). When a state that came after it still shows the same key, it goes
// out again RESEND_MS after the last send, MAX_SENDS times in all. The phone applies an edge
// only while its cursor is still there, so a copy that crosses a state that moved on is a no-op.
//
// Plain Monkey C only, like ButtonMap (no `and` / `or` keywords, no Toybox calls).
module AutoEdge {
    const RESEND_MS = 5000;
    const MAX_SENDS = 3;

    // `key`: the hold or countdown at 0 now; `sentKey`: the one whose edge went out last (-1:
    // none), `sends` times, the last at `sentAt`; `stateAt`: when the last state arrived, after
    // that send (all System.getTimer() values, compared by difference so the wrap does not matter).
    function due(key as Number, sentKey as Number, sends as Number, sentAt as Number,
            stateAt as Number, now as Number) as Boolean {
        if (sentKey != key) {
            return true;
        }
        if (sends >= MAX_SENDS) {
            return false;
        }
        return stateAt - sentAt > 0 && now - sentAt >= RESEND_MS;
    }
}
