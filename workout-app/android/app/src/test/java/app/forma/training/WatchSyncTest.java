package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.Test;

/**
 * Sync v4 (D38, design §5.4-5.6) on the JVM: the ack, the resolution of each entry, back-dating
 * and the batch rules, as resolveWatchBatch in src/native/workoutSession.ts. The shared fixture's
 * cases run through WorkoutSession in WorkoutWatchSyncTest.
 */
public class WatchSyncTest {

    static final long T0 = WorkoutMirrorTest.T0;
    /** benchCurl's plan.startedAt. */
    static final long START = T0 - 600_000L;
    static final long WS = 7L;

    /** The mirror as WorkoutSession hands it to the resolution. */
    static WatchSync.Host host(WorkoutMirror m) {
        return new WatchSync.Host() {
            @Override
            public WatchSync.View view() {
                return WatchSync.View.of(m);
            }

            @Override
            public WatchSync.Applied apply(WatchSync.Native n, long at) {
                long rev = m.state().rev;
                WorkoutMirror.Command cmd = m.press(n.c, n.v, n.id, n.r, null, false, at, WorkoutMirror.SRC_WATCH, n.ph, true, n.uk);
                return new WatchSync.Applied(cmd, cmd != null && m.state().rev != rev);
            }
        };
    }

    static List<Object> e(long q, String c, long sk, double v, long pt, String x, long pl) {
        return Arrays.asList(q, c, sk, v, pt, x, pl);
    }

    @SafeVarargs
    static WorkoutWatch.Message batch(String sid, Long t0, List<Object>... cs) {
        return batchOf(WS, sid, t0, cs);
    }

    @SafeVarargs
    static WorkoutWatch.Message batchOf(long ws, String sid, Long t0, List<Object>... cs) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("t", "cmd");
        m.put("p", 1);
        m.put("ws", ws);
        if (t0 != null) m.put("t0", t0);
        m.put("rv", 1);
        m.put("sid", sid);
        m.put("cs", new ArrayList<>(Arrays.asList(cs)));
        WorkoutWatch.Message msg = WorkoutWatch.parse(m);
        assertNotNull(msg);
        assertTrue(msg.isBatch());
        return msg;
    }

    /** benchCurl in REST before b1 (sk 1): w1 logged at T0 + 30 s, the rest to T0 + 150 s. */
    static WorkoutMirror resting() {
        WorkoutMirror m = WorkoutMirrorTest.started(WorkoutMirrorTest.benchCurl());
        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000L, WorkoutMirror.SRC_WATCH);
        WorkoutMirror.Snapshot js = m.state().copy();
        js.nativeSeq = m.lastSeq();
        assertTrue(m.update(js)); // JS has it: the queue is acknowledged, the native undo stack empty again
        assertFalse(m.canUndo());
        assertEquals("b1", m.currentStep().setId);
        return m;
    }

    @Test
    public void ackOnMessage_aNewRunResetsTheQueueButKeepsLastAt() {
        WatchSync.Ack a = new WatchSync.Ack(WS, 5, 4, 9, T0, 100L, T0 - 1);
        WatchSync.Ack same = WatchSync.onMessage(a, WS, null, T0 + 5);
        assertEquals(a, same);
        WatchSync.Ack echo = WatchSync.onMessage(a, WS, 200L, T0 + 5);
        assertEquals(5, echo.lastQ);
        assertEquals(Long.valueOf(200), echo.echoT0);
        assertEquals(Long.valueOf(T0 + 5), echo.echoAt);
        WatchSync.Ack fresh = WatchSync.onMessage(a, WS + 1, null, T0 + 5);
        // the undo still waits for JS (dseq) across the new run; its q (ad) meant the old run's
        assertEquals(new WatchSync.Ack(WS + 1, 0, 0, 9, T0, null, null, WS), fresh);
        assertEquals(new WatchSync.Ack(3, 0, 0, 0, 0, 9L, 10L), WatchSync.onMessage(null, 3, 9L, 10L));
        assertEquals(a, WatchSync.Ack.fromJson(a.toJson()));
        assertEquals(fresh, WatchSync.Ack.fromJson(fresh.toJson()));
        // the deferral ends once a JS snapshot covers its command
        assertNull(WatchSync.onSnapshot(a, 8));
        assertEquals(new WatchSync.Ack(WS, 5, 0, 0, T0, 100L, T0 - 1), WatchSync.onSnapshot(a, 9));
        assertNull(WatchSync.onSnapshot(fresh, 8));
        assertEquals(new WatchSync.Ack(WS + 1, 0, 0, 0, T0, null, null, WS), WatchSync.onSnapshot(fresh, 100));
    }

    @Test
    public void aLateMessageOfTheRunBeforeChangesNothing() {
        // found by the radio simulation (watchCycle.sim.test.ts): the last batch of a run, repeated
        // by the radio after the next run's hello, reset the ack and applied its presses twice
        WatchSync.Ack a = new WatchSync.Ack(WS, 5, 0, 0, T0, 100L, T0 - 1);
        WatchSync.Ack next = WatchSync.onMessage(a, WS + 1, 50L, T0 + 5);
        assertEquals(WS, next.pws);
        assertTrue(WatchSync.runBefore(next, WS));
        assertFalse(WatchSync.runBefore(next, WS + 2));
        assertSame(next, WatchSync.onMessage(next, WS, 200L, T0 + 6));
        assertEquals(next, WatchSync.Ack.fromJson(next.toJson()));
        assertEquals(new WatchSync.Ack(WS + 2, 0, 0, 0, T0, null, null, WS + 1), WatchSync.onMessage(next, WS + 2, null, T0 + 7));

        WorkoutMirror m = resting();
        long rev = m.state().rev;
        WatchSync.Ack before = new WatchSync.Ack(WS + 1, 3, 0, 0, T0 + 30_000L, 50L, T0 + 40_000L, WS);
        WatchSync.Result r = WatchSync.resolve(m.plan(), batch("s", 10_000L, e(1, "start", 1, 0, -1, "", 10_000)), before, T0 + 41_000L, true, host(m));
        assertSame(before, r.ack);
        assertTrue(r.commands.isEmpty());
        assertTrue(r.entries.isEmpty());
        assertEquals(rev, m.state().rev);
        assertEquals(WorkoutMirror.REST, m.state().phase);
    }

    @Test
    public void putAddsTheSyncKeys() {
        Map<String, Object> m = new LinkedHashMap<>();
        WatchSync.put(m, START, null, T0);
        assertEquals(600_000, m.get("tp"));
        assertEquals(1, m.size());
        WatchSync.Ack a = new WatchSync.Ack(WS, 3, 2, 9, T0, 1_000L, START + 5_000);
        WatchSync.put(m, START, a, T0);
        assertEquals(7, m.get("aw"));
        assertEquals(3, m.get("aq"));
        assertEquals(2, m.get("ad"));
        assertEquals(1_000, m.get("tw"));
        assertEquals(5_000, m.get("tr"));
        // an echo from before this plan started, and no plan (an idle state): no tw / tr / tp
        m.clear();
        WatchSync.put(m, START, new WatchSync.Ack(WS, 3, 0, 0, T0, 1_000L, START - 1), T0);
        assertFalse(m.containsKey("tw"));
        assertFalse(m.containsKey("ad"));
        m.clear();
        WatchSync.put(m, null, a, T0);
        assertFalse(m.containsKey("tp"));
        assertFalse(m.containsKey("tr"));
        assertEquals(3, m.get("aq"));
    }

    @Test
    public void startIsBackDatedToThePress() {
        WorkoutMirror m = resting();
        // pressed at session ms 660 000 (= T0 + 60 s), sent 1.5 s later, received 0.5 s after that
        WorkoutWatch.Message msg = batch("s", 101_500L, e(1, "start", 1, 0, 660_000, "", 100_000));
        long R = T0 + 62_000L;
        WatchSync.Result r = WatchSync.resolve(m.plan(), msg, null, R, true, host(m));
        assertEquals(1, r.commands.size());
        WorkoutMirror.Command c = r.commands.get(0);
        assertEquals(WorkoutMirror.C_START, c.c);
        assertEquals("b1", c.id);
        assertTrue(c.wg);
        assertEquals(T0 + 60_000L, c.at);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertEquals(T0 + 60_000L, m.state().phaseStartedAt);
        assertEquals(1, r.ack.lastQ);
        assertEquals(T0 + 60_000L, r.ack.lastAt);
        assertEquals(Long.valueOf(101_500L), r.ack.echoT0);
        assertEquals(Long.valueOf(R), r.ack.echoAt);
        assertEquals(1, r.entries.size());
        assertTrue(r.entries.get(0).applied);
        assertEquals(Long.valueOf(T0 + 60_000L), r.entries.get(0).at);
    }

    @Test
    public void backDatingClampsToTheWatchAgeAndTheFloor() {
        // pt in the future of the phone (a fast watch clock): one shift for the batch keeps the gap
        WorkoutMirror m = resting();
        long R = T0 + 62_000L;
        WorkoutWatch.Message msg = batch("s", 10_000L, e(1, "start", 1, 0, 663_000, "", 6_000), e(2, "log", 1, 0, 667_000, "", 10_000));
        WatchSync.Result r = WatchSync.resolve(m.plan(), msg, null, R, true, host(m));
        // over = 667 000 + START - R = 5 000; the start: min(663 000 - 5 000, hi = R - 4 000) = T0 + 58 000
        assertEquals(T0 + 58_000L, r.commands.get(0).at);
        assertEquals(R, r.commands.get(1).at); // the log: raw − over = R, hi = R (age 0)
        assertEquals(WorkoutMirror.REST, m.state().phase); // 4 s apart: wg, no guard

        // pt far in the past (a slow watch clock, or a long queue): lo = hi − 15 s
        m = resting();
        msg = batch("s", 10_000L, e(1, "start", 1, 0, 600_000 + 40_000, "", 10_000));
        r = WatchSync.resolve(m.plan(), msg, null, T0 + 80_000L, true, host(m));
        assertEquals(T0 + 65_000L, r.commands.get(0).at);

        // the floor: never before the phase start, the last log or the last watch command
        m = resting();
        msg = batch("s", 10_000L, e(1, "start", 1, 0, 600_000 + 20_000, "", 10_000));
        r = WatchSync.resolve(m.plan(), msg, null, T0 + 33_000L, true, host(m));
        assertEquals(T0 + 30_000L, r.commands.get(0).at); // the rest started at T0 + 30 s
        m = resting();
        WatchSync.Ack a = new WatchSync.Ack(WS, 0, 0, 0, T0 + 40_000L, null, null);
        r = WatchSync.resolve(m.plan(), msg, a, T0 + 50_000L, true, host(m));
        assertEquals(T0 + 40_000L, r.commands.get(0).at);

        // no clock (pt -1): hi, the receipt less the watch's own age of the press
        m = resting();
        msg = batch("s", 10_000L, e(1, "start", 1, 0, -1, "", 7_000));
        r = WatchSync.resolve(m.plan(), msg, null, T0 + 70_000L, true, host(m));
        assertEquals(T0 + 67_000L, r.commands.get(0).at);
        // no t0 either: the receipt time
        m = resting();
        msg = batch("s", null, e(1, "start", 1, 0, -1, "", 7_000));
        r = WatchSync.resolve(m.plan(), msg, null, T0 + 70_000L, true, host(m));
        assertEquals(T0 + 70_000L, r.commands.get(0).at);
        assertNull(r.ack.echoT0);
        // the watch timer wrapped between the press and the transmit: still the difference
        m = resting();
        msg = batch("s", (long) Integer.MIN_VALUE + 500, e(1, "start", 1, 0, -1, "", Integer.MAX_VALUE - 1_499));
        r = WatchSync.resolve(m.plan(), msg, null, T0 + 70_000L, true, host(m));
        assertEquals(T0 + 68_000L, r.commands.get(0).at);
    }

    @Test
    public void withoutT0_oneShiftForTheBatchKeepsTheGapBetweenTwoPresses() {
        // the watch's clock 2 s ahead and no t0 (how long each press waited is unknown): shifted
        // together, the start and the log stay 4 s apart; clamped one by one to the receipt they
        // would be squeezed to 2 s (only the batch shift covers this)
        WorkoutMirror m = resting();
        long R = T0 + 62_000L;
        WorkoutWatch.Message msg = batch("s", null, e(1, "start", 1, 0, 660_000, "", 5_000), e(2, "log", 1, 0, 664_000, "", 9_000));
        WatchSync.Result r = WatchSync.resolve(m.plan(), msg, null, R, true, host(m));
        assertEquals(2, r.commands.size());
        assertEquals(T0 + 58_000L, r.commands.get(0).at);
        assertEquals(R, r.commands.get(1).at);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        assertEquals("b1", m.state().logged.setId);
    }

    @Test
    public void aWatchLogRightAfterALogIsNotGuarded() {
        // w1 was logged at T0 + 30 s and the watch logs b1 (start and log in one) a second later:
        // the watch already shows it, so wg skips the phone's 2 s log guard like the others
        WorkoutMirror m = resting();
        WatchSync.Result r = WatchSync.resolve(m.plan(), batch("s", 10_000L, e(1, "log", 1, 0, 631_000, "", 10_000)), null, T0 + 31_500L, true, host(m));
        assertEquals(1, r.commands.size());
        assertTrue(r.entries.get(0).applied);
        assertEquals(T0 + 31_000L, r.commands.get(0).at);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        assertEquals("b1", m.state().logged.setId);
    }

    @Test
    public void aSendKeepsTheDeferralItsStateWasBuiltWith() {
        WatchSync.Ack deferred = new WatchSync.Ack(WS, 3, 3, 12, T0, 1_000L, T0 - 5);
        WatchSync.Ack settled = new WatchSync.Ack(WS, 4, 0, 0, T0 + 1, 2_000L, T0 + 9);
        // built while the undo was deferred, sent after a snapshot settled it: still ad, the rest live
        assertEquals(new WatchSync.Ack(WS, 4, 3, 12, T0 + 1, 2_000L, T0 + 9), WatchSync.asBuilt(deferred, settled));
        // built after the settle, nothing pinned, no ack yet, another run: the live ack
        assertEquals(settled, WatchSync.asBuilt(settled, settled));
        assertEquals(settled, WatchSync.asBuilt(null, settled));
        assertNull(WatchSync.asBuilt(deferred, null));
        WatchSync.Ack newRun = new WatchSync.Ack(WS + 1, 0, 0, 0, T0, null, null);
        assertEquals(newRun, WatchSync.asBuilt(deferred, newRun));
        // a newer deferral is the live one
        WatchSync.Ack again = new WatchSync.Ack(WS, 5, 5, 14, T0, null, null);
        assertEquals(again, WatchSync.asBuilt(deferred, again));
    }

    @Test
    public void eachQOnce_rejectedAndMalformedStillCount() {
        WorkoutMirror m = resting();
        List<Object> junk = Arrays.asList(3, "jump", 1, 0, 0, "", 0);
        WorkoutWatch.Message msg = batch("s", 10_000L, e(2, "nreps", 1, 6, 650_000, "", 9_000), e(1, "log", 2, 0, 650_000, "", 9_000), junk, e(2, "nreps", 1, 9, 650_000, "", 9_000));
        WatchSync.Ack before = new WatchSync.Ack(WS, 0, 0, 0, 0, null, null);
        WatchSync.Result r = WatchSync.resolve(m.plan(), msg, before, T0 + 51_000L, true, host(m));
        // q order; the log of b2 (not the cursor) is rejected; q 2 once (6 reps, the first); q 3 malformed
        assertEquals(3, r.entries.size());
        assertEquals(1, r.entries.get(0).q);
        assertFalse(r.entries.get(0).applied);
        assertTrue(r.entries.get(1).applied);
        assertFalse(r.entries.get(2).applied);
        assertEquals(3, r.ack.lastQ);
        assertEquals(1, r.commands.size());
        assertEquals(WorkoutMirror.C_NEXT, r.commands.get(0).c);
        assertEquals(6.0, r.commands.get(0).r, 0);
        // the same message again: nothing new, the ack unchanged but the echo
        WatchSync.Result again = WatchSync.resolve(m.plan(), msg, r.ack, T0 + 52_000L, true, host(m));
        assertTrue(again.entries.isEmpty());
        assertTrue(again.commands.isEmpty());
        assertEquals(3, again.ack.lastQ);
        assertEquals(Long.valueOf(T0 + 52_000L), again.ack.echoAt);
    }

    @Test
    public void anotherSessionOrNoSession_rejectsEverythingAndAcknowledges() {
        WorkoutMirror m = resting();
        WorkoutWatch.Message msg = batch("old", 10_000L, e(1, "start", 1, 0, 650_000, "", 9_000), e(2, "log", 1, 0, 655_000, "", 10_000));
        WatchSync.Result r = WatchSync.resolve(m.plan(), msg, null, T0 + 56_000L, true, host(m));
        assertTrue(r.commands.isEmpty());
        assertEquals(2, r.entries.size());
        assertFalse(r.entries.get(0).applied);
        assertEquals(2, r.ack.lastQ);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        r = WatchSync.resolve(null, batch("s", 10_000L, e(1, "start", 1, 0, 650_000, "", 9_000)), null, T0 + 56_000L, false, null);
        assertEquals(1, r.ack.lastQ);
        assertTrue(r.commands.isEmpty());
    }

    @Test
    public void entryTable() {
        WorkoutMirror m = resting(); // REST before b1 (sk 1), w1 (sk 0) logged
        WorkoutMirror.Plan p = m.plan();
        WatchSync.View rest = WatchSync.View.of(m);
        assertNull(WatchSync.toNative(entry(1, "start", 2), p, rest)); // another set
        assertEquals(WorkoutMirror.C_START, WatchSync.toNative(entry(1, "start", -1), p, rest).c); // the cursor
        assertEquals("b1", WatchSync.toNative(entry(1, "start", 1), p, rest).id);
        assertNull(WatchSync.toNative(entry(1, "log", -1), p, rest)); // unbound log only while working
        WatchSync.Native log = WatchSync.toNative(entry(1, "log", 1, 7.6), p, rest);
        assertEquals(WorkoutMirror.C_LOG, log.c);
        assertEquals(8.0, log.r, 0);
        assertNull(WatchSync.toNative(entry(1, "log", 1, 0), p, rest).r);
        WatchSync.Native reps = WatchSync.toNative(entry(1, "reps", 1, 6), p, rest);
        assertEquals("w1", reps.id); // the logged set
        assertEquals(6.0, reps.v, 0);
        assertNull(WatchSync.toNative(entry(1, "reps", 0, 6), p, rest)); // bound to the cursor, not the logged set
        assertEquals(WorkoutMirror.C_END_REST, WatchSync.toNative(entry(1, "skip", 1), p, rest).c);
        WatchSync.Native undo = WatchSync.toNative(entryX(1, "undo", 1, "l"), p, rest);
        assertEquals("w1", undo.id);
        assertNull(undo.uk);
        assertNull(WatchSync.toNative(entryX(1, "undo", 1, "s"), p, rest)); // cancel only while working
        assertNull(WatchSync.toNative(entryX(1, "undo", 1, ""), p, rest));
        assertNull(WatchSync.toNative(entryX(1, "undo", -1, "l"), p, rest)); // plain undo only in DONE
        assertNull(WatchSync.toNative(entry(1, "nreps", 1, -1), p, rest));
        assertEquals(10.0, WatchSync.toNative(entry(1, "nreps", 1, 9.5), p, rest).r, 0);
        assertNull(WatchSync.toNative(entry(1, "finish", 1), p, rest));
        assertNull(WatchSync.toNative(entry(1, "hold", 1, 0.5), p, rest));
        WatchSync.Native hold = WatchSync.toNative(entryX(1, "hold", 1, "r", 40), p, rest);
        assertEquals(WorkoutMirror.C_SET_HOLD, hold.c);
        assertEquals("r", hold.ph);
        assertEquals(40.0, hold.v, 0);
        assertEquals(WorkoutMirror.C_AUTO_START, WatchSync.toNative(entry(1, "as", 1), p, rest).c);
        assertNull(WatchSync.toNative(entry(1, "pause", 99), p, rest)); // an unknown set

        m.press(WorkoutMirror.C_START, null, "b1", null, null, false, T0 + 60_000L, WorkoutMirror.SRC_WATCH);
        WatchSync.View working = WatchSync.View.of(m);
        assertEquals("b1", WatchSync.toNative(entry(1, "log", -1), p, working).id);
        WatchSync.Native cancel = WatchSync.toNative(entryX(1, "undo", 1, "s"), p, working);
        assertEquals(WorkoutMirror.UK_START, cancel.uk);
        assertEquals("b1", cancel.id);
        assertEquals(WorkoutMirror.C_FINISH, WatchSync.toNative(entry(1, "finish", 1), p, working).c);
        assertNull(WatchSync.toNative(entry(1, "start", 1), p, working));
        assertNull(WatchSync.toNative(entry(1, "skip", 1), p, working));

        WatchSync.View done = new WatchSync.View(WorkoutMirror.DONE, null, null, T0, T0);
        WatchSync.Native plain = WatchSync.toNative(entryX(1, "undo", -1, "l"), p, done);
        assertEquals(WorkoutMirror.C_UNDO, plain.c);
        assertNull(plain.id);
        assertNull(WatchSync.toNative(entry(1, "start", -1), p, done));
        assertNull(WatchSync.toNative(entry(1, "log", -1), p, done));
    }

    static WorkoutWatch.Entry entry(long q, String c, long sk) {
        return entry(q, c, sk, 0);
    }

    static WorkoutWatch.Entry entry(long q, String c, long sk, double v) {
        return new WorkoutWatch.Entry(q, true, c, sk, v, 0, "", 0);
    }

    static WorkoutWatch.Entry entryX(long q, String c, long sk, String x) {
        return entryX(q, c, sk, x, 0);
    }

    static WorkoutWatch.Entry entryX(long q, String c, long sk, String x, double v) {
        return new WorkoutWatch.Entry(q, true, c, sk, v, 0, x, 0);
    }

    @Test
    public void anUndoTheMirrorCannotApplyIsDeferred() {
        WorkoutMirror m = resting(); // w1's log is in the JS snapshot: the native undo stack is empty
        WorkoutWatch.Message msg = batch("s", 10_000L, e(1, "undo", 1, 0, 640_000, "l", 10_000));
        WatchSync.Result r = WatchSync.resolve(m.plan(), msg, null, T0 + 40_500L, true, host(m));
        assertEquals(1, r.commands.size());
        assertTrue(r.entries.get(0).applied);
        assertEquals(WorkoutMirror.REST, m.state().phase); // unchanged here: JS decides
        assertEquals(1, r.ack.dq);
        assertEquals(r.commands.get(0).seq, r.ack.dseq);
        // an undo the mirror can apply is not deferred
        m = resting();
        r = WatchSync.resolve(m.plan(), batch("s", 10_000L, e(1, "start", 1, 0, 650_000, "", 5_000), e(2, "undo", 1, 0, 652_000, "s", 7_000)), null, T0 + 55_000L, true, host(m));
        assertEquals(2, r.commands.size());
        assertEquals(0, r.ack.dq);
        assertEquals(WorkoutMirror.REST, m.state().phase);
    }

    @Test
    public void aDoneUndoWhileOneIsDeferredIsRejected() {
        // found by the radio simulation: UNDO pressed twice on the DONE screen undid two sets in JS
        WorkoutMirror m = WorkoutMirrorTest.started(WorkoutMirrorTest.benchCurl());
        long t = T0;
        for (int k = 0; k < 4; k++) {
            m.press(WorkoutMirror.C_START, null, t += 2_000, WorkoutMirror.SRC_WATCH);
            m.press(WorkoutMirror.C_FINISH, null, t += 30_000, WorkoutMirror.SRC_WATCH);
        }
        WorkoutMirror.Snapshot js = m.state().copy();
        js.nativeSeq = m.lastSeq();
        assertTrue(m.update(js)); // JS has every log: the native undo stack is empty
        assertEquals(WorkoutMirror.DONE, m.state().phase);
        long R = t + 5_000L;
        WatchSync.Result r = WatchSync.resolve(m.plan(), batch("s", 10_000L, e(1, "undo", -1, 0, -1, "l", 10_000)), null, R, true, host(m));
        assertEquals(1, r.commands.size());
        assertEquals(1, r.ack.dq);
        // the second press, in the next batch: rejected, still acknowledged
        WatchSync.Result r2 = WatchSync.resolve(m.plan(), batch("s", 11_000L, e(1, "undo", -1, 0, -1, "l", 10_000), e(2, "undo", -1, 0, -1, "l", 11_000)), r.ack, R + 1_000L, true, host(m));
        assertTrue(r2.commands.isEmpty());
        assertEquals(1, r2.entries.size());
        assertFalse(r2.entries.get(0).applied);
        assertEquals(2, r2.ack.lastQ);
        assertEquals(1, r2.ack.dq);
        // both in one batch: the first only
        WatchSync.Result both = WatchSync.resolve(m.plan(), batch("s", 11_000L, e(1, "undo", -1, 0, -1, "l", 10_000), e(2, "undo", -1, 0, -1, "l", 11_000)), null, R, true, host(m));
        assertEquals(1, both.commands.size());
        assertTrue(both.entries.get(0).applied);
        assertFalse(both.entries.get(1).applied);
        assertEquals(1, both.ack.dq);
        // the watch app restarted (a new run) before JS answered: the DONE screen it shows is the same
        WorkoutWatch.Message again = batchOf(WS + 1, "s", 12_000L, e(1, "undo", -1, 0, -1, "l", 12_000));
        WatchSync.Result restarted = WatchSync.resolve(m.plan(), again, r2.ack, R + 1_500L, true, host(m));
        assertFalse(restarted.entries.get(0).applied);
        assertTrue(restarted.commands.isEmpty());
        assertEquals(WS + 1, restarted.ack.ws);
        assertEquals(1, restarted.ack.lastQ);
        assertEquals(0, restarted.ack.dq);
        assertEquals(r.ack.dseq, restarted.ack.dseq);
        // once JS answered the first, DONE's undo applies again
        WatchSync.Ack answered = WatchSync.onSnapshot(r2.ack, r.ack.dseq);
        assertNotNull(answered);
        WatchSync.Result r3 = WatchSync.resolve(m.plan(), batch("s", 12_000L, e(3, "undo", -1, 0, -1, "l", 12_000)), answered, R + 2_000L, true, host(m));
        assertEquals(1, r3.commands.size());
    }
}
