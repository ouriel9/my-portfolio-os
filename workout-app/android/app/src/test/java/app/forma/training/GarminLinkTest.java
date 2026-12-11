package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import com.garmin.android.connectiq.ConnectIQ;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import org.junit.Test;

/**
 * GarminLink's pure rules: the 1.5 s same-command dedupe of a watch press delivered twice (AC-U10),
 * the once-per-session request to open the watch app (V3-SPEC §7.9), and the sync design's phone
 * hygiene (N1): the rv guard, the send lane, the content key, levels per device, forced replies.
 */
public class GarminLinkTest {

    static final long NOW = 9_000_000L;

    static WorkoutWatch.Message cmd(Object... kv) {
        Map<String, Object> m = new HashMap<>();
        m.put("t", "cmd");
        m.put("p", 1);
        for (int k = 0; k < kv.length; k += 2) m.put((String) kv[k], kv[k + 1]);
        return WorkoutWatch.parse(m);
    }

    @Test
    public void theSameCommandWithin1500msIsADuplicate() {
        WorkoutWatch.Message a = cmd("c", "finish", "rv", 5);
        WorkoutWatch.Message again = cmd("c", "finish", "rv", 5);
        assertTrue(GarminLink.isDuplicate(a, NOW, again, NOW));
        assertTrue(GarminLink.isDuplicate(a, NOW, again, NOW + GarminLink.DEDUPE_MS - 1));
        assertFalse(GarminLink.isDuplicate(a, NOW, again, NOW + GarminLink.DEDUPE_MS)); // a real second press
        assertFalse(GarminLink.isDuplicate(null, 0L, again, NOW)); // nothing before
        assertFalse(GarminLink.isDuplicate(a, NOW, null, NOW));
        assertFalse(GarminLink.isDuplicate(a, NOW, again, NOW - 1)); // the clock went back: not trusted
    }

    @Test
    public void anotherValueRevisionOrSetIsNotADuplicate() {
        // Values, not deltas (V3-SPEC §5.1): two quick UP presses send 9 then 10, never dropped.
        WorkoutWatch.Message nine = cmd("c", "reps", "v", 9, "rv", 5);
        assertFalse(GarminLink.isDuplicate(nine, NOW, cmd("c", "reps", "v", 10, "rv", 5), NOW + 200));
        assertTrue(GarminLink.isDuplicate(nine, NOW, cmd("c", "reps", "v", 9.0, "rv", 5L), NOW + 200));
        // A new state revision: the same button on a newer screen.
        assertFalse(GarminLink.isDuplicate(cmd("c", "finish", "rv", 5), NOW, cmd("c", "finish", "rv", 6), NOW + 200));
        // v3 log on another set, and nreps on another set or to another value.
        WorkoutWatch.Message log = cmd("c", "log", "rv", 7, "sk", 1);
        assertTrue(GarminLink.isDuplicate(log, NOW, cmd("c", "log", "rv", 7, "sk", 1), NOW + 500));
        assertFalse(GarminLink.isDuplicate(log, NOW, cmd("c", "log", "rv", 7, "sk", 2), NOW + 500));
        WorkoutWatch.Message n7 = cmd("c", "nreps", "v", 7, "rv", 7, "sk", 2);
        assertFalse(GarminLink.isDuplicate(n7, NOW, cmd("c", "nreps", "v", 8, "rv", 7, "sk", 2), NOW + 300));
        assertFalse(GarminLink.isDuplicate(n7, NOW, cmd("c", "nreps", "v", 7, "rv", 7, "sk", 3), NOW + 300));
        // Another command on the same revision.
        assertFalse(GarminLink.isDuplicate(cmd("c", "start", "rv", 7), NOW, cmd("c", "undo", "rv", 7), NOW + 100));
    }

    @Test
    public void asksTheWatchToOpenSpotterOncePerSession() {
        assertTrue(GarminLink.shouldAskToOpen("s1", null, false));
        assertFalse(GarminLink.shouldAskToOpen("s1", "s1", false)); // asked already (also after a restart)
        assertTrue(GarminLink.shouldAskToOpen("s2", "s1", false)); // a new session
        assertFalse(GarminLink.shouldAskToOpen("s1", null, true)); // the app said hello within 20 s
        assertFalse(GarminLink.shouldAskToOpen(null, null, false)); // no live session, or openWatchApp off
        assertFalse(GarminLink.shouldAskToOpen("", null, false));
        assertEquals(20_000L, GarminLink.OPEN_APP_AFTER_MS);
    }

    @Test
    public void everyOpenStatusOfTheSdkHasAName() {
        assertEquals("prompt-shown", GarminLink.openStatus("PROMPT_SHOWN_ON_DEVICE"));
        assertEquals("prompt-not-shown", GarminLink.openStatus("PROMPT_NOT_SHOWN_ON_DEVICE"));
        assertEquals("not-installed", GarminLink.openStatus("APP_IS_NOT_INSTALLED"));
        assertEquals("already-running", GarminLink.openStatus("APP_IS_ALREADY_RUNNING"));
        assertEquals("failed", GarminLink.openStatus("UNKNOWN_FAILURE"));
        assertEquals("failed", GarminLink.openStatus(null));
        // the SDK this build links (Connect IQ Mobile SDK): no status is left unnamed
        for (ConnectIQ.IQOpenApplicationStatus st : ConnectIQ.IQOpenApplicationStatus.values()) {
            if (st != ConnectIQ.IQOpenApplicationStatus.UNKNOWN_FAILURE) assertNotEquals(st.name(), "failed", GarminLink.openStatus(st.name()));
        }
    }

    // ---- N1: the newest state, by rv --------------------------------------------------------------

    /** A real state of the given revision and phase (WorkoutWatch.state of a started plan, or idle). */
    static Map<String, Object> state(long rv, boolean active) {
        if (!active) return WorkoutWatch.idle(NOW, rv);
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        return WorkoutWatch.state(p, WorkoutMirrorTest.started(p).state(), NOW, rv);
    }

    @Test
    public void anOlderStatePostedAfterANewerInlineOneIsDropped() {
        GarminLink.Latest latest = new GarminLink.Latest();
        // A watch press on the main thread: the new state (rv 8) is taken inline.
        Map<String, Object> inline = state(8, true);
        assertTrue(latest.offer(inline));
        // The plugin thread's earlier refresh (rv 7) was posted and runs after it: dropped.
        assertFalse(latest.offer(state(7, true)));
        assertSame(inline, latest.state);
        assertEquals(Long.valueOf(8), latest.rv);
        // A hello or the heartbeat rebuilds the current state without a bump: an equal rv is taken.
        Map<String, Object> rebuilt = state(8, true);
        assertTrue(latest.offer(rebuilt));
        assertSame(rebuilt, latest.state);
        // Newer always wins, an idle state too.
        Map<String, Object> idle = state(9, false);
        assertTrue(latest.offer(idle));
        assertSame(idle, latest.state);
        assertFalse(latest.offer(null));
        assertSame(idle, latest.state);
    }

    @Test
    public void theRvGuardIsMonotonicAndTakesEqualRevisions() {
        assertTrue(GarminLink.accept(null, 3L)); // nothing held yet
        assertTrue(GarminLink.accept(5L, 6L));
        assertTrue(GarminLink.accept(5L, 5L));
        assertFalse(GarminLink.accept(5L, 4L));
        assertTrue(GarminLink.accept(5L, null)); // a map without rv is not judged by it
        assertEquals(Long.valueOf(7), GarminLink.rvOf(state(7, true)));
        assertEquals(Long.valueOf(7), GarminLink.rvOf(state(7, false)));
        assertNull(GarminLink.rvOf(new HashMap<String, Object>()));
        // A state without rv is taken and leaves the held revision as it was.
        GarminLink.Latest latest = new GarminLink.Latest();
        latest.offer(state(4, true));
        assertTrue(latest.offer(new HashMap<String, Object>()));
        assertEquals(Long.valueOf(4), latest.rv);
        assertFalse(latest.offer(state(3, true)));
    }

    // ---- N1: the send lane (one in flight, retries, timeout, forced sends) --------------------------

    @Test
    public void aStateThatChangesWhileOneIsInFlightGoesWhenThatOneIsDelivered() {
        GarminLink.Lane lane = new GarminLink.Lane();
        assertTrue(lane.want(null, false));
        lane.begin(1, null, false, 0L);
        assertFalse("one message in flight per device", lane.want(null, false));
        assertEquals(GarminLink.Lane.SEND, lane.end(1, true, 900L));
        assertFalse(lane.takeForce());
        assertTrue(lane.want(null, false));
        lane.begin(2, null, false, 900L);
        assertEquals("nothing waits", GarminLink.Lane.IDLE, lane.end(2, true, 1_800L));
    }

    @Test
    public void aFailedSendIsTriedTwiceMoreThenLeftToTheNextChange() {
        GarminLink.Lane lane = new GarminLink.Lane();
        lane.begin(1, null, false, 0L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(1, false, 100L));
        assertTrue(lane.retryDue(1));
        assertFalse(lane.takeForce());
        assertTrue(lane.want(null, false));
        lane.begin(2, null, false, 600L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(2, false, 700L));
        lane.takeForce();
        lane.begin(3, null, false, 1_200L);
        assertEquals("two retries, then the next change or heartbeat", GarminLink.Lane.IDLE, lane.end(3, false, 1_300L));
        assertFalse(lane.retryDue(3));
        // the next send starts with its own tries
        lane.begin(4, null, false, 5_000L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(4, false, 5_100L));
        assertEquals(2, GarminLink.SEND_RETRIES);
        assertEquals(500L, GarminLink.RETRY_SEND_MS);
    }

    @Test
    public void aNewerStateGoesAtOnceInsteadOfARetry() {
        GarminLink.Lane lane = new GarminLink.Lane();
        lane.begin(1, null, false, 0L);
        assertFalse(lane.want(null, false)); // the session changed while it was in flight
        assertEquals(GarminLink.Lane.SEND, lane.end(1, false, 300L));
        assertFalse(lane.retryDue(1));
        // and a retry already scheduled is cancelled by a send that starts before it
        lane.takeForce();
        lane.begin(2, null, false, 300L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(2, false, 400L));
        assertTrue(lane.want(null, false));
        lane.begin(3, null, false, 450L);
        assertFalse("the newer send replaced the retry", lane.retryDue(2));
    }

    @Test
    public void aNewerStateThatReplacesAWaitingRetryGetsItsOwnTries() {
        GarminLink.Lane lane = new GarminLink.Lane();
        lane.begin(1, "A", false, 0L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(1, false, 100L)); // A's first retry is scheduled
        // B comes before that retry: B goes now, in its place
        assertTrue(lane.want("B", false));
        lane.begin(2, "B", false, 300L);
        assertFalse(lane.retryDue(1));
        assertEquals("B's first retry", GarminLink.Lane.RETRY, lane.end(2, false, 400L));
        lane.takeForce();
        lane.begin(3, "B", false, 900L);
        assertEquals("B's second retry", GarminLink.Lane.RETRY, lane.end(3, false, 1_000L));
        lane.takeForce();
        lane.begin(4, "B", false, 1_500L);
        assertEquals("then B waits for the next change", GarminLink.Lane.IDLE, lane.end(4, false, 1_600L));
        // the retry itself keeps the count it is at
        lane.begin(5, "C", false, 2_000L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(5, false, 2_100L));
        assertTrue(lane.retryDue(5));
        lane.takeForce();
        assertTrue(lane.want("C", false));
        lane.begin(6, "C", false, 2_600L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(6, false, 2_700L));
        lane.takeForce();
        assertTrue(lane.want("C", false));
        lane.begin(7, "C", false, 3_200L);
        assertEquals(GarminLink.Lane.IDLE, lane.end(7, false, 3_300L));
    }

    @Test
    public void aForcedSendSurvivesTheWaitAndItsRetries() {
        GarminLink.Lane lane = new GarminLink.Lane();
        lane.begin(1, null, false, 0L);
        assertFalse(lane.want(null, true)); // a reply owed while a state is in flight
        assertFalse(lane.want(null, false));
        assertEquals(GarminLink.Lane.SEND, lane.end(1, true, 800L));
        assertTrue("still forced after the wait", lane.takeForce());
        lane.begin(2, null, true, 800L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(2, false, 900L));
        assertTrue("the retry of a forced send is forced", lane.takeForce());
        // a forced send that fails while a newer state waits: the newer one goes, still forced
        lane.begin(3, null, true, 1_400L);
        lane.want(null, false);
        assertEquals(GarminLink.Lane.SEND, lane.end(3, false, 1_500L));
        assertTrue(lane.takeForce());
    }

    @Test
    public void aLostCallbackTimesOutAndALateOneIsIgnored() {
        GarminLink.Lane lane = new GarminLink.Lane();
        lane.begin(7, null, false, 0L);
        assertFalse(lane.want(null, false));
        // no callback within SEND_TIMEOUT_MS: the timer ends it as failed, the waiting state goes
        assertEquals(GarminLink.Lane.SEND, lane.end(7, false, GarminLink.SEND_TIMEOUT_MS));
        lane.takeForce();
        lane.begin(8, null, false, GarminLink.SEND_TIMEOUT_MS);
        assertEquals("the late callback of 7 changes nothing", GarminLink.Lane.IDLE, lane.end(7, true, 7_000L));
        assertFalse(lane.want(null, false)); // 8 is still in flight
        assertEquals(GarminLink.Lane.SEND, lane.end(8, true, 7_100L));
        lane.takeForce();
        lane.begin(9, null, false, 7_100L);
        assertEquals(GarminLink.Lane.IDLE, lane.end(9, true, 7_500L));
        assertEquals("the timer of a delivered send does nothing", GarminLink.Lane.IDLE, lane.end(9, false, 13_100L));
        assertEquals(GarminLink.Lane.IDLE, lane.end(0, false, 13_100L));
        assertEquals(6_000L, GarminLink.SEND_TIMEOUT_MS);
    }

    @Test
    public void aDisconnectedDeviceDoesNotHoldItsNextSendBack() {
        GarminLink.Lane lane = new GarminLink.Lane();
        lane.begin(1, null, false, 0L);
        lane.drop();
        assertTrue(lane.want(null, false));
        assertEquals(GarminLink.Lane.IDLE, lane.end(1, false, 500L));
    }

    /**
     * The SDK keeps one send listener per device and app, and its status broadcast names no
     * message: after a timeout, the late status of the send that timed out reaches the listener
     * of the send after it. Each status is the oldest owed send's, so a late success never marks
     * a newer state delivered, and that state's own failure is still retried.
     */
    @Test
    public void aLateStatusOfASendThatTimedOutIsNotCreditedToTheNextOne() {
        GarminLink.Lane lane = new GarminLink.Lane();
        lane.begin(1, "A", false, 0L);
        lane.issued(1, 0L);
        assertFalse(lane.want("B", false)); // B waits behind 1
        assertEquals("the timer ends 1: B goes", GarminLink.Lane.SEND, lane.end(1, false, GarminLink.SEND_TIMEOUT_MS));
        lane.takeForce();
        lane.begin(2, "B", false, GarminLink.SEND_TIMEOUT_MS);
        lane.issued(2, GarminLink.SEND_TIMEOUT_MS);
        // 1's success comes now, on 2's listener: it is 1's, which already ended
        int first = lane.statusOf(7_000L);
        assertEquals(1, first);
        assertEquals(GarminLink.Lane.IDLE, lane.end(first, true, 7_000L));
        assertNotEquals("B is not delivered yet", "B", lane.deliveredKey);
        assertEquals("2 is still in flight", 2, lane.flight);
        // 2's own failure is 2's: retried
        int second = lane.statusOf(8_000L);
        assertEquals(2, second);
        assertEquals(GarminLink.Lane.RETRY, lane.end(second, false, 8_000L));
        assertTrue(lane.retryDue(2));
        assertEquals("nothing owed any more", 0, lane.statusOf(8_100L));
    }

    @Test
    public void aStatusThatNeverCameNoLongerHoldsItsPlace() {
        GarminLink.Lane lane = new GarminLink.Lane();
        lane.begin(1, "A", false, 10_000L);
        lane.issued(1, 10_000L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(1, false, 10_000L + GarminLink.SEND_TIMEOUT_MS));
        // 1's status never comes; a send long after is not taken for it
        lane.takeForce();
        long later = 10_000L + GarminLink.STATUS_LOST_MS + 1;
        lane.begin(2, "A", false, later);
        lane.issued(2, later);
        int s = lane.statusOf(later + 300L);
        assertEquals(2, s);
        assertEquals(GarminLink.Lane.IDLE, lane.end(s, true, later + 300L));
        assertEquals("A", lane.deliveredKey);
        // a send the SDK refused at once (it threw) is owed nothing
        lane.begin(3, "C", false, later + 1_000L);
        lane.issued(3, later + 1_000L);
        lane.unissued(3);
        assertEquals(0, lane.statusOf(later + 1_100L));
        // a device that went away is owed no status
        lane.end(3, false, later + 1_000L);
        lane.takeForce();
        lane.begin(4, "C", false, later + 2_000L);
        lane.issued(4, later + 2_000L);
        lane.drop();
        assertEquals(0, lane.statusOf(later + 2_500L));
        assertTrue(GarminLink.STATUS_LOST_MS > GarminLink.SEND_TIMEOUT_MS);
        // an SDK that never reports: what is owed stays bounded (every send ends by its timer)
        GarminLink.Lane mute = new GarminLink.Lane();
        for (int t = 1; t <= 1_000; t++) {
            long at = t * GarminLink.SEND_TIMEOUT_MS;
            mute.begin(t, "A", true, at);
            mute.issued(t, at);
            mute.end(t, false, at + GarminLink.SEND_TIMEOUT_MS);
            mute.takeForce();
        }
        assertTrue("owed: " + mute.owed.size(), mute.owed.size() <= GarminLink.STATUS_LOST_MS / GarminLink.SEND_TIMEOUT_MS + 1);
    }

    /**
     * Found by the radio simulation: a status the SDK never reports (send 1) made every later
     * status go to the send before it, so each send ended only by its timer, was taken as failed
     * and was sent again, for as long as sends followed each other within STATUS_LOST_MS (a
     * whole workout, one state every 6 s). Statuses come in order: when the send in flight times
     * out after a status went to an older send that had already ended, that status was its own.
     */
    @Test
    public void aStatusThatNeverCameDoesNotShiftTheOnesAfterIt() {
        GarminLink.Lane lane = new GarminLink.Lane();
        lane.begin(1, "A", false, 0L);
        lane.issued(1, 0L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(1, false, GarminLink.SEND_TIMEOUT_MS)); // 1's status never comes
        lane.takeForce();
        long t = GarminLink.SEND_TIMEOUT_MS + GarminLink.RETRY_SEND_MS;
        lane.begin(2, "A", false, t);
        lane.issued(2, t);
        // 2's success comes: it is credited to 1 (the oldest owed), which already ended
        int s = lane.statusOf(t + 200L);
        assertEquals(1, s);
        assertEquals(GarminLink.Lane.IDLE, lane.end(s, true, t + 200L));
        assertEquals("2 is still in flight", 2, lane.flight);
        // 2's timer: 2's status was the one that came, so no status is owed for 2 any more
        assertEquals(GarminLink.Lane.RETRY, lane.end(2, false, t + GarminLink.SEND_TIMEOUT_MS));
        assertTrue("owed: " + lane.owed.size(), lane.owed.isEmpty());
        // every later status is its own send's again: no send waits for its timer
        for (int token = 3; token <= 12; token++) {
            lane.takeForce();
            t += 10_000L;
            lane.begin(token, "S" + token, false, t);
            lane.issued(token, t);
            int st = lane.statusOf(t + 200L);
            assertEquals(token, st);
            assertEquals(GarminLink.Lane.IDLE, lane.end(st, true, t + 200L));
            assertEquals("S" + token, lane.deliveredKey);
            assertEquals(GarminLink.Lane.IDLE, lane.end(token, false, t + GarminLink.SEND_TIMEOUT_MS)); // its timer: already ended
        }
        // a late status of a send that timed out, then the flight's own status: each its own (as before)
        lane.begin(13, "B", false, t + 20_000L);
        lane.issued(13, t + 20_000L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(13, false, t + 26_000L));
        lane.takeForce();
        lane.begin(14, "B", false, t + 26_500L);
        lane.issued(14, t + 26_500L);
        assertEquals(13, lane.statusOf(t + 27_000L)); // 13's late status
        assertEquals(14, lane.statusOf(t + 27_500L)); // 14's own
        assertEquals(GarminLink.Lane.IDLE, lane.end(14, true, t + 27_500L));
        assertEquals("B", lane.deliveredKey);
    }

    @Test
    public void theMessageSentIsStampedAtTheSendAndCarriesTheAck() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        long t0 = WorkoutMirrorTest.T0;
        m.press(WorkoutMirror.C_START, null, t0, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, t0 + 30_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> built = WorkoutWatch.state(p, m.state(), t0 + 60_000, 7);
        Map<String, Object> copy = new HashMap<>(built);
        // the state waited 7.2 s (a message in flight) before it went out
        Map<String, Object> sent = GarminLink.outgoing(built, new int[] {2, 140}, t0 + 67_200);
        Map<String, Object> fresh = WorkoutWatch.state(p, m.state(), t0 + 67_200, 7);
        assertEquals(fresh.get("ts"), sent.get("ts"));
        assertEquals(37, sent.get("el"));
        assertEquals(83, sent.get("rl"));
        assertEquals(fresh.get("wt"), sent.get("wt"));
        assertEquals(2, sent.get("hg"));
        assertEquals(140, sent.get("hn"));
        assertEquals("the held state is not changed", copy, built);
        assertNull("the anchors are not sent", WorkoutWatch.anchorsOf(sent));
        assertEquals(java.util.LinkedHashMap.class, sent.getClass());
        Map<String, Object> noAck = GarminLink.outgoing(built, null, t0 + 61_000);
        assertFalse(noAck.containsKey("hg"));
        assertEquals(89, noAck.get("rl"));
    }

    // ---- N1: content key and the heartbeat ---------------------------------------------------------

    @Test
    public void aStateTheDeviceAlreadyHasIsNotSentAgainUnlessForced() {
        GarminLink.Lane lane = new GarminLink.Lane();
        assertTrue(lane.want("A", false));
        lane.begin(1, "A", false, 1_000L);
        assertEquals(GarminLink.Lane.IDLE, lane.end(1, true, 2_000L));
        assertEquals(2_000L, lane.deliveredAt);
        assertFalse("delivered already", lane.want("A", false));
        assertTrue("a reply goes anyway", lane.want("A", true));
        assertTrue("new content goes", lane.want("B", false));
        // a send that failed delivered nothing: the same content is still wanted
        lane.begin(2, "B", false, 3_000L);
        assertEquals(GarminLink.Lane.RETRY, lane.end(2, false, 3_100L));
        assertTrue(lane.want("B", false));
        // a waiting state equal to what was just delivered is dropped when it is its turn
        lane.begin(3, "B", false, 3_600L);
        assertFalse(lane.want("B", false));
        assertEquals(GarminLink.Lane.SEND, lane.end(3, true, 4_000L));
        assertFalse(lane.takeForce());
        assertFalse(lane.want("B", false));
    }

    @Test
    public void theContentKeyIgnoresTimePassingButNotAMovedRestEnd() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        long t0 = WorkoutMirrorTest.T0;
        WorkoutMirrorTest.press(m, WorkoutMirror.C_START, t0 + 1_000);
        WorkoutMirrorTest.press(m, WorkoutMirror.C_FINISH, t0 + 31_000);
        Map<String, Object> rest = WorkoutWatch.state(p, m.state(), t0 + 40_000, 7);
        Map<String, Object> later = WorkoutWatch.state(p, m.state(), t0 + 47_300, 8);
        assertNotEquals(rest.get("rl"), later.get("rl"));
        assertEquals("only the clock moved", GarminLink.contentKey(rest), GarminLink.contentKey(later));
        later.put("hg", 1);
        later.put("hn", 90);
        assertEquals("the heart-rate ack rides along", GarminLink.contentKey(rest), GarminLink.contentKey(later));
        // +30 s on the rest: only rl differs in the keys, and it is a change
        WorkoutMirrorTest.press(m, WorkoutMirror.C_ADJUST_REST, 30, t0 + 41_000);
        Map<String, Object> longer = WorkoutWatch.state(p, m.state(), t0 + 41_000, 9);
        assertNotEquals(GarminLink.contentKey(rest), GarminLink.contentKey(longer));
        // a new phase, a new set
        WorkoutMirrorTest.press(m, WorkoutMirror.C_START, t0 + 60_000);
        assertNotEquals(GarminLink.contentKey(longer), GarminLink.contentKey(WorkoutWatch.state(p, m.state(), t0 + 60_000, 10)));
        // idle: time and revision do not count, the end of a session does
        assertEquals(GarminLink.contentKey(WorkoutWatch.idle(t0, 3)), GarminLink.contentKey(WorkoutWatch.idle(t0 + 9_000, 4)));
        assertNotEquals(GarminLink.contentKey(WorkoutWatch.idle(t0, 3)), GarminLink.contentKey(WorkoutWatch.idle(t0, 3, "s1", "save")));
        assertNull(GarminLink.contentKey(null));
        for (String k : new String[] {"ts", "el", "rl", "wt", "rv", "tp", "tw", "tr", "hg", "hn"}) assertTrue(k, GarminLink.CLOCK_KEYS.contains(k));
        assertFalse(GarminLink.CLOCK_KEYS.contains("ps"));
        assertFalse(GarminLink.CLOCK_KEYS.contains("re"));
    }

    @Test
    public void theHeartbeatComes30SecondsAfterTheLastDelivery() {
        assertEquals("never delivered: due", 0L, GarminLink.heartbeatIn(0L, 0L, 50_000L));
        assertEquals(15_000L, GarminLink.heartbeatIn(10_000L, 0L, 25_000L));
        assertEquals(0L, GarminLink.heartbeatIn(10_000L, 0L, 40_000L));
        assertTrue(GarminLink.heartbeatIn(10_000L, 0L, 41_000L) < 0L);
        // a delivery pushes it back; so does a heartbeat that could not reach the device
        assertEquals(29_000L, GarminLink.heartbeatIn(10_000L, 39_000L, 40_000L));
        assertEquals(30_000L, GarminLink.heartbeatIn(70_000L, 39_000L, 70_000L));
        assertEquals(30_000L, GarminLink.HEARTBEAT_MS);
    }

    // ---- N1: the watch app's level per device ------------------------------------------------------

    @Test
    public void eachWatchKeepsItsOwnLevel() {
        GarminLink.Levels levels = new GarminLink.Levels();
        assertNull(levels.last());
        assertNull(levels.of(11L));
        levels.onHello(11L, 3);
        levels.onHello(22L, null); // a v2 watch app says hello without av
        assertEquals("the v3 watch stays v3 after the other says hello", Integer.valueOf(3), levels.of(11L));
        assertEquals(Integer.valueOf(2), levels.of(22L));
        assertEquals("the status shows the watch heard last", Integer.valueOf(2), levels.last());
        levels.onHello(11L, 4);
        assertEquals(Integer.valueOf(4), levels.of(11L));
        assertEquals(Integer.valueOf(2), levels.of(22L));
        assertEquals(Integer.valueOf(4), levels.last());
        assertNull(levels.of(33L));
        assertEquals("v3", GarminLink.versionOf(4));
        assertEquals("v3", GarminLink.versionOf(3));
        assertEquals("v2", GarminLink.versionOf(2));
        assertNull(GarminLink.versionOf(null));
    }

    // ---- N1: every message is answered ---------------------------------------------------------------

    static WorkoutWatch.Message msg(Object... kv) {
        Map<String, Object> m = new HashMap<>();
        m.put("p", 1);
        for (int k = 0; k < kv.length; k += 2) m.put((String) kv[k], kv[k + 1]);
        return WorkoutWatch.parse(m);
    }

    @Test
    public void everyCommandHelloAndRecordingChangeIsAnswered() {
        // applied or not: a command for a set the plan does not know, and a duplicate delivery too
        assertEquals(GarminLink.REPLY, GarminLink.replyTo(cmd("c", "log", "sk", 999, "rv", 4)));
        WorkoutWatch.Message log = cmd("c", "log", "sk", 1, "rv", 4);
        assertTrue(GarminLink.isDuplicate(log, NOW, cmd("c", "log", "sk", 1, "rv", 4), NOW + 300));
        assertEquals(GarminLink.REPLY, GarminLink.replyTo(cmd("c", "log", "sk", 1, "rv", 4)));
        assertEquals(GarminLink.REPLY, GarminLink.replyTo(cmd("c", "start", "rv", 4)));
        assertEquals("the ALIVE hello", GarminLink.REPLY, GarminLink.replyTo(msg("t", "hello", "av", 3)));
        assertEquals(GarminLink.REPLY, GarminLink.replyTo(msg("t", "rec", "sid", "abc", "st", "saved")));
        assertEquals("a heart-rate batch: paced", GarminLink.REPLY_PACED,
            GarminLink.replyTo(msg("t", "hr", "sid", "abc", "g", 1, "o", 0, "h", new java.util.ArrayList<>(java.util.Arrays.asList(80, 81)), "e", 1000)));
        assertEquals("bye: the app is closing", GarminLink.REPLY_NONE, GarminLink.replyTo(msg("t", "bye")));
        assertEquals(GarminLink.REPLY_NONE, GarminLink.replyTo(null));
    }

    @Test
    public void theAnswerIsForcedUnlessThePressOwnRefreshAlreadyWentOut() {
        GarminLink.Lane lane = new GarminLink.Lane();
        lane.begin(1, "A", false, 1_000L);
        lane.end(1, true, 1_500L);
        // a rejected press (no change) or an unknown set: nothing went out while it was handled
        int mark = lane.started;
        assertTrue(GarminLink.replyDue(GarminLink.REPLY, lane, mark, 2_000L));
        assertTrue("forced past the content check", lane.want("A", true));
        // an applied press: its refresh sent the new state inline while it was handled
        mark = lane.started;
        lane.begin(2, "B", false, 2_000L);
        assertFalse(GarminLink.replyDue(GarminLink.REPLY, lane, mark, 2_000L));
        // a hello while a state is in flight: the forced answer waits for it and still goes
        mark = lane.started;
        assertTrue(GarminLink.replyDue(GarminLink.REPLY, lane, mark, 2_100L));
        assertFalse(lane.want("B", true));
        assertEquals(GarminLink.Lane.SEND, lane.end(2, true, 2_600L));
        assertTrue(lane.takeForce());
        assertFalse(GarminLink.replyDue(GarminLink.REPLY_NONE, lane, lane.started, 2_600L));
    }

    @Test
    public void aHeartRateBatchIsAnsweredAtMostEvery15Seconds() {
        GarminLink.Lane lane = new GarminLink.Lane();
        assertTrue("nothing sent yet", GarminLink.replyDue(GarminLink.REPLY_PACED, lane, lane.started, 50_000L));
        lane.begin(1, "A", true, 50_000L);
        assertFalse("not while a send is in flight", GarminLink.replyDue(GarminLink.REPLY_PACED, lane, lane.started, 51_000L));
        lane.end(1, true, 51_000L);
        assertFalse(GarminLink.replyDue(GarminLink.REPLY_PACED, lane, lane.started, 55_000L));
        assertFalse(GarminLink.replyDue(GarminLink.REPLY_PACED, lane, lane.started, 50_000L + GarminLink.HR_REPLY_MS - 1));
        assertTrue(GarminLink.replyDue(GarminLink.REPLY_PACED, lane, lane.started, 50_000L + GarminLink.HR_REPLY_MS));
        assertEquals(15_000L, GarminLink.HR_REPLY_MS);
    }

    // ---- N2: sync v4 per device (D38, design §5.3, §5.6) -------------------------------------------

    @Test
    public void aMessageWithWsMakesTheWatchLevel4() {
        GarminLink.Levels levels = new GarminLink.Levels();
        levels.atLeast(11L, WorkoutWatch.SYNC_LEVEL);
        assertEquals(Integer.valueOf(4), levels.of(11L));
        assertEquals(Integer.valueOf(4), levels.last());
        levels.onHello(22L, 5);
        levels.atLeast(22L, WorkoutWatch.SYNC_LEVEL);
        assertEquals("never lowered", Integer.valueOf(5), levels.of(22L));
        assertEquals(GarminLink.REPLY, GarminLink.replyTo(msg("t", "cmd", "ws", 3, "cs", new ArrayList<>())));
    }

    @Test
    public void anyMessageWithWsRaisesItsDevice_aHelloSetsIt() {
        GarminLink.Levels levels = new GarminLink.Levels();
        GarminLink.noteLevel(levels, 11L, msg("t", "hr", "ws", 3, "t0", 500, "sid", "s", "g", 1, "o", 0, "h", new ArrayList<>(java.util.Arrays.asList(80, 81)), "e", 1000));
        assertEquals("an hr batch of a v4 run, its hello lost", Integer.valueOf(4), levels.of(11L));
        GarminLink.noteLevel(levels, 22L, msg("t", "hello", "av", 3));
        GarminLink.noteLevel(levels, 22L, msg("t", "cmd", "c", "start"));
        assertEquals("a 3.0.x watch stays 3", Integer.valueOf(3), levels.of(22L));
        GarminLink.noteLevel(levels, 22L, msg("t", "hello", "av", 4, "ws", 8));
        assertEquals(Integer.valueOf(4), levels.of(22L));
    }

    @Test
    public void aWatchWithAStoredAckIsSentV4BeforeItSaysAnything() {
        // after the phone's process restarts the levels are empty; only a v4 message stores an ack,
        // so that watch keeps cy instead of dropping to legacy until it speaks
        WatchSync.Ack stored = new WatchSync.Ack(9, 4, 0, 0, 0, null, null);
        assertEquals(Integer.valueOf(4), GarminLink.sendLevel(null, stored));
        assertNull(GarminLink.sendLevel(null, null));
        assertEquals("a hello decides", Integer.valueOf(3), GarminLink.sendLevel(3, stored));
        assertEquals(Integer.valueOf(4), GarminLink.sendLevel(4, null));
        // the send: no level told yet, an ack stored
        Map<String, Object> idle = GarminLink.outgoingTo(5L, WorkoutWatch.idle(WorkoutMirrorTest.T0, 3), null, stored, null, WorkoutMirrorTest.T0);
        assertEquals(1, idle.get("cy"));
        assertEquals(4, idle.get("aq"));
        assertFalse(GarminLink.outgoingTo(5L, WorkoutWatch.idle(WorkoutMirrorTest.T0, 3), null, null, null, WorkoutMirrorTest.T0).containsKey("cy"));
    }

    @Test
    public void eachDeviceGetsTheStateAtItsLevel() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl(); // startedAt T0 - 600 000
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        long t0 = WorkoutMirrorTest.T0;
        m.press(WorkoutMirror.C_START, null, t0, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, t0 + 30_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> built = WorkoutWatch.state(p, m.state(), t0 + 60_000, 7);
        assertTrue(built.containsKey("nn"));
        WatchSync.Ack ack = new WatchSync.Ack(9, 4, 3, 12, t0, 50_000L, t0 + 59_000);
        // level 4: cy, the anchors, and the sync keys stamped at the send
        Map<String, Object> v4 = GarminLink.outgoing(built, new int[] {1, 10}, ack, 4, t0 + 61_000);
        assertEquals(1, v4.get("cy"));
        assertEquals(661_000, v4.get("tp"));
        assertEquals(9, v4.get("aw"));
        assertEquals(4, v4.get("aq"));
        assertEquals(3, v4.get("ad"));
        assertEquals(50_000, v4.get("tw"));
        assertEquals(659_000, v4.get("tr"));
        assertEquals(630_000, v4.get("ps"));
        assertEquals(750_000, v4.get("re"));
        assertTrue(v4.containsKey("nn"));
        assertEquals(1, v4.get("hg"));
        // before any v4 message the device has no ack: no aw / aq
        Map<String, Object> noAck = GarminLink.outgoing(built, null, null, 4, t0 + 61_000);
        assertFalse(noAck.containsKey("aw"));
        assertEquals(661_000, noAck.get("tp"));
        // level 3, or unknown: none of the v4 keys
        for (Integer level : new Integer[] {3, 2, null}) {
            Map<String, Object> v3 = GarminLink.outgoing(built, new int[] {1, 10}, ack, level, t0 + 61_000);
            for (String k : WorkoutWatch.V4_KEYS) assertFalse(level + ": " + k, v3.containsKey(k));
            assertEquals(1, v3.get("hg"));
            assertEquals(89, v3.get("rl"));
        }
        // an idle state at level 4: cy and the acks, no session times
        Map<String, Object> idle = GarminLink.outgoing(WorkoutWatch.idle(t0, 3), null, ack, 4, t0 + 61_000);
        assertEquals(1, idle.get("cy"));
        assertEquals(4, idle.get("aq"));
        assertFalse(idle.containsKey("tp"));
        assertFalse(idle.containsKey("tr"));
    }

    @Test
    public void theAckCountsAsContentButItsClockKeysDoNot() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        long t0 = WorkoutMirrorTest.T0;
        Map<String, Object> built = WorkoutWatch.state(p, m.state(), t0 + 1_000, 2);
        WorkoutWatch.Anchors a = WorkoutWatch.anchorsOf(built);
        WatchSync.Ack ack = new WatchSync.Ack(9, 4, 0, 0, t0, 50_000L, t0);
        String k1 = GarminLink.contentKey(GarminLink.outgoing(built, null, ack, 4, t0 + 2_000), a);
        WatchSync.Ack echoed = new WatchSync.Ack(9, 4, 0, 0, t0, 70_000L, t0 + 20_000);
        assertEquals("time and the echo ride along", k1, GarminLink.contentKey(GarminLink.outgoing(built, null, echoed, 4, t0 + 22_000), a));
        WatchSync.Ack next = new WatchSync.Ack(9, 5, 0, 0, t0, 50_000L, t0);
        assertNotEquals("a new aq is news to that watch", k1, GarminLink.contentKey(GarminLink.outgoing(built, null, next, 4, t0 + 2_000), a));
        WatchSync.Ack deferred = new WatchSync.Ack(9, 4, 4, 7, t0, 50_000L, t0);
        assertNotEquals("so is ad, and its end", k1, GarminLink.contentKey(GarminLink.outgoing(built, null, deferred, 4, t0 + 2_000), a));
        // the same state for a v3 watch: its key does not move with the ack
        assertEquals(GarminLink.contentKey(GarminLink.outgoing(built, null, ack, 3, t0 + 2_000), a), GarminLink.contentKey(GarminLink.outgoing(built, null, next, 3, t0 + 2_000), a));
        // the anchors still count: a moved phase start is a change
        assertNotEquals(GarminLink.contentKey(built), GarminLink.contentKey(built, new WorkoutWatch.Anchors(1, 2, null, null, false)));
    }
    // ---- tennis on the watch (the tennis design §5.2, §5.4) ------------------------------------------

    static WorkoutWatch.Message watchMsg(Object... kv) {
        Map<String, Object> m = new HashMap<>();
        m.put("p", 1);
        for (int k = 0; k < kv.length; k += 2) m.put((String) kv[k], kv[k + 1]);
        return WorkoutWatch.parse(m);
    }

    static final String MID = "tw1765432100";

    @Test
    public void aSummaryIsAnsweredWithAForcedState() {
        WorkoutWatch.Message t = WorkoutWatch.parse(WorkoutWatchTennisTest.summary());
        assertTrue(t.isTennis());
        assertEquals(GarminLink.REPLY, GarminLink.replyTo(t));
        GarminLink.Lane lane = new GarminLink.Lane();
        assertTrue(GarminLink.replyDue(GarminLink.REPLY, lane, lane.started, NOW));
    }

    @Test
    public void tennisTrafficIsNotTheWatchShowingTheWorkout() {
        assertFalse("a summary", GarminLink.showsWorkout(WorkoutWatch.parse(WorkoutWatchTennisTest.summary())));
        assertFalse("a malformed summary", GarminLink.showsWorkout(WorkoutWatch.parse(WorkoutWatchTennisTest.with("r", 9))));
        WorkoutWatch.Message hr = watchMsg("t", "hr", "sid", MID, "g", 1, "o", 0, "e", 1_000, "h", WorkoutWatchTennisTest.list(120));
        assertFalse("a match's heart rate", GarminLink.showsWorkout(hr));
        assertFalse("a match's recording", GarminLink.showsWorkout(watchMsg("t", "rec", "sid", MID, "st", "started")));
        assertFalse(GarminLink.showsWorkout(null));
        // a phone session's traffic, a hello and a press still do
        assertTrue(GarminLink.showsWorkout(watchMsg("t", "hr", "sid", "aB3dE5gH7jK9", "g", 1, "o", 0, "e", 1_000, "h", WorkoutWatchTennisTest.list(120))));
        assertTrue(GarminLink.showsWorkout(watchMsg("t", "rec", "sid", "aB3dE5gH7jK9", "st", "started")));
        assertTrue(GarminLink.showsWorkout(watchMsg("t", "hello", "av", 4)));
        assertTrue(GarminLink.showsWorkout(cmd("c", "start")));
        // the bye is handled before (it clears the mark)
        assertTrue(GarminLink.showsWorkout(watchMsg("t", "bye")));
        // the recorder refusing the phone session because a match records (§6.2)
        assertFalse(GarminLink.showsWorkout(watchMsg("t", "rec", "sid", "aB3dE5gH7jK9", "st", "failed", "err", "busy")));
        assertTrue("another failure still counts", GarminLink.showsWorkout(watchMsg("t", "rec", "sid", "aB3dE5gH7jK9", "st", "failed", "err", "sensor")));
        // any message the watch marks tn:1 (tennis on its screen), a hello too
        assertFalse(GarminLink.showsWorkout(watchMsg("t", "hello", "av", 4, "tn", 1)));
        assertFalse(GarminLink.showsWorkout(watchMsg("t", "cmd", "c", "start", "tn", 1)));
        assertTrue("tn 0 or anything else is no mark", GarminLink.showsWorkout(watchMsg("t", "hello", "av", 4, "tn", 0)));
        assertTrue(GarminLink.showsWorkout(watchMsg("t", "hello", "av", 4, "tn", "1")));
    }

    @Test
    public void eachWatchGetsItsTkForTenMinutes() {
        GarminLink.TennisAcks acks = new GarminLink.TennisAcks();
        assertNull(acks.of(1L, NOW));
        acks.put(1L, MID, 1, NOW);
        GarminLink.TennisAck a = acks.of(1L, NOW + 1);
        assertEquals(MID, a.mid);
        assertEquals(1, a.v);
        assertNull("another watch gets none", acks.of(2L, NOW + 1));
        assertSame(a, acks.of(1L, NOW + GarminLink.TENNIS_ACK_MS - 1));
        assertNull("after 10 minutes it is gone", acks.of(1L, NOW + GarminLink.TENNIS_ACK_MS));
        assertNull(acks.of(1L, NOW + 1));
        // a resend acknowledged again starts the 10 minutes again
        acks.put(1L, MID, 1, NOW);
        acks.put(1L, MID, 1, NOW + 9 * 60_000L);
        assertTrue(acks.of(1L, NOW + 18 * 60_000L) != null);
        // the newest summary on a device is the one its states carry; the other device keeps its own
        acks.put(2L, "tw1765500000", 3, NOW);
        acks.put(1L, "tw1765600000", 2, NOW + 9 * 60_000L + 1);
        assertEquals("tw1765600000", acks.of(1L, NOW + 9 * 60_000L + 2).mid);
        assertEquals("tw1765500000", acks.of(2L, NOW + 9 * 60_000L + 2).mid);
        assertEquals(3, acks.of(2L, NOW + 9 * 60_000L + 2).v);
    }

    @Test
    public void tkRidesOnTheStateWithTheMatchsHeartRateAck() {
        Map<String, Object> idle = GarminLink.outgoing(WorkoutWatch.idle(NOW, 3), null, NOW);
        GarminLink.TennisAck tk = new GarminLink.TennisAck(MID, 2, NOW);
        Map<String, Object> sent = GarminLink.withTennisAck(new java.util.LinkedHashMap<>(idle), tk, new int[] {1, 540});
        assertEquals(java.util.Arrays.asList(MID, 2, 1, 540), sent.get("tk"));
        assertEquals("the rest of the state is as it was", "idle", sent.get("ph"));
        Map<String, Object> none = GarminLink.withTennisAck(new java.util.LinkedHashMap<>(idle), tk, null);
        assertEquals("nothing stored: -1, -1", java.util.Arrays.asList(MID, 2, -1, -1), none.get("tk"));
        Map<String, Object> plain = new java.util.LinkedHashMap<>(idle);
        assertSame(plain, GarminLink.withTennisAck(plain, null, new int[] {1, 2}));
        assertFalse(plain.containsKey("tk"));
        assertNull(GarminLink.withTennisAck(null, tk, null));
        // a watch below sync level 4 gets it too (the tennis watch app reads it; an older one ignores it)
        Map<String, Object> v3 = GarminLink.withTennisAck(GarminLink.outgoing(WorkoutWatch.idle(NOW, 3), null, null, 3, NOW), tk, null);
        assertTrue(v3.containsKey("tk"));
        assertFalse(v3.containsKey("cy"));
    }

    @Test
    public void tkCountsAsContentByItsMatchAndRevision() {
        Map<String, Object> idle = GarminLink.outgoing(WorkoutWatch.idle(NOW, 3), null, NOW);
        String plain = GarminLink.contentKey(idle);
        String k1 = GarminLink.contentKey(GarminLink.withTennisAck(new java.util.LinkedHashMap<>(idle), new GarminLink.TennisAck(MID, 1, NOW), null));
        assertNotEquals("an idle state equal to the last one delivered is news with a tk", plain, k1);
        String k1hr = GarminLink.contentKey(GarminLink.withTennisAck(new java.util.LinkedHashMap<>(idle), new GarminLink.TennisAck(MID, 1, NOW), new int[] {1, 300}));
        assertEquals("its heart-rate ack rides along", k1, k1hr);
        String k2 = GarminLink.contentKey(GarminLink.withTennisAck(new java.util.LinkedHashMap<>(idle), new GarminLink.TennisAck(MID, 2, NOW), null));
        assertNotEquals("a new revision is news", k1, k2);
        String other = GarminLink.contentKey(GarminLink.withTennisAck(new java.util.LinkedHashMap<>(idle), new GarminLink.TennisAck("tw1765500000", 1, NOW), null));
        assertNotEquals("another match is news", k1, other);
        assertFalse(GarminLink.CLOCK_KEYS.contains("tk"));
        // on the lane: the idle state was delivered; the same idle with tk goes without forcing,
        // the same tk again does not, and its end (after 10 minutes) goes again
        GarminLink.Lane lane = new GarminLink.Lane();
        lane.begin(1, plain, false, 1_000L);
        lane.end(1, true, 2_000L);
        assertFalse(lane.want(plain, false));
        assertTrue(lane.want(k1, false));
        lane.begin(2, k1, false, 3_000L);
        lane.end(2, true, 4_000L);
        assertFalse("a repeated tk is no change", lane.want(k1hr, false));
        assertTrue(lane.want(plain, false));
        // a malformed tk value (never built here) still makes a key
        Map<String, Object> odd = new java.util.LinkedHashMap<>(idle);
        odd.put("tk", "x");
        assertNotEquals(plain, GarminLink.contentKey(odd));
        odd.put("tk", new ArrayList<>(java.util.Collections.singletonList(MID)));
        assertNotEquals(plain, GarminLink.contentKey(odd));
    }
}
