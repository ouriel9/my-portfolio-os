package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import com.garmin.android.connectiq.ConnectIQ;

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
}
